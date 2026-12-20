package runtime

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/internal/workflow"
)

// DeliveryError records one repository's failed reconciliation attempt.
type DeliveryError struct {
	RepoID string
	Action workflow.ReconcileActionKind
	Err    error
}

// SyncDelivery reconciles every repository's ObservedDelivery against its
// pure DesiredDelivery (derived from current workflow.State via
// workflow.PlanDeliveryReconciliation).
//
// Because desired state is computed on demand from current workflow state
// (level-triggered), invalidated or canceled nodes NEVER have stale queued
// commands pushed to the Forge.
func (c *Coordinator) SyncDelivery(ctx context.Context) error {
	errs := c.reconcileDelivery(ctx, true)
	if len(errs) == 0 {
		return nil
	}
	var msgs []string
	for _, de := range errs {
		msgs = append(msgs, fmt.Sprintf("%s(%s): %v", de.RepoID, de.Action, de.Err))
	}
	return fmt.Errorf("delivery reconciliation had %d failure(s): %s", len(errs), strings.Join(msgs, "; "))
}

// reconcileDeliveryBestEffort runs decoupled delivery reconciliation during
// active DAG scheduling: transient Forge failures are recorded durably with
// exponential backoff (EventDeliveryFailed) without aborting unrelated nodes!
func (c *Coordinator) reconcileDeliveryBestEffort(ctx context.Context) []DeliveryError {
	return c.reconcileDelivery(ctx, false)
}

func (c *Coordinator) reconcileDelivery(ctx context.Context, ignoreBackoff bool) []DeliveryError {
	if c.forge == nil {
		return nil
	}
	st := c.State()
	actions := workflow.PlanDeliveryReconciliation(st)
	if len(actions) == 0 {
		return nil
	}

	now := time.Now().UTC()
	var failures []DeliveryError

	for _, act := range actions {
		if ctx.Err() != nil {
			failures = append(failures, DeliveryError{RepoID: act.RepoID, Action: act.Kind, Err: ctx.Err()})
			break
		}
		n := st.Nodes[act.RepoID]
		if n == nil {
			continue
		}
		if !ignoreBackoff && n.ObservedDelivery != nil && !n.ObservedDelivery.NextRetryAt.IsZero() && now.Before(n.ObservedDelivery.NextRetryAt) {
			continue
		}

		if err := c.executeReconcileAction(ctx, st, n, act); err != nil {
			failures = append(failures, DeliveryError{RepoID: act.RepoID, Action: act.Kind, Err: err})
			consec := 1
			if n.ObservedDelivery != nil {
				consec = n.ObservedDelivery.ConsecutiveFailures + 1
			}
			backoff := min(60*time.Second, time.Duration(1<<min(consec, 5))*time.Second)
			_ = c.appendEvent(context.WithoutCancel(ctx), workflow.EventDeliveryFailed, workflow.DeliveryFailedPayload{
				RepoID:      act.RepoID,
				Action:      string(act.Kind),
				Error:       err.Error(),
				NextRetryAt: now.Add(backoff),
			})
		}
	}
	return failures
}

func (c *Coordinator) executeReconcileAction(ctx context.Context, st workflow.State, n *workflow.NodeState, act workflow.ReconcileAction) error {
	branch := delivery.DeterministicBranch(c.spec.ID, act.RepoID)

	switch act.Kind {
	case workflow.ReconcilePushDraft, workflow.ReconcilePushReady:
		if act.ArtifactID == "" {
			return nil
		}
		phase := workflow.DeliveryDraft
		draft := true
		if act.Kind == workflow.ReconcilePushReady {
			phase = workflow.DeliveryReady
			draft = false
		}
		expectedOldSHA := observedHeadSHA(n, branch)
		commitMsg := fmt.Sprintf("harness(%s): %s update for %s (attempt %d)", c.spec.ID, phase, act.RepoID, act.Attempt)
		newSHA, err := c.forge.PushBranch(ctx, act.RepoID, branch, expectedOldSHA, n.BaselineCommit, act.ArtifactID, commitMsg)
		if err != nil {
			return fmt.Errorf("push branch: %w", err)
		}
		idemKey := fmt.Sprintf("%s:%s:%s:%s", c.spec.ID, act.RepoID, phase, act.ArtifactID)
		body := c.buildPRBody(st, n, phase, act.ArtifactID)
		pr, err := c.forge.EnsurePR(ctx, act.RepoID, branch, idemKey, draft,
			fmt.Sprintf("[%s] Adapt %s (%s)", c.spec.ID, act.RepoID, phase),
			body,
		)
		if err != nil {
			return fmt.Errorf("ensure PR: %w", err)
		}
		return c.appendEvent(ctx, workflow.EventDeliveryRecorded, workflow.DeliveryRecordedPayload{
			RepoID:     act.RepoID,
			Phase:      phase,
			PRID:       pr.ID,
			PRURL:      pr.URL,
			Branch:     branch,
			HeadSHA:    newSHA,
			ArtifactID: act.ArtifactID,
		})

	case workflow.ReconcileDemoteDraft:
		curHead := observedHeadSHA(n, branch)
		curArt := act.ArtifactID
		if curArt == "" && n.ObservedDelivery != nil {
			curArt = n.ObservedDelivery.ArtifactID
		}
		idemKey := fmt.Sprintf("%s:%s:demote:%d", c.spec.ID, act.RepoID, st.LastSeq)
		pr, err := c.forge.EnsurePR(ctx, act.RepoID, branch, idemKey, true,
			fmt.Sprintf("[%s] [INVALIDATED - DRAFT] Adapt %s", c.spec.ID, act.RepoID),
			fmt.Sprintf("Demoted back to draft because node is now %s (%s).", n.Status, act.Reason),
		)
		if err != nil {
			return fmt.Errorf("demote PR to draft: %w", err)
		}
		return c.appendEvent(ctx, workflow.EventDeliveryRecorded, workflow.DeliveryRecordedPayload{
			RepoID:     act.RepoID,
			Phase:      workflow.DeliveryDraft,
			PRID:       pr.ID,
			PRURL:      pr.URL,
			Branch:     branch,
			HeadSHA:    curHead,
			ArtifactID: curArt,
		})

	case workflow.ReconcileClosePR:
		var prRef delivery.PRRef
		if n.ObservedDelivery != nil && n.ObservedDelivery.PRID != "" {
			prRef = delivery.PRRef{
				ID:     n.ObservedDelivery.PRID,
				URL:    n.ObservedDelivery.PRURL,
				Branch: n.ObservedDelivery.Branch,
				Draft:  n.ObservedDelivery.Phase == workflow.DeliveryDraft,
			}
		}
		if prRef.ID != "" {
			if err := c.forge.ClosePR(ctx, act.RepoID, prRef); err != nil {
				return fmt.Errorf("close PR: %w", err)
			}
		}
		if err := c.forge.DeleteBranch(ctx, act.RepoID, branch); err != nil {
			return fmt.Errorf("delete branch: %w", err)
		}
		return c.appendEvent(ctx, workflow.EventDeliveryRecorded, workflow.DeliveryRecordedPayload{
			RepoID: act.RepoID,
			Phase:  workflow.DeliveryClosed,
			PRID:   prRef.ID,
			PRURL:  prRef.URL,
			Branch: branch,
		})
	}
	return nil
}

// buildPRBody includes explicit upstream merge/tag prerequisite order, baseline
// verification resolution mode, and any required rolling deployment order or
// human override audit so reviewers have complete operational context.
func (c *Coordinator) buildPRBody(st workflow.State, n *workflow.NodeState, phase workflow.DeliveryPhase, artifactID string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "ChangeSet: `%s`\nRepository: `%s`\nPhase: `%s`\nArtifact CAS: `%s`\n",
		st.ChangeSetID, n.RepoID, phase, artifactID)

	// Explicit merge & tag prerequisites in topological order!
	compileDeps := c.dag.TransitiveCompileDeps(n.RepoID)
	if len(compileDeps) > 0 {
		b.WriteString("\n### Merge & Tag Prerequisites\n")
		b.WriteString("Merge and tag upstream repositories in this order before merging this PR (then run `go mod tidy` / refresh `go.sum` against real upstream tags):\n")
		for i, depID := range compileDeps {
			ver := ""
			if st.Release != nil && st.Release.PublishedVersions[depID] != "" {
				ver = "@" + st.Release.PublishedVersions[depID]
			}
			fmt.Fprintf(&b, "%d. `%s%s`\n", i+1, depID, ver)
		}
	}

	if st.Release != nil && len(st.Release.BaselineResolution) > 0 {
		if res := st.Release.BaselineResolution[n.RepoID]; res != "" {
			fmt.Fprintf(&b, "\n### Predictive Verification Metadata\n- Baseline resolution: `%s`\n", res)
		}
	}

	if st.ContractMatrix != nil {
		b.WriteString("\n### Cross-Service Contract & Rollout Order\n")
		if st.ContractMatrix.CompatibilityStatus != "" {
			fmt.Fprintf(&b, "- Compatibility status: `%s`\n", st.ContractMatrix.CompatibilityStatus)
		}
		if len(st.ContractMatrix.RolloutOrder) > 0 {
			fmt.Fprintf(&b, "- Required deployment order: `%s`\n", strings.Join(st.ContractMatrix.RolloutOrder, " -> "))
		}
		for _, ov := range st.ContractMatrix.Overrides {
			fmt.Fprintf(&b, "- Override approved by `%s` on edge `%s`: %s\n", ov.ApprovedBy, ov.Edge, ov.Reason)
		}
	}
	return b.String()
}

func observedHeadSHA(n *workflow.NodeState, branch string) string {
	if n.ObservedDelivery != nil && n.ObservedDelivery.Branch == branch && n.ObservedDelivery.Phase != workflow.DeliveryClosed {
		return n.ObservedDelivery.HeadSHA
	}
	return ""
}
