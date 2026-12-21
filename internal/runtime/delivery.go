package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/internal/workflow"
)

// PublishAction summarizes the stateless action taken on one repository during Publish.
type PublishAction string

const (
	PublishSkipped     PublishAction = "skipped"
	PublishPushedDraft PublishAction = "pushed_draft"
	PublishPushedReady PublishAction = "pushed_ready"
	PublishDemoted     PublishAction = "demoted_to_draft"
	PublishClosed      PublishAction = "closed_and_deleted"
)

// PublishResult reports the live outcome of statelessly publishing one repository.
type PublishResult struct {
	RepoID  string        `json:"repo_id"`
	Branch  string        `json:"branch"`
	Action  PublishAction `json:"action"`
	HeadSHA string        `json:"head_sha,omitempty"`
	PRID    string        `json:"pr_id,omitempty"`
	PRURL   string        `json:"pr_url,omitempty"`
}

// Publish is a thin, completely stateless adapter outside the workflow kernel.
// On every invocation it FIRST inspects live remote ground truth via
// Forge.InspectRemote (git ls-remote + open PR lookup for the deterministic
// branch), then converges one-way toward the current local workflow.State:
//
//   - ChangeSetCanceled: unconditionally closes any open PR and deletes the
//     deterministic remote branch (eliminating post-crash orphan PRs).
//   - StatusReadyToMerge: pushes the released CAS artifact with remote CAS
//     (--force-with-lease against live remote HeadSHA) and upserts a ready PR
//     whose body embeds the full merge/tag/rollout manifest.
//   - StatusVerified: pushes the verified CAS artifact and upserts a Draft PR.
//   - Any invalidated/non-ready state (stale/reverify_required/needs_attention/
//     blocked/failed): if the remote currently has an open non-draft PR,
//     demotes it back to draft immediately (eliminating post-crash stale ready PRs).
//
// Because no PR state is mirrored inside the workflow kernel, local-vs-remote
// split-brain drift cannot occur. Any remote error is returned explicitly so
// CLI callers receive a non-zero exit code.
func (c *Coordinator) Publish(ctx context.Context) ([]PublishResult, error) {
	if c.forge == nil {
		return nil, errors.New("no forge configured (set forge in changeset.json or pass runtime.Options.Forge)")
	}
	st := c.State()
	var results []PublishResult
	var errs []string

	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if n == nil || n.Kind != workflow.KindAgentManaged {
			continue
		}
		res, err := c.publishRepo(ctx, st, n)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", id, err))
			continue
		}
		results = append(results, res)
	}

	if len(errs) > 0 {
		return results, fmt.Errorf("publish failed for %d repo(s): %s", len(errs), strings.Join(errs, "; "))
	}
	return results, nil
}

func (c *Coordinator) publishRepo(ctx context.Context, st workflow.State, n *workflow.NodeState) (PublishResult, error) {
	branch := delivery.DeterministicBranch(c.spec.ID, n.RepoID)
	res := PublishResult{RepoID: n.RepoID, Branch: branch, Action: PublishSkipped}

	// Step 1: Always read live remote ground truth first!
	remote, err := c.forge.InspectRemote(ctx, n.RepoID, branch)
	if err != nil {
		return res, fmt.Errorf("inspect remote: %w", err)
	}

	// Step 2: Converge one-way from current kernel state.
	if st.Status == workflow.ChangeSetCanceled {
		if remote.OpenPR != nil {
			if err := c.forge.ClosePR(ctx, n.RepoID, *remote.OpenPR); err != nil {
				return res, fmt.Errorf("close PR: %w", err)
			}
			res.PRID = remote.OpenPR.ID
			res.PRURL = remote.OpenPR.URL
		}
		if remote.BranchExists {
			if err := c.forge.DeleteBranch(ctx, n.RepoID, branch); err != nil {
				return res, fmt.Errorf("delete branch: %w", err)
			}
		}
		if remote.OpenPR != nil || remote.BranchExists {
			res.Action = PublishClosed
		}
		return res, nil
	}

	switch n.Status {
	case workflow.StatusReadyToMerge, workflow.StatusVerified:
		if n.ActiveArtifactID == "" {
			return res, nil
		}
		draft := n.Status != workflow.StatusReadyToMerge
		phaseLabel := "draft"
		action := PublishPushedDraft
		if !draft {
			phaseLabel = "ready"
			action = PublishPushedReady
		}
		commitMsg := fmt.Sprintf("harness(%s): %s update for %s (attempt %d)", c.spec.ID, phaseLabel, n.RepoID, n.Attempt)
		newSHA, err := c.forge.PushBranch(ctx, n.RepoID, branch, remote.HeadSHA, n.BaselineCommit, n.ActiveArtifactID, commitMsg)
		if err != nil {
			return res, fmt.Errorf("push branch: %w", err)
		}
		idemKey := fmt.Sprintf("%s:%s:%s:%s", c.spec.ID, n.RepoID, phaseLabel, n.ActiveArtifactID)
		body := c.buildPublishPRBody(st, n, phaseLabel, n.ActiveArtifactID)
		pr, err := c.forge.EnsurePR(ctx, n.RepoID, branch, idemKey, draft,
			fmt.Sprintf("[%s] Adapt %s (%s)", c.spec.ID, n.RepoID, phaseLabel),
			body,
		)
		if err != nil {
			return res, fmt.Errorf("ensure PR: %w", err)
		}
		res.Action = action
		res.HeadSHA = newSHA
		res.PRID = pr.ID
		res.PRURL = pr.URL
		return res, nil

	default:
		// Node is invalidated / non-ready: if remote currently has an open non-draft PR,
		// demote it back to draft unconditionally based on live remote state!
		if remote.OpenPR != nil && !remote.OpenPR.Draft {
			reason := string(n.Status)
			if n.ReviewFeedback != "" {
				reason = n.ReviewFeedback
			}
			idemKey := fmt.Sprintf("%s:%s:demote:%d", c.spec.ID, n.RepoID, st.LastSeq)
			pr, err := c.forge.EnsurePR(ctx, n.RepoID, branch, idemKey, true,
				fmt.Sprintf("[%s] [INVALIDATED - DRAFT] Adapt %s", c.spec.ID, n.RepoID),
				fmt.Sprintf("Demoted back to draft because node is currently `%s` (%s).", n.Status, reason),
			)
			if err != nil {
				return res, fmt.Errorf("demote PR to draft: %w", err)
			}
			res.Action = PublishDemoted
			res.HeadSHA = remote.HeadSHA
			res.PRID = pr.ID
			res.PRURL = pr.URL
		}
		return res, nil
	}
}

// buildPublishPRBody embeds the exact merge/tag prerequisite order, baseline
// verification resolution mode, topologically sorted rollout order, simultaneous
// cutover groups, and self-asserted override audit into the PR description.
func (c *Coordinator) buildPublishPRBody(st workflow.State, n *workflow.NodeState, phaseLabel, artifactID string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "ChangeSet: `%s`\nRepository: `%s`\nPhase: `%s`\nArtifact CAS: `%s`\n",
		st.ChangeSetID, n.RepoID, phaseLabel, artifactID)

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
			fmt.Fprintf(&b, "- Required deployment order (topologically sorted): `%s`\n", strings.Join(st.ContractMatrix.RolloutOrder, " -> "))
		}
		for _, grp := range st.ContractMatrix.SimultaneousGroups {
			fmt.Fprintf(&b, "- **Simultaneous cutover required** (both mixed directions incompatible): `[%s]`\n", strings.Join(grp, ", "))
		}
		for _, ov := range st.ContractMatrix.Overrides {
			fmt.Fprintf(&b, "- Override (self-asserted CLI operator `%s`) on edge `%s`: %s\n", ov.ApprovedBy, ov.Edge, ov.Reason)
		}
	}
	return b.String()
}
