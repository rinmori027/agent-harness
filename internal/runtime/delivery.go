package runtime

import (
	"context"
	"fmt"

	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/internal/workflow"
)

// SyncDelivery reconciles every pending task in the durable workflow State.Outbox
// against the configured delivery.Forge.
//
// Because Outbox tasks live in the event-sourced workflow.State (never in an
// ephemeral in-memory slice), crashes between committing NodeVerified /
// ReleaseCompleted / ReviewRejected / ChangeSetCanceled and calling Forge are
// automatically recovered on the next Open + Run/SyncDelivery. Combined with
// idempotent tree-matching PushBranch and idempotent EnsurePR/ClosePR, delivery
// survives crashes at every boundary without losing updates or deadlocking.
func (c *Coordinator) SyncDelivery(ctx context.Context) error {
	if c.forge == nil {
		return nil
	}
	st := c.State()
	if len(st.Outbox) == 0 {
		return nil
	}

	for _, repoID := range sortedMapKeys(st.Outbox) {
		task := st.Outbox[repoID]
		if task == nil {
			continue
		}
		n := st.Nodes[repoID]
		if n == nil {
			continue
		}
		branch := delivery.DeterministicBranch(c.spec.ID, repoID)

		switch task.Action {
		case workflow.OutboxDeliverDraft, workflow.OutboxDeliverReady:
			if task.ArtifactID == "" {
				continue
			}
			phase := "draft"
			draft := true
			if task.Action == workflow.OutboxDeliverReady {
				phase = "ready"
				draft = false
			}
			expectedOldSHA := currentExpectedHeadSHA(n, branch)
			commitMsg := fmt.Sprintf("harness(%s): %s update for %s (attempt %d)", c.spec.ID, phase, repoID, task.Attempt)
			newSHA, err := c.forge.PushBranch(ctx, repoID, branch, expectedOldSHA, n.BaselineCommit, task.ArtifactID, commitMsg)
			if err != nil {
				return fmt.Errorf("forge push %s (%s): %w", repoID, phase, err)
			}
			idemKey := fmt.Sprintf("%s:%s:%s:%s", c.spec.ID, repoID, phase, task.ArtifactID)
			pr, err := c.forge.EnsurePR(ctx, repoID, branch, idemKey, draft,
				fmt.Sprintf("[%s] Adapt %s (%s)", c.spec.ID, repoID, phase),
				fmt.Sprintf("Artifact: %s\nPhase: %s", task.ArtifactID, phase),
			)
			if err != nil {
				return fmt.Errorf("forge EnsurePR %s (%s): %w", repoID, phase, err)
			}
			if err := c.appendEvent(ctx, workflow.EventDeliveryRecorded, workflow.DeliveryRecordedPayload{
				RepoID:     repoID,
				Phase:      phase,
				PRID:       pr.ID,
				Branch:     branch,
				HeadSHA:    newSHA,
				ArtifactID: task.ArtifactID,
			}); err != nil {
				return err
			}

		case workflow.OutboxDemoteDraft:
			// Demote an invalidated Ready PR back to draft so reviewers cannot merge stale code.
			curHead := currentExpectedHeadSHA(n, branch)
			curArt := task.ArtifactID
			if curArt == "" && n.ReadyPR != nil {
				curArt = n.ReadyPR.ArtifactID
			}
			idemKey := fmt.Sprintf("%s:%s:demote:%d", c.spec.ID, repoID, st.LastSeq)
			pr, err := c.forge.EnsurePR(ctx, repoID, branch, idemKey, true,
				fmt.Sprintf("[%s] [INVALIDATED - DRAFT] Adapt %s", c.spec.ID, repoID),
				fmt.Sprintf("Demoted back to draft: %s", task.Reason),
			)
			if err != nil {
				return fmt.Errorf("forge demote PR %s: %w", repoID, err)
			}
			if err := c.appendEvent(ctx, workflow.EventDeliveryRecorded, workflow.DeliveryRecordedPayload{
				RepoID:     repoID,
				Phase:      "demoted",
				PRID:       pr.ID,
				Branch:     branch,
				HeadSHA:    curHead,
				ArtifactID: curArt,
			}); err != nil {
				return err
			}

		case workflow.OutboxClosePR:
			// Close active PR (if any) and delete remote harness branch idempotently.
			var prRef delivery.PRRef
			if n.ReadyPR != nil {
				prRef = delivery.PRRef{ID: n.ReadyPR.ID, Branch: n.ReadyPR.Branch, Draft: false}
			} else if n.DraftPR != nil {
				prRef = delivery.PRRef{ID: n.DraftPR.ID, Branch: n.DraftPR.Branch, Draft: true}
			}
			if prRef.ID != "" {
				if err := c.forge.ClosePR(ctx, repoID, prRef); err != nil {
					return fmt.Errorf("forge ClosePR %s: %w", repoID, err)
				}
			}
			if err := c.forge.DeleteBranch(ctx, repoID, branch); err != nil {
				return fmt.Errorf("forge DeleteBranch %s: %w", repoID, err)
			}
			if err := c.appendEvent(ctx, workflow.EventDeliveryRecorded, workflow.DeliveryRecordedPayload{
				RepoID: repoID,
				Phase:  "closed",
				PRID:   prRef.ID,
				Branch: branch,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func currentExpectedHeadSHA(n *workflow.NodeState, branch string) string {
	if n.ReadyPR != nil && n.ReadyPR.Branch == branch && n.ReadyPR.HeadSHA != "" {
		return n.ReadyPR.HeadSHA
	}
	if n.DraftPR != nil && n.DraftPR.Branch == branch && n.DraftPR.HeadSHA != "" {
		return n.DraftPR.HeadSHA
	}
	return ""
}
