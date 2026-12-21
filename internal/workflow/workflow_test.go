package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/internal/writer"
)

func mustEvent(t *testing.T, evType workflow.EventType, payload any) workflow.Event {
	t.Helper()
	ev, err := workflow.NewEvent(evType, payload)
	if err != nil {
		t.Fatalf("NewEvent(%s): %v", evType, err)
	}
	return ev
}

func mustApply(t *testing.T, s workflow.State, evType workflow.EventType, payload any) (workflow.State, []workflow.Effect) {
	t.Helper()
	next, effects, err := workflow.Apply(s, mustEvent(t, evType, payload))
	if err != nil {
		t.Fatalf("Apply(%s): %v", evType, err)
	}
	if v := workflow.CheckInvariants(next); len(v) > 0 {
		t.Fatalf("invariants violated after %s: %v", evType, v)
	}
	return next, effects
}

func sampleCreatePayload() workflow.ChangeSetCreatedPayload {
	// DAG: idl (external) -> sdk (agent) -> billing (agent) -> order (agent)
	//                                    -> worker (agent, independent branch of billing)
	return workflow.ChangeSetCreatedPayload{
		ChangeSetID: "cs-test-1",
		SpecDigest:  "sha256:spec",
		TopoOrder:   []string{"idl", "sdk", "billing", "order", "worker"},
		Nodes: []workflow.NodeInitSpec{
			{RepoID: "idl", Kind: workflow.KindExternal, InitialArtifact: "art-idl-v1", BaselineCommit: "base-idl"},
			{RepoID: "sdk", Kind: workflow.KindAgentManaged, Deps: []string{"idl"}, BaselineCommit: "base-sdk"},
			{RepoID: "billing", Kind: workflow.KindAgentManaged, Deps: []string{"idl", "sdk"}, BaselineCommit: "base-billing"},
			{RepoID: "order", Kind: workflow.KindAgentManaged, Deps: []string{"idl", "sdk", "billing"}, RuntimeDeps: []string{"billing"}, BaselineCommit: "base-order"},
			{RepoID: "worker", Kind: workflow.KindAgentManaged, Deps: []string{"idl", "sdk"}, BaselineCommit: "base-worker"},
		},
	}
}

func TestWorkflow_ContinuousSchedulingAndAgentUpstreamPropagation(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())

	// Initially only sdk is ready.
	if got := workflow.ReadyNodes(s); !slices.Equal(got, []string{"sdk"}) {
		t.Fatalf("initial ReadyNodes = %v, want [sdk]", got)
	}

	// Start & verify sdk.
	s, eff := mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{
		RepoID: "sdk", Attempt: 1, PinnedUpstreams: map[string]string{"idl": "art-idl-v1"},
	})
	if len(eff) != 1 || eff[0].Kind != workflow.EffectRunNode {
		t.Fatalf("expected EffectRunNode, got %+v", eff)
	}
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID: "sdk", Attempt: 1, ArtifactID: "art-sdk-v1",
	})

	// Both billing and worker are now ready immediately.
	if got := workflow.ReadyNodes(s); !slices.Equal(got, []string{"billing", "worker"}) {
		t.Fatalf("after sdk ReadyNodes = %v, want [billing worker]", got)
	}

	// Continuous scheduling (no wave barrier): start BOTH billing & worker,
	// finish billing while worker is still running -> order becomes ready IMMEDIATELY!
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "billing", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "worker", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "billing", Attempt: 1, ArtifactID: "art-billing-v1"})
	if got := workflow.ReadyNodes(s); !slices.Equal(got, []string{"order"}) {
		t.Fatalf("expected order ready immediately while worker still running, got %v", got)
	}
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "worker", Attempt: 1, ArtifactID: "art-worker-v1"})
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "order", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "order", Attempt: 1, ArtifactID: "art-order-v1"})

	// Now suppose human rejects sdk and sdk produces a NEW artifact art-sdk-v2:
	// AgentManaged upstream producing a new artifact MUST invalidate verified downstreams!
	s, _ = mustApply(t, s, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{
		RepoID: "sdk", Reviewer: "alice", Feedback: "add Retryable flag",
	})
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 2})
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID:     "sdk",
		Attempt:    2,
		ArtifactID: "art-sdk-v2",
		DownstreamImpacts: map[string]*workflow.ImpactSummary{
			"billing": {UpstreamRepoID: "sdk", UpstreamArtifactID: "art-sdk-v2", ChangedSymbols: []string{"Client.Call"}, ReferencedSymbols: []string{"Client.Call"}, HasSemanticRisk: true},
			"worker":  {UpstreamRepoID: "sdk", UpstreamArtifactID: "art-sdk-v2", HasSemanticRisk: false},
		},
	})

	for _, id := range []string{"billing", "order", "worker"} {
		if s.Nodes[id].Status != workflow.StatusReverifyRequired {
			t.Fatalf("expected downstream %s -> reverify_required after AgentManaged sdk update, got %s", id, s.Nodes[id].Status)
		}
	}
	if s.Nodes["billing"].PendingImpact == nil || !s.Nodes["billing"].PendingImpact.HasSemanticRisk {
		t.Fatalf("expected billing PendingImpact persisted with HasSemanticRisk=true, got %+v", s.Nodes["billing"].PendingImpact)
	}
}

func TestWorkflow_RunningNodeUpstreamDriftAndStaleAttemptFencing(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})

	// While sdk attempt 1 is running against idl-v1, idl-v2 arrives!
	s, _ = mustApply(t, s, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{
		RepoID: "idl", ArtifactID: "art-idl-v2",
	})

	// Late verify from sdk attempt 1 MUST NOT become verified; it must become reverify_required!
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID: "sdk", Attempt: 1, ArtifactID: "art-sdk-for-v1",
	})
	if s.Nodes["sdk"].Status != workflow.StatusReverifyRequired {
		t.Fatalf("expected sdk to transition to reverify_required due to upstream drift, got %s", s.Nodes["sdk"].Status)
	}

	// Start attempt 2 (pinned to idl-v2). Any stale event from attempt 1 must be rejected!
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 2})
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeCheckpointed, workflow.NodeCheckpointedPayload{
		RepoID: "sdk", Attempt: 1, Round: 1, WorkspaceCAS: "ws", ContinuationCAS: "cont",
	})); !errors.Is(err, workflow.ErrStaleAttempt) {
		t.Fatalf("expected ErrStaleAttempt for stale checkpoint, got %v", err)
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID: "sdk", Attempt: 1, ArtifactID: "art-stale",
	})); !errors.Is(err, workflow.ErrStaleAttempt) {
		t.Fatalf("expected ErrStaleAttempt for stale verify, got %v", err)
	}
}

func TestWorkflow_HumanReviewExitsAndTransactionalReleaseRollback(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, workflow.ChangeSetCreatedPayload{
		ChangeSetID: "cs-rel",
		TopoOrder:   []string{"idl", "sdk", "order"},
		Nodes: []workflow.NodeInitSpec{
			{RepoID: "idl", Kind: workflow.KindExternal, InitialArtifact: "art-idl-v1"},
			{RepoID: "sdk", Kind: workflow.KindAgentManaged, Deps: []string{"idl"}},
			{RepoID: "order", Kind: workflow.KindAgentManaged, Deps: []string{"idl", "sdk"}},
		},
	})

	// sdk -> blocked -> GapResolved -> stale -> verified
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventNodeBlocked, workflow.NodeBlockedPayload{RepoID: "sdk", Attempt: 1, Reason: "missing field in idl"})
	s, _ = mustApply(t, s, workflow.EventGapResolved, workflow.GapResolvedPayload{RepoID: "sdk", Note: "idl updated"})
	if s.Nodes["sdk"].Status != workflow.StatusStale {
		t.Fatalf("expected stale after GapResolved, got %s", s.Nodes["sdk"].Status)
	}
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 2})
	s, _ = mustApply(t, s, workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{
		RepoID: "sdk", Attempt: 2, ArtifactID: "art-sdk-v1", Reason: "constant changed",
	})
	// Cannot start release while sdk is needs_attention.
	if workflow.AllReadyForRelease(s) {
		t.Fatal("expected AllReadyForRelease=false when sdk is needs_attention")
	}
	s, _ = mustApply(t, s, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{RepoID: "sdk", Reviewer: "bob"})
	if s.Nodes["sdk"].Status != workflow.StatusVerified {
		t.Fatalf("expected verified after ReviewApproved, got %s", s.Nodes["sdk"].Status)
	}

	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "order", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "order", Attempt: 1, ArtifactID: "art-order-v1"})

	// Start Release #1: sdk passes with new artifact art-sdk-rel1, then order FAILS!
	// Transactional rollback MUST restore sdk & order to verified AND restore sdk's pre-release artifact
	// so order.PinnedUpstreams["sdk"] stays aligned (Invariant I1)!
	s, _ = mustApply(t, s, workflow.EventReleaseStarted, workflow.ReleaseStartedPayload{Version: "v0.2.0"})
	s, _ = mustApply(t, s, workflow.EventReleaseNodePassed, workflow.ReleaseNodePassedPayload{
		RepoID: "sdk", ReleaseAttempt: 1, ArtifactID: "art-sdk-rel1", PublishedVersion: "v0.2.0",
	})
	s, _ = mustApply(t, s, workflow.EventReleaseFailed, workflow.ReleaseFailedPayload{
		ReleaseAttempt: 1, FailedRepoID: "order", Reason: "go.mod mismatch",
	})
	if s.Nodes["sdk"].Status != workflow.StatusVerified || s.Nodes["order"].Status != workflow.StatusVerified {
		t.Fatalf("expected rollback to verified, got sdk=%s order=%s", s.Nodes["sdk"].Status, s.Nodes["order"].Status)
	}
	if s.Nodes["sdk"].ActiveArtifactID != "art-sdk-v1" {
		t.Fatalf("expected rollback of sdk active artifact to art-sdk-v1, got %s", s.Nodes["sdk"].ActiveArtifactID)
	}

	// Release #2 succeeds completely -> ready_to_merge + EffectDeliverReady!
	s, _ = mustApply(t, s, workflow.EventReleaseStarted, workflow.ReleaseStartedPayload{Version: "v0.2.0"})
	s, _ = mustApply(t, s, workflow.EventReleaseNodePassed, workflow.ReleaseNodePassedPayload{
		RepoID: "sdk", ReleaseAttempt: 2, ArtifactID: "art-sdk-rel2", PublishedVersion: "v0.2.0",
	})
	s, _ = mustApply(t, s, workflow.EventReleaseNodePassed, workflow.ReleaseNodePassedPayload{
		RepoID: "order", ReleaseAttempt: 2, ArtifactID: "art-order-rel2",
	})
	s, _ = mustApply(t, s, workflow.EventReleaseCompleted, workflow.ReleaseCompletedPayload{
		ReleaseAttempt: 2,
		ContractMatrix: &workflow.ContractSummary{Passed: true},
	})
	if s.Status != workflow.ChangeSetCompleted {
		t.Fatalf("expected completed, got %s", s.Status)
	}
	if s.Nodes["sdk"].Status != workflow.StatusReadyToMerge || s.Nodes["order"].Status != workflow.StatusReadyToMerge {
		t.Fatalf("expected sdk and order ready_to_merge, got sdk=%s order=%s", s.Nodes["sdk"].Status, s.Nodes["order"].Status)
	}

	// MainAdvanced on sdk MUST pull BOTH sdk and order out of ready_to_merge
	// (reverify-first for sdk, reverify_required for order)!
	s, _ = mustApply(t, s, workflow.EventMainAdvanced, workflow.MainAdvancedPayload{
		RepoID: "sdk", NewBaseCommit: "new-main-sha",
	})
	if s.Status != workflow.ChangeSetActive {
		t.Fatalf("expected active after MainAdvanced, got %s", s.Status)
	}
	if s.Nodes["sdk"].Status != workflow.StatusReverifyRequired || s.Nodes["order"].Status != workflow.StatusReverifyRequired {
		t.Fatalf("expected sdk=reverify_required order=reverify_required after MainAdvanced, got sdk=%s order=%s",
			s.Nodes["sdk"].Status, s.Nodes["order"].Status)
	}
}

func TestWorkflow_ExternalTransitivePropagationAndContractFeedback(t *testing.T) {
	// 1. External A -> External B -> Agent C transitive chain propagation.
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, workflow.ChangeSetCreatedPayload{
		ChangeSetID: "cs-trans-fb",
		TopoOrder:   []string{"extA", "extB", "agentC"},
		Nodes: []workflow.NodeInitSpec{
			{RepoID: "extA", Kind: workflow.KindExternal, InitialArtifact: "art-a1"},
			{RepoID: "extB", Kind: workflow.KindExternal, Deps: []string{"extA"}, InitialArtifact: "art-b1"},
			{RepoID: "agentC", Kind: workflow.KindAgentManaged, Deps: []string{"extB"}},
		},
	})
	if !slices.Equal(s.Nodes["agentC"].TransitiveDeps, []string{"extA", "extB"}) {
		t.Fatalf("expected agentC transitive deps [extA extB], got %v", s.Nodes["agentC"].TransitiveDeps)
	}
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "agentC", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "agentC", Attempt: 1, ArtifactID: "art-c1"})

	// Update extA (through External extB) -> agentC MUST become reverify_required!
	s, _ = mustApply(t, s, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "extA", ArtifactID: "art-a2"})
	if s.Nodes["agentC"].Status != workflow.StatusReverifyRequired {
		t.Fatalf("expected reverify_required after extA update through extB, got %s", s.Nodes["agentC"].Status)
	}

	// Re-verify agentC, then send EventContractFeedback -> transitions to stale preserving ResumeWorkspaceCAS!
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "agentC", Attempt: 2, ReverifyOnly: true})
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "agentC", Attempt: 2, ArtifactID: "art-c2"})
	s, _ = mustApply(t, s, workflow.EventContractFeedback, workflow.ContractFeedbackPayload{
		RepoID:   "agentC",
		Edge:     "agentC->billing",
		Feedback: "HTTP 400: missing X-Tenant-ID header",
	})
	if s.Nodes["agentC"].Status != workflow.StatusStale {
		t.Fatalf("expected stale after EventContractFeedback, got %s", s.Nodes["agentC"].Status)
	}
	if s.Nodes["agentC"].ResumeWorkspaceCAS != "art-c2" || !strings.Contains(s.Nodes["agentC"].ReviewFeedback, "X-Tenant-ID") {
		t.Fatalf("expected preserved workspace & feedback, got ws=%q fb=%q",
			s.Nodes["agentC"].ResumeWorkspaceCAS, s.Nodes["agentC"].ReviewFeedback)
	}

	// Cancel rejects all further transitions!
	s, _ = mustApply(t, s, workflow.EventChangeSetCanceled, workflow.ChangeSetCanceledPayload{Reason: "aborted"})
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{
		RepoID: "agentC", Attempt: 3,
	})); !errors.Is(err, workflow.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition after cancel, got %v", err)
	}
}

func TestWorkflow_RandomizedModelInvariants(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		rng := rand.New(rand.NewSource(seed))
		var (
			s       workflow.State
			history []workflow.Event
			artSeq  int
		)
		nextArt := func(prefix string) string {
			artSeq++
			return fmt.Sprintf("art-%s-%d", prefix, artSeq)
		}

		initEv := mustEvent(t, workflow.EventChangeSetCreated, sampleCreatePayload())
		initEv.Seq = 1
		var err error
		s, _, err = workflow.Apply(s, initEv)
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, initEv)

		agentNodes := []string{"sdk", "billing", "order", "worker"}
		for step := 0; step < 200; step++ {
			id := agentNodes[rng.Intn(len(agentNodes))]
			n := s.Nodes[id]
			var ev workflow.Event
			switch rng.Intn(15) {
			case 0:
				ev = mustEvent(t, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{
					RepoID: "idl", ArtifactID: nextArt("idl"),
				})
			case 1, 2:
				ev = mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{
					RepoID: id, Attempt: n.Attempt + 1,
				})
			case 3:
				ev = mustEvent(t, workflow.EventNodeCheckpointed, workflow.NodeCheckpointedPayload{
					RepoID: id, Attempt: n.Attempt, Round: 1, WorkspaceCAS: nextArt("ws"), ContinuationCAS: nextArt("cont"),
				})
			case 4, 5:
				// Deliberately test both current attempt and stale attempt (-1)
				att := n.Attempt
				if rng.Intn(4) == 0 && att > 1 {
					att--
				}
				ev = mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
					RepoID: id, Attempt: att, ArtifactID: nextArt(id),
				})
			case 6:
				ev = mustEvent(t, workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{
					RepoID: id, Attempt: n.Attempt, ArtifactID: nextArt(id), Reason: "semantic risk",
				})
			case 7:
				ev = mustEvent(t, workflow.EventNodeReverifyFailed, workflow.NodeReverifyFailedPayload{
					RepoID: id, Attempt: n.Attempt, Feedback: "compile failed",
				})
			case 8:
				ev = mustEvent(t, workflow.EventNodeBlocked, workflow.NodeBlockedPayload{
					RepoID: id, Attempt: n.Attempt, Reason: "gap",
				})
			case 9:
				ev = mustEvent(t, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{RepoID: id})
			case 10:
				ev = mustEvent(t, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: id, Feedback: "fix"})
			case 11:
				ev = mustEvent(t, workflow.EventGapResolved, workflow.GapResolvedPayload{RepoID: id})
			case 12:
				ev = mustEvent(t, workflow.EventMainAdvanced, workflow.MainAdvancedPayload{RepoID: id, NewBaseCommit: nextArt("main")})
			case 13:
				if s.Release == nil || !s.Release.InFlight {
					ev = mustEvent(t, workflow.EventReleaseStarted, workflow.ReleaseStartedPayload{Version: "v0.2.0"})
				} else if rng.Intn(3) == 0 {
					ev = mustEvent(t, workflow.EventReleaseFailed, workflow.ReleaseFailedPayload{ReleaseAttempt: s.Release.Attempt, Reason: "boom"})
				} else {
					ev = mustEvent(t, workflow.EventReleaseNodePassed, workflow.ReleaseNodePassedPayload{
						RepoID: id, ReleaseAttempt: s.Release.Attempt, ArtifactID: nextArt("rel-" + id),
					})
				}
			case 14:
				ev = mustEvent(t, workflow.EventContractFeedback, workflow.ContractFeedbackPayload{
					RepoID: id, Edge: id + "->billing", Feedback: "HTTP 400",
				})
			}

			ev.Seq = s.LastSeq + 1
			next, _, applyErr := workflow.Apply(s, ev)
			if applyErr != nil {
				// Illegal transitions must not mutate s!
				continue
			}
			if violations := workflow.CheckInvariants(next); len(violations) > 0 {
				t.Fatalf("seed=%d step=%d event=%s violated invariants: %v", seed, step, ev.Type, violations)
			}
			s = next
			history = append(history, ev)
		}

		// Fold(history) must be bit-for-bit identical to incremental Apply state!
		folded, err := workflow.Fold(history)
		if err != nil {
			t.Fatalf("seed=%d Fold failed: %v", seed, err)
		}
		if !reflect.DeepEqual(s, folded) {
			t.Fatalf("seed=%d Fold(history) diverged from incremental State", seed)
		}
	}
}

func TestFileJournal_AppendLoadTornTailCorruptionAndFlock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	j, err := workflow.OpenFileJournal(dir)
	if err != nil {
		t.Fatalf("OpenFileJournal: %v", err)
	}

	// Second concurrent opener MUST fail with writer.ErrBusy!
	if _, busyErr := workflow.OpenFileJournal(dir); !errors.Is(busyErr, writer.ErrBusy) {
		t.Fatalf("expected writer.ErrBusy on concurrent FileJournal open, got %v", busyErr)
	}

	ev1, err := j.Append(ctx, mustEvent(t, workflow.EventChangeSetCreated, sampleCreatePayload()))
	if err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	ev2, err := j.Append(ctx, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1}))
	if err != nil {
		t.Fatalf("Append 2: %v", err)
	}
	if ev1.Seq != 1 || ev2.Seq != 2 {
		t.Fatalf("unexpected seqs: %d, %d", ev1.Seq, ev2.Seq)
	}
	journalPath := j.Path()
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate mid-write SIGKILL torn tail (partial line without newline).
	f, err := os.OpenFile(journalPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("000000ff deadbeef {\"partial\":"); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// Reopening MUST recover cleanly by truncating the torn tail and preserving ev1 & ev2!
	j2, err := workflow.OpenFileJournal(dir)
	if err != nil {
		t.Fatalf("OpenFileJournal after torn tail: %v", err)
	}
	events, err := j2.Load(ctx)
	if err != nil {
		t.Fatalf("Load after torn tail: %v", err)
	}
	if len(events) != 2 || events[0].Seq != 1 || events[1].Seq != 2 {
		t.Fatalf("expected 2 recovered events, got %d", len(events))
	}
	// Subsequent append must get seq 3 cleanly.
	ev3, err := j2.Append(ctx, mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID: "sdk", Attempt: 1, ArtifactID: "art-sdk-1",
	}))
	if err != nil || ev3.Seq != 3 {
		t.Fatalf("Append 3 after recovery: ev=%+v err=%v", ev3, err)
	}
	_ = j2.Close()

	// Now corrupt a byte in the MIDDLE of record 1 (not the tail) -> MUST fail closed with ErrJournalCorrupt!
	raw, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[25] ^= 0xFF
	if err := os.WriteFile(journalPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.OpenFileJournal(dir); !errors.Is(err, workflow.ErrJournalCorrupt) {
		t.Fatalf("expected ErrJournalCorrupt on middle-of-journal corruption, got %v", err)
	}
}

func TestWorkflow_NewAttemptNeverInheritsPreviousCheckpoint(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventNodeCheckpointed, workflow.NodeCheckpointedPayload{
		RepoID: "sdk", Attempt: 1, Round: 2, Phase: "done", WorkspaceCAS: "ws-a1", ContinuationCAS: "cont-a1",
	})
	s, _ = mustApply(t, s, workflow.EventNodeFailed, workflow.NodeFailedPayload{RepoID: "sdk", Attempt: 1, Reason: "exhausted rounds"})
	if got := s.Nodes["sdk"].ResumeWorkspaceCAS; got != "ws-a1" {
		t.Fatalf("failed attempt must preserve its workspace for the next attempt, got %q", got)
	}
	s, _ = mustApply(t, s, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: "sdk", Feedback: "use TenantID from input"})
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 2})

	n := s.Nodes["sdk"]
	if n.LastCheckpoint != nil {
		t.Fatalf("attempt 2 inherited attempt 1 checkpoint: %+v", n.LastCheckpoint)
	}
	if n.ResumeWorkspaceCAS != "ws-a1" || n.ReviewFeedback == "" {
		t.Fatalf("attempt 2 must keep the preserved workspace and review feedback, got %+v", n)
	}
}

func TestWorkflow_ModelCallAdmissionsFoldAndRejectStaleAttempts(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	admit := func(s workflow.State, repo string, attempt int) (workflow.State, error) {
		next, _, err := workflow.Apply(s, mustEvent(t, workflow.EventModelCallAdmitted, workflow.ModelCallAdmittedPayload{RepoID: repo, Attempt: attempt}))
		return next, err
	}
	if _, err := admit(s, "sdk", 1); !errors.Is(err, workflow.ErrStaleAttempt) {
		t.Fatalf("admission for a non-running node must be rejected, got %v", err)
	}
	if _, err := admit(s, "idl", 0); !errors.Is(err, workflow.ErrStaleAttempt) {
		t.Fatalf("admission for an external node must be rejected, got %v", err)
	}
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})
	var err error
	for i := 0; i < 3; i++ {
		if s, err = admit(s, "sdk", 1); err != nil {
			t.Fatalf("admit #%d: %v", i+1, err)
		}
	}
	if _, err := admit(s, "sdk", 2); !errors.Is(err, workflow.ErrStaleAttempt) {
		t.Fatalf("admission for another attempt must be rejected, got %v", err)
	}
	s, _ = mustApply(t, s, workflow.EventNodeFailed, workflow.NodeFailedPayload{RepoID: "sdk", Attempt: 1, Reason: "x"})
	s, _ = mustApply(t, s, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: "sdk", Feedback: "retry"})
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 2})
	if s, err = admit(s, "sdk", 2); err != nil {
		t.Fatal(err)
	}
	// Counts accumulate across attempts: the pool is ChangeSet-wide.
	if s.ModelCalls["sdk"] != 4 || s.TotalModelCalls() != 4 {
		t.Fatalf("expected 4 admitted calls across attempts, got %v", s.ModelCalls)
	}
	cp := s.Clone()
	cp.ModelCalls["sdk"] = 99
	if s.ModelCalls["sdk"] != 4 {
		t.Fatal("Clone must deep-copy ModelCalls")
	}
}

func TestReadJournalSnapshot_LockFreeAndNeverRepairs(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	if _, err := workflow.ReadJournalSnapshot(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing journal must report ErrNotExist, got %v", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("snapshot read must not create files, found %d", len(entries))
	}

	j, err := workflow.OpenFileJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = j.Close() }()
	if _, err := j.Append(ctx, mustEvent(t, workflow.EventChangeSetCreated, sampleCreatePayload())); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(ctx, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})); err != nil {
		t.Fatal(err)
	}

	// Works while the writer holds the lock.
	events, err := workflow.ReadJournalSnapshot(dir)
	if err != nil || len(events) != 2 {
		t.Fatalf("snapshot under live writer: events=%d err=%v", len(events), err)
	}

	// An in-flight (torn) append is ignored, and the file is left untouched.
	f, err := os.OpenFile(j.Path(), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("000000ff deadbeef {\"partial\":"); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	before, _ := os.Stat(j.Path())
	events, err = workflow.ReadJournalSnapshot(dir)
	if err != nil || len(events) != 2 {
		t.Fatalf("snapshot with torn tail: events=%d err=%v", len(events), err)
	}
	after, _ := os.Stat(j.Path())
	if before.Size() != after.Size() {
		t.Fatalf("snapshot reader must never truncate: %d -> %d", before.Size(), after.Size())
	}
}
