package workflow_test

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/secacy/agent-harness/internal/workflow"
)

func TestWorkflow_LeakageLedgerAndInvariantI10(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())

	// Exposure on non-running node must fail closed with ErrStaleAttempt.
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventFeedbackExposed, workflow.FeedbackExposedPayload{
		RepoID: "sdk", Attempt: 1, Examples: []string{"frozen_v2_tenant_test.go"}, Granularity: "names_only",
	})); !errors.Is(err, workflow.ErrStaleAttempt) {
		t.Fatalf("expected ErrStaleAttempt for non-running node exposure, got %v", err)
	}

	// Attempt 1 starts, exposes fixed example "ex-1", then fails.
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventFeedbackExposed, workflow.FeedbackExposedPayload{
		RepoID: "sdk", Attempt: 1, Examples: []string{"ex-1"}, Granularity: "names_only",
	})
	if s.FeedbackExposure["sdk"]["ex-1"] != 1 {
		t.Fatalf("expected exposure=1, got %v", s.FeedbackExposure)
	}
	s, _ = mustApply(t, s, workflow.EventNodeFailed, workflow.NodeFailedPayload{RepoID: "sdk", Attempt: 1, Reason: "failed"})
	s, _ = mustApply(t, s, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: "sdk", Feedback: "retry"})

	// Attempt 2 starts: exposure MUST persist across node lineage (NOT reset!).
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 2})
	if s.FeedbackExposure["sdk"]["ex-1"] != 1 {
		t.Fatalf("exposure must persist across attempts, got %v", s.FeedbackExposure)
	}

	// Attempt 2 CANNOT verify using exposed example "ex-1" (Invariant I10)!
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID:        "sdk",
		Attempt:       2,
		ArtifactID:    "art-sdk-2",
		FixedExamples: []string{"ex-1"},
	})); !errors.Is(err, workflow.ErrInvalidTransition) {
		t.Fatalf("expected I10 ErrInvalidTransition when verifying with exposed example, got %v", err)
	}

	// Attempt 2 CAN verify using an UNEXPOSED fresh example "ex-2", or route to needs_attention!
	sNext, _ := mustApply(t, s, workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{
		RepoID: "sdk", Attempt: 2, ArtifactID: "art-sdk-2", Reason: "I10: ex-1 was exposed in lineage",
	})
	sNext, _ = mustApply(t, sNext, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{
		RepoID: "sdk", Reviewer: "human",
	})
	if sNext.Nodes["sdk"].Status != workflow.StatusVerified {
		t.Fatalf("human approval should promote needs_attention -> verified, got %s", sNext.Nodes["sdk"].Status)
	}

	// Alternatively verifying with fresh unexposed example "ex-2" succeeds.
	sFresh, _ := mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID:        "sdk",
		Attempt:       2,
		ArtifactID:    "art-sdk-2",
		FixedExamples: []string{"ex-2"},
	})
	if sFresh.Nodes["sdk"].Status != workflow.StatusVerified {
		t.Fatalf("expected verified with unexposed ex-2, got %s", sFresh.Nodes["sdk"].Status)
	}
}

func TestWorkflow_RandomizedI10LeakageLedger(t *testing.T) {
	examples := []string{"ex-alpha", "ex-beta", "ex-gamma"}
	for seed := int64(1); seed <= 12; seed++ {
		rng := rand.New(rand.NewSource(seed + 1000))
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
		for step := 0; step < 250; step++ {
			id := agentNodes[rng.Intn(len(agentNodes))]
			n := s.Nodes[id]
			var ev workflow.Event
			switch rng.Intn(12) {
			case 0:
				ev = mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{
					RepoID: id, Attempt: n.Attempt + 1,
				})
			case 1, 2:
				// Expose a random fixed example during running attempt.
				ex := examples[rng.Intn(len(examples))]
				ev = mustEvent(t, workflow.EventFeedbackExposed, workflow.FeedbackExposedPayload{
					RepoID: id, Attempt: n.Attempt, Examples: []string{ex}, Granularity: "names_only",
				})
			case 3, 4:
				// Attempt to verify relying on a random fixed example (some exposed, some fresh).
				ex := examples[rng.Intn(len(examples))]
				ev = mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
					RepoID: id, Attempt: n.Attempt, ArtifactID: nextArt(id), FixedExamples: []string{ex},
				})
			case 5:
				ev = mustEvent(t, workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{
					RepoID: id, Attempt: n.Attempt, ArtifactID: nextArt(id), Reason: "I10 fallback",
				})
			case 6:
				ev = mustEvent(t, workflow.EventNodeFailed, workflow.NodeFailedPayload{
					RepoID: id, Attempt: n.Attempt, Reason: "failed",
				})
			case 7:
				ev = mustEvent(t, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{RepoID: id})
			case 8:
				ev = mustEvent(t, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: id, Feedback: "fix"})
			case 9:
				ev = mustEvent(t, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{
					RepoID: "idl", ArtifactID: nextArt("idl"),
				})
			case 10:
				ev = mustEvent(t, workflow.EventNodeReverifyFailed, workflow.NodeReverifyFailedPayload{
					RepoID: id, Attempt: n.Attempt, Feedback: "reverify failed",
				})
			case 11:
				ev = mustEvent(t, workflow.EventReleaseStarted, workflow.ReleaseStartedPayload{Version: "v0.2.0"})
			}

			ev.Seq = s.LastSeq + 1
			next, _, applyErr := workflow.Apply(s, ev)
			if applyErr != nil {
				continue
			}
			if violations := workflow.CheckInvariants(next); len(violations) > 0 {
				t.Fatalf("seed=%d step=%d event=%s violated invariants: %v", seed, step, ev.Type, violations)
			}
			s = next
			history = append(history, ev)
		}

		folded, err := workflow.Fold(history)
		if err != nil {
			t.Fatalf("seed=%d Fold failed: %v", seed, err)
		}
		if !reflect.DeepEqual(s, folded) {
			t.Fatalf("seed=%d Fold diverged from incremental State", seed)
		}
	}
}

func TestHumanApprovalAfterExposedReverification(t *testing.T) {
	var s workflow.State
	apply := func(kind workflow.EventType, p any) {
		s, _ = mustApply(t, s, kind, p)
		if err := workflow.CheckInvariants(s); err != nil {
			t.Fatal(err)
		}
	}
	apply(workflow.EventChangeSetCreated, sampleCreatePayload())
	apply(workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})
	apply(workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: 1, ArtifactID: "sdk1", FixedExamples: []string{"ex"}})
	apply(workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "idl", ArtifactID: "idl2"})
	if n := s.Nodes["sdk"]; n.Status != workflow.StatusReverifyRequired || len(n.VerifiedFixedExamples) != 0 {
		t.Fatal(n)
	}
	apply(workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 2})
	apply(workflow.EventFeedbackExposed, workflow.FeedbackExposedPayload{RepoID: "sdk", Attempt: 2, Examples: []string{"ex"}, Granularity: "names_only"})
	apply(workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{RepoID: "sdk", Attempt: 2, ArtifactID: "sdk1", Reason: "exposed"})
	apply(workflow.EventReviewApproved, workflow.ReviewApprovedPayload{RepoID: "sdk", Reviewer: "operator"})
	if n := s.Nodes["sdk"]; n.Status != workflow.StatusVerified || len(n.VerifiedFixedExamples) != 0 || s.FeedbackExposure["sdk"]["ex"] != 1 {
		t.Fatal(n)
	}
}

func TestCounterexampleValuesSurviveReverification(t *testing.T) {
	s, _ := mustApply(t, workflow.State{}, workflow.EventChangeSetCreated, sampleCreatePayload())
	for i, v := range []string{"a", "b"} {
		s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: i + 1})
		s, _ = mustApply(t, s, workflow.EventNodeGateReported, workflow.NodeGateReportedPayload{RepoID: "sdk", Attempt: i + 1, Round: 1, FeedbackLiterals: []string{v}})
		s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: i + 1, ArtifactID: "sdk" + v})
		s, _ = mustApply(t, s, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "idl", ArtifactID: "idl" + v})
	}
	if !reflect.DeepEqual(s.Nodes["sdk"].FeedbackLiterals, []string{"a", "b"}) {
		t.Fatal(s.Nodes["sdk"].FeedbackLiterals)
	}
}
