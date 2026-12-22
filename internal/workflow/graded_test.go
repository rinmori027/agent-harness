package workflow_test

import (
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/workflow"
)

// allVerified drives the sample DAG to every agent node verified.
func allVerified(t *testing.T) workflow.State {
	t.Helper()
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	for _, id := range []string{"sdk", "billing", "order", "worker"} {
		s = startNode(t, s, id, false)
		s = verifyNode(t, s, id, "art-"+id+"-1", "")
	}
	return s
}

func none(up, art string) *workflow.ImpactSummary {
	return &workflow.ImpactSummary{UpstreamRepoID: up, UpstreamArtifactID: art, Grade: workflow.GradeNone, Cutoff: true}
}

func ingestIDL(t *testing.T, s workflow.State, art string, impacts map[string]*workflow.ImpactSummary) workflow.State {
	t.Helper()
	s, _ = mustApply(t, s, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "idl", ArtifactID: art, DownstreamImpacts: impacts})
	return s
}

func TestGraded_CutoffChainsThroughAReverifiedUpstreamAndKeepsI9(t *testing.T) {
	s := allVerified(t)
	// idl changes a body only sdk reaches; billing/order/worker reach nothing
	// that changed but must wait for sdk (their builds include it).
	s = ingestIDL(t, s, "art-idl-2", map[string]*workflow.ImpactSummary{
		"sdk":     {UpstreamRepoID: "idl", UpstreamArtifactID: "art-idl-2", Grade: workflow.GradeBehavior, EvidenceTargets: []string{"idl.Encode"}},
		"billing": none("idl", "art-idl-2"), "order": none("idl", "art-idl-2"), "worker": none("idl", "art-idl-2"),
	})
	if st := s.Nodes["sdk"].Status; st != workflow.StatusReverifyRequired {
		t.Fatalf("sdk = %s", st)
	}
	for _, id := range []string{"billing", "order", "worker"} {
		n := s.Nodes[id]
		if n.Status != workflow.StatusReverifyRequired || !n.CutoffPending || n.PinnedUpstreams["idl"] != "art-idl-2" {
			t.Fatalf("%s must wait for sdk as a deferred cutoff: %s pending=%v pin=%s", id, n.Status, n.CutoffPending, n.PinnedUpstreams["idl"])
		}
	}
	if ready := workflow.ReadyNodes(s); !slices.Equal(ready, []string{"sdk"}) {
		t.Fatalf("only sdk may run, got %v", ready)
	}

	// sdk is re-verified (new artifact): only worker reaches what changed.
	s = startNode(t, s, "sdk", false)
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: 2, ArtifactID: "art-sdk-2", EvidenceCovered: true,
		DownstreamImpacts: map[string]*workflow.ImpactSummary{
			"billing": none("sdk", "art-sdk-2"), "order": none("sdk", "art-sdk-2"),
			"worker": {UpstreamRepoID: "sdk", UpstreamArtifactID: "art-sdk-2", Grade: workflow.GradeBehavior,
				BehaviorReached: []string{"sdk.rate"}, EvidenceTargets: []string{"sdk.rate"}, Paths: []string{"worker.Run -> sdk.Rate -> sdk.rate"}},
		}})
	for _, id := range []string{"billing", "order"} {
		n := s.Nodes[id]
		if n.Status != workflow.StatusVerified || n.CutoffPending || n.PinnedUpstreams["sdk"] != "art-sdk-2" {
			t.Fatalf("%s must be cut off (verified, re-pinned): %s pin=%s", id, n.Status, n.PinnedUpstreams["sdk"])
		}
		want := []workflow.CutoffRecord{{EvidenceKind: "reachability", Upstream: "idl", From: "art-idl-v1", To: "art-idl-2"}, {EvidenceKind: "reachability", Upstream: "sdk", From: "art-sdk-1", To: "art-sdk-2"}}
		if !reflect.DeepEqual(n.Cutoffs, want) {
			t.Fatalf("%s cutoff records = %+v", id, n.Cutoffs)
		}
	}
	w := s.Nodes["worker"]
	if w.Status != workflow.StatusReverifyRequired || w.CutoffPending || w.PendingImpact.Grade != workflow.GradeBehavior {
		t.Fatalf("worker must be re-verified with a behavior obligation: %s %+v", w.Status, w.PendingImpact)
	}
	if inv := s.Invalidation; inv.EarlyCutoffs != 2 || inv.GradeNone != 5 || inv.GradeBehavior != 2 || inv.EvidenceCovered != 1 {
		t.Fatalf("invalidation stats = %+v", *inv)
	}
	if workflow.AllReadyForRelease(s) {
		t.Fatal("worker still needs re-verification")
	}
	if v := workflow.CheckInvariants(s); len(v) != 0 {
		t.Fatalf("invariants: %v", v)
	}

	// A re-verification resets the gated pins and clears the cutoff records.
	s = startNode(t, s, "worker", false)
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "worker", Attempt: 2, ArtifactID: "art-worker-1", EvidenceCovered: true})
	if s.Nodes["worker"].VerifiedPins["sdk"] != "art-sdk-2" || len(s.Nodes["worker"].Cutoffs) != 0 {
		t.Fatalf("worker verified pins = %v cutoffs=%v", s.Nodes["worker"].VerifiedPins, s.Nodes["worker"].Cutoffs)
	}
	if !workflow.AllReadyForRelease(s) {
		t.Fatal("after cutoffs + one confirmation per obligation the ChangeSet must be releasable")
	}

	// I9 catches a silent re-pin.
	bad := s.Clone()
	bad.Nodes["order"].PinnedUpstreams["sdk"] = "art-sdk-9"
	bad.Nodes["sdk"].ActiveArtifactID = "art-sdk-9"
	found := false
	for _, v := range workflow.CheckInvariants(bad) {
		found = found || strings.HasPrefix(v, "I9:")
	}
	if !found {
		t.Fatalf("I9 must flag a verified pin that was neither gated nor cut off: %v", workflow.CheckInvariants(bad))
	}
}

func TestGraded_DeferredCutoffSettlesWhenUpstreamArtifactIsUnchanged(t *testing.T) {
	s := allVerified(t)
	s = ingestIDL(t, s, "art-idl-2", map[string]*workflow.ImpactSummary{
		"sdk":     {UpstreamRepoID: "idl", UpstreamArtifactID: "art-idl-2", Grade: workflow.GradeAPI},
		"billing": none("idl", "art-idl-2"), "order": none("idl", "art-idl-2"), "worker": none("idl", "art-idl-2"),
	})
	s = startNode(t, s, "sdk", false)
	s = verifyNode(t, s, "sdk", "art-sdk-1", "") // same artifact: nothing moved downstream
	for _, id := range []string{"billing", "order", "worker"} {
		if st := s.Nodes[id].Status; st != workflow.StatusVerified {
			t.Fatalf("%s = %s, want verified via settled cutoff", id, st)
		}
	}
	if !workflow.AllReadyForRelease(s) || s.Invalidation.EarlyCutoffs != 3 {
		t.Fatalf("releasable=%v stats=%+v", workflow.AllReadyForRelease(s), *s.Invalidation)
	}
}

func TestGraded_CutoffRefusedWhenUnsafe(t *testing.T) {
	s := allVerified(t)
	s = ingestIDL(t, s, "art-idl-2", map[string]*workflow.ImpactSummary{
		"sdk": {UpstreamRepoID: "idl", UpstreamArtifactID: "art-idl-2", Grade: workflow.GradeAPI},
		// a grade-none impact computed for ANOTHER artifact is never trusted.
		"billing": none("idl", "art-idl-OTHER"),
		// an unknown grade is fail-closed.
		"order": {UpstreamRepoID: "idl", UpstreamArtifactID: "art-idl-2", Grade: workflow.GradeUnknown, HasSemanticRisk: true},
		// worker gets none, but a later behavior change through sdk wins.
		"worker": none("idl", "art-idl-2"),
	})
	for _, id := range []string{"billing", "order"} {
		if n := s.Nodes[id]; n.Status != workflow.StatusReverifyRequired || n.CutoffPending {
			t.Fatalf("%s = %s pending=%v, want plain reverify_required", id, n.Status, n.CutoffPending)
		}
	}
	s = startNode(t, s, "sdk", false)
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: 2, ArtifactID: "art-sdk-2", DownstreamImpacts: map[string]*workflow.ImpactSummary{
		"worker": {UpstreamRepoID: "sdk", UpstreamArtifactID: "art-sdk-2", Grade: workflow.GradeBehavior, EvidenceTargets: []string{"sdk.rate"}},
	}})
	if n := s.Nodes["worker"]; n.Status != workflow.StatusReverifyRequired || n.CutoffPending || n.PendingImpact == nil {
		t.Fatalf("worker = %s pending=%v impact=%+v", n.Status, n.CutoffPending, n.PendingImpact)
	}
	if s.Invalidation.EarlyCutoffs != 0 {
		t.Fatalf("no cutoff may happen: %+v", *s.Invalidation)
	}

	// Conservative mode (no grades) never cuts off.
	c := allVerified(t)
	c = ingestIDL(t, c, "art-idl-2", nil)
	for _, id := range []string{"sdk", "billing", "order", "worker"} {
		if n := c.Nodes[id]; n.Status != workflow.StatusReverifyRequired || n.CutoffPending {
			t.Fatalf("conservative %s = %s pending=%v", id, n.Status, n.CutoffPending)
		}
	}
}

func TestGraded_ImpactsAccumulateUntilReverified(t *testing.T) {
	s := allVerified(t)
	ingest := func(art string, imp *workflow.ImpactSummary) {
		s, _ = mustApply(t, s, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{
			RepoID: "idl", ArtifactID: art, DownstreamImpacts: map[string]*workflow.ImpactSummary{"sdk": imp},
		})
	}
	ingest("art-idl-2", &workflow.ImpactSummary{UpstreamRepoID: "idl", UpstreamArtifactID: "art-idl-2", Grade: workflow.GradeBehavior,
		BehaviorReached: []string{"idl.A"}, EvidenceTargets: []string{"idl.A"}})
	ingest("art-idl-3", &workflow.ImpactSummary{UpstreamRepoID: "idl", UpstreamArtifactID: "art-idl-3", Grade: workflow.GradeAPI,
		BehaviorReached: []string{"idl.B"}, EvidenceTargets: []string{"idl.B"}})
	imp := s.Nodes["sdk"].PendingImpact
	if imp.Grade != workflow.GradeBehavior || !slices.Equal(imp.EvidenceTargets, []string{"idl.A", "idl.B"}) {
		t.Fatalf("a later, milder change must not erase an earlier evidence obligation: %+v", imp)
	}
}

func TestGraded_SpeculativeDownstreamGetsStubToImplementationImpact(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	s = startNode(t, s, "sdk", false)
	s = publish(t, s, "sdk", "if-sdk", "D1")
	s = startNode(t, s, "billing", true)
	s = verifyNode(t, s, "billing", "p-billing", "")
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: 1, ArtifactID: "f-sdk", APIDigest: "D1",
		DownstreamImpacts: map[string]*workflow.ImpactSummary{
			"billing": {UpstreamRepoID: "sdk", UpstreamArtifactID: "f-sdk", Grade: workflow.GradeBehavior, EvidenceTargets: []string{"sdk.Rate"}},
		}})
	b := s.Nodes["billing"]
	if b.Status != workflow.StatusReverifyRequired || b.PendingImpact == nil || b.PendingImpact.Grade != workflow.GradeBehavior {
		t.Fatalf("speculative billing must be confirmed WITH the stub->implementation behavior obligation: %s %+v", b.Status, b.PendingImpact)
	}
}

func TestGraded_RandomizedInvariantsAndFoldDeterminism(t *testing.T) {
	agents := []string{"sdk", "billing", "order", "worker"}
	downstreamOf := map[string][]string{"idl": agents, "sdk": {"billing", "order", "worker"}, "billing": {"order"}}
	grades := []workflow.ImpactGrade{workflow.GradeNone, workflow.GradeNone, workflow.GradeNone, workflow.GradeAPI, workflow.GradeBehavior, workflow.GradeUnknown}
	totalCutoffs, totalPending := 0, 0
	for seed := int64(1); seed <= 30; seed++ {
		rng := rand.New(rand.NewSource(seed))
		artSeq := 0
		nextArt := func(p string) string { artSeq++; return fmt.Sprintf("art-%s-%d", p, artSeq) }
		impacts := func(up, art string) map[string]*workflow.ImpactSummary {
			out := map[string]*workflow.ImpactSummary{}
			for _, d := range downstreamOf[up] {
				if rng.Intn(8) == 0 {
					continue // missing impact: fail-closed
				}
				g := grades[rng.Intn(len(grades))]
				imp := &workflow.ImpactSummary{UpstreamRepoID: up, UpstreamArtifactID: art, Grade: g, Cutoff: g == workflow.GradeNone,
					HasSemanticRisk: g == workflow.GradeUnknown}
				if g == workflow.GradeBehavior {
					imp.EvidenceKind = []string{"function", "statement", "differential"}[rng.Intn(3)]
					if imp.EvidenceKind == "differential" {
						imp.ReplayBases = map[string]string{up: "previous"}
					}
					imp.EvidenceTargets = []string{up + ".f" + fmt.Sprint(rng.Intn(3))}
				}
				if rng.Intn(10) == 0 {
					imp.UpstreamArtifactID = "art-stale" // computed for another artifact
				}
				out[d] = imp
			}
			return out
		}
		var s workflow.State
		var history []workflow.Event
		apply := func(ev workflow.Event) {
			ev.Seq = s.LastSeq + 1
			next, _, err := workflow.Apply(s, ev)
			if err != nil {
				return
			}
			if v := workflow.CheckInvariants(next); len(v) > 0 {
				t.Fatalf("seed=%d event=%s violated invariants: %v", seed, ev.Type, v)
			}
			for _, id := range agents {
				if n := next.Nodes[id]; n.CutoffPending && n.Status != workflow.StatusReverifyRequired {
					t.Fatalf("seed=%d: %s cutoff-pending in status %s", seed, id, n.Status)
				}
			}
			s = next
			history = append(history, ev)
		}
		apply(mustEvent(t, workflow.EventChangeSetCreated, sampleCreatePayload()))
		for step := 0; step < 300; step++ {
			id := agents[rng.Intn(len(agents))]
			n := s.Nodes[id]
			switch rng.Intn(9) {
			case 0, 1:
				art := nextArt("idl")
				apply(mustEvent(t, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "idl", ArtifactID: art, DownstreamImpacts: impacts("idl", art)}))
			case 2, 3:
				apply(mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: id, Attempt: n.Attempt + 1}))
			case 4, 5, 6:
				art := n.ActiveArtifactID
				if art == "" || rng.Intn(2) == 0 {
					art = nextArt(id)
				}
				apply(mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: id, Attempt: n.Attempt, ArtifactID: art,
					EvidenceCovered: rng.Intn(2) == 0, DownstreamImpacts: impacts(id, art)}))
			case 7:
				apply(mustEvent(t, workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{RepoID: id, Attempt: n.Attempt, ArtifactID: nextArt(id), Reason: "risk", EvidenceMissing: true}))
			case 8:
				if rng.Intn(2) == 0 {
					apply(mustEvent(t, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{RepoID: id}))
				} else {
					apply(mustEvent(t, workflow.EventContractFeedback, workflow.ContractFeedbackPayload{RepoID: id, Edge: id + "->x", Feedback: "400"}))
				}
			}
			for _, a := range agents {
				if s.Nodes[a].CutoffPending {
					totalPending++
				}
			}
		}
		if s.Invalidation != nil {
			totalCutoffs += s.Invalidation.EarlyCutoffs
		}
		folded, err := workflow.Fold(history)
		if err != nil {
			t.Fatalf("seed=%d Fold: %v", seed, err)
		}
		if !reflect.DeepEqual(s, folded) {
			t.Fatalf("seed=%d Fold(history) diverged from incremental State", seed)
		}
	}
	if totalCutoffs < 30 || totalPending < 10 {
		t.Fatalf("randomized run barely exercised cutoffs: cutoffs=%d pending-steps=%d", totalCutoffs, totalPending)
	}
	t.Logf("early cutoffs=%d deferred-pending node-steps=%d", totalCutoffs, totalPending)
}
