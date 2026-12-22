package workflow_test

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/secacy/agent-harness/internal/workflow"
)

// unitCreatePayload puts sdk+billing into work unit "u:sdk" on the sample DAG:
// idl (external) -> sdk -> billing -> order, sdk -> worker.
func unitCreatePayload(members ...string) workflow.ChangeSetCreatedPayload {
	p := sampleCreatePayload()
	for i := range p.Nodes {
		if slices.Contains(members, p.Nodes[i].RepoID) {
			p.Nodes[i].Unit = "u:sdk"
		}
	}
	return p
}

func TestUnits_CreationValidatesMembership(t *testing.T) {
	cases := map[string]workflow.ChangeSetCreatedPayload{
		"non-convex (billing between sdk and order)": unitCreatePayload("sdk", "order"),
		"single member":   unitCreatePayload("sdk"),
		"external member": unitCreatePayload("idl", "sdk"),
	}
	for name, p := range cases {
		if _, _, err := workflow.Apply(workflow.State{}, mustEvent(t, workflow.EventChangeSetCreated, p)); !errors.Is(err, workflow.ErrInvalidTransition) {
			t.Errorf("%s: expected ErrInvalidTransition, got %v", name, err)
		}
	}
	clash := unitCreatePayload("sdk", "billing")
	for i := range clash.Nodes {
		if clash.Nodes[i].Unit != "" {
			clash.Nodes[i].Unit = "order"
		}
	}
	if _, _, err := workflow.Apply(workflow.State{}, mustEvent(t, workflow.EventChangeSetCreated, clash)); err == nil {
		t.Error("unit id colliding with a repo id must be rejected")
	}
}

func TestUnits_AtomicLifecycleAndIntraUnitPins(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, unitCreatePayload("sdk", "billing"))

	if got := workflow.ReadyUnits(s); !reflect.DeepEqual(got, []string{"u:sdk"}) {
		t.Fatalf("ReadyUnits = %v, want [u:sdk] (billing's intra-unit dep must not block it)", got)
	}
	if got := workflow.ReadyNodes(s); len(got) != 0 {
		t.Fatalf("ReadyNodes must not schedule unit members individually, got %v", got)
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})); !errors.Is(err, workflow.ErrInvalidTransition) {
		t.Fatalf("node_started on a unit member must be refused, got %v", err)
	}

	s, _ = mustApply(t, s, workflow.EventUnitStarted, workflow.UnitStartedPayload{
		UnitID: "u:sdk", Attempt: 1,
		PinnedUpstreams: map[string]map[string]string{"sdk": {"idl": "art-idl-v1"}, "billing": {"idl": "art-idl-v1"}},
	})
	for _, id := range []string{"sdk", "billing"} {
		if n := s.Nodes[id]; n.Status != workflow.StatusRunning || n.Attempt != 1 {
			t.Fatalf("%s should be running attempt 1, got %s/%d", id, n.Status, n.Attempt)
		}
	}
	if got := workflow.UnitLead(s, "u:sdk"); got != "sdk" {
		t.Fatalf("unit lead = %q, want sdk", got)
	}
	// Lead carries checkpoints and admissions.
	s, _ = mustApply(t, s, workflow.EventNodeCheckpointed, workflow.NodeCheckpointedPayload{RepoID: "sdk", Attempt: 1, Round: 1, WorkspaceCAS: "ws-unit", ContinuationCAS: "c"})
	s, _ = mustApply(t, s, workflow.EventModelCallAdmitted, workflow.ModelCallAdmittedPayload{RepoID: "sdk", Attempt: 1})

	// Members cannot leave running one by one.
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: 1, ArtifactID: "x"})); !errors.Is(err, workflow.ErrInvalidTransition) {
		t.Fatalf("node_verified on a unit member must be refused, got %v", err)
	}
	// Completion must cover every member and be internally consistent.
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{
		UnitID: "u:sdk", Attempt: 1, Members: []workflow.UnitMemberOutcome{{RepoID: "sdk", Status: workflow.StatusVerified, ArtifactID: "a"}},
	})); err == nil {
		t.Fatal("partial unit completion must be refused")
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{
		UnitID: "u:sdk", Attempt: 1, Members: []workflow.UnitMemberOutcome{
			{RepoID: "sdk", Status: workflow.StatusFailed, Reason: "x"},
			{RepoID: "billing", Status: workflow.StatusVerified, ArtifactID: "art-billing-1"},
		},
	})); err == nil {
		t.Fatal("a member cannot be verified while its intra-unit dependency failed")
	}

	s, _ = mustApply(t, s, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{
		UnitID: "u:sdk", Attempt: 1, Members: []workflow.UnitMemberOutcome{
			{RepoID: "billing", Status: workflow.StatusVerified, ArtifactID: "art-billing-1"},
			{RepoID: "sdk", Status: workflow.StatusVerified, ArtifactID: "art-sdk-1"},
		},
	})
	if got := s.Nodes["billing"].PinnedUpstreams["sdk"]; got != "art-sdk-1" {
		t.Fatalf("billing must be re-pinned to its sibling's new artifact, got %q", got)
	}
	if got := workflow.ReadyUnits(s); !reflect.DeepEqual(got, []string{"order", "worker"}) {
		t.Fatalf("downstream singletons should now be ready, got %v", got)
	}

	// An upstream change makes the whole unit reverify-only.
	s, _ = mustApply(t, s, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "idl", ArtifactID: "art-idl-v2"})
	if !slices.Contains(workflow.ReadyUnits(s), "u:sdk") || !workflow.UnitReverifyOnly(s, "u:sdk") {
		t.Fatalf("unit should be ready for reverify-only after upstream change: %v", workflow.ReadyUnits(s))
	}
}

func TestUnits_FailureAndHumanRetryReopenWholeUnit(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, unitCreatePayload("sdk", "billing"))
	s, _ = mustApply(t, s, workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: "u:sdk", Attempt: 1})
	s, _ = mustApply(t, s, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{
		UnitID: "u:sdk", Attempt: 1, Members: []workflow.UnitMemberOutcome{
			{RepoID: "sdk", Status: workflow.StatusFailed, Reason: "exhausted"},
			{RepoID: "billing", Status: workflow.StatusFailed, Reason: "exhausted"},
		},
	})
	if len(workflow.ReadyUnits(s)) != 0 {
		t.Fatal("failed unit must wait for a human decision")
	}
	s, _ = mustApply(t, s, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: "billing", Feedback: "try again"})
	if s.Nodes["sdk"].Status != workflow.StatusStale || s.Nodes["billing"].Status != workflow.StatusStale {
		t.Fatalf("retry on one member must reopen failed siblings: sdk=%s billing=%s", s.Nodes["sdk"].Status, s.Nodes["billing"].Status)
	}
	s, _ = mustApply(t, s, workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: "u:sdk", Attempt: 2})
	s, _ = mustApply(t, s, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{
		UnitID: "u:sdk", Attempt: 2, Members: []workflow.UnitMemberOutcome{
			{RepoID: "sdk", Status: workflow.StatusBlocked, Reason: "gap"},
			{RepoID: "billing", Status: workflow.StatusBlocked, Reason: "gap"},
		},
	})
	s, _ = mustApply(t, s, workflow.EventGapResolved, workflow.GapResolvedPayload{RepoID: "sdk", Note: "idl fixed"})
	if !reflect.DeepEqual(workflow.ReadyUnits(s), []string{"u:sdk"}) {
		t.Fatalf("resolving the gap on one member must reopen the unit, got %v", workflow.ReadyUnits(s))
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: "u:sdk", Attempt: 3, ReverifyOnly: true})); err == nil {
		t.Fatal("reverify_only must be refused while members need repair")
	}
}

func TestUnits_RandomizedInvariantsAndFoldDeterminism(t *testing.T) {
	applied := map[workflow.EventType]int{}
	statuses := []workflow.NodeStatus{workflow.StatusVerified, workflow.StatusNeedsAttention, workflow.StatusStale, workflow.StatusBlocked, workflow.StatusFailed}
	for seed := int64(1); seed <= 30; seed++ {
		rng := rand.New(rand.NewSource(seed))
		var s workflow.State
		var history []workflow.Event
		artSeq := 0
		nextArt := func(p string) string { artSeq++; return fmt.Sprintf("art-%s-%d", p, artSeq) }

		initEv := mustEvent(t, workflow.EventChangeSetCreated, unitCreatePayload("sdk", "billing"))
		initEv.Seq = 1
		s, _, _ = workflow.Apply(s, initEv)
		history = append(history, initEv)

		nodes := []string{"sdk", "billing", "order", "worker"}
		for step := 0; step < 300; step++ {
			id := nodes[rng.Intn(len(nodes))]
			n := s.Nodes[id]
			var ev workflow.Event
			switch rng.Intn(13) {
			case 0:
				ev = mustEvent(t, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "idl", ArtifactID: nextArt("idl")})
			case 1, 2:
				ev = mustEvent(t, workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: "u:sdk", Attempt: s.Nodes["sdk"].Attempt + 1, ReverifyOnly: rng.Intn(2) == 0})
			case 3, 4:
				var members []workflow.UnitMemberOutcome
				for _, m := range []string{"sdk", "billing"} {
					st := statuses[rng.Intn(len(statuses))]
					if rng.Intn(2) == 0 {
						st = workflow.StatusVerified
					}
					members = append(members, workflow.UnitMemberOutcome{RepoID: m, Status: st, ArtifactID: nextArt(m), Reason: "r"})
				}
				ev = mustEvent(t, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{UnitID: "u:sdk", Attempt: s.Nodes["sdk"].Attempt, Members: members})
			case 5:
				ev = mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: id, Attempt: n.Attempt + 1})
			case 6:
				ev = mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: id, Attempt: n.Attempt, ArtifactID: nextArt(id)})
			case 7:
				ev = mustEvent(t, workflow.EventNodeFailed, workflow.NodeFailedPayload{RepoID: id, Attempt: n.Attempt, Reason: "x"})
			case 8:
				ev = mustEvent(t, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{RepoID: id})
			case 9:
				ev = mustEvent(t, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: id, Feedback: "fix"})
			case 10:
				ev = mustEvent(t, workflow.EventGapResolved, workflow.GapResolvedPayload{RepoID: id})
			case 11:
				ev = mustEvent(t, workflow.EventContractFeedback, workflow.ContractFeedbackPayload{RepoID: id, Edge: "e", Feedback: "f"})
			case 12:
				ev = mustEvent(t, workflow.EventMainAdvanced, workflow.MainAdvancedPayload{RepoID: id, NewBaseCommit: nextArt("main")})
			}
			ev.Seq = s.LastSeq + 1
			next, _, err := workflow.Apply(s, ev)
			if err != nil {
				continue
			}
			if v := workflow.CheckInvariants(next); len(v) > 0 {
				t.Fatalf("seed=%d step=%d %s violated invariants: %v", seed, step, ev.Type, v)
			}
			s = next
			history = append(history, ev)
			applied[ev.Type]++
		}
		folded, err := workflow.Fold(history)
		if err != nil {
			t.Fatalf("seed=%d fold: %v", seed, err)
		}
		if !reflect.DeepEqual(s, folded) {
			t.Fatalf("seed=%d fold diverged", seed)
		}
	}
	if applied[workflow.EventUnitStarted] < 30 || applied[workflow.EventUnitCompleted] < 30 {
		t.Fatalf("randomized run barely exercised units: %v", applied)
	}
	t.Logf("applied events: %v", applied)
}

func TestUnits_RandomizedMergeBoundaries(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		var st workflow.State
		var log []workflow.Event
		apply := func(typ workflow.EventType, p any) {
			ev := mustEvent(t, typ, p)
			next, _, err := workflow.Apply(st, ev)
			if err != nil {
				t.Fatal(err)
			}
			if v := workflow.CheckInvariants(next); len(v) > 0 {
				t.Fatal(v)
			}
			log = append(log, ev)
			st = next
		}
		apply(workflow.EventChangeSetCreated, sampleCreatePayload())
		apply(workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1})
		apply(workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: 1, ArtifactID: "api"})
		down, other := "billing", "worker"
		if rng.Intn(2) == 1 {
			down, other = other, down
		}
		apply(workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: other, Attempt: 1})
		apply(workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: other, Attempt: 1, ArtifactID: "other"})
		apply(workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: down, Attempt: 1})
		p := workflow.UnitsMergedPayload{Upstream: "sdk", Downstream: down, PriorUp: "sdk", PriorDown: down, UnitID: "merged", Reason: "upstream_gap"}
		reject := func() {
			if _, _, err := workflow.Apply(st, mustEvent(t, workflow.EventUnitsMerged, p)); err == nil {
				t.Fatal("accepted invalid merge")
			}
		}
		reject()
		apply(workflow.EventNodeBlocked, workflow.NodeBlockedPayload{RepoID: down, Attempt: 1, Reason: "[sdk] missing API", GapKind: "upstream_gap"})
		apply(workflow.EventUnitsMerged, p)
		if st.Nodes[other].Status != workflow.StatusReverifyRequired {
			t.Fatal("verified dependent not invalidated")
		}
		reject()
		apply(workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: "merged", Attempt: 2})
		apply(workflow.EventUnitCompleted, workflow.UnitCompletedPayload{UnitID: "merged", Attempt: 2, Members: []workflow.UnitMemberOutcome{{RepoID: "sdk", Status: workflow.StatusVerified, ArtifactID: "api2"}, {RepoID: down, Status: workflow.StatusVerified, ArtifactID: "new"}}})
		var replay workflow.State
		for _, ev := range log {
			var err error
			replay, _, err = workflow.Apply(replay, ev)
			if err != nil {
				t.Fatal(err)
			}
		}
		if !reflect.DeepEqual(replay, st) {
			t.Fatalf("seed %d replay differs", seed)
		}
	}
}
