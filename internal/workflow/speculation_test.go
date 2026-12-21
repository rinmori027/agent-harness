package workflow_test

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/secacy/agent-harness/internal/workflow"
)

func publish(t *testing.T, s workflow.State, repo, art, digest string) workflow.State {
	t.Helper()
	s, _ = mustApply(t, s, workflow.EventInterfacePublished, workflow.InterfacePublishedPayload{
		RepoID: repo, Attempt: s.Nodes[repo].Attempt, ArtifactID: art, APIDigest: digest,
	})
	return s
}

func startNode(t *testing.T, s workflow.State, repo string, speculative bool) workflow.State {
	t.Helper()
	s, _ = mustApply(t, s, workflow.EventNodeStarted, workflow.NodeStartedPayload{
		RepoID: repo, Attempt: s.Nodes[repo].Attempt + 1, Speculative: speculative,
	})
	return s
}

func verifyNode(t *testing.T, s workflow.State, repo, art, digest string) workflow.State {
	t.Helper()
	s, _ = mustApply(t, s, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
		RepoID: repo, Attempt: s.Nodes[repo].Attempt, ArtifactID: art, APIDigest: digest,
	})
	return s
}

func TestSpeculation_InterfaceChainPipelinesAndConfirms(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	s = startNode(t, s, "sdk", false)

	if got := workflow.SpeculativeReadyUnits(s); len(got) != 0 {
		t.Fatalf("no interface published yet, got speculative-ready %v", got)
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "billing", Attempt: 1, Speculative: true})); err == nil {
		t.Fatal("speculative start without a speculation source must be refused")
	}

	s = publish(t, s, "sdk", "if-sdk", "D-sdk")
	if got := workflow.SpeculativeReadyUnits(s); !reflect.DeepEqual(got, []string{"billing", "worker"}) {
		t.Fatalf("SpeculativeReadyUnits = %v, want [billing worker]", got)
	}
	if got := workflow.ReadyUnits(s); len(got) != 0 {
		t.Fatalf("a published interface must not satisfy normal readiness, got %v", got)
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "billing", Attempt: 1})); err == nil {
		t.Fatal("non-speculative start on an interface must be refused")
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{
		RepoID: "billing", Attempt: 1, Speculative: true, PinnedUpstreams: map[string]string{"sdk": "art-sdk-stale"},
	})); err == nil {
		t.Fatal("speculative start must pin exactly the published interface")
	}

	s = startNode(t, s, "billing", true)
	b := s.Nodes["billing"]
	if b.PinnedUpstreams["sdk"] != "if-sdk" || b.SpecBasis["sdk"] != (workflow.SpecPin{ArtifactID: "if-sdk", APIDigest: "D-sdk"}) {
		t.Fatalf("billing must pin sdk's interface with its digest: pins=%v basis=%v", b.PinnedUpstreams, b.SpecBasis)
	}

	// Pipelining: billing publishes its own interface, so order can start
	// while neither sdk nor billing is final.
	s = publish(t, s, "billing", "if-billing", "D-billing")
	if got := workflow.SpeculativeReadyUnits(s); !reflect.DeepEqual(got, []string{"order", "worker"}) {
		t.Fatalf("SpeculativeReadyUnits = %v, want [order worker]", got)
	}
	s = startNode(t, s, "order", true)
	if o := s.Nodes["order"]; len(o.SpecBasis) != 2 || o.PinnedUpstreams["billing"] != "if-billing" || o.PinnedUpstreams["sdk"] != "if-sdk" {
		t.Fatalf("order must pin both interfaces: pins=%v basis=%v", o.PinnedUpstreams, o.SpecBasis)
	}

	s = verifyNode(t, s, "billing", "p-billing", "D-billing")
	if b := s.Nodes["billing"]; b.Status != workflow.StatusProvisional || b.Interface != nil {
		t.Fatalf("speculative billing must become provisional and drop its interface: %s %+v", b.Status, b.Interface)
	}
	s = verifyNode(t, s, "order", "p-order", "D-order")
	if s.Nodes["order"].Status != workflow.StatusProvisional {
		t.Fatalf("order = %s, want provisional", s.Nodes["order"].Status)
	}

	// sdk finalizes with the API it published: billing is settled (confirmed);
	// order still waits for billing.
	s = verifyNode(t, s, "sdk", "f-sdk", "D-sdk")
	if b := s.Nodes["billing"]; b.Status != workflow.StatusReverifyRequired || len(b.SpecMisses) != 0 || len(b.SpecBasis) != 0 {
		t.Fatalf("billing must be settled to reverify_required as a confirmed speculation: %+v", b)
	}
	if s.Nodes["order"].Status != workflow.StatusProvisional {
		t.Fatalf("order must stay provisional until billing is final, got %s", s.Nodes["order"].Status)
	}
	if workflow.AllReadyForRelease(s) {
		t.Fatal("provisional nodes must never be releasable")
	}

	if got := workflow.ReadyUnits(s); !reflect.DeepEqual(got, []string{"billing", "worker"}) {
		t.Fatalf("ReadyUnits = %v, want [billing worker]", got)
	}
	s = startNode(t, s, "billing", false)
	if !s.Nodes["billing"].ReverifyOnly || s.Nodes["billing"].PinnedUpstreams["sdk"] != "f-sdk" {
		t.Fatalf("confirmation must be a reverify-only attempt on the final sdk: %+v", s.Nodes["billing"])
	}
	s = verifyNode(t, s, "billing", "p-billing", "D-billing")
	if o := s.Nodes["order"]; o.Status != workflow.StatusReverifyRequired || len(o.SpecMisses) != 0 {
		t.Fatalf("order must settle as confirmed once billing is final: %+v", o)
	}
	s = startNode(t, s, "order", false)
	s = verifyNode(t, s, "order", "p-order", "D-order")
	s = startNode(t, s, "worker", false)
	s = verifyNode(t, s, "worker", "f-worker", "")
	if !workflow.AllReadyForRelease(s) {
		t.Fatalf("all nodes confirmed: must be releasable: %+v", s.Nodes)
	}
	want := workflow.SpeculationStats{InterfacesPublished: 2, SpeculativeStarts: 2, Provisional: 2, Confirmed: 2}
	if *s.Speculation != want {
		t.Fatalf("stats = %+v, want %+v", *s.Speculation, want)
	}
}

func TestSpeculation_MismatchIsRecordedAndClearedOnVerification(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	s = startNode(t, s, "sdk", false)
	s = publish(t, s, "sdk", "if-sdk", "D1")
	s = startNode(t, s, "billing", true)
	s = verifyNode(t, s, "billing", "p-billing", "Db")
	s = verifyNode(t, s, "sdk", "f-sdk", "D2") // the API changed after publication
	b := s.Nodes["billing"]
	if b.Status != workflow.StatusReverifyRequired || b.SpecMisses["sdk"].ArtifactID != "if-sdk" {
		t.Fatalf("mismatch must settle to reverify_required with SpecMisses: %+v", b)
	}
	if s.Speculation.Mismatched != 1 || s.Speculation.Confirmed != 0 {
		t.Fatalf("stats = %+v", *s.Speculation)
	}
	s = startNode(t, s, "billing", false)
	s = verifyNode(t, s, "billing", "p-billing-2", "Db")
	if len(s.Nodes["billing"].SpecMisses) != 0 {
		t.Fatal("verification must clear SpecMisses")
	}

	// An unknown digest on either side never counts as a confirmation.
	var u workflow.State
	u, _ = mustApply(t, u, workflow.EventChangeSetCreated, sampleCreatePayload())
	u = startNode(t, u, "sdk", false)
	u = publish(t, u, "sdk", "if-sdk", "")
	u = startNode(t, u, "worker", true)
	u = verifyNode(t, u, "worker", "p-worker", "")
	u = verifyNode(t, u, "sdk", "f-sdk", "")
	if len(u.Nodes["worker"].SpecMisses) != 1 {
		t.Fatalf("unknown digests must be treated as a mismatch: %+v", u.Nodes["worker"])
	}
}

func TestSpeculation_ConsistentCutAndInterfaceWithdrawal(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, sampleCreatePayload())
	s = startNode(t, s, "sdk", false)
	s = publish(t, s, "sdk", "if-sdk-1", "D1")
	s = startNode(t, s, "billing", true)
	s = publish(t, s, "billing", "if-billing", "Db")
	s = publish(t, s, "sdk", "if-sdk-2", "D2") // sdk revises its interface
	if rev := s.Nodes["sdk"].Interface.Revision; rev != 2 {
		t.Fatalf("interface revision = %d, want 2", rev)
	}
	// billing's interface was built on if-sdk-1, sdk now offers if-sdk-2: no
	// consistent cut for order; worker (sdk only) can still speculate.
	if got := workflow.SpeculativeReadyUnits(s); !reflect.DeepEqual(got, []string{"worker"}) {
		t.Fatalf("SpeculativeReadyUnits = %v, want [worker] (order has no consistent cut)", got)
	}
	if _, _, err := workflow.Apply(s, mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "order", Attempt: 1, Speculative: true})); err == nil {
		t.Fatal("speculative start on an inconsistent cut must be refused")
	}

	// sdk's attempt fails: its interface is withdrawn; billing keeps running on
	// its recorded basis and ends provisional, waiting for a final sdk.
	s, _ = mustApply(t, s, workflow.EventNodeFailed, workflow.NodeFailedPayload{RepoID: "sdk", Attempt: 1, Reason: "x"})
	if s.Nodes["sdk"].Interface != nil {
		t.Fatal("a failed attempt must withdraw its interface")
	}
	if got := workflow.SpeculativeReadyUnits(s); len(got) != 0 {
		t.Fatalf("withdrawn interface must not be speculated on, got %v", got)
	}
	s = verifyNode(t, s, "billing", "p-billing", "Db")
	s, _ = mustApply(t, s, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: "sdk", Feedback: "retry"})
	s = startNode(t, s, "sdk", false)
	if s.Nodes["billing"].Status != workflow.StatusProvisional {
		t.Fatalf("billing must wait for a final sdk, got %s", s.Nodes["billing"].Status)
	}
	s = verifyNode(t, s, "sdk", "f-sdk", "D2")
	if b := s.Nodes["billing"]; b.Status != workflow.StatusReverifyRequired || b.SpecMisses["sdk"].APIDigest != "D1" {
		t.Fatalf("billing must settle with a miss against interface D1: %+v", b)
	}
}

func TestSpeculation_UnitPublishesAndDownstreamSpeculates(t *testing.T) {
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, unitCreatePayload("sdk", "billing"))
	s, _ = mustApply(t, s, workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: "u:sdk", Attempt: 1})
	s = publish(t, s, "sdk", "if-sdk", "D1")
	s = publish(t, s, "billing", "if-billing", "Db")
	if got := workflow.SpeculativeReadyUnits(s); !reflect.DeepEqual(got, []string{"order", "worker"}) {
		t.Fatalf("SpeculativeReadyUnits = %v, want [order worker]", got)
	}
	pins, ok := workflow.StartPins(s, "order", true)
	if !ok || pins["order"]["billing"] != "if-billing" || pins["order"]["sdk"] != "if-sdk" {
		t.Fatalf("StartPins(order) = %v %v", pins, ok)
	}
	s = startNode(t, s, "order", true)
	s, _ = mustApply(t, s, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{UnitID: "u:sdk", Attempt: 1, Members: []workflow.UnitMemberOutcome{
		{RepoID: "sdk", Status: workflow.StatusVerified, ArtifactID: "f-sdk", APIDigest: "D1"},
		{RepoID: "billing", Status: workflow.StatusVerified, ArtifactID: "f-billing", APIDigest: "Db"},
	}})
	s = verifyNode(t, s, "order", "p-order", "")
	if o := s.Nodes["order"]; o.Status != workflow.StatusReverifyRequired || len(o.SpecMisses) != 0 {
		t.Fatalf("order must settle confirmed immediately (upstream unit already final): %+v", o)
	}
}

func TestSpeculation_UnitStartsSpeculativelyAndSettlesAsAWhole(t *testing.T) {
	// u:billing = billing+order (order depends on billing); sdk is a singleton upstream.
	p := sampleCreatePayload()
	for i := range p.Nodes {
		if p.Nodes[i].RepoID == "billing" || p.Nodes[i].RepoID == "order" {
			p.Nodes[i].Unit = "u:billing"
		}
	}
	var s workflow.State
	s, _ = mustApply(t, s, workflow.EventChangeSetCreated, p)
	s = startNode(t, s, "sdk", false)
	s = publish(t, s, "sdk", "if-sdk", "D1")
	if got := workflow.SpeculativeReadyUnits(s); !reflect.DeepEqual(got, []string{"u:billing", "worker"}) {
		t.Fatalf("SpeculativeReadyUnits = %v", got)
	}
	s, _ = mustApply(t, s, workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: "u:billing", Attempt: 1, Speculative: true})
	for _, m := range []string{"billing", "order"} {
		if n := s.Nodes[m]; n.SpecBasis["sdk"].ArtifactID != "if-sdk" || n.PinnedUpstreams["sdk"] != "if-sdk" {
			t.Fatalf("%s must pin sdk's interface: %+v", m, n)
		}
	}
	s, _ = mustApply(t, s, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{UnitID: "u:billing", Attempt: 1, Members: []workflow.UnitMemberOutcome{
		{RepoID: "billing", Status: workflow.StatusVerified, ArtifactID: "p-billing", APIDigest: "Db"},
		{RepoID: "order", Status: workflow.StatusVerified, ArtifactID: "p-order"},
	}})
	if s.Nodes["billing"].Status != workflow.StatusProvisional || s.Nodes["order"].Status != workflow.StatusProvisional {
		t.Fatalf("both members must be provisional: %s %s", s.Nodes["billing"].Status, s.Nodes["order"].Status)
	}
	s = verifyNode(t, s, "sdk", "f-sdk", "D1")
	if s.Nodes["billing"].Status != workflow.StatusReverifyRequired || s.Nodes["order"].Status != workflow.StatusReverifyRequired {
		t.Fatalf("unit must settle as a whole: %s %s", s.Nodes["billing"].Status, s.Nodes["order"].Status)
	}
	if got := workflow.ReadyUnits(s); !reflect.DeepEqual(got, []string{"u:billing", "worker"}) {
		t.Fatalf("settled unit must be ready for confirmation, got %v", got)
	}
}

func TestSpeculation_RandomizedInvariantsAndFoldDeterminism(t *testing.T) {
	applied := map[workflow.EventType]int{}
	var provisional, settled int
	nodes := []string{"sdk", "billing", "order", "worker"}
	statuses := []workflow.NodeStatus{workflow.StatusVerified, workflow.StatusVerified, workflow.StatusStale, workflow.StatusBlocked, workflow.StatusFailed}
	for seed := int64(1); seed <= 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		var s workflow.State
		var history []workflow.Event
		artSeq := 0
		nextArt := func(p string) string { artSeq++; return fmt.Sprintf("art-%s-%d", p, artSeq) }
		digest := func() string { return []string{"", "D1", "D1", "D2"}[rng.Intn(4)] }

		payload := sampleCreatePayload()
		if seed%2 == 0 {
			payload = unitCreatePayload("billing", "order")
			for i := range payload.Nodes {
				if payload.Nodes[i].Unit != "" {
					payload.Nodes[i].Unit = "u:billing"
				}
			}
		}
		initEv := mustEvent(t, workflow.EventChangeSetCreated, payload)
		initEv.Seq = 1
		s, _, _ = workflow.Apply(s, initEv)
		history = append(history, initEv)

		for step := 0; step < 400; step++ {
			id := nodes[rng.Intn(len(nodes))]
			var running []string
			for _, r := range nodes {
				if s.Nodes[r].Status == workflow.StatusRunning {
					running = append(running, r)
				}
			}
			if len(running) > 0 && rng.Intn(3) > 0 {
				id = running[rng.Intn(len(running))]
			}
			n := s.Nodes[id]
			uid := workflow.UnitOf(n)
			var ev workflow.Event
			switch rng.Intn(12) {
			case 0:
				if rng.Intn(8) == 0 {
					ev = mustEvent(t, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{RepoID: "idl", ArtifactID: nextArt("idl")})
				} else {
					ev = mustEvent(t, workflow.EventMainAdvanced, workflow.MainAdvancedPayload{RepoID: id, NewBaseCommit: nextArt("main")})
				}
			case 1, 2, 3:
				// Prefer a unit that can actually start (normally or speculatively).
				spec := false
				if cands := workflow.SpeculativeReadyUnits(s); len(cands) > 0 && rng.Intn(3) > 0 {
					uid, spec = cands[rng.Intn(len(cands))], true
				} else if cands := workflow.ReadyUnits(s); len(cands) > 0 {
					uid = cands[rng.Intn(len(cands))]
				}
				lead := s.Nodes[workflow.UnitLead(s, uid)]
				if lead.Unit != "" {
					ev = mustEvent(t, workflow.EventUnitStarted, workflow.UnitStartedPayload{UnitID: uid, Attempt: lead.Attempt + 1, Speculative: spec, ReverifyOnly: !spec && workflow.UnitReverifyOnly(s, uid)})
				} else {
					ev = mustEvent(t, workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: uid, Attempt: lead.Attempt + 1, Speculative: spec})
				}
			case 4, 5:
				ev = mustEvent(t, workflow.EventInterfacePublished, workflow.InterfacePublishedPayload{RepoID: id, Attempt: n.Attempt, ArtifactID: nextArt("if-" + id), APIDigest: digest()})
			case 6, 7, 8:
				if n.Unit != "" {
					var members []workflow.UnitMemberOutcome
					st := statuses[rng.Intn(len(statuses))]
					for _, m := range workflow.UnitMembers(s, uid) {
						members = append(members, workflow.UnitMemberOutcome{RepoID: m, Status: st, ArtifactID: nextArt(m), APIDigest: digest(), Reason: "r"})
					}
					ev = mustEvent(t, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{UnitID: uid, Attempt: n.Attempt, Members: members})
				} else if rng.Intn(5) == 0 {
					ev = mustEvent(t, workflow.EventNodeFailed, workflow.NodeFailedPayload{RepoID: id, Attempt: n.Attempt, Reason: "x"})
				} else {
					ev = mustEvent(t, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: id, Attempt: n.Attempt, ArtifactID: nextArt(id), APIDigest: digest()})
				}
			case 9:
				ev = mustEvent(t, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{RepoID: id, Feedback: "fix"})
			case 10:
				ev = mustEvent(t, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{RepoID: id})
			case 11:
				ev = mustEvent(t, workflow.EventGapResolved, workflow.GapResolvedPayload{RepoID: id})
			}
			ev.Seq = s.LastSeq + 1
			next, _, err := workflow.Apply(s, ev)
			if err != nil {
				continue
			}
			if v := workflow.CheckInvariants(next); len(v) > 0 {
				t.Fatalf("seed=%d step=%d %s violated invariants: %v", seed, step, ev.Type, v)
			}
			for _, id := range nodes {
				if next.Nodes[id].Status == workflow.StatusProvisional && s.Nodes[id].Status != workflow.StatusProvisional {
					provisional++
				}
				if s.Nodes[id].Status == workflow.StatusProvisional && next.Nodes[id].Status == workflow.StatusReverifyRequired {
					settled++
				}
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
	if applied[workflow.EventInterfacePublished] < 100 || provisional < 20 || settled < 15 {
		t.Fatalf("randomized run barely exercised speculation: applied=%v provisional=%d settled=%d", applied, provisional, settled)
	}
	t.Logf("applied=%v provisional=%d settled=%d", applied, provisional, settled)
}
