package eval

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

func TestCascadingBaselineAndAdaptivePlannerPredictions(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	baseDirs, err := materializeCascadingBaseline(filepath.Join(root, "base"))
	if err != nil {
		t.Fatalf("materializeCascadingBaseline: %v", err)
	}

	// Verify every managed repo passes baseline tests.
	deps := map[string][]string{
		"shared-sdk":    {"core-idl"},
		"domain-ledger": {"core-idl", "shared-sdk"},
		"svc-checkout":  {"core-idl", "shared-sdk", "domain-ledger"},
		"svc-invoice":   {"core-idl", "shared-sdk", "domain-ledger"},
	}
	for _, id := range cascadingRepoOrder[1:] {
		ups := map[string]string{}
		for _, d := range deps[id] {
			ups[d] = baseDirs[d]
		}
		keys, err := gate.CaptureBaselinePassedTests(ctx, execution.Local{}, gate.OverlaySpec{
			TargetRepoID: id,
			TargetDir:    baseDirs[id],
			UpstreamDirs: ups,
		}, gate.OverlayOptions{AcceptanceMode: true})
		if err != nil {
			t.Fatalf("baseline %s failed: %v", id, err)
		}
		if len(keys) < 2 {
			t.Fatalf("expected >=2 tests in %s, got %d", id, len(keys))
		}
	}

	// Check every task's adaptive work-unit plan matches its theoretical category!
	tasks := AllCascadingTasks()
	if len(tasks) != 9 {
		t.Fatalf("expected 9 cascading tasks, got %d", len(tasks))
	}
	for _, tk := range tasks {
		coreV2 := filepath.Join(root, "v2-"+tk.ID)
		if err := copyEvalTree(baseDirs["core-idl"], coreV2); err != nil {
			t.Fatal(err)
		}
		if err := tk.ApplyCoreChange(coreV2); err != nil {
			t.Fatalf("%s ApplyCoreChange: %v", tk.ID, err)
		}
		// Verify shared-sdk breaks against core-idl v2.
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:      execution.Local{},
			TargetRepoID: "shared-sdk",
			BaselineDir:  baseDirs["shared-sdk"],
			CandidateDir: baseDirs["shared-sdk"],
			UpstreamDirs: map[string]string{"core-idl": coreV2},
		}, nil)
		if err != nil {
			t.Fatalf("%s gate shared-sdk: %v", tk.ID, err)
		}
		if rep.Passed {
			t.Fatalf("%s expected core-idl v2 to break unadapted shared-sdk", tk.ID)
		}

		// Verify adaptive planner decision.
		spec := runtime.ChangeSetSpec{
			ID:          "plan-" + tk.ID,
			StateDir:    filepath.Join(root, "state-"+tk.ID),
			Granularity: runtime.GranularityAdaptive,
			Repos: []runtime.RepoSource{
				{ID: "core-idl", Kind: workflow.KindExternal, Dir: baseDirs["core-idl"], TargetDir: coreV2},
				{ID: "shared-sdk", Kind: workflow.KindAgentManaged, Dir: baseDirs["shared-sdk"]},
				{ID: "domain-ledger", Kind: workflow.KindAgentManaged, Dir: baseDirs["domain-ledger"]},
				{ID: "svc-checkout", Kind: workflow.KindAgentManaged, Dir: baseDirs["svc-checkout"]},
				{ID: "svc-invoice", Kind: workflow.KindAgentManaged, Dir: baseDirs["svc-invoice"]},
			},
		}
		plan, _, err := runtime.PlanWorkUnits(ctx, spec)
		if err != nil {
			t.Fatalf("%s PlanWorkUnits: %v", tk.ID, err)
		}
		switch tk.Category {
		case CatTypeLeak:
			if len(plan.Units) == 0 {
				t.Errorf("%s (type_leak): expected adaptive planner to merge at least one unit, got none (edges=%+v)", tk.ID, plan.Edges)
			}
		case CatParamThread, CatIndependent:
			if len(plan.Units) != 0 {
				t.Errorf("%s (%s): expected adaptive planner to keep per-module (no type leakage), got units=%v", tk.ID, tk.Category, plan.Units)
			}
		}
	}
}

func TestComputeTimelineMetricsAndWilcoxon(t *testing.T) {
	t0 := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	mk := func(seq uint64, typ workflow.EventType, ts time.Time, payload any) workflow.Event {
		ev, err := workflow.NewEvent(typ, payload)
		if err != nil {
			t.Fatal(err)
		}
		ev.Seq = seq
		ev.Timestamp = ts
		return ev
	}
	st := workflow.State{
		TopoOrder: []string{"core", "sdk", "svc"},
		Nodes: map[string]*workflow.NodeState{
			"core": {RepoID: "core", Kind: workflow.KindExternal},
			"sdk":  {RepoID: "sdk", Kind: workflow.KindAgentManaged, Deps: []string{"core"}},
			"svc":  {RepoID: "svc", Kind: workflow.KindAgentManaged, Deps: []string{"core", "sdk"}},
		},
	}
	evs := []workflow.Event{
		mk(1, workflow.EventNodeStarted, t0, workflow.NodeStartedPayload{RepoID: "sdk", Attempt: 1}),
		mk(2, workflow.EventNodeGateReported, t0.Add(2*time.Second), workflow.NodeGateReportedPayload{RepoID: "sdk", Attempt: 1, Round: 1, Passed: true, DurationMs: 1200}),
		mk(3, workflow.EventNodeVerified, t0.Add(3*time.Second), workflow.NodeVerifiedPayload{RepoID: "sdk", Attempt: 1}),
		mk(4, workflow.EventNodeStarted, t0.Add(3*time.Second), workflow.NodeStartedPayload{RepoID: "svc", Attempt: 1}),
		mk(5, workflow.EventNodeGateReported, t0.Add(5*time.Second), workflow.NodeGateReportedPayload{RepoID: "svc", Attempt: 1, Round: 1, Passed: true, DurationMs: 1500}),
		mk(6, workflow.EventNodeVerified, t0.Add(6*time.Second), workflow.NodeVerifiedPayload{RepoID: "svc", Attempt: 1}),
	}
	tm := ComputeTimelineMetrics(evs, st, runtime.TimingStats{ImpactAnalysisCount: 1, ImpactAnalysisDuration: 500 * time.Millisecond})
	if tm.TotalRepairRounds != 0 || tm.HandoffRepairRounds != 0 || len(tm.RepairRoundsByNode) != 0 {
		t.Fatalf("first-pass gates counted as repairs: %+v", tm)
	}
	if tm.GateRuns != 2 || tm.CriticalPathSeconds != 6.0 || tm.AvgDownstreamDelaySec != 3.0 {
		t.Fatalf("unexpected timeline metrics: %+v", tm)
	}
	n, _, p := WilcoxonSignedRank([]float64{10, 12, 14, 16, 18, 20}, []float64{5, 6, 7, 8, 9, 10})
	if n != 6 || p >= 0.05 {
		t.Fatalf("expected significant Wilcoxon p<0.05, got n=%d p=%.4f", n, p)
	}
}
