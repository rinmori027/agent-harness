package eval

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func planForTask(t *testing.T, taskID, granularity string, maxUnit int) runtime.UnitPlan {
	t.Helper()
	var task TaskSpec
	for _, tk := range AllTasks() {
		if tk.ID == taskID {
			task = tk
		}
	}
	root := t.TempDir()
	base, err := multirepo.MaterializeBaseline(filepath.Join(root, "base"))
	if err != nil {
		t.Fatal(err)
	}
	ext, err := multirepo.MaterializeBaseline(filepath.Join(root, "ext"))
	if err != nil {
		t.Fatal(err)
	}
	if err := task.ApplyExternalChanges(ext); err != nil {
		t.Fatal(err)
	}
	spec := runtime.ChangeSetSpec{ID: "plan", StateDir: filepath.Join(root, "state"), Granularity: granularity, MaxUnitRepos: maxUnit}
	for _, id := range multirepo.AllRepos {
		rs := runtime.RepoSource{ID: id, Dir: base.Repos[id], Kind: workflow.KindAgentManaged}
		if task.IsExternal(id) {
			rs.Kind = workflow.KindExternal
			rs.TargetDir = ext.Repos[id]
		}
		spec.Repos = append(spec.Repos, rs)
	}
	plan, _, err := runtime.PlanWorkUnits(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestPlanWorkUnits_AdaptiveFollowsPredictedAPIPropagation(t *testing.T) {
	sdk, billing, order := multirepo.RepoSDK, multirepo.RepoBilling, multirepo.RepoOrder

	// T01: idl replaces types.RequestContext, which is part of platform-sdk's own
	// exported API -> sdk must change shape -> co-edit with its users.
	plan := planForTask(t, "T01_tenant_context_upgrade", runtime.GranularityAdaptive, 0)
	if want := map[string][]string{"unit:" + sdk: {sdk, billing, order}}; !reflect.DeepEqual(plan.Units, want) {
		t.Fatalf("T01 adaptive units = %v, want %v", plan.Units, want)
	}
	// With a cap of 2 only the strongest edge (sdk->billing, 3 shared symbols) merges.
	plan = planForTask(t, "T01_tenant_context_upgrade", runtime.GranularityAdaptive, 2)
	if want := map[string][]string{"unit:" + sdk: {sdk, billing}}; !reflect.DeepEqual(plan.Units, want) {
		t.Fatalf("T01 adaptive (cap 2) units = %v, want %v", plan.Units, want)
	}

	// T04: types.NewError gains a parameter; sdk absorbs it internally, its API
	// is predicted stable -> keep per-module parallelism.
	plan = planForTask(t, "T04_idl_error_retryable_only", runtime.GranularityAdaptive, 0)
	if len(plan.Units) != 0 {
		t.Fatalf("T04 adaptive should not merge, got %v", plan.Units)
	}
	for _, e := range plan.Edges {
		if e.Propagates || e.Merged {
			t.Fatalf("T04 edge %s->%s should be predicted stable: %+v", e.From, e.To, e)
		}
	}

	// Fixed granularities ignore the analysis.
	if plan := planForTask(t, "T04_idl_error_retryable_only", runtime.GranularitySingle, 0); !reflect.DeepEqual(plan.Units, map[string][]string{"unit:" + sdk: {sdk, billing, order}}) {
		t.Fatalf("single granularity units = %v", plan.Units)
	}
	if plan := planForTask(t, "T01_tenant_context_upgrade", runtime.GranularityPerModule, 0); len(plan.Units) != 0 {
		t.Fatalf("per_module granularity must not merge, got %v", plan.Units)
	}
}

func TestGranularityArmsMapToRuntimeGranularities(t *testing.T) {
	for arm, want := range map[string]string{
		ArmRuntime:             runtime.GranularityPerModule,
		ArmRuntimeSingle:       runtime.GranularitySingle,
		ArmRuntimeAdaptive:     runtime.GranularityAdaptive,
		ArmRuntimeSpec:         runtime.GranularityPerModule,
		ArmRuntimeAdaptiveSpec: runtime.GranularityAdaptive,
		ArmRuntimeSpecGraded:   runtime.GranularityPerModule,
	} {
		if got, ok := ArmGranularity(arm); !ok || got != want {
			t.Errorf("ArmGranularity(%s) = %q,%v want %q", arm, got, ok, want)
		}
	}
	// Speculation arms differ from their base arm ONLY in the scheduling mode.
	for arm, want := range map[string]string{
		ArmRuntime:             runtime.SpeculationOff,
		ArmRuntimeAdaptive:     runtime.SpeculationOff,
		ArmRuntimeSpec:         runtime.SpeculationInterfaceFirst,
		ArmRuntimeAdaptiveSpec: runtime.SpeculationInterfaceFirst,
		ArmRuntimeSpecGraded:   runtime.SpeculationInterfaceFirst,
	} {
		if got := ArmSpeculation(arm); got != want {
			t.Errorf("ArmSpeculation(%s) = %q want %q", arm, got, want)
		}
	}
	// The graded arm differs from the spec arm ONLY in the invalidation mode.
	if ArmInvalidation(ArmRuntimeSpecGraded) != runtime.InvalidationGraded || ArmInvalidation(ArmRuntimeSpec) != runtime.InvalidationConservative {
		t.Error("only the graded arm uses graded invalidation")
	}
	if _, ok := ArmGranularity(ArmBaseline); ok {
		t.Error("baseline arm is not a runtime granularity arm")
	}
	st := workflow.State{
		TopoOrder: []string{"idl", "sdk", "billing", "order"},
		Nodes: map[string]*workflow.NodeState{
			"idl":     {RepoID: "idl", Kind: workflow.KindExternal},
			"sdk":     {RepoID: "sdk", Kind: workflow.KindAgentManaged, Unit: "unit:sdk"},
			"billing": {RepoID: "billing", Kind: workflow.KindAgentManaged, Unit: "unit:sdk"},
			"order":   {RepoID: "order", Kind: workflow.KindAgentManaged},
		},
	}
	n, units := summarizeUnits(st)
	if n != 2 || !reflect.DeepEqual(units, map[string][]string{"unit:sdk": {"sdk", "billing"}}) {
		t.Fatalf("summarizeUnits = %d %v", n, units)
	}
}
