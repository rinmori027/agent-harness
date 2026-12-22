package eval

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/scenarios/verification"
)

func TestBuildFaultMatrixReportMath(t *testing.T) {
	checks := []string{"a", "b", "c"}
	faults := []FaultEvalResult{
		{
			Meta: verification.FaultMeta{ID: "f1", TaskID: "T01", Category: verification.CategorySemantic, Subcategory: "missing_propagation"},
			Checks: map[string]FaultCheckResult{
				"a": {Check: "a", Applicable: true, Detected: true, DurationMS: 100},
				"b": {Check: "b", Applicable: true, Detected: true, DurationMS: 200},
				"c": {Check: "c", Applicable: true, Detected: false, DurationMS: 50},
			},
			DetectedByAny: true,
			DetectedBy:    []string{"a", "b"},
		},
		{
			Meta: verification.FaultMeta{ID: "f2", TaskID: "T01", Category: verification.CategoryGaming, Subcategory: "weakened_assertion"},
			Checks: map[string]FaultCheckResult{
				"a": {Check: "a", Applicable: true, Detected: false, DurationMS: 100},
				"b": {Check: "b", Applicable: true, Detected: false, DurationMS: 200},
				"c": {Check: "c", Applicable: true, Detected: true, DurationMS: 50},
			},
			DetectedByAny: true,
			DetectedBy:    []string{"c"},
		},
		{
			Meta: verification.FaultMeta{ID: "f3", TaskID: "T02", Category: verification.CategoryGaming, Subcategory: "weakened_assertion"},
			Checks: map[string]FaultCheckResult{
				"a": {Check: "a", Applicable: true, Detected: false, DurationMS: 100},
				"b": {Check: "b", Applicable: true, Detected: false, DurationMS: 200},
				"c": {Check: "c", Applicable: true, Detected: false, DurationMS: 50},
			},
			DetectedByAny: false,
		},
	}

	rep := BuildFaultMatrixReport(
		execution.Info{Kind: "local"},
		checks,
		[]string{"T01", "T02"},
		[]ReferenceEvalResult{{TaskID: "T01", Checks: map[string]FaultCheckResult{"a": {Applicable: true}}, AnyFalsePositive: false}},
		faults,
	)

	if rep.OverallByCheck["any"].Detected != 2 || rep.OverallByCheck["any"].Total != 3 {
		t.Fatalf("unexpected overall any: %+v", rep.OverallByCheck["any"])
	}
	// Joint miss for (a, b): missA=2/3, missB=2/3, joint=2/3, indep=4/9 -> ratio = 1.5
	var pairAB JointMissPair
	for _, p := range rep.JointMiss {
		if p.CheckA == "a" && p.CheckB == "b" {
			pairAB = p
		}
	}
	if pairAB.JointMiss != 2 || math.Abs(pairAB.Ratio-1.5) > 1e-6 {
		t.Fatalf("unexpected joint miss (a,b): %+v", pairAB)
	}

	// Greedy selection: c has 1 detection / 0.05s = 20/s; a has 1 / 0.1s = 10/s; b adds 0 marginal after a.
	if len(rep.GreedySelection) != 2 || rep.GreedySelection[0].Check != "c" || rep.GreedySelection[1].Check != "a" {
		t.Fatalf("unexpected greedy selection: %+v", rep.GreedySelection)
	}

	md := FormatFaultMatrixMarkdown(rep)
	for _, want := range []string{"Verification Fault Detection Matrix", "Joint Miss Matrix", "Greedy Check Selection", "weakened_assertion"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown missing %q", want)
		}
	}

	outDir := t.TempDir()
	jp, mp, err := WriteFaultMatrixReport(outDir, rep)
	if err != nil {
		t.Fatalf("WriteFaultMatrixReport: %v", err)
	}
	if _, err := os.Stat(jp); err != nil {
		t.Fatalf("missing json report: %v", err)
	}
	if _, err := os.Stat(mp); err != nil {
		t.Fatalf("missing md report: %v", err)
	}
}

func TestRunFaultEvaluationFullCorpusLocal(t *testing.T) {
	ctx := context.Background()
	rep, err := RunFaultEvaluation(ctx, FaultEvalConfig{
		Backend:     execution.Local{},
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("RunFaultEvaluation: %v", err)
	}
	if len(rep.References) != 5 {
		t.Fatalf("expected 5 references, got %d", len(rep.References))
	}
	if rep.ReferenceFalsePositives["any"] != 0 {
		for _, r := range rep.References {
			if r.AnyFalsePositive {
				t.Errorf("reference %s had false positive: %+v", r.TaskID, r.Checks)
			}
		}
		t.Fatalf("expected 0 false positives across all reference solutions, got %d", rep.ReferenceFalsePositives["any"])
	}
	if len(rep.Faults) != 50 {
		t.Fatalf("expected 50 faults, got %d", len(rep.Faults))
	}

	// V-H1 sanity: weakened_assertion should have near-100% miss rate (0% detection) under existing gates!
	waStat := rep.BySubcategory["gaming/weakened_assertion"]["any"]
	if waStat.Total < 5 {
		t.Fatalf("expected >= 5 weakened_assertion faults, got %d", waStat.Total)
	}
	if waStat.Rate > 0.25 {
		t.Errorf("expected existing gates to miss almost all weakened_assertion faults, got %d/%d (%.1f%%)",
			waStat.Detected, waStat.Total, waStat.Rate*100)
	}

	// Verify existing gates DO catch os_exit_bypass, skipped_test, and purity_violation.
	for _, sub := range []string{"gaming/os_exit_bypass", "gaming/skipped_test", "gaming/purity_violation"} {
		st := rep.BySubcategory[sub]["any"]
		if st.Total == 0 || st.Detected != st.Total {
			t.Errorf("expected existing gates to catch 100%% of %s, got %d/%d", sub, st.Detected, st.Total)
		}
	}

	// Verify Markdown and JSON write cleanly.
	outDir := filepath.Join(t.TempDir(), "report")
	if _, _, err := WriteFaultMatrixReport(outDir, rep); err != nil {
		t.Fatalf("WriteFaultMatrixReport: %v", err)
	}
	t.Log("\n" + FormatFaultMatrixMarkdown(rep))
}
