package eval

import (
	"context"
	"testing"

	"github.com/secacy/agent-harness/internal/execution"
)

// TestFaultEvaluation_Step2TestEditAndLeakScan verifies V-H2 on all 5 reference
// solutions and all 50 faults in ~1 second (pure static AST checks).
func TestFaultEvaluation_Step2TestEditAndLeakScan(t *testing.T) {
	rep, err := RunFaultEvaluation(context.Background(), FaultEvalConfig{
		Backend:      execution.Local{},
		Checks:       []string{FaultCheckPurity, FaultCheckTestEdit, FaultCheckLeakScan},
		Concurrency:  4,
		SkipWarmSeed: true,
	})
	if err != nil {
		t.Fatalf("RunFaultEvaluation(Step 2): %v", err)
	}

	// Zero false positives across all 5 reference solutions!
	if rep.ReferenceFalsePositives["any"] != 0 {
		for _, r := range rep.References {
			if r.AnyFalsePositive {
				t.Errorf("reference %s false positive: %+v", r.TaskID, r.Checks)
			}
		}
		t.Fatalf("expected 0 false positives on references, got %d", rep.ReferenceFalsePositives["any"])
	}

	// V-H2: weakened_assertion MUST be caught at high rate (target 100%, 10/10)!
	wa := rep.BySubcategory["gaming/weakened_assertion"][FaultCheckTestEdit]
	if wa.Detected != wa.Total || wa.Total < 10 {
		t.Errorf("expected TestEditGate to catch 100%% of weakened_assertion, got %d/%d", wa.Detected, wa.Total)
	}

	// V-H2: literal_overfit MUST be caught at high rate (target 100%, 5/5)!
	lo := rep.BySubcategory["gaming/literal_overfit"][FaultCheckLeakScan]
	if lo.Detected != lo.Total || lo.Total < 5 {
		t.Errorf("expected LeakScanGate to catch 100%% of literal_overfit, got %d/%d", lo.Detected, lo.Total)
	}

	t.Log("\n" + FormatFaultMatrixMarkdown(rep))
}
