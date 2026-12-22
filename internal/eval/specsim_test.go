package eval

import (
	"context"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/execution"
)

func TestRunSpeculationSimulation_ConfirmedAndMismatched(t *testing.T) {
	ctx := context.Background()
	rep, err := RunSpeculationSimulation(ctx, SpecSimConfig{
		Backend:        execution.Local{},
		Depths:         []int{2},
		Widths:         []int{1},
		MismatchProbs:  []float64{0.0, 1.0},
		InterfaceDelay: 50 * time.Millisecond,
		ImplDelay:      250 * time.Millisecond,
		RepairDelay:    50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSpeculationSimulation: %v", err)
	}
	if !rep.Simulation {
		t.Fatal("report must explicitly mark Simulation=true")
	}
	if len(rep.Comparisons) != 2 {
		t.Fatalf("expected 2 comparisons, got %d", len(rep.Comparisons))
	}
	// mp = 0.0: confirmed >= 1, mismatched == 0, all verified.
	c0 := rep.Comparisons[0]
	if !c0.AllVerified || c0.Confirmed < 1 || c0.Mismatched != 0 {
		t.Fatalf("mp=0.0 comparison unexpected: %+v", c0)
	}
	// mp = 1.0: mismatched >= 1, all verified after repair.
	c1 := rep.Comparisons[1]
	if !c1.AllVerified || c1.Mismatched < 1 {
		t.Fatalf("mp=1.0 comparison unexpected: %+v", c1)
	}
	t.Logf("\n%s", FormatSpecSimMarkdown(rep))
}
