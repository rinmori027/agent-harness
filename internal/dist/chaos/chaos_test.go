package chaos

import (
	"context"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

func TestM6_E7_ChaosEndurance(t *testing.T) {
	ctx := context.Background()
	rep, err := Run(ctx, Config{
		Database:      "agent_harness_dist",
		Duration:      10 * time.Second,
		DrainTimeout:  20 * time.Second,
		Workers:       8,
		RPMLimit:      30,
		RPMWindow:     1000 * time.Millisecond,
		LeaseTTL:      600 * time.Millisecond,
		FaultInterval: 250 * time.Millisecond,
		Seed:          20261130,
		Logf:          t.Logf,
	})
	if err != nil {
		t.Fatalf("chaos.Run failed: %v", err)
	}

	t.Logf("E7 CHAOS (10s, seed=%d): tasks=%d (ok=%d fail=%d quar=%d) steps=%d redone=%d llm=%d dup_llm=%d prs=%d max_rpm=%d/%d util=%.1f%% takeovers=%d (P50=%s P99=%s Max=%s) max_wait=%s deadlocks=%d fenced=%d gc_snaps=%d faults=%+v",
		rep.Seed, rep.TasksEnqueued, rep.TasksSucceeded, rep.TasksFailed, rep.TasksQuarantined,
		rep.StepsCommitted, rep.RedoneSteps,
		rep.CheckReport.Metrics.LLMRequestCount, rep.CheckReport.Metrics.DuplicateLLMCalls, rep.CheckReport.Metrics.PRCount,
		rep.CheckReport.Metrics.MaxSlidingWindowRPM, rep.RPMLimit, rep.QuotaUtilizationPct,
		rep.CheckReport.Metrics.TakeoverCount,
		rep.CheckReport.Metrics.TakeoverP50.Round(time.Millisecond),
		rep.CheckReport.Metrics.TakeoverP99.Round(time.Millisecond),
		rep.CheckReport.Metrics.TakeoverMax.Round(time.Millisecond),
		rep.MaxTaskWait.Round(time.Millisecond),
		rep.MySQLDeadlocks, rep.FencedRejections, rep.CASGCDeletedSnapshots, rep.FaultsInjected)

	// Zero safety violations permitted across I1-I4, plus I5 liveness!
	for _, id := range []verify.InvariantID{verify.InvariantI1, verify.InvariantI2, verify.InvariantI3, verify.InvariantI4, verify.InvariantI5} {
		if !rep.CheckReport.ByID[id] {
			t.Fatalf("E7 chaos violated %s! violations=%+v", id, rep.CheckReport.Violations)
		}
	}
	if rep.TasksSucceeded == 0 || rep.CheckReport.Metrics.TakeoverCount == 0 {
		t.Fatalf("chaos run did not exercise real completions and takeovers: ok=%d takeovers=%d",
			rep.TasksSucceeded, rep.CheckReport.Metrics.TakeoverCount)
	}
}
