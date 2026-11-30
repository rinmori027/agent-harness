// Command distchaos runs the E7 distributed chaos endurance suite against local
// MySQL 8.4 for an arbitrary --duration (e.g. 60s or 2h), printing full SPEC
// metrics and offline I1-I6 verification results.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/secacy/agent-harness/internal/dist/chaos"
	"github.com/secacy/agent-harness/internal/dist/quota"
)

func main() {
	duration := flag.Duration("duration", 60*time.Second, "active chaos endurance duration (e.g. 60s, 30m, 2h)")
	drain := flag.Duration("drain", 30*time.Second, "max drain timeout after active chaos ends")
	workers := flag.Int("workers", 8, "concurrent worker count")
	rpmLimit := flag.Int("rpm", 30, "global RPM limit per window")
	rpmWindow := flag.Duration("rpm-window", time.Second, "sliding quota window duration")
	leaseTTL := flag.Duration("ttl", 600*time.Millisecond, "task lease TTL")
	faultInterval := flag.Duration("fault-interval", 350*time.Millisecond, "chaos monkey fault injection interval")
	quotaMode := flag.String("quota-mode", "centralized", "quota mode: centralized or batch_lease")
	batchSize := flag.Int("batch-size", 3, "batch size B when quota-mode=batch_lease")
	dbName := flag.String("db", "agent_harness_dist", "MySQL 8.4 database name")
	seed := flag.Int64("seed", 20261130, "deterministic RNG seed (0 = current time)")
	evidenceOut := flag.String("evidence-out", "", "optional path to write offline RunEvidence JSON")
	reportOut := flag.String("report-out", "", "optional path to write JSON Report")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	rep, err := chaos.Run(ctx, chaos.Config{
		Database:       *dbName,
		Duration:       *duration,
		DrainTimeout:   *drain,
		Workers:        *workers,
		RPMLimit:       *rpmLimit,
		RPMWindow:      *rpmWindow,
		QuotaMode:      quota.Mode(*quotaMode),
		QuotaBatchSize: *batchSize,
		LeaseTTL:       *leaseTTL,
		FaultInterval:  *faultInterval,
		Seed:           *seed,
		EvidenceOut:    *evidenceOut,
		Logf:           func(format string, args ...any) { fmt.Fprintf(os.Stderr, "[distchaos] "+format+"\n", args...) },
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaos run error: %v\n", err)
		os.Exit(1)
	}

	if *reportOut != "" {
		raw, _ := json.MarshalIndent(rep, "", "  ")
		_ = os.WriteFile(*reportOut, append(raw, '\n'), 0o600)
	}

	fmt.Printf("=== E7 Chaos Endurance Report (seed=%d) ===\n", rep.Seed)
	fmt.Printf("Environment      : single-host multi-worker, MySQL 8.4 (%s), workers=%d, TTL=%s, RPM=%d/%s\n",
		rep.IsolationLevel, rep.Workers, rep.LeaseTTL, rep.RPMLimit, rep.RPMWindow)
	fmt.Printf("Duration         : active=%s drain=%s total=%s\n",
		rep.Duration.Round(time.Millisecond), rep.DrainDuration.Round(time.Millisecond), rep.TotalElapsed.Round(time.Millisecond))
	fmt.Printf("Tasks            : total=%d (succeeded=%d failed=%d quarantined=%d)\n",
		rep.TasksEnqueued, rep.TasksSucceeded, rep.TasksFailed, rep.TasksQuarantined)
	fmt.Printf("Steps & Recovery : committed=%d redone_steps=%d max_task_wait=%s\n",
		rep.StepsCommitted, rep.RedoneSteps, rep.MaxTaskWait.Round(time.Millisecond))
	fmt.Printf("Quota & External : llm_reqs=%d dup_llm=%d prs=%d max_rpm=%d/%d util=%.1f%%\n",
		rep.CheckReport.Metrics.LLMRequestCount, rep.CheckReport.Metrics.DuplicateLLMCalls,
		rep.CheckReport.Metrics.PRCount, rep.CheckReport.Metrics.MaxSlidingWindowRPM, rep.RPMLimit, rep.QuotaUtilizationPct)
	fmt.Printf("Takeover Latency : count=%d P50=%s P99=%s Max=%s\n",
		rep.CheckReport.Metrics.TakeoverCount,
		rep.CheckReport.Metrics.TakeoverP50.Round(time.Millisecond),
		rep.CheckReport.Metrics.TakeoverP99.Round(time.Millisecond),
		rep.CheckReport.Metrics.TakeoverMax.Round(time.Millisecond))
	fmt.Printf("MySQL & CAS GC   : deadlocks=%d lock_timeouts=%d fenced_rejections=%d gc_deleted_snaps=%d gc_deleted_blobs=%d\n",
		rep.MySQLDeadlocks, rep.MySQLLockTimeouts, rep.FencedRejections, rep.CASGCDeletedSnapshots, rep.CASGCDeletedBlobs)
	fmt.Printf("Faults Injected  : %+v\n", rep.FaultsInjected)
	fmt.Printf("Invariants I1-I6 : passed=%v by_id=%+v\n", rep.CheckReport.Passed, rep.CheckReport.ByID)

	if len(rep.CheckReport.Violations) > 0 {
		fmt.Println("Violations:")
		for _, v := range rep.CheckReport.Violations {
			fmt.Printf("  - [%s] task=%s: %s\n", v.Invariant, v.TaskID, v.Detail)
		}
	}

	// Safety invariants I1-I4 must NEVER be violated!
	if !rep.CheckReport.ByID["I1"] || !rep.CheckReport.ByID["I2"] || !rep.CheckReport.ByID["I3"] || !rep.CheckReport.ByID["I4"] || !rep.CheckReport.ByID["I5"] {
		os.Exit(2)
	}
}
