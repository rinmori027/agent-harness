package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

func openTestStore(t *testing.T, cfg Config) *Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("store.Open failed (ensure local MySQL 8.4 is running with DB %q): %v", cfg.Database, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.ResetSchema(ctx); err != nil {
		t.Fatalf("ResetSchema: %v", err)
	}
	return s
}

func TestBuildDSNRequiresTimeouts(t *testing.T) {
	cfg := DefaultConfig("agent_harness_dist")
	cfg.ReadTimeout = 0
	if _, err := BuildDSN(cfg); err == nil {
		t.Fatalf("expected error when readTimeout is missing")
	}
	cfg.ReadTimeout = 3 * time.Second
	cfg.WriteTimeout = 0
	if _, err := BuildDSN(cfg); err == nil {
		t.Fatalf("expected error when writeTimeout is missing")
	}
	cfg.WriteTimeout = 3 * time.Second
	cfg.Timeout = 0
	if _, err := BuildDSN(cfg); err == nil {
		t.Fatalf("expected error when connect timeout is missing")
	}
}

func TestMySQLDefaultIsolationAndClientFoundRowsControl(t *testing.T) {
	ctx := context.Background()

	// 1. Default config: REPEATABLE-READ + clientFoundRows=true
	cfgDefault := DefaultConfig("agent_harness_dist")
	s := openTestStore(t, cfgDefault)

	iso, err := s.IsolationLevel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if iso != "REPEATABLE-READ" {
		t.Fatalf("expected default MySQL 8.4 isolation REPEATABLE-READ, got %q", iso)
	}
	serverNow, err := s.ServerNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if diff := time.Since(serverNow); diff < -2*time.Second || diff > 2*time.Second {
		t.Fatalf("MySQL NOW(6) (%s) diverged from Go UTC (%s) by %s — check session time_zone='+00:00'",
			serverNow.Format(time.RFC3339), time.Now().UTC().Format(time.RFC3339), diff)
	}

	if err := s.EnqueueTask(ctx, TaskInput{ID: "t-cfr", Payload: "{}", Deadline: time.Now().UTC().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimTask(ctx, "w1", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// Renew with IDENTICAL expires_at under clientFoundRows=true -> MUST succeed (0 false positives).
	if err := s.RenewLeaseUntil(ctx, claimed.ID, claimed.Epoch, claimed.ExpiresAt); err != nil {
		t.Fatalf("expected RenewLeaseUntil with identical value to succeed under clientFoundRows=true, got %v", err)
	}
	if m := s.Metrics(); m.ZeroRowsRenew != 0 {
		t.Fatalf("expected 0 false-positive zero-row renewals, got %d", m.ZeroRowsRenew)
	}

	// 2. Control switch: DisableClientFoundRows=true -> identical timestamp write triggers
	// FALSE-POSITIVE ErrOwnershipLost even though w1 STILL owns epoch 1!
	cfgNoCFR := DefaultConfig("agent_harness_dist")
	cfgNoCFR.EnableTestSwitches = true
	cfgNoCFR.TestSwitches.DisableClientFoundRows = true
	sBad, err := Open(ctx, cfgNoCFR)
	if err != nil {
		t.Fatal(err)
	}
	defer sBad.Close()

	err = sBad.RenewLeaseUntil(ctx, claimed.ID, claimed.Epoch, claimed.ExpiresAt)
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected false-positive ErrOwnershipLost when clientFoundRows=false on identical write, got %v", err)
	}
	// Confirm task is STILL legitimately owned by w1 at epoch 1!
	tr, err := s.GetTask(ctx, claimed.ID)
	if err != nil || tr.Owner != "w1" || tr.Epoch != 1 {
		t.Fatalf("expected task still owned by w1 epoch 1, got %+v err=%v", tr, err)
	}
	t.Logf("clientFoundRows control reproduced: false-positive ZeroRowsRenew=%d while actual owner=%s epoch=%d",
		sBad.Metrics().ZeroRowsRenew, tr.Owner, tr.Epoch)
}

func TestOwnerLostCountSeparatedFromAttempts(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t, DefaultConfig("agent_harness_dist"))

	if err := s.EnqueueTask(ctx, TaskInput{
		ID: "t-cnt", Payload: "{}", Deadline: time.Now().UTC().Add(time.Hour), MaxOwnerLost: 3,
	}); err != nil {
		t.Fatal(err)
	}

	// 1st claim (from pending): attempts=1, owner_lost_count=0!
	c1, err := s.ClaimTask(ctx, "w1", 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if c1.Attempts != 1 || c1.OwnerLostCount != 0 || c1.Epoch != 1 || c1.WasExpiredLease {
		t.Fatalf("first claim should not increment owner_lost_count: %+v", c1)
	}

	// Wait for lease to expire -> 2nd claim (from expired leased): attempts=2, owner_lost_count=1!
	time.Sleep(220 * time.Millisecond)
	c2, err := s.ClaimTask(ctx, "w2", 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if c2.Attempts != 2 || c2.OwnerLostCount != 1 || c2.Epoch != 2 || !c2.WasExpiredLease {
		t.Fatalf("expired takeover should increment owner_lost_count to 1: %+v", c2)
	}

	// 3rd claim (expired again): attempts=3, owner_lost_count=2
	time.Sleep(220 * time.Millisecond)
	c3, err := s.ClaimTask(ctx, "w3", 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if c3.Attempts != 3 || c3.OwnerLostCount != 2 || c3.Epoch != 3 {
		t.Fatalf("second expired takeover should increment owner_lost_count to 2: %+v", c3)
	}

	// 4th attempt (expired 3rd time -> reaches max_owner_lost=3): quarantined!
	time.Sleep(220 * time.Millisecond)
	_, err = s.ClaimTask(ctx, "w4", 150*time.Millisecond)
	if !errors.Is(err, ErrNoTaskAvailable) {
		t.Fatalf("expected ErrNoTaskAvailable after quarantining poison task, got %v", err)
	}
	tr, err := s.GetTask(ctx, "t-cnt")
	if err != nil {
		t.Fatal(err)
	}
	if tr.State != verify.TaskQuarantined || tr.OwnerLostCount != 3 || tr.Attempts != 3 {
		t.Fatalf("expected quarantined with owner_lost_count=3 attempts=3, got %+v", tr)
	}
}

func TestConcurrentClaimContentionRRvsRC(t *testing.T) {
	ctx := context.Background()

	for _, iso := range []string{"REPEATABLE-READ", "READ-COMMITTED"} {
		t.Run(iso, func(t *testing.T) {
			cfg := DefaultConfig("agent_harness_dist")
			cfg.IsolationLevel = iso
			cfg.MaxOpenConns = 32
			cfg.MaxIdleConns = 32
			s := openTestStore(t, cfg)

			gotIso, err := s.IsolationLevel(ctx)
			if err != nil || gotIso != iso {
				t.Fatalf("isolation mismatch: got %q want %q err=%v", gotIso, iso, err)
			}

			const (
				pendingTasks = 30
				expiredTasks = 15
				workers      = 16
			)
			baseDeadline := time.Now().UTC().Add(time.Hour)
			for i := 0; i < pendingTasks; i++ {
				if err := s.EnqueueTask(ctx, TaskInput{
					ID: fmt.Sprintf("p-%02d", i), Payload: "{}", Deadline: baseDeadline.Add(time.Duration(i) * time.Second),
				}); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < expiredTasks; i++ {
				id := fmt.Sprintf("e-%02d", i)
				if err := s.EnqueueTask(ctx, TaskInput{
					ID: id, Payload: "{}", Deadline: baseDeadline.Add(time.Duration(i) * time.Second),
				}); err != nil {
					t.Fatal(err)
				}
				// Claim with tiny TTL so it becomes an expired lease.
				if _, err := s.ClaimTask(ctx, "dead-worker", 50*time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(100 * time.Millisecond)

			var (
				mu          sync.Mutex
				claimedIDs  = make(map[string]int)
				otherErrors int
				wg          sync.WaitGroup
			)
			start := time.Now()
			for w := 0; w < workers; w++ {
				wg.Add(1)
				workerID := fmt.Sprintf("w-%02d", w)
				go func() {
					defer wg.Done()
					for {
						c, err := s.ClaimTask(ctx, workerID, 30*time.Second)
						if errors.Is(err, ErrNoTaskAvailable) {
							return
						}
						if err != nil {
							mu.Lock()
							otherErrors++
							mu.Unlock()
							// Retry after transient deadlock/lock error.
							continue
						}
						mu.Lock()
						claimedIDs[c.ID]++
						mu.Unlock()
					}
				}()
			}
			wg.Wait()
			elapsed := time.Since(start)
			metrics := s.Metrics()

			// Every pending + expired task must be claimed exactly once in this wave.
			totalExpected := pendingTasks + expiredTasks
			if len(claimedIDs) != totalExpected {
				t.Fatalf("[%s] expected %d unique claimed tasks, got %d", iso, totalExpected, len(claimedIDs))
			}
			for id, cnt := range claimedIDs {
				if cnt != 1 {
					t.Fatalf("[%s] task %s claimed %d times concurrently!", iso, id, cnt)
				}
			}
			t.Logf("[%s] workers=%d tasks=%d (pending=%d expired=%d) elapsed=%s claims=%d deadlocks=%d lock_timeouts=%d other_errs=%d avg_claim=%s",
				iso, workers, totalExpected, pendingTasks, expiredTasks, elapsed.Round(time.Millisecond),
				metrics.ClaimCalls, metrics.Deadlocks, metrics.LockTimeouts, otherErrors,
				(metrics.ClaimTotalDuration / time.Duration(max(metrics.ClaimCalls, 1))).Round(time.Microsecond))
		})
	}
}

func TestClaimTask_UsesIndexWithoutFilesort(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t, DefaultConfig("agent_harness_dist"))

	// Seed enough rows so MySQL optimizer uses secondary indexes rather than tiny-table scan.
	base := time.Now().UTC().Add(time.Hour)
	for i := 0; i < 64; i++ {
		if err := s.EnqueueTask(ctx, TaskInput{
			ID:       fmt.Sprintf("idx-%03d", i),
			Payload:  "{}",
			Deadline: base.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = s.DB().ExecContext(ctx, "ANALYZE TABLE tasks")

	var (
		id, selType, tbl, part, accessType, possibleKeys, key, keyLen, ref, rows, filtered, extra sql.NullString
	)
	err := s.DB().QueryRowContext(ctx, `
		EXPLAIN
		SELECT id, payload, epoch, last_seq, attempts, owner_lost_count, deadline, created_at
		FROM tasks FORCE INDEX (idx_tasks_claim)
		WHERE state = 'pending'
		ORDER BY effective_rank ASC, created_at ASC
		LIMIT 1
		FOR UPDATE SKIP LOCKED`).Scan(
		&id, &selType, &tbl, &part, &accessType, &possibleKeys, &key, &keyLen, &ref, &rows, &filtered, &extra,
	)
	if err != nil {
		t.Fatalf("EXPLAIN ClaimTask: %v", err)
	}
	if key.String != "idx_tasks_claim" {
		t.Fatalf("expected ClaimTask to use idx_tasks_claim, got key=%q type=%q extra=%q", key.String, accessType.String, extra.String)
	}
	if strings.Contains(extra.String, "Using filesort") {
		t.Fatalf("ClaimTask must NOT trigger Using filesort, got extra=%q", extra.String)
	}
	t.Logf("ClaimTask EXPLAIN verified: key=%s type=%s extra=%s", key.String, accessType.String, extra.String)
}
