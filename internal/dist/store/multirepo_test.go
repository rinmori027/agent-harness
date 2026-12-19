package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestTwoLevelBudget_ConcurrentConservationAndUnknownCrashAccounting(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t, DefaultConfig("agent_harness_dist"))

	// ChangeSet cap = 1000 micros; 2 repos each capped at 700 micros.
	// Note: sum of repo caps (1400) > ChangeSet cap (1000) to prove BOTH levels enforce!
	const (
		csLimit   int64 = 1000
		nodeLimit int64 = 700
	)
	if err := s.CreateChangeSet(ctx, ChangeSetRow{
		ID:                "cs-budget-1",
		SpecSHA256:        "0000000000000000000000000000000000000000000000000000000000000001",
		Title:             "Two-level budget concurrency test",
		BudgetLimitMicros: csLimit,
	}); err != nil {
		t.Fatal(err)
	}
	for _, repoID := range []string{"order-svc", "billing-svc"} {
		if err := s.UpsertRepoNode(ctx, RepoNodeRow{
			ChangeSetID:       "cs-budget-1",
			RepoID:            repoID,
			ModulePath:        "github.com/acme/" + repoID,
			Mode:              "agent_managed",
			State:             "running",
			Epoch:             2,
			BudgetLimitMicros: nodeLimit,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Stale epoch (1 != 2) MUST be rejected with ErrOwnershipLost!
	if err := s.ReserveTwoLevelBudget(ctx, "stale-res", "cs-budget-1", "order-svc", 1, 100); !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected ErrOwnershipLost for stale epoch reservation, got %v", err)
	}

	// 2. Concurrent reservations from 16 goroutines across both repos (each requesting 100 micros).
	//    Some settle at 80 micros, some crash and call MarkBudgetUnknown (conservatively retaining 100).
	var (
		wg       sync.WaitGroup
		accepted atomic.Int64
		rejected atomic.Int64
	)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			repoID := "order-svc"
			if idx%2 == 1 {
				repoID = "billing-svc"
			}
			resID := fmt.Sprintf("res-%02d", idx)
			err := s.ReserveTwoLevelBudget(ctx, resID, "cs-budget-1", repoID, 2, 100)
			if err != nil {
				if errors.Is(err, ErrBudgetExceeded) {
					rejected.Add(1)
					return
				}
				t.Errorf("unexpected error on %s: %v", resID, err)
				return
			}
			accepted.Add(1)
			// Idempotent replay of same reservationID must succeed without double-charging!
			if err := s.ReserveTwoLevelBudget(ctx, resID, "cs-budget-1", repoID, 2, 100); err != nil {
				t.Errorf("idempotent replay of %s failed: %v", resID, err)
			}
			if idx%4 == 0 {
				// Simulate worker crash with unknown spend -> conservative unknown_micros!
				if err := s.MarkBudgetUnknown(ctx, resID); err != nil {
					t.Errorf("MarkBudgetUnknown(%s): %v", resID, err)
				}
			} else {
				if err := s.SettleTwoLevelBudget(ctx, resID, 80); err != nil {
					t.Errorf("SettleTwoLevelBudget(%s): %v", resID, err)
				}
			}
		}(i)
	}
	wg.Wait()

	csRow, err := s.GetChangeSetBudget(ctx, "cs-budget-1")
	if err != nil {
		t.Fatal(err)
	}
	csTotal := csRow.SpentMicros + csRow.ReservedMicros + csRow.UnknownMicros
	if csTotal > csLimit || csRow.ReservedMicros != 0 {
		t.Fatalf("I3 VIOLATION on ChangeSet: spent=%d reserved=%d unknown=%d total=%d limit=%d",
			csRow.SpentMicros, csRow.ReservedMicros, csRow.UnknownMicros, csTotal, csLimit)
	}
	var sumNodes int64
	for _, repoID := range []string{"order-svc", "billing-svc"} {
		nr, err := s.GetRepoNode(ctx, "cs-budget-1", repoID)
		if err != nil {
			t.Fatal(err)
		}
		nt := nr.SpentMicros + nr.ReservedMicros + nr.UnknownMicros
		if nt > nodeLimit || nr.ReservedMicros != 0 {
			t.Fatalf("I3 VIOLATION on RepoNode %s: spent=%d reserved=%d unknown=%d total=%d limit=%d",
				repoID, nr.SpentMicros, nr.ReservedMicros, nr.UnknownMicros, nt, nodeLimit)
		}
		sumNodes += nt
	}
	if sumNodes != csTotal {
		t.Fatalf("ChangeSet total (%d) != sum of RepoNode totals (%d)", csTotal, sumNodes)
	}
	if rejected.Load() == 0 {
		t.Fatalf("expected budget cap to reject excess concurrent reservations, accepted=%d rejected=%d", accepted.Load(), rejected.Load())
	}
	t.Logf("I3 two-level MySQL budget PASS: accepted=%d rejected=%d cs_spent=%d cs_unknown=%d limit=%d deadlocks=%d",
		accepted.Load(), rejected.Load(), csRow.SpentMicros, csRow.UnknownMicros, csLimit, s.Metrics().Deadlocks)
}
