package verify

import (
	"context"
	"testing"
	"time"
)

func TestMockPRFaultModesAndD5Reconciliation(t *testing.T) {
	ctx := context.Background()

	t.Run("crash_before_process_creates_zero_prs", func(t *testing.T) {
		srv := NewMockPRServer(MockPRConfig{
			FaultRule: func(attempt int64, _ PRCreateRequest) MockPRFaultDecision {
				if attempt == 1 {
					return MockPRFaultDecision{Fault: PRFaultCrashBeforeProcess}
				}
				return MockPRFaultDecision{}
			},
		})
		defer srv.Close()
		client := &MockPRClient{BaseURL: srv.URL()}
		branch := PRBranchName("task-a", 3)

		if _, err := client.CreatePR(ctx, PRCreateRequest{
			Branch: branch, TaskID: "task-a", Seq: 3, Epoch: 1, IntentID: "int-1", CreateIfNotExists: true,
		}); err == nil {
			t.Fatalf("expected error on crash_before_process")
		}
		if len(srv.PRs()) != 0 {
			t.Fatalf("expected 0 PRs created before crash, got %d", len(srv.PRs()))
		}

		// Takeover worker retries and creates PR cleanly.
		resp, err := client.CreatePR(ctx, PRCreateRequest{
			Branch: branch, TaskID: "task-a", Seq: 3, Epoch: 2, IntentID: "int-1", CreateIfNotExists: true,
		})
		if err != nil || !resp.CreatedNew || resp.PR.Branch != branch {
			t.Fatalf("retry after crash_before_process failed: resp=%+v err=%v", resp, err)
		}
		if len(srv.PRs()) != 1 {
			t.Fatalf("expected exactly 1 PR, got %d", len(srv.PRs()))
		}
	})

	t.Run("drop_after_process_naive_retry_duplicates_but_idempotent_create_dedups", func(t *testing.T) {
		srv := NewMockPRServer(MockPRConfig{
			FaultRule: func(attempt int64, _ PRCreateRequest) MockPRFaultDecision {
				if attempt == 1 {
					return MockPRFaultDecision{Fault: PRFaultDropAfterProcess}
				}
				return MockPRFaultDecision{}
			},
		})
		defer srv.Close()
		client := &MockPRClient{BaseURL: srv.URL()}
		branch := PRBranchName("task-b", 4)

		// First attempt: PR created on server, then TCP dropped before client receives response.
		if _, err := client.CreatePR(ctx, PRCreateRequest{
			Branch: branch, TaskID: "task-b", Seq: 4, Epoch: 1, IntentID: "int-2",
		}); err == nil {
			t.Fatalf("expected EOF error on drop_after_process")
		}
		if len(srv.PRs()) != 1 {
			t.Fatalf("expected 1 PR already created on server, got %d", len(srv.PRs()))
		}

		// Safe D5 retry with CreateIfNotExists reuses existing PR without duplicating.
		resp, err := client.CreatePR(ctx, PRCreateRequest{
			Branch: branch, TaskID: "task-b", Seq: 4, Epoch: 2, IntentID: "int-2", CreateIfNotExists: true,
		})
		if err != nil || resp.CreatedNew || resp.PR.ID != srv.PRs()[0].ID {
			t.Fatalf("expected idempotent reuse, got resp=%+v err=%v", resp, err)
		}
		if len(srv.PRs()) != 1 {
			t.Fatalf("expected still 1 PR after idempotent retry, got %d", len(srv.PRs()))
		}

		// Control comparison: naive non-idempotent retry DOES duplicate (proves server reproduces E3 failure).
		respDup, err := client.CreatePR(ctx, PRCreateRequest{
			Branch: branch, TaskID: "task-b", Seq: 4, Epoch: 3, IntentID: "int-2",
		})
		if err != nil || !respDup.CreatedNew || len(srv.PRs()) != 2 {
			t.Fatalf("expected naive retry to create duplicate PR, got resp=%+v total=%d err=%v", respDup, len(srv.PRs()), err)
		}
	})

	t.Run("delayed_visibility_hides_query_until_bound_but_create_if_not_exists_safe", func(t *testing.T) {
		visDelay := 120 * time.Millisecond
		srv := NewMockPRServer(MockPRConfig{
			DefaultVisibilityDelay: visDelay,
			FaultRule: func(attempt int64, _ PRCreateRequest) MockPRFaultDecision {
				if attempt == 1 {
					return MockPRFaultDecision{Fault: PRFaultDropAfterProcess, VisibilityDelay: visDelay}
				}
				return MockPRFaultDecision{VisibilityDelay: visDelay}
			},
		})
		defer srv.Close()
		client := &MockPRClient{BaseURL: srv.URL()}
		branch := PRBranchName("task-c", 5)

		// Attempt 1 creates PR with visibility delay and drops response.
		_, _ = client.CreatePR(ctx, PRCreateRequest{
			Branch: branch, TaskID: "task-c", Seq: 5, Epoch: 1, IntentID: "int-3", IdempotencyKey: "task-c:5",
		})

		// Immediate single query sees 0 visible PRs (hidden by eventual consistency window!).
		visible, err := client.QueryByBranch(ctx, branch)
		if err != nil {
			t.Fatal(err)
		}
		if len(visible) != 0 {
			t.Fatalf("expected 0 visible PRs during visibility delay, got %d", len(visible))
		}
		if q := srv.Queries(); len(q) != 1 || q[0].HiddenCount != 1 {
			t.Fatalf("expected 1 hidden PR recorded in query audit, got %+v", q)
		}

		// D5 option A: CreateIfNotExists / IdempotencyKey during hidden window still deduplicates!
		resp, err := client.CreatePR(ctx, PRCreateRequest{
			Branch: branch, TaskID: "task-c", Seq: 5, Epoch: 2, IntentID: "int-3", CreateIfNotExists: true,
		})
		if err != nil || resp.CreatedNew || len(srv.PRs()) != 1 {
			t.Fatalf("expected CreateIfNotExists to find hidden PR without duplicating, got resp=%+v count=%d err=%v", resp, len(srv.PRs()), err)
		}

		// D5 option B: Waiting past visibility upper bound reveals the PR on query.
		time.Sleep(visDelay + 20*time.Millisecond)
		visibleAfter, err := client.QueryByBranch(ctx, branch)
		if err != nil || len(visibleAfter) != 1 || visibleAfter[0].ID != resp.PR.ID {
			t.Fatalf("expected 1 visible PR after visibility bound, got %+v err=%v", visibleAfter, err)
		}
	})
}
