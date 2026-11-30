package verify

import (
	"path/filepath"
	"testing"
	"time"
)

func cleanEvidence() (RunEvidence, CheckConfig) {
	t0 := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	c1 := t0.Add(1 * time.Second)
	c2 := t0.Add(5 * time.Second)
	c3 := t0.Add(6 * time.Second)
	fin := t0.Add(7 * time.Second)

	ev := RunEvidence{
		Tasks: []TaskRecord{
			{
				ID: "task-1", State: TaskSucceeded, Owner: "w2", Epoch: 2, LastSeq: 2,
				Attempts: 2, OwnerLostCount: 1, Deadline: t0.Add(time.Hour), CreatedAt: t0, FinishedAt: &fin,
			},
		},
		StepLogs: []StepLogRecord{
			{TaskID: "task-1", Seq: 1, Epoch: 1, SnapshotHash: "snap-1", PrevHash: "", StepHash: "hash-1", CommittedAt: c1},
			{TaskID: "task-1", Seq: 2, Epoch: 2, SnapshotHash: "snap-2", PrevHash: "hash-1", StepHash: "hash-2", CommittedAt: c3},
		},
		KnownSnapshots: map[string]bool{
			"snap-1": true,
			"snap-2": true,
		},
		WorkspaceChecks: []WorkspaceCheckRecord{
			{TaskID: "task-1", CommittedSeq: 2, CommittedHash: "snap-2", SnapshotExists: true, RestoredWorkspace: "snap-2"},
		},
		Intents: []IntentRecord{
			{ID: "int-llm-1", TaskID: "task-1", Seq: 1, Epoch: 1, EffectKind: EffectLLM, Status: IntentCompleted, CreatedAt: t0, CompletedAt: &c1},
			{ID: "int-llm-2", TaskID: "task-1", Seq: 2, Epoch: 2, EffectKind: EffectLLM, Status: IntentCompleted, CreatedAt: t0.Add(2 * time.Second), CompletedAt: &c2},
			{ID: "int-pr-2", TaskID: "task-1", Seq: 2, Epoch: 2, EffectKind: EffectSubmitPR, Status: IntentCompleted, CreatedAt: t0.Add(5 * time.Second), CompletedAt: &c3},
		},
		LLMRequests: []LLMRequestRecord{
			{RequestID: "r1", ArrivedAt: t0.Add(500 * time.Millisecond), TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-llm-1", StatusCode: 200, Tokens: 100},
			// Simulated crash window on step 2: epoch 1 dropped after processing, epoch 2 retried before completion (at-most-1 duplicate => valid I3).
			{RequestID: "r2a", ArrivedAt: t0.Add(2500 * time.Millisecond), TaskID: "task-1", StepSeq: 2, Epoch: 1, IntentID: "int-llm-2", StatusCode: 0, Tokens: 100},
			{RequestID: "r2b", ArrivedAt: t0.Add(4500 * time.Millisecond), TaskID: "task-1", StepSeq: 2, Epoch: 2, IntentID: "int-llm-2", StatusCode: 200, Tokens: 100},
		},
		PRCreates: []PRCreateAttempt{
			{AttemptID: "pa1", ArrivedAt: t0.Add(5200 * time.Millisecond), Branch: PRBranchName("task-1", 2), TaskID: "task-1", Seq: 2, Epoch: 2, IntentID: "int-pr-2", CreateIfNotExist: true, CreatedNew: true, PRID: "pr-1"},
		},
		PRRecords: []PRRecord{
			{ID: "pr-1", Branch: PRBranchName("task-1", 2), TaskID: "task-1", Seq: 2, Epoch: 2, IntentID: "int-pr-2", CreatedAt: t0.Add(5200 * time.Millisecond)},
		},
		Takeovers: []TakeoverRecord{
			{TaskID: "task-1", OldOwner: "w1", NewOwner: "w2", OldEpoch: 1, NewEpoch: 2, FaultAt: t0.Add(2500 * time.Millisecond), LeaseExpiresAt: t0.Add(4000 * time.Millisecond), ReclaimedAt: t0.Add(4300 * time.Millisecond)},
		},
	}
	cfg := CheckConfig{
		RPMLimit:          5,
		RPMWindow:         60 * time.Second,
		LeaseTTL:          3 * time.Second,
		ClaimPollInterval: 500 * time.Millisecond,
		TakeoverSlack:     200 * time.Millisecond,
	}
	return ev, cfg
}

func TestCheckInvariantsCleanAndPersistenceRoundTrip(t *testing.T) {
	ev, cfg := cleanEvidence()
	path := filepath.Join(t.TempDir(), "evidence.json")
	if err := SaveEvidence(path, ev); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadEvidence(path)
	if err != nil {
		t.Fatal(err)
	}

	rep := CheckInvariants(loaded, cfg)
	if !rep.Passed {
		t.Fatalf("expected clean evidence to pass all invariants, got violations: %+v", rep.Violations)
	}
	if rep.Metrics.DuplicateLLMCalls != 1 || rep.Metrics.MaxSlidingWindowRPM != 3 || rep.Metrics.TakeoverCount != 1 {
		t.Fatalf("unexpected metrics: %+v", rep.Metrics)
	}
}

func TestCheckInvariantsCatchesPoisonedLogs(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name      string
		wantFail  InvariantID
		poison    func(ev *RunEvidence, cfg *CheckConfig)
	}{
		{
			name:     "I1_duplicate_step_seq_double_write",
			wantFail: InvariantI1,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.StepLogs = append(ev.StepLogs, StepLogRecord{
					TaskID: "task-1", Seq: 2, Epoch: 1, SnapshotHash: "snap-2", PrevHash: "hash-1", StepHash: "hash-2-zombie",
				})
			},
		},
		{
			name:     "I1_non_monotonic_epoch",
			wantFail: InvariantI1,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.StepLogs[0].Epoch = 3
				ev.StepLogs[1].Epoch = 2
				ev.Tasks[0].Epoch = 3
			},
		},
		{
			name:     "I1_broken_prev_hash",
			wantFail: InvariantI1,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.StepLogs[1].PrevHash = "tampered-hash"
			},
		},
		{
			name:     "I1_tasks_last_seq_disagrees",
			wantFail: InvariantI1,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.Tasks[0].LastSeq = 1
			},
		},
		{
			name:     "I2_missing_snapshot_log_before_snapshot",
			wantFail: InvariantI2,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				delete(ev.KnownSnapshots, "snap-2")
			},
		},
		{
			name:     "I2_workspace_hash_mismatch",
			wantFail: InvariantI2,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.WorkspaceChecks[0].RestoredWorkspace = "corrupted-workspace-digest"
			},
		},
		{
			name:     "I3_duplicate_intent_same_tuple",
			wantFail: InvariantI3,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.Intents = append(ev.Intents, IntentRecord{
					ID: "int-llm-2-dup", TaskID: "task-1", Seq: 2, Epoch: 2, EffectKind: EffectLLM, Status: IntentPending,
				})
			},
		},
		{
			name:     "I3_unrecorded_llm_call_without_intent",
			wantFail: InvariantI3,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.LLMRequests = append(ev.LLMRequests, LLMRequestRecord{
					RequestID: "rogue-1", ArrivedAt: t0.Add(3 * time.Second), TaskID: "task-1", StepSeq: 99, Epoch: 2, IntentID: "missing-intent", StatusCode: 200,
				})
			},
		},
		{
			name:     "I3_three_executed_llm_calls_for_one_intent",
			wantFail: InvariantI3,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.LLMRequests = append(ev.LLMRequests, LLMRequestRecord{
					RequestID: "r2c", ArrivedAt: t0.Add(4600 * time.Millisecond), TaskID: "task-1", StepSeq: 2, Epoch: 2, IntentID: "int-llm-2", StatusCode: 200,
				})
			},
		},
		{
			name:     "I3_llm_call_after_intent_completed",
			wantFail: InvariantI3,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.LLMRequests = append(ev.LLMRequests, LLMRequestRecord{
					RequestID: "r1-late", ArrivedAt: t0.Add(2 * time.Second), TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-llm-1", StatusCode: 200,
				})
			},
		},
		{
			name:     "I3_duplicate_pr_on_same_branch",
			wantFail: InvariantI3,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.PRRecords = append(ev.PRRecords, PRRecord{
					ID: "pr-2-dup", Branch: PRBranchName("task-1", 2), TaskID: "task-1", Seq: 2, Epoch: 2, IntentID: "int-pr-2",
				})
			},
		},
		{
			name:     "I4_sliding_window_rpm_exceeded_across_minute_boundary",
			wantFail: InvariantI4,
			poison: func(ev *RunEvidence, cfg *CheckConfig) {
				cfg.RPMLimit = 4
				// 3 calls at 12:00:50 + 2 calls at 12:01:10 => 5 calls inside 20s (<60s sliding window)!
				base := time.Date(2026, 11, 30, 12, 0, 50, 0, time.UTC)
				ev.LLMRequests = nil
				ev.Intents = nil
				for i := 0; i < 5; i++ {
					ts := base.Add(time.Duration(i) * time.Second)
					if i >= 3 {
						ts = base.Add(20*time.Second + time.Duration(i-3)*time.Second)
					}
					id := "i-rpm-" + string(rune('a'+i))
					ev.Intents = append(ev.Intents, IntentRecord{ID: id, TaskID: "task-1", Seq: i + 1, Epoch: 1, EffectKind: EffectLLM, Status: IntentCompleted})
					ev.LLMRequests = append(ev.LLMRequests, LLMRequestRecord{RequestID: id, ArrivedAt: ts, TaskID: "task-1", StepSeq: i + 1, Epoch: 1, IntentID: id, StatusCode: 200})
				}
			},
		},
		{
			name:     "I5_task_stuck_leased_not_terminal",
			wantFail: InvariantI5,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.Tasks[0].State = TaskLeased
			},
		},
		{
			name:     "I6_takeover_latency_exceeds_ttl_plus_poll",
			wantFail: InvariantI6,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.Takeovers[0].ReclaimedAt = ev.Takeovers[0].FaultAt.Add(10 * time.Second)
			},
		},
		{
			name:     "I6_takeover_epoch_not_incremented",
			wantFail: InvariantI6,
			poison: func(ev *RunEvidence, _ *CheckConfig) {
				ev.Takeovers[0].NewEpoch = ev.Takeovers[0].OldEpoch
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, cfg := cleanEvidence()
			tc.poison(&ev, &cfg)
			rep := CheckInvariants(ev, cfg)
			if rep.Passed {
				t.Fatalf("expected poisoned log %s to fail %s, but report passed!", tc.name, tc.wantFail)
			}
			if rep.ByID[tc.wantFail] {
				t.Fatalf("expected %s to fail, got ByID=%+v violations=%+v", tc.wantFail, rep.ByID, rep.Violations)
			}
		})
	}
}

func TestCheckInvariants429RetriesDoNotFalsePositiveI3(t *testing.T) {
	ev, cfg := cleanEvidence()
	cfg.RPMLimit = 10
	t0 := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	// Two 429 rejections before completion + one 200 execution for int-llm-1 should pass I3.
	ev.LLMRequests = append(ev.LLMRequests,
		LLMRequestRecord{RequestID: "r1-429a", ArrivedAt: t0.Add(100 * time.Millisecond), TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-llm-1", StatusCode: 429},
		LLMRequestRecord{RequestID: "r1-429b", ArrivedAt: t0.Add(200 * time.Millisecond), TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-llm-1", StatusCode: 429},
	)
	rep := CheckInvariants(ev, cfg)
	if !rep.Passed {
		t.Fatalf("expected 429 retries before completion to pass I3/I4, got violations=%+v", rep.Violations)
	}
	if rep.Metrics.MaxSlidingWindowRPM != 5 {
		t.Fatalf("429 calls must still count toward I4 sliding window RPM (want 5, got %d)", rep.Metrics.MaxSlidingWindowRPM)
	}
}
