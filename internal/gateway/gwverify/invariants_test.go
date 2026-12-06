package gwverify

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

func buildCleanGatewayEvidence(base time.Time) (GatewayEvidence, CheckConfig) {
	t0 := base
	t1 := base.Add(150 * time.Millisecond)
	t2 := base.Add(300 * time.Millisecond)
	t3 := base.Add(450 * time.Millisecond)
	tEnd := base.Add(800 * time.Millisecond)

	d0 := t0.Add(10 * time.Millisecond)
	d1 := t1.Add(40 * time.Millisecond)
	d2 := t2.Add(80 * time.Millisecond)
	d3 := t3.Add(20 * time.Millisecond)

	s0 := t0.Add(90 * time.Millisecond)
	s1 := t1.Add(110 * time.Millisecond)
	s2 := t2.Add(140 * time.Millisecond)
	s3 := t3.Add(90 * time.Millisecond)

	ev := GatewayEvidence{
		LimitHistory: []QuotaGroupLimits{
			{
				QuotaGroup:     "acct-1",
				Window:         time.Second,
				RPM:            4,
				ITPM:           2000,
				OTPM:           500,
				MaxConcurrency: 2,
				EffectiveFrom:  t0.Add(-time.Second),
			},
			{
				QuotaGroup:     "acct-2",
				Window:         time.Second,
				RPM:            4,
				ITPM:           2000,
				OTPM:           500,
				MaxConcurrency: 2,
				EffectiveFrom:  t0.Add(-time.Second),
			},
		},
		Tasks: []verify.TaskRecord{
			{ID: "task-1", State: verify.TaskSucceeded, Epoch: 1, OwnerLostCount: 0, FinishedAt: &tEnd},
			{ID: "task-2", State: verify.TaskSucceeded, Epoch: 1, OwnerLostCount: 0, FinishedAt: &tEnd},
		},
		Intents: []verify.IntentRecord{
			{ID: "int-1", TaskID: "task-1", Seq: 1, Epoch: 1, EffectKind: verify.EffectLLM, Status: verify.IntentCompleted, CompletedAt: &s0},
			{ID: "int-2", TaskID: "task-1", Seq: 2, Epoch: 1, EffectKind: verify.EffectLLM, Status: verify.IntentCompleted, CompletedAt: &s1},
			{ID: "int-3", TaskID: "task-2", Seq: 1, Epoch: 1, EffectKind: verify.EffectLLM, Status: verify.IntentCompleted, CompletedAt: &s2},
			{ID: "int-4", TaskID: "task-2", Seq: 2, Epoch: 1, EffectKind: verify.EffectLLM, Status: verify.IntentCompleted, CompletedAt: &s3},
		},
		LeaseSnapshots: []LeaseSnapshot{
			{TaskID: "task-1", Epoch: 1, State: verify.TaskLeased, ValidFrom: t0.Add(-time.Second), ValidUntil: tEnd},
			{TaskID: "task-2", Epoch: 1, State: verify.TaskLeased, ValidFrom: t0.Add(-time.Second), ValidUntil: tEnd},
		},
		UpstreamRequests: []UpstreamRequestRecord{
			{RequestID: "u1", ResID: "res-1", ArrivedAt: d0, CompletedAt: s0, KeyID: "k1", QuotaGroup: "acct-1", TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-1", Priority: PriorityInteractive, StatusCode: 200, InputTokens: 400, EstimatedInputTokens: 430, OutputTokens: 80, InFlightAtArrival: 1},
			{RequestID: "u2", ResID: "res-2", ArrivedAt: d1, CompletedAt: s1, KeyID: "k1", QuotaGroup: "acct-1", TaskID: "task-1", StepSeq: 2, Epoch: 1, IntentID: "int-2", Priority: PriorityCI, StatusCode: 200, InputTokens: 450, EstimatedInputTokens: 470, OutputTokens: 90, InFlightAtArrival: 1},
			{RequestID: "u3", ResID: "res-3", ArrivedAt: d2, CompletedAt: s2, KeyID: "k2", QuotaGroup: "acct-1", TaskID: "task-2", StepSeq: 1, Epoch: 1, IntentID: "int-3", Priority: PriorityBatch, StatusCode: 200, InputTokens: 500, EstimatedInputTokens: 520, OutputTokens: 70, InFlightAtArrival: 1},
			{RequestID: "u4", ResID: "res-4", ArrivedAt: d3, CompletedAt: s3, KeyID: "k3", QuotaGroup: "acct-2", TaskID: "task-2", StepSeq: 2, Epoch: 1, IntentID: "int-4", Priority: PriorityInteractive, StatusCode: 200, InputTokens: 600, EstimatedInputTokens: 620, OutputTokens: 60, InFlightAtArrival: 1},
		},
		GatewayRequests: []GatewayRequestRecord{
			{RequestID: "g1", TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-1", Priority: PriorityInteractive, ArrivedAt: t0, DispatchedAt: &d0, FinishedAt: s0, QueueWait: 10 * time.Millisecond, StatusCode: 200, BackpressureLevel: BackpressureGreen, Attempts: 1},
			{RequestID: "g2", TaskID: "task-1", StepSeq: 2, Epoch: 1, IntentID: "int-2", Priority: PriorityCI, ArrivedAt: t1, DispatchedAt: &d1, FinishedAt: s1, QueueWait: 40 * time.Millisecond, StatusCode: 200, BackpressureLevel: BackpressureGreen, Attempts: 1},
			{RequestID: "g3", TaskID: "task-2", StepSeq: 1, Epoch: 1, IntentID: "int-3", Priority: PriorityBatch, ArrivedAt: t2, DispatchedAt: &d2, FinishedAt: s2, QueueWait: 80 * time.Millisecond, StatusCode: 200, BackpressureLevel: BackpressureGreen, Attempts: 1},
			{RequestID: "g4", TaskID: "task-2", StepSeq: 2, Epoch: 1, IntentID: "int-4", Priority: PriorityInteractive, ArrivedAt: t3, DispatchedAt: &d3, FinishedAt: s3, QueueWait: 20 * time.Millisecond, StatusCode: 200, BackpressureLevel: BackpressureGreen, Attempts: 1},
		},
		Reservations: []ReservationRecord{
			{ResID: "res-1", QuotaGroup: "acct-1", KeyID: "k1", ReservedAt: d0, TTL: 15 * time.Second, ReservedITPM: 430, ReservedOTPM: 100, SettledAt: &s0, SettlementCount: 1, SettlementKind: "settled_ok"},
			{ResID: "res-2", QuotaGroup: "acct-1", KeyID: "k1", ReservedAt: d1, TTL: 15 * time.Second, ReservedITPM: 470, ReservedOTPM: 100, SettledAt: &s1, SettlementCount: 1, SettlementKind: "settled_ok"},
			{ResID: "res-3", QuotaGroup: "acct-1", KeyID: "k2", ReservedAt: d2, TTL: 15 * time.Second, ReservedITPM: 520, ReservedOTPM: 100, SettledAt: &s2, SettlementCount: 1, SettlementKind: "settled_ok"},
			{ResID: "res-4", QuotaGroup: "acct-2", KeyID: "k3", ReservedAt: d3, TTL: 15 * time.Second, ReservedITPM: 620, ReservedOTPM: 100, SettledAt: &s3, SettlementCount: 1, SettlementKind: "settled_ok"},
		},
		RunEnd: tEnd,
	}

	cfg := CheckConfig{
		DefaultWindow:              time.Second,
		MaxConcurrencyLeaseTTL:     15 * time.Second,
		FencingDispatchSlack:       50 * time.Millisecond,
		MaxQueueWait:               3 * time.Second,
		QueueSlack:                 100 * time.Millisecond,
		MaxLowPriorityWait:         2 * time.Second,
		MaxInteractiveP99Wait:      200 * time.Millisecond,
		RequireLowPriorityProgress: true,
	}
	return ev, cfg
}

func TestCheckGatewayInvariants_CleanBaselineAndSaveLoad(t *testing.T) {
	base := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)
	ev, cfg := buildCleanGatewayEvidence(base)

	// Round-trip save/load JSON evidence.
	p := filepath.Join(t.TempDir(), "gw-evidence.json")
	if err := SaveGatewayEvidence(p, ev); err != nil {
		t.Fatalf("SaveGatewayEvidence: %v", err)
	}
	loaded, err := LoadGatewayEvidence(p)
	if err != nil {
		t.Fatalf("LoadGatewayEvidence: %v", err)
	}

	rep := CheckGatewayInvariants(loaded, cfg)
	if !rep.Passed {
		t.Fatalf("expected clean baseline to pass, got violations: %+v", rep.Violations)
	}
	if rep.Metrics.ByGroup["acct-1"].MaxSlidingRPM != 3 || rep.Metrics.ByGroup["acct-1"].MaxSlidingITPM != 1350 {
		t.Fatalf("unexpected acct-1 metrics: %+v", rep.Metrics.ByGroup["acct-1"])
	}
	if rep.Metrics.MaxTokenizerUnderestPct != 0 {
		t.Fatalf("expected 0 underest pct, got %v", rep.Metrics.MaxTokenizerUnderestPct)
	}
}

func TestCheckGatewayInvariants_SafeRetryAndOTPMMetricNoFalsePositive(t *testing.T) {
	base := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)
	ev, cfg := buildCleanGatewayEvidence(base)

	// Add a safe retry: 429 on acct-2 followed by 200 on acct-2 (already u4) for int-4 in same epoch -> Q5 MUST PASS.
	ev.UpstreamRequests = append(ev.UpstreamRequests, UpstreamRequestRecord{
		RequestID: "u4-retry-src", ArrivedAt: base.Add(455 * time.Millisecond), CompletedAt: base.Add(460 * time.Millisecond),
		KeyID: "k1", QuotaGroup: "acct-1", TaskID: "task-2", StepSeq: 2, Epoch: 1, IntentID: "int-4",
		StatusCode: 429, RejectedByDim: "injected", InputTokens: 200,
	})
	// Push OTPM past 500 on acct-1 -> OTPM is measured as a metric, MUST NOT fail Q1-Q6!
	ev.UpstreamRequests[0].OutputTokens = 300
	ev.UpstreamRequests[1].OutputTokens = 350

	rep := CheckGatewayInvariants(ev, cfg)
	if !rep.Passed {
		t.Fatalf("expected safe 429 retry + OTPM overshoot to pass hard invariants, got violations: %+v", rep.Violations)
	}
	gm := rep.Metrics.ByGroup["acct-1"]
	if gm.MaxSlidingOTPM != 720 || gm.OTPMOvershootRatio <= 0.4 {
		t.Fatalf("expected OTPM overshoot metric > 0.4 (720/500), got %+v", gm)
	}

	// Converged dynamic limit drop: drop acct-1 RPM from 4 to 2 at base+200ms with 100ms grace
	// (only u3 at base+380ms arrives after grace, so post-drop count=1 <= 2) -> MUST PASS.
	ev2, cfg2 := buildCleanGatewayEvidence(base)
	cfg2.LimitDropGrace = 100 * time.Millisecond
	ev2.LimitHistory = append(ev2.LimitHistory, QuotaGroupLimits{
		QuotaGroup: "acct-1", Window: time.Second, RPM: 1, ITPM: 600, MaxConcurrency: 2,
		EffectiveFrom: base.Add(200 * time.Millisecond),
	})
	if rep2 := CheckGatewayInvariants(ev2, cfg2); !rep2.Passed {
		t.Fatalf("expected converged dynamic limit drop to pass, got violations: %+v", rep2.Violations)
	}
}

func TestCheckGatewayInvariants_PoisonedBadLogs100PercentCaught(t *testing.T) {
	base := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		wantFail  InvariantID
		corrupt   func(ev *GatewayEvidence, cfg *CheckConfig)
	}{
		{
			name:     "Q1_rpm_exceeded",
			wantFail: InvariantQ1,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// acct-1 RPM=4; add 2 more calls in same 1s window -> 5 > 4.
				ev.UpstreamRequests = append(ev.UpstreamRequests,
					UpstreamRequestRecord{RequestID: "u-x1", ArrivedAt: base.Add(50 * time.Millisecond), CompletedAt: base.Add(60 * time.Millisecond), QuotaGroup: "acct-1", StatusCode: 200, InputTokens: 50},
					UpstreamRequestRecord{RequestID: "u-x2", ArrivedAt: base.Add(65 * time.Millisecond), CompletedAt: base.Add(75 * time.Millisecond), QuotaGroup: "acct-1", StatusCode: 200, InputTokens: 50},
				)
			},
		},
		{
			name:     "Q1_dynamic_limit_drop_not_converged",
			wantFail: InvariantQ1,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				cfg.LimitDropGrace = 100 * time.Millisecond
				// Drop acct-1 RPM from 4 to 1 at base; calls at +150ms & +300ms exceed new limit after grace!
				ev.LimitHistory = append(ev.LimitHistory, QuotaGroupLimits{
					QuotaGroup: "acct-1", Window: time.Second, RPM: 1, ITPM: 2000, MaxConcurrency: 2, EffectiveFrom: base,
				})
			},
		},
		{
			name:     "Q2_itpm_exceeded_under_rpm_limit",
			wantFail: InvariantQ2,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// acct-1 ITPM=2000; bump u3 to 1500 -> 400+450+1500=2350 > 2000 while RPM=3 <= 4!
				ev.UpstreamRequests[2].InputTokens = 1500
			},
		},
		{
			name:     "Q2_shared_quota_group_multi_key_itpm_exceeded",
			wantFail: InvariantQ2,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// k1 and k2 are different keys sharing acct-1; combined ITPM=2400 > 2000.
				ev.UpstreamRequests[0].KeyID = "k1"
				ev.UpstreamRequests[0].InputTokens = 1100
				ev.UpstreamRequests[2].KeyID = "k2"
				ev.UpstreamRequests[2].InputTokens = 1100
			},
		},
		{
			name:     "Q3_concurrency_sweep_exceeded",
			wantFail: InvariantQ3,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// Make u1, u2, u3 overlap on acct-1 (MaxConcurrency=2) -> peak=3!
				ev.UpstreamRequests[0].ArrivedAt = base.Add(10 * time.Millisecond)
				ev.UpstreamRequests[0].CompletedAt = base.Add(500 * time.Millisecond)
				ev.UpstreamRequests[1].ArrivedAt = base.Add(20 * time.Millisecond)
				ev.UpstreamRequests[1].CompletedAt = base.Add(500 * time.Millisecond)
				ev.UpstreamRequests[2].ArrivedAt = base.Add(30 * time.Millisecond)
				ev.UpstreamRequests[2].CompletedAt = base.Add(500 * time.Millisecond)
			},
		},
		{
			name:     "Q3_concurrency_rejected_by_upstream",
			wantFail: InvariantQ3,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.UpstreamRequests = append(ev.UpstreamRequests, UpstreamRequestRecord{
					RequestID: "u-conc-429", ArrivedAt: base.Add(40 * time.Millisecond), CompletedAt: base.Add(42 * time.Millisecond),
					QuotaGroup: "acct-2", StatusCode: 429, RejectedByDim: "concurrency", InputTokens: 100,
				})
			},
		},
		{
			name:     "Q3_excessive_concurrency_lease_ttl",
			wantFail: InvariantQ3,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// TTL=5m exceeds MaxConcurrencyLeaseTTL=15s -> crash slot recovery violates short-TTL bound.
				ev.Reservations[0].TTL = 5 * time.Minute
			},
		},
		{
			name:     "Q4_stale_epoch_escaped_gateway",
			wantFail: InvariantQ4,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// Lease for epoch=1 ended at base+100ms, epoch=2 took over, yet epoch=1 reached upstream at base+300ms!
				ev.LeaseSnapshots[0].ValidUntil = base.Add(100 * time.Millisecond)
				ev.LeaseSnapshots = append(ev.LeaseSnapshots, LeaseSnapshot{
					TaskID: "task-1", Epoch: 2, State: verify.TaskLeased,
					ValidFrom: base.Add(120 * time.Millisecond), ValidUntil: base.Add(800 * time.Millisecond),
				})
				ev.UpstreamRequests[1].ArrivedAt = base.Add(300 * time.Millisecond)
			},
		},
		{
			name:     "Q4_arrived_after_task_finished",
			wantFail: InvariantQ4,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				fin := base.Add(100 * time.Millisecond)
				ev.Tasks[0].FinishedAt = &fin
				// u2 arrives at base+190ms > fin + 50ms slack.
			},
		},
		{
			name:     "Q4_arrived_after_intent_completed",
			wantFail: InvariantQ4,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				done := base.Add(20 * time.Millisecond)
				ev.Intents[0].CompletedAt = &done
				ev.UpstreamRequests[0].ArrivedAt = base.Add(90 * time.Millisecond)
			},
		},
		{
			name:     "Q4_fenced_request_wrong_status",
			wantFail: InvariantQ4,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.GatewayRequests = append(ev.GatewayRequests, GatewayRequestRecord{
					RequestID: "g-fenced", TaskID: "task-1", Epoch: 1, ArrivedAt: base, FinishedAt: base.Add(time.Millisecond),
					StatusCode: 500, Fenced: true,
				})
			},
		},
		{
			name:     "Q5_blind_retry_after_eof_drop_after_process",
			wantFail: InvariantQ5,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// GE9 broken baseline: upstream dropped connection after executing (StatusCode=0),
				// and gateway blindly retried int-1 in the same epoch!
				ev.UpstreamRequests = append(ev.UpstreamRequests, UpstreamRequestRecord{
					RequestID: "u1-eof", ArrivedAt: base.Add(5 * time.Millisecond), CompletedAt: base.Add(8 * time.Millisecond),
					QuotaGroup: "acct-2", TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-1",
					StatusCode: 0, InputTokens: 400, OutputTokens: 80, Fault: string(FaultDropAfter),
				})
			},
		},
		{
			name:     "Q5_blind_retry_after_timeout_504",
			wantFail: InvariantQ5,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.UpstreamRequests = append(ev.UpstreamRequests, UpstreamRequestRecord{
					RequestID: "u1-timeout", ArrivedAt: base.Add(5 * time.Millisecond), CompletedAt: base.Add(9 * time.Millisecond),
					QuotaGroup: "acct-2", TaskID: "task-1", StepSeq: 1, Epoch: 1, IntentID: "int-1",
					StatusCode: 504, InputTokens: 400, Fault: string(FaultTimeout),
				})
			},
		},
		{
			name:     "Q5_duplicate_200_same_epoch",
			wantFail: InvariantQ5,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				dup := ev.UpstreamRequests[0]
				dup.RequestID = "u1-dup"
				dup.ArrivedAt = dup.ArrivedAt.Add(20 * time.Millisecond)
				dup.QuotaGroup = "acct-2"
				ev.UpstreamRequests = append(ev.UpstreamRequests, dup)
			},
		},
		{
			name:     "Q6_leaked_unsettled_reservation",
			wantFail: InvariantQ6,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.Reservations = append(ev.Reservations, ReservationRecord{
					ResID: "res-leak", QuotaGroup: "acct-1", ReservedAt: base.Add(400 * time.Millisecond),
					TTL: 15 * time.Second, ReservedITPM: 100, ReservedOTPM: 50,
					SettledAt: nil, SettlementCount: 0,
				})
			},
		},
		{
			name:     "Q6_double_settlement",
			wantFail: InvariantQ6,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.Reservations[0].SettlementCount = 2
			},
		},
		{
			name:     "Q6_zero_ttl_permanent_leak_risk",
			wantFail: InvariantQ6,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.Reservations[0].TTL = 0
			},
		},
		{
			name:     "Q6_premature_ttl_expiry_without_watchdog",
			wantFail: InvariantQ6,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// GE5 broken baseline: long inference ran 400ms, short TTL was 100ms with no watchdog renewal -> expired early!
				exp := ev.UpstreamRequests[0].ArrivedAt.Add(50 * time.Millisecond)
				ev.UpstreamRequests[0].CompletedAt = ev.UpstreamRequests[0].ArrivedAt.Add(300 * time.Millisecond)
				ev.Reservations[0].TTL = 50 * time.Millisecond
				ev.Reservations[0].SettledAt = nil
				ev.Reservations[0].SettlementCount = 0
				ev.Reservations[0].SettlementKind = "expired"
				ev.Reservations[0].ExpiredAt = &exp
			},
		},
		{
			name:     "L1_queue_wait_exceeded_short_bound",
			wantFail: InvariantL1,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.GatewayRequests[2].QueueWait = 4 * time.Second
			},
		},
		{
			name:     "L1_429_without_explicit_retry_after",
			wantFail: InvariantL1,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.GatewayRequests = append(ev.GatewayRequests, GatewayRequestRecord{
					RequestID: "g-silent-429", Priority: PriorityBatch, ArrivedAt: base, FinishedAt: base.Add(5 * time.Millisecond),
					StatusCode: 429, RetryAfter: 0,
				})
			},
		},
		{
			name:     "L2_batch_starved_zero_dispatched",
			wantFail: InvariantL2,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				// Remove dispatch from the only batch request so 0/1 batch requests make progress.
				ev.GatewayRequests[2].DispatchedAt = nil
				ev.GatewayRequests[2].StatusCode = 429
				ev.GatewayRequests[2].RetryAfter = time.Second
			},
		},
		{
			name:     "L2_batch_max_wait_exceeded",
			wantFail: InvariantL2,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.GatewayRequests[2].QueueWait = 2500 * time.Millisecond // > MaxLowPriorityWait=2s (but <= MaxQueueWait=3s)
			},
		},
		{
			name:     "L2_interactive_p99_exceeded",
			wantFail: InvariantL2,
			corrupt: func(ev *GatewayEvidence, cfg *CheckConfig) {
				ev.GatewayRequests[0].QueueWait = 500 * time.Millisecond // > MaxInteractiveP99Wait=200ms
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ev, cfg := buildCleanGatewayEvidence(base)
			tc.corrupt(&ev, &cfg)
			rep := CheckGatewayInvariants(ev, cfg)
			if rep.Passed {
				t.Fatalf("expected poisoned log %q to FAIL %s, but report PASSED", tc.name, tc.wantFail)
			}
			if rep.ByID[tc.wantFail] {
				t.Fatalf("expected invariant %s to be marked false for %q, got ByID=%+v violations=%+v", tc.wantFail, tc.name, rep.ByID, rep.Violations)
			}
		})
	}
}
