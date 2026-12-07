package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/cas"
	"github.com/secacy/agent-harness/internal/dist/quota"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
	"github.com/secacy/agent-harness/internal/dist/worker"
	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// TestGE6_PriorityAgingAndBackpressureAdmission validates GD7 / L1 / L2 and closes Open Question #4:
//   - GE6-A: Priority preemption (interactive jumps ahead of saturated batch backlog vs FIFO control)
//   - GE6-B: Aging anti-starvation (batch ages past continuous interactive stream vs strict no-aging control)
//   - GE6-C: Real MySQL Worker AdmissionOpen gated by Gateway green/yellow/red /backpressure endpoint
func TestGE6_PriorityAgingAndBackpressureAdmission(t *testing.T) {
	rdb := newTestRedisClient(t)

	// === GE6-A: Priority Preemption under batch saturation ===
	runPreemptArm := func(name string, disablePriority, disableBP bool) (interP99, batchMax time.Duration, seenYellowOrRed bool, rep gwverify.CheckReport) {
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge6a", KeyID: "k1", QuotaGroup: "acct-ge6a"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge6a", Window: time.Second, RPM: 40, ITPM: 100000, MaxConcurrency: 2},
			},
			BaseLatency: 90 * time.Millisecond,
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge6a_%s_%d", name, time.Now().UnixNano())
		qStore := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge6a"}
		defer func() { _ = qStore.ResetBucket(context.Background(), bucket) }()

		maxQ := 2200 * time.Millisecond
		gw, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k1", QuotaGroup: "acct-ge6a", Provider: "deepseek", APIKey: "sk-ge6a",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: time.Second, RPM: 40, ITPM: 100000, MaxConcurrency: 2},
			},
			MaxQueueWait: maxQ,
			QueueConfig: QueueConfig{
				AgingRatePerSec: 80.0,
			},
			BackpressureConfig: BackpressureConfig{
				Window:           3 * time.Second,
				YellowWaitP95:    350 * time.Millisecond,
				RedWaitP95:       1200 * time.Millisecond,
				YellowQueueDepth: 6,
				RedQueueDepth:    18,
			},
			Switches: TestSwitches{
				DisablePriorityQueue: disablePriority,
				DisableBackpressure:  disableBP,
			},
		}, qStore)
		if err != nil {
			t.Fatalf("New (%s): %v", name, err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 8 * time.Second}
		var wg sync.WaitGroup
		var bpTriggered atomic.Bool

		fire := func(prio string) {
			defer wg.Done()
			st, hdr, _, err := sendGWChat(hc, srv.URL+"/chat/completions", "", map[string]string{
				gwverify.HeaderPriority: prio,
			}, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": prio}},
			})
			if err == nil && hdr != nil {
				lv := hdr.Get("X-Gateway-Backpressure")
				if lv == gwverify.BackpressureYellow || lv == gwverify.BackpressureRed {
					bpTriggered.Store(true)
				}
			}
			_ = st
		}

		// Saturate concurrency=2 with 14 batch requests at t=0.
		for i := 0; i < 14; i++ {
			wg.Add(1)
			go fire(gwverify.PriorityBatch)
		}
		// Wait briefly so batch backlog fills queue, then inject 4 interactive + 2 ci requests.
		time.Sleep(35 * time.Millisecond)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go fire(gwverify.PriorityInteractive)
			time.Sleep(25 * time.Millisecond)
		}
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go fire(gwverify.PriorityCI)
		}
		wg.Wait()

		rep = gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: mock.Requests(),
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:              time.Second,
			MaxConcurrencyLeaseTTL:     15 * time.Second,
			MaxQueueWait:               maxQ,
			QueueSlack:                 200 * time.Millisecond,
			MaxLowPriorityWait:         maxQ,
			MaxInteractiveP99Wait:      350 * time.Millisecond,
			RequireLowPriorityProgress: true,
		})
		interP99 = rep.Metrics.ByPriority[gwverify.PriorityInteractive].WaitP99
		batchMax = rep.Metrics.ByPriority[gwverify.PriorityBatch].WaitMax
		seenYellowOrRed = bpTriggered.Load()
		t.Logf("GE6-A[%s]: interP99=%v ciP99=%v batchMax=%v bpTriggered=%v L1=%v L2=%v Q3=%v Q6=%v",
			name, interP99.Round(time.Millisecond), rep.Metrics.ByPriority[gwverify.PriorityCI].WaitP99.Round(time.Millisecond),
			batchMax.Round(time.Millisecond), seenYellowOrRed,
			rep.ByID[gwverify.InvariantL1], rep.ByID[gwverify.InvariantL2],
			rep.ByID[gwverify.InvariantQ3], rep.ByID[gwverify.InvariantQ6])
		return interP99, batchMax, seenYellowOrRed, rep
	}

	fifoInterP99, _, fifoBP, fifoRep := runPreemptArm("control_fifo_no_backpressure", true, true)
	if fifoRep.ByID[gwverify.InvariantL2] || fifoBP {
		t.Fatalf("expected FIFO control to fail interactive P99 L2 bound and emit no backpressure, got interP99=%v L2=%v bp=%v",
			fifoInterP99, fifoRep.ByID[gwverify.InvariantL2], fifoBP)
	}

	prioInterP99, _, prioBP, prioRep := runPreemptArm("fixed_priority_aging", false, false)
	if !prioRep.Passed || !prioBP {
		t.Fatalf("expected fixed_priority_aging all invariants PASS and backpressure triggered, got bp=%v violations=%+v",
			prioBP, prioRep.Violations)
	}
	if prioInterP99 >= fifoInterP99/2 {
		t.Fatalf("expected priority interactive P99 (%v) < 50%% of FIFO (%v)", prioInterP99, fifoInterP99)
	}

	// === GE6-B: Aging Anti-Starvation under continuous interactive stream ===
	runAgingArm := func(name string, disableAging bool) (batchDispatched, batchTotal int, batchMax time.Duration, rep gwverify.CheckReport) {
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge6b", KeyID: "k1", QuotaGroup: "acct-ge6b"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge6b", Window: time.Second, RPM: 40, ITPM: 100000, MaxConcurrency: 1},
			},
			BaseLatency: 70 * time.Millisecond,
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge6b_%s_%d", name, time.Now().UnixNano())
		qStore := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge6b"}
		defer func() { _ = qStore.ResetBucket(context.Background(), bucket) }()

		maxQ := 1200 * time.Millisecond
		gw, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k1", QuotaGroup: "acct-ge6b", Provider: "deepseek", APIKey: "sk-ge6b",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: time.Second, RPM: 40, ITPM: 100000, MaxConcurrency: 1},
			},
			MaxQueueWait: maxQ,
			QueueConfig: QueueConfig{
				AgingRatePerSec: 200.0, // batch catches up to fresh interactive after 500ms!
			},
			Switches: TestSwitches{DisableQueueAging: disableAging},
		}, qStore)
		if err != nil {
			t.Fatalf("New (%s): %v", name, err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 6 * time.Second}
		var wg sync.WaitGroup
		fire := func(prio string) {
			defer wg.Done()
			_, _, _, _ = sendGWChat(hc, srv.URL+"/chat/completions", "", map[string]string{
				gwverify.HeaderPriority: prio,
			}, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": prio}},
			})
		}

		// Occupy single concurrency slot with initial interactive call, then enqueue 2 batch calls.
		wg.Add(1)
		go fire(gwverify.PriorityInteractive)
		time.Sleep(15 * time.Millisecond)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go fire(gwverify.PriorityBatch)
		}
		time.Sleep(15 * time.Millisecond)

		// Stream continuous fresh interactive calls every 55ms (> MaxQueueWait 1200ms) so without aging, batch NEVER runs!
		for i := 0; i < 24; i++ {
			wg.Add(1)
			go fire(gwverify.PriorityInteractive)
			time.Sleep(55 * time.Millisecond)
		}
		wg.Wait()

		rep = gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: mock.Requests(),
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:              time.Second,
			MaxConcurrencyLeaseTTL:     15 * time.Second,
			MaxQueueWait:               maxQ,
			QueueSlack:                 200 * time.Millisecond,
			MaxLowPriorityWait:         maxQ,
			RequireLowPriorityProgress: true,
		})
		bm := rep.Metrics.ByPriority[gwverify.PriorityBatch]
		t.Logf("GE6-B[%s]: batchDispatched=%d/%d batchMaxWait=%v interDispatched=%d L1=%v L2=%v",
			name, bm.DispatchedCount, bm.TotalCount, bm.WaitMax.Round(time.Millisecond),
			rep.Metrics.ByPriority[gwverify.PriorityInteractive].DispatchedCount,
			rep.ByID[gwverify.InvariantL1], rep.ByID[gwverify.InvariantL2])
		return bm.DispatchedCount, bm.TotalCount, bm.WaitMax, rep
	}

	noAgeDisp, noAgeTot, _, noAgeRep := runAgingArm("control_strict_no_aging", true)
	if noAgeDisp != 0 || noAgeRep.ByID[gwverify.InvariantL2] {
		t.Fatalf("expected strict no-aging control to starve batch (0/%d, L2 FAIL), got %d/%d L2=%v",
			noAgeTot, noAgeDisp, noAgeTot, noAgeRep.ByID[gwverify.InvariantL2])
	}
	ageDisp, ageTot, ageMax, ageRep := runAgingArm("fixed_with_aging", false)
	if ageDisp != ageTot || !ageRep.ByID[gwverify.InvariantL1] || !ageRep.ByID[gwverify.InvariantL2] {
		t.Fatalf("expected aging to dispatch all batch (%d/%d) with L1/L2 PASS, got maxWait=%v violations=%+v",
			ageDisp, ageTot, ageMax, ageRep.Violations)
	}

	// === GE6-C: Real MySQL Worker AdmissionOpen gated by Gateway green/yellow/red /backpressure ===
	ctx := context.Background()
	dbCfg := store.DefaultConfig("agent_harness_dist")
	dbStore, err := store.Open(ctx, dbCfg)
	if err != nil {
		t.Skipf("local MySQL unavailable (%v); skipping GE6-C Worker AdmissionOpen integration", err)
	}
	defer dbStore.Close()
	if err := dbStore.ResetSchema(ctx); err != nil {
		t.Fatalf("ResetSchema: %v", err)
	}

	mockC := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
		Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge6c", KeyID: "k1", QuotaGroup: "acct-ge6c"}},
		QuotaGroups: []gwverify.QuotaGroupConfig{
			{QuotaGroup: "acct-ge6c", Window: time.Second, RPM: 40, ITPM: 100000, MaxConcurrency: 2},
		},
	})
	defer mockC.Close()
	prefixC := fmt.Sprintf("llmgw_ge6c_%d", time.Now().UnixNano())
	qStoreC := NewRedisQuotaStore(rdb, prefixC)
	defer func() {
		_ = qStoreC.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge6c"})
	}()

	gwC, err := New(Config{
		InternalAuthToken: "adm-token",
		Key: UpstreamKeyConfig{
			KeyID: "k1", QuotaGroup: "acct-ge6c", Provider: "deepseek", APIKey: "sk-ge6c",
			Endpoint: mockC.ChatCompletionsURL(),
			Limits:   BucketLimits{Window: time.Second, RPM: 40, ITPM: 100000, MaxConcurrency: 2},
		},
		MaxQueueWait: time.Second,
		BackpressureConfig: BackpressureConfig{
			Window:            500 * time.Millisecond,
			YellowWaitP95:     250 * time.Millisecond,
			RedWaitP95:        600 * time.Millisecond,
			YellowRejectRate:  0.10,
			RedRejectRate:     0.30,
			MinSamplesForRate: 4,
		},
	}, qStoreC)
	if err != nil {
		t.Fatalf("New gwC: %v", err)
	}
	srvC := httptest.NewServer(gwC.Handler())
	defer srvC.Close()

	// Verify /backpressure HTTP endpoint auth and JSON payload.
	reqBP, _ := http.NewRequest(http.MethodGet, srvC.URL+"/backpressure", nil)
	reqBP.Header.Set("Authorization", "Bearer adm-token")
	respBP, err := (&http.Client{Timeout: time.Second}).Do(reqBP)
	if err != nil || respBP.StatusCode != 200 {
		t.Fatalf("GET /backpressure failed: err=%v resp=%v", err, respBP)
	}
	var bpInit BackpressureSnapshot
	_ = json.NewDecoder(respBP.Body).Decode(&bpInit)
	respBP.Body.Close()
	if bpInit.Level != gwverify.BackpressureGreen {
		t.Fatalf("expected initial backpressure green, got %+v", bpInit)
	}

	casStore, err := cas.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("cas.NewStore: %v", err)
	}
	noopExec := worker.StepExecutorFunc(func(ctx context.Context, sc worker.StepContext) (worker.StepOutcome, error) {
		return worker.StepOutcome{StateJSON: `{"done":true}`, Done: true}, nil
	})
	admClient := NewHTTPAdmissionController(srvC.URL, "adm-token", 5*time.Millisecond)

	batchWorker, err := worker.New(worker.Config{
		WorkerID:     "w-batch",
		Store:        dbStore,
		CAS:          casStore,
		Admission:    admClient,
		TaskPriority: gwverify.PriorityBatch,
		WorkRoot:     t.TempDir(),
		Executor:     noopExec,
		LeaseTTL:     2 * time.Second,
	})
	if err != nil {
		t.Fatalf("worker.New batch: %v", err)
	}
	interWorker, err := worker.New(worker.Config{
		WorkerID:     "w-interactive",
		Store:        dbStore,
		CAS:          casStore,
		Admission:    admClient,
		TaskPriority: gwverify.PriorityInteractive,
		WorkRoot:     t.TempDir(),
		Executor:     noopExec,
		LeaseTTL:     2 * time.Second,
	})
	if err != nil {
		t.Fatalf("worker.New interactive: %v", err)
	}

	now := time.Now().UTC()
	// 1) GREEN: batch worker claims & completes t-green.
	if err := dbStore.EnqueueTask(ctx, store.TaskInput{ID: "t-green", Payload: `{}`, Deadline: now.Add(time.Minute), MaxOwnerLost: 3}); err != nil {
		t.Fatalf("Enqueue t-green: %v", err)
	}
	if claimed, err := batchWorker.RunOnce(ctx); err != nil || !claimed {
		t.Fatalf("GREEN expected batchWorker to claim t-green, got claimed=%v err=%v", claimed, err)
	}

	// 2) YELLOW (queueWait P95 = 350ms >= 250ms, < 600ms): batchWorker blocked, interactiveWorker STILL claims!
	for i := 0; i < 6; i++ {
		gwC.bp.Observe(time.Now().UTC(), 350*time.Millisecond, false)
	}
	time.Sleep(10 * time.Millisecond) // expire 5ms admission cache
	if snap := gwC.Backpressure(); snap.Level != gwverify.BackpressureYellow {
		t.Fatalf("expected yellow backpressure, got %+v", snap)
	}
	if err := dbStore.EnqueueTask(ctx, store.TaskInput{ID: "t-yellow", Payload: `{}`, Deadline: now.Add(time.Minute), MaxOwnerLost: 3}); err != nil {
		t.Fatalf("Enqueue t-yellow: %v", err)
	}
	if claimed, err := batchWorker.RunOnce(ctx); claimed || !errors.Is(err, quota.ErrCircuitOpen) {
		t.Fatalf("YELLOW expected batchWorker blocked with ErrCircuitOpen, got claimed=%v err=%v", claimed, err)
	}
	if claimed, err := interWorker.RunOnce(ctx); err != nil || !claimed {
		t.Fatalf("YELLOW expected interactiveWorker to still claim t-yellow, got claimed=%v err=%v", claimed, err)
	}

	// 3) RED (queueWait P95 = 750ms >= 600ms): BOTH batchWorker AND interactiveWorker blocked!
	for i := 0; i < 6; i++ {
		gwC.bp.Observe(time.Now().UTC(), 750*time.Millisecond, true)
	}
	time.Sleep(10 * time.Millisecond)
	if snap := gwC.Backpressure(); snap.Level != gwverify.BackpressureRed {
		t.Fatalf("expected red backpressure, got %+v", snap)
	}
	if err := dbStore.EnqueueTask(ctx, store.TaskInput{ID: "t-red", Payload: `{}`, Deadline: now.Add(time.Minute), MaxOwnerLost: 3}); err != nil {
		t.Fatalf("Enqueue t-red: %v", err)
	}
	if claimed, err := batchWorker.RunOnce(ctx); claimed || !errors.Is(err, quota.ErrCircuitOpen) {
		t.Fatalf("RED expected batchWorker blocked, got claimed=%v err=%v", claimed, err)
	}
	if claimed, err := interWorker.RunOnce(ctx); claimed || !errors.Is(err, quota.ErrCircuitOpen) {
		t.Fatalf("RED expected interactiveWorker blocked, got claimed=%v err=%v", claimed, err)
	}
	// Verify t-red remained untouched (pending, attempts=0).
	tk, err := dbStore.GetTask(ctx, "t-red")
	if err != nil {
		t.Fatalf("GetTask t-red: %v", err)
	}
	if tk.State != verify.TaskPending || tk.Attempts != 0 {
		t.Fatalf("RED expected t-red untouched pending/0, got state=%s attempts=%d", tk.State, tk.Attempts)
	}

	// 4) RECOVERY -> GREEN after 500ms backpressure window drains: batchWorker resumes & completes t-red!
	time.Sleep(550 * time.Millisecond)
	if snap := gwC.Backpressure(); snap.Level != gwverify.BackpressureGreen {
		t.Fatalf("expected recovery to green, got %+v", snap)
	}
	if claimed, err := batchWorker.RunOnce(ctx); err != nil || !claimed {
		t.Fatalf("RECOVERY expected batchWorker to resume and claim t-red, got claimed=%v err=%v", claimed, err)
	}
	t.Logf("GE6-C[worker_admission_open]: green(batch=OK) -> yellow(batch=BLOCKED, interactive=OK) -> red(both=BLOCKED, t-red untouched) -> green(resumed=OK)")
}
