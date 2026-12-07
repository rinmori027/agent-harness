package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/dist/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
	"github.com/secacy/agent-harness/internal/dist/worker"
	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// TestGM6_CombinedChaosEndurance runs the full Phase 1 + Phase 2 stack together
// under deterministic multi-fault chaos injection:
//   - 2 stateless Gateway replicas sharing Redis 8.8.1 (via TCPFaultProxy) + MySQL 8.4 EpochVerifier
//   - 3 upstream API keys across 2 quota_groups (acct-1: k1a+k1b; acct-2: k2a)
//   - 6 real worker.Worker instances (2 interactive, 2 ci, 2 batch) wired to Gateway /backpressure AdmissionOpen
//   - Real MySQL tasks/step_log/intents + CAS (task_id, epoch) isolated workspaces
//   - Random combined faults: Redis blackhole, Redis disconnect, k1a 401 revocation, acct-1 429 bursts,
//     upstream EOF drop_after_process, worker mid-step crash/lease expiry, and zombie stale-epoch replays
//   - Dual offline invariant verification: Phase 1 (I1, I2, I5, 0 deadlocks) + Phase 2 (Q1-Q6, L1-L2)
func TestGM6_CombinedChaosEndurance(t *testing.T) {
	ctx := context.Background()
	directRDB := newTestRedisClient(t)

	dbCfg := store.DefaultConfig("agent_harness_dist")
	dbStore, err := store.Open(ctx, dbCfg)
	if err != nil {
		t.Skipf("local MySQL unavailable (%v); skipping G-M6 combined chaos", err)
	}
	defer dbStore.Close()
	if err := dbStore.ResetSchema(ctx); err != nil {
		t.Fatalf("ResetSchema: %v", err)
	}

	activeDur := 12 * time.Second
	if raw := strings.TrimSpace(os.Getenv("GM6_CHAOS_DURATION")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			activeDur = d
		}
	}

	const (
		seed          = int64(20261207)
		window        = time.Second
		rpmLimit      = 24
		itpmLimit     = int64(36000)
		otpmLimit     = int64(12000)
		maxConc       = 4
		replicas      = 2
		leaseTTL      = 700 * time.Millisecond
		internalToken = "internal-gm6-token"
	)

	// 1. Proxied Redis for mid-run blackhole & disconnect injection (GD9).
	redisProxy, err := verify.NewTCPFaultProxy("127.0.0.1:6379")
	if err != nil {
		t.Fatalf("NewTCPFaultProxy(redis): %v", err)
	}
	defer redisProxy.Close()

	// 2. Multi-key / multi-quota_group 4D Mock LLM with dynamic chaos fault hooks.
	var inject429Acct1 atomic.Bool
	var injectEOFNext atomic.Int32
	var rngMu sync.Mutex
	rng := rand.New(rand.NewSource(seed))
	nextIntn := func(n int) int {
		rngMu.Lock()
		v := rng.Intn(n)
		rngMu.Unlock()
		return v
	}

	outputSizes := []int64{120, 160, 200, 240, 320, 480}
	var mockSeq atomic.Int64
	mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
		Keys: []gwverify.APIKeyConfig{
			{Secret: "sk-gm6-1a", KeyID: "k1a", QuotaGroup: "acct-1"},
			{Secret: "sk-gm6-1b", KeyID: "k1b", QuotaGroup: "acct-1"},
			{Secret: "sk-gm6-2a", KeyID: "k2a", QuotaGroup: "acct-2"},
		},
		QuotaGroups: []gwverify.QuotaGroupConfig{
			{QuotaGroup: "acct-1", Window: window, RPM: rpmLimit, ITPM: itpmLimit, OTPM: otpmLimit, MaxConcurrency: maxConc},
			{QuotaGroup: "acct-2", Window: window, RPM: rpmLimit, ITPM: itpmLimit, OTPM: otpmLimit, MaxConcurrency: maxConc},
		},
		BaseLatency:   15 * time.Millisecond,
		LatencyJitter: 20 * time.Millisecond,
		RandSeed:      seed,
		Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
			s := mockSeq.Add(1)
			outTok := outputSizes[int(s)%len(outputSizes)]
			if req.QuotaGroup == "acct-1" && inject429Acct1.Load() {
				return gwverify.MockResponse{Fault: gwverify.Fault429, RetryAfterSecond: 1}
			}
			for {
				cur := injectEOFNext.Load()
				if cur <= 0 {
					break
				}
				if injectEOFNext.CompareAndSwap(cur, cur-1) {
					return gwverify.MockResponse{
						Fault:            gwverify.FaultDropAfter,
						PromptTokens:     req.ComputedInputTokens,
						CompletionTokens: outTok,
					}
				}
			}
			return gwverify.MockResponse{
				Content:          fmt.Sprintf("step-ok-%d", s),
				PromptTokens:     req.ComputedInputTokens,
				CompletionTokens: outTok,
			}
		},
	})
	defer mock.Close()

	// 3. Spin up 2 stateless Gateway replicas sharing Redis (via proxy) + MySQL EpochVerifier.
	prefix := fmt.Sprintf("llmgw_gm6_%d", time.Now().UnixNano())
	defer func() {
		cleaner := NewRedisQuotaStore(directRDB, prefix)
		_ = cleaner.ResetBucket(ctx, BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-1"})
		_ = cleaner.ResetBucket(ctx, BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-2"})
	}()

	verifier, err := NewMySQLEpochVerifier(dbStore.DB())
	if err != nil {
		t.Fatalf("NewMySQLEpochVerifier: %v", err)
	}

	limits := BucketLimits{Window: window, RPM: rpmLimit, ITPM: itpmLimit, OTPM: otpmLimit, MaxConcurrency: maxConc}
	keysCfg := []UpstreamKeyConfig{
		{KeyID: "k1a", QuotaGroup: "acct-1", Provider: "deepseek", APIKey: "sk-gm6-1a", Endpoint: mock.ChatCompletionsURL(), Limits: limits},
		{KeyID: "k1b", QuotaGroup: "acct-1", Provider: "deepseek", APIKey: "sk-gm6-1b", Endpoint: mock.ChatCompletionsURL(), Limits: limits},
		{KeyID: "k2a", QuotaGroup: "acct-2", Provider: "deepseek", APIKey: "sk-gm6-2a", Endpoint: mock.ChatCompletionsURL(), Limits: limits},
	}

	var gws []*Gateway
	var fStores []*FailoverQuotaStore
	var gwSrvs []*httptest.Server
	for i := 0; i < replicas; i++ {
		rdb := redis.NewClient(&redis.Options{
			Addr:         redisProxy.Addr(),
			DialTimeout:  120 * time.Millisecond,
			ReadTimeout:  120 * time.Millisecond,
			WriteTimeout: 120 * time.Millisecond,
			MaxRetries:   -1,
		})
		t.Cleanup(func() { _ = rdb.Close() })
		primary := NewRedisQuotaStore(rdb, prefix)
		fs := NewFailoverQuotaStore(primary, FailoverConfig{
			ReplicaCount:  replicas,
			DegradedScale: 0.80,
			RecoveryScale: 0.80,
			ProbeInterval: 150 * time.Millisecond,
			ProbeTimeout:  100 * time.Millisecond,
		})
		gw, err := New(Config{
			InternalAuthToken: internalToken,
			Keys:              keysCfg,
			EpochVerifier:     verifier,
			TokenAlgo:         TokenAlgoSlidingBuckets,
			ConcurrencyTTL:    400 * time.Millisecond,
			WatchdogInterval:  120 * time.Millisecond,
			MaxQueueWait:      1200 * time.Millisecond,
			QueueConfig:       QueueConfig{AgingRatePerSec: 120.0},
			BackpressureConfig: BackpressureConfig{
				Window:           2 * time.Second,
				YellowWaitP95:    300 * time.Millisecond,
				RedWaitP95:       800 * time.Millisecond,
				YellowQueueDepth: 8,
				RedQueueDepth:    20,
			},
			PoolOptions: PoolOptions{
				DefaultCooldown:      180 * time.Millisecond,
				AIMDDecreaseDebounce: 300 * time.Millisecond,
				AIMDSuccessesPerStep: 5,
			},
		}, fs)
		if err != nil {
			t.Fatalf("New gw[%d]: %v", i, err)
		}
		srv := httptest.NewServer(gw.Handler())
		t.Cleanup(srv.Close)
		gws = append(gws, gw)
		fStores = append(fStores, fs)
		gwSrvs = append(gwSrvs, srv)
	}

	// 4. Real CAS store + initial seed snapshot + 6 real Workers (2 interactive, 2 ci, 2 batch).
	casStore, err := cas.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("cas.NewStore: %v", err)
	}
	seedDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(seedDir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o600); err != nil {
		t.Fatalf("write seed: %v", err)
	}
	seedSnap, err := casStore.PutWorkspace(ctx, seedDir)
	if err != nil {
		t.Fatalf("PutWorkspace seed: %v", err)
	}

	type taskSpec struct {
		Priority string `json:"priority"`
		Steps    int    `json:"steps"`
	}

	// Track stale-epoch targets for live zombie probe injection (GD8).
	var staleMu sync.Mutex
	var staleTargets []struct {
		taskID string
		epoch  int64
	}
	recordStaleTarget := func(taskID string, epoch int64) {
		staleMu.Lock()
		if len(staleTargets) < 64 {
			staleTargets = append(staleTargets, struct {
				taskID string
				epoch  int64
			}{taskID: taskID, epoch: epoch})
		}
		staleMu.Unlock()
	}

	var crashNextWorkerStep atomic.Int32
	var gwRR atomic.Uint64
	var zombieFenced409 atomic.Int32
	var eofUnknownCount atomic.Int32

	makeExecutor := func(workerPriority string) worker.StepExecutor {
		return worker.StepExecutorFunc(func(stepCtx context.Context, sc worker.StepContext) (worker.StepOutcome, error) {
			var spec taskSpec
			if len(sc.Payload.Spec) > 0 {
				_ = json.Unmarshal(sc.Payload.Spec, &spec)
			}
			if spec.Steps <= 0 {
				spec.Steps = 2
			}
			if spec.Priority == "" {
				spec.Priority = workerPriority
			}

			// Simulate occasional worker mid-step crash (before LLM call) so lease expires & takeover occurs!
			for {
				cur := crashNextWorkerStep.Load()
				if cur <= 0 {
					break
				}
				if crashNextWorkerStep.CompareAndSwap(cur, cur-1) {
					recordStaleTarget(sc.TaskID, sc.Epoch)
					// Sleep slightly past leaseTTL while NOT calling ReportActive or just abort step
					// returning ErrOwnershipLost-like failure after letting lease expire.
					return worker.StepOutcome{}, errors.New("simulated worker crash before step commit")
				}
			}

			// Call one of the 2 stateless Gateway replicas via CallLLMWithIntent!
			// Notice: Worker holds ONLY internalToken (ZERO upstream provider API keys!).
			var reply agent.Reply
			var lastErr error
			for retry := 0; retry < 5; retry++ {
				if stepCtx.Err() != nil {
					return worker.StepOutcome{}, stepCtx.Err()
				}
				sc.ReportActive()
				srv := gwSrvs[int(gwRR.Add(1))%len(gwSrvs)]
				reply, _, lastErr = worker.CallLLMWithIntent(stepCtx, worker.IntentLLMConfig{
					Store:       dbStore,
					Endpoint:    srv.URL + "/chat/completions",
					Model:       "deepseek-flash",
					APIKey:      internalToken,
					HTTPTimeout: 4 * time.Second,
				}, sc, []agent.Message{
					{Role: agent.RoleUser, Content: fmt.Sprintf("Task %s step %d priority %s: generate patch.", sc.TaskID, sc.Seq, spec.Priority)},
				}, nil)
				if lastErr == nil {
					break
				}
				var httpErr *deepseek.HTTPError
				if errors.As(lastErr, &httpErr) {
					switch httpErr.StatusCode {
					case http.StatusTooManyRequests, http.StatusServiceUnavailable:
						// Backpressure / short-queue timeout: wait briefly and retry while keeping lease alive.
						timer := time.NewTimer(80 * time.Millisecond)
						select {
						case <-timer.C:
							continue
						case <-stepCtx.Done():
							timer.Stop()
							return worker.StepOutcome{}, stepCtx.Err()
						}
					case http.StatusBadGateway:
						// Gateway returned 502 UpstreamUnknown (post-send EOF): NEVER blindly retry in same epoch (Q5)!
						eofUnknownCount.Add(1)
						return worker.StepOutcome{TaskFailed: true, FailReason: "upstream_unknown_reconcile_required"}, nil
					case http.StatusConflict:
						// Outbound fencing caught stale epoch!
						return worker.StepOutcome{}, store.ErrOwnershipLost
					}
				}
				return worker.StepOutcome{}, lastErr
			}
			if lastErr != nil {
				return worker.StepOutcome{TaskFailed: true, FailReason: lastErr.Error()}, nil
			}

			// Write deterministic workspace artifact so CAS snapshot changes every step.
			outPath := filepath.Join(sc.WorkspaceDir, fmt.Sprintf("step_%d.txt", sc.Seq))
			if err := os.WriteFile(outPath, []byte(reply.Content), 0o600); err != nil {
				return worker.StepOutcome{}, err
			}
			done := sc.Seq >= spec.Steps
			return worker.StepOutcome{
				StateJSON: fmt.Sprintf(`{"step":%d,"reply":%q}`, sc.Seq, reply.Content),
				Done:      done,
			}, nil
		})
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var workersWG sync.WaitGroup
	priorities := []string{
		gwverify.PriorityInteractive, gwverify.PriorityInteractive,
		gwverify.PriorityCI, gwverify.PriorityCI,
		gwverify.PriorityBatch, gwverify.PriorityBatch,
	}
	for i, prio := range priorities {
		adm := NewHTTPAdmissionController(gwSrvs[i%len(gwSrvs)].URL, internalToken, 20*time.Millisecond)
		w, err := worker.New(worker.Config{
			WorkerID:        fmt.Sprintf("w-%s-%d", prio, i),
			Store:           dbStore,
			CAS:             casStore,
			Admission:       adm,
			TaskPriority:    prio,
			WorkRoot:        t.TempDir(),
			Executor:        makeExecutor(prio),
			LeaseTTL:        leaseTTL,
			RenewInterval:   200 * time.Millisecond,
			PollInterval:    35 * time.Millisecond,
			ProgressTimeout: 2 * leaseTTL,
		})
		if err != nil {
			t.Fatalf("worker.New[%d]: %v", i, err)
		}
		workersWG.Add(1)
		go func(wk *worker.Worker) {
			defer workersWG.Done()
			_ = wk.Run(runCtx)
		}(w)
	}

	// 5. Task feeder + Chaos Monkey during activeDur.
	faultCounts := make(map[string]int)
	var faultMu sync.Mutex
	incFault := func(k string) {
		faultMu.Lock()
		faultCounts[k]++
		faultMu.Unlock()
	}

	var enqueued atomic.Int32
	start := time.Now()
	activeEnd := start.Add(activeDur)

	// Feeder goroutine: continuously enqueues mixed interactive/ci/batch tasks during activeDur.
	feederDone := make(chan struct{})
	go func() {
		defer close(feederDone)
		prios := []string{gwverify.PriorityInteractive, gwverify.PriorityCI, gwverify.PriorityBatch}
		for time.Now().Before(activeEnd) {
			idNum := enqueued.Add(1)
			p := prios[int(idNum)%len(prios)]
			specBytes, _ := json.Marshal(taskSpec{Priority: p, Steps: 2})
			payloadBytes, _ := json.Marshal(worker.TaskPayload{
				InitialSnapshotHash: seedSnap,
				Spec:                specBytes,
			})
			dl := time.Now().UTC().Add(30 * time.Second)
			if p == gwverify.PriorityInteractive {
				dl = time.Now().UTC().Add(5 * time.Second)
			}
			_ = dbStore.EnqueueTask(ctx, store.TaskInput{
				ID:           fmt.Sprintf("gm6-t%04d", idNum),
				Payload:      string(payloadBytes),
				Deadline:     dl,
				MaxOwnerLost: 3,
			})
			time.Sleep(110 * time.Millisecond)
		}
	}()

	// Chaos Monkey goroutine: injects 7 combined fault classes every 350ms during activeDur!
	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		hc := &http.Client{Timeout: 2 * time.Second}
		k1aRevoked := false
		for time.Now().Before(activeEnd) {
			time.Sleep(350 * time.Millisecond)
			if !time.Now().Before(activeEnd) {
				break
			}
			switch nextIntn(7) {
			case 0: // Redis Blackhole -> Restore
				incFault("redis_blackhole")
				redisProxy.Blackhole()
				time.Sleep(240 * time.Millisecond)
				redisProxy.Restore()
			case 1: // Redis FullDisconnect -> Restore
				incFault("redis_disconnect")
				redisProxy.FullDisconnect()
				time.Sleep(180 * time.Millisecond)
				redisProxy.Restore()
			case 2: // Key-level 401 revocation on k1a (leaves k1b + k2a healthy!)
				if !k1aRevoked {
					incFault("key_401_revoke_k1a")
					_ = mock.SetKeyStatus("k1a", gwverify.KeyRevoked401)
					k1aRevoked = true
				} else {
					incFault("acct1_429_burst")
					inject429Acct1.Store(true)
					time.Sleep(220 * time.Millisecond)
					inject429Acct1.Store(false)
				}
			case 3: // Upstream 429 burst on acct-1 -> failover to acct-2
				incFault("acct1_429_burst")
				inject429Acct1.Store(true)
				time.Sleep(220 * time.Millisecond)
				inject429Acct1.Store(false)
			case 4: // Upstream EOF drop_after_process (tests Q5 no blind retry!)
				incFault("upstream_eof_drop_after")
				injectEOFNext.Add(1)
			case 5: // Worker mid-step failure / lease takeover
				incFault("worker_step_crash")
				crashNextWorkerStep.Add(1)
			case 6: // Zombie stale-epoch replay against Gateway (tests GD8 409 fencing!)
				incFault("zombie_stale_epoch_probe")
				// Pick either a previously recorded stale target or any terminal task in MySQL.
				evSnap, _ := dbStore.ExportEvidence(ctx)
				var zTask string
				var zEpoch int64
				for _, tk := range evSnap.Tasks {
					if tk.State.IsTerminal() && tk.Epoch > 0 {
						zTask = tk.ID
						zEpoch = tk.Epoch
						break
					}
				}
				if zTask == "" {
					staleMu.Lock()
					if len(staleTargets) > 0 {
						t0 := staleTargets[0]
						staleTargets = staleTargets[1:]
						zTask, zEpoch = t0.taskID, t0.epoch
					}
					staleMu.Unlock()
				}
				if zTask != "" {
					srv := gwSrvs[nextIntn(len(gwSrvs))]
					st, hdr, _, err := sendGWChat(hc, srv.URL+"/chat/completions", internalToken, map[string]string{
						verify.HeaderTaskID:   zTask,
						verify.HeaderStepSeq:  "1",
						verify.HeaderEpoch:    fmt.Sprintf("%d", zEpoch),
						verify.HeaderIntentID: fmt.Sprintf("zombie-%s-%d", zTask, time.Now().UnixNano()),
					}, map[string]any{
						"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "zombie call"}},
					})
					if err == nil && st == http.StatusConflict && hdr.Get("X-Gateway-Fenced") == "true" {
						zombieFenced409.Add(1)
					}
				}
			}
		}
		// Ensure all transient faults cleared before drain.
		inject429Acct1.Store(false)
		injectEOFNext.Store(0)
		redisProxy.Restore()
	}()

	<-feederDone
	<-chaosDone

	// 6. Drain all enqueued tasks to terminal state cleanly (up to 15s).
	drainStart := time.Now()
	drainDeadline := drainStart.Add(15 * time.Second)
	for time.Now().Before(drainDeadline) {
		ev, err := dbStore.ExportEvidence(ctx)
		if err == nil && len(ev.Tasks) == int(enqueued.Load()) {
			allDone := true
			for _, tk := range ev.Tasks {
				if !tk.State.IsTerminal() {
					allDone = false
					break
				}
			}
			if allDone {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	drainDur := time.Since(drainStart)

	cancelRun()
	workersWG.Wait()

	// Allow any mid-outage unsettled Redis lease TTL (400ms) to expire cleanly before Q6 RunEnd check.
	time.Sleep(450 * time.Millisecond)

	// 7. Dual Offline Invariant Verification: Phase 1 (I1, I2, I5) + Phase 2 (Q1-Q6, L1-L2).
	p1Ev, err := dbStore.ExportEvidence(ctx)
	if err != nil {
		t.Fatalf("ExportEvidence: %v", err)
	}
	snaps, err := casStore.ListSnapshots()
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	p1Ev.KnownSnapshots = snaps

	p1Rep := verify.CheckInvariants(p1Ev, verify.CheckConfig{LeaseTTL: leaseTTL})

	var allGWReqs []gwverify.GatewayRequestRecord
	var allRes []gwverify.ReservationRecord
	degTotal, recTotal := 0, 0
	for i := range gws {
		allGWReqs = append(allGWReqs, gws[i].AuditGatewayRequests()...)
		allRes = append(allRes, gws[i].AuditReservations()...)
		_, dc, rc := fStores[i].Stats()
		degTotal += dc
		recTotal += rc
	}
	p2Rep := gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
		UpstreamRequests: mock.Requests(),
		GatewayRequests:  allGWReqs,
		Reservations:     allRes,
		Tasks:            p1Ev.Tasks,
		Intents:          p1Ev.Intents,
		LimitHistory:     mock.LimitHistory(),
		RunEnd:           time.Now().UTC(),
	}, gwverify.CheckConfig{
		DefaultWindow:          window,
		MaxConcurrencyLeaseTTL: 2 * time.Second,
		FencingDispatchSlack:   80 * time.Millisecond,
		MaxQueueWait:           1200 * time.Millisecond,
		QueueSlack:             300 * time.Millisecond,
	})

	succ, failCnt, quar := 0, 0, 0
	for _, tk := range p1Ev.Tasks {
		switch tk.State {
		case verify.TaskSucceeded:
			succ++
		case verify.TaskFailed:
			failCnt++
		case verify.TaskQuarantined:
			quar++
		}
	}
	dbMetrics := dbStore.Metrics()
	totalFaults := 0
	for _, c := range faultCounts {
		totalFaults += c
	}

	t.Logf("=== G-M6 Combined Chaos Endurance Report (seed=%d) ===", seed)
	t.Logf("Duration     : active=%v drain=%v", activeDur, drainDur.Round(time.Millisecond))
	t.Logf("Tasks        : total=%d (succeeded=%d failed=%d quarantined=%d) steps=%d deadlocks=%d",
		len(p1Ev.Tasks), succ, failCnt, quar, len(p1Ev.StepLogs), dbMetrics.Deadlocks)
	t.Logf("Faults (%d)  : %+v", totalFaults, faultCounts)
	t.Logf("Gateway      : upReqs=%d gwReqs=%d res=%d zombie409=%d eofUnknown=%d redisDeg=%d redisRec=%d",
		len(mock.Requests()), len(allGWReqs), len(allRes), zombieFenced409.Load(), eofUnknownCount.Load(), degTotal, recTotal)
	t.Logf("Phase 1 I1/I2/I5 : I1=%v I2=%v I5=%v", p1Rep.ByID[verify.InvariantI1], p1Rep.ByID[verify.InvariantI2], p1Rep.ByID[verify.InvariantI5])
	t.Logf("Phase 2 Q1-Q6/L1 : passed=%v by_id=%+v", p2Rep.Passed, p2Rep.ByID)
	for g, gm := range p2Rep.Metrics.ByGroup {
		t.Logf("  Group[%s]: reqs=%d ok=%d 429=%d maxRPM=%d/%d maxITPM=%d/%d maxConc=%d/%d",
			g, gm.RequestCount, gm.Status200Count, gm.Status429Count,
			gm.MaxSlidingRPM, rpmLimit, gm.MaxSlidingITPM, itpmLimit, gm.MaxInFlight, maxConc)
	}

	if !p1Rep.ByID[verify.InvariantI1] || !p1Rep.ByID[verify.InvariantI2] || !p1Rep.ByID[verify.InvariantI5] {
		t.Fatalf("Phase 1 invariants failed: %+v", p1Rep.Violations)
	}
	if dbMetrics.Deadlocks != 0 {
		t.Fatalf("expected 0 MySQL deadlocks, got %d", dbMetrics.Deadlocks)
	}
	if !p2Rep.Passed {
		t.Fatalf("Phase 2 gateway invariants failed: %+v", p2Rep.Violations)
	}
	if zombieFenced409.Load() == 0 {
		t.Fatalf("expected >=1 zombie stale-epoch request intercepted with 409 during chaos")
	}
	if degTotal == 0 || recTotal == 0 {
		t.Fatalf("expected Redis fail-open degradation & recovery during chaos, got deg=%d rec=%d", degTotal, recTotal)
	}
}

// TestGM6_RealDeepSeekSpotCheck is an OPT-IN live DeepSeek end-to-end check
// gated behind GATEWAY_ALLOW_LIVE_DEEPSEEK=1 so zero unauthorized paid API calls
// are ever issued during normal `go test`.
func TestGM6_RealDeepSeekSpotCheck(t *testing.T) {
	if os.Getenv("GATEWAY_ALLOW_LIVE_DEEPSEEK") != "1" {
		t.Skip("live DeepSeek spot check skipped (set GATEWAY_ALLOW_LIVE_DEEPSEEK=1 with explicit user authorization)")
	}
	rdb := newTestRedisClient(t)
	apiKey, model := loadEnvDeepSeekKey("../../.env")
	if apiKey == "" {
		t.Skip("DEEPSEEK_API_KEY not found in .env or environment")
	}
	if model == "" {
		model = "deepseek-flash"
	}

	prefix := fmt.Sprintf("llmgw_live_%d", time.Now().UnixNano())
	store := NewRedisQuotaStore(rdb, prefix)
	bucket := BucketKey{Provider: "deepseek", Model: model, QuotaGroup: "deepseek-live"}
	defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

	gw, err := New(Config{
		InternalAuthToken: "internal-live-spot",
		Key: UpstreamKeyConfig{
			KeyID:      "ds-live-1",
			QuotaGroup: "deepseek-live",
			Provider:   "deepseek",
			APIKey:     apiKey,
			Endpoint:   "https://api.deepseek.com/chat/completions",
			Limits:     BucketLimits{Window: 60 * time.Second, RPM: 60, ITPM: 100000, OTPM: 20000, MaxConcurrency: 10},
		},
	}, store)
	if err != nil {
		t.Fatalf("New live gw: %v", err)
	}
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	// Worker calls Gateway with internalToken ONLY (never holds apiKey!).
	st, hdr, body, err := sendGWChat(&http.Client{Timeout: 30 * time.Second}, srv.URL+"/chat/completions", "internal-live-spot", nil, map[string]any{
		"model":      model,
		"max_tokens": 16,
		"stream":     false,
		"thinking":   map[string]any{"type": "disabled"},
		"messages":   []map[string]any{{"role": "user", "content": "Reply OK"}},
	})
	if err != nil || st != 200 {
		t.Fatalf("live spot check failed: st=%d err=%v body=%s", st, err, string(body))
	}
	if hdr.Get(gwverify.HeaderTraceID) == "" {
		t.Fatalf("expected X-Ds-Trace-Id propagated from DeepSeek")
	}
	res := gw.AuditReservations()
	if len(res) != 1 || res[0].SettlementCount != 1 || res[0].SettlementKind != string(SettleOK) {
		t.Fatalf("expected settled Q6 reservation, got %+v", res)
	}
	t.Logf("G-M6 live DeepSeek spot check PASS: status=200 trace=%s res=%+v", hdr.Get(gwverify.HeaderTraceID), res[0])
}

func loadEnvDeepSeekKey(path string) (string, string) {
	key := strings.TrimSpace(os.Getenv("DEEPSEEK_API_KEY"))
	model := strings.TrimSpace(os.Getenv("DEEPSEEK_MODEL"))
	if key != "" {
		return key, model
	}
	f, err := os.Open(path)
	if err != nil {
		return "", model
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		v = strings.Trim(strings.TrimSpace(v), `"'`)
		switch strings.TrimSpace(k) {
		case "DEEPSEEK_API_KEY":
			key = v
		case "DEEPSEEK_MODEL":
			if model == "" {
				model = v
			}
		}
	}
	return key, model
}
