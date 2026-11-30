// Package chaos implements the M6 / E7 combined chaos endurance harness.
// It runs multiple workers (with injected clock drift and per-worker TCP fault
// proxies) against local MySQL 8.4, shared CAS storage, Mock LLM, and Mock PR
// servers while continuously injecting crashes, network partitions (full and
// unidirectional), 429 storms, drop-after-process faults, delayed PR visibility,
// and poison tasks, then verifies I1-I6 offline and reports all SPEC metrics.
package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/dist/cas"
	"github.com/secacy/agent-harness/internal/dist/quota"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
	"github.com/secacy/agent-harness/internal/dist/worker"
)

// Config parameterizes an E7 chaos endurance run.
type Config struct {
	Database        string
	Duration        time.Duration // active chaos & task-generation duration
	DrainTimeout    time.Duration // max time to drain remaining tasks after chaos ends
	Workers         int
	RPMLimit        int
	RPMWindow       time.Duration
	QuotaMode       quota.Mode
	QuotaBatchSize  int
	LeaseTTL        time.Duration
	RenewInterval   time.Duration
	PollInterval    time.Duration
	ProgressTimeout time.Duration
	FaultInterval   time.Duration
	Seed            int64
	EvidenceOut     string // optional path to write RunEvidence JSON
	Logf            func(format string, args ...any)
}

// Report summarizes all SPEC-required metrics and I1-I6 verification results.
type Report struct {
	Seed                   int64               `json:"seed"`
	Duration               time.Duration       `json:"duration_ns"`
	DrainDuration          time.Duration       `json:"drain_duration_ns"`
	TotalElapsed           time.Duration       `json:"total_elapsed_ns"`
	Workers                int                 `json:"workers"`
	LeaseTTL               time.Duration       `json:"lease_ttl_ns"`
	RPMLimit               int                 `json:"rpm_limit"`
	RPMWindow              time.Duration       `json:"rpm_window_ns"`
	IsolationLevel         string              `json:"isolation_level"`
	TasksEnqueued          int                 `json:"tasks_enqueued"`
	TasksSucceeded         int                 `json:"tasks_succeeded"`
	TasksFailed            int                 `json:"tasks_failed"`
	TasksQuarantined       int                 `json:"tasks_quarantined"`
	StepsCommitted         int                 `json:"steps_committed"`
	RedoneSteps            int64               `json:"redone_steps"`
	FaultsInjected         map[string]int64    `json:"faults_injected"`
	QuotaUtilizationPct    float64             `json:"quota_utilization_pct"`
	MaxTaskWait            time.Duration       `json:"max_task_wait_ns"`
	MySQLDeadlocks         int64               `json:"mysql_deadlocks"`
	MySQLLockTimeouts      int64               `json:"mysql_lock_timeouts"`
	FencedRejections       int64               `json:"fenced_rejections"`
	CASGCDeletedSnapshots  int                 `json:"cas_gc_deleted_snapshots"`
	CASGCDeletedBlobs      int                 `json:"cas_gc_deleted_blobs"`
	CheckReport            verify.CheckReport  `json:"check_report"`
}

type taskKindSpec struct {
	Kind       string `json:"kind"` // "normal", "normal_fail", "poison"
	TotalSteps int    `json:"total_steps"`
}

// Run executes a full E7 chaos endurance experiment and offline I1-I6 audit.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	if cfg.Database == "" {
		cfg.Database = "agent_harness_dist"
	}
	if cfg.Duration <= 0 {
		cfg.Duration = 10 * time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 20 * time.Second
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.RPMLimit <= 0 {
		cfg.RPMLimit = 30
	}
	if cfg.RPMWindow <= 0 {
		cfg.RPMWindow = 1000 * time.Millisecond
	}
	if cfg.QuotaMode == "" {
		cfg.QuotaMode = quota.ModeCentralized
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 600 * time.Millisecond
	}
	if cfg.RenewInterval <= 0 {
		cfg.RenewInterval = cfg.LeaseTTL / 3
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 40 * time.Millisecond
	}
	if cfg.ProgressTimeout <= 0 {
		cfg.ProgressTimeout = cfg.LeaseTTL * 2
	}
	if cfg.FaultInterval <= 0 {
		cfg.FaultInterval = 350 * time.Millisecond
	}
	if cfg.Seed == 0 {
		cfg.Seed = time.Now().UnixNano()
	}
	logf := cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}

	rng := rand.New(rand.NewSource(cfg.Seed))
	var rngMu sync.Mutex
	randFloat := func() float64 {
		rngMu.Lock()
		defer rngMu.Unlock()
		return rng.Float64()
	}
	randIntn := func(n int) int {
		rngMu.Lock()
		defer rngMu.Unlock()
		return rng.Intn(n)
	}

	root, err := os.MkdirTemp("", "dist-chaos-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(root)
	casDir := filepath.Join(root, "cas")
	workRoot := filepath.Join(root, "work")

	stCfg := store.DefaultConfig(cfg.Database)
	stCfg.MaxOpenConns = cfg.Workers*4 + 10
	stCfg.MaxIdleConns = cfg.Workers*2 + 5
	stDirect, err := store.Open(ctx, stCfg)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	defer stDirect.Close()
	if err := stDirect.ResetSchema(ctx); err != nil {
		return nil, fmt.Errorf("reset schema: %w", err)
	}
	if err := quota.ResetSchema(ctx, stDirect.DB()); err != nil {
		return nil, fmt.Errorf("reset quota schema: %w", err)
	}
	if err := quota.InitBucket(ctx, quota.Config{
		DB:        stDirect.DB(),
		BucketID:  "chaos-llm",
		RPMLimit:  cfg.RPMLimit,
		RPMWindow: cfg.RPMWindow,
	}); err != nil {
		return nil, fmt.Errorf("init quota bucket: %w", err)
	}
	isoLevel, _ := stDirect.IsolationLevel(ctx)

	casStore, err := cas.NewStore(casDir)
	if err != nil {
		return nil, err
	}
	initDir := filepath.Join(root, "seed")
	if err := os.MkdirAll(initDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(initDir, "README.md"), []byte("chaos-seed\n"), 0o644); err != nil {
		return nil, err
	}
	initSnap, err := casStore.PutWorkspace(ctx, initDir)
	if err != nil {
		return nil, err
	}

	var (
		chaosActive atomic.Bool
		faultMu     sync.Mutex
		faultCounts = map[string]int64{
			"worker_crash":         0,
			"proxy_full_cut":       0,
			"proxy_s2c_cut":        0,
			"proxy_latency":        0,
			"llm_429":              0,
			"llm_drop_after":       0,
			"pr_crash_before":      0,
			"pr_drop_after_hidden": 0,
			"poison_task_enqueued": 0,
		}
		recordFault = func(k string) {
			faultMu.Lock()
			faultCounts[k]++
			faultMu.Unlock()
		}
	)
	chaosActive.Store(true)

	// Track per-intent LLM fault injections so MockLLM injects drop_after_process
	// at most once per intent (modeling single crash-window fault per intent).
	var (
		llmIntentMu   sync.Mutex
		llmSeenIntent = make(map[string]int)
	)
	llmSrv := verify.NewMockLLMServer(verify.MockLLMConfig{
		EnforcedRPM: cfg.RPMLimit,
		RPMWindow:   cfg.RPMWindow,
		BaseLatency: 15 * time.Millisecond,
		Rule: func(req verify.MockLLMRequest) verify.MockLLMResponse {
			if chaosActive.Load() {
				llmIntentMu.Lock()
				seen := llmSeenIntent[req.IntentID]
				llmSeenIntent[req.IntentID] = seen + 1
				llmIntentMu.Unlock()

				r := randFloat()
				if r < 0.05 {
					recordFault("llm_429")
					return verify.MockLLMResponse{Fault: verify.LLMFault429}
				}
				if seen == 0 && r < 0.09 {
					recordFault("llm_drop_after")
					return verify.MockLLMResponse{Fault: verify.LLMFaultDropAfter, PromptTokens: 30, CompletionTokens: 15}
				}
			}
			return verify.MockLLMResponse{
				Content:          fmt.Sprintf("ok-%s-s%d", req.TaskID, req.StepSeq),
				FinishReason:     "stop",
				PromptTokens:     30,
				CompletionTokens: 15,
			}
		},
	})
	defer llmSrv.Close()

	var (
		prBranchMu   sync.Mutex
		prSeenBranch = make(map[string]int)
	)
	prSrv := verify.NewMockPRServer(verify.MockPRConfig{
		DefaultVisibilityDelay: 100 * time.Millisecond,
		FaultRule: func(_ int64, req verify.PRCreateRequest) verify.MockPRFaultDecision {
			if !chaosActive.Load() {
				return verify.MockPRFaultDecision{}
			}
			prBranchMu.Lock()
			seen := prSeenBranch[req.Branch]
			prSeenBranch[req.Branch] = seen + 1
			prBranchMu.Unlock()

			if seen == 0 {
				r := randFloat()
				if r < 0.15 {
					recordFault("pr_crash_before")
					return verify.MockPRFaultDecision{Fault: verify.PRFaultCrashBeforeProcess}
				}
				if r < 0.30 {
					recordFault("pr_drop_after_hidden")
					return verify.MockPRFaultDecision{Fault: verify.PRFaultDropAfterProcess, VisibilityDelay: 120 * time.Millisecond}
				}
			}
			return verify.MockPRFaultDecision{VisibilityDelay: 80 * time.Millisecond}
		},
	})
	defer prSrv.Close()
	prClient := &verify.MockPRClient{BaseURL: prSrv.URL()}

	// Per-worker infrastructure: half use TCPFaultProxy, all have injected clock offsets.
	type workerSlot struct {
		id         string
		proxy      *verify.TCPFaultProxy
		store      *store.Store
		quota      *quota.Client
		clockOff   time.Duration
		cancelMu   sync.Mutex
		curCancel  context.CancelFunc
		curTaskID  string
	}
	slots := make([]*workerSlot, cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		wid := fmt.Sprintf("chaos-w%02d", i+1)
		// Spread clock offsets across [-10s, +10s].
		clockOff := time.Duration((i-cfg.Workers/2)*3) * time.Second
		slot := &workerSlot{
			id:       wid,
			clockOff: clockOff,
		}
		// Route first half of workers through programmable Go TCP proxies.
		if i < cfg.Workers/2 {
			proxy, err := verify.NewTCPFaultProxy("127.0.0.1:3306")
			if err != nil {
				return nil, fmt.Errorf("create proxy for %s: %w", wid, err)
			}
			defer proxy.Close()
			host, portStr, _ := net.SplitHostPort(proxy.Addr())
			port, _ := strconv.Atoi(portStr)
			pcfg := store.DefaultConfig(cfg.Database)
			pcfg.Host = host
			pcfg.Port = port
			pcfg.Timeout = 350 * time.Millisecond
			pcfg.ReadTimeout = 350 * time.Millisecond
			pcfg.WriteTimeout = 350 * time.Millisecond
			pcfg.MaxOpenConns = 4
			pcfg.MaxIdleConns = 2
			ps, err := store.Open(ctx, pcfg)
			if err != nil {
				return nil, fmt.Errorf("open proxied store for %s: %w", wid, err)
			}
			defer ps.Close()
			slot.proxy = proxy
			slot.store = ps
		} else {
			slot.store = stDirect
		}
		qc, err := quota.NewClient(quota.Config{
			DB:                  stDirect.DB(),
			BucketID:            "chaos-llm",
			Mode:                cfg.QuotaMode,
			RPMLimit:            cfg.RPMLimit,
			RPMWindow:           cfg.RPMWindow,
			SafetyMargin:        120 * time.Millisecond,
			BatchSize:           cfg.QuotaBatchSize,
			BatchLeaseTTL:       250 * time.Millisecond,
			BaseBackoff:         100 * time.Millisecond,
			MaxBackoff:          600 * time.Millisecond,
			CircuitThreshold:    15,
			CircuitOpenDuration: 400 * time.Millisecond,
		})
		if err != nil {
			return nil, err
		}
		slot.quota = qc
		slots[i] = slot
	}

	// Metrics & takeover tracking.
	var (
		trackMu         sync.Mutex
		taskCreatedAt   = make(map[string]time.Time)
		taskFirstClaim  = make(map[string]time.Time)
		taskFaultAt     = make(map[string]time.Time)
		takeovers       []verify.TakeoverRecord
		stepAttempted   = make(map[string]int) // taskID#seq -> attempt count
		redoneSteps     atomic.Int64
		enqueuedCount   atomic.Int64
		feedingDone     atomic.Bool
	)

	recordTaskFault := func(taskID string) {
		if taskID == "" {
			return
		}
		trackMu.Lock()
		if _, exists := taskFaultAt[taskID]; !exists {
			taskFaultAt[taskID] = time.Now().UTC()
		}
		trackMu.Unlock()
	}

	// Start worker goroutines.
	runCtx, cancelRun := context.WithTimeout(ctx, cfg.Duration+cfg.DrainTimeout+5*time.Second)
	defer cancelRun()

	var workersWG sync.WaitGroup
	for _, sl := range slots {
		workersWG.Add(1)
		slot := sl
		go func() {
			defer workersWG.Done()
			defer slot.quota.FlushUnusedLocal()
			gen := 0
			for runCtx.Err() == nil {
				gen++
				wid := fmt.Sprintf("%s-g%d", slot.id, gen)
				attemptCtx, cancelAttempt := context.WithCancel(runCtx)
				slot.cancelMu.Lock()
				slot.curCancel = cancelAttempt
				slot.curTaskID = ""
				slot.cancelMu.Unlock()

				execFn := worker.StepExecutorFunc(func(sctx context.Context, sc worker.StepContext) (worker.StepOutcome, error) {
					var spec taskKindSpec
					_ = json.Unmarshal(sc.Payload.Spec, &spec)
					if spec.TotalSteps <= 0 {
						spec.TotalSteps = 3
					}

					key := fmt.Sprintf("%s#%d", sc.TaskID, sc.Seq)
					trackMu.Lock()
					stepAttempted[key]++
					if stepAttempted[key] > 1 {
						redoneSteps.Add(1)
					}
					trackMu.Unlock()

					// Poison task crashes its worker at step 2 every time until quarantined!
					if spec.Kind == "poison" && sc.Seq == 2 {
						recordTaskFault(sc.TaskID)
						cancelAttempt()
						return worker.StepOutcome{}, context.Canceled
					}
					if spec.Kind == "normal_fail" && sc.Seq == 2 {
						return worker.StepOutcome{TaskFailed: true, FailReason: "simulated model unable to solve"}, nil
					}

					reply, _, err := worker.CallLLMWithIntent(sctx, worker.IntentLLMConfig{
						Store:         slot.store,
						Quota:         slot.quota,
						Max429Retries: 20,
						Endpoint:      llmSrv.ChatCompletionsURL(),
						Model:         "mock-model",
						HTTPTimeout:   2 * time.Second,
					}, sc, []agent.Message{{Role: agent.RoleUser, Content: fmt.Sprintf("%s step %d", sc.TaskID, sc.Seq)}}, nil)
					if err != nil {
						recordTaskFault(sc.TaskID)
						return worker.StepOutcome{}, err
					}

					if err := os.WriteFile(filepath.Join(sc.WorkspaceDir, fmt.Sprintf("step-%d.txt", sc.Seq)), []byte(reply.Content), 0o644); err != nil {
						return worker.StepOutcome{}, err
					}

					// Final step of normal task also submits an external PR (D5 reconciliation).
					if sc.Seq >= spec.TotalSteps {
						pr, _, err := worker.SubmitPRWithIntent(sctx, worker.IntentPRConfig{
							Store:    slot.store,
							PRClient: prClient,
							Mode:     worker.PRReconcileIdempotentCreate,
						}, sc, "Chaos task "+sc.TaskID)
						if err != nil {
							recordTaskFault(sc.TaskID)
							return worker.StepOutcome{}, err
						}
						_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, "pr.txt"), []byte(pr.ID), 0o644)
						return worker.StepOutcome{
							StateJSON: fmt.Sprintf(`{"seq":%d,"pr":%q}`, sc.Seq, pr.ID),
							Done:      true,
						}, nil
					}

					return worker.StepOutcome{
						StateJSON: fmt.Sprintf(`{"seq":%d}`, sc.Seq),
						Done:      false,
					}, nil
				})

				w, err := worker.New(worker.Config{
					WorkerID:        wid,
					Store:           slot.store,
					CAS:             casStore,
					Quota:           slot.quota,
					WorkRoot:        workRoot,
					Executor:        execFn,
					LeaseTTL:        cfg.LeaseTTL,
					RenewInterval:   cfg.RenewInterval,
					PollInterval:    cfg.PollInterval,
					ProgressTimeout: cfg.ProgressTimeout,
					Clock:           verify.NewOffsetClock(slot.clockOff),
					OnClaimed: func(c *store.ClaimedTask) {
						now := time.Now().UTC()
						slot.cancelMu.Lock()
						slot.curTaskID = c.ID
						slot.cancelMu.Unlock()

						trackMu.Lock()
						if _, ok := taskFirstClaim[c.ID]; !ok {
							taskFirstClaim[c.ID] = now
						}
						if c.WasExpiredLease {
							fAt := c.PrevLeaseExpires.Add(-cfg.LeaseTTL)
							if recorded, ok := taskFaultAt[c.ID]; ok && !recorded.After(now) {
								fAt = recorded
								delete(taskFaultAt, c.ID)
							}
							takeovers = append(takeovers, verify.TakeoverRecord{
								TaskID:         c.ID,
								OldOwner:       c.PrevOwner,
								NewOwner:       c.Owner,
								OldEpoch:       c.PrevEpoch,
								NewEpoch:       c.Epoch,
								FaultAt:        fAt,
								LeaseExpiresAt: c.PrevLeaseExpires,
								ReclaimedAt:    now,
							})
						}
						trackMu.Unlock()
					},
				})
				if err != nil {
					cancelAttempt()
					return
				}

				claimed, err := w.RunOnce(attemptCtx)
				cancelAttempt()
				if err != nil {
					if errors.Is(err, quota.ErrCircuitOpen) {
						time.Sleep(cfg.PollInterval)
						continue
					}
					time.Sleep(cfg.PollInterval)
					continue
				}
				if !claimed {
					if feedingDone.Load() {
						// Check if any non-terminal tasks remain in DB (might be waiting for lease expiry).
						ev, eErr := stDirect.ExportEvidence(runCtx)
						if eErr == nil {
							remaining := 0
							for _, tk := range ev.Tasks {
								if !tk.State.IsTerminal() {
									remaining++
								}
							}
							if remaining == 0 {
								return
							}
						}
					}
					time.Sleep(cfg.PollInterval)
				}
			}
		}()
	}

	// Start task feeder + chaos monkey for cfg.Duration.
	start := time.Now()
	chaosEnd := start.Add(cfg.Duration)

	enqueueOne := func(idx int) {
		kind := "normal"
		r := randFloat()
		if r < 0.08 {
			kind = "poison"
			recordFault("poison_task_enqueued")
		} else if r < 0.18 {
			kind = "normal_fail"
		}
		specBytes, _ := json.Marshal(taskKindSpec{Kind: kind, TotalSteps: 3})
		payloadBytes, _ := json.Marshal(worker.TaskPayload{
			InitialSnapshotHash: initSnap,
			Spec:                specBytes,
		})
		// Mix short (+5s) and far (+60s) deadlines to exercise EDF+Aging.
		dl := 5 * time.Second
		if idx%4 == 0 {
			dl = 60 * time.Second
		}
		id := fmt.Sprintf("chaos-t%04d", idx)
		now := time.Now().UTC()
		if err := stDirect.EnqueueTask(runCtx, store.TaskInput{
			ID:           id,
			Payload:      string(payloadBytes),
			Deadline:     now.Add(dl),
			MaxOwnerLost: 3,
		}); err == nil {
			trackMu.Lock()
			taskCreatedAt[id] = now
			trackMu.Unlock()
			enqueuedCount.Add(1)
		}
	}

	// Seed initial batch of tasks immediately.
	taskSeq := 0
	for i := 0; i < cfg.Workers*2; i++ {
		taskSeq++
		enqueueOne(taskSeq)
	}

	// Chaos Monkey goroutine: injects random crashes & network partitions during active phase.
	var monkeyWG sync.WaitGroup
	monkeyWG.Add(1)
	go func() {
		defer monkeyWG.Done()
		ticker := time.NewTicker(cfg.FaultInterval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if !time.Now().Before(chaosEnd) {
					return
				}
				choice := randIntn(4)
				switch choice {
				case 0:
					// Crash a random worker slot mid-execution (drops lease -> triggers expiry + takeover).
					sl := slots[randIntn(len(slots))]
					sl.cancelMu.Lock()
					cancelFn := sl.curCancel
					tid := sl.curTaskID
					sl.cancelMu.Unlock()
					if cancelFn != nil && tid != "" {
						recordFault("worker_crash")
						recordTaskFault(tid)
						cancelFn()
					}
				case 1:
					// Full TCP disconnect on a proxied worker, then heal after LeaseTTL + 250ms.
					if nProxied := cfg.Workers / 2; nProxied > 0 {
						sl := slots[randIntn(nProxied)]
						sl.cancelMu.Lock()
						tid := sl.curTaskID
						sl.cancelMu.Unlock()
						recordFault("proxy_full_cut")
						recordTaskFault(tid)
						sl.proxy.FullDisconnect()
						go func(p *verify.TCPFaultProxy) {
							time.Sleep(cfg.LeaseTTL + 250*time.Millisecond)
							p.Restore()
						}(sl.proxy)
					}
				case 2:
					// Unidirectional CutServerToClient(blackhole) on a proxied worker!
					if nProxied := cfg.Workers / 2; nProxied > 0 {
						sl := slots[randIntn(nProxied)]
						sl.cancelMu.Lock()
						tid := sl.curTaskID
						sl.cancelMu.Unlock()
						recordFault("proxy_s2c_cut")
						recordTaskFault(tid)
						sl.proxy.CutServerToClient(true)
						go func(p *verify.TCPFaultProxy) {
							time.Sleep(cfg.LeaseTTL + 250*time.Millisecond)
							p.Restore()
						}(sl.proxy)
					}
				case 3:
					// High latency jitter on a proxied worker!
					if nProxied := cfg.Workers / 2; nProxied > 0 {
						sl := slots[randIntn(nProxied)]
						recordFault("proxy_latency")
						sl.proxy.SetLatency(100*time.Millisecond, 60*time.Millisecond)
						go func(p *verify.TCPFaultProxy) {
							time.Sleep(600 * time.Millisecond)
							p.Restore()
						}(sl.proxy)
					}
				}
			}
		}
	}()

	// Continuous task feeder: keeps queue healthy without letting backlog grow unbounded.
	feedTicker := time.NewTicker(200 * time.Millisecond)
	for time.Now().Before(chaosEnd) && runCtx.Err() == nil {
		<-feedTicker.C
		ev, err := stDirect.ExportEvidence(runCtx)
		if err != nil {
			continue
		}
		active := 0
		for _, tk := range ev.Tasks {
			if !tk.State.IsTerminal() {
				active++
			}
		}
		if active < cfg.Workers*2 {
			toAdd := cfg.Workers*2 - active
			for i := 0; i < toAdd; i++ {
				taskSeq++
				enqueueOne(taskSeq)
			}
		}
	}
	feedTicker.Stop()

	// Transition to clean drain phase: stop fault injection, heal all proxies, drain all tasks!
	chaosEndActual := time.Now()
	chaosActive.Store(false)
	monkeyWG.Wait()
	for _, sl := range slots {
		if sl.proxy != nil {
			sl.proxy.Restore()
		}
	}
	feedingDone.Store(true)
	logf("chaos active phase ended (%s, enqueued=%d); draining remaining tasks...",
		chaosEndActual.Sub(start).Round(time.Millisecond), enqueuedCount.Load())

	workersWG.Wait()
	drainEnd := time.Now()
	totalElapsed := drainEnd.Sub(start)

	// Export complete offline evidence from MySQL + CAS + Mock LLM + Mock PR.
	bgCtx := context.Background()
	ev, err := stDirect.ExportEvidence(bgCtx)
	if err != nil {
		return nil, fmt.Errorf("export evidence: %w", err)
	}
	ev.KnownSnapshots, err = casStore.ListSnapshots()
	if err != nil {
		return nil, err
	}
	ev.LLMRequests = llmSrv.Requests()
	ev.PRCreates = prSrv.CreateAttempts()
	ev.PRRecords = prSrv.PRs()

	trackMu.Lock()
	ev.Takeovers = append([]verify.TakeoverRecord(nil), takeovers...)
	var maxTaskWait time.Duration
	for id, created := range taskCreatedAt {
		if claimed, ok := taskFirstClaim[id]; ok {
			w := claimed.Sub(created)
			if w > maxTaskWait {
				maxTaskWait = w
			}
		}
	}
	trackMu.Unlock()

	// Verify I2 workspace hash consistency on succeeded tasks (sample up to 20 for speed).
	checked := 0
	for _, tk := range ev.Tasks {
		if tk.State != verify.TaskSucceeded || tk.LastSeq == 0 {
			continue
		}
		latest, err := stDirect.LoadLatestStep(bgCtx, tk.ID)
		if err != nil || latest == nil {
			continue
		}
		vDir := filepath.Join(root, "verify-"+tk.ID)
		if err := casStore.RestoreToNewDir(bgCtx, latest.SnapshotHash, vDir); err != nil {
			ev.WorkspaceChecks = append(ev.WorkspaceChecks, verify.WorkspaceCheckRecord{
				TaskID: tk.ID, CommittedSeq: latest.Seq, CommittedHash: latest.SnapshotHash, SnapshotExists: false,
			})
			continue
		}
		h, _ := cas.WorkspaceSnapshotHash(bgCtx, vDir)
		ev.WorkspaceChecks = append(ev.WorkspaceChecks, verify.WorkspaceCheckRecord{
			TaskID:            tk.ID,
			CommittedSeq:      latest.Seq,
			CommittedHash:     latest.SnapshotHash,
			SnapshotExists:    casStore.HasSnapshot(latest.SnapshotHash),
			RestoredWorkspace: h,
		})
		checked++
		if checked >= 20 {
			break
		}
	}

	if cfg.EvidenceOut != "" {
		if err := verify.SaveEvidence(cfg.EvidenceOut, ev); err != nil {
			return nil, fmt.Errorf("save evidence: %w", err)
		}
	}

	// Run offline I1-I6 invariant checker!
	checkRep := verify.CheckInvariants(ev, verify.CheckConfig{
		RPMLimit:          cfg.RPMLimit,
		RPMWindow:         cfg.RPMWindow,
		LeaseTTL:          cfg.LeaseTTL,
		ClaimPollInterval: cfg.PollInterval,
		// Under concurrent chaos (network partitions + 429 global pause + proxy timeouts),
		// allow realistic slack while still bounding takeover latency cleanly.
		TakeoverSlack: 2 * time.Second,
	})

	// Run CAS GC to verify orphan snapshots from crashed/partitioned workers are reclaimed cleanly.
	liveSnaps := map[string]bool{initSnap: true}
	for _, s := range ev.StepLogs {
		liveSnaps[s.SnapshotHash] = true
	}
	gcStats, err := casStore.GC(liveSnaps)
	if err != nil {
		return nil, fmt.Errorf("cas GC: %w", err)
	}

	var succeeded, failed, quarantined int
	for _, tk := range ev.Tasks {
		switch tk.State {
		case verify.TaskSucceeded:
			succeeded++
		case verify.TaskFailed:
			failed++
		case verify.TaskQuarantined:
			quarantined++
		}
	}

	var deadlocks, lockTimeouts, fencedRej int64
	seenStores := map[*store.Store]bool{}
	for _, sl := range slots {
		if seenStores[sl.store] {
			continue
		}
		seenStores[sl.store] = true
		m := sl.store.Metrics()
		deadlocks += m.Deadlocks
		lockTimeouts += m.LockTimeouts
		fencedRej += m.ZeroRowsCommit + m.ZeroRowsRenew
	}

	succeededLLM := 0
	for _, r := range ev.LLMRequests {
		if r.StatusCode == 200 {
			succeededLLM++
		}
	}
	capTotal := float64(cfg.RPMLimit) * (float64(totalElapsed) / float64(cfg.RPMWindow))
	utilPct := 0.0
	if capTotal > 0 {
		utilPct = float64(succeededLLM) / capTotal * 100.0
		if utilPct > 100 {
			utilPct = 100
		}
	}

	faultMu.Lock()
	fcCopy := make(map[string]int64, len(faultCounts))
	for k, v := range faultCounts {
		fcCopy[k] = v
	}
	faultMu.Unlock()

	return &Report{
		Seed:                  cfg.Seed,
		Duration:              cfg.Duration,
		DrainDuration:         drainEnd.Sub(chaosEndActual),
		TotalElapsed:          totalElapsed,
		Workers:               cfg.Workers,
		LeaseTTL:              cfg.LeaseTTL,
		RPMLimit:              cfg.RPMLimit,
		RPMWindow:             cfg.RPMWindow,
		IsolationLevel:        isoLevel,
		TasksEnqueued:         len(ev.Tasks),
		TasksSucceeded:        succeeded,
		TasksFailed:           failed,
		TasksQuarantined:      quarantined,
		StepsCommitted:        len(ev.StepLogs),
		RedoneSteps:           redoneSteps.Load(),
		FaultsInjected:        fcCopy,
		QuotaUtilizationPct:   utilPct,
		MaxTaskWait:           maxTaskWait,
		MySQLDeadlocks:        deadlocks,
		MySQLLockTimeouts:     lockTimeouts,
		FencedRejections:      fencedRej,
		CASGCDeletedSnapshots: gcStats.DeletedSnapshots,
		CASGCDeletedBlobs:     gcStats.DeletedBlobs,
		CheckReport:           checkRep,
	}, nil
}
