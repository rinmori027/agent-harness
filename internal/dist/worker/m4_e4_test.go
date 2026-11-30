package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/dist/quota"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

type e4ArmResult struct {
	name             string
	i4Pass           bool
	allPass          bool
	completedTasks   int
	maxRPM           int
	totalRequests    int
	http429Count     int
	duplicateCalls   int
	elapsed          time.Duration
	utilizationPct   float64
	mysqlTxs         int64
	localHits        int64
	wastedTokens     int64
	pauseWaits       int64
	maxSlidingTPM    int64
	tpmOverrunPct    float64
	storeDeadlocks   int64
}

func runE4Arm(t *testing.T, name string, mode quota.Mode, batchSize int, workers, tasks, stepsPerTask, rpmLimit int, rpmWindow, runTimeout time.Duration, injectIntermittent429 bool) e4ArmResult {
	t.Helper()
	bgCtx := context.Background()
	ctx, cancel := context.WithTimeout(bgCtx, runTimeout)
	defer cancel()

	stCfg := store.DefaultConfig("agent_harness_dist")
	stCfg.MaxOpenConns = 40
	stCfg.MaxIdleConns = 40
	st, casStore, root, _, initSnap := setupM3Env(t, stCfg)
	workRoot := filepath.Join(root, "work")

	if err := quota.ResetSchema(ctx, st.DB()); err != nil {
		t.Fatalf("quota.ResetSchema: %v", err)
	}

	const (
		estimatedTokens int64 = 100
		actualTokens    int64 = 130 // intentionally 30% higher than estimate to measure TPM overrun
	)
	softTPMLimit := int64(rpmLimit) * estimatedTokens

	if mode != quota.ModeDisabled {
		if err := quota.InitBucket(ctx, quota.Config{
			DB:        st.DB(),
			BucketID:  "mock-llm",
			RPMLimit:  rpmLimit,
			RPMWindow: rpmWindow,
			TPMLimit:  softTPMLimit,
		}); err != nil {
			t.Fatalf("quota.InitBucket: %v", err)
		}
	}

	var intermittentHits atomic.Int64
	llmSrv := verify.NewMockLLMServer(verify.MockLLMConfig{
		EnforcedRPM: rpmLimit,
		RPMWindow:   rpmWindow,
		BaseLatency: 10 * time.Millisecond,
		Rule: func(req verify.MockLLMRequest) verify.MockLLMResponse {
			// Inject 2 intermittent upstream 429s even when within RPM budget.
			if injectIntermittent429 && (req.RequestSeq == 12 || req.RequestSeq == 28) {
				intermittentHits.Add(1)
				return verify.MockLLMResponse{Fault: verify.LLMFault429, RetryAfterSecond: 0}
			}
			return verify.MockLLMResponse{
				Content:          fmt.Sprintf("ok-step-%d", req.StepSeq),
				FinishReason:     "stop",
				PromptTokens:     90,
				CompletionTokens: 40, // total 130
			}
		},
	})
	defer llmSrv.Close()

	payloadBytes, _ := json.Marshal(TaskPayload{
		InitialSnapshotHash: initSnap,
		Spec:                json.RawMessage(fmt.Sprintf(`{"total_steps":%d}`, stepsPerTask)),
	})
	for i := 0; i < tasks; i++ {
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID:       fmt.Sprintf("e4-%s-t%02d", name, i+1),
			Payload:  string(payloadBytes),
			Deadline: time.Now().UTC().Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
	}

	clients := make([]*quota.Client, workers)
	for i := 0; i < workers; i++ {
		qc, err := quota.NewClient(quota.Config{
			DB:                  st.DB(),
			BucketID:            "mock-llm",
			Mode:                mode,
			RPMLimit:            rpmLimit,
			RPMWindow:           rpmWindow,
			TPMLimit:            0, // keep ReportSuccess lock-free in steady state for accurate B× DB comparison
			SafetyMargin:        120 * time.Millisecond,
			BatchSize:           batchSize,
			BatchLeaseTTL:       250 * time.Millisecond,
			BaseBackoff:         120 * time.Millisecond,
			MaxBackoff:          1 * time.Second,
			CircuitThreshold:    10,
			CircuitOpenDuration: 500 * time.Millisecond,
			EnableTestSwitches:  mode == quota.ModeDisabled,
		})
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = qc
	}

	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		workerIdx := i
		go func() {
			defer wg.Done()
			qc := clients[workerIdx]
			defer qc.FlushUnusedLocal()

			execFn := StepExecutorFunc(func(sctx context.Context, sc StepContext) (StepOutcome, error) {
				llmCfg := IntentLLMConfig{
					Store:                 st,
					Quota:                 qc,
					EstimatedTokens:       estimatedTokens,
					Max429Retries:         30,
					Endpoint:              llmSrv.ChatCompletionsURL(),
					Model:                 "mock-model",
					EnableTestSwitches:    mode == quota.ModeDisabled,
					IndependentRetryOn429: mode == quota.ModeDisabled,
					IndependentRetryDelay: 15 * time.Millisecond,
				}
				if mode == quota.ModeDisabled {
					llmCfg.Quota = nil
				}
				reply, _, err := CallLLMWithIntent(sctx, llmCfg, sc, []agent.Message{{Role: agent.RoleUser, Content: "work"}}, nil)
				if err != nil {
					return StepOutcome{}, err
				}
				_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, fmt.Sprintf("s%d.txt", sc.Seq)), []byte(reply.Content), 0o644)
				return StepOutcome{
					StateJSON: fmt.Sprintf(`{"seq":%d}`, sc.Seq),
					Done:      sc.Seq >= stepsPerTask,
				}, nil
			})

			w, err := New(Config{
				WorkerID:     fmt.Sprintf("e4-w%02d", workerIdx+1),
				Store:        st,
				CAS:          casStore,
				WorkRoot:     workRoot,
				Executor:     execFn,
				LeaseTTL:     10 * time.Second,
				PollInterval: 20 * time.Millisecond,
			})
			if err != nil {
				return
			}
			for {
				claimed, err := w.RunOnce(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					t.Logf("[%s] worker %d RunOnce err: %v", name, workerIdx+1, err)
					time.Sleep(20 * time.Millisecond)
					continue
				}
				if !claimed {
					return
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	ev, err := st.ExportEvidence(bgCtx)
	if err != nil {
		t.Fatal(err)
	}
	ev.KnownSnapshots, _ = casStore.ListSnapshots()
	ev.LLMRequests = llmSrv.Requests()

	completedTasks := 0
	for _, tk := range ev.Tasks {
		if tk.State == verify.TaskSucceeded {
			completedTasks++
		}
	}

	rep := verify.CheckInvariants(ev, verify.CheckConfig{
		RPMLimit:  rpmLimit,
		RPMWindow: rpmWindow,
	})

	var (
		totalTxs, totalLocal, totalWasted, totalWaits int64
		http429s                                      int
		tpmSamples                                    []struct {
			ArrivedAt time.Time
			Tokens    int64
		}
	)
	for _, qc := range clients {
		s := qc.Stats()
		totalTxs += s.MySQLAcquireTxs
		totalLocal += s.LocalBatchHits
		totalWasted += s.WastedBatchTokens
		totalWaits += s.PauseWaits
	}
	for _, r := range ev.LLMRequests {
		if r.StatusCode == 429 {
			http429s++
		}
		if r.StatusCode == 200 {
			tpmSamples = append(tpmSamples, struct {
				ArrivedAt time.Time
				Tokens    int64
			}{ArrivedAt: r.ArrivedAt, Tokens: r.Tokens})
		}
	}

	maxTPM := quota.MeasureMaxSlidingTPM(tpmSamples, rpmWindow)
	tpmOverrun := 0.0
	if softTPMLimit > 0 && maxTPM > softTPMLimit {
		tpmOverrun = float64(maxTPM-softTPMLimit) / float64(softTPMLimit) * 100.0
	}

	// Utilization = actual succeeded calls / theoretical capacity over elapsed time.
	capacity := float64(rpmLimit) * (float64(elapsed) / float64(rpmWindow))
	if capacity < float64(rpmLimit) {
		capacity = float64(rpmLimit)
	}
	utilPct := float64(tasks*stepsPerTask) / capacity * 100.0
	if utilPct > 100 {
		utilPct = 100
	}

	return e4ArmResult{
		name:           name,
		i4Pass:         rep.ByID[verify.InvariantI4],
		allPass:        rep.Passed,
		completedTasks: completedTasks,
		maxRPM:         rep.Metrics.MaxSlidingWindowRPM,
		totalRequests:  len(ev.LLMRequests),
		http429Count:   http429s,
		duplicateCalls: rep.Metrics.DuplicateLLMCalls,
		elapsed:        elapsed,
		utilizationPct: utilPct,
		mysqlTxs:       totalTxs,
		localHits:      totalLocal,
		wastedTokens:   totalWasted,
		pauseWaits:     totalWaits,
		maxSlidingTPM:  maxTPM,
		tpmOverrunPct:  tpmOverrun,
		storeDeadlocks: st.Metrics().Deadlocks,
	}
}

func TestM4_E4_QuotaStormControlAndCentralizedVsBatchLease(t *testing.T) {
	const (
		workers      = 20
		tasks        = 20
		stepsPerTask = 3 // 60 LLM completions across 20 workers
		rpmLimit     = 20
		rpmWindow    = 1000 * time.Millisecond
	)

	// 1. Control group: 20 workers retrying 429 independently without global quota (bounded to 3s).
	// Demonstrates BOTH I4 sliding-window overrun AND metastable retry-storm livelock!
	ctrl := runE4Arm(t, "control_independent", quota.ModeDisabled, 1, workers, tasks, stepsPerTask, rpmLimit, rpmWindow, 3*time.Second, true)
	t.Logf("E4 CONTROL [%s]: I4_pass=%v completed=%d/%d max_rpm=%d/%d total_reqs=%d http429=%d dup_exec=%d elapsed=%s",
		ctrl.name, ctrl.i4Pass, ctrl.completedTasks, tasks, ctrl.maxRPM, rpmLimit, ctrl.totalRequests, ctrl.http429Count, ctrl.duplicateCalls, ctrl.elapsed.Round(time.Millisecond))
	if ctrl.i4Pass {
		t.Fatalf("expected E4 control group (no global quota) to VIOLATE I4, got max_rpm=%d <= %d", ctrl.maxRPM, rpmLimit)
	}
	if ctrl.http429Count == 0 {
		t.Fatalf("expected 429 retry storm in E4 control group, got 0")
	}

	// 2. Fixed arms: Centralized vs Batch Lease (B=2, B=5, B=10) with intermittent 429s.
	arms := []struct {
		name      string
		mode      quota.Mode
		batchSize int
	}{
		{"centralized", quota.ModeCentralized, 1},
		{"batch_B2", quota.ModeBatchLease, 2},
		{"batch_B5", quota.ModeBatchLease, 5},
		{"batch_B10", quota.ModeBatchLease, 10},
	}

	for _, a := range arms {
		res := runE4Arm(t, a.name, a.mode, a.batchSize, workers, tasks, stepsPerTask, rpmLimit, rpmWindow, 25*time.Second, true)
		t.Logf("E4 ARM [%-11s]: all_pass=%v I4_pass=%v completed=%2d/%d max_rpm=%2d/%d total_reqs=%2d http429=%d dup=%d elapsed=%-7s util=%5.1f%% mysql_txs=%3d local_hits=%2d wasted=%2d deadlocks=%d max_tpm=%d (overrun=%4.1f%%)",
			res.name, res.allPass, res.i4Pass, res.completedTasks, tasks, res.maxRPM, rpmLimit, res.totalRequests, res.http429Count,
			res.duplicateCalls, res.elapsed.Round(time.Millisecond), res.utilizationPct,
			res.mysqlTxs, res.localHits, res.wastedTokens, res.storeDeadlocks, res.maxSlidingTPM, res.tpmOverrunPct)
		if !res.allPass {
			t.Fatalf("E4 arm %s failed invariants (I4_pass=%v max_rpm=%d/%d completed=%d/%d)", res.name, res.i4Pass, res.maxRPM, rpmLimit, res.completedTasks, tasks)
		}
		if res.duplicateCalls != 0 {
			t.Fatalf("E4 arm %s unexpected duplicate executed calls: %d", res.name, res.duplicateCalls)
		}
	}
}

func TestM4_CircuitBreakerBlocksNewTaskAdmissionAndRecovers(t *testing.T) {
	ctx := context.Background()
	st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
	workRoot := filepath.Join(root, "work")

	if err := quota.ResetSchema(ctx, st.DB()); err != nil {
		t.Fatal(err)
	}
	if err := quota.InitBucket(ctx, quota.Config{
		DB: st.DB(), BucketID: "cb-llm", RPMLimit: 50, RPMWindow: time.Second,
	}); err != nil {
		t.Fatal(err)
	}

	var failUpstream atomic.Bool
	failUpstream.Store(true)
	llmSrv := verify.NewMockLLMServer(verify.MockLLMConfig{
		Rule: func(_ verify.MockLLMRequest) verify.MockLLMResponse {
			if failUpstream.Load() {
				return verify.MockLLMResponse{Fault: verify.LLMFault500}
			}
			return verify.MockLLMResponse{Content: "recovered", FinishReason: "stop"}
		},
	})
	defer llmSrv.Close()

	qc, err := quota.NewClient(quota.Config{
		DB:                  st.DB(),
		BucketID:            "cb-llm",
		Mode:                quota.ModeCentralized,
		RPMLimit:            50,
		RPMWindow:           time.Second,
		CircuitThreshold:    3,
		CircuitOpenDuration: 350 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Trip the circuit breaker with 3 consecutive upstream 500s.
	for i := 0; i < 3; i++ {
		if err := qc.ReportError(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Enqueue a pending task and verify worker refuses to claim while circuit is open!
	payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})
	if err := st.EnqueueTask(ctx, store.TaskInput{
		ID: "cb-task-1", Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	w, err := New(Config{
		WorkerID: "cb-worker",
		Store:    st,
		CAS:      casStore,
		Quota:    qc,
		WorkRoot: workRoot,
		Executor: StepExecutorFunc(func(sctx context.Context, sc StepContext) (StepOutcome, error) {
			reply, _, err := CallLLMWithIntent(sctx, IntentLLMConfig{
				Store: st, Quota: qc, Endpoint: llmSrv.ChatCompletionsURL(), Model: "mock-model",
			}, sc, []agent.Message{{Role: agent.RoleUser, Content: "hi"}}, nil)
			if err != nil {
				return StepOutcome{}, err
			}
			_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, "out.txt"), []byte(reply.Content), 0o644)
			return StepOutcome{StateJSON: `{"ok":true}`, Done: true}, nil
		}),
		LeaseTTL: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	claimed, err := w.RunOnce(ctx)
	if claimed || !errors.Is(err, quota.ErrCircuitOpen) {
		t.Fatalf("expected admission blocked with ErrCircuitOpen, got claimed=%v err=%v", claimed, err)
	}
	tr, err := st.GetTask(ctx, "cb-task-1")
	if err != nil || tr.State != verify.TaskPending || tr.Attempts != 0 {
		t.Fatalf("blocked task must remain untouched pending (attempts=0), got %+v err=%v", tr, err)
	}

	// Upstream recovers and circuit window elapses -> worker claims and completes task!
	failUpstream.Store(false)
	time.Sleep(400 * time.Millisecond)

	claimed, err = w.RunOnce(ctx)
	if !claimed || err != nil {
		t.Fatalf("expected recovery after circuit closes, got claimed=%v err=%v", claimed, err)
	}
	tr, err = st.GetTask(ctx, "cb-task-1")
	if err != nil || tr.State != verify.TaskSucceeded {
		t.Fatalf("expected cb-task-1 succeeded after recovery, got %+v err=%v", tr, err)
	}
	t.Logf("Circuit breaker PASS: blocked admission while open (trips=%d), auto-recovered after 400ms", qc.Stats().CircuitTrips)
}
