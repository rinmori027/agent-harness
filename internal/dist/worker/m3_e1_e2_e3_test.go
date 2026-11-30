package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/dist/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

func setupM3Env(t *testing.T, stCfg store.Config) (*store.Store, *cas.Store, string, string, string) {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	casDir := filepath.Join(root, "cas")

	st, err := store.Open(ctx, stCfg)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.ResetSchema(ctx); err != nil {
		t.Fatalf("ResetSchema: %v", err)
	}
	casStore, err := cas.NewStore(casDir)
	if err != nil {
		t.Fatalf("cas.NewStore: %v", err)
	}

	initDir := filepath.Join(root, "seed")
	if err := os.MkdirAll(initDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(initDir, "data.txt"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	initSnap, err := casStore.PutWorkspace(ctx, initDir)
	if err != nil {
		t.Fatal(err)
	}
	return st, casStore, root, casDir, initSnap
}

// ============================================================================
// E1 (Fixed): Real SIGSTOP / SIGCONT with default fencing + UNIQUE(task_id, seq)
// ============================================================================

func TestM3_E1_FencedBlocksZombieAndReclaimsOrphanSnapshot(t *testing.T) {
	ctx := context.Background()
	st, casStore, root, casDir, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
	workRoot := filepath.Join(root, "work")

	payloadBytes, _ := json.Marshal(TaskPayload{
		InitialSnapshotHash: initSnap,
		Spec:                json.RawMessage(`{"total_steps":3}`),
	})
	if err := st.EnqueueTask(ctx, store.TaskInput{
		ID:       "e1-fenced-task",
		Payload:  string(payloadBytes),
		Deadline: time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	stopMarker := filepath.Join(root, "w1-stopped")
	w2Step2Ready := filepath.Join(root, "w2-step2-committed")
	w2Release := filepath.Join(root, "w2-release")
	const leaseTTLMs = 1000

	// Worker 1 (default fencing ENABLED!) stops right before committing step 2.
	w1 := spawnWorkerProc(t,
		"M2_WORKER_ID=worker-1-zombie",
		"M2_CAS_DIR="+casDir,
		"M2_WORK_ROOT="+workRoot,
		"M2_DB_NAME=agent_harness_dist",
		fmt.Sprintf("M2_TTL_MS=%d", leaseTTLMs),
		"M2_STOP_BEFORE_COMMIT_SEQ=2",
		"M2_STOP_MARKER="+stopMarker,
		"M2_MAX_TASKS=1",
	)
	if err := w1.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if w1.Process != nil {
			_ = syscall.Kill(w1.Process.Pid, syscall.SIGCONT)
			_ = w1.Process.Kill()
		}
	}()

	waitForFile(t, stopMarker, 5*time.Second)
	faultAt := time.Now().UTC()

	// Start Worker 2 immediately so we also measure realistic I6 takeover latency!
	w2 := spawnWorkerProc(t,
		"M2_WORKER_ID=worker-2-takeover",
		"M2_CAS_DIR="+casDir,
		"M2_WORK_ROOT="+workRoot,
		"M2_DB_NAME=agent_harness_dist",
		fmt.Sprintf("M2_TTL_MS=%d", leaseTTLMs),
		"M2_PAUSE_AFTER_COMMIT_SEQ=2",
		"M2_PAUSE_READY_FILE="+w2Step2Ready,
		"M2_PAUSE_RELEASE_FILE="+w2Release,
		"M2_MAX_TASKS=1",
	)
	if err := w2.Start(); err != nil {
		t.Fatal(err)
	}
	waitForFile(t, w2Step2Ready, 5*time.Second)
	reclaimedAt := time.Now().UTC()

	// Wake Worker 1 while Worker 2 holds epoch 2 -> Worker 1 writes its orphan CAS
	// snapshot, then MySQL fencing MUST reject its CommitStep with ErrOwnershipLost!
	if err := syscall.Kill(w1.Process.Pid, syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	time.Sleep(350 * time.Millisecond)
	_ = os.WriteFile(w2Release, []byte("go"), 0o600)

	_ = w1.Wait()
	_ = w2.Wait()

	ev, err := st.ExportEvidence(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ev.KnownSnapshots, err = casStore.ListSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	ev.Takeovers = []verify.TakeoverRecord{
		{
			TaskID:      "e1-fenced-task",
			OldOwner:    "worker-1-zombie",
			NewOwner:    "worker-2-takeover",
			OldEpoch:    1,
			NewEpoch:    2,
			FaultAt:     faultAt,
			ReclaimedAt: reclaimedAt,
		},
	}

	// Verify restored final workspace matches committed step 3 snapshot (I2).
	latest, err := st.LoadLatestStep(ctx, "e1-fenced-task")
	if err != nil || latest == nil || latest.Seq != 3 {
		t.Fatalf("expected latest step seq=3, got %+v err=%v", latest, err)
	}
	verifyDir := filepath.Join(root, "verify-final")
	if err := casStore.RestoreToNewDir(ctx, latest.SnapshotHash, verifyDir); err != nil {
		t.Fatal(err)
	}
	restoredHash, err := cas.WorkspaceSnapshotHash(ctx, verifyDir)
	if err != nil {
		t.Fatal(err)
	}
	ev.WorkspaceChecks = []verify.WorkspaceCheckRecord{
		{
			TaskID:            "e1-fenced-task",
			CommittedSeq:      latest.Seq,
			CommittedHash:     latest.SnapshotHash,
			SnapshotExists:    casStore.HasSnapshot(latest.SnapshotHash),
			RestoredWorkspace: restoredHash,
		},
	}

	rep := verify.CheckInvariants(ev, verify.CheckConfig{
		LeaseTTL:          time.Duration(leaseTTLMs) * time.Millisecond,
		ClaimPollInterval: 50 * time.Millisecond,
		TakeoverSlack:     800 * time.Millisecond, // includes subprocess startup + step 2 execution
	})
	if !rep.Passed {
		t.Fatalf("E1 fenced expected all invariants PASS, violations=%+v", rep.Violations)
	}
	if len(ev.StepLogs) != 3 {
		t.Fatalf("expected strictly 3 committed steps, got %d: %+v", len(ev.StepLogs), ev.StepLogs)
	}
	if ev.StepLogs[0].Epoch != 1 || ev.StepLogs[1].Epoch != 2 || ev.StepLogs[2].Epoch != 2 {
		t.Fatalf("unexpected epoch sequence: %+v", ev.StepLogs)
	}

	// Verify CAS GC reclaims the zombie worker's harmless orphan snapshot (if written before cancel).
	liveSnaps := map[string]bool{initSnap: true}
	for _, s := range ev.StepLogs {
		liveSnaps[s.SnapshotHash] = true
	}
	gcStats, err := casStore.GC(liveSnaps)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("E1 fenced PASS: steps=%d takeover=%s gc=%+v",
		len(ev.StepLogs), reclaimedAt.Sub(faultAt).Round(time.Millisecond), gcStats)
}

// ============================================================================
// E2: Network Partition via Programmable Go TCP Proxy (Full Cut, One-Way Cut,
// Blackhole + DSN timeout control)
// ============================================================================

func splitHostPort(t *testing.T, addr string) (string, int) {
	t.Helper()
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		t.Fatal(err)
	}
	return h, port
}

func TestM3_E2_NetworkPartitionFullAndUnidirectionalCut(t *testing.T) {
	ctx := context.Background()

	// Control check: verify that without readTimeout, Blackhole hangs past 600ms,
	// whereas SPEC-compliant DSN (readTimeout=300ms) fails fast!
	t.Run("DSN_timeout_control_under_blackhole", func(t *testing.T) {
		proxy, err := verify.NewTCPFaultProxy("127.0.0.1:3306")
		if err != nil {
			t.Fatal(err)
		}
		defer proxy.Close()
		host, port := splitHostPort(t, proxy.Addr())

		// 1. SPEC-compliant DSN with ReadTimeout=300ms
		cfgGood := store.DefaultConfig("agent_harness_dist")
		cfgGood.Host = host
		cfgGood.Port = port
		cfgGood.Timeout = 500 * time.Millisecond
		cfgGood.ReadTimeout = 300 * time.Millisecond
		cfgGood.WriteTimeout = 300 * time.Millisecond
		sGood, err := store.Open(ctx, cfgGood)
		if err != nil {
			t.Fatal(err)
		}
		defer sGood.Close()

		proxy.Blackhole()
		start := time.Now()
		_, errGood := sGood.ServerNow(context.Background())
		goodDur := time.Since(start)
		if errGood == nil {
			t.Fatalf("expected i/o timeout under blackhole with ReadTimeout=300ms")
		}
		if goodDur > 1500*time.Millisecond {
			t.Fatalf("expected fast timeout (~300ms), took %s", goodDur)
		}

		// 2. Control: AllowMissingTimeouts (ReadTimeout=0) hangs until proxy closes!
		proxy.Restore()
		cfgBad := store.DefaultConfig("agent_harness_dist")
		cfgBad.Host = host
		cfgBad.Port = port
		cfgBad.Timeout = 0
		cfgBad.ReadTimeout = 0
		cfgBad.WriteTimeout = 0
		cfgBad.EnableTestSwitches = true
		cfgBad.TestSwitches.AllowMissingTimeouts = true
		sBad, err := store.Open(ctx, cfgBad)
		if err != nil {
			t.Fatal(err)
		}
		defer sBad.Close()

		proxy.Blackhole()
		badDone := make(chan error, 1)
		go func() {
			_, err := sBad.ServerNow(context.Background())
			badDone <- err
		}()
		select {
		case err := <-badDone:
			t.Fatalf("control without readTimeout unexpectedly returned early: %v", err)
		case <-time.After(600 * time.Millisecond):
			// Confirmed hung past 600ms without readTimeout! Release by closing proxy.
			proxy.DisconnectActive()
			<-badDone
		}
		t.Logf("E2 DSN timeout control verified: ReadTimeout=300ms failed in %s; ReadTimeout=0 hung >600ms until forced disconnect",
			goodDur.Round(time.Millisecond))
	})

	// E2a & E2b: Full Disconnect AND Unidirectional CutServerToClient (blackhole)
	for _, mode := range []string{"full_disconnect", "unidirectional_cut_s2c"} {
		t.Run(mode, func(t *testing.T) {
			stDirect, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
			workRoot := filepath.Join(root, "work")

			proxy, err := verify.NewTCPFaultProxy("127.0.0.1:3306")
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()
			pHost, pPort := splitHostPort(t, proxy.Addr())

			cfgProxied := store.DefaultConfig("agent_harness_dist")
			cfgProxied.Host = pHost
			cfgProxied.Port = pPort
			cfgProxied.Timeout = 400 * time.Millisecond
			cfgProxied.ReadTimeout = 400 * time.Millisecond
			cfgProxied.WriteTimeout = 400 * time.Millisecond
			stProxied, err := store.Open(ctx, cfgProxied)
			if err != nil {
				t.Fatal(err)
			}
			defer stProxied.Close()

			payloadBytes, _ := json.Marshal(TaskPayload{
				InitialSnapshotHash: initSnap,
				Spec:                json.RawMessage(`{"total_steps":3}`),
			})
			taskID := "e2-" + mode
			if err := stDirect.EnqueueTask(ctx, store.TaskInput{
				ID:       taskID,
				Payload:  string(payloadBytes),
				Deadline: time.Now().UTC().Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}

			const leaseTTL = 800 * time.Millisecond
			const pollInterval = 50 * time.Millisecond

			var (
				faultMu    sync.Mutex
				faultAt    time.Time
				faultFired atomic.Bool
				reclaimed  time.Time
				w1Err      error
			)

			// Worker 1 talks to MySQL through TCPFaultProxy.
			w1, err := New(Config{
				WorkerID:     "w1-partitioned",
				Store:        stProxied,
				CAS:          casStore,
				WorkRoot:     workRoot,
				Executor:     makeStepExecutor(),
				LeaseTTL:     leaseTTL,
				PollInterval: pollInterval,
				BeforeStepCommit: func(_ string, _ int64, seq int) {
					if seq == 2 && faultFired.CompareAndSwap(false, true) {
						faultMu.Lock()
						faultAt = time.Now().UTC()
						faultMu.Unlock()
						if mode == "full_disconnect" {
							proxy.FullDisconnect()
						} else {
							// One-way disconnect: client->MySQL flows, MySQL->client ACKs blackholed!
							proxy.CutServerToClient(true)
						}
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			// Worker 2 talks directly to MySQL (unpartitioned survivor).
			w2, err := New(Config{
				WorkerID:     "w2-survivor",
				Store:        stDirect,
				CAS:          casStore,
				WorkRoot:     workRoot,
				Executor:     makeStepExecutor(),
				LeaseTTL:     leaseTTL,
				PollInterval: pollInterval,
				OnClaimed: func(c *store.ClaimedTask) {
					if c.WasExpiredLease {
						faultMu.Lock()
						reclaimed = time.Now().UTC()
						faultMu.Unlock()
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, w1Err = w1.RunOnce(ctx)
			}()

			// Wait until fault has been injected on Worker 1 before starting Worker 2.
			deadline := time.Now().Add(5 * time.Second)
			for !faultFired.Load() && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if !faultFired.Load() {
				t.Fatalf("fault was never triggered on Worker 1")
			}

			w2Ctx, cancelW2 := context.WithTimeout(ctx, 5*time.Second)
			defer cancelW2()
			for {
				claimed, err := w2.RunOnce(w2Ctx)
				if err != nil {
					t.Fatalf("w2 RunOnce failed: %v", err)
				}
				if claimed {
					break
				}
				time.Sleep(pollInterval)
			}

			// Restore network and wait for Worker 1 to exit cleanly; also test a
			// late stale-epoch CommitStep from Worker 1 after Restore -> MUST fail!
			proxy.Restore()
			wg.Wait()
			if _, err := stProxied.CommitStep(ctx, store.CommitStepInput{
				TaskID: taskID, Seq: 2, Epoch: 1, SnapshotHash: initSnap, PrevHash: "", StateJSON: "{}",
			}); !errors.Is(err, store.ErrOwnershipLost) {
				t.Fatalf("expected late commit after network heal to fail with ErrOwnershipLost, got %v", err)
			}

			ev, err := stDirect.ExportEvidence(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ev.KnownSnapshots, _ = casStore.ListSnapshots()
			faultMu.Lock()
			fAt, rAt := faultAt, reclaimed
			faultMu.Unlock()
			ev.Takeovers = []verify.TakeoverRecord{
				{TaskID: taskID, OldOwner: "w1-partitioned", NewOwner: "w2-survivor", OldEpoch: 1, NewEpoch: 2, FaultAt: fAt, ReclaimedAt: rAt},
			}
			rep := verify.CheckInvariants(ev, verify.CheckConfig{
				LeaseTTL:          leaseTTL,
				ClaimPollInterval: pollInterval,
				TakeoverSlack:     400 * time.Millisecond,
			})
			if !rep.Passed {
				t.Fatalf("E2 %s invariant check failed: %+v", mode, rep.Violations)
			}
			t.Logf("E2 %s PASS: w1_err=%v takeover_latency=%s steps=%d deadlocks=%d",
				mode, w1Err, rAt.Sub(fAt).Round(time.Millisecond), len(ev.StepLogs), stDirect.Metrics().Deadlocks)
		})
	}
}

// ============================================================================
// E3: Commit-Point Crashes + D5 LLM & Mock PR Reconciliation (Controls & Fixes)
// ============================================================================

func TestM3_E3_CommitPointCrashesAndD5Reconciliation(t *testing.T) {
	ctx := context.Background()

	// E3-1 Control: WriteLogBeforeSnapshot -> crash between CommitStep and PutWorkspace -> I2 FAILS!
	t.Run("E3_control_write_log_before_snapshot_violates_I2", func(t *testing.T) {
		st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
		workRoot := filepath.Join(root, "work")
		payloadBytes, _ := json.Marshal(TaskPayload{
			InitialSnapshotHash: initSnap,
			Spec:                json.RawMessage(`{"total_steps":2}`),
		})
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID: "e3-log-first", Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}

		// Cancel context right after CommitStep and BEFORE PutWorkspace (simulating crash).
		runCtx, cancelRun := context.WithCancel(ctx)
		w, err := New(Config{
			WorkerID:               "w-bad-order",
			Store:                  st,
			CAS:                    casStore,
			WorkRoot:               workRoot,
			Executor:               makeStepExecutor(),
			LeaseTTL:               time.Second,
			EnableTestSwitches:     true,
			WriteLogBeforeSnapshot: true,
			AfterLogBeforeSnapshot: func(_ string, _ int64, seq int, _ string) {
				if seq == 2 {
					cancelRun()
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.RunOnce(runCtx)

		ev, err := st.ExportEvidence(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ev.KnownSnapshots, _ = casStore.ListSnapshots()
		rep := verify.CheckInvariants(ev, verify.CheckConfig{})
		if rep.ByID[verify.InvariantI2] {
			t.Fatalf("expected WriteLogBeforeSnapshot crash to VIOLATE I2, but I2 passed!")
		}
		t.Logf("E3 control reproduced I2 violation: %+v", rep.Violations)
	})

	// E3-2 Fixed: Crash right AFTER PutWorkspace and BEFORE CommitStep -> takeover recovers cleanly!
	t.Run("E3_fixed_crash_after_snapshot_before_log_passes_I2_and_GC", func(t *testing.T) {
		st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
		workRoot := filepath.Join(root, "work")
		payloadBytes, _ := json.Marshal(TaskPayload{
			InitialSnapshotHash: initSnap,
			Spec:                json.RawMessage(`{"total_steps":3}`),
		})
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID: "e3-snap-first", Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}

		runCtx, cancelRun := context.WithCancel(ctx)
		var orphanHash string
		w1, err := New(Config{
			WorkerID: "w1-crash",
			Store:    st,
			CAS:      casStore,
			WorkRoot: workRoot,
			Executor: makeStepExecutor(),
			LeaseTTL: 300 * time.Millisecond,
			AfterSnapshotBeforeLog: func(_ string, _ int64, seq int, snapHash string) {
				if seq == 2 {
					orphanHash = snapHash
					cancelRun()
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w1.RunOnce(runCtx)
		if orphanHash == "" || !casStore.HasSnapshot(orphanHash) {
			t.Fatalf("expected orphan snapshot %q persisted before crash", orphanHash)
		}

		// Let lease expire, then Worker 2 takes over cleanly.
		time.Sleep(400 * time.Millisecond)
		w2, err := New(Config{
			WorkerID: "w2-recover",
			Store:    st,
			CAS:      casStore,
			WorkRoot: workRoot,
			Executor: makeStepExecutor(),
			LeaseTTL: 2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w2.RunOnce(ctx); err != nil {
			t.Fatalf("w2 recovery failed: %v", err)
		}

		ev, err := st.ExportEvidence(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ev.KnownSnapshots, _ = casStore.ListSnapshots()
		rep := verify.CheckInvariants(ev, verify.CheckConfig{})
		if !rep.Passed {
			t.Fatalf("expected E3 snap-first recovery to pass all invariants, violations=%+v", rep.Violations)
		}
		// GC reclaims w1's uncommitted orphan snapshot (epoch-1 step-2 file differs from epoch-2 step-2 file).
		live := map[string]bool{initSnap: true}
		for _, s := range ev.StepLogs {
			live[s.SnapshotHash] = true
		}
		gcStats, err := casStore.GC(live)
		if err != nil || gcStats.DeletedSnapshots < 1 {
			t.Fatalf("expected GC to reclaim orphan snapshot %s, stats=%+v err=%v", orphanHash[:12], gcStats, err)
		}
	})

	// E3-3 Fixed: LLM crash window (drop_after_process => at-most-1 duplicate) AND
	// crash after CompleteIntent before CommitStep (0 duplicates — cached reply reused!).
	t.Run("E3_LLM_intent_reconciliation_crash_window_and_cached_completed", func(t *testing.T) {
		st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
		workRoot := filepath.Join(root, "work")

		llmSrv := verify.NewMockLLMServer(verify.MockLLMConfig{
			Rule: func(req verify.MockLLMRequest) verify.MockLLMResponse {
				// Step 1 call #1 drops TCP AFTER processing (crash window!).
				if req.StepSeq == 1 && req.RequestSeq == 1 {
					return verify.MockLLMResponse{Fault: verify.LLMFaultDropAfter, PromptTokens: 20, CompletionTokens: 10}
				}
				return verify.MockLLMResponse{
					Content:          fmt.Sprintf("reply-seq-%d", req.StepSeq),
					FinishReason:     "stop",
					PromptTokens:     20,
					CompletionTokens: 10,
				}
			},
		})
		defer llmSrv.Close()

		payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID: "e3-llm-task", Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}

		makeLLMExec := func(cancelAfterStep2Intent context.CancelFunc) StepExecutor {
			return StepExecutorFunc(func(sctx context.Context, sc StepContext) (StepOutcome, error) {
				reply, _, err := CallLLMWithIntent(sctx, IntentLLMConfig{
					Store:    st,
					Endpoint: llmSrv.ChatCompletionsURL(),
					Model:    "mock-model",
				}, sc, []agent.Message{{Role: agent.RoleUser, Content: fmt.Sprintf("step %d", sc.Seq)}}, nil)
				if err != nil {
					return StepOutcome{}, err
				}
				// On step 2 for worker 2, simulate crash AFTER CompleteIntent and BEFORE CommitStep!
				if sc.Seq == 2 && cancelAfterStep2Intent != nil {
					cancelAfterStep2Intent()
					return StepOutcome{}, context.Canceled
				}
				_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, fmt.Sprintf("llm-%d.txt", sc.Seq)), []byte(reply.Content), 0o644)
				return StepOutcome{StateJSON: fmt.Sprintf(`{"reply":%q}`, reply.Content), Done: sc.Seq >= 2}, nil
			})
		}

		// Worker 1 (epoch 1): Step 1 hits drop_after_process -> fails with ErrModelTransport -> lease expires.
		w1, _ := New(Config{
			WorkerID: "w1-llm", Store: st, CAS: casStore, WorkRoot: workRoot,
			Executor: makeLLMExec(nil), LeaseTTL: 250 * time.Millisecond,
		})
		_, _ = w1.RunOnce(ctx)
		time.Sleep(320 * time.Millisecond)

		// Worker 2 (epoch 2): Reuses Step 1 pending intent (1 allowed duplicate), commits Step 1,
		// executes & COMPLETES Step 2 intent, then crashes BEFORE committing Step 2!
		w2Ctx, cancelW2 := context.WithCancel(ctx)
		w2, _ := New(Config{
			WorkerID: "w2-llm", Store: st, CAS: casStore, WorkRoot: workRoot,
			Executor: makeLLMExec(cancelW2), LeaseTTL: 250 * time.Millisecond,
		})
		_, _ = w2.RunOnce(w2Ctx)
		time.Sleep(320 * time.Millisecond)

		// Worker 3 (epoch 3): Resumes from Step 1, sees Step 2 intent ALREADY COMPLETED ->
		// MUST NOT call Mock LLM for Step 2 again (0 duplicates for completed intent)!
		w3, _ := New(Config{
			WorkerID: "w3-llm", Store: st, CAS: casStore, WorkRoot: workRoot,
			Executor: makeLLMExec(nil), LeaseTTL: 2 * time.Second,
		})
		if _, err := w3.RunOnce(ctx); err != nil {
			t.Fatalf("w3 failed: %v", err)
		}

		ev, err := st.ExportEvidence(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ev.KnownSnapshots, _ = casStore.ListSnapshots()
		ev.LLMRequests = llmSrv.Requests()

		rep := verify.CheckInvariants(ev, verify.CheckConfig{RPMLimit: 100})
		if !rep.Passed {
			t.Fatalf("E3 LLM reconciliation failed invariants: %+v", rep.Violations)
		}
		// Exactly 3 total LLM requests: 2 for step 1 (1 dropped + 1 retry) + 1 for step 2 (cached on epoch 3!).
		if len(ev.LLMRequests) != 3 || rep.Metrics.DuplicateLLMCalls != 1 {
			t.Fatalf("expected 3 total LLM calls (1 duplicate on step 1 crash window, 0 on step 2 completed intent), got total=%d dup=%d reqs=%+v",
				len(ev.LLMRequests), rep.Metrics.DuplicateLLMCalls, ev.LLMRequests)
		}
		if len(ev.Intents) != 2 {
			t.Fatalf("expected strictly 2 unique intent rows (reused across takeovers), got %d", len(ev.Intents))
		}
		t.Logf("E3 LLM reconciliation PASS: intents=%d total_calls=%d duplicates=%d (all mapped to pending crash-window intent)",
			len(ev.Intents), len(ev.LLMRequests), rep.Metrics.DuplicateLLMCalls)
	})

	// E3-4: Mock External PR D5 Reconciliation — Control (naive single query -> I3 FAIL)
	// vs Fixed A (IdempotentCreate -> I3 PASS) vs Fixed B (WaitVisibility -> I3 PASS)
	// + Fault crash_before_process.
	type prCase struct {
		name         string
		mode         PRReconcileMode
		fault        verify.PRFaultMode
		visDelay     time.Duration
		visBound     time.Duration
		expectI3Pass bool
		wantPRCount  int
	}
	prCases := []prCase{
		{
			name:         "control_naive_single_query_under_delayed_visibility_fails_I3",
			mode:         PRReconcileNaiveSingleQuery,
			fault:        verify.PRFaultDropAfterProcess,
			visDelay:     180 * time.Millisecond,
			expectI3Pass: false,
			wantPRCount:  2,
		},
		{
			name:         "fixed_idempotent_create_under_drop_and_delayed_visibility_passes_I3",
			mode:         PRReconcileIdempotentCreate,
			fault:        verify.PRFaultDropAfterProcess,
			visDelay:     180 * time.Millisecond,
			expectI3Pass: true,
			wantPRCount:  1,
		},
		{
			name:         "fixed_wait_visibility_under_drop_and_delayed_visibility_passes_I3",
			mode:         PRReconcileWaitVisibility,
			fault:        verify.PRFaultDropAfterProcess,
			visDelay:     150 * time.Millisecond,
			visBound:     240 * time.Millisecond,
			expectI3Pass: true,
			wantPRCount:  1,
		},
		{
			name:         "fixed_crash_before_process_creates_single_PR_on_takeover",
			mode:         PRReconcileIdempotentCreate,
			fault:        verify.PRFaultCrashBeforeProcess,
			visDelay:     0,
			expectI3Pass: true,
			wantPRCount:  1,
		},
	}

	for _, tc := range prCases {
		t.Run("E3_PR_"+tc.name, func(t *testing.T) {
			st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
			workRoot := filepath.Join(root, "work")

			prSrv := verify.NewMockPRServer(verify.MockPRConfig{
				DefaultVisibilityDelay: tc.visDelay,
				FaultRule: func(attempt int64, _ verify.PRCreateRequest) verify.MockPRFaultDecision {
					if attempt == 1 {
						return verify.MockPRFaultDecision{Fault: tc.fault, VisibilityDelay: tc.visDelay}
					}
					return verify.MockPRFaultDecision{VisibilityDelay: tc.visDelay}
				},
			})
			defer prSrv.Close()
			prClient := &verify.MockPRClient{BaseURL: prSrv.URL()}

			taskID := "e3-pr-" + strings.ReplaceAll(tc.name[:16], "_", "-")
			payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})
			if err := st.EnqueueTask(ctx, store.TaskInput{
				ID: taskID, Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}

			prExec := StepExecutorFunc(func(sctx context.Context, sc StepContext) (StepOutcome, error) {
				pr, _, err := SubmitPRWithIntent(sctx, IntentPRConfig{
					Store:              st,
					PRClient:           prClient,
					Mode:               tc.mode,
					VisibilityBound:    tc.visBound,
					EnableTestSwitches: tc.mode == PRReconcileNaiveSingleQuery,
				}, sc, "Migrate package")
				if err != nil {
					return StepOutcome{}, err
				}
				_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, "pr.txt"), []byte(pr.ID), 0o644)
				return StepOutcome{StateJSON: fmt.Sprintf(`{"pr_id":%q,"branch":%q}`, pr.ID, pr.Branch), Done: true}, nil
			})

			// Worker 1 hits attempt 1 injected fault -> fails -> lease expires quickly.
			w1, _ := New(Config{
				WorkerID: "w1-pr", Store: st, CAS: casStore, WorkRoot: workRoot,
				Executor: prExec, LeaseTTL: 50 * time.Millisecond,
			})
			_, _ = w1.RunOnce(ctx)
			// Takeover happens BEFORE VisibilityDelay (180ms) expires!
			time.Sleep(70 * time.Millisecond)

			// Worker 2 takes over at epoch 2 during the hidden visibility window.
			w2, _ := New(Config{
				WorkerID: "w2-pr", Store: st, CAS: casStore, WorkRoot: workRoot,
				Executor: prExec, LeaseTTL: 3 * time.Second,
			})
			if _, err := w2.RunOnce(ctx); err != nil {
				t.Fatalf("w2 PR reconciliation failed: %v", err)
			}

			ev, err := st.ExportEvidence(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ev.KnownSnapshots, _ = casStore.ListSnapshots()
			ev.PRCreates = prSrv.CreateAttempts()
			ev.PRRecords = prSrv.PRs()

			rep := verify.CheckInvariants(ev, verify.CheckConfig{})
			if len(ev.PRRecords) != tc.wantPRCount {
				t.Fatalf("expected %d PR records, got %d (%+v)", tc.wantPRCount, len(ev.PRRecords), ev.PRRecords)
			}
			if rep.ByID[verify.InvariantI3] != tc.expectI3Pass {
				t.Fatalf("expected I3=%v, got %v (violations=%+v)", tc.expectI3Pass, rep.ByID[verify.InvariantI3], rep.Violations)
			}
			if tc.expectI3Pass && !rep.Passed {
				t.Fatalf("expected full PASS, violations=%+v", rep.Violations)
			}
			t.Logf("E3 PR [%s]: prs=%d attempts=%d queries=%d I3_pass=%v",
				tc.name, len(ev.PRRecords), len(ev.PRCreates), len(prSrv.Queries()), rep.ByID[verify.InvariantI3])
		})
	}
}
