package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/cas"
	"github.com/secacy/agent-harness/internal/dist/quota"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

// ============================================================================
// E5: Long Tool Call vs Hung Main Loop — D4 (a) vs (b) vs (c) + Clock Drift D2
// ============================================================================

func TestM5_E5_HeartbeatModesComparison(t *testing.T) {
	ctx := context.Background()

	// Scenario E5-1: Healthy long tool call (1050ms = 3 × LeaseTTL=350ms) with
	// periodic progress reporting (simulating 10-minute compile emitting output).
	t.Run("E5_long_healthy_tool_3_modes", func(t *testing.T) {
		const (
			leaseTTL        = 350 * time.Millisecond
			renewInterval   = 110 * time.Millisecond
			progressTimeout = 350 * time.Millisecond
			stepToolTimeout = 2500 * time.Millisecond
			pollInterval    = 40 * time.Millisecond
			longToolDur     = 1050 * time.Millisecond
		)

		modes := []struct {
			name              string
			mode              HeartbeatMode
			expectFalseTakeov bool
		}{
			{"D4a_unconditional", HeartbeatUnconditional, false},
			{"D4b_between_steps", HeartbeatBetweenStepsOnly, true},
			{"D4c_progress_gated", HeartbeatProgressGated, false},
		}

		for _, tc := range modes {
			t.Run(tc.name, func(t *testing.T) {
				st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
				workRoot := filepath.Join(root, "work")

				payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})
				taskID := "e5-long-" + tc.name
				if err := st.EnqueueTask(ctx, store.TaskInput{
					ID: taskID, Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
				}); err != nil {
					t.Fatal(err)
				}

				var takeovers atomic.Int64
				longToolExec := StepExecutorFunc(func(sctx context.Context, sc StepContext) (StepOutcome, error) {
					// Step 2 runs a healthy long compile for 1050ms (> 3x LeaseTTL), reporting progress every 80ms.
					if sc.Seq == 2 && sc.Epoch == 1 {
						deadline := time.Now().Add(longToolDur)
						for time.Now().Before(deadline) {
							sc.ReportActive()
							timer := time.NewTimer(80 * time.Millisecond)
							select {
							case <-timer.C:
							case <-sctx.Done():
								timer.Stop()
								return StepOutcome{}, sctx.Err()
							}
						}
					}
					_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, fmt.Sprintf("step-%d.txt", sc.Seq)), []byte("ok"), 0o644)
					return StepOutcome{StateJSON: fmt.Sprintf(`{"seq":%d}`, sc.Seq), Done: sc.Seq >= 2}, nil
				})

				runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()

				var wg sync.WaitGroup
				for i := 1; i <= 2; i++ {
					wg.Add(1)
					wid := fmt.Sprintf("w%d", i)
					go func() {
						defer wg.Done()
						w, _ := New(Config{
							WorkerID:        wid,
							Store:           st,
							CAS:             casStore,
							WorkRoot:        workRoot,
							Executor:        longToolExec,
							LeaseTTL:        leaseTTL,
							RenewInterval:   renewInterval,
							PollInterval:    pollInterval,
							ProgressTimeout: progressTimeout,
							StepToolTimeout: stepToolTimeout,
							HeartbeatMode:   tc.mode,
							OnClaimed: func(c *store.ClaimedTask) {
								if c.WasExpiredLease {
									takeovers.Add(1)
								}
							},
						})
						for runCtx.Err() == nil {
							tr, err := st.GetTask(runCtx, taskID)
							if err == nil && tr.State.IsTerminal() {
								return
							}
							_, _ = w.RunOnce(runCtx)
							time.Sleep(pollInterval)
						}
					}()
				}
				start := time.Now()
				wg.Wait()
				elapsed := time.Since(start)

				tr, err := st.GetTask(ctx, taskID)
				if err != nil {
					t.Fatal(err)
				}
				ev, err := st.ExportEvidence(ctx)
				if err != nil {
					t.Fatal(err)
				}
				ev.KnownSnapshots, _ = casStore.ListSnapshots()
				rep := verify.CheckInvariants(ev, verify.CheckConfig{})
				if !rep.Passed {
					t.Fatalf("[%s] invariants failed: %+v", tc.name, rep.Violations)
				}

				gotTakeovers := takeovers.Load()
				t.Logf("E5-1 LONG TOOL [%-18s]: false_takeovers=%d final_epoch=%d owner_lost=%d elapsed=%s I1_I5_pass=%v",
					tc.name, gotTakeovers, tr.Epoch, tr.OwnerLostCount, elapsed.Round(time.Millisecond), rep.Passed)
				if tc.expectFalseTakeov && gotTakeovers == 0 {
					t.Fatalf("[%s] expected false takeover during long tool call, got 0", tc.name)
				}
				if !tc.expectFalseTakeov && gotTakeovers > 0 {
					t.Fatalf("[%s] expected 0 false takeovers during healthy long tool call, got %d", tc.name, gotTakeovers)
				}
			})
		}
	})

	// Scenario E5-2: Main loop hung / deadlocked (no progress reported!).
	t.Run("E5_hung_main_loop_3_modes", func(t *testing.T) {
		const (
			leaseTTL        = 350 * time.Millisecond
			renewInterval   = 110 * time.Millisecond
			progressTimeout = 280 * time.Millisecond
			pollInterval    = 40 * time.Millisecond
			observeWindow   = 1500 * time.Millisecond // > 4 × LeaseTTL
		)

		modes := []struct {
			name           string
			mode           HeartbeatMode
			expectTakeover bool
		}{
			{"D4a_unconditional", HeartbeatUnconditional, false}, // zombie holder -> I6 FAIL!
			{"D4b_between_steps", HeartbeatBetweenStepsOnly, true},
			{"D4c_progress_gated", HeartbeatProgressGated, true},
		}

		for _, tc := range modes {
			t.Run(tc.name, func(t *testing.T) {
				st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
				workRoot := filepath.Join(root, "work")

				payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})
				taskID := "e5-hung-" + tc.name
				if err := st.EnqueueTask(ctx, store.TaskInput{
					ID: taskID, Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
				}); err != nil {
					t.Fatal(err)
				}

				var (
					mu        sync.Mutex
					hangAt    time.Time
					reclaimed time.Time
					hungReady atomic.Bool
				)

				hungExec := StepExecutorFunc(func(sctx context.Context, sc StepContext) (StepOutcome, error) {
					if sc.Seq == 2 && sc.WorkerID == "w1-hung" {
						// Main loop silently deadlocks here (stops calling ReportActive!).
						mu.Lock()
						hangAt = time.Now().UTC()
						mu.Unlock()
						hungReady.Store(true)
						<-sctx.Done()
						return StepOutcome{}, sctx.Err()
					}
					_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, fmt.Sprintf("step-%d.txt", sc.Seq)), []byte("ok"), 0o644)
					return StepOutcome{StateJSON: fmt.Sprintf(`{"seq":%d}`, sc.Seq), Done: sc.Seq >= 2}, nil
				})

				runCtx, cancel := context.WithTimeout(ctx, observeWindow+500*time.Millisecond)
				defer cancel()

				var wg sync.WaitGroup
				// Start w1 (will hang on step 2).
				wg.Add(1)
				go func() {
					defer wg.Done()
					w1, _ := New(Config{
						WorkerID:        "w1-hung",
						Store:           st,
						CAS:             casStore,
						WorkRoot:        workRoot,
						Executor:        hungExec,
						LeaseTTL:        leaseTTL,
						RenewInterval:   renewInterval,
						PollInterval:    pollInterval,
						ProgressTimeout: progressTimeout,
						HeartbeatMode:   tc.mode,
					})
					_, _ = w1.RunOnce(runCtx)
				}()

				// Wait until w1 enters the hung state on step 2.
				waitDeadline := time.Now().Add(2 * time.Second)
				for !hungReady.Load() && time.Now().Before(waitDeadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if !hungReady.Load() {
					t.Fatalf("[%s] w1 never reached hang point", tc.name)
				}

				// Start w2 to attempt takeover within observeWindow.
				w2Ctx, cancelW2 := context.WithTimeout(runCtx, observeWindow)
				defer cancelW2()
				w2, _ := New(Config{
					WorkerID:        "w2-rescuer",
					Store:           st,
					CAS:             casStore,
					WorkRoot:        workRoot,
					Executor:        hungExec,
					LeaseTTL:        leaseTTL,
					RenewInterval:   renewInterval,
					PollInterval:    pollInterval,
					ProgressTimeout: progressTimeout,
					HeartbeatMode:   tc.mode,
					OnClaimed: func(c *store.ClaimedTask) {
						if c.WasExpiredLease {
							mu.Lock()
							reclaimed = time.Now().UTC()
							mu.Unlock()
						}
					},
				})
				takenOver := false
				for w2Ctx.Err() == nil {
					claimed, err := w2.RunOnce(w2Ctx)
					if err == nil && claimed {
						takenOver = true
						break
					}
					time.Sleep(pollInterval)
				}
				cancel()
				wg.Wait()

				mu.Lock()
				hAt, rAt := hangAt, reclaimed
				mu.Unlock()

				if tc.expectTakeover {
					if !takenOver {
						t.Fatalf("[%s] expected takeover of hung worker, but w2 never reclaimed within %s", tc.name, observeWindow)
					}
					ev, _ := st.ExportEvidence(ctx)
					ev.KnownSnapshots, _ = casStore.ListSnapshots()
					ev.Takeovers = []verify.TakeoverRecord{
						{TaskID: taskID, OldOwner: "w1-hung", NewOwner: "w2-rescuer", OldEpoch: 1, NewEpoch: 2, FaultAt: hAt, ReclaimedAt: rAt},
					}
					// For D4(c), effective fault detection = ProgressTimeout + LeaseTTL + PollInterval.
					slack := progressTimeout + 250*time.Millisecond
					rep := verify.CheckInvariants(ev, verify.CheckConfig{
						LeaseTTL:          leaseTTL,
						ClaimPollInterval: pollInterval,
						TakeoverSlack:     slack,
					})
					if !rep.Passed {
						t.Fatalf("[%s] invariants failed after takeover: %+v", tc.name, rep.Violations)
					}
					t.Logf("E5-2 HUNG LOOP [%-18s]: taken_over=true takeover_latency=%s I6_pass=true",
						tc.name, rAt.Sub(hAt).Round(time.Millisecond))
				} else {
					if takenOver {
						t.Fatalf("[%s] expected zombie holder (no takeover under unconditional heartbeat), but was taken over!", tc.name)
					}
					tr, _ := st.GetTask(ctx, taskID)
					t.Logf("E5-2 HUNG LOOP [%-18s]: taken_over=false (ZOMBIE HOLDER reproduced! state=%s owner=%s epoch=%d after %s => I6 FAIL)",
						tc.name, tr.State, tr.Owner, tr.Epoch, observeWindow)
				}
			})
		}
	})

	// Scenario E5-3: Worker Clock Drift (+10s / -10s offsets) — verifies D2 (MySQL NOW(6) authoritative).
	t.Run("E5_clock_drift_D2_uses_mysql_clock", func(t *testing.T) {
		st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
		workRoot := filepath.Join(root, "work")
		payloadBytes, _ := json.Marshal(TaskPayload{
			InitialSnapshotHash: initSnap,
			Spec:                json.RawMessage(`{"total_steps":3,"step_delay_ms":150}`),
		})
		for i := 1; i <= 4; i++ {
			if err := st.EnqueueTask(ctx, store.TaskInput{
				ID: fmt.Sprintf("drift-t%d", i), Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
		}

		var falseTakeovers atomic.Int64
		offsets := []time.Duration{+10 * time.Second, -10 * time.Second}
		var wg sync.WaitGroup
		for i, off := range offsets {
			wg.Add(1)
			idx, offset := i, off
			go func() {
				defer wg.Done()
				w, _ := New(Config{
					WorkerID:        fmt.Sprintf("drift-w%d", idx+1),
					Store:           st,
					CAS:             casStore,
					WorkRoot:        workRoot,
					Executor:        makeStepExecutor(),
					LeaseTTL:        400 * time.Millisecond,
					RenewInterval:   120 * time.Millisecond,
					ProgressTimeout: 600 * time.Millisecond,
					Clock:           verify.NewOffsetClock(offset),
					OnClaimed: func(c *store.ClaimedTask) {
						if c.WasExpiredLease {
							falseTakeovers.Add(1)
						}
					},
				})
				for {
					claimed, err := w.RunOnce(ctx)
					if err != nil || !claimed {
						return
					}
				}
			}()
		}
		wg.Wait()

		ev, _ := st.ExportEvidence(ctx)
		ev.KnownSnapshots, _ = casStore.ListSnapshots()
		rep := verify.CheckInvariants(ev, verify.CheckConfig{})
		if !rep.Passed || falseTakeovers.Load() != 0 {
			t.Fatalf("clock drift test failed: passed=%v false_takeovers=%d violations=%+v",
				rep.Passed, falseTakeovers.Load(), rep.Violations)
		}
		t.Logf("E5-3 CLOCK DRIFT (+/-10s) PASS: tasks=%d steps=%d false_takeovers=0", rep.Metrics.TaskCount, rep.Metrics.StepCount)
	})
}

// ============================================================================
// E6: Poison Task Quarantine (Real Subprocess SIGKILL) vs Normal Failure
// ============================================================================

// Subprocess entrypoint for E6: crashes via SIGKILL whenever executing step 3
// of "poison-task"; returns clean TaskFailed for "normal-fail-task" at step 2.
func TestM5PoisonWorkerSubprocess(t *testing.T) {
	workerID := os.Getenv("M5_WORKER_ID")
	if workerID == "" {
		return
	}
	casDir := os.Getenv("M5_CAS_DIR")
	workRoot := os.Getenv("M5_WORK_ROOT")
	disableQuarantine := os.Getenv("M5_DISABLE_QUARANTINE") == "1"
	ttlMs, _ := strconv.Atoi(os.Getenv("M5_TTL_MS"))
	if ttlMs <= 0 {
		ttlMs = 250
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cfg := store.DefaultConfig("agent_harness_dist")
	if disableQuarantine {
		cfg.EnableTestSwitches = true
		cfg.TestSwitches.DisableOwnerLostQuarantine = true
	}
	st, err := store.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()
	casStore, err := cas.NewStore(casDir)
	if err != nil {
		t.Fatalf("cas: %v", err)
	}

	execFn := StepExecutorFunc(func(_ context.Context, sc StepContext) (StepOutcome, error) {
		if sc.TaskID == "poison-task" && sc.Seq == 3 {
			// Real OS process crash on step 3!
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		}
		if sc.TaskID == "normal-fail-task" && sc.Seq == 2 {
			// Normal model/budget failure (MUST go to `failed`, NOT increment owner_lost_count).
			return StepOutcome{TaskFailed: true, FailReason: "model failed to fix tests"}, nil
		}
		time.Sleep(25 * time.Millisecond)
		_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, fmt.Sprintf("step-%d.txt", sc.Seq)), []byte("ok"), 0o644)
		return StepOutcome{StateJSON: fmt.Sprintf(`{"seq":%d}`, sc.Seq), Done: sc.Seq >= 3}, nil
	})

	w, err := New(Config{
		WorkerID:     workerID,
		Store:        st,
		CAS:          casStore,
		WorkRoot:     workRoot,
		Executor:     execFn,
		LeaseTTL:     time.Duration(ttlMs) * time.Millisecond,
		PollInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	for ctx.Err() == nil {
		claimed, err := w.RunOnce(ctx)
		if err != nil {
			time.Sleep(30 * time.Millisecond)
			continue
		}
		if !claimed {
			return
		}
	}
}

func TestM5_E6_PoisonTaskQuarantineAndThroughput(t *testing.T) {
	ctx := context.Background()

	runE6 := func(t *testing.T, name string, disableQuarantine bool, maxDuration time.Duration) (ev verify.RunEvidence, restarts int64, elapsed time.Duration) {
		t.Helper()
		cfg := store.DefaultConfig("agent_harness_dist")
		if disableQuarantine {
			cfg.EnableTestSwitches = true
			cfg.TestSwitches.DisableOwnerLostQuarantine = true
		}
		st, casStore, root, casDir, initSnap := setupM3Env(t, cfg)
		workRoot := filepath.Join(root, "work")

		payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})
		now := time.Now().UTC()
		// Put poison-task with earliest deadline so it hits the worker pool immediately!
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID: "poison-task", Payload: string(payloadBytes), Deadline: now.Add(10 * time.Second), MaxOwnerLost: 3,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID: "normal-fail-task", Payload: string(payloadBytes), Deadline: now.Add(20 * time.Second), MaxOwnerLost: 3,
		}); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 6; i++ {
			if err := st.EnqueueTask(ctx, store.TaskInput{
				ID: fmt.Sprintf("healthy-%d", i), Payload: string(payloadBytes), Deadline: now.Add(time.Duration(30+i) * time.Second), MaxOwnerLost: 3,
			}); err != nil {
				t.Fatal(err)
			}
		}

		var restartCnt atomic.Int64
		runCtx, cancel := context.WithTimeout(ctx, maxDuration)
		defer cancel()

		// Supervise 2 OS worker slots; when a worker is SIGKILLed by poison-task, respawn it!
		var wg sync.WaitGroup
		start := time.Now()
		for slot := 1; slot <= 2; slot++ {
			wg.Add(1)
			slotID := slot
			go func() {
				defer wg.Done()
				gen := 0
				for runCtx.Err() == nil {
					// Stop when all tasks are terminal.
					curEv, err := st.ExportEvidence(ctx)
					if err == nil {
						allDone := true
						for _, tk := range curEv.Tasks {
							if !tk.State.IsTerminal() {
								allDone = false
								break
							}
						}
						if allDone {
							cancel()
							return
						}
					}

					gen++
					cmd := exec.CommandContext(runCtx, os.Args[0], "-test.run=^TestM5PoisonWorkerSubprocess$")
					dq := "0"
					if disableQuarantine {
						dq = "1"
					}
					cmd.Env = append(os.Environ(),
						fmt.Sprintf("M5_WORKER_ID=e6-s%d-g%d", slotID, gen),
						"M5_CAS_DIR="+casDir,
						"M5_WORK_ROOT="+workRoot,
						"M5_DISABLE_QUARANTINE="+dq,
						"M5_TTL_MS=250",
					)
					err = cmd.Run()
					if err != nil && runCtx.Err() == nil {
						restartCnt.Add(1)
					}
					time.Sleep(40 * time.Millisecond)
				}
			}()
		}
		wg.Wait()
		elapsed = time.Since(start)

		ev, err := st.ExportEvidence(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ev.KnownSnapshots, _ = casStore.ListSnapshots()
		return ev, restartCnt.Load(), elapsed
	}

	// 1. E6 Control (no quarantine, bounded to 3.5s): poison task bounces infinitely, I5 FAIL!
	evCtrl, ctrlRestarts, ctrlDur := runE6(t, "control_no_quarantine", true, 3500*time.Millisecond)
	repCtrl := verify.CheckInvariants(evCtrl, verify.CheckConfig{})
	var poisonCtrl verify.TaskRecord
	ctrlHealthyDone := 0
	for _, tk := range evCtrl.Tasks {
		if tk.ID == "poison-task" {
			poisonCtrl = tk
		} else if tk.State == verify.TaskSucceeded {
			ctrlHealthyDone++
		}
	}
	t.Logf("E6 CONTROL (no quarantine): poison_state=%s owner_lost=%d attempts=%d worker_crashes=%d healthy_done=%d/6 I5_pass=%v elapsed=%s",
		poisonCtrl.State, poisonCtrl.OwnerLostCount, poisonCtrl.Attempts, ctrlRestarts, ctrlHealthyDone, repCtrl.ByID[verify.InvariantI5], ctrlDur.Round(time.Millisecond))
	if repCtrl.ByID[verify.InvariantI5] {
		t.Fatalf("expected E6 control without quarantine to FAIL I5 (poison task never terminates)")
	}
	if poisonCtrl.OwnerLostCount < 3 || ctrlRestarts < 4 {
		t.Fatalf("expected poison task to bounce >=3 times without quarantine, got owner_lost=%d crashes=%d", poisonCtrl.OwnerLostCount, ctrlRestarts)
	}

	// 2. E6 Fixed (quarantine after owner_lost_count >= 3): all 8 tasks reach exact expected terminal states!
	evFix, fixRestarts, fixDur := runE6(t, "fixed_quarantine", false, 10*time.Second)
	repFix := verify.CheckInvariants(evFix, verify.CheckConfig{})
	var poisonFix, normalFail verify.TaskRecord
	fixHealthyDone := 0
	for _, tk := range evFix.Tasks {
		switch tk.ID {
		case "poison-task":
			poisonFix = tk
		case "normal-fail-task":
			normalFail = tk
		default:
			if tk.State == verify.TaskSucceeded {
				fixHealthyDone++
			}
		}
	}
	t.Logf("E6 FIXED (quarantine=3): poison_state=%s (owner_lost=%d attempts=%d) normal_fail=%s (owner_lost=%d) healthy_done=%d/6 worker_crashes=%d I1_I2_I5_pass=%v elapsed=%s",
		poisonFix.State, poisonFix.OwnerLostCount, poisonFix.Attempts, normalFail.State, normalFail.OwnerLostCount, fixHealthyDone, fixRestarts, repFix.Passed, fixDur.Round(time.Millisecond))
	if !repFix.Passed {
		t.Fatalf("E6 fixed failed invariants: %+v", repFix.Violations)
	}
	if poisonFix.State != verify.TaskQuarantined || poisonFix.OwnerLostCount != 3 {
		t.Fatalf("expected poison-task quarantined with owner_lost_count=3, got %+v", poisonFix)
	}
	if normalFail.State != verify.TaskFailed || normalFail.OwnerLostCount != 0 {
		t.Fatalf("normal-fail-task must enter failed with owner_lost_count=0, got %+v", normalFail)
	}
	if fixHealthyDone != 6 {
		t.Fatalf("expected all 6 healthy tasks succeeded, got %d", fixHealthyDone)
	}
}

// ============================================================================
// D7: EDF + Aging Starvation Measurement & Quota-Tension Admission Control
// ============================================================================

func TestM5_D7_EDFAgingPreventsStarvationAndQuotaAdmission(t *testing.T) {
	ctx := context.Background()

	runStarvation := func(t *testing.T, name string, disableAging bool, agingFactor float64) (farRank int, farWait time.Duration) {
		t.Helper()
		cfg := store.DefaultConfig("agent_harness_dist")
		cfg.AgingFactor = agingFactor
		if disableAging {
			cfg.EnableTestSwitches = true
			cfg.TestSwitches.DisableAging = true
		}
		st, casStore, root, _, initSnap := setupM3Env(t, cfg)
		workRoot := filepath.Join(root, "work")
		payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})

		// Enqueue 1 far-deadline task (deadline = +30s) at T0.
		t0 := time.Now().UTC()
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID: "far-task", Payload: string(payloadBytes), Deadline: t0.Add(30 * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
		// Enqueue initial 3 short tasks (deadline = +2s).
		for i := 1; i <= 3; i++ {
			if err := st.EnqueueTask(ctx, store.TaskInput{
				ID: fmt.Sprintf("short-%02d", i), Payload: string(payloadBytes), Deadline: t0.Add(2 * time.Second),
			}); err != nil {
				t.Fatal(err)
			}
		}

		// Continuously feed 9 more short-deadline tasks every 55ms while 1 worker runs (~70ms/task).
		feedDone := make(chan struct{})
		go func() {
			defer close(feedDone)
			for i := 4; i <= 12; i++ {
				time.Sleep(55 * time.Millisecond)
				_ = st.EnqueueTask(ctx, store.TaskInput{
					ID: fmt.Sprintf("short-%02d", i), Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(2 * time.Second),
				})
			}
		}()

		var claimOrder []string
		var farClaimedAt time.Time
		w, _ := New(Config{
			WorkerID: "sched-w1",
			Store:    st,
			CAS:      casStore,
			WorkRoot: workRoot,
			Executor: StepExecutorFunc(func(_ context.Context, sc StepContext) (StepOutcome, error) {
				time.Sleep(70 * time.Millisecond)
				_ = os.WriteFile(filepath.Join(sc.WorkspaceDir, "done.txt"), []byte(sc.TaskID), 0o644)
				return StepOutcome{StateJSON: `{"ok":true}`, Done: true}, nil
			}),
			LeaseTTL:     3 * time.Second,
			PollInterval: 10 * time.Millisecond,
			OnClaimed: func(c *store.ClaimedTask) {
				claimOrder = append(claimOrder, c.ID)
				if c.ID == "far-task" {
					farClaimedAt = time.Now().UTC()
				}
			},
		})

		for len(claimOrder) < 13 {
			claimed, err := w.RunOnce(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !claimed {
				time.Sleep(15 * time.Millisecond)
			}
		}
		<-feedDone

		for i, id := range claimOrder {
			if id == "far-task" {
				farRank = i + 1
				break
			}
		}
		farWait = farClaimedAt.Sub(t0)
		t.Logf("D7 SCHED [%-16s]: far-task rank=%2d/13 wait=%s order=%v",
			name, farRank, farWait.Round(time.Millisecond), claimOrder)
		return farRank, farWait
	}

	// Control: Pure EDF (no aging) -> far-task starved until dead last (rank 13/13)!
	rankPure, waitPure := runStarvation(t, "pure_EDF_no_age", true, 0)
	if rankPure != 13 {
		t.Fatalf("expected pure EDF to starve far-task to rank 13/13, got rank %d", rankPure)
	}

	// Fixed: EDF + Aging -> far-task overtakes arriving short tasks cleanly!
	rankAged, waitAged := runStarvation(t, "EDF_with_aging", false, 80.0)
	if rankAged >= rankPure || waitAged >= waitPure {
		t.Fatalf("expected EDF+Aging to reduce starvation vs pure EDF: aged(rank=%d wait=%s) vs pure(rank=%d wait=%s)",
			rankAged, waitAged, rankPure, waitPure)
	}

	// Verify D7 quota-pause admission control blocks new task claims during 429 global pause.
	st, casStore, root, _, initSnap := setupM3Env(t, store.DefaultConfig("agent_harness_dist"))
	if err := quota.ResetSchema(ctx, st.DB()); err != nil {
		t.Fatal(err)
	}
	if err := quota.InitBucket(ctx, quota.Config{
		DB: st.DB(), BucketID: "admit-llm", RPMLimit: 10, RPMWindow: time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	qc, err := quota.NewClient(quota.Config{
		DB: st.DB(), BucketID: "admit-llm", Mode: quota.ModeCentralized,
		RPMLimit: 10, RPMWindow: time.Second, BaseBackoff: 300 * time.Millisecond, CircuitThreshold: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	payloadBytes, _ := json.Marshal(TaskPayload{InitialSnapshotHash: initSnap})
	if err := st.EnqueueTask(ctx, store.TaskInput{
		ID: "admit-task", Payload: string(payloadBytes), Deadline: time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	// Trigger a single 429 global pause (below circuit threshold!).
	if err := qc.Report429(ctx, 250*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	w, _ := New(Config{
		WorkerID: "admit-w", Store: st, CAS: casStore, Quota: qc,
		WorkRoot: filepath.Join(root, "work"), Executor: makeStepExecutor(), LeaseTTL: time.Second,
	})
	claimed, err := w.RunOnce(ctx)
	if claimed || !errors.Is(err, quota.ErrCircuitOpen) {
		t.Fatalf("expected admission control to block claiming during 429 global pause, got claimed=%v err=%v", claimed, err)
	}
	t.Logf("D7 QUOTA ADMISSION CONTROL PASS: blocked new task claim during active 429 global pause")
}
