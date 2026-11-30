package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

type stepSpec struct {
	TotalSteps   int           `json:"total_steps"`
	StepDelayMs  int           `json:"step_delay_ms,omitempty"`
}

func makeStepExecutor() StepExecutor {
	return StepExecutorFunc(func(ctx context.Context, sc StepContext) (StepOutcome, error) {
		var sp stepSpec
		if len(sc.Payload.Spec) > 0 {
			_ = json.Unmarshal(sc.Payload.Spec, &sp)
		}
		if sp.TotalSteps <= 0 {
			sp.TotalSteps = 3
		}
		if sp.StepDelayMs > 0 {
			timer := time.NewTimer(time.Duration(sp.StepDelayMs) * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return StepOutcome{}, ctx.Err()
			}
		}
		// Write deterministic per-step file into this (task_id, epoch) workspace.
		fname := filepath.Join(sc.WorkspaceDir, fmt.Sprintf("step-%d.txt", sc.Seq))
		content := fmt.Sprintf("task=%s seq=%d epoch=%d worker=%s\n", sc.TaskID, sc.Seq, sc.Epoch, sc.WorkerID)
		if err := os.WriteFile(fname, []byte(content), 0o644); err != nil {
			return StepOutcome{}, err
		}
		stateJSON := fmt.Sprintf(`{"last_step":%d,"worker":%q,"epoch":%d}`, sc.Seq, sc.WorkerID, sc.Epoch)
		return StepOutcome{
			StateJSON: stateJSON,
			Done:      sc.Seq >= sp.TotalSteps,
		}, nil
	})
}

// Subprocess entrypoint for real multi-process worker execution (M2 normal & E1 SIGSTOP/SIGCONT).
func TestM2WorkerSubprocess(t *testing.T) {
	workerID := os.Getenv("M2_WORKER_ID")
	if workerID == "" {
		return
	}
	casDir := os.Getenv("M2_CAS_DIR")
	workRoot := os.Getenv("M2_WORK_ROOT")
	dbName := os.Getenv("M2_DB_NAME")
	ttlMs, _ := strconv.Atoi(os.Getenv("M2_TTL_MS"))
	if ttlMs <= 0 {
		ttlMs = 1500
	}
	disableFencing := os.Getenv("M2_DISABLE_FENCING") == "1"
	stopAtSeq, _ := strconv.Atoi(os.Getenv("M2_STOP_BEFORE_COMMIT_SEQ"))
	stopMarker := os.Getenv("M2_STOP_MARKER")
	pauseAfterCommitSeq, _ := strconv.Atoi(os.Getenv("M2_PAUSE_AFTER_COMMIT_SEQ"))
	pauseReleaseFile := os.Getenv("M2_PAUSE_RELEASE_FILE")
	pauseReadyFile := os.Getenv("M2_PAUSE_READY_FILE")
	maxTasks, _ := strconv.Atoi(os.Getenv("M2_MAX_TASKS"))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg := store.DefaultConfig(dbName)
	if disableFencing {
		cfg.EnableTestSwitches = true
		cfg.TestSwitches.DisableFencing = true
		cfg.TestSwitches.DisableStepUnique = true
	}
	st, err := store.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("subprocess store.Open: %v", err)
	}
	defer st.Close()

	casStore, err := cas.NewStore(casDir)
	if err != nil {
		t.Fatalf("subprocess cas.NewStore: %v", err)
	}

	wcfg := Config{
		WorkerID:     workerID,
		Store:        st,
		CAS:          casStore,
		WorkRoot:     workRoot,
		Executor:     makeStepExecutor(),
		LeaseTTL:     time.Duration(ttlMs) * time.Millisecond,
		PollInterval: 50 * time.Millisecond,
	}
	if stopAtSeq > 0 {
		wcfg.BeforeStepCommit = func(taskID string, epoch int64, seq int) {
			if seq == stopAtSeq {
				if stopMarker != "" {
					_ = os.WriteFile(stopMarker, []byte(fmt.Sprintf("%d", os.Getpid())), 0o600)
				}
				// Freeze this OS process right before committing step `seq`!
				_ = syscall.Kill(os.Getpid(), syscall.SIGSTOP)
			}
		}
	}
	if pauseAfterCommitSeq > 0 {
		wcfg.AfterStepCommit = func(rec store.StepRecord) {
			if rec.Seq == pauseAfterCommitSeq {
				if pauseReadyFile != "" {
					_ = os.WriteFile(pauseReadyFile, []byte(fmt.Sprintf("epoch=%d seq=%d", rec.Epoch, rec.Seq)), 0o600)
				}
				// Hold task leased until parent releases us (keeps task in 'leased' state while zombie wakes up!).
				for i := 0; i < 400; i++ {
					if _, err := os.Stat(pauseReleaseFile); err == nil {
						return
					}
					time.Sleep(25 * time.Millisecond)
				}
			}
		}
	}

	w, err := New(wcfg)
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}

	if maxTasks > 0 {
		done := 0
		for done < maxTasks {
			claimed, err := w.RunOnce(ctx)
			if err != nil {
				// Ownership loss or error -> stop cleanly for E1 inspection.
				return
			}
			if !claimed {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			done++
		}
		return
	}

	// Drain until queue stays empty for 500ms.
	idleSince := time.Time{}
	for {
		claimed, err := w.RunOnce(ctx)
		if err != nil {
			t.Fatalf("worker %s RunOnce error: %v", workerID, err)
		}
		if claimed {
			idleSince = time.Time{}
			continue
		}
		if idleSince.IsZero() {
			idleSince = time.Now()
		} else if time.Since(idleSince) > 500*time.Millisecond {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func spawnWorkerProc(t *testing.T, extraEnv ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestM2WorkerSubprocess$", "-test.v")
	cmd.Env = append(os.Environ(), extraEnv...)
	return cmd
}

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for marker file %s", path)
}

func TestM2MultiProcessWorkersCompleteTasksCleanly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	casDir := filepath.Join(root, "cas")
	workRoot := filepath.Join(root, "work")

	st, err := store.Open(ctx, store.DefaultConfig("agent_harness_dist"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.ResetSchema(ctx); err != nil {
		t.Fatal(err)
	}
	casStore, err := cas.NewStore(casDir)
	if err != nil {
		t.Fatal(err)
	}

	// Seed an initial workspace snapshot.
	initDir := filepath.Join(root, "seed")
	if err := os.MkdirAll(initDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(initDir, "README.txt"), []byte("seed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	initSnap, err := casStore.PutWorkspace(ctx, initDir)
	if err != nil {
		t.Fatal(err)
	}

	payloadBytes, _ := json.Marshal(TaskPayload{
		InitialSnapshotHash: initSnap,
		Spec:                json.RawMessage(`{"total_steps":3,"step_delay_ms":30}`),
	})

	const numTasks = 6
	for i := 0; i < numTasks; i++ {
		if err := st.EnqueueTask(ctx, store.TaskInput{
			ID:       fmt.Sprintf("m2-task-%d", i+1),
			Payload:  string(payloadBytes),
			Deadline: time.Now().UTC().Add(time.Duration(i+1) * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Launch 3 separate OS worker processes concurrently.
	procs := make([]*exec.Cmd, 3)
	for i := 0; i < 3; i++ {
		procs[i] = spawnWorkerProc(t,
			fmt.Sprintf("M2_WORKER_ID=proc-worker-%d", i+1),
			"M2_CAS_DIR="+casDir,
			"M2_WORK_ROOT="+workRoot,
			"M2_DB_NAME=agent_harness_dist",
			"M2_TTL_MS=3000",
		)
		if err := procs[i].Start(); err != nil {
			t.Fatalf("start worker %d: %v", i+1, err)
		}
	}
	for i, p := range procs {
		if err := p.Wait(); err != nil {
			t.Fatalf("worker %d exited with error: %v", i+1, err)
		}
	}

	ev, err := st.ExportEvidence(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ev.KnownSnapshots, err = casStore.ListSnapshots()
	if err != nil {
		t.Fatal(err)
	}

	// Verify every final workspace hash matches committed snapshot_hash (I2).
	for _, task := range ev.Tasks {
		latest, err := st.LoadLatestStep(ctx, task.ID)
		if err != nil || latest == nil {
			t.Fatalf("LoadLatestStep(%s): latest=%v err=%v", task.ID, latest, err)
		}
		verifyDir := filepath.Join(root, "verify-"+task.ID)
		if err := casStore.RestoreToNewDir(ctx, latest.SnapshotHash, verifyDir); err != nil {
			t.Fatalf("restore final snapshot for %s: %v", task.ID, err)
		}
		gotHash, err := cas.WorkspaceSnapshotHash(ctx, verifyDir)
		if err != nil {
			t.Fatal(err)
		}
		ev.WorkspaceChecks = append(ev.WorkspaceChecks, verify.WorkspaceCheckRecord{
			TaskID:            task.ID,
			CommittedSeq:      latest.Seq,
			CommittedHash:     latest.SnapshotHash,
			SnapshotExists:    casStore.HasSnapshot(latest.SnapshotHash),
			RestoredWorkspace: gotHash,
		})
	}

	rep := verify.CheckInvariants(ev, verify.CheckConfig{})
	if !rep.Passed {
		t.Fatalf("expected clean multi-process run to pass all invariants, violations=%+v", rep.Violations)
	}
	if rep.Metrics.TaskCount != numTasks || rep.Metrics.StepCount != numTasks*3 {
		t.Fatalf("unexpected counts: %+v", rep.Metrics)
	}
}

// TestM2_E1_ControlReproducesDoubleWriteWithoutFencing is the M2 milestone
// acceptance experiment: with fencing disabled via test switches, SIGSTOP
// freezes Worker 1 past LeaseTTL, Worker 2 takes over at epoch 2 and commits
// step 2, then SIGCONT wakes Worker 1 which performs a ZOMBIE DOUBLE-WRITE
// on step 2 — caught by M1's offline I1 invariant checker!
func TestM2_E1_ControlReproducesDoubleWriteWithoutFencing(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	casDir := filepath.Join(root, "cas")
	workRoot := filepath.Join(root, "work")

	cfg := store.DefaultConfig("agent_harness_dist")
	cfg.EnableTestSwitches = true
	cfg.TestSwitches.DisableFencing = true
	cfg.TestSwitches.DisableStepUnique = true

	st, err := store.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.ResetSchema(ctx); err != nil {
		t.Fatal(err)
	}
	casStore, err := cas.NewStore(casDir)
	if err != nil {
		t.Fatal(err)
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
	payloadBytes, _ := json.Marshal(TaskPayload{
		InitialSnapshotHash: initSnap,
		Spec:                json.RawMessage(`{"total_steps":3}`),
	})
	if err := st.EnqueueTask(ctx, store.TaskInput{
		ID:       "e1-task",
		Payload:  string(payloadBytes),
		Deadline: time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	stopMarker := filepath.Join(root, "w1-stopped")
	w2Step2Ready := filepath.Join(root, "w2-step2-committed")
	w2Release := filepath.Join(root, "w2-release")

	const leaseTTLMs = 1000

	// 1. Start Worker 1 (epoch 1); it commits step 1, executes step 2, then SIGSTOPs itself right before committing step 2.
	w1 := spawnWorkerProc(t,
		"M2_WORKER_ID=worker-1-zombie",
		"M2_CAS_DIR="+casDir,
		"M2_WORK_ROOT="+workRoot,
		"M2_DB_NAME=agent_harness_dist",
		fmt.Sprintf("M2_TTL_MS=%d", leaseTTLMs),
		"M2_DISABLE_FENCING=1",
		"M2_STOP_BEFORE_COMMIT_SEQ=2",
		"M2_STOP_MARKER="+stopMarker,
		"M2_MAX_TASKS=1",
	)
	if err := w1.Start(); err != nil {
		t.Fatalf("start w1: %v", err)
	}
	defer func() {
		// Always ensure stopped child is resumed/cleaned up on test exit.
		if w1.Process != nil {
			_ = syscall.Kill(w1.Process.Pid, syscall.SIGCONT)
			_ = w1.Process.Kill()
		}
	}()

	waitForFile(t, stopMarker, 5*time.Second)
	// Give kernel a brief moment to complete SIGSTOP delivery, then let lease expire (> 1000ms).
	time.Sleep(time.Duration(leaseTTLMs+300) * time.Millisecond)

	// 2. Start Worker 2 (epoch 2): reclaims expired task, restores step 1 into epoch-2 workspace,
	// commits step 2, and pauses before step 3 while holding lease at epoch 2.
	w2 := spawnWorkerProc(t,
		"M2_WORKER_ID=worker-2-takeover",
		"M2_CAS_DIR="+casDir,
		"M2_WORK_ROOT="+workRoot,
		"M2_DB_NAME=agent_harness_dist",
		fmt.Sprintf("M2_TTL_MS=%d", leaseTTLMs),
		"M2_DISABLE_FENCING=1",
		"M2_PAUSE_AFTER_COMMIT_SEQ=2",
		"M2_PAUSE_READY_FILE="+w2Step2Ready,
		"M2_PAUSE_RELEASE_FILE="+w2Release,
		"M2_MAX_TASKS=1",
	)
	if err := w2.Start(); err != nil {
		t.Fatalf("start w2: %v", err)
	}
	waitForFile(t, w2Step2Ready, 5*time.Second)

	// 3. Wake up Worker 1 via SIGCONT while Worker 2 holds epoch 2!
	if err := syscall.Kill(w1.Process.Pid, syscall.SIGCONT); err != nil {
		t.Fatalf("SIGCONT w1: %v", err)
	}
	// Let Worker 1 finish its zombie commit of step 2 (and step 3), then release Worker 2.
	time.Sleep(400 * time.Millisecond)
	_ = os.WriteFile(w2Release, []byte("go"), 0o600)

	_ = w1.Wait()
	_ = w2.Wait()

	// 4. Inspect MySQL step_log with M1 offline invariant checker: I1 MUST FAIL with duplicate seq 2!
	ev, err := st.ExportEvidence(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rep := verify.CheckInvariants(ev, verify.CheckConfig{})
	if rep.ByID[verify.InvariantI1] {
		t.Fatalf("expected E1 control (DisableFencing) to VIOLATE I1 with double-write, but I1 passed! step_logs=%+v", ev.StepLogs)
	}

	seq2Commits := 0
	for _, s := range ev.StepLogs {
		t.Logf("E1 control step_log: task=%s seq=%d epoch=%d snap=%s committed_at=%s",
			s.TaskID, s.Seq, s.Epoch, s.SnapshotHash[:12], s.CommittedAt.Format(time.RFC3339Nano))
		if s.Seq == 2 {
			seq2Commits++
		}
	}
	if seq2Commits < 2 {
		t.Fatalf("expected >= 2 commits for seq 2 (double-write), got %d", seq2Commits)
	}
	t.Logf("E1 control successfully reproduced double-write (seq=2 committed %d times); I1 violations=%+v",
		seq2Commits, rep.Violations)
}
