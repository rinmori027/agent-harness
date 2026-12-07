// Package worker implements the distributed worker execution loop: polling and
// claiming tasks from MySQL, renewing leases, materializing (task_id, epoch)
// isolated workspaces from CAS, executing steps, and committing step logs.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/secacy/agent-harness/internal/dist/cas"
	"github.com/secacy/agent-harness/internal/dist/quota"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

// HeartbeatMode selects the D4 lease-renewal strategy.
type HeartbeatMode string

const (
	// HeartbeatProgressGated (D4 option c, default): background goroutine renews
	// only while the main loop continues reporting progress within ProgressTimeout.
	HeartbeatProgressGated HeartbeatMode = "progress_gated"
	// HeartbeatUnconditional (D4 option a, test switch): background goroutine
	// renews unconditionally even if the main loop is stuck.
	HeartbeatUnconditional HeartbeatMode = "unconditional"
	// HeartbeatBetweenStepsOnly (D4 option b, test switch): renews only between
	// steps, risking false takeover during long tool invocations.
	HeartbeatBetweenStepsOnly HeartbeatMode = "between_steps"
)

// TaskPayload is the JSON payload stored in tasks.payload.
type TaskPayload struct {
	InitialSnapshotHash string          `json:"initial_snapshot_hash,omitempty"`
	Spec                json.RawMessage `json:"spec,omitempty"`
}

// StepContext is passed to StepExecutor for each step execution.
type StepContext struct {
	TaskID        string
	Payload       TaskPayload
	Epoch         int64
	Seq           int
	PrevStateJSON string
	WorkspaceDir  string
	WorkerID      string
	ReportActive  func() // notifies progress-gated heartbeat that the step is making progress
}

// StepOutcome is returned by StepExecutor after executing one step.
type StepOutcome struct {
	StateJSON string
	Done      bool
	// TaskFailed indicates a normal task-level failure (terminal `failed` state,
	// does NOT increment owner_lost_count).
	TaskFailed bool
	FailReason string
}

// StepExecutor runs one step inside an isolated (task_id, epoch) workspace.
type StepExecutor interface {
	ExecuteStep(ctx context.Context, sc StepContext) (StepOutcome, error)
}

// StepExecutorFunc adapts a function to StepExecutor.
type StepExecutorFunc func(ctx context.Context, sc StepContext) (StepOutcome, error)

func (f StepExecutorFunc) ExecuteStep(ctx context.Context, sc StepContext) (StepOutcome, error) {
	return f(ctx, sc)
}

// AdmissionController gates new task claiming based on downstream pressure
// (e.g. LLM Gateway backpressure green/yellow/red per SPEC GD7).
type AdmissionController interface {
	AdmissionOpen(ctx context.Context, priority string) (bool, error)
}

// Config configures a Worker instance.
type Config struct {
	WorkerID        string
	Store           *store.Store
	CAS             *cas.Store
	Quota           *quota.Client       // optional D6 global quota & circuit-breaker admission control
	Admission       AdmissionController // optional GD7 LLM Gateway backpressure admission control
	TaskPriority    string              // priority class for AdmissionOpen ("interactive"|"ci"|"batch", defaults to "batch")
	WorkRoot        string
	Executor        StepExecutor
	LeaseTTL        time.Duration
	RenewInterval   time.Duration // defaults to LeaseTTL / 3
	PollInterval    time.Duration // defaults to 100ms
	ProgressTimeout time.Duration // defaults to LeaseTTL * 2
	StepToolTimeout time.Duration // D4(c) per-step max tool duration; 0 disables
	HeartbeatMode   HeartbeatMode // defaults to HeartbeatProgressGated
	Clock           verify.Clock  // optional; defaults to UTC wall clock

	// Test hooks and control switches (nil/false in normal execution).
	EnableTestSwitches     bool
	WriteLogBeforeSnapshot bool // E3 control switch: commits step_log BEFORE writing CAS snapshot
	OnClaimed              func(claimed *store.ClaimedTask)
	BeforeStepCommit       func(taskID string, epoch int64, seq int)
	AfterSnapshotBeforeLog func(taskID string, epoch int64, seq int, snapHash string)
	AfterLogBeforeSnapshot func(taskID string, epoch int64, seq int, snapHash string)
	AfterStepCommit        func(rec store.StepRecord)
}

// Worker polls MySQL for claimable tasks and executes them to completion or
// ownership loss.
type Worker struct {
	cfg Config
}

// New creates a validated Worker.
func New(cfg Config) (*Worker, error) {
	if cfg.WorkerID == "" || cfg.Store == nil || cfg.CAS == nil || cfg.WorkRoot == "" || cfg.Executor == nil {
		return nil, errors.New("worker requires WorkerID, Store, CAS, WorkRoot, and Executor")
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 3 * time.Second
	}
	if cfg.RenewInterval <= 0 {
		cfg.RenewInterval = cfg.LeaseTTL / 3
		if cfg.RenewInterval < 50*time.Millisecond {
			cfg.RenewInterval = 50 * time.Millisecond
		}
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}
	if cfg.ProgressTimeout <= 0 {
		cfg.ProgressTimeout = cfg.LeaseTTL * 2
	}
	if cfg.HeartbeatMode == "" {
		cfg.HeartbeatMode = HeartbeatProgressGated
	}
	if cfg.Clock == nil {
		cfg.Clock = verify.NewOffsetClock(0)
	}
	return &Worker{cfg: cfg}, nil
}

// Run polls and executes tasks until ctx is canceled.
func (w *Worker) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !w.admissionOpen(ctx) {
			timer := time.NewTimer(w.cfg.PollInterval)
			select {
			case <-timer.C:
				continue
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		claimed, err := w.cfg.Store.ClaimTask(ctx, w.cfg.WorkerID, w.cfg.LeaseTTL)
		if errors.Is(err, store.ErrNoTaskAvailable) {
			timer := time.NewTimer(w.cfg.PollInterval)
			select {
			case <-timer.C:
				continue
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Transient DB/lock error: brief backoff and retry loop.
			timer := time.NewTimer(w.cfg.PollInterval)
			select {
			case <-timer.C:
				continue
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		if w.cfg.OnClaimed != nil {
			w.cfg.OnClaimed(claimed)
		}
		_ = w.executeClaimed(ctx, claimed)
	}
}

// RunOnce claims and executes at most one task. Returns (true, err) if a task
// was claimed, or (false, nil) if no task was available.
func (w *Worker) RunOnce(ctx context.Context) (bool, error) {
	if w.cfg.Quota != nil {
		open, err := w.cfg.Quota.AdmissionOpen(ctx)
		if err != nil {
			return false, err
		}
		if !open {
			return false, quota.ErrCircuitOpen
		}
	}
	if w.cfg.Admission != nil {
		open, err := w.cfg.Admission.AdmissionOpen(ctx, w.cfg.TaskPriority)
		if err != nil {
			return false, err
		}
		if !open {
			return false, quota.ErrCircuitOpen
		}
	}
	claimed, err := w.cfg.Store.ClaimTask(ctx, w.cfg.WorkerID, w.cfg.LeaseTTL)
	if errors.Is(err, store.ErrNoTaskAvailable) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if w.cfg.OnClaimed != nil {
		w.cfg.OnClaimed(claimed)
	}
	return true, w.executeClaimed(ctx, claimed)
}

func (w *Worker) admissionOpen(ctx context.Context) bool {
	if w.cfg.Quota != nil {
		open, err := w.cfg.Quota.AdmissionOpen(ctx)
		if err != nil || !open {
			return false
		}
	}
	if w.cfg.Admission != nil {
		open, err := w.cfg.Admission.AdmissionOpen(ctx, w.cfg.TaskPriority)
		if err != nil || !open {
			return false
		}
	}
	return true
}

func (w *Worker) executeClaimed(parent context.Context, claimed *store.ClaimedTask) error {
	var payload TaskPayload
	if claimed.Payload != "" {
		if err := json.Unmarshal([]byte(claimed.Payload), &payload); err != nil {
			return w.cfg.Store.CompleteTask(parent, claimed.ID, claimed.Epoch, verify.TaskFailed, "invalid payload JSON: "+err.Error())
		}
	}

	taskCtx, cancelTask := context.WithCancel(parent)
	defer cancelTask()

	// Progress tracker for D4(c) progress-gated heartbeat.
	var lastProgressNs atomic.Int64
	touchProgress := func() {
		lastProgressNs.Store(w.cfg.Clock.Now().UnixNano())
	}
	touchProgress()

	hbDone := make(chan struct{})
	if w.cfg.HeartbeatMode == HeartbeatProgressGated || w.cfg.HeartbeatMode == HeartbeatUnconditional {
		// Track last confirmed lease renewal using monotonic elapsed time so a
		// network-partitioned worker self-aborts BEFORE its lease can expire in
		// MySQL, preventing zombie external calls (caught by E7 60s chaos!).
		lastRenewOK := time.Now()
		selfFenceHorizon := w.cfg.LeaseTTL - w.cfg.RenewInterval/2
		if selfFenceHorizon < w.cfg.RenewInterval {
			selfFenceHorizon = w.cfg.LeaseTTL
		}
		go func() {
			defer close(hbDone)
			ticker := time.NewTicker(w.cfg.RenewInterval)
			defer ticker.Stop()
			for {
				select {
				case <-taskCtx.Done():
					return
				case <-ticker.C:
					if w.cfg.HeartbeatMode == HeartbeatProgressGated {
						last := time.Unix(0, lastProgressNs.Load())
						if w.cfg.Clock.Now().Sub(last) > w.cfg.ProgressTimeout {
							// Main loop has stalled past ProgressTimeout: stop renewing
							// so lease expires and another worker can take over.
							continue
						}
					}
					err := w.cfg.Store.RenewLease(taskCtx, claimed.ID, claimed.Epoch, w.cfg.LeaseTTL)
					if err == nil {
						lastRenewOK = time.Now()
						continue
					}
					if errors.Is(err, store.ErrOwnershipLost) || time.Since(lastRenewOK) >= selfFenceHorizon {
						cancelTask()
						return
					}
				}
			}
		}()
	} else {
		close(hbDone)
	}
	defer func() {
		cancelTask()
		<-hbDone
	}()

	// Materialize a fresh workspace strictly keyed by (task_id, epoch).
	wsDir := cas.EpochWorkspaceDir(w.cfg.WorkRoot, claimed.ID, claimed.Epoch)
	latest, err := w.cfg.Store.LoadLatestStep(taskCtx, claimed.ID)
	if err != nil {
		return err
	}

	nextSeq := 1
	prevHash := ""
	prevState := ""
	restoreHash := payload.InitialSnapshotHash
	if latest != nil {
		nextSeq = latest.Seq + 1
		prevHash = latest.StepHash
		prevState = latest.StateJSON
		restoreHash = latest.SnapshotHash
	}

	if restoreHash != "" {
		if err := w.cfg.CAS.RestoreToNewDir(taskCtx, restoreHash, wsDir); err != nil {
			return fmt.Errorf("restore epoch workspace: %w", err)
		}
	} else {
		if err := os.MkdirAll(wsDir, 0o755); err != nil {
			return fmt.Errorf("create empty epoch workspace: %w", err)
		}
	}

	for {
		if err := taskCtx.Err(); err != nil {
			return err
		}
		touchProgress()

		if w.cfg.HeartbeatMode == HeartbeatBetweenStepsOnly {
			if err := w.cfg.Store.RenewLease(taskCtx, claimed.ID, claimed.Epoch, w.cfg.LeaseTTL); err != nil {
				if errors.Is(err, store.ErrOwnershipLost) {
					return err
				}
				return err
			}
		}

		stepExecCtx := taskCtx
		var cancelStep context.CancelFunc
		if w.cfg.StepToolTimeout > 0 {
			stepExecCtx, cancelStep = context.WithTimeout(taskCtx, w.cfg.StepToolTimeout)
		}
		outcome, err := w.cfg.Executor.ExecuteStep(stepExecCtx, StepContext{
			TaskID:        claimed.ID,
			Payload:       payload,
			Epoch:         claimed.Epoch,
			Seq:           nextSeq,
			PrevStateJSON: prevState,
			WorkspaceDir:  wsDir,
			WorkerID:      w.cfg.WorkerID,
			ReportActive:  touchProgress,
		})
		if cancelStep != nil {
			cancelStep()
		}
		if err != nil {
			// Execution error or canceled (e.g. lost ownership or StepToolTimeout).
			return err
		}

		if outcome.TaskFailed {
			return w.cfg.Store.CompleteTask(taskCtx, claimed.ID, claimed.Epoch, verify.TaskFailed, outcome.FailReason)
		}

		if w.cfg.BeforeStepCommit != nil {
			w.cfg.BeforeStepCommit(claimed.ID, claimed.Epoch, nextSeq)
		}
		if err := taskCtx.Err(); err != nil {
			return err
		}

		// Step commit protocol: persist immutable snapshot to CAS BEFORE writing step_log.
		// Only the E3 control switch (EnableTestSwitches && WriteLogBeforeSnapshot)
		// reverses this order to reproduce I2 failure on crash.
		var (
			snapHash string
			rec      store.StepRecord
		)
		if w.cfg.EnableTestSwitches && w.cfg.WriteLogBeforeSnapshot {
			snapHash, err = cas.WorkspaceSnapshotHash(taskCtx, wsDir)
			if err != nil {
				return fmt.Errorf("compute snapshot hash: %w", err)
			}
			rec, err = w.cfg.Store.CommitStep(taskCtx, store.CommitStepInput{
				TaskID:       claimed.ID,
				Seq:          nextSeq,
				Epoch:        claimed.Epoch,
				SnapshotHash: snapHash,
				PrevHash:     prevHash,
				StateJSON:    outcome.StateJSON,
			})
			if err != nil {
				return err
			}
			if w.cfg.AfterLogBeforeSnapshot != nil {
				w.cfg.AfterLogBeforeSnapshot(claimed.ID, claimed.Epoch, nextSeq, snapHash)
			}
			if _, err = w.cfg.CAS.PutWorkspace(taskCtx, wsDir); err != nil {
				return fmt.Errorf("put snapshot after log: %w", err)
			}
		} else {
			snapHash, err = w.cfg.CAS.PutWorkspace(taskCtx, wsDir)
			if err != nil {
				return fmt.Errorf("put snapshot: %w", err)
			}
			if w.cfg.AfterSnapshotBeforeLog != nil {
				w.cfg.AfterSnapshotBeforeLog(claimed.ID, claimed.Epoch, nextSeq, snapHash)
			}
			rec, err = w.cfg.Store.CommitStep(taskCtx, store.CommitStepInput{
				TaskID:       claimed.ID,
				Seq:          nextSeq,
				Epoch:        claimed.Epoch,
				SnapshotHash: snapHash,
				PrevHash:     prevHash,
				StateJSON:    outcome.StateJSON,
			})
			if err != nil {
				// Ownership lost (fencing rejected) or duplicate step -> immediately stop.
				return err
			}
		}
		touchProgress()
		if w.cfg.AfterStepCommit != nil {
			w.cfg.AfterStepCommit(rec)
		}

		nextSeq++
		prevHash = rec.StepHash
		prevState = rec.StateJSON

		if outcome.Done {
			return w.cfg.Store.CompleteTask(taskCtx, claimed.ID, claimed.Epoch, verify.TaskSucceeded, "")
		}
	}
}
