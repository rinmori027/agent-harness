// Package verify provides M1 verification infrastructure for distributed task
// execution: Mock LLM server, Mock External PR server, programmable Go TCP
// fault proxy, and offline I1-I6 invariant checker.
package verify

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// Tracking HTTP headers propagated by workers so mock services record exact
// ownership and intent provenance on every external request.
const (
	HeaderTaskID   = "X-Harness-Task-ID"
	HeaderStepSeq  = "X-Harness-Step-Seq"
	HeaderEpoch    = "X-Harness-Epoch"
	HeaderIntentID = "X-Harness-Intent-ID"
	HeaderWorkerID = "X-Harness-Worker-ID"
)

// TaskState mirrors the 5-state lifecycle in docs/distributed/SPEC.md.
type TaskState string

const (
	TaskPending     TaskState = "pending"
	TaskLeased      TaskState = "leased"
	TaskSucceeded   TaskState = "succeeded"
	TaskFailed      TaskState = "failed"
	TaskQuarantined TaskState = "quarantined"
)

// IsTerminal reports whether the task has reached a terminal state (I5).
func (s TaskState) IsTerminal() bool {
	return s == TaskSucceeded || s == TaskFailed || s == TaskQuarantined
}

// EffectKind classifies external side effects recorded in the intents table.
type EffectKind string

const (
	EffectLLM      EffectKind = "llm_call"
	EffectSubmitPR EffectKind = "submit_pr"
)

// IntentStatus tracks whether an external side effect has recorded its result.
type IntentStatus string

const (
	IntentPending   IntentStatus = "pending"
	IntentCompleted IntentStatus = "completed"
	IntentFailed    IntentStatus = "failed"
)

// TaskRecord is the offline snapshot of a row in the tasks table.
type TaskRecord struct {
	ID             string     `json:"id"`
	State          TaskState  `json:"state"`
	Owner          string     `json:"owner,omitempty"`
	Epoch          int64      `json:"epoch"`
	LastSeq        int        `json:"last_seq"`
	Attempts       int        `json:"attempts"`
	OwnerLostCount int        `json:"owner_lost_count"`
	Deadline       time.Time  `json:"deadline"`
	CreatedAt      time.Time  `json:"created_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
}

// StepLogRecord is the offline snapshot of a row in step_log.
type StepLogRecord struct {
	TaskID       string    `json:"task_id"`
	Seq          int       `json:"seq"`
	Epoch        int64     `json:"epoch"`
	SnapshotHash string    `json:"snapshot_hash"`
	PrevHash     string    `json:"prev_hash"`
	StepHash     string    `json:"step_hash"`
	CommittedAt  time.Time `json:"committed_at"`
}

// IntentRecord is the offline snapshot of a row in intents.
// Uniqueness is enforced on (task_id, seq, effect_kind).
type IntentRecord struct {
	ID          string       `json:"id"`
	TaskID      string       `json:"task_id"`
	Seq         int          `json:"seq"`
	Epoch       int64        `json:"epoch"`
	EffectKind  EffectKind   `json:"effect_kind"`
	Status      IntentStatus `json:"status"`
	ResultHash  string       `json:"result_hash,omitempty"`
	CreatedAt   time.Time    `json:"created_at"`
	CompletedAt *time.Time   `json:"completed_at,omitempty"`
}

// LLMRequestRecord is recorded by Mock LLM on every incoming /chat/completions request.
type LLMRequestRecord struct {
	RequestID  string        `json:"request_id"`
	ArrivedAt  time.Time     `json:"arrived_at"`
	TaskID     string        `json:"task_id"`
	StepSeq    int           `json:"step_seq"`
	Epoch      int64         `json:"epoch"`
	IntentID   string        `json:"intent_id"`
	WorkerID   string        `json:"worker_id,omitempty"`
	StatusCode int           `json:"status_code"`
	Tokens     int64         `json:"tokens"`
	Latency    time.Duration `json:"latency_ns"`
	Fault      string        `json:"fault,omitempty"`
}

// PRRecord represents an actual PR created in Mock External PR service.
type PRRecord struct {
	ID             string    `json:"id"`
	Branch         string    `json:"branch"`
	TaskID         string    `json:"task_id"`
	Seq            int       `json:"seq"`
	Epoch          int64     `json:"epoch"`
	IntentID       string    `json:"intent_id"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	Title          string    `json:"title,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	VisibleAt      time.Time `json:"visible_at"`
}

// PRCreateAttempt records every POST /prs call received by Mock External PR service.
type PRCreateAttempt struct {
	AttemptID        string    `json:"attempt_id"`
	ArrivedAt        time.Time `json:"arrived_at"`
	Branch           string    `json:"branch"`
	TaskID           string    `json:"task_id"`
	Seq              int       `json:"seq"`
	Epoch            int64     `json:"epoch"`
	IntentID         string    `json:"intent_id"`
	IdempotencyKey   string    `json:"idempotency_key,omitempty"`
	CreateIfNotExist bool      `json:"create_if_not_exists,omitempty"`
	CreatedNew       bool      `json:"created_new"`
	PRID             string    `json:"pr_id,omitempty"`
	Fault            string    `json:"fault,omitempty"`
}

// PRQueryRecord records every GET /prs?branch=... call received by Mock External PR service.
type PRQueryRecord struct {
	ArrivedAt    time.Time `json:"arrived_at"`
	Branch       string    `json:"branch"`
	VisibleCount int       `json:"visible_count"`
	HiddenCount  int       `json:"hidden_count"`
}

// WorkspaceCheckRecord records an offline/post-recovery verification of I2:
// comparing the restored workspace digest against the latest committed snapshot_hash.
type WorkspaceCheckRecord struct {
	TaskID            string `json:"task_id"`
	CommittedSeq      int    `json:"committed_seq"`
	CommittedHash     string `json:"committed_hash"`
	SnapshotExists    bool   `json:"snapshot_exists"`
	RestoredWorkspace string `json:"restored_workspace_hash"`
}

// TakeoverRecord captures an observed failover for I6 latency checks.
type TakeoverRecord struct {
	TaskID         string    `json:"task_id"`
	OldOwner       string    `json:"old_owner"`
	NewOwner       string    `json:"new_owner"`
	OldEpoch       int64     `json:"old_epoch"`
	NewEpoch       int64     `json:"new_epoch"`
	FaultAt        time.Time `json:"fault_at"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
	ReclaimedAt    time.Time `json:"reclaimed_at"`
}

// RunEvidence is the complete offline artifact inspected by the I1-I6 checker.
type RunEvidence struct {
	Tasks           []TaskRecord           `json:"tasks"`
	StepLogs        []StepLogRecord        `json:"step_logs"`
	Intents         []IntentRecord         `json:"intents"`
	LLMRequests     []LLMRequestRecord     `json:"llm_requests"`
	PRCreates       []PRCreateAttempt      `json:"pr_creates"`
	PRRecords       []PRRecord             `json:"pr_records"`
	WorkspaceChecks []WorkspaceCheckRecord `json:"workspace_checks"`
	Takeovers       []TakeoverRecord       `json:"takeovers"`
	// KnownSnapshots, if non-nil, lists all snapshot hashes present in CAS storage
	// so I2 can detect step_log rows referencing missing snapshots.
	KnownSnapshots map[string]bool `json:"known_snapshots,omitempty"`
}

// SaveEvidence writes RunEvidence as canonical JSON to path.
func SaveEvidence(path string, ev RunEvidence) error {
	raw, err := json.MarshalIndent(ev, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o600)
}

// LoadEvidence reads RunEvidence from a JSON file.
func LoadEvidence(path string) (RunEvidence, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return RunEvidence{}, err
	}
	var ev RunEvidence
	if err := json.Unmarshal(raw, &ev); err != nil {
		return RunEvidence{}, err
	}
	return ev, nil
}

// Clock provides current time so workers and tests can inject clock drift
// offsets (per SPEC fault model) without changing host wall clocks.
type Clock interface {
	Now() time.Time
}

// OffsetClock returns time.Now().Add(offset). Safe for concurrent reads/updates.
type OffsetClock struct {
	mu     sync.RWMutex
	offset time.Duration
}

// NewOffsetClock creates a wall clock shifted by offset.
func NewOffsetClock(offset time.Duration) *OffsetClock {
	return &OffsetClock{offset: offset}
}

func (c *OffsetClock) Now() time.Time {
	c.mu.RLock()
	off := c.offset
	c.mu.RUnlock()
	return time.Now().UTC().Add(off)
}

func (c *OffsetClock) SetOffset(offset time.Duration) {
	c.mu.Lock()
	c.offset = offset
	c.mu.Unlock()
}
