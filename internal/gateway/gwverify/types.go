// Package gwverify provides G-M1 verification infrastructure for the production
// LLM Outbound Gateway: a 4-dimensional multi-key/quota-group Mock LLM server
// and an offline Q1-Q6 / L1-L2 invariant checker.
package gwverify

import (
	"encoding/json"
	"os"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

// Gateway tracking headers propagated alongside verify.Header* headers.
const (
	HeaderPriority    = "X-Harness-Priority"
	HeaderDeadline    = "X-Harness-Deadline"
	HeaderResID       = "X-Gateway-Res-ID"
	HeaderEstInputTok = "X-Gateway-Est-Input-Tokens"
	HeaderTraceID     = "X-Ds-Trace-Id"
)

// Priority levels defined by GD7 (interactive > ci > batch).
const (
	PriorityInteractive = "interactive"
	PriorityCI          = "ci"
	PriorityBatch       = "batch"
)

// Backpressure levels emitted by GD7 for Worker AdmissionOpen.
const (
	BackpressureGreen  = "green"
	BackpressureYellow = "yellow"
	BackpressureRed    = "red"
)

// QuotaGroupLimits records the effective 4D limits for a quota_group starting
// at EffectiveFrom. Multiple entries per quota_group represent dynamic upstream
// limit changes (e.g. GE2 mid-run 50% TPM drop).
type QuotaGroupLimits struct {
	QuotaGroup     string        `json:"quota_group"`
	Window         time.Duration `json:"window_ns"`
	RPM            int           `json:"rpm"`
	ITPM           int64         `json:"itpm"`
	OTPM           int64         `json:"otpm"`
	MaxConcurrency int           `json:"max_concurrency"`
	EffectiveFrom  time.Time     `json:"effective_from"`
}

// UpstreamRequestRecord is recorded by MultiDimMockLLM on every incoming
// /chat/completions request.
type UpstreamRequestRecord struct {
	RequestID            string            `json:"request_id"`
	TraceID              string            `json:"trace_id,omitempty"`
	ResID                string            `json:"res_id,omitempty"`
	ArrivedAt            time.Time         `json:"arrived_at"`
	CompletedAt          time.Time         `json:"completed_at"`
	KeyID                string            `json:"key_id,omitempty"`
	QuotaGroup           string            `json:"quota_group,omitempty"`
	Model                string            `json:"model,omitempty"`
	TaskID               string            `json:"task_id,omitempty"`
	StepSeq              int               `json:"step_seq,omitempty"`
	Epoch                int64             `json:"epoch,omitempty"`
	IntentID             string            `json:"intent_id,omitempty"`
	WorkerID             string            `json:"worker_id,omitempty"`
	Priority             string            `json:"priority,omitempty"`
	StatusCode           int               `json:"status_code"`
	RejectedByDim        string            `json:"rejected_by_dim,omitempty"`
	InputTokens          int64             `json:"input_tokens"`
	EstimatedInputTokens int64             `json:"estimated_input_tokens,omitempty"`
	OutputTokens         int64             `json:"output_tokens"`
	InFlightAtArrival    int               `json:"in_flight_at_arrival"`
	Latency              time.Duration     `json:"latency_ns"`
	Fault                string            `json:"fault,omitempty"`
	ResponseHeaders      map[string]string `json:"response_headers,omitempty"`
}

// GatewayRequestRecord captures Worker-to-Gateway handling for Q4, L1, and L2.
type GatewayRequestRecord struct {
	RequestID         string        `json:"request_id"`
	TaskID            string        `json:"task_id,omitempty"`
	StepSeq           int           `json:"step_seq,omitempty"`
	Epoch             int64         `json:"epoch,omitempty"`
	IntentID          string        `json:"intent_id,omitempty"`
	Priority          string        `json:"priority,omitempty"`
	ArrivedAt         time.Time     `json:"arrived_at"`
	DispatchedAt      *time.Time    `json:"dispatched_at,omitempty"`
	FinishedAt        time.Time     `json:"finished_at"`
	QueueWait         time.Duration `json:"queue_wait_ns"`
	StatusCode        int           `json:"status_code"`
	Fenced            bool          `json:"fenced,omitempty"`
	UpstreamUnknown   bool          `json:"upstream_unknown,omitempty"`
	BackpressureLevel string        `json:"backpressure_level,omitempty"`
	RetryAfter        time.Duration `json:"retry_after_ns,omitempty"`
	Attempts          int           `json:"attempts,omitempty"`
}

// ReservationRecord captures a single quota reservation lifecycle for Q6.
type ReservationRecord struct {
	ResID           string        `json:"res_id"`
	QuotaGroup      string        `json:"quota_group"`
	KeyID           string        `json:"key_id,omitempty"`
	ReservedAt      time.Time     `json:"reserved_at"`
	TTL             time.Duration `json:"ttl_ns"`
	ReservedITPM    int64         `json:"reserved_itpm"`
	ReservedOTPM    int64         `json:"reserved_otpm"`
	SettledAt       *time.Time    `json:"settled_at,omitempty"`
	SettlementCount int           `json:"settlement_count"`
	SettlementKind  string        `json:"settlement_kind,omitempty"` // settled_ok | refunded | unknown_conservative | expired
	ExpiredAt       *time.Time    `json:"expired_at,omitempty"`
}

// LeaseSnapshot captures the time interval during which a (TaskID, Epoch) pair
// held an active lease in MySQL, used by Q4 outbound fencing checks.
type LeaseSnapshot struct {
	TaskID     string           `json:"task_id"`
	Epoch      int64            `json:"epoch"`
	State      verify.TaskState `json:"state"`
	ValidFrom  time.Time        `json:"valid_from"`
	ValidUntil time.Time        `json:"valid_until"`
}

// GatewayEvidence is the complete offline artifact verified by CheckGatewayInvariants.
type GatewayEvidence struct {
	UpstreamRequests []UpstreamRequestRecord `json:"upstream_requests"`
	GatewayRequests  []GatewayRequestRecord  `json:"gateway_requests"`
	Reservations     []ReservationRecord     `json:"reservations"`
	Tasks            []verify.TaskRecord     `json:"tasks,omitempty"`
	Intents          []verify.IntentRecord   `json:"intents,omitempty"`
	LeaseSnapshots   []LeaseSnapshot         `json:"lease_snapshots,omitempty"`
	LimitHistory     []QuotaGroupLimits      `json:"limit_history,omitempty"`
	RunEnd           time.Time               `json:"run_end,omitempty"`
}

// SaveGatewayEvidence writes GatewayEvidence as canonical JSON.
func SaveGatewayEvidence(path string, ev GatewayEvidence) error {
	raw, err := json.MarshalIndent(ev, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o600)
}

// LoadGatewayEvidence reads GatewayEvidence from a JSON file.
func LoadGatewayEvidence(path string) (GatewayEvidence, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return GatewayEvidence{}, err
	}
	var ev GatewayEvidence
	if err := json.Unmarshal(raw, &ev); err != nil {
		return GatewayEvidence{}, err
	}
	return ev, nil
}
