package workflow

import (
	"encoding/json"
	"fmt"
	"time"
)

// EventType identifies a state transition in the ChangeSet journal.
type EventType string

const (
	EventChangeSetCreated   EventType = "changeset_created"
	EventBaselineCaptured   EventType = "baseline_captured"
	EventUpstreamIngested   EventType = "upstream_ingested"
	EventNodeStarted        EventType = "node_started"
	EventNodeCheckpointed   EventType = "node_checkpointed"
	EventNodeGateReported   EventType = "node_gate_reported"
	EventNodeVerified       EventType = "node_verified"
	EventNodeNeedsAttention EventType = "node_needs_attention"
	EventNodeReverifyFailed EventType = "node_reverify_failed"
	EventNodeBlocked        EventType = "node_blocked"
	EventNodeFailed         EventType = "node_failed"
	EventReviewApproved     EventType = "review_approved"
	EventReviewRejected     EventType = "review_rejected"
	EventGapResolved        EventType = "gap_resolved"
	EventMainAdvanced       EventType = "main_advanced"
	EventReleaseStarted     EventType = "release_started"
	EventReleaseNodePassed  EventType = "release_node_passed"
	EventReleaseFailed      EventType = "release_failed"
	EventReleaseCompleted   EventType = "release_completed"
	EventDeliveryRecorded   EventType = "delivery_recorded"
	EventDeliveryFailed     EventType = "delivery_failed"
	EventChangeSetCanceled  EventType = "changeset_canceled"
)

// Event is an immutable record stored in the ChangeSet journal.
type Event struct {
	Version   int             `json:"version"`
	Seq       uint64          `json:"seq"`
	Type      EventType       `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}

// NewEvent constructs an Event with marshaled JSON payload.
func NewEvent(evType EventType, payload any) (Event, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Event{}, fmt.Errorf("marshal %s payload: %w", evType, err)
	}
	return Event{
		Version:   SchemaVersion,
		Type:      evType,
		Timestamp: time.Now().UTC(),
		Payload:   raw,
	}, nil
}

// DecodePayload unmarshals an event's payload into dst.
func (e Event) DecodePayload(dst any) error {
	if err := json.Unmarshal(e.Payload, dst); err != nil {
		return fmt.Errorf("decode %s payload: %w", e.Type, err)
	}
	return nil
}

// NodeInitSpec defines a repository node in ChangeSetCreatedPayload.
type NodeInitSpec struct {
	RepoID           string   `json:"repo_id"`
	Kind             NodeKind `json:"kind"`
	Deps             []string `json:"deps,omitempty"`
	TransitiveDeps   []string `json:"transitive_deps,omitempty"`
	RuntimeDeps      []string `json:"runtime_deps,omitempty"`
	InitialArtifact  string   `json:"initial_artifact,omitempty"`
	BaselineCommit   string   `json:"baseline_commit,omitempty"`
	BaselineArtifact string   `json:"baseline_artifact,omitempty"`
}

// ChangeSetCreatedPayload initializes the ChangeSet DAG.
type ChangeSetCreatedPayload struct {
	ChangeSetID string         `json:"changeset_id"`
	SpecDigest  string         `json:"spec_digest,omitempty"`
	TopoOrder   []string       `json:"topo_order"`
	Nodes       []NodeInitSpec `json:"nodes"`
}

// BaselineCapturedPayload durably persists a node's baseline commit, artifact,
// and baseline passing test set so crash recovery stays fail-closed.
type BaselineCapturedPayload struct {
	RepoID           string   `json:"repo_id"`
	BaselineCommit   string   `json:"baseline_commit,omitempty"`
	BaselineArtifact string   `json:"baseline_artifact"`
	BaselinePassed   []string `json:"baseline_passed"`
}

// UpstreamIngestedPayload updates an External upstream node's active artifact
// and propagates reverify_required + ImpactSummary to downstream nodes.
type UpstreamIngestedPayload struct {
	RepoID            string                    `json:"repo_id"`
	ArtifactID        string                    `json:"artifact_id"`
	DownstreamImpacts map[string]*ImpactSummary `json:"downstream_impacts,omitempty"`
}

// NodeStartedPayload claims a ready node, increments its Attempt, and pins
// the exact upstream artifact versions visible to this attempt.
type NodeStartedPayload struct {
	RepoID          string            `json:"repo_id"`
	Attempt         int               `json:"attempt"`
	ReverifyOnly    bool              `json:"reverify_only,omitempty"`
	PinnedUpstreams map[string]string `json:"pinned_upstreams,omitempty"`
}

// NodeCheckpointedPayload durably binds workspace CAS + Continuation CAS +
// optional compaction checkpoint CAS at a safe execution boundary.
type NodeCheckpointedPayload struct {
	RepoID          string `json:"repo_id"`
	Attempt         int    `json:"attempt"`
	Round           int    `json:"round"`
	Phase           string `json:"phase"`
	WorkspaceCAS    string `json:"workspace_cas"`
	ContinuationCAS string `json:"continuation_cas"`
	CompactionCAS   string `json:"compaction_cas,omitempty"`
}

// NodeGateReportedPayload records the result of a gate run for a node attempt.
type NodeGateReportedPayload struct {
	RepoID         string   `json:"repo_id"`
	Attempt        int      `json:"attempt"`
	Round          int      `json:"round"`
	Passed         bool     `json:"passed"`
	EvidenceRef    string   `json:"evidence_ref,omitempty"`
	Feedback       string   `json:"feedback,omitempty"`
	FailedGates    []string `json:"failed_gates,omitempty"`
	GoWorkDisabled bool     `json:"gowork_disabled,omitempty"`
}

// NodeVerifiedPayload marks an attempt as verified with its resulting CAS artifact.
// If DownstreamImpacts are provided (e.g. an AgentManaged library produced a new
// artifact), verified downstreams automatically transition to reverify_required.
type NodeVerifiedPayload struct {
	RepoID            string                    `json:"repo_id"`
	Attempt           int                       `json:"attempt"`
	ArtifactID        string                    `json:"artifact_id"`
	EvidenceRef       string                    `json:"evidence_ref,omitempty"`
	DownstreamImpacts map[string]*ImpactSummary `json:"downstream_impacts,omitempty"`
}

// NodeNeedsAttentionPayload holds a node for human review (e.g. green reverify
// with non-empty static semantic risk intersection).
type NodeNeedsAttentionPayload struct {
	RepoID     string `json:"repo_id"`
	Attempt    int    `json:"attempt"`
	ArtifactID string `json:"artifact_id"`
	Reason     string `json:"reason"`
}

// NodeReverifyFailedPayload marks a reverify_required attempt as stale so an
// Agent repair session will run on the next dispatch.
type NodeReverifyFailedPayload struct {
	RepoID   string `json:"repo_id"`
	Attempt  int    `json:"attempt"`
	Feedback string `json:"feedback,omitempty"`
}

// NodeBlockedPayload records an upstream gap reported by an Agent or Gate.
type NodeBlockedPayload struct {
	RepoID  string `json:"repo_id"`
	Attempt int    `json:"attempt"`
	Reason  string `json:"reason"`
}

// NodeFailedPayload marks a node attempt as fatally failed.
type NodeFailedPayload struct {
	RepoID  string `json:"repo_id"`
	Attempt int    `json:"attempt"`
	Reason  string `json:"reason"`
}

// ReviewApprovedPayload is a human review exit promoting needs_attention -> verified.
type ReviewApprovedPayload struct {
	RepoID   string `json:"repo_id"`
	Reviewer string `json:"reviewer,omitempty"`
	Note     string `json:"note,omitempty"`
}

// ReviewRejectedPayload is a human review exit sending a node back to stale with feedback.
type ReviewRejectedPayload struct {
	RepoID   string `json:"repo_id"`
	Reviewer string `json:"reviewer,omitempty"`
	Feedback string `json:"feedback"`
}

// GapResolvedPayload is a human exit unblocking a blocked node so it re-enters stale.
type GapResolvedPayload struct {
	RepoID string `json:"repo_id"`
	Note   string `json:"note,omitempty"`
}

// MainAdvancedPayload invalidates affected nodes when base/main advances externally.
type MainAdvancedPayload struct {
	RepoID        string `json:"repo_id"`
	NewBaseCommit string `json:"new_base_commit"`
}

// ReleaseStartedPayload begins transactional GOWORK=off release verification.
type ReleaseStartedPayload struct {
	Version string `json:"version"`
}

// ReleaseNodePassedPayload records one node passing predictive GOWORK=off verification.
type ReleaseNodePassedPayload struct {
	RepoID             string `json:"repo_id"`
	ReleaseAttempt     int    `json:"release_attempt"`
	ArtifactID         string `json:"artifact_id"`
	PublishedVersion   string `json:"published_version,omitempty"`
	BaselineResolution string `json:"baseline_resolution,omitempty"`
	EvidenceRef        string `json:"evidence_ref,omitempty"`
}

// ReleaseFailedPayload aborts the in-flight release and rolls back releasing nodes.
type ReleaseFailedPayload struct {
	ReleaseAttempt int    `json:"release_attempt"`
	FailedRepoID   string `json:"failed_repo_id,omitempty"`
	Reason         string `json:"reason"`
}

// ReleaseCompletedPayload commits the release and transitions nodes to ready_to_merge.
type ReleaseCompletedPayload struct {
	ReleaseAttempt int              `json:"release_attempt"`
	ContractMatrix *ContractSummary `json:"contract_matrix,omitempty"`
}

// DeliveryRecordedPayload records an observed external delivery state change
// on the Forge (draft push, ready push, demote-to-draft, or close).
type DeliveryRecordedPayload struct {
	RepoID     string        `json:"repo_id"`
	Phase      DeliveryPhase `json:"phase"` // "draft" | "ready" | "closed"
	PRID       string        `json:"pr_id,omitempty"`
	PRURL      string        `json:"pr_url,omitempty"`
	Branch     string        `json:"branch,omitempty"`
	HeadSHA    string        `json:"head_sha,omitempty"`
	ArtifactID string        `json:"artifact_id,omitempty"`
}

// DeliveryFailedPayload durably records a transient external delivery failure
// and backoff schedule so delivery errors stay decoupled from DAG scheduling.
type DeliveryFailedPayload struct {
	RepoID      string    `json:"repo_id"`
	Action      string    `json:"action"`
	Error       string    `json:"error"`
	NextRetryAt time.Time `json:"next_retry_at"`
}

// ChangeSetCanceledPayload cancels the ChangeSet cleanly.
type ChangeSetCanceledPayload struct {
	Reason string `json:"reason,omitempty"`
}
