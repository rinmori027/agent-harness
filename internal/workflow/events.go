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
	EventContractFeedback   EventType = "contract_feedback"
	EventModelCallAdmitted  EventType = "model_call_admitted"
	EventUnitStarted        EventType = "unit_started"
	EventUnitCompleted      EventType = "unit_completed"
	EventInterfacePublished EventType = "interface_published"
	EventFeedbackExposed    EventType = "feedback_exposed"
	EventAuditSampled       EventType = "audit_sampled"
	EventAuditRecorded      EventType = "audit_recorded"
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
	// Unit groups agent-managed nodes that one agent session edits together.
	// Empty means the node is its own unit.
	Unit string `json:"unit,omitempty"`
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
	// Speculative starts the node before all its upstreams are final, pinned to
	// their published interfaces / provisional artifacts (a consistent cut).
	Speculative bool `json:"speculative,omitempty"`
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
	FeedbackLiterals []string `json:"feedback_literals,omitempty"`
	RepoID           string   `json:"repo_id"`
	Attempt          int      `json:"attempt"`
	Round            int      `json:"round"`
	Passed           bool     `json:"passed"`
	EvidenceRef      string   `json:"evidence_ref,omitempty"`
	Feedback         string   `json:"feedback,omitempty"`
	FailedGates      []string `json:"failed_gates,omitempty"`
	GoWorkDisabled   bool     `json:"gowork_disabled,omitempty"`
	DurationMs       int64    `json:"duration_ms,omitempty"`
}

// NodeVerifiedPayload marks an attempt as verified with its resulting CAS artifact.
// If DownstreamImpacts are provided (e.g. an AgentManaged library produced a new
// artifact), verified downstreams automatically transition to reverify_required.
type NodeVerifiedPayload struct {
	ConfirmationImpacts []*ImpactSummary          `json:"confirmation_impacts,omitempty"`
	EvidenceKind        string                    `json:"evidence_kind,omitempty"`
	BehaviorEvidenceRef string                    `json:"behavior_evidence_ref,omitempty"`
	RepoID              string                    `json:"repo_id"`
	Attempt             int                       `json:"attempt"`
	ArtifactID          string                    `json:"artifact_id"`
	EvidenceRef         string                    `json:"evidence_ref,omitempty"`
	DownstreamImpacts   map[string]*ImpactSummary `json:"downstream_impacts,omitempty"`
	// APIDigest is the exported-API digest of ArtifactID (optional).
	APIDigest string `json:"api_digest,omitempty"`
	// EvidenceCovered: a behavior-graded impact was confirmed by tests that
	// executed every changed function the node reaches.
	EvidenceCovered bool `json:"evidence_covered,omitempty"`
	// FixedExamples lists non-resampleable fixed examples (e.g. hidden frozen
	// tests) that this verification verdict relied on (checked by invariant I10).
	FixedExamples []string `json:"fixed_examples,omitempty"`
	// RiskTier and EvidenceBundleRef record residual-risk triage metadata.
	RiskTier          string `json:"risk_tier,omitempty"`
	EvidenceBundleRef string `json:"evidence_bundle_ref,omitempty"`
}

// InterfacePublishedPayload publishes a running attempt's exported interface:
// a compiling snapshot downstreams may speculatively build against.
type InterfacePublishedPayload struct {
	RepoID     string `json:"repo_id"`
	Attempt    int    `json:"attempt"`
	ArtifactID string `json:"artifact_id"`
	APIDigest  string `json:"api_digest,omitempty"`
}

// NodeNeedsAttentionPayload holds a node for human review (e.g. green reverify
// with non-empty static semantic risk intersection, I10 leakage, or high risk tier).
type NodeNeedsAttentionPayload struct {
	EvidenceKind        string `json:"evidence_kind,omitempty"`
	BehaviorEvidenceRef string `json:"behavior_evidence_ref,omitempty"`
	RepoID              string `json:"repo_id"`
	Attempt             int    `json:"attempt"`
	ArtifactID          string `json:"artifact_id"`
	Reason              string `json:"reason"`
	// EvidenceMissing: green, but the tests never executed changed upstream
	// behavior the node reaches.
	EvidenceMissing   bool   `json:"evidence_missing,omitempty"`
	RiskTier          string `json:"risk_tier,omitempty"`
	EvidenceBundleRef string `json:"evidence_bundle_ref,omitempty"`
}

// NodeReverifyFailedPayload marks a reverify_required attempt as stale so an
// Agent repair session will run on the next dispatch.
type NodeReverifyFailedPayload struct {
	RepoID   string `json:"repo_id"`
	Attempt  int    `json:"attempt"`
	Feedback string `json:"feedback,omitempty"`
}

// NodeBlockedPayload records an upstream or specification gap reported by an Agent or Gate.
type NodeBlockedPayload struct {
	RepoID  string `json:"repo_id"`
	Attempt int    `json:"attempt"`
	Reason  string `json:"reason"`
	// GapKind distinguishes "upstream_gap" (default) from "spec_gap".
	GapKind string `json:"gap_kind,omitempty"`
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
	SpecEvidence   string `json:"spec_evidence,omitempty"`
	ManualReview   bool   `json:"manual_review,omitempty"`
	ReleaseAttempt int    `json:"release_attempt"`
	FailedRepoID   string `json:"failed_repo_id,omitempty"`
	Reason         string `json:"reason"`
}

// ReleaseCompletedPayload commits the release and transitions nodes to ready_to_merge.
type ReleaseCompletedPayload struct {
	ReleaseAttempt int              `json:"release_attempt"`
	ContractMatrix *ContractSummary `json:"contract_matrix,omitempty"`
}

// ContractFeedbackPayload returns a verified node to stale with sanitized
// cross-service black-box contract failure diagnostics so the coordinator can
// run an incremental repair round automatically.
type ContractFeedbackPayload struct {
	RepoID   string `json:"repo_id"`
	Edge     string `json:"edge"`
	Feedback string `json:"feedback"`
}

// ModelCallAdmittedPayload durably records that one model request of a running
// node attempt was admitted against the ChangeSet-wide call budget. It is
// appended BEFORE the provider is called, so a crash can only over-count (a
// call admitted but never sent), never under-count.
type ModelCallAdmittedPayload struct {
	RepoID  string `json:"repo_id"`
	Attempt int    `json:"attempt"`
}

// FeedbackExposedPayload records that results of one or more non-resampleable
// fixed examples were surfaced to an agent during a node attempt. Exposure
// accumulates across the node's entire lineage (all attempts) for invariant I10.
type FeedbackExposedPayload struct {
	RepoID      string   `json:"repo_id"`
	Attempt     int      `json:"attempt"`
	Examples    []string `json:"examples"`
	Granularity string   `json:"granularity,omitempty"` // e.g. "none", "names_only", "full"
}

// AuditSampledPayload records that an auto-approved node artifact was randomly
// selected for human sampling audit to continuously calibrate residual risk.
type AuditSampledPayload struct {
	RepoID     string  `json:"repo_id"`
	ArtifactID string  `json:"artifact_id"`
	RiskTier   string  `json:"risk_tier"`
	SampleRate float64 `json:"sample_rate"`
	Seed       int64   `json:"seed,omitempty"`
}

// AuditRecordedPayload records the human auditor's verdict on a sampled artifact.
type AuditRecordedPayload struct {
	RepoID     string `json:"repo_id"`
	ArtifactID string `json:"artifact_id"`
	Auditor    string `json:"auditor"`
	Passed     bool   `json:"passed"`
	Note       string `json:"note,omitempty"`
}

// ChangeSetCanceledPayload cancels the ChangeSet cleanly.
type ChangeSetCanceledPayload struct {
	Reason string `json:"reason,omitempty"`
}

// UnitStartedPayload atomically starts every member of a multi-repo work unit
// under one shared attempt number. PinnedUpstreams carries, per member, the
// active artifacts of its dependencies OUTSIDE the unit (intra-unit
// dependencies are co-edited and are re-pinned at completion).
type UnitStartedPayload struct {
	UnitID          string                       `json:"unit_id"`
	Attempt         int                          `json:"attempt"`
	ReverifyOnly    bool                         `json:"reverify_only,omitempty"`
	PinnedUpstreams map[string]map[string]string `json:"pinned_upstreams,omitempty"`
	Speculative     bool                         `json:"speculative,omitempty"`
}

// UnitMemberOutcome is one member's terminal result inside UnitCompletedPayload.
type UnitMemberOutcome struct {
	ConfirmationImpacts []*ImpactSummary          `json:"confirmation_impacts,omitempty"`
	EvidenceKind        string                    `json:"evidence_kind,omitempty"`
	BehaviorEvidenceRef string                    `json:"behavior_evidence_ref,omitempty"`
	RepoID              string                    `json:"repo_id"`
	Status              NodeStatus                `json:"status"`
	ArtifactID          string                    `json:"artifact_id,omitempty"`
	EvidenceRef         string                    `json:"evidence_ref,omitempty"`
	Reason              string                    `json:"reason,omitempty"`
	GapKind             string                    `json:"gap_kind,omitempty"`
	Feedback            string                    `json:"feedback,omitempty"`
	DownstreamImpacts   map[string]*ImpactSummary `json:"downstream_impacts,omitempty"`
	APIDigest           string                    `json:"api_digest,omitempty"`
	EvidenceCovered     bool                      `json:"evidence_covered,omitempty"`
	EvidenceMissing     bool                      `json:"evidence_missing,omitempty"`
	FixedExamples       []string                  `json:"fixed_examples,omitempty"`
	RiskTier            string                    `json:"risk_tier,omitempty"`
	EvidenceBundleRef   string                    `json:"evidence_bundle_ref,omitempty"`
}

// UnitCompletedPayload atomically records the terminal outcome of every member
// of a work unit attempt, so no member is ever left running alone.
type UnitCompletedPayload struct {
	UnitID  string              `json:"unit_id"`
	Attempt int                 `json:"attempt"`
	Members []UnitMemberOutcome `json:"members"`
}
