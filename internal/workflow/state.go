// Package workflow defines the pure, deterministic ChangeSet state machine,
// invariant checks, and append-only FileJournal. External PR delivery is kept
// strictly outside the workflow kernel as a stateless adapter.
package workflow

import (
	"maps"
	"slices"
	"time"
)

// SchemaVersion identifies the wire format of workflow State and Events.
const SchemaVersion = 1

// SpecNodeID is the reserved external DAG node ID representing the frozen ChangeSpec.
const SpecNodeID = "changespec"

// NodeKind distinguishes externally maintained upstream repos from Agent-managed repos.
type NodeKind string

const (
	KindExternal     NodeKind = "external"
	KindAgentManaged NodeKind = "agent_managed"
)

// NodeStatus enumerates the lifecycle states of a single repository node.
type NodeStatus string

const (
	StatusPending          NodeStatus = "pending"
	StatusRunning          NodeStatus = "running"
	StatusVerified         NodeStatus = "verified"
	StatusNeedsAttention   NodeStatus = "needs_attention"
	StatusReverifyRequired NodeStatus = "reverify_required"
	StatusStale            NodeStatus = "stale"
	StatusBlocked          NodeStatus = "blocked"
	StatusFailed           NodeStatus = "failed"
	StatusReleasing        NodeStatus = "releasing"
	StatusReadyToMerge     NodeStatus = "ready_to_merge"
	// StatusProvisional: the node passed its (compile-level) gates against a
	// SPECULATIVE upstream basis (an upstream's published interface or another
	// provisional artifact). It is never releasable; it is settled into
	// reverify_required once every upstream it depends on is final.
	StatusProvisional NodeStatus = "provisional"
)

// ChangeSetStatus is the aggregate status of a ChangeSet workflow.
type ChangeSetStatus string

const (
	ChangeSetActive    ChangeSetStatus = "active"
	ChangeSetReleasing ChangeSetStatus = "releasing"
	ChangeSetCompleted ChangeSetStatus = "completed"
	ChangeSetCanceled  ChangeSetStatus = "canceled"
)

// ImpactSummary records static exported API/constant diff intersection between
// an upstream revision and a downstream node (heuristic risk hint).
type ImpactSummary struct {
	UpstreamRepoID     string   `json:"upstream_repo_id"`
	UpstreamArtifactID string   `json:"upstream_artifact_id"`
	ChangedSymbols     []string `json:"changed_symbols,omitempty"`
	ReferencedSymbols  []string `json:"referenced_symbols,omitempty"`
	HasSemanticRisk    bool     `json:"has_semantic_risk"`
	Summary            string   `json:"summary,omitempty"`

	// Graded invalidation (spec.invalidation = graded); empty Grade means the
	// conservative legacy summary above.
	Grade ImpactGrade `json:"grade,omitempty"`
	// BehaviorReached lists upstream symbols whose DEFINITION changed and that
	// the downstream's non-test code can reach (across repos).
	BehaviorReached []string `json:"behavior_reached,omitempty"`
	// EvidenceTargets are the functions the downstream's tests must execute for
	// a green re-verification to count as evidence about the changed behavior.
	ReplayBases     map[string]string `json:"replay_bases,omitempty"`
	EvidenceKind    string            `json:"evidence_kind,omitempty"`
	EvidenceTargets []string          `json:"evidence_targets,omitempty"`
	// Paths explain the reach (downstream symbol -> ... -> changed symbol).
	Paths []string `json:"paths,omitempty"`
	// Cutoff asks the kernel to re-pin a verified downstream WITHOUT
	// re-verification (grade none: nothing the downstream can reach changed).
	Cutoff bool `json:"cutoff,omitempty"`
}

// ImpactGrade classifies what an upstream change means for one downstream.
type ImpactGrade string

const (
	// GradeNone: no changed upstream symbol is reachable from the downstream.
	GradeNone ImpactGrade = "none"
	// GradeAPI: only exported signatures the downstream uses changed (the
	// compiler and the gates are sufficient evidence).
	GradeAPI ImpactGrade = "api"
	// GradeBehavior: a changed definition (body / value) is reachable; a green
	// re-verification only counts if the tests executed the changed code.
	GradeBehavior ImpactGrade = "behavior"
	// GradeUnknown: the analysis failed (fail-closed: human review on green).
	GradeUnknown ImpactGrade = "unknown"
)

func gradeRank(g ImpactGrade) int {
	switch g {
	case GradeNone:
		return 1
	case GradeAPI:
		return 2
	case GradeBehavior:
		return 3
	case GradeUnknown:
		return 4
	}
	return 0
}

func cloneImpact(in *ImpactSummary) *ImpactSummary {
	if in == nil {
		return nil
	}
	cp := *in
	cp.ChangedSymbols = slices.Clone(in.ChangedSymbols)
	cp.ReferencedSymbols = slices.Clone(in.ReferencedSymbols)
	cp.BehaviorReached = slices.Clone(in.BehaviorReached)
	cp.ReplayBases = maps.Clone(in.ReplayBases)
	cp.EvidenceTargets = slices.Clone(in.EvidenceTargets)
	cp.Paths = slices.Clone(in.Paths)
	return &cp
}

func unionSorted(a, b []string) []string {
	out := append(slices.Clone(a), b...)
	slices.Sort(out)
	return slices.Compact(out)
}

// mergeImpact accumulates several upstream changes that land before the
// downstream is re-verified (the most severe grade wins; evidence obligations
// add up). It never drops an earlier obligation.
func mergeImpact(prev, next *ImpactSummary) *ImpactSummary {
	if prev == nil {
		return cloneImpact(next)
	}
	if next == nil {
		return cloneImpact(prev)
	}
	m := cloneImpact(next)
	m.ChangedSymbols = unionSorted(prev.ChangedSymbols, next.ChangedSymbols)
	m.ReferencedSymbols = unionSorted(prev.ReferencedSymbols, next.ReferencedSymbols)
	m.BehaviorReached = unionSorted(prev.BehaviorReached, next.BehaviorReached)
	m.EvidenceTargets = unionSorted(prev.EvidenceTargets, next.EvidenceTargets)
	m.Paths = unionSorted(prev.Paths, next.Paths)
	m.HasSemanticRisk = prev.HasSemanticRisk || next.HasSemanticRisk
	if gradeRank(prev.Grade) > gradeRank(next.Grade) {
		m.Grade = prev.Grade
	}
	if gradeRank(prev.Grade) > gradeRank(next.Grade) {
		m.EvidenceKind = prev.EvidenceKind
	}
	if len(prev.ReplayBases) > 0 {
		if m.ReplayBases == nil {
			m.ReplayBases = map[string]string{}
		}
		maps.Copy(m.ReplayBases, prev.ReplayBases)
		m.EvidenceKind = "differential"
	}
	m.Cutoff = false
	if prev.Summary != "" && prev.Summary != next.Summary {
		m.Summary = prev.Summary + "; " + next.Summary
	}
	return m
}

// CutoffRecord documents an early cutoff: a verified node re-pinned from one
// upstream artifact to another without re-verification, because nothing it
// can reach changed.
type CutoffRecord struct {
	EvidenceKind string `json:"evidence_kind,omitempty"`
	Upstream     string `json:"upstream"`
	From         string `json:"from"`
	To           string `json:"to"`
}

// InvalidationStats counts graded-invalidation outcomes.
type InvalidationStats struct {
	GradeNone       int `json:"grade_none"`
	GradeAPI        int `json:"grade_api"`
	GradeBehavior   int `json:"grade_behavior"`
	GradeUnknown    int `json:"grade_unknown"`
	EarlyCutoffs    int `json:"early_cutoffs"`
	EvidenceCovered int `json:"evidence_covered"`
	EvidenceMissing int `json:"evidence_missing"`
}

// CheckpointRef binds a node's workspace CAS snapshot, agent Continuation CAS
// blob, and optional compaction checkpoint CAS blob to an exact (Attempt, Round).
type CheckpointRef struct {
	Attempt         int       `json:"attempt"`
	Round           int       `json:"round"`
	Phase           string    `json:"phase"`
	WorkspaceCAS    string    `json:"workspace_cas"`
	ContinuationCAS string    `json:"continuation_cas"`
	CompactionCAS   string    `json:"compaction_cas,omitempty"`
	SavedAt         time.Time `json:"saved_at"`
}

func cloneCheckpoint(in *CheckpointRef) *CheckpointRef {
	if in == nil {
		return nil
	}
	cp := *in
	return &cp
}

// GateSummary records the outcome of running the verification gate pipeline.
type GateSummary struct {
	Attempt        int      `json:"attempt"`
	Round          int      `json:"round"`
	Passed         bool     `json:"passed"`
	EvidenceRef    string   `json:"evidence_ref,omitempty"`
	Feedback       string   `json:"feedback,omitempty"`
	FailedGates    []string `json:"failed_gates,omitempty"`
	GoWorkDisabled bool     `json:"gowork_disabled,omitempty"`
}

func cloneGateSummary(in *GateSummary) *GateSummary {
	if in == nil {
		return nil
	}
	cp := *in
	cp.FailedGates = slices.Clone(in.FailedGates)
	return &cp
}

// NodeState holds the deterministic state of one repository in a ChangeSet.
type NodeState struct {
	RepoID             string            `json:"repo_id"`
	Kind               NodeKind          `json:"kind"`
	Status             NodeStatus        `json:"status"`
	Attempt            int               `json:"attempt"`
	ReverifyOnly       bool              `json:"reverify_only,omitempty"`
	Deps               []string          `json:"deps,omitempty"`
	TransitiveDeps     []string          `json:"transitive_deps,omitempty"`
	RuntimeDeps        []string          `json:"runtime_deps,omitempty"`
	BaselineCommit     string            `json:"baseline_commit,omitempty"`
	BaselineArtifact   string            `json:"baseline_artifact,omitempty"`
	BaselineCaptured   bool              `json:"baseline_captured,omitempty"`
	BaselinePassed     []string          `json:"baseline_passed,omitempty"`
	ActiveArtifactID   string            `json:"active_artifact_id,omitempty"`
	ResumeWorkspaceCAS string            `json:"resume_workspace_cas,omitempty"`
	PinnedUpstreams    map[string]string `json:"pinned_upstreams,omitempty"`
	PendingImpact      *ImpactSummary    `json:"pending_impact,omitempty"`
	LastCheckpoint     *CheckpointRef    `json:"last_checkpoint,omitempty"`
	LastGate           *GateSummary      `json:"last_gate,omitempty"`
	ReviewFeedback     string            `json:"review_feedback,omitempty"`
	GapReason          string            `json:"gap_reason,omitempty"`
	GapKind            string            `json:"gap_kind,omitempty"`
	AttentionReason    string            `json:"attention_reason,omitempty"`
	FailReason         string            `json:"fail_reason,omitempty"`
	// Unit names the multi-repo work unit this node is executed in (empty for a
	// node that is its own unit). Units are fixed at ChangeSet creation.
	Unit string `json:"unit,omitempty"`
	// APIDigest is the exported-API signature digest of ActiveArtifactID (empty
	// when unknown).
	APIDigest string `json:"api_digest,omitempty"`
	// Interface is the exported interface published by the CURRENT running
	// attempt (interface-first speculation); nil otherwise.
	Interface *InterfaceRef `json:"interface,omitempty"`
	// SpecBasis records, for every upstream pinned speculatively by the current
	// (or provisional) attempt, the artifact and API digest it was built on.
	SpecBasis map[string]SpecPin `json:"spec_basis,omitempty"`
	// SpecMisses records the speculative pins whose upstream finalized with a
	// different exported API (set at settlement, cleared on verification).
	SpecMisses map[string]SpecPin `json:"spec_misses,omitempty"`
	// VerifiedPins are the upstream pins the node's last verification was
	// gated against; Cutoffs record every later re-pin without gates (I9).
	VerifiedPins map[string]string `json:"verified_pins,omitempty"`
	Cutoffs      []CutoffRecord    `json:"cutoffs,omitempty"`
	// CutoffPending marks a reverify_required node whose every pin change since
	// its last verification was graded none and cut off; it returns to verified
	// without gates once its upstreams are final again (deferred early cutoff).
	CutoffPending    bool     `json:"cutoff_pending,omitempty"`
	FeedbackLiterals []string `json:"feedback_literals,omitempty"`
	// VerifiedFixedExamples records the non-resampleable fixed examples that the
	// node's current verification verdict depended on (enforced by invariant I10).
	VerifiedFixedExamples []string `json:"verified_fixed_examples,omitempty"`
	// RiskTier and EvidenceBundleRef capture residual-risk triage and the CAS
	// reference to the structured review evidence bundle.
	RiskTier          string `json:"risk_tier,omitempty"`
	EvidenceBundleRef string `json:"evidence_bundle_ref,omitempty"`
}

// InterfaceRef is an upstream attempt's published exported interface: a
// compiling snapshot of its workspace and that snapshot's API digest.
type InterfaceRef struct {
	Attempt    int    `json:"attempt"`
	ArtifactID string `json:"artifact_id"`
	APIDigest  string `json:"api_digest,omitempty"`
	Revision   int    `json:"revision"`
}

// SpecPin is one speculative upstream pin: the artifact a downstream was built
// against and the exported-API digest of that artifact.
type SpecPin struct {
	ArtifactID string `json:"artifact_id"`
	APIDigest  string `json:"api_digest,omitempty"`
}

// SpeculationStats counts interface-first speculation outcomes.
type SpeculationStats struct {
	InterfacesPublished int `json:"interfaces_published"`
	SpeculativeStarts   int `json:"speculative_starts"`
	Provisional         int `json:"provisional"`
	Confirmed           int `json:"confirmed"`  // settled with every basis digest equal to the final API
	Mismatched          int `json:"mismatched"` // settled with at least one changed (or unknown) API
}

func cloneSpecPins(in map[string]SpecPin) map[string]SpecPin {
	if in == nil {
		return nil
	}
	out := make(map[string]SpecPin, len(in))
	maps.Copy(out, in)
	return out
}

func (n *NodeState) clone() *NodeState {
	if n == nil {
		return nil
	}
	cp := *n
	cp.Deps = slices.Clone(n.Deps)
	cp.TransitiveDeps = slices.Clone(n.TransitiveDeps)
	cp.RuntimeDeps = slices.Clone(n.RuntimeDeps)
	cp.BaselinePassed = slices.Clone(n.BaselinePassed)
	if n.PinnedUpstreams != nil {
		cp.PinnedUpstreams = make(map[string]string, len(n.PinnedUpstreams))
		maps.Copy(cp.PinnedUpstreams, n.PinnedUpstreams)
	}
	cp.PendingImpact = cloneImpact(n.PendingImpact)
	cp.LastCheckpoint = cloneCheckpoint(n.LastCheckpoint)
	cp.LastGate = cloneGateSummary(n.LastGate)
	if n.Interface != nil {
		iface := *n.Interface
		cp.Interface = &iface
	}
	cp.SpecBasis = cloneSpecPins(n.SpecBasis)
	cp.SpecMisses = cloneSpecPins(n.SpecMisses)
	if n.VerifiedPins != nil {
		cp.VerifiedPins = make(map[string]string, len(n.VerifiedPins))
		maps.Copy(cp.VerifiedPins, n.VerifiedPins)
	}
	cp.Cutoffs = slices.Clone(n.Cutoffs)
	cp.FeedbackLiterals = slices.Clone(n.FeedbackLiterals)
	cp.VerifiedFixedExamples = slices.Clone(n.VerifiedFixedExamples)
	return &cp
}

// ReleaseState tracks the transactional predictive GOWORK=off release phase.
type ReleaseState struct {
	Attempt            int                          `json:"attempt"`
	InFlight           bool                         `json:"in_flight"`
	Version            string                       `json:"version,omitempty"`
	PassedNodes        map[string]bool              `json:"passed_nodes,omitempty"`
	ReleasedArtifacts  map[string]string            `json:"released_artifacts,omitempty"`
	PublishedVersions  map[string]string            `json:"published_versions,omitempty"`
	BaselineResolution map[string]string            `json:"baseline_resolution,omitempty"` // repoID -> "git_tag" | "unverified_head_fallback"
	PreviousStatus     map[string]NodeStatus        `json:"previous_status,omitempty"`
	PreviousArtifacts  map[string]string            `json:"previous_artifacts,omitempty"`
	PreviousPins       map[string]map[string]string `json:"previous_pins,omitempty"`
	LastError          string                       `json:"last_error,omitempty"`
}

func (r *ReleaseState) clone() *ReleaseState {
	if r == nil {
		return nil
	}
	cp := *r
	if r.PassedNodes != nil {
		cp.PassedNodes = make(map[string]bool, len(r.PassedNodes))
		maps.Copy(cp.PassedNodes, r.PassedNodes)
	}
	if r.ReleasedArtifacts != nil {
		cp.ReleasedArtifacts = make(map[string]string, len(r.ReleasedArtifacts))
		maps.Copy(cp.ReleasedArtifacts, r.ReleasedArtifacts)
	}
	if r.PublishedVersions != nil {
		cp.PublishedVersions = make(map[string]string, len(r.PublishedVersions))
		maps.Copy(cp.PublishedVersions, r.PublishedVersions)
	}
	if r.BaselineResolution != nil {
		cp.BaselineResolution = make(map[string]string, len(r.BaselineResolution))
		maps.Copy(cp.BaselineResolution, r.BaselineResolution)
	}
	if r.PreviousStatus != nil {
		cp.PreviousStatus = make(map[string]NodeStatus, len(r.PreviousStatus))
		maps.Copy(cp.PreviousStatus, r.PreviousStatus)
	}
	if r.PreviousArtifacts != nil {
		cp.PreviousArtifacts = make(map[string]string, len(r.PreviousArtifacts))
		maps.Copy(cp.PreviousArtifacts, r.PreviousArtifacts)
	}
	if r.PreviousPins != nil {
		cp.PreviousPins = make(map[string]map[string]string, len(r.PreviousPins))
		for k, pins := range r.PreviousPins {
			m := make(map[string]string, len(pins))
			maps.Copy(m, pins)
			cp.PreviousPins[k] = m
		}
	}
	return &cp
}

// RollingOverrideAudit durably records an operator's self-asserted approval
// overriding a rolling-upgrade incompatibility on a specific contract edge.
type RollingOverrideAudit struct {
	Edge             string    `json:"edge"`
	ApprovedBy       string    `json:"approved_by"` // self-asserted CLI identity (no cryptographic auth)
	Reason           string    `json:"reason"`
	RolloutOrder     []string  `json:"rollout_order,omitempty"`     // directed order when one direction is compatible
	SimultaneousPair []string  `json:"simultaneous_pair,omitempty"` // populated when both mixed directions fail
	ApprovedAt       time.Time `json:"approved_at"`
}

// ContractSummary stores cross-service mixed-version contract verification
// results together with topologically sorted rollout ordering, simultaneous
// cutover groups, and any self-asserted operator override audit.
type ContractSummary struct {
	Passed              bool                   `json:"passed"`
	CompatibilityStatus string                 `json:"compatibility_status,omitempty"` // "all_compatible" | "approved_with_override"
	EvidenceRef         string                 `json:"evidence_ref,omitempty"`
	Details             map[string]string      `json:"details,omitempty"`
	RolloutOrder        []string               `json:"rollout_order,omitempty"`
	SimultaneousGroups  [][]string             `json:"simultaneous_groups,omitempty"`
	Overrides           []RollingOverrideAudit `json:"overrides,omitempty"`
}

func cloneContractSummary(in *ContractSummary) *ContractSummary {
	if in == nil {
		return nil
	}
	cp := *in
	if in.Details != nil {
		cp.Details = make(map[string]string, len(in.Details))
		maps.Copy(cp.Details, in.Details)
	}
	cp.RolloutOrder = slices.Clone(in.RolloutOrder)
	if in.SimultaneousGroups != nil {
		cp.SimultaneousGroups = make([][]string, len(in.SimultaneousGroups))
		for i, g := range in.SimultaneousGroups {
			cp.SimultaneousGroups[i] = slices.Clone(g)
		}
	}
	if in.Overrides != nil {
		cp.Overrides = make([]RollingOverrideAudit, len(in.Overrides))
		for i, ov := range in.Overrides {
			ov.RolloutOrder = slices.Clone(ov.RolloutOrder)
			ov.SimultaneousPair = slices.Clone(ov.SimultaneousPair)
			cp.Overrides[i] = ov
		}
	}
	return &cp
}

// AuditRecord tracks one sampling-audit item for continuous miss-rate calibration.
type AuditRecord struct {
	RepoID     string    `json:"repo_id"`
	ArtifactID string    `json:"artifact_id"`
	RiskTier   string    `json:"risk_tier"`
	SampleRate float64   `json:"sample_rate"`
	SampledAt  time.Time `json:"sampled_at"`
	Completed  bool      `json:"completed"`
	Auditor    string    `json:"auditor,omitempty"`
	Passed     bool      `json:"passed,omitempty"`
	Note       string    `json:"note,omitempty"`
	RecordedAt time.Time `json:"recorded_at,omitempty"`
}

// State is the complete, deterministic state of a ChangeSet obtained by
// folding its append-only event journal.
type State struct {
	Version        int                   `json:"version"`
	ChangeSetID    string                `json:"changeset_id"`
	Status         ChangeSetStatus       `json:"status"`
	SpecDigest     string                `json:"spec_digest,omitempty"`
	LastSeq        uint64                `json:"last_seq"`
	TopoOrder      []string              `json:"topo_order,omitempty"`
	Nodes          map[string]*NodeState `json:"nodes"`
	Release        *ReleaseState         `json:"release,omitempty"`
	ContractMatrix *ContractSummary      `json:"contract_matrix,omitempty"`
	CancelReason   string                `json:"cancel_reason,omitempty"`
	// ModelCalls counts admitted model requests per node across all attempts and
	// process restarts (the durable basis for ChangeSet-wide call budgets).
	ModelCalls map[string]int `json:"model_calls,omitempty"`
	// Speculation counts interface-first speculation outcomes.
	Speculation *SpeculationStats `json:"speculation,omitempty"`
	// Invalidation counts graded-invalidation outcomes.
	Invalidation *InvalidationStats `json:"invalidation,omitempty"`
	// FeedbackExposure is the lineage-wide leakage ledger mapping
	// repoID -> fixedExampleID -> exposureCount across all attempts (I10).
	FeedbackExposure map[string]map[string]int `json:"feedback_exposure,omitempty"`
	// Audits stores sampling-audit records for auto-approved artifacts.
	Audits []AuditRecord `json:"audits,omitempty"`
}

// TotalModelCalls returns the number of admitted model requests across all nodes.
func (s State) TotalModelCalls() int {
	total := 0
	for _, n := range s.ModelCalls {
		total += n
	}
	return total
}

// Clone returns a deep copy of State so Apply remains strictly pure.
func (s State) Clone() State {
	cp := s
	cp.TopoOrder = slices.Clone(s.TopoOrder)
	if s.Nodes != nil {
		cp.Nodes = make(map[string]*NodeState, len(s.Nodes))
		for id, node := range s.Nodes {
			cp.Nodes[id] = node.clone()
		}
	}
	cp.Release = s.Release.clone()
	cp.ContractMatrix = cloneContractSummary(s.ContractMatrix)
	if s.ModelCalls != nil {
		cp.ModelCalls = make(map[string]int, len(s.ModelCalls))
		maps.Copy(cp.ModelCalls, s.ModelCalls)
	}
	if s.Speculation != nil {
		st := *s.Speculation
		cp.Speculation = &st
	}
	if s.Invalidation != nil {
		inv := *s.Invalidation
		cp.Invalidation = &inv
	}
	if s.FeedbackExposure != nil {
		cp.FeedbackExposure = make(map[string]map[string]int, len(s.FeedbackExposure))
		for repoID, exMap := range s.FeedbackExposure {
			m := make(map[string]int, len(exMap))
			maps.Copy(m, exMap)
			cp.FeedbackExposure[repoID] = m
		}
	}
	cp.Audits = slices.Clone(s.Audits)
	return cp
}
