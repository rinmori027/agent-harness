// Package orchestrator implements the multi-repo ChangeSet DAG runtime:
//   - External upstream ingestion gated by independent build/test verification
//   - Claim-time upstream snapshot pinning (pinned_upstreams) for running nodes
//   - Re-run-first upstream revision propagation (0-LLM update / NeedsAttention / stale repair)
//   - Real agent.Loop + repotools + contextmgr + independent verifier execution
package orchestrator

import (
	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/verifier"
)

// ChangeSetStatus represents the lifecycle state of a multi-repo ChangeSet.
type ChangeSetStatus string

const (
	ChangeSetRunning        ChangeSetStatus = "running"
	ChangeSetAwaitingReview ChangeSetStatus = "awaiting_review"
	ChangeSetPublishing     ChangeSetStatus = "publishing"
	ChangeSetReadyToMerge   ChangeSetStatus = "ready_to_merge"
	ChangeSetFailed         ChangeSetStatus = "failed"
	ChangeSetCanceled       ChangeSetStatus = "canceled"
)

// NodeState represents the lifecycle state of one repository node in the DAG.
type NodeState string

const (
	NodePending          NodeState = "pending"
	NodeReady            NodeState = "ready"
	NodeRunning          NodeState = "running"
	NodeVerified         NodeState = "verified"
	NodeNeedsAttention   NodeState = "needs_attention"
	NodeReverifyRequired NodeState = "reverify_required"
	NodeStale            NodeState = "stale"
	NodeBlocked          NodeState = "blocked"
	NodePRDrafted        NodeState = "pr_drafted"
	NodePublishing       NodeState = "publishing"
	NodeReadyToMerge     NodeState = "ready_to_merge"
	NodeFailed           NodeState = "failed"
)

// RepoArtifact is an immutable, CAS-backed verified snapshot of one repository.
type RepoArtifact struct {
	ID                string           `json:"id"`
	RepoID            string           `json:"repo_id"`
	BaseCommit        string           `json:"base_commit,omitempty"`
	TreeSnapshotSHA   string           `json:"tree_snapshot_sha"`
	ExportedAPI       *graph.ModuleAPI `json:"exported_api,omitempty"`
	MigrationContract string           `json:"migration_contract,omitempty"`
	VerificationMode  string           `json:"verification_mode"` // "gowork_overlay" | "gowork_off_release"
	MaterializedDir   string           `json:"materialized_dir"`
}

// NodeRecord tracks the orchestration state, epoch fencing, pinned/bound
// upstreams, and execution metrics for one repository in a ChangeSet.
type NodeRecord struct {
	RepoID              string                    `json:"repo_id"`
	ModulePath          string                    `json:"module_path"`
	Mode                graph.RepoMode            `json:"mode"`
	CompileDeps         []string                  `json:"compile_deps,omitempty"`
	RuntimeDeps         []string                  `json:"runtime_deps,omitempty"`
	Deps                []string                  `json:"deps,omitempty"`
	Dependents          []string                  `json:"dependents,omitempty"`
	State               NodeState                 `json:"state"`
	Epoch               int64                     `json:"epoch"`
	LeaseOwner          string                    `json:"lease_owner,omitempty"`
	BaseDir             string                    `json:"base_dir"`
	BaseCommit          string                    `json:"base_commit,omitempty"`
	ActiveArtifactID    string                    `json:"active_artifact_id,omitempty"`
	PinnedUpstreams     map[string]string         `json:"pinned_upstreams,omitempty"`
	BoundUpstreams      map[string]string         `json:"bound_upstreams,omitempty"`
	BaselinePassedTests []verifier.TestKey        `json:"baseline_passed_tests,omitempty"`
	ProtectedPaths      []string                  `json:"protected_paths,omitempty"`
	FrozenTests         map[string]string         `json:"frozen_tests,omitempty"`
	UpstreamGap         *repotools.UpstreamGap    `json:"upstream_gap,omitempty"`
	PendingImpact       *graph.DownstreamImpact   `json:"pending_impact,omitempty"`
	LastDecision        string                    `json:"last_decision,omitempty"`
	LastFeedback        string                    `json:"last_feedback,omitempty"`
	Attempts            int                       `json:"attempts"`
	ModelCalls          int                       `json:"model_calls"`
	ToolCalls           int                       `json:"tool_calls"`
	ReverifyRuns        int                       `json:"reverify_runs"`
	LLMRepairRounds     int                       `json:"llm_repair_rounds"`
}

// ClaimedNode is an immutable lease ticket returned to a worker when claiming a node.
type ClaimedNode struct {
	RepoID          string
	Epoch           int64
	WorkerID        string
	PriorState      NodeState
	PinnedUpstreams map[string]string // upstreamRepoID -> artifactID locked at claim time
}

// NodeTaskSpec holds optional per-repository configuration supplied when
// creating a ChangeSet (protected paths, frozen acceptance tests, prompt hints).
type NodeTaskSpec struct {
	ProtectedPaths []string
	FrozenTests    map[string]string
	Instructions   string
}
