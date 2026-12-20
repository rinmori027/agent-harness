package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/verifier"
)

var (
	ErrStaleEpoch        = errors.New("stale node epoch (ownership lost)")
	ErrNoClaimableNode   = errors.New("no claimable node available")
	ErrExternalRejected  = errors.New("external snapshot failed verification gate")
	ErrNodeNotExternal   = errors.New("repository node is not external")
	ErrNodeNotFound      = errors.New("repository node not found")
)

// ModelFactory constructs an agent.Model for a given (repoID, epoch) execution.
// Keeping this a factory allows injecting either real DeepSeek clients or
// deterministic per-repo scripted models in tests.
type ModelFactory func(repoID string, epoch int64) (agent.Model, error)

// Config configures a multi-repo ChangeSet Orchestrator instance.
type Config struct {
	ChangeSetID           string
	Title                 string
	GoalPrompt            string
	Repos                 []graph.RepoSpec
	ServiceEdges          []graph.ServiceEdge
	NodeSpecs             map[string]NodeTaskSpec
	CAS                       *cas.LocalFSStore
	Store                     *store.Store // optional MySQL 8.4 control plane for multi-process orchestration, step-level resume & live two-level budget
	WorkRoot                  string       // host root for isolated (repo, epoch) workspaces and materialized artifacts
	Backend                   execution.Executor
	ModelFactory              ModelFactory
	MaxConcurrency            int
	MaxRepairRounds           int // max independent verifier -> Agent self-repair rounds per claim
	MaxModelCallsPerRound     int
	MaxToolCallsPerRound      int
	LeaseTTL                  time.Duration // MySQL repo_node lease TTL when Store != nil (default 30s)
	ChangeSetBudgetMicros     int64         // hard ChangeSet-level budget cap when Store != nil (0 = unlimited)
	NodeBudgetMicros          int64         // hard per-RepoNode budget cap when Store != nil (0 = unlimited)
	MaxCallCostMicros         int64         // pre-call budget reservation per LLM call when Store != nil
	DefaultSettleMicros       int64         // fallback settlement when reply.Usage is nil
	// OnStepCommitted is an optional hook fired right after a turn_step is
	// durably committed to CAS + MySQL session_events (used by SIGKILL tests).
	OnStepCommitted func(repoID string, epoch int64, seq int, snapSHA string)
	// Optional trusted pre-warmed read-only GOCACHE for acceptance runs and
	// optional read-only GOMODCACHE.
	AcceptanceReadOnlyGoCache string
	ReadOnlyGoModCacheDir     string
}

// Orchestrator coordinates a multi-repo ChangeSet DAG from external ingestion
// through parallel Agent execution, independent verification, and re-run-first
// upstream revision propagation.
type Orchestrator struct {
	cfg        Config
	specSHA256 string
	dag        *graph.DAG

	mu             sync.Mutex
	status         ChangeSetStatus
	nodes          map[string]*NodeRecord
	artifacts      map[string]*RepoArtifact
	baselineAPIs   map[string]*graph.ModuleAPI
	baselineRefs   map[string]*graph.RepoReferences
	latestUpDiffs  map[string]graph.APIDiff // upstreamRepoID -> latest diff vs previous artifact
	artifactSeq    int
	liveSnapshots  map[string]bool
	liveBlobs      map[string]bool
}

// New initializes a ChangeSet Orchestrator: builds the combined compile+runtime
// DAG, snapshots baseline repositories into CAS, captures baseline ModuleAPIs
// and downstream symbol references, and records baseline passing tests.
func New(ctx context.Context, cfg Config) (*Orchestrator, error) {
	if cfg.ChangeSetID == "" {
		return nil, errors.New("ChangeSetID is required")
	}
	if cfg.CAS == nil {
		return nil, errors.New("CAS store is required")
	}
	if cfg.WorkRoot == "" {
		return nil, errors.New("WorkRoot is required")
	}
	if cfg.Backend == nil {
		cfg.Backend = execution.Local{}
	}
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = 2
	}
	if cfg.MaxRepairRounds <= 0 {
		cfg.MaxRepairRounds = 3
	}
	if cfg.MaxModelCallsPerRound <= 0 {
		cfg.MaxModelCallsPerRound = 12
	}
	if cfg.MaxToolCallsPerRound <= 0 {
		cfg.MaxToolCallsPerRound = 32
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.MaxCallCostMicros <= 0 {
		cfg.MaxCallCostMicros = 100
	}
	if cfg.DefaultSettleMicros <= 0 {
		cfg.DefaultSettleMicros = 50
	}

	dag, err := graph.BuildDAGWithTopology(cfg.Repos, cfg.ServiceEdges)
	if err != nil {
		return nil, fmt.Errorf("build DAG: %w", err)
	}
	if err := os.MkdirAll(cfg.WorkRoot, 0o755); err != nil {
		return nil, err
	}

	specHashBytes := sha256.Sum256([]byte(cfg.ChangeSetID + "|" + cfg.Title + "|" + cfg.GoalPrompt))
	o := &Orchestrator{
		cfg:           cfg,
		specSHA256:    hex.EncodeToString(specHashBytes[:]),
		dag:           dag,
		status:        ChangeSetRunning,
		nodes:         make(map[string]*NodeRecord, len(dag.Nodes)),
		artifacts:     make(map[string]*RepoArtifact),
		baselineAPIs:  make(map[string]*graph.ModuleAPI, len(dag.Nodes)),
		baselineRefs:  make(map[string]*graph.RepoReferences, len(dag.Nodes)),
		latestUpDiffs: make(map[string]graph.APIDiff),
		liveSnapshots: make(map[string]bool),
		liveBlobs:     make(map[string]bool),
	}

	allSpecs := make([]graph.RepoSpec, 0, len(dag.TopoOrder))
	for _, id := range dag.TopoOrder {
		n := dag.Nodes[id]
		allSpecs = append(allSpecs, graph.RepoSpec{ID: n.ID, Dir: n.Dir, Mode: n.Mode})
	}

	// Initialize NodeRecords, baseline APIs, baseline references, and baseline passing test sets.
	for _, id := range dag.TopoOrder {
		n := dag.Nodes[id]
		ns := cfg.NodeSpecs[id]
		rec := &NodeRecord{
			RepoID:         n.ID,
			ModulePath:     n.ModulePath,
			Mode:           n.Mode,
			CompileDeps:    slices.Clone(n.CompileDeps),
			RuntimeDeps:    slices.Clone(n.RuntimeDeps),
			Deps:           slices.Clone(n.Deps),
			Dependents:     slices.Clone(n.Dependents),
			State:          NodePending,
			BaseDir:        n.Dir,
			ProtectedPaths: slices.Clone(ns.ProtectedPaths),
			FrozenTests:    maps.Clone(ns.FrozenTests),
		}
		if len(n.Deps) == 0 && n.Mode == graph.ModeAgentManaged {
			rec.State = NodeReady
		}

		// Extract baseline exported API for upstream diffing (fail-closed).
		api, err := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: n.ID, Dir: n.Dir, Mode: n.Mode}, allSpecs)
		if err != nil {
			return nil, fmt.Errorf("extract baseline API for %s: %w", id, err)
		}
		o.baselineAPIs[id] = api
		// Extract downstream cross-repo references for call-site injection & risk checks (fail-closed).
		if len(n.CompileDeps) > 0 {
			refs, err := graph.AnalyzeReferences(ctx, dag, id, true)
			if err != nil {
				return nil, fmt.Errorf("analyze baseline references for %s: %w", id, err)
			}
			o.baselineRefs[id] = refs
		}
		// Capture baseline passing tests for AgentManaged nodes (fail-closed anti-cheat baseline).
		if n.Mode == graph.ModeAgentManaged {
			baseUps := make(map[string]string)
			for _, depID := range dag.TransitiveCompileDeps(id) {
				baseUps[depID] = dag.Nodes[depID].Dir
			}
			opts := verifier.OverlayOptions{
				AcceptanceMode:            true,
				PersistentGoCacheDir:      cfg.AcceptanceReadOnlyGoCache,
				PersistentGoCacheReadOnly: cfg.AcceptanceReadOnlyGoCache != "",
				ReadOnlyGoModCacheDir:     cfg.ReadOnlyGoModCacheDir,
			}
			passed, err := verifier.CaptureBaselinePassedTests(ctx, cfg.Backend, verifier.OverlaySpec{
				TargetRepoID: id,
				TargetDir:    n.Dir,
				UpstreamDirs: baseUps,
			}, opts)
			if err != nil {
				return nil, fmt.Errorf("capture baseline passing tests for %s: %w", id, err)
			}
			rec.BaselinePassedTests = passed
		}
		o.nodes[id] = rec
	}

	if cfg.Store != nil {
		if err := o.initAndHydrateFromMySQL(ctx); err != nil {
			return nil, fmt.Errorf("hydrate orchestrator from MySQL: %w", err)
		}
	}

	return o, nil
}

// initAndHydrateFromMySQL ensures changesets/repo_nodes rows exist in MySQL and
// hydrates live state & artifacts so multiple OS processes share one ChangeSet.
func (o *Orchestrator) initAndHydrateFromMySQL(ctx context.Context) error {
	if err := o.cfg.Store.EnsureChangeSet(ctx, store.ChangeSetRow{
		ID:                o.cfg.ChangeSetID,
		SpecSHA256:        o.specSHA256,
		Title:             o.cfg.Title,
		Status:            string(ChangeSetRunning),
		BudgetLimitMicros: o.cfg.ChangeSetBudgetMicros,
	}); err != nil {
		return err
	}
	for _, id := range o.dag.TopoOrder {
		n := o.nodes[id]
		if err := o.cfg.Store.EnsureRepoNode(ctx, store.RepoNodeRow{
			ChangeSetID:       o.cfg.ChangeSetID,
			RepoID:            id,
			ModulePath:        n.ModulePath,
			Mode:              string(n.Mode),
			State:             string(n.State),
			Epoch:             n.Epoch,
			BaseCommit:        n.BaseCommit,
			ActiveArtifactID:  n.ActiveArtifactID,
			BudgetLimitMicros: o.cfg.NodeBudgetMicros,
		}); err != nil {
			return err
		}
	}
	return o.SyncFromMySQL(ctx)
}

// SyncFromMySQL refreshes in-memory node states and artifacts from the shared
// MySQL control plane so cross-process progress is immediately visible.
func (o *Orchestrator) SyncFromMySQL(ctx context.Context) error {
	if o.cfg.Store == nil {
		return nil
	}
	arts, err := o.cfg.Store.ListRepoArtifacts(ctx, o.cfg.ChangeSetID)
	if err != nil {
		return err
	}
	nodes, err := o.cfg.Store.ListRepoNodes(ctx, o.cfg.ChangeSetID)
	if err != nil {
		return err
	}
	csRow, err := o.cfg.Store.GetChangeSetBudget(ctx, o.cfg.ChangeSetID)
	if err != nil {
		return err
	}

	o.mu.Lock()
	defer o.mu.Unlock()
	o.status = ChangeSetStatus(csRow.Status)
	for _, ar := range arts {
		if _, exists := o.artifacts[ar.ID]; !exists {
			var parsedAPI *graph.ModuleAPI
			if ar.ExportedAPIJSON != "" {
				var api graph.ModuleAPI
				if json.Unmarshal([]byte(ar.ExportedAPIJSON), &api) == nil {
					parsedAPI = &api
				}
			}
			// Re-materialize artifact dir on local disk if missing.
			if ar.MaterializedDir != "" {
				if _, statErr := os.Stat(ar.MaterializedDir); statErr != nil && o.cfg.CAS != nil {
					_ = o.cfg.CAS.RestoreToNewDir(ctx, ar.TreeSnapshotSHA, ar.MaterializedDir)
				}
			}
			o.artifacts[ar.ID] = &RepoArtifact{
				ID:                ar.ID,
				RepoID:            ar.RepoID,
				BaseCommit:        ar.BaseCommit,
				TreeSnapshotSHA:   ar.TreeSnapshotSHA,
				ExportedAPI:       parsedAPI,
				MigrationContract: ar.MigrationContract,
				VerificationMode:  ar.VerificationMode,
				MaterializedDir:   ar.MaterializedDir,
			}
			o.liveSnapshots[ar.TreeSnapshotSHA] = true
		}
	}
	for _, nr := range nodes {
		local, ok := o.nodes[nr.RepoID]
		if !ok {
			continue
		}
		local.State = NodeState(nr.State)
		local.Epoch = nr.Epoch
		local.LeaseOwner = nr.LeaseOwner
		local.BaseCommit = nr.BaseCommit
		local.ActiveArtifactID = nr.ActiveArtifactID
		local.Attempts = nr.Attempts
		local.PinnedUpstreams = maps.Clone(nr.PinnedUpstreams)
		local.BoundUpstreams = maps.Clone(nr.BoundUpstreams)
		local.LastDecision = nr.LastDecision
		local.LastFeedback = nr.LastFeedback
	}
	return nil
}

// DAG returns the resolved compile+runtime dependency graph.
func (o *Orchestrator) DAG() *graph.DAG { return o.dag }

// Status returns the current ChangeSet status.
func (o *Orchestrator) Status() ChangeSetStatus {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.status
}

// NodeSnapshot returns a deep copy of repoID's current NodeRecord.
func (o *Orchestrator) NodeSnapshot(repoID string) (NodeRecord, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	n, ok := o.nodes[repoID]
	if !ok {
		return NodeRecord{}, false
	}
	cp := *n
	cp.PinnedUpstreams = maps.Clone(n.PinnedUpstreams)
	cp.BoundUpstreams = maps.Clone(n.BoundUpstreams)
	cp.BaselinePassedTests = slices.Clone(n.BaselinePassedTests)
	if n.UpstreamGap != nil {
		g := *n.UpstreamGap
		cp.UpstreamGap = &g
	}
	return cp, true
}

// Artifact returns a copy of the immutable RepoArtifact by ID.
func (o *Orchestrator) Artifact(id string) (RepoArtifact, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	a, ok := o.artifacts[id]
	if !ok {
		return RepoArtifact{}, false
	}
	return *a, true
}

// IngestExternalSnapshot validates an externally maintained upstream snapshot
// (human branch / Draft PR) via independent verification + API extraction before
// allowing it to enter NodeVerified.
//
// If this repo already had an active verified artifact (an upstream revision!),
// IngestExternalSnapshot computes the exported API diff and propagates
// reverify_required to all already-verified downstream nodes (leaving currently
// running nodes on their pinned_upstreams until commit time).
func (o *Orchestrator) IngestExternalSnapshot(ctx context.Context, repoID, snapshotDir, baseCommit string) (*RepoArtifact, error) {
	o.mu.Lock()
	node, ok := o.nodes[repoID]
	if !ok {
		o.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrNodeNotFound, repoID)
	}
	if node.Mode != graph.ModeExternal {
		o.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrNodeNotExternal, repoID)
	}
	baseDir := node.BaseDir
	compileDepDirs, depSpecs, err := o.resolveActiveCompileDepsLocked(repoID)
	o.mu.Unlock()
	if err != nil {
		return nil, err
	}

	// Gate 1: External snapshot MUST pass independent build/vet/test verification!
	rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
		Backend:                   o.cfg.Backend,
		SpecSHA256:                o.specSHA256,
		TargetRepoID:              repoID,
		BaselineDir:               baseDir,
		CandidateDir:              snapshotDir,
		UpstreamDirs:              compileDepDirs,
		SkipBaselineCapture:       true, // external breaking upgrade may add/rename its own tests
		PersistentGoCacheDir:      o.cfg.AcceptanceReadOnlyGoCache,
		PersistentGoCacheReadOnly: o.cfg.AcceptanceReadOnlyGoCache != "",
		ReadOnlyGoModCacheDir:     o.cfg.ReadOnlyGoModCacheDir,
	})
	if err != nil {
		return nil, fmt.Errorf("verify external %s: %w", repoID, err)
	}
	if rep.Decision.Verdict != quality.ReadyForReview {
		return nil, fmt.Errorf("%w (%s): verdict=%s feedback=%s", ErrExternalRejected, repoID, rep.Decision.Verdict, rep.Feedback)
	}

	// Gate 2: Persist immutable CAS snapshot & materialize read-only artifact dir.
	art, err := o.persistVerifiedArtifact(ctx, repoID, snapshotDir, baseCommit, "gowork_overlay", depSpecs)
	if err != nil {
		return nil, err
	}

	o.mu.Lock()
	isRevision := o.nodes[repoID].ActiveArtifactID != ""
	o.applyNewUpstreamArtifactLocked(repoID, art, NodeVerified)
	o.mu.Unlock()

	if o.cfg.Store != nil {
		if err := o.saveArtifactToMySQL(ctx, art); err != nil {
			return nil, err
		}
		if err := o.cfg.Store.RecordUpstreamActivated(ctx, o.cfg.ChangeSetID, repoID, art.ID, baseCommit, string(NodeVerified), o.dag.TransitiveDependents(repoID), isRevision); err != nil {
			return nil, err
		}
	}
	cp := *art
	return &cp, nil
}

// ApplyUpstreamRevision is a helper for ingesting a new verified revision for
// ANY upstream node (External or already-verified AgentManaged, e.g. SDK rev2a/rev2b
// in E2), computing ExportedAPIDiff and propagating reverify_required downstreams.
func (o *Orchestrator) ApplyUpstreamRevision(ctx context.Context, repoID, snapshotDir, baseCommit string) (*RepoArtifact, error) {
	o.mu.Lock()
	node, ok := o.nodes[repoID]
	if !ok {
		o.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrNodeNotFound, repoID)
	}
	baseDir := node.BaseDir
	compileDepDirs, depSpecs, err := o.resolveActiveCompileDepsLocked(repoID)
	o.mu.Unlock()
	if err != nil {
		return nil, err
	}

	rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
		Backend:                   o.cfg.Backend,
		SpecSHA256:                o.specSHA256,
		TargetRepoID:              repoID,
		BaselineDir:               baseDir,
		CandidateDir:              snapshotDir,
		UpstreamDirs:              compileDepDirs,
		SkipBaselineCapture:       true,
		PersistentGoCacheDir:      o.cfg.AcceptanceReadOnlyGoCache,
		PersistentGoCacheReadOnly: o.cfg.AcceptanceReadOnlyGoCache != "",
		ReadOnlyGoModCacheDir:     o.cfg.ReadOnlyGoModCacheDir,
	})
	if err != nil {
		return nil, fmt.Errorf("verify upstream revision %s: %w", repoID, err)
	}
	if rep.Decision.Verdict != quality.ReadyForReview {
		return nil, fmt.Errorf("%w (%s): verdict=%s feedback=%s", ErrExternalRejected, repoID, rep.Decision.Verdict, rep.Feedback)
	}

	art, err := o.persistVerifiedArtifact(ctx, repoID, snapshotDir, baseCommit, "gowork_overlay", depSpecs)
	if err != nil {
		return nil, err
	}

	o.mu.Lock()
	isRevision := o.nodes[repoID].ActiveArtifactID != ""
	o.applyNewUpstreamArtifactLocked(repoID, art, NodeVerified)
	o.mu.Unlock()

	if o.cfg.Store != nil {
		if err := o.saveArtifactToMySQL(ctx, art); err != nil {
			return nil, err
		}
		if err := o.cfg.Store.RecordUpstreamActivated(ctx, o.cfg.ChangeSetID, repoID, art.ID, baseCommit, string(NodeVerified), o.dag.TransitiveDependents(repoID), isRevision); err != nil {
			return nil, err
		}
	}
	cp := *art
	return &cp, nil
}

// ClaimNextNode atomically claims the next ready, reverify_required, or stale
// AgentManaged node in topological order, increments epoch, and pins all
// upstream active artifact IDs (pinned_upstreams). When Store != nil, claiming
// is performed directly in MySQL via FOR UPDATE SKIP LOCKED + expired-lease reaping.
func (o *Orchestrator) ClaimNextNode(workerID string) (*ClaimedNode, error) {
	if o.cfg.Store != nil {
		return o.claimNextNodeMySQL(context.Background(), workerID)
	}
	o.mu.Lock()
	defer o.mu.Unlock()

	for _, id := range o.dag.TopoOrder {
		n := o.nodes[id]
		if n.Mode != graph.ModeAgentManaged {
			continue
		}
		if n.State != NodeReady && n.State != NodeReverifyRequired && n.State != NodeStale {
			continue
		}
		if !o.allDepsReadyForDownstreamLocked(id) {
			continue
		}

		// Lock pinned_upstreams at claim time: generation AND acceptance MUST use
		// this exact upstream artifact set!
		pinned := o.currentUpstreamActiveMapLocked(id)
		prior := n.State
		n.Epoch++
		n.LeaseOwner = workerID
		n.State = NodeRunning
		n.PinnedUpstreams = maps.Clone(pinned)
		n.Attempts++

		return &ClaimedNode{
			RepoID:          id,
			Epoch:           n.Epoch,
			WorkerID:        workerID,
			PriorState:      prior,
			PinnedUpstreams: pinned,
		}, nil
	}
	return nil, ErrNoClaimableNode
}

func (o *Orchestrator) claimNextNodeMySQL(ctx context.Context, workerID string) (*ClaimedNode, error) {
	directDeps := make(map[string][]string, len(o.dag.TopoOrder))
	transDeps := make(map[string][]string, len(o.dag.TopoOrder))
	for _, id := range o.dag.TopoOrder {
		directDeps[id] = o.dag.Nodes[id].Deps
		transDeps[id] = o.dag.TransitiveDeps(id)
	}
	claimed, err := o.cfg.Store.ClaimRepoNode(ctx, o.cfg.ChangeSetID, workerID, o.cfg.LeaseTTL, o.dag.TopoOrder, directDeps, transDeps)
	if err != nil {
		if errors.Is(err, store.ErrNoTaskAvailable) {
			return nil, ErrNoClaimableNode
		}
		return nil, err
	}
	if err := o.SyncFromMySQL(ctx); err != nil {
		return nil, err
	}
	return &ClaimedNode{
		RepoID:          claimed.RepoID,
		Epoch:           claimed.Epoch,
		WorkerID:        claimed.WorkerID,
		PriorState:      NodeState(claimed.PriorState),
		PinnedUpstreams: claimed.PinnedUpstreams,
	}, nil
}

// CommitNodeVerified fences on epoch and checks whether pinned_upstreams still
// matches the current active upstream artifacts:
//   - Stale epoch -> ErrStaleEpoch (zombie worker rejected)
//   - Upstream moved while running -> persists artifact (no wasted work) and
//     transitions node to NodeReverifyRequired instead of falsely marking verified!
//   - Upstreams unchanged -> transitions to finalState (NodeVerified or
//     NodeNeedsAttention), binds upstreams, and wakes downstream nodes!
func (o *Orchestrator) CommitNodeVerified(
	repoID string,
	epoch int64,
	art *RepoArtifact,
	pinnedUpstreams map[string]string,
	finalState NodeState,
	verdict string,
) (NodeState, error) {
	if finalState != NodeVerified && finalState != NodeNeedsAttention {
		return "", fmt.Errorf("invalid verified commit state %q", finalState)
	}
	if o.cfg.Store != nil {
		ctx := context.Background()
		artID := ""
		if art != nil {
			// Compute migration contract before persisting artifact row.
			o.mu.Lock()
			prevAPI := o.baselineAPIs[repoID]
			if curArtID := o.nodes[repoID].ActiveArtifactID; curArtID != "" {
				if prevArt, ok := o.artifacts[curArtID]; ok && prevArt.ExportedAPI != nil {
					prevAPI = prevArt.ExportedAPI
				}
			}
			o.mu.Unlock()
			if prevAPI != nil && art.ExportedAPI != nil {
				diff := graph.DiffModuleAPI(prevAPI, art.ExportedAPI)
				art.MigrationContract = diff.FormatMigrationContract()
			}
			if err := o.saveArtifactToMySQL(ctx, art); err != nil {
				return "", err
			}
			artID = art.ID
		}
		effective, err := o.cfg.Store.CommitRepoNodeVerified(
			ctx, o.cfg.ChangeSetID, repoID, epoch, artID, pinnedUpstreams,
			o.dag.TransitiveDeps(repoID), string(finalState), verdict,
		)
		if err != nil {
			if errors.Is(err, store.ErrOwnershipLost) {
				return "", ErrStaleEpoch
			}
			return "", err
		}
		_ = o.SyncFromMySQL(ctx)
		return NodeState(effective), nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()

	n, ok := o.nodes[repoID]
	if !ok {
		return "", fmt.Errorf("%w: %s", ErrNodeNotFound, repoID)
	}
	if n.State != NodeRunning || n.Epoch != epoch {
		return "", fmt.Errorf("%w: repo=%s got epoch=%d want epoch=%d state=%s", ErrStaleEpoch, repoID, epoch, n.Epoch, n.State)
	}

	if art != nil {
		o.artifacts[art.ID] = art
		o.liveSnapshots[art.TreeSnapshotSHA] = true
		n.ActiveArtifactID = art.ID
	}
	n.LastDecision = verdict
	n.LastFeedback = ""
	n.LeaseOwner = ""

	// Check if any upstream advanced while this node was running!
	currentActive := o.currentUpstreamActiveMapLocked(repoID)
	if !maps.Equal(pinnedUpstreams, currentActive) {
		n.BoundUpstreams = maps.Clone(pinnedUpstreams)
		n.State = NodeReverifyRequired
		return NodeReverifyRequired, nil
	}

	n.BoundUpstreams = maps.Clone(pinnedUpstreams)
	n.PendingImpact = nil
	if art != nil {
		o.applyNewUpstreamArtifactLocked(repoID, art, finalState)
	} else {
		n.State = finalState
		o.promoteReadyDownstreamsLocked()
	}
	return finalState, nil
}

// CommitNodeTransition transitions a running node (fenced by epoch) to a
// non-verified state such as NodeStale, NodeBlocked, or NodeFailed.
func (o *Orchestrator) CommitNodeTransition(repoID string, epoch int64, nextState NodeState, feedback string, gap *repotools.UpstreamGap) error {
	if o.cfg.Store != nil {
		verdict := ""
		if nextState == NodeFailed {
			verdict = quality.Rejected
		}
		if err := o.cfg.Store.CommitRepoNodeTransition(context.Background(), o.cfg.ChangeSetID, repoID, epoch, string(nextState), verdict, feedback); err != nil {
			if errors.Is(err, store.ErrOwnershipLost) {
				return ErrStaleEpoch
			}
			return err
		}
		_ = o.SyncFromMySQL(context.Background())
		if gap != nil {
			o.mu.Lock()
			g := *gap
			o.nodes[repoID].UpstreamGap = &g
			o.mu.Unlock()
		}
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	n, ok := o.nodes[repoID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNodeNotFound, repoID)
	}
	if n.State != NodeRunning || n.Epoch != epoch {
		return fmt.Errorf("%w: repo=%s got epoch=%d want epoch=%d state=%s", ErrStaleEpoch, repoID, epoch, n.Epoch, n.State)
	}
	n.State = nextState
	n.LeaseOwner = ""
	n.LastFeedback = feedback
	if gap != nil {
		g := *gap
		n.UpstreamGap = &g
	}
	if nextState == NodeFailed {
		n.LastDecision = quality.Rejected
	}
	return nil
}

func (o *Orchestrator) saveArtifactToMySQL(ctx context.Context, art *RepoArtifact) error {
	if o.cfg.Store == nil || art == nil {
		return nil
	}
	apiJSON := ""
	if art.ExportedAPI != nil {
		if raw, err := json.Marshal(art.ExportedAPI); err == nil {
			apiJSON = string(raw)
		}
	}
	return o.cfg.Store.SaveRepoArtifact(ctx, store.RepoArtifactRow{
		ID:                art.ID,
		ChangeSetID:       o.cfg.ChangeSetID,
		RepoID:            art.RepoID,
		BaseCommit:        art.BaseCommit,
		TreeSnapshotSHA:   art.TreeSnapshotSHA,
		ExportedAPIJSON:   apiJSON,
		MigrationContract: art.MigrationContract,
		VerificationMode:  art.VerificationMode,
		MaterializedDir:   art.MaterializedDir,
	})
}

// InvalidateForMainAdvance implements the SPEC ready_to_merge / pr_drafted
// invalidation rule when a repo's remote main branch moves forward.
func (o *Orchestrator) InvalidateForMainAdvance(repoID, newMainCommit string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	n, ok := o.nodes[repoID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNodeNotFound, repoID)
	}
	if n.BaseCommit == newMainCommit {
		return nil
	}
	n.BaseCommit = newMainCommit
	switch n.State {
	case NodeVerified, NodeNeedsAttention, NodePRDrafted, NodeReadyToMerge:
		n.State = NodeReverifyRequired
		if o.status == ChangeSetReadyToMerge || o.status == ChangeSetAwaitingReview {
			o.status = ChangeSetRunning
		}
	}
	return nil
}

func (o *Orchestrator) persistVerifiedArtifact(
	ctx context.Context,
	repoID, sourceDir, baseCommit, verificationMode string,
	depSpecs []graph.RepoSpec,
) (*RepoArtifact, error) {
	snapHash, err := o.cfg.CAS.PutWorkspace(ctx, sourceDir)
	if err != nil {
		return nil, fmt.Errorf("cas PutWorkspace(%s): %w", repoID, err)
	}

	o.mu.Lock()
	o.artifactSeq++
	artID := fmt.Sprintf("%s-art-p%d-%04d-%s", repoID, os.Getpid(), o.artifactSeq, snapHash[:10])
	o.mu.Unlock()

	matDir := filepath.Join(o.cfg.WorkRoot, "artifacts", artID)
	if err := o.cfg.CAS.RestoreToNewDir(ctx, snapHash, matDir); err != nil {
		return nil, fmt.Errorf("materialize artifact %s: %w", artID, err)
	}

	// Extract exported API for this newly verified artifact against its deps.
	targetSpec := graph.RepoSpec{ID: repoID, Dir: matDir}
	wsSpecs := append([]graph.RepoSpec{targetSpec}, depSpecs...)
	api, err := graph.ExtractModuleAPI(ctx, targetSpec, wsSpecs)
	if err != nil {
		return nil, fmt.Errorf("extract exported API for %s: %w", repoID, err)
	}

	return &RepoArtifact{
		ID:               artID,
		RepoID:           repoID,
		BaseCommit:       baseCommit,
		TreeSnapshotSHA:  snapHash,
		ExportedAPI:      api,
		VerificationMode: verificationMode,
		MaterializedDir:  matDir,
	}, nil
}

func (o *Orchestrator) applyNewUpstreamArtifactLocked(repoID string, art *RepoArtifact, targetState NodeState) {
	n := o.nodes[repoID]
	var prevAPI *graph.ModuleAPI
	if n.ActiveArtifactID != "" {
		if prevArt, ok := o.artifacts[n.ActiveArtifactID]; ok && prevArt.ExportedAPI != nil {
			prevAPI = prevArt.ExportedAPI
		}
	}
	if prevAPI == nil {
		prevAPI = o.baselineAPIs[repoID]
	}

	isRevision := n.ActiveArtifactID != ""
	var diff graph.APIDiff
	if prevAPI != nil && art.ExportedAPI != nil {
		diff = graph.DiffModuleAPI(prevAPI, art.ExportedAPI)
		art.MigrationContract = diff.FormatMigrationContract()
		o.latestUpDiffs[repoID] = diff
	}

	o.artifacts[art.ID] = art
	o.liveSnapshots[art.TreeSnapshotSHA] = true
	n.ActiveArtifactID = art.ID
	n.BoundUpstreams = o.currentUpstreamActiveMapLocked(repoID)
	n.State = targetState
	n.LastDecision = quality.ReadyForReview
	if targetState == NodeNeedsAttention {
		n.LastDecision = quality.NeedsAttention
	}

	// Compute static impact across transitive dependents so downstreams get exact
	// call sites (for repair) and semantic risk hints (for re-run-first triage).
	impact := graph.ComputeImpact(o.dag, repoID, diff, o.baselineRefs)
	impactByRepo := make(map[string]graph.DownstreamImpact, len(impact.Downstreams))
	for _, di := range impact.Downstreams {
		impactByRepo[di.RepoID] = di
	}

	if isRevision {
		for _, depID := range o.dag.TransitiveDependents(repoID) {
			dn := o.nodes[depID]
			if dn.Mode != graph.ModeAgentManaged {
				continue
			}
			if imp, ok := impactByRepo[depID]; ok {
				impCopy := imp
				dn.PendingImpact = &impCopy
			}
			switch dn.State {
			case NodeVerified, NodeNeedsAttention, NodePRDrafted, NodeReadyToMerge:
				dn.State = NodeReverifyRequired
			}
		}
	} else {
		for _, depID := range o.dag.TransitiveDependents(repoID) {
			dn := o.nodes[depID]
			if imp, ok := impactByRepo[depID]; ok && len(imp.CallSites) > 0 {
				impCopy := imp
				dn.PendingImpact = &impCopy
			}
		}
	}

	o.promoteReadyDownstreamsLocked()
}

func (o *Orchestrator) promoteReadyDownstreamsLocked() {
	for _, id := range o.dag.TopoOrder {
		n := o.nodes[id]
		if n.Mode != graph.ModeAgentManaged || n.State != NodePending {
			continue
		}
		if o.allDepsReadyForDownstreamLocked(id) {
			n.State = NodeReady
		}
	}
}

func (o *Orchestrator) allDepsReadyForDownstreamLocked(repoID string) bool {
	for _, depID := range o.nodes[repoID].Deps {
		dep := o.nodes[depID]
		if dep.ActiveArtifactID == "" {
			return false
		}
		switch dep.State {
		case NodeVerified, NodeNeedsAttention, NodePRDrafted, NodeReadyToMerge:
		default:
			return false
		}
	}
	return true
}

func (o *Orchestrator) currentUpstreamActiveMapLocked(repoID string) map[string]string {
	out := make(map[string]string)
	for _, depID := range o.dag.TransitiveDeps(repoID) {
		if artID := o.nodes[depID].ActiveArtifactID; artID != "" {
			out[depID] = artID
		}
	}
	return out
}

func (o *Orchestrator) resolveActiveCompileDepsLocked(repoID string) (map[string]string, []graph.RepoSpec, error) {
	dirs := make(map[string]string)
	var specs []graph.RepoSpec
	for _, depID := range o.dag.TransitiveCompileDeps(repoID) {
		dep := o.nodes[depID]
		dir := dep.BaseDir
		if dep.ActiveArtifactID != "" {
			if art, ok := o.artifacts[dep.ActiveArtifactID]; ok && art.MaterializedDir != "" {
				dir = art.MaterializedDir
			}
		}
		dirs[depID] = dir
		specs = append(specs, graph.RepoSpec{ID: depID, Dir: dir, Mode: dep.Mode})
	}
	return dirs, specs, nil
}

func (o *Orchestrator) resolvePinnedCompileDepsLocked(repoID string, pinned map[string]string) (map[string]string, []graph.RepoSpec, error) {
	dirs := make(map[string]string)
	var specs []graph.RepoSpec
	for _, depID := range o.dag.TransitiveCompileDeps(repoID) {
		artID, ok := pinned[depID]
		if !ok || artID == "" {
			return nil, nil, fmt.Errorf("missing pinned upstream artifact for %s -> %s", repoID, depID)
		}
		art, ok := o.artifacts[artID]
		if !ok || art.MaterializedDir == "" {
			return nil, nil, fmt.Errorf("pinned artifact %q not materialized", artID)
		}
		dirs[depID] = art.MaterializedDir
		specs = append(specs, graph.RepoSpec{ID: depID, Dir: art.MaterializedDir, Mode: o.nodes[depID].Mode})
	}
	return dirs, specs, nil
}

func (o *Orchestrator) buildMigrationPromptLocked(repoID string, pinned map[string]string) (contract string, callSites []string) {
	var parts []string
	var sites []string
	seenSite := make(map[string]bool)

	for _, depID := range o.dag.TransitiveDeps(repoID) {
		if artID := pinned[depID]; artID != "" {
			if art, ok := o.artifacts[artID]; ok && strings.TrimSpace(art.MigrationContract) != "" {
				parts = append(parts, art.MigrationContract)
			}
		}
		if diff, ok := o.latestUpDiffs[depID]; ok && diff.HasBreakingOrSignatureChanges() {
			imp := graph.ComputeImpact(o.dag, depID, diff, o.baselineRefs)
			for _, d := range imp.Downstreams {
				if d.RepoID != repoID {
					continue
				}
				for _, cs := range d.CallSites {
					line := fmt.Sprintf("%s:%d (%s)", cs.File, cs.Line, cs.SymbolKey)
					if !seenSite[line] {
						seenSite[line] = true
						sites = append(sites, line)
					}
				}
			}
		}
	}
	return strings.Join(parts, "\n\n"), sites
}

// VerifyInvariantI1 checks offline that every verified/needs_attention node
// binds the exact active artifact of every transitive upstream dependency.
func (o *Orchestrator) VerifyInvariantI1() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	var violations []string
	for _, id := range o.dag.TopoOrder {
		n := o.nodes[id]
		if n.State != NodeVerified && n.State != NodeNeedsAttention && n.State != NodePRDrafted && n.State != NodeReadyToMerge {
			continue
		}
		if n.ActiveArtifactID == "" {
			violations = append(violations, fmt.Sprintf("%s is %s without active_artifact_id", id, n.State))
		}
		for _, depID := range o.dag.TransitiveDeps(id) {
			want := o.nodes[depID].ActiveArtifactID
			got := n.BoundUpstreams[depID]
			if got != want {
				violations = append(violations, fmt.Sprintf("%s bound %s=%q != active %q", id, depID, got, want))
			}
		}
	}
	return violations
}
