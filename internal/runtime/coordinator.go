package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/workflow"
)

// Options configures host dependencies injected into a Coordinator.
type Options struct {
	Backend         execution.Executor
	ModelFactory    func(repoID string, attempt int) (agent.Model, error)
	CompactionModel agent.Model // optional model for compaction checkpoints
	BudgetProfile   *budget.Profile
	Forge           delivery.Forge
	// GoCacheSeedDir optionally provides an already-warmed trusted read-only GOCACHE
	// seed directory (skipping per-Coordinator baseline cache warming).
	GoCacheSeedDir string
	// SkipCacheWarm disables baseline GOCACHE seed pre-warming (useful in tiny unit tests).
	SkipCacheWarm bool
	// ControlOnly opens an EXISTING ChangeSet for control-plane commands
	// (review, cancel, export, publish) without any execution side effects: it
	// never bootstraps a ChangeSet, clones sources, warms caches, captures
	// baselines or ingests upstream revisions, needs no Backend, and refuses
	// Run / release / upstream ingest.
	ControlOnly bool
}

// ErrControlOnly is returned when an execution operation is invoked on a
// Coordinator opened with Options.ControlOnly.
var ErrControlOnly = errors.New("coordinator opened in control-only mode")

// NodeMetrics aggregates execution counters recorded during this Coordinator session.
type NodeMetrics struct {
	LLMCalls         int
	ToolCalls        int
	Rounds           int
	Compactions      int
	OffloadedOutputs int
}

// TimingStats aggregates wall-clock durations for static impact analysis and
// graded coverage-evidence checks executed during this Coordinator session.
type TimingStats struct {
	ImpactAnalysisCount    int           `json:"impact_analysis_count"`
	ImpactAnalysisDuration time.Duration `json:"impact_analysis_duration"`
	EvidenceCheckCount     int           `json:"evidence_check_count"`
	EvidenceCheckDuration  time.Duration `json:"evidence_check_duration"`
}

// Coordinator is the single-writer, event-sourced runtime for a multi-repo ChangeSet.
// Delivery reconciliation lives in delivery.go, static impact analysis in impact.go,
// predictive GOWORK=off release verification in release.go, and node execution in runner.go.
type Coordinator struct {
	spec           ChangeSetSpec
	opts           Options
	backend        execution.Executor
	forge          delivery.Forge
	journal        *workflow.FileJournal
	cas            *cas.LocalFSStore
	dag            *graph.DAG
	repos          map[string]materializedRepo
	goCacheSeedDir string

	budgetMu     sync.Mutex
	budgetLedger *budget.Ledger
	running      atomic.Bool

	// wake nudges the Run loop when the schedulable set changes outside a
	// unit completion (an interface publication).
	wake chan struct{}

	mu         sync.Mutex
	state      workflow.State
	guides     map[string]string
	metrics    map[string]NodeMetrics
	changeSpec *changespec.Manifest
	timing     TimingStats
}

// Open initializes a new ChangeSet or resumes an existing one from spec.StateDir.
// It acquires the exclusive FileJournal flock, replays all committed events,
// initializes Forge (from opts.Forge or spec.Forge), captures fail-closed
// baselines for any uninitialized node, and pre-warms GoCacheSeedDir.
func Open(ctx context.Context, spec ChangeSetSpec, opts Options) (*Coordinator, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if opts.ControlOnly {
		if _, err := os.Stat(workflow.JournalPath(spec.StateDir)); err != nil {
			return nil, fmt.Errorf("no ChangeSet journal in %s (control commands never create one; run `harness run` first): %w", spec.StateDir, err)
		}
	} else {
		if opts.Backend == nil {
			return nil, errors.New("execution backend is required (use Docker or explicit Local)")
		}
		if err := os.MkdirAll(spec.StateDir, 0o755); err != nil {
			return nil, err
		}
		for _, sub := range []string{"cas", "runs", "cache-seed", "budget"} {
			if err := os.MkdirAll(filepath.Join(spec.StateDir, sub), 0o755); err != nil {
				return nil, err
			}
		}
	}

	journal, err := workflow.OpenFileJournal(spec.StateDir)
	if err != nil {
		return nil, fmt.Errorf("open workflow journal: %w", err)
	}
	blobStore, err := cas.NewLocalFSStore(filepath.Join(spec.StateDir, "cas"))
	if err != nil {
		_ = journal.Close()
		return nil, fmt.Errorf("open cas store: %w", err)
	}

	forge := opts.Forge
	if forge == nil && spec.Forge != nil {
		forge, err = spec.Forge.BuildForge(blobStore)
		if err != nil {
			_ = journal.Close()
			return nil, fmt.Errorf("configure forge: %w", err)
		}
	}

	repos, err := materializeRepos(spec.StateDir, spec.Repos, !opts.ControlOnly)
	if err != nil {
		_ = journal.Close()
		return nil, err
	}

	// Build unified compile + runtime dependency DAG.
	var repoSpecs []graph.RepoSpec
	for _, r := range spec.Repos {
		mode := graph.ModeAgentManaged
		if r.Kind == workflow.KindExternal {
			mode = graph.ModeExternal
		}
		repoSpecs = append(repoSpecs, graph.RepoSpec{
			ID:   r.ID,
			Dir:  repos[r.ID].BaselineDir,
			Mode: mode,
		})
	}
	var svcEdges []graph.ServiceEdge
	for _, e := range spec.ContractEdges {
		svcEdges = append(svcEdges, graph.ServiceEdge{
			FromRepo: e.From,
			ToRepo:   e.To,
			Protocol: e.Protocol,
			Contract: e.Contract,
		})
	}
	dag, err := graph.BuildDAGWithTopology(repoSpecs, svcEdges)
	if err != nil {
		_ = journal.Close()
		return nil, fmt.Errorf("build dependency DAG: %w", err)
	}

	guides := make(map[string]string, len(spec.Repos))
	for _, r := range spec.Repos {
		if r.MigrationGuide != "" {
			guides[r.ID] = r.MigrationGuide
		}
	}

	var loadedChangeSpec *changespec.Manifest
	if spec.Verification != nil && strings.TrimSpace(spec.Verification.ChangeSpecPath) != "" {
		m, err := changespec.LoadManifest(spec.Verification.ChangeSpecPath)
		if err != nil {
			_ = journal.Close()
			return nil, fmt.Errorf("load verification changespec: %w", err)
		}
		if !m.Approved {
			_ = journal.Close()
			return nil, fmt.Errorf("unapproved verification specification %s", m.ID)
		}
		if !opts.ControlOnly {
			if err := m.PinModule(); err != nil {
				_ = journal.Close()
				return nil, err
			}
		}
		m.ModuleDir = m.ResolvedModuleDir()
		loadedChangeSpec = &m
	}

	c := &Coordinator{
		spec:       spec,
		opts:       opts,
		backend:    opts.Backend,
		forge:      forge,
		journal:    journal,
		cas:        blobStore,
		dag:        dag,
		repos:      repos,
		guides:     guides,
		metrics:    make(map[string]NodeMetrics),
		wake:       make(chan struct{}, 1),
		changeSpec: loadedChangeSpec,
	}

	// Replay existing journal or bootstrap a brand new ChangeSet.
	events, err := journal.Load(ctx)
	if err != nil {
		_ = journal.Close()
		return nil, fmt.Errorf("load journal: %w", err)
	}
	if len(events) > 0 {
		st, err := workflow.Fold(events)
		if err != nil {
			_ = journal.Close()
			return nil, fmt.Errorf("fold journal: %w", err)
		}
		if v := workflow.CheckInvariants(st); len(v) > 0 {
			_ = journal.Close()
			return nil, fmt.Errorf("recovered workflow state violates invariants: %v", v)
		}
		c.state = st
		if n := st.Nodes[workflow.SpecNodeID]; n != nil && n.ActiveArtifactID != "" {
			raw, err := c.cas.GetBlob(ctx, n.ActiveArtifactID)
			var pinned changespec.Manifest
			if err != nil || json.Unmarshal(raw, &pinned) != nil || !pinned.Approved || pinned.Validate() != nil {
				_ = journal.Close()
				return nil, fmt.Errorf("cannot recover approved specification %s", n.ActiveArtifactID)
			}
			if loadedChangeSpec != nil {
				pinned.LoadedDir = loadedChangeSpec.LoadedDir
			}
			c.changeSpec = &pinned
		}
	} else {
		if opts.ControlOnly {
			_ = journal.Close()
			return nil, fmt.Errorf("ChangeSet journal in %s is empty (control commands never bootstrap)", spec.StateDir)
		}
		if err := c.bootstrapNewChangeSet(ctx); err != nil {
			_ = journal.Close()
			return nil, err
		}
	}

	if opts.ControlOnly {
		if err := checkSpecMatchesState(spec, c.state); err != nil {
			_ = journal.Close()
			return nil, err
		}
		return c, nil
	}

	// Pre-warm trusted read-only GoCacheSeedDir once from baseline (or reuse caller's seed).
	if opts.GoCacheSeedDir != "" {
		c.goCacheSeedDir = opts.GoCacheSeedDir
	} else if !opts.SkipCacheWarm {
		seedDir := filepath.Join(spec.StateDir, "cache-seed")
		if err := c.warmGoCacheSeed(ctx, seedDir); err != nil {
			_ = journal.Close()
			return nil, err
		}
		c.goCacheSeedDir = seedDir
	}

	// Fail-closed baseline capture for any node missing BaselineCaptured.
	if err := c.ensureBaselinesCaptured(ctx); err != nil {
		_ = journal.Close()
		return nil, err
	}

	// If any External repo declared a pre-configured TargetDir/TargetRef and hasn't
	// been ingested yet, ingest it now so downstream nodes see the new contract.
	for _, r := range spec.Repos {
		mr := repos[r.ID]
		if r.Kind == workflow.KindExternal && mr.TargetDir != "" {
			targetArt, err := c.cas.PutWorkspace(ctx, mr.TargetDir)
			if err != nil {
				_ = journal.Close()
				return nil, fmt.Errorf("snapshot external target %s: %w", r.ID, err)
			}
			if c.State().Nodes[r.ID].ActiveArtifactID != targetArt {
				if err := c.IngestUpstreamRevision(ctx, r.ID, mr.TargetDir, r.MigrationGuide); err != nil {
					_ = journal.Close()
					return nil, err
				}
			}
		}
	}

	return c, nil
}

// checkSpecMatchesState fails closed when a control command is pointed at a
// ChangeSet whose nodes differ from the spec it was given (wrong state dir or
// wrong spec file), since export/publish resolve sources from the spec.
func checkSpecMatchesState(spec ChangeSetSpec, st workflow.State) error {
	if st.ChangeSetID != "" && spec.ID != "" && st.ChangeSetID != spec.ID {
		return fmt.Errorf("spec id %q does not match ChangeSet %q in %s", spec.ID, st.ChangeSetID, spec.StateDir)
	}
	expectedNodes := len(spec.Repos)
	if _, hasSpecNode := st.Nodes[workflow.SpecNodeID]; hasSpecNode {
		expectedNodes++
	}
	if expectedNodes != len(st.Nodes) {
		return fmt.Errorf("spec declares %d repos but ChangeSet %s has %d nodes", len(spec.Repos), st.ChangeSetID, len(st.Nodes))
	}
	for _, r := range spec.Repos {
		n := st.Nodes[r.ID]
		if n == nil {
			return fmt.Errorf("spec repo %s is not a node of ChangeSet %s", r.ID, st.ChangeSetID)
		}
		if n.Kind != r.Kind {
			return fmt.Errorf("spec repo %s kind %s does not match ChangeSet node kind %s", r.ID, r.Kind, n.Kind)
		}
	}
	return nil
}

// Close releases the exclusive FileJournal lock.
func (c *Coordinator) Close() error {
	return c.journal.Close()
}

// State returns a deep copy of the current folded workflow.State.
func (c *Coordinator) State() workflow.State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.Clone()
}

// Metrics returns accumulated LLM/tool call counters for this session.
func (c *Coordinator) Metrics() map[string]NodeMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]NodeMetrics, len(c.metrics))
	for k, v := range c.metrics {
		out[k] = v
	}
	return out
}

// TimingStats returns accumulated impact-analysis and evidence-check durations.
func (c *Coordinator) TimingStats() TimingStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.timing
}

func (c *Coordinator) recordImpactAnalysisDuration(d time.Duration) {
	c.mu.Lock()
	c.timing.ImpactAnalysisCount++
	c.timing.ImpactAnalysisDuration += d
	c.mu.Unlock()
}

func (c *Coordinator) recordEvidenceCheckDuration(d time.Duration) {
	c.mu.Lock()
	c.timing.EvidenceCheckCount++
	c.timing.EvidenceCheckDuration += d
	c.mu.Unlock()
}

// CAS exposes the unified content-addressed store for inspection or export.
func (c *Coordinator) CAS() *cas.LocalFSStore { return c.cas }

// BudgetSnapshot returns the authoritative upper-bound budget ledger snapshot (if enabled).
func (c *Coordinator) BudgetSnapshot() *budget.Snapshot {
	c.budgetMu.Lock()
	ledger := c.budgetLedger
	c.budgetMu.Unlock()
	if ledger == nil {
		return nil
	}
	snap := ledger.Snapshot()
	return &snap
}

// Run executes the ChangeSet purely within the local workflow kernel to
// quiescence using structured concurrency and continuous dependency-ready
// scheduling (no wave barrier, zero external Forge side effects):
//  1. Rejects concurrent Run() calls on the same Coordinator instance.
//  2. Derives a cancellable runCtx and WaitGroup so any early exit cancels and
//     joins ALL in-flight node goroutines (zero orphan LLM/checkpoint workers).
//  3. External delivery is completely decoupled into stateless Export / Publish.
func (c *Coordinator) Run(ctx context.Context) (workflow.State, error) {
	if c.opts.ControlOnly {
		return c.State(), fmt.Errorf("%w: Run", ErrControlOnly)
	}
	if !c.running.CompareAndSwap(false, true) {
		return c.State(), errors.New("coordinator Run is already active in this process")
	}
	defer c.running.Store(false)

	// If a prior process crashed mid-release, roll it back transactionally first.
	if st := c.State(); st.Release != nil && st.Release.InFlight {
		if err := c.appendEvent(ctx, workflow.EventReleaseFailed, workflow.ReleaseFailedPayload{
			ReleaseAttempt: st.Release.Attempt,
			Reason:         "interrupted by process restart; rolled back before resuming",
		}); err != nil {
			return c.State(), err
		}
	}

	type unitDone struct {
		unitID  string
		multi   bool
		lead    string
		attempt int
		outcome unitOutcome
		err     error
	}

	// Structured concurrency scope: ANY return from Run cancels runCtx and waits
	// for every launched worker goroutine to terminate cleanly!
	runCtx, cancelRun := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelRun()
		wg.Wait()
	}()

	sem := make(chan struct{}, c.spec.Concurrency)
	doneCh := make(chan unitDone, len(c.dag.TopoOrder)+2)
	inFlight := make(map[string]bool) // keyed by work unit ID

	launch := func(unitID string, resumeCP *workflow.CheckpointRef) {
		inFlight[unitID] = true
		sem <- struct{}{}
		wg.Add(1)
		req := c.buildUnitRunRequest(c.State(), unitID, resumeCP)
		go func(r unitRunRequest) {
			defer wg.Done()
			defer func() { <-sem }()
			out, err := c.executeUnitAttempt(runCtx, r)
			doneCh <- unitDone{unitID: r.UnitID, multi: r.Multi, lead: r.Members[0].RepoID, attempt: r.Members[0].Attempt, outcome: out, err: err}
		}(req)
	}

	// Step 1: Resume any unit left running by a prior crash (from its lead's
	// checkpoint for the current attempt).
	initState := c.State()
	for _, id := range initState.TopoOrder {
		n := initState.Nodes[id]
		if n.Kind != workflow.KindAgentManaged || n.Status != workflow.StatusRunning {
			continue
		}
		uid := workflow.UnitOf(n)
		if inFlight[uid] {
			continue
		}
		launch(uid, checkpointForAttempt(initState.Nodes[workflow.UnitLead(initState, uid)]))
	}

	// Step 2: Continuous scheduling loop over ready work units.
	for {
		cur := c.State()
		if cur.Status == workflow.ChangeSetCanceled {
			break
		}
		if c.spec.OnlineMerge {
			merged, err := c.mergeCoupledUnits(runCtx, cur)
			if err != nil {
				return cur, err
			}
			if merged {
				continue
			}
		}
		for _, uid := range workflow.ReadyUnits(cur) {
			if inFlight[uid] {
				continue
			}
			if err := c.startUnit(runCtx, cur, uid, false); err != nil {
				return c.State(), err
			}
			launch(uid, nil)
		}
		// Interface-first speculation: only into FREE concurrency slots, so a
		// speculative start never queues behind (or delays) final work.
		if c.speculationEnabled() {
			cur = c.State()
			for _, uid := range workflow.SpeculativeReadyUnits(cur) {
				if inFlight[uid] || len(sem) >= cap(sem) {
					continue
				}
				if err := c.startUnit(runCtx, cur, uid, true); err != nil {
					return c.State(), err
				}
				launch(uid, nil)
				cur = c.State()
			}
		}

		if len(inFlight) == 0 {
			break
		}

		select {
		case <-runCtx.Done():
			return c.State(), runCtx.Err()
		case <-c.wake:
			continue
		case res := <-doneCh:
			delete(inFlight, res.unitID)
			stats := NodeOutcome{LLMCalls: res.outcome.LLMCalls, ToolCalls: res.outcome.ToolCalls, Rounds: res.outcome.Rounds, ContextStats: res.outcome.ContextStats}
			c.recordMetrics(res.lead, stats)
			if res.err != nil {
				if err := c.failUnitAttempt(context.WithoutCancel(runCtx), res.unitID, res.multi, res.attempt, res.err.Error()); err != nil {
					return c.State(), err
				}
				continue
			}
			if !res.multi {
				o := res.outcome.Members[res.lead]
				o.LLMCalls, o.ToolCalls, o.Rounds, o.ContextStats = stats.LLMCalls, stats.ToolCalls, stats.Rounds, stats.ContextStats
				if err := c.commitNodeOutcome(runCtx, res.lead, res.attempt, o); err != nil {
					return c.State(), err
				}
				continue
			}
			if err := c.commitUnitOutcome(runCtx, res.unitID, res.attempt, res.outcome); err != nil {
				return c.State(), err
			}
		}
	}

	// All worker goroutines have completed; run optional auto-release (pure local kernel).
	if c.spec.AutoRelease && workflow.AllReadyForRelease(c.State()) {
		if err := c.Release(ctx); err != nil {
			return c.State(), err
		}
	}
	return c.State(), nil
}

// RunReleaseWithFeedback executes VerifyPredictiveRelease and, if a new->new
// cross-service black-box contract check fails on an AgentManaged caller node,
// feeds the sanitized contract diagnostics back into that caller node via
// EventContractFeedback, runs an incremental DAG repair pass, and retries
// predictive release (up to maxContractRepairRounds times).
func (c *Coordinator) RunReleaseWithFeedback(ctx context.Context, opts ReleaseOptions, maxContractRepairRounds int) error {
	if c.opts.ControlOnly {
		return fmt.Errorf("%w: release", ErrControlOnly)
	}
	for attempt := 0; attempt <= maxContractRepairRounds; attempt++ {
		err := c.VerifyPredictiveRelease(ctx, opts)
		if err == nil {
			return nil
		}
		var specErr *specRepairError
		if errors.As(err, &specErr) && attempt < maxContractRepairRounds {
			if _, runErr := c.Run(ctx); runErr != nil {
				return runErr
			}
			if !workflow.AllReadyForRelease(c.State()) {
				return err
			}
			continue
		}
		var cfErr *ContractFailureError
		if !errors.As(err, &cfErr) || attempt == maxContractRepairRounds {
			return err
		}
		st := c.State()
		target := st.Nodes[cfErr.FromRepo]
		if target == nil || target.Kind != workflow.KindAgentManaged || target.Status != workflow.StatusVerified {
			return err
		}
		fb := fmt.Sprintf("Cross-service black-box contract check (%s) failed during predictive release:\n%s\n\nInspect upstream %s HTTP/RPC contract requirements (including required headers, fields, or status codes) and update %s so both services interoperate cleanly.",
			cfErr.Edge, cfErr.Reason, cfErr.ToRepo, cfErr.FromRepo)
		if fbErr := c.appendEvent(ctx, workflow.EventContractFeedback, workflow.ContractFeedbackPayload{
			RepoID:   cfErr.FromRepo,
			Edge:     cfErr.Edge,
			Feedback: fb,
		}); fbErr != nil {
			return err
		}
		if _, runErr := c.Run(ctx); runErr != nil {
			return runErr
		}
		if !workflow.AllReadyForRelease(c.State()) {
			return err
		}
	}
	return errors.New("unreachable")
}

// IngestUpstreamRevision snapshots a new revision of an External upstream repo
// into CAS, computes fail-closed static API/constant diff impacts for all
// transitive AgentManaged downstreams, and appends EventUpstreamIngested.
func (c *Coordinator) IngestUpstreamRevision(ctx context.Context, repoID, newDir, migrationGuide string) error {
	if c.opts.ControlOnly {
		return fmt.Errorf("%w: upstream ingest", ErrControlOnly)
	}
	if _, ok := c.repos[repoID]; !ok {
		return fmt.Errorf("%w: %s", workflow.ErrUnknownNode, repoID)
	}
	artID, err := c.cas.PutWorkspace(ctx, newDir)
	if err != nil {
		return fmt.Errorf("snapshot upstream %s: %w", repoID, err)
	}
	if strings.TrimSpace(migrationGuide) != "" {
		c.mu.Lock()
		c.guides[repoID] = strings.TrimSpace(migrationGuide)
		c.mu.Unlock()
	}
	var impacts map[string]*workflow.ImpactSummary
	switch {
	case c.gradedEnabled():
		if c.needsGradedImpacts(repoID) {
			impacts = c.computeGradedImpacts(ctx, repoID, artID, newDir)
		}
	case c.hasVerifiedDownstreams(repoID):
		impacts = c.computeDownstreamImpacts(ctx, repoID, artID, newDir)
	}
	return c.appendEvent(ctx, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{
		RepoID:            repoID,
		ArtifactID:        artID,
		DownstreamImpacts: impacts,
	})
}

// Approve promotes a needs_attention node to verified.
func (c *Coordinator) Approve(ctx context.Context, repoID, reviewer, note string) error {
	return c.appendEvent(ctx, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{
		RepoID: repoID, Reviewer: reviewer, Note: note,
	})
}

// Reject sends a node back to stale with human review feedback.
func (c *Coordinator) Reject(ctx context.Context, repoID, reviewer, feedback string) error {
	return c.appendEvent(ctx, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{
		RepoID: repoID, Reviewer: reviewer, Feedback: feedback,
	})
}

// ResolveGap unblocks a blocked node so it re-enters stale (preserving its LastCheckpoint workspace).
func (c *Coordinator) ResolveGap(ctx context.Context, repoID, note string) error {
	return c.appendEvent(ctx, workflow.EventGapResolved, workflow.GapResolvedPayload{
		RepoID: repoID, Note: note,
	})
}

// NotifyMainAdvanced invalidates affected verified / ready_to_merge nodes to reverify_required.
func (c *Coordinator) NotifyMainAdvanced(ctx context.Context, repoID, newBaseCommit string) error {
	return c.appendEvent(ctx, workflow.EventMainAdvanced, workflow.MainAdvancedPayload{
		RepoID: repoID, NewBaseCommit: newBaseCommit,
	})
}

// Cancel cleanly cancels the ChangeSet in the local journal. Run `harness publish`
// afterward if remote PRs/branches need to be closed and deleted.
func (c *Coordinator) Cancel(ctx context.Context, reason string) error {
	return c.appendEvent(ctx, workflow.EventChangeSetCanceled, workflow.ChangeSetCanceledPayload{
		Reason: reason,
	})
}

func (c *Coordinator) bootstrapNewChangeSet(ctx context.Context) error {
	plan, err := planWorkUnits(ctx, c.planInput())
	if err != nil {
		return fmt.Errorf("plan work units: %w", err)
	}
	topoOrder := slices.Clone(c.dag.TopoOrder)
	nodes := make([]workflow.NodeInitSpec, 0, len(c.dag.TopoOrder)+1)
	hasChangeSpec := c.changeSpec != nil
	if hasChangeSpec {
		rawSpec, err := json.MarshalIndent(c.changeSpec, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal changespec: %w", err)
		}
		specArt, err := c.cas.PutBlob(ctx, rawSpec)
		if err != nil {
			return fmt.Errorf("store changespec in CAS: %w", err)
		}
		topoOrder = append([]string{workflow.SpecNodeID}, topoOrder...)
		nodes = append(nodes, workflow.NodeInitSpec{
			RepoID:           workflow.SpecNodeID,
			Kind:             workflow.KindExternal,
			InitialArtifact:  specArt,
			BaselineArtifact: specArt,
		})
	}
	for _, id := range c.dag.TopoOrder {
		dn := c.dag.Nodes[id]
		mr := c.repos[id]
		kind := mr.Source.Kind
		initArt := ""
		baseArt, err := c.cas.PutWorkspace(ctx, mr.BaselineDir)
		if err != nil {
			return fmt.Errorf("snapshot baseline %s: %w", id, err)
		}
		if kind == workflow.KindExternal {
			initArt = baseArt
		}
		deps := slices.Clone(dn.Deps)
		tDeps := c.dag.TransitiveDeps(id)
		if hasChangeSpec && kind == workflow.KindAgentManaged {
			deps = append([]string{workflow.SpecNodeID}, deps...)
			tDeps = append([]string{workflow.SpecNodeID}, tDeps...)
		}
		nodes = append(nodes, workflow.NodeInitSpec{
			RepoID:           id,
			Kind:             kind,
			Deps:             deps,
			TransitiveDeps:   tDeps,
			RuntimeDeps:      dn.RuntimeDeps,
			InitialArtifact:  initArt,
			BaselineCommit:   mr.BaseCommit,
			BaselineArtifact: baseArt,
			Unit:             plan.UnitOf(id),
		})
	}
	return c.appendEvent(ctx, workflow.EventChangeSetCreated, workflow.ChangeSetCreatedPayload{
		ChangeSetID: c.spec.ID,
		SpecDigest:  c.spec.Digest(),
		TopoOrder:   topoOrder,
		Nodes:       nodes,
	})
}

func (c *Coordinator) planInput() planInput {
	in := planInput{
		DAG:          c.dag,
		Kinds:        make(map[string]workflow.NodeKind, len(c.repos)),
		TargetDirs:   make(map[string]string),
		Granularity:  c.spec.Granularity,
		MaxUnitRepos: c.spec.MaxUnitRepos, Sources: c.spec.Repos, UnitContextTokens: c.spec.UnitContextTokens,
	}
	for id, mr := range c.repos {
		in.Kinds[id] = mr.Source.Kind
		if mr.TargetDir != "" {
			in.TargetDirs[id] = mr.TargetDir
		}
	}
	return in
}

func (c *Coordinator) warmGoCacheSeed(ctx context.Context, seedDir string) error {
	leafID := c.dag.TopoOrder[len(c.dag.TopoOrder)-1]
	upDirs := make(map[string]string)
	for _, id := range c.dag.TopoOrder {
		if id != leafID {
			upDirs[id] = c.repos[id].BaselineDir
		}
	}
	return gate.WarmBaselineGoCache(ctx, c.backend, gate.OverlaySpec{
		TargetRepoID: leafID,
		TargetDir:    c.repos[leafID].BaselineDir,
		UpstreamDirs: upDirs,
	}, seedDir, "")
}

func (c *Coordinator) ensureBaselinesCaptured(ctx context.Context) error {
	cur := c.State()
	for _, id := range cur.TopoOrder {
		n := cur.Nodes[id]
		if n.Kind != workflow.KindAgentManaged {
			continue
		}
		// Use explicit BaselineCaptured boolean so 0-test repos are not re-captured on every Open!
		if n.BaselineCaptured {
			continue
		}
		mr := c.repos[id]
		compileDeps := c.dag.TransitiveCompileDeps(id)
		baseUp := make(map[string]string, len(compileDeps))
		for _, depID := range compileDeps {
			baseUp[depID] = c.repos[depID].BaselineDir
		}
		passed, err := gate.CaptureBaselinePassedTests(ctx, c.backend, gate.OverlaySpec{
			TargetRepoID: id,
			TargetDir:    mr.BaselineDir,
			UpstreamDirs: baseUp,
		}, gate.OverlayOptions{
			AcceptanceMode: true,
			GoCacheSeedDir: c.goCacheSeedDir,
		})
		if err != nil {
			return fmt.Errorf("fail-closed baseline capture for %s: %w", id, err)
		}
		encoded := make([]string, len(passed))
		for i, k := range passed {
			encoded[i] = k.String()
		}
		baseArt := n.BaselineArtifact
		if baseArt == "" {
			baseArt, err = c.cas.PutWorkspace(ctx, mr.BaselineDir)
			if err != nil {
				return err
			}
		}
		if err := c.appendEvent(ctx, workflow.EventBaselineCaptured, workflow.BaselineCapturedPayload{
			RepoID:           id,
			BaselineCommit:   mr.BaseCommit,
			BaselineArtifact: baseArt,
			BaselinePassed:   encoded,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (c *Coordinator) buildNodeRunRequest(node *workflow.NodeState, resumeCP *workflow.CheckpointRef) nodeRunRequest {
	mr := c.repos[node.RepoID]
	c.mu.Lock()
	guidesCopy := make(map[string]string, len(c.guides))
	for k, v := range c.guides {
		guidesCopy[k] = v
	}
	c.mu.Unlock()
	return nodeRunRequest{
		RepoID:             node.RepoID,
		Attempt:            node.Attempt,
		ReverifyOnly:       node.ReverifyOnly,
		BaselineDir:        mr.BaselineDir,
		InitialArtID:       node.ActiveArtifactID,
		ResumeWorkspaceCAS: node.ResumeWorkspaceCAS,
		BaselinePassed:     parseTestKeys(node.BaselinePassed),
		PinnedUpstreams:    node.PinnedUpstreams,
		PendingImpact:      node.PendingImpact,
		ResumeCP:           resumeCP,
		LastGate:           node.LastGate,
		ReviewFeedback:     node.ReviewFeedback,
		ProtectedPaths:     mr.Source.ProtectedPaths,
		FrozenTests:        mr.Source.FrozenTests,
		FrozenFeedback:     c.spec.FrozenFeedback,
		MigrationGuides:    guidesCopy,
		ModelFactory:       c.opts.ModelFactory,
		CompactionModel:    c.opts.CompactionModel,
		Speculative:        node.Status == workflow.StatusRunning && len(node.SpecBasis) > 0,
		SpecBasis:          node.SpecBasis,
		SpecMisses:         node.SpecMisses,
	}
}

// downstreamImpactsFor computes static downstream impact hints for a newly
// verified artifact, only when verified/needs_attention/ready_to_merge
// downstreams already exist (avoiding a wasted go/packages load on first pass).
func (c *Coordinator) downstreamImpactsFor(ctx context.Context, repoID, artifactID string) map[string]*workflow.ImpactSummary {
	graded := c.gradedEnabled()
	if (graded && !c.needsGradedImpacts(repoID)) || (!graded && !c.hasVerifiedDownstreams(repoID)) {
		return nil
	}
	tmpDir, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "impact-up-*")
	if err != nil {
		return nil
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	if c.cas.RestoreToNewDir(ctx, artifactID, tmpDir) != nil {
		return nil
	}
	if graded {
		return c.computeGradedImpacts(ctx, repoID, artifactID, tmpDir)
	}
	return c.computeDownstreamImpacts(ctx, repoID, artifactID, tmpDir)
}

// buildUnitRunRequest assembles the run request of unitID's current attempt.
func (c *Coordinator) buildUnitRunRequest(st workflow.State, unitID string, resumeCP *workflow.CheckpointRef) unitRunRequest {
	members := workflow.UnitMembers(st, unitID)
	req := unitRunRequest{UnitID: unitID, Multi: len(members) > 0 && st.Nodes[members[0]].Unit != ""}
	for _, id := range members {
		req.Members = append(req.Members, c.buildNodeRunRequest(st.Nodes[id], nil))
	}
	if len(req.Members) > 0 {
		req.Members[0].ResumeCP = resumeCP
		req.Members[0].InterfaceFor = c.interfaceDownstreams(st, members)
	}
	return req
}

// startUnit journals the start of unitID's next attempt with its upstream pins
// (speculative: pinned to published interfaces / provisional artifacts).
func (c *Coordinator) startUnit(ctx context.Context, cur workflow.State, unitID string, speculative bool) error {
	pins, ok := workflow.StartPins(cur, unitID, speculative)
	if !ok {
		return fmt.Errorf("work unit %s has no valid start pins (speculative=%v)", unitID, speculative)
	}
	if n := cur.Nodes[unitID]; n != nil && n.Unit == "" {
		return c.appendEvent(ctx, workflow.EventNodeStarted, workflow.NodeStartedPayload{
			RepoID:          unitID,
			Attempt:         n.Attempt + 1,
			ReverifyOnly:    !speculative && n.Status == workflow.StatusReverifyRequired,
			PinnedUpstreams: pins[unitID],
			Speculative:     speculative,
		})
	}
	members := workflow.UnitMembers(cur, unitID)
	return c.appendEvent(ctx, workflow.EventUnitStarted, workflow.UnitStartedPayload{
		UnitID:          unitID,
		Attempt:         cur.Nodes[members[0]].Attempt + 1,
		ReverifyOnly:    !speculative && workflow.UnitReverifyOnly(cur, unitID),
		PinnedUpstreams: pins,
		Speculative:     speculative,
	})
}

// failUnitAttempt records an infrastructure failure of a unit attempt.
func (c *Coordinator) failUnitAttempt(ctx context.Context, unitID string, multi bool, attempt int, reason string) error {
	if !multi {
		// Best effort, as before: a stale attempt simply stays fenced.
		_ = c.appendEvent(ctx, workflow.EventNodeFailed, workflow.NodeFailedPayload{RepoID: unitID, Attempt: attempt, Reason: reason})
		return nil
	}
	var members []workflow.UnitMemberOutcome
	for _, id := range workflow.UnitMembers(c.State(), unitID) {
		members = append(members, workflow.UnitMemberOutcome{RepoID: id, Status: workflow.StatusFailed, Reason: reason})
	}
	_ = c.appendEvent(ctx, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{UnitID: unitID, Attempt: attempt, Members: members})
	return nil
}

// commitUnitOutcome atomically records every member's outcome of a unit attempt.
func (c *Coordinator) commitUnitOutcome(ctx context.Context, unitID string, attempt int, out unitOutcome) error {
	var members []workflow.UnitMemberOutcome
	for _, id := range workflow.UnitMembers(c.State(), unitID) {
		o, ok := out.Members[id]
		if !ok {
			o = NodeOutcome{Status: workflow.StatusFailed, Reason: "unit attempt produced no outcome for this member"}
		}
		mo := workflow.UnitMemberOutcome{
			EvidenceKind: o.EvidenceKind, BehaviorEvidenceRef: o.BehaviorEvidenceRef,
			RepoID: id, Status: o.Status, ArtifactID: o.ArtifactID, EvidenceRef: o.EvidenceRef,
			Reason: o.Reason, GapKind: o.GapKind, Feedback: o.Feedback, APIDigest: o.APIDigest,
			EvidenceCovered: o.EvidenceCovered, EvidenceMissing: o.EvidenceMissing,
			FixedExamples: o.FixedExamples, RiskTier: o.RiskTier, EvidenceBundleRef: o.EvidenceBundleRef,
		}
		if o.Status == workflow.StatusVerified {
			mo.ConfirmationImpacts = c.confirmationImpacts(ctx, id, o.ArtifactID)
			mo.DownstreamImpacts = c.downstreamImpactsFor(ctx, id, o.ArtifactID)
		}
		members = append(members, mo)
	}
	return c.appendEvent(ctx, workflow.EventUnitCompleted, workflow.UnitCompletedPayload{UnitID: unitID, Attempt: attempt, Members: members})
}

func (c *Coordinator) commitNodeOutcome(ctx context.Context, repoID string, attempt int, out NodeOutcome) error {
	switch out.Status {
	case workflow.StatusVerified:
		return c.appendEvent(ctx, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
			ConfirmationImpacts: c.confirmationImpacts(ctx, repoID, out.ArtifactID),
			EvidenceKind:        out.EvidenceKind, BehaviorEvidenceRef: out.BehaviorEvidenceRef,
			RepoID:            repoID,
			Attempt:           attempt,
			ArtifactID:        out.ArtifactID,
			EvidenceRef:       out.EvidenceRef,
			DownstreamImpacts: c.downstreamImpactsFor(ctx, repoID, out.ArtifactID),
			APIDigest:         out.APIDigest,
			EvidenceCovered:   out.EvidenceCovered,
			FixedExamples:     out.FixedExamples,
			RiskTier:          out.RiskTier,
			EvidenceBundleRef: out.EvidenceBundleRef,
		})
	case workflow.StatusNeedsAttention:
		return c.appendEvent(ctx, workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{
			EvidenceKind: out.EvidenceKind, BehaviorEvidenceRef: out.BehaviorEvidenceRef,
			RepoID:            repoID,
			Attempt:           attempt,
			ArtifactID:        out.ArtifactID,
			Reason:            out.Reason,
			EvidenceMissing:   out.EvidenceMissing,
			RiskTier:          out.RiskTier,
			EvidenceBundleRef: out.EvidenceBundleRef,
		})
	case workflow.StatusStale:
		return c.appendEvent(ctx, workflow.EventNodeReverifyFailed, workflow.NodeReverifyFailedPayload{
			RepoID:   repoID,
			Attempt:  attempt,
			Feedback: out.Feedback,
		})
	case workflow.StatusBlocked:
		return c.appendEvent(ctx, workflow.EventNodeBlocked, workflow.NodeBlockedPayload{
			RepoID:  repoID,
			Attempt: attempt,
			Reason:  out.Reason,
			GapKind: out.GapKind,
		})
	default:
		return c.appendEvent(ctx, workflow.EventNodeFailed, workflow.NodeFailedPayload{
			RepoID:  repoID,
			Attempt: attempt,
			Reason:  out.Reason,
		})
	}
}

func (c *Coordinator) appendEvent(ctx context.Context, evType workflow.EventType, payload any) error {
	return c.appendEventChecked(ctx, evType, payload, nil)
}

// appendEventChecked runs precheck against the current state and appends the
// event under the same lock, so check-then-append decisions (e.g. budget
// admission) cannot race with concurrent node runners.
func (c *Coordinator) appendEventChecked(ctx context.Context, evType workflow.EventType, payload any, precheck func(workflow.State) error) error {
	ev, err := workflow.NewEvent(evType, payload)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if precheck != nil {
		if err := precheck(c.state); err != nil {
			return err
		}
	}

	ev.Seq = c.state.LastSeq + 1
	next, _, err := workflow.Apply(c.state, ev)
	if err != nil {
		return err
	}
	if v := workflow.CheckInvariants(next); len(v) > 0 {
		return fmt.Errorf("workflow invariant violation on %s: %v", evType, v)
	}
	committed, err := c.journal.Append(ctx, ev)
	if err != nil {
		return err
	}
	next.LastSeq = committed.Seq
	c.state = next
	return nil
}

func (c *Coordinator) recordMetrics(repoID string, out NodeOutcome) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.metrics[repoID]
	m.LLMCalls += out.LLMCalls
	m.ToolCalls += out.ToolCalls
	m.Rounds += out.Rounds
	m.Compactions += out.ContextStats.Compactions
	m.OffloadedOutputs += out.ContextStats.OffloadedOutputs
	c.metrics[repoID] = m
}

// ensureBudgetLedger lazily initializes or recovers the upper-bound budget ledger
// only when an Agent model call is actually about to execute (never during
// review, cancel, or read-only operations).
func (c *Coordinator) ensureBudgetLedger() (*budget.Ledger, error) {
	if c.spec.Budget == nil || c.opts.BudgetProfile == nil {
		return nil, nil
	}
	c.budgetMu.Lock()
	defer c.budgetMu.Unlock()
	if c.budgetLedger != nil {
		return c.budgetLedger, nil
	}
	ledger, err := openOrRecoverBudget(filepath.Join(c.spec.StateDir, "budget"), c.spec, *c.opts.BudgetProfile)
	if err != nil {
		return nil, err
	}
	c.budgetLedger = ledger
	return c.budgetLedger, nil
}

func openOrRecoverBudget(budgetRoot string, spec ChangeSetSpec, profile budget.Profile) (*budget.Ledger, error) {
	entries, err := os.ReadDir(budgetRoot)
	if err != nil {
		return nil, err
	}
	var gens []string
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), "gen-") {
			gens = append(gens, e.Name())
		}
	}
	slices.Sort(gens)

	if len(gens) == 0 {
		targets := make(map[string]budget.Limits)
		for _, r := range spec.Repos {
			if r.Kind == workflow.KindExternal {
				continue
			}
			lim := spec.Budget.DefaultNode
			if specific, ok := spec.Budget.NodeLimits[r.ID]; ok {
				lim = specific
			}
			if lim.MaxCalls <= 0 {
				lim = spec.Budget.CampaignLimits
			}
			targets[r.ID] = lim
		}
		return budget.Create(budget.Config{
			Directory:  filepath.Join(budgetRoot, "gen-000001"),
			CampaignID: spec.ID,
			Limits:     spec.Budget.CampaignLimits,
			Targets:    targets,
			Profile:    profile,
		})
	}

	latestPath := filepath.Join(budgetRoot, gens[len(gens)-1], "budget.json")
	rawSnap, err := os.ReadFile(latestPath)
	if err != nil {
		return nil, err
	}
	var snap budget.Snapshot
	if err := json.Unmarshal(rawSnap, &snap); err != nil {
		return nil, fmt.Errorf("parse budget snapshot %s: %w", latestPath, err)
	}
	recID := fmt.Sprintf("recover-%06d", len(gens)+1)
	recovered, err := budget.RecoverSnapshot(snap, recID, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	deadlineDur := 4 * time.Hour
	if spec.Budget != nil && strings.TrimSpace(spec.Budget.Deadline) != "" {
		if parsed, err := time.ParseDuration(spec.Budget.Deadline); err == nil && parsed > 0 {
			deadlineDur = parsed
		}
	}
	nextDir := filepath.Join(budgetRoot, fmt.Sprintf("gen-%06d", len(gens)+1))
	return budget.Activate(nextDir, recovered, time.Now().Add(deadlineDur))
}

// checkpointForAttempt returns the node's last checkpoint only when it was
// written by the node's current attempt (defense in depth: the kernel already
// clears LastCheckpoint on every NodeStarted).
func checkpointForAttempt(n *workflow.NodeState) *workflow.CheckpointRef {
	if n == nil || n.LastCheckpoint == nil || n.LastCheckpoint.Attempt != n.Attempt {
		return nil
	}
	return n.LastCheckpoint
}

func parseTestKeys(encoded []string) []gate.TestKey {
	out := make([]gate.TestKey, 0, len(encoded))
	for _, s := range encoded {
		if k, ok := gate.ParseTestKey(s); ok {
			out = append(out, k)
		}
	}
	return out
}
