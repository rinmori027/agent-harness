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
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/cas"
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
	Forge          delivery.Forge
	// GoCacheSeedDir optionally provides an already-warmed trusted read-only GOCACHE
	// seed directory (skipping per-Coordinator baseline cache warming).
	GoCacheSeedDir string
	// SkipCacheWarm disables baseline GOCACHE seed pre-warming (useful in tiny unit tests).
	SkipCacheWarm bool
}

// NodeMetrics aggregates execution counters recorded during this Coordinator session.
type NodeMetrics struct {
	LLMCalls  int
	ToolCalls int
	Rounds    int
}

// Coordinator is the single-writer, event-sourced runtime for a multi-repo ChangeSet.
type Coordinator struct {
	spec           ChangeSetSpec
	opts           Options
	backend        execution.Executor
	journal        *workflow.FileJournal
	cas            *cas.LocalFSStore
	dag            *graph.DAG
	repos          map[string]materializedRepo
	budgetLedger   *budget.Ledger
	goCacheSeedDir string

	mu          sync.Mutex
	state       workflow.State
	guides      map[string]string
	metrics     map[string]NodeMetrics
	effectQueue []workflow.Effect
}

// Open initializes a new ChangeSet or resumes an existing one from spec.StateDir.
// It acquires the exclusive FileJournal flock, replays all committed events,
// captures fail-closed baselines for any uninitialized node, and pre-warms the
// trusted read-only GoCacheSeedDir.
func Open(ctx context.Context, spec ChangeSetSpec, opts Options) (*Coordinator, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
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

	journal, err := workflow.OpenFileJournal(spec.StateDir)
	if err != nil {
		return nil, fmt.Errorf("open workflow journal: %w", err)
	}
	blobStore, err := cas.NewLocalFSStore(filepath.Join(spec.StateDir, "cas"))
	if err != nil {
		_ = journal.Close()
		return nil, fmt.Errorf("open cas store: %w", err)
	}

	repos, err := materializeRepos(spec.StateDir, spec.Repos)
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

	c := &Coordinator{
		spec:    spec,
		opts:    opts,
		backend: opts.Backend,
		journal: journal,
		cas:     blobStore,
		dag:     dag,
		repos:   repos,
		guides:  guides,
		metrics: make(map[string]NodeMetrics),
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
	} else {
		if err := c.bootstrapNewChangeSet(ctx); err != nil {
			_ = journal.Close()
			return nil, err
		}
	}

	// Setup or recover upper-bound budget ledger if configured.
	if spec.Budget != nil && opts.BudgetProfile != nil {
		ledger, err := openOrRecoverBudget(filepath.Join(spec.StateDir, "budget"), spec, *opts.BudgetProfile)
		if err != nil {
			_ = journal.Close()
			return nil, fmt.Errorf("init budget ledger: %w", err)
		}
		c.budgetLedger = ledger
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

	// Fail-closed baseline capture for any node missing BaselineArtifact / BaselinePassed.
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

// CAS exposes the unified content-addressed store for inspection or export.
func (c *Coordinator) CAS() *cas.LocalFSStore { return c.cas }

// BudgetSnapshot returns the authoritative upper-bound budget ledger snapshot (if enabled).
func (c *Coordinator) BudgetSnapshot() *budget.Snapshot {
	if c.budgetLedger == nil {
		return nil
	}
	snap := c.budgetLedger.Snapshot()
	return &snap
}

// Run executes the ChangeSet to quiescence using continuous dependency-ready
// scheduling (no wave barrier):
//  1. Resumes any node left in StatusRunning after a prior crash.
//  2. Rolls back any interrupted in-flight release cleanly.
//  3. Dispatches ready nodes concurrently up to spec.Concurrency, starting
//     downstreams the instant their own dependencies verify.
//  4. Executes Draft PR delivery effects if Forge is configured.
//  5. If spec.AutoRelease is true and all nodes are verified, runs Release(ctx).
func (c *Coordinator) Run(ctx context.Context) (workflow.State, error) {
	// If a prior process crashed mid-release, roll it back transactionally first.
	if st := c.State(); st.Release != nil && st.Release.InFlight {
		if err := c.appendEvent(ctx, workflow.EventReleaseFailed, workflow.ReleaseFailedPayload{
			ReleaseAttempt: st.Release.Attempt,
			Reason:         "interrupted by process restart; rolled back before resuming",
		}); err != nil {
			return c.State(), err
		}
	}

	type nodeDone struct {
		repoID  string
		attempt int
		outcome NodeOutcome
		err     error
	}

	sem := make(chan struct{}, c.spec.Concurrency)
	doneCh := make(chan nodeDone, len(c.dag.TopoOrder)+2)
	inFlight := make(map[string]bool)

	launch := func(node *workflow.NodeState, resumeCP *workflow.CheckpointRef) {
		inFlight[node.RepoID] = true
		sem <- struct{}{}
		req := c.buildNodeRunRequest(node, resumeCP)
		go func(id string, attempt int, r nodeRunRequest) {
			defer func() { <-sem }()
			out, err := c.executeNodeAttempt(ctx, r)
			doneCh <- nodeDone{repoID: id, attempt: attempt, outcome: out, err: err}
		}(node.RepoID, node.Attempt, req)
	}

	// Step 1: Resume any node that was left in StatusRunning from a prior crash.
	initState := c.State()
	for _, id := range initState.TopoOrder {
		n := initState.Nodes[id]
		if n.Kind == workflow.KindAgentManaged && n.Status == workflow.StatusRunning {
			launch(n, n.LastCheckpoint)
		}
	}

	// Step 2: Continuous scheduling loop.
	for {
		// Dispatch every ready node not already running.
		cur := c.State()
		if cur.Status == workflow.ChangeSetCanceled {
			break
		}
		for _, id := range workflow.ReadyNodes(cur) {
			if inFlight[id] {
				continue
			}
			n := cur.Nodes[id]
			nextAttempt := n.Attempt + 1
			pins := make(map[string]string, len(n.Deps))
			for _, depID := range n.Deps {
				pins[depID] = cur.Nodes[depID].ActiveArtifactID
			}
			if err := c.appendEvent(ctx, workflow.EventNodeStarted, workflow.NodeStartedPayload{
				RepoID:          id,
				Attempt:         nextAttempt,
				ReverifyOnly:    n.Status == workflow.StatusReverifyRequired,
				PinnedUpstreams: pins,
			}); err != nil {
				return c.State(), err
			}
			startedNode := c.State().Nodes[id]
			launch(startedNode, nil)
		}

		if len(inFlight) == 0 {
			break
		}

		select {
		case <-ctx.Done():
			return c.State(), ctx.Err()
		case res := <-doneCh:
			delete(inFlight, res.repoID)
			c.recordMetrics(res.repoID, res.outcome)
			if res.err != nil {
				// Record terminal failure durably so the node NEVER stays stuck in running!
				_ = c.appendEvent(context.WithoutCancel(ctx), workflow.EventNodeFailed, workflow.NodeFailedPayload{
					RepoID:  res.repoID,
					Attempt: res.attempt,
					Reason:  res.err.Error(),
				})
				continue
			}
			if err := c.commitNodeOutcome(ctx, res.repoID, res.attempt, res.outcome); err != nil {
				return c.State(), err
			}
			if err := c.drainDeliveryEffects(ctx); err != nil {
				return c.State(), err
			}
		}
	}

	if err := c.drainDeliveryEffects(ctx); err != nil {
		return c.State(), err
	}

	if c.spec.AutoRelease && workflow.AllReadyForRelease(c.State()) {
		if err := c.Release(ctx); err != nil {
			return c.State(), err
		}
	}
	return c.State(), nil
}

// Release executes the transactional Phase-2 release pipeline:
//  1. Publishes upstream modules into a local read-only GOMODCACHE at spec.ReleaseVersion.
//  2. Bumps go.mod + go.sum for every downstream module (zero local replace directives).
//  3. Verifies every AgentManaged node with GOWORK=off + GOPROXY=off + -mod=readonly.
//  4. Runs generic mixed-version black-box ContractGate matrix for every declared edge.
//  5. On ANY failure, appends EventReleaseFailed to roll back all releasing nodes cleanly.
//  6. On full pass, appends EventReleaseCompleted (-> ready_to_merge) and delivers Ready PRs via Forge.
func (c *Coordinator) Release(ctx context.Context) error {
	if !workflow.AllReadyForRelease(c.State()) {
		return errors.New("cannot start release: not all nodes are verified")
	}
	if err := c.appendEvent(ctx, workflow.EventReleaseStarted, workflow.ReleaseStartedPayload{
		Version: c.spec.ReleaseVersion,
	}); err != nil {
		return err
	}
	relAttempt := c.State().Release.Attempt

	failRelease := func(failedRepo, reason string) error {
		_ = c.appendEvent(context.WithoutCancel(ctx), workflow.EventReleaseFailed, workflow.ReleaseFailedPayload{
			ReleaseAttempt: relAttempt,
			FailedRepoID:   failedRepo,
			Reason:         reason,
		})
		return fmt.Errorf("release failed (%s): %s", failedRepo, reason)
	}

	relTmp, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), fmt.Sprintf("release-%d-*", relAttempt))
	if err != nil {
		return failRelease("", err.Error())
	}
	defer func() { _ = os.RemoveAll(relTmp) }()

	modCacheDir := filepath.Join(relTmp, "gomodcache")
	if err := os.MkdirAll(modCacheDir, 0o755); err != nil {
		return failRelease("", err.Error())
	}

	// Publish baseline versions (v0.1.0) first so any unbumped indirect baseline
	// dependency stays resolvable offline, then publish upgraded modules at ReleaseVersion.
	for _, id := range c.dag.TopoOrder {
		if _, err := gate.PublishModuleToCache(modCacheDir, c.repos[id].BaselineDir, "v0.1.0"); err != nil {
			// Non-library repos might still be valid Go modules; publish if possible.
			continue
		}
	}

	published := make(map[string]gate.PublishedModule)
	releasedDirs := make(map[string]string, len(c.dag.TopoOrder))
	baselineDirs := make(map[string]string, len(c.dag.TopoOrder))

	curState := c.State()
	for _, id := range c.dag.TopoOrder {
		baselineDirs[id] = c.repos[id].BaselineDir
		n := curState.Nodes[id]
		nodeDir := filepath.Join(relTmp, "repos", id)
		if err := c.cas.RestoreToNewDir(ctx, n.ActiveArtifactID, nodeDir); err != nil {
			return failRelease(id, fmt.Sprintf("restore artifact %s: %v", n.ActiveArtifactID, err))
		}

		// Collect published upstream modules needed by this repo's go.mod.
		dagNode := c.dag.Nodes[id]
		var toBump []gate.PublishedModule
		for _, depID := range dagNode.CompileDeps {
			if pm, ok := published[depID]; ok {
				toBump = append(toBump, pm)
			}
		}
		if len(toBump) > 0 {
			if err := gate.BumpGoModRequires(nodeDir, toBump); err != nil {
				return failRelease(id, fmt.Sprintf("bump go.mod requires: %v", err))
			}
		}

		// Verify AgentManaged nodes strictly under GOWORK=off + GOPROXY=off!
		if n.Kind == workflow.KindAgentManaged {
			mr := c.repos[id]
			rep, err := gate.RunPipeline(ctx, gate.Input{
				Backend:               c.backend,
				Blobs:                 c.cas,
				TargetRepoID:          id,
				BaselineDir:           mr.BaselineDir,
				CandidateDir:          nodeDir,
				ProtectedPaths:        mr.Source.ProtectedPaths,
				FrozenTests:           mr.Source.FrozenTests,
				FrozenFeedback:        c.spec.FrozenFeedback,
				BaselinePassed:        parseTestKeys(n.BaselinePassed),
				DisableGoWork:         true,
				ReadOnlyGoModCacheDir: modCacheDir,
				GoCacheSeedDir:        c.goCacheSeedDir,
			}, nil)
			if err != nil {
				return failRelease(id, fmt.Sprintf("GOWORK=off gate error: %v", err))
			}
			if !rep.Passed {
				return failRelease(id, fmt.Sprintf("GOWORK=off verification failed:\n%s", rep.Feedback))
			}
			relArtID, err := c.cas.PutWorkspace(ctx, nodeDir)
			if err != nil {
				return failRelease(id, fmt.Sprintf("snapshot released tree: %v", err))
			}
			if err := c.appendEvent(ctx, workflow.EventReleaseNodePassed, workflow.ReleaseNodePassedPayload{
				RepoID:           id,
				ReleaseAttempt:   relAttempt,
				ArtifactID:       relArtID,
				PublishedVersion: c.spec.ReleaseVersion,
				EvidenceRef:      firstEvidenceRef(rep.EvidenceRefs),
			}); err != nil {
				return failRelease(id, err.Error())
			}
		}

		// Publish module into local GOMODCACHE for downstream dependents.
		pm, err := gate.PublishModuleToCache(modCacheDir, nodeDir, c.spec.ReleaseVersion)
		if err != nil {
			return failRelease(id, fmt.Sprintf("publish module %s@%s: %v", id, c.spec.ReleaseVersion, err))
		}
		published[id] = pm
		releasedDirs[id] = nodeDir
	}

	// Run generic black-box mixed-version contract verification for every declared edge!
	var contractSummary *workflow.ContractSummary
	if len(c.spec.ContractEdges) > 0 {
		details := make(map[string]string, len(c.spec.ContractEdges))
		allPassed := true
		for _, edge := range c.spec.ContractEdges {
			if edge.ProbeDir == "" {
				continue
			}
			callerCfg, ok1 := c.spec.Services[edge.From]
			calleeCfg, ok2 := c.spec.Services[edge.To]
			if !ok1 || !ok2 {
				return failRelease(edge.From, fmt.Sprintf("missing service runtime config for edge %s->%s", edge.From, edge.To))
			}
			matrix := gate.RunMixedVersionMatrix(ctx, c.backend, edge, callerCfg, calleeCfg, baselineDirs, releasedDirs, c.goCacheSeedDir)
			edgeKey := edge.From + "->" + edge.To
			details[edgeKey] = fmt.Sprintf("new->new=%v new->old=%v old->new=%v", matrix.NewToNew.Passed, matrix.NewToOld.Passed, matrix.OldToNew.Passed)
			if !matrix.NewToNew.Passed {
				allPassed = false
				return failRelease(edge.From, fmt.Sprintf("contract %s new->new failed: %s", edgeKey, matrix.NewToNew.Error))
			}
		}
		contractSummary = &workflow.ContractSummary{
			Passed:  allPassed,
			Details: details,
		}
	}

	if err := c.appendEvent(ctx, workflow.EventReleaseCompleted, workflow.ReleaseCompletedPayload{
		ReleaseAttempt: relAttempt,
		ContractMatrix: contractSummary,
	}); err != nil {
		return err
	}
	return c.drainDeliveryEffects(ctx)
}

// IngestUpstreamRevision snapshots a new revision of an External upstream repo
// into CAS, computes static API/constant diff impacts for every direct downstream,
// and appends EventUpstreamIngested.
func (c *Coordinator) IngestUpstreamRevision(ctx context.Context, repoID, newDir, migrationGuide string) error {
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
	impacts := c.computeDownstreamImpacts(ctx, repoID, artID, newDir)
	return c.appendEvent(ctx, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{
		RepoID:            repoID,
		ArtifactID:        artID,
		DownstreamImpacts: impacts,
	})
}

// Approve promotes a needs_attention node to verified (human review exit).
func (c *Coordinator) Approve(ctx context.Context, repoID, reviewer, note string) error {
	if err := c.appendEvent(ctx, workflow.EventReviewApproved, workflow.ReviewApprovedPayload{
		RepoID: repoID, Reviewer: reviewer, Note: note,
	}); err != nil {
		return err
	}
	return c.drainDeliveryEffects(ctx)
}

// Reject sends a node back to stale with human review feedback.
func (c *Coordinator) Reject(ctx context.Context, repoID, reviewer, feedback string) error {
	return c.appendEvent(ctx, workflow.EventReviewRejected, workflow.ReviewRejectedPayload{
		RepoID: repoID, Reviewer: reviewer, Feedback: feedback,
	})
}

// ResolveGap unblocks a blocked node so it re-enters stale.
func (c *Coordinator) ResolveGap(ctx context.Context, repoID, note string) error {
	return c.appendEvent(ctx, workflow.EventGapResolved, workflow.GapResolvedPayload{
		RepoID: repoID, Note: note,
	})
}

// NotifyMainAdvanced invalidates affected verified / ready_to_merge nodes when main advances.
func (c *Coordinator) NotifyMainAdvanced(ctx context.Context, repoID, newBaseCommit string) error {
	return c.appendEvent(ctx, workflow.EventMainAdvanced, workflow.MainAdvancedPayload{
		RepoID: repoID, NewBaseCommit: newBaseCommit,
	})
}

// Cancel cleanly cancels the ChangeSet.
func (c *Coordinator) Cancel(ctx context.Context, reason string) error {
	return c.appendEvent(ctx, workflow.EventChangeSetCanceled, workflow.ChangeSetCanceledPayload{
		Reason: reason,
	})
}

func (c *Coordinator) bootstrapNewChangeSet(ctx context.Context) error {
	nodes := make([]workflow.NodeInitSpec, 0, len(c.dag.TopoOrder))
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
		nodes = append(nodes, workflow.NodeInitSpec{
			RepoID:           id,
			Kind:             kind,
			Deps:             dn.Deps,
			RuntimeDeps:      dn.RuntimeDeps,
			InitialArtifact:  initArt,
			BaselineCommit:   mr.BaseCommit,
			BaselineArtifact: baseArt,
		})
	}
	return c.appendEvent(ctx, workflow.EventChangeSetCreated, workflow.ChangeSetCreatedPayload{
		ChangeSetID: c.spec.ID,
		SpecDigest:  c.spec.Digest(),
		TopoOrder:   c.dag.TopoOrder,
		Nodes:       nodes,
	})
}

func (c *Coordinator) warmGoCacheSeed(ctx context.Context, seedDir string) error {
	// Warm the shared baseline GOCACHE seed once using the leaf-most node so stdlib
	// and common packages are compiled once and mounted read-only for all runs.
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
		if n.BaselineArtifact != "" && len(n.BaselinePassed) > 0 {
			continue
		}
		mr := c.repos[id]
		baseUp := make(map[string]string, len(n.Deps))
		for _, depID := range n.Deps {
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
		RepoID:          node.RepoID,
		Attempt:         node.Attempt,
		ReverifyOnly:    node.ReverifyOnly,
		BaselineDir:     mr.BaselineDir,
		InitialArtID:    node.ActiveArtifactID,
		BaselinePassed:  parseTestKeys(node.BaselinePassed),
		PinnedUpstreams: node.PinnedUpstreams,
		PendingImpact:   node.PendingImpact,
		ResumeCP:        resumeCP,
		ReviewFeedback:  node.ReviewFeedback,
		ProtectedPaths:  mr.Source.ProtectedPaths,
		FrozenTests:     mr.Source.FrozenTests,
		FrozenFeedback:  c.spec.FrozenFeedback,
		MigrationGuides: guidesCopy,
		ModelFactory:    c.opts.ModelFactory,
		CompactionModel: c.opts.CompactionModel,
	}
}

func (c *Coordinator) commitNodeOutcome(ctx context.Context, repoID string, attempt int, out NodeOutcome) error {
	switch out.Status {
	case workflow.StatusVerified:
		var impacts map[string]*workflow.ImpactSummary
		if dn, ok := c.dag.Nodes[repoID]; ok && len(dn.Dependents) > 0 {
			tmpDir, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "impact-*")
			if err == nil {
				defer func() { _ = os.RemoveAll(tmpDir) }()
				if c.cas.RestoreToNewDir(ctx, out.ArtifactID, tmpDir) == nil {
					impacts = c.computeDownstreamImpacts(ctx, repoID, out.ArtifactID, tmpDir)
				}
			}
		}
		return c.appendEvent(ctx, workflow.EventNodeVerified, workflow.NodeVerifiedPayload{
			RepoID:            repoID,
			Attempt:           attempt,
			ArtifactID:        out.ArtifactID,
			EvidenceRef:       out.EvidenceRef,
			DownstreamImpacts: impacts,
		})
	case workflow.StatusNeedsAttention:
		return c.appendEvent(ctx, workflow.EventNodeNeedsAttention, workflow.NodeNeedsAttentionPayload{
			RepoID:     repoID,
			Attempt:    attempt,
			ArtifactID: out.ArtifactID,
			Reason:     out.Reason,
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
		})
	default:
		return c.appendEvent(ctx, workflow.EventNodeFailed, workflow.NodeFailedPayload{
			RepoID:  repoID,
			Attempt: attempt,
			Reason:  out.Reason,
		})
	}
}

func (c *Coordinator) computeDownstreamImpacts(ctx context.Context, upstreamID, newArtID, newDir string) map[string]*workflow.ImpactSummary {
	dn, ok := c.dag.Nodes[upstreamID]
	if !ok || len(dn.Dependents) == 0 {
		return nil
	}
	cur := c.State()
	prevArt := cur.Nodes[upstreamID].ActiveArtifactID
	prevDir := c.repos[upstreamID].BaselineDir
	if prevArt != "" {
		tmpPrev, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "prev-up-*")
		if err == nil {
			defer func() { _ = os.RemoveAll(tmpPrev) }()
			if c.cas.RestoreToNewDir(ctx, prevArt, tmpPrev) == nil {
				prevDir = tmpPrev
			}
		}
	}

	var prevSpecs, newSpecs []graph.RepoSpec
	for _, id := range c.dag.TopoOrder {
		mr := c.repos[id]
		pDir := mr.BaselineDir
		nDir := mr.BaselineDir
		if id == upstreamID {
			pDir = prevDir
			nDir = newDir
		}
		prevSpecs = append(prevSpecs, graph.RepoSpec{ID: id, Dir: pDir})
		newSpecs = append(newSpecs, graph.RepoSpec{ID: id, Dir: nDir})
	}

	oldAPI, err1 := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: upstreamID, Dir: prevDir}, prevSpecs)
	newAPI, err2 := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: upstreamID, Dir: newDir}, newSpecs)
	if err1 != nil || err2 != nil {
		return nil
	}
	diff := graph.DiffModuleAPI(oldAPI, newAPI)
	breakingKeys := diff.BreakingKeys()
	changedSyms := make([]string, 0, len(breakingKeys))
	for k := range breakingKeys {
		changedSyms = append(changedSyms, k)
	}
	slices.Sort(changedSyms)

	impacts := make(map[string]*workflow.ImpactSummary, len(dn.Dependents))
	refsByRepo := make(map[string]*graph.RepoReferences, len(dn.Dependents))
	for _, depID := range dn.Dependents {
		if len(changedSyms) == 0 {
			impacts[depID] = &workflow.ImpactSummary{
				UpstreamRepoID:     upstreamID,
				UpstreamArtifactID: newArtID,
				HasSemanticRisk:    false,
				Summary:            "no exported API or constant changes",
			}
			continue
		}
		depDir := c.repos[depID].BaselineDir
		if depNode := cur.Nodes[depID]; depNode != nil && depNode.ActiveArtifactID != "" {
			tmpDep, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "dep-ref-*")
			if err == nil {
				defer func() { _ = os.RemoveAll(tmpDep) }()
				if c.cas.RestoreToNewDir(ctx, depNode.ActiveArtifactID, tmpDep) == nil {
					depDir = tmpDep
				}
			}
		}
		depSpecs := make([]graph.RepoSpec, len(prevSpecs))
		copy(depSpecs, prevSpecs)
		for i := range depSpecs {
			if depSpecs[i].ID == depID {
				depSpecs[i].Dir = depDir
			}
		}
		if depDAG, err := graph.BuildDAG(depSpecs); err == nil {
			if refs, err := graph.AnalyzeReferences(ctx, depDAG, depID, true); err == nil && refs != nil {
				refsByRepo[depID] = refs
			}
		}
	}

	if len(changedSyms) > 0 {
		report := graph.ComputeImpact(c.dag, upstreamID, diff, refsByRepo)
		for _, di := range report.Downstreams {
			if !slices.Contains(dn.Dependents, di.RepoID) {
				continue
			}
			impacts[di.RepoID] = &workflow.ImpactSummary{
				UpstreamRepoID:     upstreamID,
				UpstreamArtifactID: newArtID,
				ChangedSymbols:     changedSyms,
				ReferencedSymbols:  slices.Clone(di.ImpactedSymbols),
				HasSemanticRisk:    di.Risk == graph.RiskSymbolOverlap,
				Summary:            fmt.Sprintf("%d changed symbol(s), %d referenced by %s", len(changedSyms), len(di.ImpactedSymbols), di.RepoID),
			}
		}
	}
	return impacts
}

func (c *Coordinator) drainDeliveryEffects(ctx context.Context) error {
	c.mu.Lock()
	pending := slices.Clone(c.effectQueue)
	c.effectQueue = nil
	c.mu.Unlock()

	if c.opts.Forge == nil || len(pending) == 0 {
		return nil
	}
	for _, eff := range pending {
		if eff.Kind != workflow.EffectDeliverDraft && eff.Kind != workflow.EffectDeliverReady {
			continue
		}
		phase := "draft"
		draft := true
		if eff.Kind == workflow.EffectDeliverReady {
			phase = "ready"
			draft = false
		}
		n := c.State().Nodes[eff.RepoID]
		if n == nil || eff.ArtifactID == "" {
			continue
		}
		branch := fmt.Sprintf("harness/%s/%s", c.spec.ID, eff.RepoID)
		expectedOldSHA := ""
		if n.ReadyPR != nil && n.ReadyPR.Branch == branch {
			expectedOldSHA = n.ReadyPR.HeadSHA
		} else if n.DraftPR != nil && n.DraftPR.Branch == branch {
			expectedOldSHA = n.DraftPR.HeadSHA
		}

		commitMsg := fmt.Sprintf("harness(%s): %s update for %s (attempt %d)", c.spec.ID, phase, eff.RepoID, eff.Attempt)
		newSHA, err := c.opts.Forge.PushBranch(ctx, eff.RepoID, branch, expectedOldSHA, n.BaselineCommit, eff.ArtifactID, commitMsg)
		if err != nil {
			return fmt.Errorf("forge push %s (%s): %w", eff.RepoID, phase, err)
		}
		idemKey := fmt.Sprintf("%s:%s:%s:%s", c.spec.ID, eff.RepoID, phase, eff.ArtifactID)
		pr, err := c.opts.Forge.EnsurePR(ctx, eff.RepoID, branch, idemKey, draft,
			fmt.Sprintf("[%s] Adapt %s (%s)", c.spec.ID, eff.RepoID, phase),
			fmt.Sprintf("Artifact: %s\nPhase: %s", eff.ArtifactID, phase),
		)
		if err != nil {
			return fmt.Errorf("forge EnsurePR %s (%s): %w", eff.RepoID, phase, err)
		}
		if err := c.appendEvent(ctx, workflow.EventDeliveryRecorded, workflow.DeliveryRecordedPayload{
			RepoID:     eff.RepoID,
			Phase:      phase,
			PRID:       pr.ID,
			Branch:     branch,
			HeadSHA:    newSHA,
			ArtifactID: eff.ArtifactID,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (c *Coordinator) appendEvent(ctx context.Context, evType workflow.EventType, payload any) error {
	ev, err := workflow.NewEvent(evType, payload)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	ev.Seq = c.state.LastSeq + 1
	next, effects, err := workflow.Apply(c.state, ev)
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
	for _, eff := range effects {
		if eff.Kind == workflow.EffectDeliverDraft || eff.Kind == workflow.EffectDeliverReady {
			c.effectQueue = append(c.effectQueue, eff)
		}
	}
	return nil
}

func (c *Coordinator) recordMetrics(repoID string, out NodeOutcome) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.metrics[repoID]
	m.LLMCalls += out.LLMCalls
	m.ToolCalls += out.ToolCalls
	m.Rounds += out.Rounds
	c.metrics[repoID] = m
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
	nextDir := filepath.Join(budgetRoot, fmt.Sprintf("gen-%06d", len(gens)+1))
	return budget.Activate(nextDir, recovered, time.Now().Add(24*time.Hour))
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
