package orchestrator

import (
	"context"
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
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/contextmgr"
	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/verifier"
)

// RunToCompletion executes a concurrent worker pool draining all claimable
// AgentManaged nodes across DAG layers until no more work can make progress.
func (o *Orchestrator) RunToCompletion(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Claim up to MaxConcurrency independent nodes ready in the current wave.
		var batch []*ClaimedNode
		for i := 0; i < o.cfg.MaxConcurrency; i++ {
			claimed, err := o.ClaimNextNode(fmt.Sprintf("worker-%d", i+1))
			if errors.Is(err, ErrNoClaimableNode) {
				break
			}
			if err != nil {
				return err
			}
			batch = append(batch, claimed)
		}
		if len(batch) == 0 {
			o.finalizeChangeSetStatus()
			return nil
		}

		var (
			wg      sync.WaitGroup
			errMu   sync.Mutex
			waveErr error
		)
		for _, ticket := range batch {
			wg.Add(1)
			go func(c *ClaimedNode) {
				defer wg.Done()
				if err := o.ExecuteClaimedNode(ctx, c); err != nil {
					errMu.Lock()
					waveErr = errors.Join(waveErr, err)
					errMu.Unlock()
				}
			}(ticket)
		}
		wg.Wait()
		if waveErr != nil {
			return waveErr
		}
	}
}

// ExecuteClaimedNode executes one leased (repoID, epoch) attempt using the
// pinned_upstreams locked at claim time:
//   - If PriorState == NodeReverifyRequired: always re-runs independent
//     verification FIRST (0 LLM!). Passing -> UpdateBinding or NeedsAttention;
//     Failing -> transitions to incremental stale repair preserving prior patch.
//   - Runs real agent.Loop + repotools + contextmgr + independent verifier
//     self-repair rounds using strictly separated generation/acceptance caches.
func (o *Orchestrator) ExecuteClaimedNode(ctx context.Context, claimed *ClaimedNode) error {
	o.mu.Lock()
	node := o.nodes[claimed.RepoID]
	baseDir := node.BaseDir
	baseCommit := node.BaseCommit
	activeArtID := node.ActiveArtifactID
	baselinePassed := slices.Clone(node.BaselinePassedTests)
	protectedPaths := slices.Clone(node.ProtectedPaths)
	frozenTests := make(map[string]string, len(node.FrozenTests))
	for k, v := range node.FrozenTests {
		frozenTests[k] = v
	}
	var pendingImpact *graph.DownstreamImpact
	if node.PendingImpact != nil {
		cp := *node.PendingImpact
		pendingImpact = &cp
	}
	taskSpec := o.cfg.NodeSpecs[claimed.RepoID]
	pinnedCompileDirs, pinnedDepSpecs, err := o.resolvePinnedCompileDepsLocked(claimed.RepoID, claimed.PinnedUpstreams)
	migrationContract, callSites := o.buildMigrationPromptLocked(claimed.RepoID, claimed.PinnedUpstreams)
	o.mu.Unlock()
	if err != nil {
		_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, err.Error(), nil)
		return err
	}

	// 0. When MySQL Store is active, start a progress-gated lease renewer and
	//    load any prior committed session_events for step-level crash recovery!
	var (
		resumedTurns []agent.Message
		lastSeq      int
		lastEvHash   string
		lastStepSnap string
	)
	var lastProgressNs atomic.Int64
	lastProgressNs.Store(time.Now().UnixNano())
	markProgress := func() { lastProgressNs.Store(time.Now().UnixNano()) }

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	if o.cfg.Store != nil {
		events, loadErr := o.cfg.Store.LoadSessionEvents(ctx, o.cfg.ChangeSetID, claimed.RepoID)
		if loadErr != nil {
			_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, loadErr.Error(), nil)
			return loadErr
		}
		if len(events) > 0 {
			turns, lSeq, lHash, lSnap, recErr := ReconstructMessagesFromSessionEvents(events)
			if recErr != nil {
				_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, recErr.Error(), nil)
				return recErr
			}
			resumedTurns = turns
			lastSeq = lSeq
			lastEvHash = lHash
			lastStepSnap = lSnap
		}

		// Progress-gated lease renewal loop: renews lease only while progress
		// advances, and cancels runCtx immediately on ErrOwnershipLost!
		renewInterval := o.cfg.LeaseTTL / 3
		if renewInterval < 50*time.Millisecond {
			renewInterval = 50 * time.Millisecond
		}
		go func() {
			ticker := time.NewTicker(renewInterval)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					if time.Since(time.Unix(0, lastProgressNs.Load())) > o.cfg.LeaseTTL {
						// No forward progress -> let lease expire for healthy takeover.
						continue
					}
					if err := o.cfg.Store.RenewRepoNodeLease(runCtx, o.cfg.ChangeSetID, claimed.RepoID, claimed.Epoch, o.cfg.LeaseTTL); err != nil {
						if errors.Is(err, ErrStaleEpoch) || strings.Contains(err.Error(), "ownership lost") {
							cancelRun()
							return
						}
					}
				}
			}
		}()
	}

	// 1. Materialize isolated (repoID, epoch) workspace:
	//    - If resuming after a crash with committed step snapshots (lastStepSnap),
	//      restore directly from the latest committed step's CAS snapshot!
	//    - Else if reverify/stale with prior verified artifact, restore from activeArtID.
	//    - Else materialize from baseline.
	workDir := cas.EpochWorkspaceDir(filepath.Join(o.cfg.WorkRoot, "workspaces"), claimed.RepoID, claimed.Epoch)
	switch {
	case lastStepSnap != "" && activeArtID == "":
		if err := o.cfg.CAS.RestoreToNewDir(runCtx, lastStepSnap, workDir); err != nil {
			return fmt.Errorf("restore crashed step snapshot %s: %w", lastStepSnap[:12], err)
		}
	case activeArtID != "":
		art, ok := o.Artifact(activeArtID)
		if !ok {
			return fmt.Errorf("active artifact %q missing", activeArtID)
		}
		if err := o.cfg.CAS.RestoreToNewDir(runCtx, art.TreeSnapshotSHA, workDir); err != nil {
			return fmt.Errorf("restore prior artifact %s: %w", activeArtID, err)
		}
	default:
		baseSnap, err := o.cfg.CAS.PutWorkspace(runCtx, baseDir)
		if err != nil {
			return fmt.Errorf("snapshot baseline %s: %w", claimed.RepoID, err)
		}
		if err := o.cfg.CAS.RestoreToNewDir(runCtx, baseSnap, workDir); err != nil {
			return fmt.Errorf("materialize baseline workspace %s: %w", claimed.RepoID, err)
		}
	}

	runAcceptance := func() (verifier.VerifyReport, error) {
		return verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:                   o.cfg.Backend,
			SpecSHA256:                o.specSHA256,
			TargetRepoID:              claimed.RepoID,
			BaselineDir:               baseDir,
			CandidateDir:              workDir,
			UpstreamDirs:              pinnedCompileDirs,
			BaselinePassedTests:       baselinePassed,
			SkipBaselineCapture:       true, // already captured once at ChangeSet init
			ProtectedPaths:            protectedPaths,
			FrozenTests:               frozenTests,
			PersistentGoCacheDir:      o.cfg.AcceptanceReadOnlyGoCache,
			PersistentGoCacheReadOnly: o.cfg.AcceptanceReadOnlyGoCache != "",
			ReadOnlyGoModCacheDir:     o.cfg.ReadOnlyGoModCacheDir,
		})
	}

	var initialDiagFeedback string

	// 2. Re-run-first protocol for upstream revisions (0 LLM calls if re-verification passes!).
	if claimed.PriorState == NodeReverifyRequired {
		o.mu.Lock()
		o.nodes[claimed.RepoID].ReverifyRuns++
		o.mu.Unlock()

		rep, verErr := runAcceptance()
		if verErr != nil {
			_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, verErr.Error(), nil)
			return verErr
		}
		passed := rep.Decision.Verdict == quality.ReadyForReview
		imp := graph.DownstreamImpact{RepoID: claimed.RepoID, Risk: graph.RiskNone}
		if pendingImpact != nil {
			imp = *pendingImpact
		}
		decision := graph.EvaluateReverifyOutcome(imp, passed)
		switch decision {
		case graph.DecisionUpdateBinding, graph.DecisionNeedsAttention:
			art, err := o.persistVerifiedArtifact(ctx, claimed.RepoID, workDir, baseCommit, "gowork_overlay", pinnedDepSpecs)
			if err != nil {
				return err
			}
			targetState := NodeVerified
			verdict := quality.ReadyForReview
			if decision == graph.DecisionNeedsAttention {
				targetState = NodeNeedsAttention
				verdict = quality.NeedsAttention
			}
			_, err = o.CommitNodeVerified(claimed.RepoID, claimed.Epoch, art, claimed.PinnedUpstreams, targetState, verdict)
			return err
		case graph.DecisionStaleRepair:
			// Preserve existing patch in workDir and fall through to incremental LLM repair!
			initialDiagFeedback = rep.Feedback
		}
	}

	// 3. Generation + independent acceptance repair loop via real agent.Loop + contextmgr.
	if o.cfg.ModelFactory == nil {
		err := errors.New("ModelFactory is required for AgentManaged nodes")
		_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, err.Error(), nil)
		return err
	}
	rawModel, err := o.cfg.ModelFactory(claimed.RepoID, claimed.Epoch)
	if err != nil {
		_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, err.Error(), nil)
		return err
	}

	// Prepare host-generated read-only go.work and per-node generation GOCACHE
	// (strictly separated from acceptance GOCACHE!).
	genTmpDir, err := os.MkdirTemp("", fmt.Sprintf("harness-gen-%s-%d-*", claimed.RepoID, claimed.Epoch))
	if err != nil {
		return err
	}
	defer os.RemoveAll(genTmpDir)
	genCacheDir := filepath.Join(genTmpDir, "gen-cache")
	if err := os.MkdirAll(genCacheDir, 0o700); err != nil {
		return err
	}

	genOverlayReq, genCleanup, err := verifier.PrepareOverlayRequest(o.cfg.Backend, verifier.OverlaySpec{
		TargetRepoID: claimed.RepoID,
		TargetDir:    workDir,
		UpstreamDirs: pinnedCompileDirs,
	}, []string{"go", "build", "./..."}, verifier.OverlayOptions{
		AcceptanceMode:        false,
		ReadOnlyGoModCacheDir: o.cfg.ReadOnlyGoModCacheDir,
	})
	if err != nil {
		return err
	}
	defer genCleanup()

	var reportedGap *repotools.UpstreamGap
	repoExec, err := repotools.New(repotools.Config{
		Workspace:      workDir,
		ReadOnlyRoots:  pinnedCompileDirs,
		ProtectedPaths: protectedPaths,
		GoCheck: &repotools.GoCheckConfig{
			Backend:               o.cfg.Backend,
			ReadOnlyMounts:        genOverlayReq.ReadOnlyMounts,
			GoWorkFile:            genOverlayReq.GoWorkFile,
			ReadOnlyGoModCacheDir: o.cfg.ReadOnlyGoModCacheDir,
			CacheDir:              genCacheDir,
		},
		OnUpstreamGap: func(_ context.Context, gap repotools.UpstreamGap) error {
			g := gap
			reportedGap = &g
			return nil
		},
	})
	if err != nil {
		return err
	}

	ctxMgr := contextmgr.New(contextmgr.Config{
		Blobs: o.cfg.CAS,
	})
	var execChain agent.ToolExecutor = &contextmgr.ManagedExecutor{Manager: ctxMgr, Inner: repoExec}
	var modelChain agent.Model = rawModel
	if o.cfg.Store != nil && (o.cfg.ChangeSetBudgetMicros > 0 || o.cfg.NodeBudgetMicros > 0) {
		modelChain = NewBudgetedModel(modelChain, BudgetModelConfig{
			Store:               o.cfg.Store,
			ChangeSetID:         o.cfg.ChangeSetID,
			RepoID:              claimed.RepoID,
			Epoch:               claimed.Epoch,
			MaxCallCostMicros:   o.cfg.MaxCallCostMicros,
			DefaultSettleMicros: o.cfg.DefaultSettleMicros,
		})
	}
	modelChain = &contextmgr.ManagedModel{Manager: ctxMgr, Inner: modelChain}
	if o.cfg.Store != nil {
		cp := NewStepCheckpointer(
			o.cfg.Store, o.cfg.CAS, o.cfg.ChangeSetID, claimed.RepoID, claimed.Epoch,
			workDir, lastSeq, lastEvHash, markProgress, o.cfg.OnStepCommitted,
		)
		modelChain = cp.WrapModel(modelChain)
		execChain = cp.WrapExecutor(execChain)
	}
	tools := append(repoExec.Specs(), contextmgr.ReadArtifactToolSpec())

	basePrompt := strings.TrimSpace(o.cfg.GoalPrompt)
	if basePrompt == "" {
		basePrompt = "Migrate this Go microservice repository to match the updated upstream contracts while keeping all tests passing and workspace clean."
	}
	if strings.TrimSpace(taskSpec.Instructions) != "" {
		basePrompt += "\n\nRepository-specific instructions:\n" + strings.TrimSpace(taskSpec.Instructions)
	}
	sysPrompt := contextmgr.BuildSystemPrefix(basePrompt, claimed.RepoID, migrationContract, callSites)
	messages := []agent.Message{
		{Role: agent.RoleSystem, Content: sysPrompt},
		{Role: agent.RoleUser, Content: fmt.Sprintf("Please migrate repository %s. Do not create go.work or local go.mod replace directives. Run go_check when ready.", claimed.RepoID)},
	}
	if len(resumedTurns) > 0 {
		messages = append(messages, resumedTurns...)
	}
	if initialDiagFeedback != "" {
		messages = append(messages, agent.Message{
			Role:    agent.RoleUser,
			Content: "An upstream revision broke the previous verified patch. Perform an incremental repair based on these verification diagnostics:\n" + initialDiagFeedback,
		})
	}

	var lastFeedback string
	for round := 1; round <= o.cfg.MaxRepairRounds; round++ {
		o.mu.Lock()
		o.nodes[claimed.RepoID].LLMRepairRounds++
		o.mu.Unlock()

		loop := agent.Loop{
			ModelName: "multirepo-agent",
			Model:     modelChain,
			Executor:  execChain,
			Tools:     tools,
			Limits: agent.Limits{
				MaxModelCalls: o.cfg.MaxModelCallsPerRound,
				MaxToolCalls:  o.cfg.MaxToolCallsPerRound,
			},
		}
		res, loopErr := loop.Run(runCtx, messages)
		o.mu.Lock()
		o.nodes[claimed.RepoID].ModelCalls += res.ModelCalls
		o.nodes[claimed.RepoID].ToolCalls += res.ToolCalls
		for sha := range ctxMgr.LiveArtifacts() {
			o.liveBlobs[sha] = true
		}
		o.mu.Unlock()

		if reportedGap != nil {
			return o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeBlocked, reportedGap.Reason, reportedGap)
		}
		if loopErr != nil {
			_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, loopErr.Error(), nil)
			return loopErr
		}
		messages = res.Messages

		// Independent acceptance gate (NEVER trusting Agent self-report, NEVER
		// sharing generation's writable GOCACHE, always using pinned_upstreams!).
		rep, verErr := runAcceptance()
		if verErr != nil {
			_ = o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, verErr.Error(), nil)
			return verErr
		}
		if rep.Decision.Verdict == quality.ReadyForReview {
			art, err := o.persistVerifiedArtifact(ctx, claimed.RepoID, workDir, baseCommit, "gowork_overlay", pinnedDepSpecs)
			if err != nil {
				return err
			}
			_, err = o.CommitNodeVerified(claimed.RepoID, claimed.Epoch, art, claimed.PinnedUpstreams, NodeVerified, quality.ReadyForReview)
			return err
		}

		lastFeedback = rep.Feedback
		if lastFeedback == "" {
			lastFeedback = fmt.Sprintf("independent verification returned %s", rep.Decision.Verdict)
		}
		if round < o.cfg.MaxRepairRounds {
			messages = append(messages, agent.Message{
				Role:    agent.RoleUser,
				Content: fmt.Sprintf("Independent acceptance verification failed (round %d/%d). Fix the issues below and try again:\n%s", round, o.cfg.MaxRepairRounds, lastFeedback),
			})
		}
	}

	return o.CommitNodeTransition(claimed.RepoID, claimed.Epoch, NodeFailed, "exhausted repair rounds:\n"+lastFeedback, nil)
}

func (o *Orchestrator) finalizeChangeSetStatus() {
	o.mu.Lock()
	defer o.mu.Unlock()
	allDone := true
	hasFailed := false
	for _, n := range o.nodes {
		switch n.State {
		case NodeVerified, NodeNeedsAttention, NodePRDrafted, NodeReadyToMerge:
		case NodeFailed:
			hasFailed = true
			allDone = false
		default:
			allDone = false
		}
	}
	switch {
	case hasFailed:
		o.status = ChangeSetFailed
	case allDone:
		o.status = ChangeSetAwaitingReview
	default:
		o.status = ChangeSetRunning
	}
	st := string(o.status)
	if o.cfg.Store != nil {
		_ = o.cfg.Store.UpdateChangeSetStatus(context.Background(), o.cfg.ChangeSetID, st)
	}
}
