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

	// 1. Materialize isolated (repoID, epoch) workspace from prior verified artifact
	//    (preserving prior patches during reverify/stale!) or from baseline.
	workDir := cas.EpochWorkspaceDir(filepath.Join(o.cfg.WorkRoot, "workspaces"), claimed.RepoID, claimed.Epoch)
	if activeArtID != "" {
		art, ok := o.Artifact(activeArtID)
		if !ok {
			return fmt.Errorf("active artifact %q missing", activeArtID)
		}
		if err := o.cfg.CAS.RestoreToNewDir(ctx, art.TreeSnapshotSHA, workDir); err != nil {
			return fmt.Errorf("restore prior artifact %s: %w", activeArtID, err)
		}
	} else {
		baseSnap, err := o.cfg.CAS.PutWorkspace(ctx, baseDir)
		if err != nil {
			return fmt.Errorf("snapshot baseline %s: %w", claimed.RepoID, err)
		}
		if err := o.cfg.CAS.RestoreToNewDir(ctx, baseSnap, workDir); err != nil {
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
	managedExec := &contextmgr.ManagedExecutor{Manager: ctxMgr, Inner: repoExec}
	managedModel := &contextmgr.ManagedModel{Manager: ctxMgr, Inner: rawModel}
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
			Model:     managedModel,
			Executor:  managedExec,
			Tools:     tools,
			Limits: agent.Limits{
				MaxModelCalls: o.cfg.MaxModelCallsPerRound,
				MaxToolCalls:  o.cfg.MaxToolCallsPerRound,
			},
		}
		res, loopErr := loop.Run(ctx, messages)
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
}
