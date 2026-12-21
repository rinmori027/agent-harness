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
	"github.com/secacy/agent-harness/internal/contextmgr"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/workflow"
)

const toolReportUpstreamGap = "report_upstream_gap"

// NodeOutcome is the terminal result produced by NodeRunner for one attempt.
type NodeOutcome struct {
	Status       workflow.NodeStatus
	ArtifactID   string
	EvidenceRef  string
	Reason       string
	Feedback     string
	LLMCalls     int
	ToolCalls    int
	Rounds       int
	ContextStats contextmgr.Stats
}

// nodeRunRequest carries the pinned inputs for one node attempt.
type nodeRunRequest struct {
	RepoID             string
	Attempt            int
	ReverifyOnly       bool
	BaselineDir        string
	InitialArtID       string // current active artifact (for reverify or incremental edit)
	ResumeWorkspaceCAS string // preserved workspace from prior blocked/failed attempt
	BaselinePassed     []gate.TestKey
	PinnedUpstreams    map[string]string // full transitive depID -> CAS snapshot digest
	PendingImpact      *workflow.ImpactSummary
	ResumeCP           *workflow.CheckpointRef
	LastGate           *workflow.GateSummary
	ReviewFeedback     string
	ProtectedPaths     []string
	FrozenTests        map[string]string
	FrozenFeedback     gate.FrozenFeedbackMode
	MigrationGuides    map[string]string // upstreamRepoID -> human guide
	ModelFactory       func(repoID string, attempt int) (agent.Model, error)
	CompactionModel    agent.Model // optional; used for model-assisted compaction summaries
}

func (c *Coordinator) executeNodeAttempt(ctx context.Context, req nodeRunRequest) (NodeOutcome, error) {
	// 1. Materialize pinned read-only upstream directories from CAS (zero drift!).
	runRoot, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), fmt.Sprintf("%s-a%d-*", req.RepoID, req.Attempt))
	if err != nil {
		return NodeOutcome{}, err
	}
	defer func() { _ = os.RemoveAll(runRoot) }()

	// 1. Materialize pinned read-only transitive compile-closure upstreams from CAS
	// (so GOWORK overlay matches the full transitive release dependency view!).
	compileClosure := c.dag.TransitiveCompileDeps(req.RepoID)
	upDirs := make(map[string]string, len(compileClosure))
	for _, upID := range compileClosure {
		artID := req.PinnedUpstreams[upID]
		if artID == "" {
			if stNode := c.State().Nodes[upID]; stNode != nil {
				artID = stNode.ActiveArtifactID
			}
		}
		if artID == "" {
			return NodeOutcome{}, fmt.Errorf("missing pinned artifact for transitive compile dep %s of %s", upID, req.RepoID)
		}
		dir := filepath.Join(runRoot, "upstreams", upID)
		if err := c.cas.RestoreToNewDir(ctx, artID, dir); err != nil {
			return NodeOutcome{}, fmt.Errorf("restore pinned upstream %s (%s): %w", upID, artID, err)
		}
		upDirs[upID] = dir
	}

	// Materialize target workspace: resume from checkpoint CAS if interrupted, else
	// preserved blocked/failed workspace CAS, else active artifact, else baseline.
	workDir := filepath.Join(runRoot, "work", req.RepoID)
	restoreArt := req.InitialArtID
	if req.ResumeCP != nil && req.ResumeCP.WorkspaceCAS != "" {
		restoreArt = req.ResumeCP.WorkspaceCAS
	} else if restoreArt == "" && req.ResumeWorkspaceCAS != "" {
		restoreArt = req.ResumeWorkspaceCAS
	}
	if restoreArt != "" {
		if err := c.cas.RestoreToNewDir(ctx, restoreArt, workDir); err != nil {
			return NodeOutcome{}, fmt.Errorf("restore target workspace %s (%s): %w", req.RepoID, restoreArt, err)
		}
	} else {
		if err := copyDirTree(req.BaselineDir, workDir); err != nil {
			return NodeOutcome{}, fmt.Errorf("copy baseline workspace %s: %w", req.RepoID, err)
		}
	}

	// 2. Reverify-first path (0 LLM calls!): run gates against pinned upstreams first.
	if req.ReverifyOnly {
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:        c.backend,
			Blobs:          c.cas,
			TargetRepoID:   req.RepoID,
			BaselineDir:    req.BaselineDir,
			CandidateDir:   workDir,
			UpstreamDirs:   upDirs,
			ProtectedPaths: req.ProtectedPaths,
			FrozenTests:    req.FrozenTests,
			FrozenFeedback: req.FrozenFeedback,
			BaselinePassed: req.BaselinePassed,
			GoCacheSeedDir: c.goCacheSeedDir,
		}, nil)
		if err != nil {
			return NodeOutcome{}, fmt.Errorf("reverify gates for %s: %w", req.RepoID, err)
		}
		evRef := firstEvidenceRef(rep.EvidenceRefs)
		_ = c.appendEvent(ctx, workflow.EventNodeGateReported, workflow.NodeGateReportedPayload{
			RepoID:      req.RepoID,
			Attempt:     req.Attempt,
			Round:       0,
			Passed:      rep.Passed,
			EvidenceRef: evRef,
			Feedback:    rep.Feedback,
			FailedGates: rep.FailedGates,
		})
		if rep.Passed {
			artID := restoreArt
			if artID == "" {
				artID, err = c.cas.PutWorkspace(ctx, workDir)
				if err != nil {
					return NodeOutcome{}, err
				}
			}
			if req.PendingImpact != nil && req.PendingImpact.HasSemanticRisk {
				reason := fmt.Sprintf("reverify passed but static analysis flagged semantic risk from %s (symbols: %s)",
					req.PendingImpact.UpstreamRepoID, strings.Join(req.PendingImpact.ReferencedSymbols, ", "))
				return NodeOutcome{
					Status:      workflow.StatusNeedsAttention,
					ArtifactID:  artID,
					EvidenceRef: evRef,
					Reason:      reason,
				}, nil
			}
			return NodeOutcome{
				Status:      workflow.StatusVerified,
				ArtifactID:  artID,
				EvidenceRef: evRef,
			}, nil
		}
		// Reverify failed -> transition to stale so next attempt invokes Agent repair!
		return NodeOutcome{
			Status:      workflow.StatusStale,
			EvidenceRef: evRef,
			Feedback:    rep.Feedback,
		}, nil
	}

	// 3. Agent repair path using agent.Loop{Checkpoint} + Continuation!
	if req.ModelFactory == nil {
		return NodeOutcome{}, errors.New("ModelFactory is required for agent-managed node execution")
	}

	// Compute fresh upstream API/constant diffs and fresh call sites against
	// the CURRENT workspace (never stale baseline refs!).
	migrationContract, callSites := c.buildMigrationContext(ctx, req.RepoID, workDir, upDirs, req.MigrationGuides)

	// Open a long-lived sandbox session for Agent's go_check tool calls so
	// repeated checks inside Docker run in ~130ms instead of cold containers.
	sessSpec, sessCleanup, err := gate.PrepareOverlaySessionSpec(c.backend, gate.OverlaySpec{
		TargetRepoID: req.RepoID,
		TargetDir:    workDir,
		UpstreamDirs: upDirs,
	}, gate.OverlayOptions{
		AcceptanceMode: false,
		GoCacheSeedDir: c.goCacheSeedDir,
	})
	if err != nil {
		return NodeOutcome{}, fmt.Errorf("prepare agent session overlay: %w", err)
	}
	defer sessCleanup()

	agentSess, err := execution.OpenSession(ctx, c.backend, sessSpec)
	if err != nil {
		return NodeOutcome{}, fmt.Errorf("open agent sandbox session: %w", err)
	}
	defer func() { _ = agentSess.Close(context.Background()) }()

	// Context manager with CAS offloading + optional model-assisted compaction.
	var summarizer contextmgr.Summarizer
	if req.CompactionModel != nil {
		summarizer = makeModelSummarizer(req.CompactionModel)
	}
	ctxMgr := contextmgr.New(contextmgr.Config{
		Blobs:           c.cas,
		MaxWindowTokens: c.spec.ContextWindowTokens,
		Summarizer:      summarizer,
	})
	if req.ResumeCP != nil && req.ResumeCP.CompactionCAS != "" {
		if rawCP, err := c.cas.GetBlob(ctx, req.ResumeCP.CompactionCAS); err == nil {
			var cp contextmgr.CompactionCheckpoint
			if json.Unmarshal(rawCP, &cp) == nil {
				ctxMgr.RestoreCheckpoint(&cp)
			}
		}
	}

	// Build repotools executor with read-only upstream visibility + fast Session go_check.
	localCache := filepath.Join(runRoot, "local-cache")
	_ = os.MkdirAll(localCache, 0o755)
	roMap := make(map[string]string, len(upDirs))
	for id, dir := range upDirs {
		roMap["upstream_"+id] = dir
	}
	repoExec, err := repotools.New(repotools.Config{
		Workspace:      workDir,
		ReadOnlyRoots:  roMap,
		ProtectedPaths: req.ProtectedPaths,
		GoCheck: &repotools.GoCheckConfig{
			Backend:  c.backend,
			Session:  agentSess,
			CacheDir: localCache,
		},
	})
	if err != nil {
		return NodeOutcome{}, fmt.Errorf("create repotools executor: %w", err)
	}

	var gapMu sync.Mutex
	gapReason := ""
	setGap := func(reason string) {
		gapMu.Lock()
		gapReason = reason
		gapMu.Unlock()
	}
	getGap := func() string {
		gapMu.Lock()
		defer gapMu.Unlock()
		return gapReason
	}

	managedExec := &contextmgr.ManagedExecutor{
		Manager: ctxMgr,
		Inner:   &gapAwareExecutor{inner: repoExec, onGap: setGap},
	}
	tools := append(repoExec.Specs(), contextmgr.ReadArtifactToolSpec(), reportUpstreamGapSpec())

	baseSystem := `You are a Go microservice engineer updating a single repository as part of a coordinated multi-repo change.
Rules:
1. Inspect the Upstream Migration Contract and Known Affected Call Sites carefully.
2. Only modify files inside your target repository workspace. Never create go.work or add local replace directives to go.mod.
3. Keep all existing tests meaningful; update test call sites/fakes only as required by the upstream contract change without deleting or skipping tests.
4. Run go_check (kind="test") after editing to verify compilation and tests before finishing.
5. If an upstream repository is genuinely missing a required exported API/field that blocks adaptation, call report_upstream_gap with concrete details.`

	sysPrompt := contextmgr.BuildSystemPrefix(baseSystem, req.RepoID, migrationContract, callSites)
	userPrompt := fmt.Sprintf("Adapt repository %q to the updated upstream contracts and ensure all builds and tests pass.", req.RepoID)
	if strings.TrimSpace(req.ReviewFeedback) != "" {
		userPrompt += "\n\nPrior feedback / failure context:\n" + strings.TrimSpace(req.ReviewFeedback)
	}
	history := []agent.Message{
		{Role: agent.RoleSystem, Content: sysPrompt},
		{Role: agent.RoleUser, Content: userPrompt},
	}

	// Prepare initial messages or resume from interrupted Continuation.
	// Handles BOTH mid-round crashes (Phase != PhaseDone) AND between-round
	// crashes (Phase == PhaseDone, either before Gate ran or right after Gate failed)!
	startRound := 1
	skipLLMFirstRound := false
	var resumeCont *agent.Continuation
	if req.ResumeCP != nil && req.ResumeCP.ContinuationCAS != "" {
		rawCont, err := c.cas.GetBlob(ctx, req.ResumeCP.ContinuationCAS)
		if err != nil {
			return NodeOutcome{}, fmt.Errorf("load checkpoint continuation %s: %w", req.ResumeCP.ContinuationCAS, err)
		}
		var cont agent.Continuation
		if err := json.Unmarshal(rawCont, &cont); err != nil {
			return NodeOutcome{}, fmt.Errorf("unmarshal checkpoint continuation: %w", err)
		}
		switch cont.Phase {
		case agent.PhaseModelInFlight:
			cont, err = agent.ResolveModelInterruption(cont)
			if err != nil {
				return NodeOutcome{}, fmt.Errorf("resolve model interruption: %w", err)
			}
			startRound = max(1, req.ResumeCP.Round)
			resumeCont = &cont
		case agent.PhaseToolInFlight:
			// Workspace was restored to the exact pre-tool snapshot above, so replay is safe.
			cont, err = agent.ResolveToolInterruption(cont)
			if err != nil {
				return NodeOutcome{}, fmt.Errorf("resolve tool interruption: %w", err)
			}
			startRound = max(1, req.ResumeCP.Round)
			resumeCont = &cont
		case agent.PhaseDone:
			cpRound := max(1, req.ResumeCP.Round)
			if req.LastGate != nil && req.LastGate.Attempt == req.Attempt && req.LastGate.Round >= cpRound && !req.LastGate.Passed {
				// Round cpRound finished LLM AND failed Gate before crash -> advance directly to cpRound+1 with LastGate.Feedback!
				startRound = cpRound + 1
				history = append(sanitizeHistoryForNextRound(cont.Result.Messages), agent.Message{
					Role:    agent.RoleUser,
					Content: fmt.Sprintf("Independent verification failed after round %d.\n%s\nPlease fix these issues and re-run go_check.", cpRound, req.LastGate.Feedback),
				})
			} else {
				// Round cpRound finished LLM before Gate finished -> skip LLM and re-run ONLY Gate on WorkspaceCAS!
				startRound = cpRound
				skipLLMFirstRound = true
				history = sanitizeHistoryForNextRound(cont.Result.Messages)
			}
		default:
			startRound = max(1, req.ResumeCP.Round)
			resumeCont = &cont
		}
	}

	var (
		totalLLMCalls  int
		totalToolCalls int
		lastFeedback   string
		lastEvRef      string
	)

	for round := startRound; round <= c.spec.MaxRoundsPerNode; round++ {
		if err := ctx.Err(); err != nil {
			return NodeOutcome{}, err
		}

		var resMessages []agent.Message
		if skipLLMFirstRound {
			skipLLMFirstRound = false
			resMessages = history
		} else {
			// On round > 1, refresh call sites against the current workspace!
			if round > startRound {
				_, freshSites := c.buildMigrationContext(ctx, req.RepoID, workDir, upDirs, req.MigrationGuides)
				if len(freshSites) > 0 && len(history) > 0 && history[0].Role == agent.RoleSystem {
					history[0].Content = contextmgr.BuildSystemPrefix(baseSystem, req.RepoID, migrationContract, freshSites)
				}
			}

			rawModel, err := req.ModelFactory(req.RepoID, req.Attempt)
			if err != nil {
				return NodeOutcome{}, fmt.Errorf("create model for %s: %w", req.RepoID, err)
			}
			var boundModel agent.Model = rawModel
			if ledger, err := c.ensureBudgetLedger(); err != nil {
				return NodeOutcome{}, fmt.Errorf("init budget ledger: %w", err)
			} else if ledger != nil {
				gen := len(ledger.Snapshot().RecoveryIDs) + 1
				runID := fmt.Sprintf("%s-a%d-r%d-g%d", req.RepoID, req.Attempt, round, gen)
				bm, err := budget.NewModel(ledger, req.RepoID, runID, rawModel)
				if err != nil {
					return NodeOutcome{}, fmt.Errorf("bind budget model (%s): %w", runID, err)
				}
				boundModel = bm
			}
			// Every provider request (including each transport retry) is durably
			// admitted against the ChangeSet-wide call pool before it is sent.
			repoID, attempt := req.RepoID, req.Attempt
			admitted := &admittedModel{
				admit: func(ctx context.Context) error { return c.admitModelCall(ctx, repoID, attempt) },
				inner: boundModel,
			}
			// Bounded backoff retry on transient ErrModelTransport; budget denials are not retried.
			retryingModel := &retryingTransportModel{inner: admitted, maxRetries: 2}
			managedModel := &contextmgr.ManagedModel{Manager: ctxMgr, Inner: retryingModel}

			curRound := round
			loop := agent.Loop{
				ModelName: req.RepoID,
				Model:     managedModel,
				Executor:  managedExec,
				Tools:     tools,
				Limits: agent.Limits{
					MaxModelCalls: c.spec.MaxModelCallsPerRound,
					MaxToolCalls:  c.spec.MaxToolCallsPerRound,
				},
				Checkpoint: func(cpCtx context.Context, cont agent.Continuation) error {
					wsCAS, err := c.cas.PutWorkspace(cpCtx, workDir)
					if err != nil {
						return fmt.Errorf("checkpoint workspace CAS: %w", err)
					}
					contBytes, err := json.Marshal(cont)
					if err != nil {
						return err
					}
					contCAS, err := c.cas.PutBlob(cpCtx, contBytes)
					if err != nil {
						return fmt.Errorf("checkpoint continuation CAS: %w", err)
					}
					compCAS := ""
					if activeCP := ctxMgr.ActiveCheckpoint(); activeCP != nil {
						if rawCP, err := json.Marshal(activeCP); err == nil {
							compCAS, _ = c.cas.PutBlob(cpCtx, rawCP)
						}
					}
					return c.appendEvent(cpCtx, workflow.EventNodeCheckpointed, workflow.NodeCheckpointedPayload{
						RepoID:          req.RepoID,
						Attempt:         req.Attempt,
						Round:           curRound,
						Phase:           string(cont.Phase),
						WorkspaceCAS:    wsCAS,
						ContinuationCAS: contCAS,
						CompactionCAS:   compCAS,
					})
				},
			}

			var res agent.Result
			if resumeCont != nil {
				res, err = loop.Resume(ctx, *resumeCont)
				resumeCont = nil
			} else {
				res, err = loop.Run(ctx, history)
			}
			totalLLMCalls += res.ModelCalls
			totalToolCalls += res.ToolCalls
			resMessages = res.Messages

			if gap := getGap(); gap != "" {
				return NodeOutcome{
					Status:       workflow.StatusBlocked,
					Reason:       gap,
					LLMCalls:     totalLLMCalls,
					ToolCalls:    totalToolCalls,
					Rounds:       round,
					ContextStats: ctxMgr.Stats(),
				}, nil
			}
			if err != nil {
				if errors.Is(err, agent.ErrModelBudget) {
					return NodeOutcome{
						Status:       workflow.StatusFailed,
						Reason:       fmt.Sprintf("budget exhausted: %v", err),
						LLMCalls:     totalLLMCalls,
						ToolCalls:    totalToolCalls,
						Rounds:       round,
						ContextStats: ctxMgr.Stats(),
					}, nil
				}
				return NodeOutcome{}, fmt.Errorf("agent loop round %d failed: %w", round, err)
			}
		}

		// Run independent verification Gate pipeline (separate containers seeded
		// from trusted RO GoCacheSeedDir; never trusting Agent self-reported checks!).
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:        c.backend,
			Blobs:          c.cas,
			TargetRepoID:   req.RepoID,
			BaselineDir:    req.BaselineDir,
			CandidateDir:   workDir,
			UpstreamDirs:   upDirs,
			ProtectedPaths: req.ProtectedPaths,
			FrozenTests:    req.FrozenTests,
			FrozenFeedback: req.FrozenFeedback,
			BaselinePassed: req.BaselinePassed,
			GoCacheSeedDir: c.goCacheSeedDir,
		}, nil)
		if err != nil {
			return NodeOutcome{}, fmt.Errorf("gate pipeline round %d: %w", round, err)
		}
		lastEvRef = firstEvidenceRef(rep.EvidenceRefs)
		lastFeedback = rep.Feedback
		_ = c.appendEvent(ctx, workflow.EventNodeGateReported, workflow.NodeGateReportedPayload{
			RepoID:      req.RepoID,
			Attempt:     req.Attempt,
			Round:       round,
			Passed:      rep.Passed,
			EvidenceRef: lastEvRef,
			Feedback:    rep.Feedback,
			FailedGates: rep.FailedGates,
		})

		if rep.Passed {
			artID, err := c.cas.PutWorkspace(ctx, workDir)
			if err != nil {
				return NodeOutcome{}, fmt.Errorf("snapshot verified workspace: %w", err)
			}
			return NodeOutcome{
				Status:       workflow.StatusVerified,
				ArtifactID:   artID,
				EvidenceRef:  lastEvRef,
				LLMCalls:     totalLLMCalls,
				ToolCalls:    totalToolCalls,
				Rounds:       round,
				ContextStats: ctxMgr.Stats(),
			}, nil
		}

		// Carry forward sanitized conversation (trimming any trailing unanswered tool_calls
		// from a limit-reached turn so validateHistory succeeds) + redacted acceptance diagnostics.
		history = append(sanitizeHistoryForNextRound(resMessages), agent.Message{
			Role:    agent.RoleUser,
			Content: fmt.Sprintf("Independent verification failed after round %d.\n%s\nPlease fix these issues and re-run go_check.", round, rep.Feedback),
		})
	}

	return NodeOutcome{
		Status:       workflow.StatusFailed,
		EvidenceRef:  lastEvRef,
		Reason:       fmt.Sprintf("exhausted %d repair rounds; last diagnostics:\n%s", c.spec.MaxRoundsPerNode, lastFeedback),
		Feedback:     lastFeedback,
		LLMCalls:     totalLLMCalls,
		ToolCalls:    totalToolCalls,
		Rounds:       c.spec.MaxRoundsPerNode,
		ContextStats: ctxMgr.Stats(),
	}, nil
}

func (c *Coordinator) buildMigrationContext(ctx context.Context, repoID, currentWorkDir string, upDirs map[string]string, guides map[string]string) (string, []string) {
	var b strings.Builder
	var allSites []string

	// Build temporary DAGs for live (and baseline-fallback) reference analysis.
	var baseSpecs, liveSpecs []graph.RepoSpec
	for _, id := range c.dag.TopoOrder {
		mr := c.repos[id]
		mode := graph.ModeAgentManaged
		if mr.Source.Kind == workflow.KindExternal {
			mode = graph.ModeExternal
		}
		baseSpecs = append(baseSpecs, graph.RepoSpec{ID: id, Dir: mr.BaselineDir, Mode: mode})
		liveDir := mr.BaselineDir
		if id == repoID {
			liveDir = currentWorkDir
		} else if d, ok := upDirs[id]; ok {
			liveDir = d
		}
		liveSpecs = append(liveSpecs, graph.RepoSpec{ID: id, Dir: liveDir, Mode: mode})
	}

	// Build a hybrid DAG with currentWorkDir + baseline upstreams as fallback when
	// currentWorkDir doesn't compile yet against breaking new upstreams.
	var hybridSpecs []graph.RepoSpec
	for _, sp := range baseSpecs {
		if sp.ID == repoID {
			sp.Dir = currentWorkDir
		}
		hybridSpecs = append(hybridSpecs, sp)
	}

	var refs *graph.RepoReferences
	if liveDAG, err := graph.BuildDAG(liveSpecs); err == nil {
		refs, _ = graph.AnalyzeReferences(ctx, liveDAG, repoID, true)
	}
	if refs == nil {
		if hybridDAG, err := graph.BuildDAG(hybridSpecs); err == nil {
			refs, _ = graph.AnalyzeReferences(ctx, hybridDAG, repoID, true)
		}
	}

	for _, upID := range sortedMapKeys(upDirs) {
		upNewDir := upDirs[upID]
		mr, ok := c.repos[upID]
		if !ok {
			continue
		}
		if g := strings.TrimSpace(guides[upID]); g != "" {
			fmt.Fprintf(&b, "### Upstream %s Migration Guide\n%s\n\n", upID, g)
		}
		oldSpec := graph.RepoSpec{ID: upID, Dir: mr.BaselineDir}
		newSpec := graph.RepoSpec{ID: upID, Dir: upNewDir}
		oldAPI, err1 := graph.ExtractModuleAPI(ctx, oldSpec, baseSpecs)
		newAPI, err2 := graph.ExtractModuleAPI(ctx, newSpec, liveSpecs)
		if err1 != nil || err2 != nil {
			continue
		}
		diff := graph.DiffModuleAPI(oldAPI, newAPI)
		if !diff.HasAnyChanges() {
			continue
		}
		fmt.Fprintf(&b, "### Upstream %s API & Constant Diff\n%s\n\n", upID, diff.FormatMigrationContract())

		if refs != nil {
			breaking := diff.BreakingKeys()
			for _, cs := range refs.CallSites {
				if cs.UpstreamRepo == upID && breaking[cs.SymbolKey] {
					allSites = append(allSites, fmt.Sprintf("%s:%d (%s)", cs.File, cs.Line, cs.SymbolKey))
				}
			}
		}
	}
	slices.Sort(allSites)
	allSites = slices.Compact(allSites)
	return strings.TrimSpace(b.String()), allSites
}

type gapAwareExecutor struct {
	inner agent.ToolExecutor
	onGap func(reason string)
}

func (g *gapAwareExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if call.Name == toolReportUpstreamGap {
		var args struct {
			UpstreamRepo string `json:"upstream_repo"`
			Reason       string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(call.Arguments), &args); err != nil || strings.TrimSpace(args.Reason) == "" {
			return agent.ToolResult{Content: "upstream_repo and reason are required", IsError: true}, nil
		}
		msg := strings.TrimSpace(args.Reason)
		if args.UpstreamRepo != "" {
			msg = fmt.Sprintf("[%s] %s", args.UpstreamRepo, msg)
		}
		if g.onGap != nil {
			g.onGap(msg)
		}
		return agent.ToolResult{Content: "Upstream gap recorded; stopping node for human resolution."}, nil
	}
	return g.inner.Execute(ctx, call)
}

func reportUpstreamGapSpec() agent.ToolSpec {
	params, _ := json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"upstream_repo": map[string]any{"type": "string"},
			"reason":        map[string]any{"type": "string"},
		},
		"required":             []string{"reason"},
		"additionalProperties": false,
	})
	return agent.ToolSpec{
		Name:        toolReportUpstreamGap,
		Description: "Report an upstream API/contract gap that prevents adapting this repository without upstream changes.",
		Parameters:  params,
	}
}

// retryingTransportModel retries ONLY transient agent.ErrModelTransport errors
// (never protocol/budget/cancellation errors) with bounded exponential backoff.
// Because it wraps the budget-bound model, every retry attempt is strictly
// accounted against the budget ledger.
type retryingTransportModel struct {
	inner      agent.Model
	maxRetries int
}

func (r *retryingTransportModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	var lastErr error
	for attempt := 0; attempt <= r.maxRetries; attempt++ {
		reply, err := r.inner.Complete(ctx, messages, tools)
		if err == nil {
			return reply, nil
		}
		lastErr = err
		if !errors.Is(err, agent.ErrModelTransport) || errors.Is(err, agent.ErrModelBudget) || errors.Is(err, agent.ErrModelRecoveryBlocked) || ctx.Err() != nil {
			return reply, err
		}
		if attempt < r.maxRetries {
			backoff := time.Duration(500*(1<<attempt)) * time.Millisecond
			select {
			case <-ctx.Done():
				return reply, ctx.Err()
			case <-time.After(backoff):
			}
		}
	}
	return agent.Reply{}, lastErr
}

func makeModelSummarizer(m agent.Model) contextmgr.Summarizer {
	return func(ctx context.Context, compacted []agent.Message, modifiedFiles, artifactSHAs []string) (string, error) {
		var b strings.Builder
		b.WriteString("Summarize the completed work concisely for future turns. Include: (1) files modified and why, (2) resolved vs remaining compiler/test errors, (3) relevant CAS artifact hashes.\n")
		if len(modifiedFiles) > 0 {
			fmt.Fprintf(&b, "Modified files: %s\n", strings.Join(modifiedFiles, ", "))
		}
		if len(artifactSHAs) > 0 {
			fmt.Fprintf(&b, "CAS artifacts: %s\n", strings.Join(artifactSHAs, ", "))
		}
		b.WriteString("\nTranscript excerpt:\n")
		for _, msg := range compacted {
			txt := strings.TrimSpace(msg.Content)
			if len(txt) > 300 {
				txt = txt[:300] + "..."
			}
			fmt.Fprintf(&b, "[%s] %s\n", msg.Role, txt)
		}
		reply, err := m.Complete(ctx, []agent.Message{
			{Role: agent.RoleSystem, Content: "You produce concise, factual engineering checkpoints."},
			{Role: agent.RoleUser, Content: b.String()},
		}, nil)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(reply.Content), nil
	}
}

func firstEvidenceRef(m map[string]string) string {
	for _, k := range sortedMapKeys(m) {
		if m[k] != "" {
			return m[k]
		}
	}
	return ""
}

func mapToSlice(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, k := range sortedMapKeys(m) {
		out = append(out, m[k])
	}
	return out
}

func cloneMessages(in []agent.Message) []agent.Message {
	out := make([]agent.Message, len(in))
	for i, m := range in {
		m.ToolCalls = slices.Clone(m.ToolCalls)
		out[i] = m
	}
	return out
}

// sanitizeHistoryForNextRound ensures every assistant ToolCall in history has
// its matching RoleTool result so a new agent.Loop.Run round never fails
// validateHistory after a prior round stopped at ExitLimitReached mid-batch.
func sanitizeHistoryForNextRound(in []agent.Message) []agent.Message {
	msgs := cloneMessages(in)
	// Walk backward and drop any incomplete trailing assistant+partial-tool turn.
	for len(msgs) > 0 {
		// Find the last assistant message with tool calls.
		lastAssist := -1
		for i := len(msgs) - 1; i >= 0; i-- {
			if msgs[i].Role == agent.RoleAssistant {
				lastAssist = i
				break
			}
			if msgs[i].Role != agent.RoleTool {
				break
			}
		}
		if lastAssist < 0 || len(msgs[lastAssist].ToolCalls) == 0 {
			break
		}
		answered := make(map[string]bool)
		for j := lastAssist + 1; j < len(msgs); j++ {
			if msgs[j].Role == agent.RoleTool {
				answered[msgs[j].ToolCallID] = true
			}
		}
		allAnswered := true
		for _, tc := range msgs[lastAssist].ToolCalls {
			if !answered[tc.ID] {
				allAnswered = false
				break
			}
		}
		if allAnswered {
			break
		}
		msgs = msgs[:lastAssist]
	}
	return msgs
}

func copyDirTree(src, dst string) error {
	resolved, err := resolveRealDir(src)
	if err != nil {
		return err
	}
	return filepath.WalkDir(resolved, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dst, 0o755)
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		mode := info.Mode().Perm()
		if mode == 0 {
			mode = 0o644
		}
		return os.WriteFile(target, data, mode)
	})
}
