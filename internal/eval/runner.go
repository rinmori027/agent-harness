package eval

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/internal/orchestrator"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/verifier"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

const (
	ArmBaseline = "baseline_single_agent"
	ArmRuntime  = "multirepo_runtime"
)

// RunConfig configures one benchmark execution across tasks, arms, and repeats.
type RunConfig struct {
	Backend            execution.Executor
	ModelFactory       func(arm, taskID, repoID string) (agent.Model, error)
	Tasks              []TaskSpec
	Arms               []string // subset of [ArmBaseline, ArmRuntime]
	Repeats            int
	MaxModelCalls      int
	MaxToolCalls       int
	MaxRepairRounds    int
	TrialTimeout       time.Duration
	SharedGoCacheDir   string // optional pre-warmed read-only GOCACHE for acceptance
	OnTrialDone        func(TrialResult)
}

// TrialResult captures all comparable grading metrics for one (task, arm, repeat) run.
type TrialResult struct {
	TaskID            string       `json:"task_id"`
	Arm               string       `json:"arm"`
	Repeat            int          `json:"repeat"`
	GoWorkPassed      bool         `json:"gowork_passed"`
	GoWorkOffPassed   bool         `json:"gowork_off_passed"`
	FrozenPassed      bool         `json:"frozen_passed"`
	IntegrationPassed bool         `json:"integration_passed"`
	AllPassed         bool         `json:"all_passed"`
	PurityViolations  int          `json:"purity_violations"`
	Usage             UsageSummary `json:"usage"`
	ToolCalls         int          `json:"tool_calls"`
	ElapsedMS         int64        `json:"elapsed_ms"`
	FailureReason     string       `json:"failure_reason,omitempty"`
}

// ArmAggregate summarizes pass rates, cache hits, tokens, and latency per arm.
type ArmAggregate struct {
	Arm                string  `json:"arm"`
	Trials             int     `json:"trials"`
	GoWorkPassRate     float64 `json:"gowork_pass_rate"`
	GoWorkOffPassRate  float64 `json:"gowork_off_pass_rate"`
	IntegrationRate    float64 `json:"integration_pass_rate"`
	OverallPassRate    float64 `json:"overall_pass_rate"`
	AvgInputTokens     float64 `json:"avg_input_tokens"`
	AvgOutputTokens    float64 `json:"avg_output_tokens"`
	AvgCacheHitRate    float64 `json:"avg_cache_hit_rate"`
	AvgModelCalls      float64 `json:"avg_model_calls"`
	AvgElapsedMS       float64 `json:"avg_elapsed_ms"`
}

// Report is the full JSON-serializable benchmark report.
type Report struct {
	GeneratedAt string                  `json:"generated_at"`
	BackendKind string                  `json:"backend_kind"`
	Trials      []TrialResult           `json:"trials"`
	Summary     map[string]ArmAggregate `json:"summary"`
}

// RunBenchmark executes the requested tasks × arms × repeats matrix and grades
// every trial with the exact same independent verification rubric.
func RunBenchmark(ctx context.Context, cfg RunConfig) (Report, error) {
	if cfg.Backend == nil {
		cfg.Backend = execution.Local{}
	}
	if len(cfg.Tasks) == 0 {
		cfg.Tasks = AllTasks()
	}
	if len(cfg.Arms) == 0 {
		cfg.Arms = []string{ArmBaseline, ArmRuntime}
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 1
	}
	if cfg.MaxModelCalls <= 0 {
		cfg.MaxModelCalls = 20
	}
	if cfg.MaxToolCalls <= 0 {
		cfg.MaxToolCalls = 60
	}
	if cfg.MaxRepairRounds <= 0 {
		cfg.MaxRepairRounds = 3
	}
	if cfg.TrialTimeout <= 0 {
		if cfg.Backend.Info().Kind == execution.KindDocker {
			cfg.TrialTimeout = 8 * time.Minute
		} else {
			cfg.TrialTimeout = 3 * time.Minute
		}
	}

	rep := Report{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		BackendKind: cfg.Backend.Info().Kind,
		Summary:     make(map[string]ArmAggregate),
	}

	for _, task := range cfg.Tasks {
		for repeat := 1; repeat <= cfg.Repeats; repeat++ {
			for _, arm := range cfg.Arms {
				trialCtx, cancel := context.WithTimeout(ctx, cfg.TrialTimeout)
				var tr TrialResult
				switch arm {
				case ArmBaseline:
					tr = runBaselineTrial(trialCtx, cfg, task, repeat)
				case ArmRuntime:
					tr = runRuntimeTrial(trialCtx, cfg, task, repeat)
				default:
					tr = TrialResult{TaskID: task.ID, Arm: arm, Repeat: repeat, FailureReason: "unknown arm"}
				}
				cancel()
				rep.Trials = append(rep.Trials, tr)
				if cfg.OnTrialDone != nil {
					cfg.OnTrialDone(tr)
				}
			}
		}
	}

	rep.Summary = aggregateReport(rep.Trials)
	return rep, nil
}

// runBaselineTrial implements the STRONG BASELINE (SPEC Section 7.2):
// a single general Agent with all 4 repos visible in one workspace AND a
// writable go.work file, with NO DAG orchestration, NO static call-site/contract
// injection, and NO independent verifier self-repair loop.
func runBaselineTrial(ctx context.Context, cfg RunConfig, task TaskSpec, repeat int) TrialResult {
	start := time.Now()
	tr := TrialResult{TaskID: task.ID, Arm: ArmBaseline, Repeat: repeat}

	root, err := os.MkdirTemp("", "harness-eval-base-*")
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	defer os.RemoveAll(root)

	baseWS, err := multirepo.MaterializeBaseline(filepath.Join(root, "baseline"))
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	workWS, err := multirepo.MaterializeBaseline(filepath.Join(root, "workspace"))
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	if err := task.ApplyExternalChanges(workWS); err != nil {
		tr.FailureReason = fmt.Sprintf("apply external: %v", err)
		return tr
	}

	// Provide writable go.work at parent workspace root so the single general
	// Agent can inspect/edit it, plus a non-overlapping go.work for GoCheck.
	var repoDirs []string
	for _, id := range multirepo.AllRepos {
		repoDirs = append(repoDirs, workWS.Repos[id])
	}
	if err := multirepo.WriteGoWork(filepath.Join(workWS.Root, "go.work"), repoDirs); err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	goCheckWorkFile := filepath.Join(root, "baseline-check.work")
	if cfg.Backend.Info().Kind == execution.KindDocker {
		var containerDirs []string
		for _, id := range multirepo.AllRepos {
			containerDirs = append(containerDirs, "/workspace/workspace/"+id)
		}
		if err := os.WriteFile(goCheckWorkFile, []byte(formatGoWork(containerDirs)), 0o444); err != nil {
			tr.FailureReason = err.Error()
			return tr
		}
	} else {
		if err := multirepo.WriteGoWork(goCheckWorkFile, repoDirs); err != nil {
			tr.FailureReason = err.Error()
			return tr
		}
	}

	// Protect external upstream repos from being reverted by the baseline Agent.
	var protected []string
	for _, ext := range task.ExternalRepos {
		protected = append(protected, ext)
	}

	genCache := filepath.Join(root, "gen-cache")
	_ = os.MkdirAll(genCache, 0o700)

	repoExec, err := repotools.New(repotools.Config{
		Workspace:      workWS.Root,
		ProtectedPaths: protected,
		GoCheck: &repotools.GoCheckConfig{
			Backend:    cfg.Backend,
			GoWorkFile: goCheckWorkFile,
			CacheDir:   genCache,
		},
	})
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}

	collector := &UsageCollector{}
	rawModel, err := cfg.ModelFactory(ArmBaseline, task.ID, "all")
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}

	sysPrompt := "You are a Go software engineer working in a multi-repo workspace containing 4 repositories: platform-idl/, platform-sdk/, billing-svc/, and order-svc/ with a workspace go.work file. Do NOT modify external upstream repos. Do NOT leave go.work or local replace directives inside individual repo directories."
	loop := agent.Loop{
		ModelName: "baseline-single-agent",
		Model:     collector.Wrap(rawModel),
		Executor:  repoExec,
		Tools:     repoExec.Specs(),
		Limits: agent.Limits{
			MaxModelCalls: cfg.MaxModelCalls,
			MaxToolCalls:  cfg.MaxToolCalls,
		},
	}
	res, loopErr := loop.Run(ctx, []agent.Message{
		{Role: agent.RoleSystem, Content: sysPrompt},
		{Role: agent.RoleUser, Content: task.GoalPrompt},
	})
	tr.Usage = collector.Snapshot()
	tr.ToolCalls = res.ToolCalls
	if loopErr != nil {
		tr.FailureReason = fmt.Sprintf("agent loop error: %v", loopErr)
		tr.ElapsedMS = time.Since(start).Milliseconds()
		return tr
	}

	// Grade Arm A with the EXACT SAME independent verifier rubric!
	gradeRepos(ctx, cfg, task, baseWS.Repos, workWS.Repos, &tr)
	tr.ElapsedMS = time.Since(start).Milliseconds()
	return tr
}

// runRuntimeTrial executes Arm B (Full Multi-Repo Runtime): DAG + static
// contracts/call-sites + contextmgr + independent verifier with nonce-attested
// frozen tests + two-phase GOWORK=off release + containerized cross-service check.
func runRuntimeTrial(ctx context.Context, cfg RunConfig, task TaskSpec, repeat int) TrialResult {
	start := time.Now()
	tr := TrialResult{TaskID: task.ID, Arm: ArmRuntime, Repeat: repeat}

	root, err := os.MkdirTemp("", "harness-eval-rt-*")
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	defer os.RemoveAll(root)

	baseWS, err := multirepo.MaterializeBaseline(filepath.Join(root, "baseline"))
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	extWS, err := multirepo.MaterializeBaseline(filepath.Join(root, "external"))
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	if err := task.ApplyExternalChanges(extWS); err != nil {
		tr.FailureReason = fmt.Sprintf("apply external: %v", err)
		return tr
	}

	topo, err := multirepo.LoadTopology()
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}
	var edges []graph.ServiceEdge
	for _, e := range topo.ServiceEdges {
		edges = append(edges, graph.ServiceEdge{FromRepo: e.From, ToRepo: e.To, Protocol: e.Protocol, Contract: e.Contract})
	}

	nodeSpecs := make(map[string]orchestrator.NodeTaskSpec)
	if task.OrderFrozenTestFile != "" {
		if fp, err := multirepo.FrozenTestPath(multirepo.RepoOrder, task.OrderFrozenTestFile); err == nil {
			nodeSpecs[multirepo.RepoOrder] = orchestrator.NodeTaskSpec{
				FrozenTests: map[string]string{
					"internal/order/zz_frozen_eval_acceptance_test.go": fp,
				},
			}
		}
	}

	casStore, err := cas.NewLocalFSStore(filepath.Join(root, "cas"))
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}

	collector := &UsageCollector{}
	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID:               fmt.Sprintf("eval-%s-r%d", task.ID, repeat),
		Title:                     task.Title,
		GoalPrompt:                task.GoalPrompt,
		Repos:                     task.RepoSpecs(baseWS),
		ServiceEdges:              edges,
		NodeSpecs:                 nodeSpecs,
		CAS:                       casStore,
		WorkRoot:                  filepath.Join(root, "work"),
		Backend:                   cfg.Backend,
		AcceptanceReadOnlyGoCache: cfg.SharedGoCacheDir,
		MaxConcurrency:            2,
		MaxRepairRounds:           cfg.MaxRepairRounds,
		MaxModelCallsPerRound:     max(8, cfg.MaxModelCalls/2),
		MaxToolCallsPerRound:      max(20, cfg.MaxToolCalls/2),
		ModelFactory: func(repoID string, _ int64) (agent.Model, error) {
			m, err := cfg.ModelFactory(ArmRuntime, task.ID, repoID)
			if err != nil {
				return nil, err
			}
			return collector.Wrap(m), nil
		},
	})
	if err != nil {
		tr.FailureReason = err.Error()
		return tr
	}

	// Ingest external upstream repos in topological order.
	for _, id := range orch.DAG().TopoOrder {
		if !task.IsExternal(id) {
			continue
		}
		if _, err := orch.IngestExternalSnapshot(ctx, id, extWS.Repos[id], "ext-sha"); err != nil {
			tr.FailureReason = fmt.Sprintf("ingest external %s: %v", id, err)
			tr.ElapsedMS = time.Since(start).Milliseconds()
			return tr
		}
	}

	runErr := orch.RunToCompletion(ctx)
	tr.Usage = collector.Snapshot()
	for _, id := range multirepo.AllRepos {
		if n, ok := orch.NodeSnapshot(id); ok {
			tr.ToolCalls += n.ToolCalls
		}
	}
	if runErr != nil {
		tr.FailureReason = fmt.Sprintf("orchestrator run error: %v", runErr)
		tr.ElapsedMS = time.Since(start).Milliseconds()
		return tr
	}
	if orch.Status() != orchestrator.ChangeSetAwaitingReview {
		var failedNotes []string
		for _, id := range multirepo.AllRepos {
			n, _ := orch.NodeSnapshot(id)
			if n.State != orchestrator.NodeVerified {
				failedNotes = append(failedNotes, fmt.Sprintf("%s=%s(%s)", id, n.State, n.LastFeedback))
			}
		}
		tr.FailureReason = fmt.Sprintf("changeset status=%s: %v", orch.Status(), failedNotes)
		tr.ElapsedMS = time.Since(start).Milliseconds()
		return tr
	}

	tr.GoWorkPassed = true
	tr.FrozenPassed = true

	// Phase 2: Two-Phase Publish with GOWORK=off + containerized cross-service integration!
	pubRep, pubErr := orch.PublishChangeSet(ctx, orchestrator.PublishConfig{
		ReleaseVersions:    task.ReleaseVersions,
		GoModCacheDir:      filepath.Join(root, "gomodcache"),
		VerifyCrossService: task.RequireIntegration,
	})
	if pubErr != nil {
		tr.FailureReason = fmt.Sprintf("release GOWORK=off / integration failed: %v", pubErr)
		tr.ElapsedMS = time.Since(start).Milliseconds()
		return tr
	}
	tr.GoWorkOffPassed = orch.Status() == orchestrator.ChangeSetReadyToMerge
	if !task.RequireIntegration || (pubRep.CrossService != nil && pubRep.CrossService.Passed) {
		tr.IntegrationPassed = true
	}
	tr.AllPassed = tr.GoWorkPassed && tr.GoWorkOffPassed && tr.FrozenPassed && tr.IntegrationPassed
	tr.ElapsedMS = time.Since(start).Milliseconds()
	return tr
}

// gradeRepos applies the exact same authoritative independent grading rubric
// (GOWORK overlay, frozen tests, GOWORK=off check, and cross-service integration)
// to Arm A's produced repositories.
func gradeRepos(ctx context.Context, cfg RunConfig, task TaskSpec, baseRepos, candRepos map[string]string, tr *TrialResult) {
	allGoWorkOK := true
	allFrozenOK := true
	var failures []string

	for _, id := range multirepo.AllRepos {
		if task.IsExternal(id) {
			continue
		}
		ups := make(map[string]string)
		baseUps := make(map[string]string)
		switch id {
		case multirepo.RepoSDK:
			ups[multirepo.RepoIDL] = candRepos[multirepo.RepoIDL]
			baseUps[multirepo.RepoIDL] = baseRepos[multirepo.RepoIDL]
		case multirepo.RepoBilling, multirepo.RepoOrder:
			ups[multirepo.RepoIDL] = candRepos[multirepo.RepoIDL]
			ups[multirepo.RepoSDK] = candRepos[multirepo.RepoSDK]
			baseUps[multirepo.RepoIDL] = baseRepos[multirepo.RepoIDL]
			baseUps[multirepo.RepoSDK] = baseRepos[multirepo.RepoSDK]
		}
		var frozen map[string]string
		if id == multirepo.RepoOrder && task.OrderFrozenTestFile != "" {
			if fp, err := multirepo.FrozenTestPath(multirepo.RepoOrder, task.OrderFrozenTestFile); err == nil {
				frozen = map[string]string{"internal/order/zz_frozen_eval_acceptance_test.go": fp}
			}
		}

		rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:                   cfg.Backend,
			TargetRepoID:              id,
			BaselineDir:               baseRepos[id],
			CandidateDir:              candRepos[id],
			BaselineUpstreamDirs:      baseUps,
			UpstreamDirs:              ups,
			FrozenTests:               frozen,
			PersistentGoCacheDir:      cfg.SharedGoCacheDir,
			PersistentGoCacheReadOnly: cfg.SharedGoCacheDir != "",
		})
		if err != nil {
			allGoWorkOK = false
			allFrozenOK = false
			failures = append(failures, fmt.Sprintf("%s verify error: %v", id, err))
			continue
		}
		tr.PurityViolations += len(rep.Purity.PurityViolations)
		if rep.Decision.Verdict != quality.ReadyForReview {
			allGoWorkOK = false
			failures = append(failures, fmt.Sprintf("%s GOWORK rejected: %s", id, rep.Feedback))
		}
		if len(frozen) > 0 && rep.Checks[verifier.CheckFrozenTests].Status != quality.StatusPass {
			allFrozenOK = false
		}
	}
	tr.GoWorkPassed = allGoWorkOK
	tr.FrozenPassed = allFrozenOK

	// Check whether Arm A's delivered repos pass GOWORK=off against published baseline/v2 modules
	// WITHOUT an automated release publish pipeline (checking real CI readiness!).
	modCache := filepath.Join(filepath.Dir(candRepos[multirepo.RepoIDL]), "eval-modcache")
	_ = os.MkdirAll(modCache, 0o755)
	_, _ = verifier.PublishModuleToCache(modCache, baseRepos[multirepo.RepoIDL], "v0.1.0")
	_, _ = verifier.PublishModuleToCache(modCache, baseRepos[multirepo.RepoSDK], "v0.1.0")
	for id, ver := range task.ReleaseVersions {
		_, _ = verifier.PublishModuleToCache(modCache, candRepos[id], ver)
	}
	allOffOK := true
	for _, id := range multirepo.AllRepos {
		if task.IsExternal(id) {
			continue
		}
		repOff, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:                   cfg.Backend,
			TargetRepoID:              id,
			BaselineDir:               baseRepos[id],
			CandidateDir:              candRepos[id],
			SkipBaselineCapture:       true,
			DisableGoWork:             true,
			ReadOnlyGoModCacheDir:     modCache,
			PersistentGoCacheDir:      cfg.SharedGoCacheDir,
			PersistentGoCacheReadOnly: cfg.SharedGoCacheDir != "",
		})
		if err != nil || repOff.Decision.Verdict != quality.ReadyForReview {
			allOffOK = false
			if repOff.Feedback != "" {
				failures = append(failures, fmt.Sprintf("%s GOWORK=off failed", id))
			}
		}
	}
	tr.GoWorkOffPassed = allOffOK

	// Cross-service HTTP integration check!
	if task.RequireIntegration {
		integ := verifier.VerifyOrderBillingIntegration(ctx, "eval_baseline_order->billing", verifier.ServiceIntegrationSpec{
			Backend:    cfg.Backend,
			OrderDir:   candRepos[multirepo.RepoOrder],
			BillingDir: candRepos[multirepo.RepoBilling],
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candRepos[multirepo.RepoIDL],
				multirepo.RepoSDK: candRepos[multirepo.RepoSDK],
			},
			GoCacheDir: cfg.SharedGoCacheDir,
		})
		tr.IntegrationPassed = integ.Passed
		if !integ.Passed {
			failures = append(failures, fmt.Sprintf("integration failed: %s", integ.Error))
		}
	} else {
		tr.IntegrationPassed = true
	}

	tr.AllPassed = tr.GoWorkPassed && tr.GoWorkOffPassed && tr.FrozenPassed && tr.IntegrationPassed
	if len(failures) > 0 {
		tr.FailureReason = fmt.Sprintf("%v", failures)
	}
}

func formatGoWork(dirs []string) string {
	out := "go 1.25.0\n\nuse (\n"
	for _, d := range dirs {
		out += "\t" + d + "\n"
	}
	return out + ")\n"
}

func aggregateReport(trials []TrialResult) map[string]ArmAggregate {
	byArm := make(map[string][]TrialResult)
	for _, tr := range trials {
		byArm[tr.Arm] = append(byArm[tr.Arm], tr)
	}
	out := make(map[string]ArmAggregate, len(byArm))
	for arm, list := range byArm {
		agg := ArmAggregate{Arm: arm, Trials: len(list)}
		var gowork, goworkOff, integ, all int
		var inTok, outTok, calls, elapsed float64
		var cacheRate float64
		for _, tr := range list {
			if tr.GoWorkPassed {
				gowork++
			}
			if tr.GoWorkOffPassed {
				goworkOff++
			}
			if tr.IntegrationPassed {
				integ++
			}
			if tr.AllPassed {
				all++
			}
			inTok += float64(tr.Usage.InputTokens)
			outTok += float64(tr.Usage.OutputTokens)
			cacheRate += tr.Usage.CacheHitRate
			calls += float64(tr.Usage.ModelCalls)
			elapsed += float64(tr.ElapsedMS)
		}
		n := float64(len(list))
		agg.GoWorkPassRate = float64(gowork) / n
		agg.GoWorkOffPassRate = float64(goworkOff) / n
		agg.IntegrationRate = float64(integ) / n
		agg.OverallPassRate = float64(all) / n
		agg.AvgInputTokens = inTok / n
		agg.AvgOutputTokens = outTok / n
		agg.AvgCacheHitRate = cacheRate / n
		agg.AvgModelCalls = calls / n
		agg.AvgElapsedMS = elapsed / n
		out[arm] = agg
	}
	return out
}
