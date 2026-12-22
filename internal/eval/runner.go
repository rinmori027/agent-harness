package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

const (
	ArmBaseline = "baseline_single_agent"
	ArmRuntime  = "multirepo_runtime" // granularity per_module

	// Granularity arms run the SAME runtime (identical tools, injected migration
	// contracts, call sites, gates, frozen tests, total call budget and release
	// pipeline); only the work-unit decomposition differs.
	ArmRuntimeSingle   = "multirepo_runtime_single"
	ArmRuntimeAdaptive = "multirepo_runtime_adaptive"

	// Speculation arms: same runtime and granularity as their base arm, with
	// interface-first speculative scheduling enabled (only the start times of
	// downstream units differ).
	ArmRuntimeSpec         = "multirepo_runtime_spec"
	ArmRuntimeAdaptiveSpec = "multirepo_runtime_adaptive_spec"

	// ArmRuntimeSpecGraded is ArmRuntimeSpec with graded invalidation: each
	// speculative downstream's confirmation is graded by the behavior change
	// from the interface stub to the final upstream (cutoff / gates / gates +
	// coverage evidence) instead of a plain re-verification.
	ArmRuntimeSpecGraded = "multirepo_runtime_spec_graded"
)

// ArmInvalidation returns the runtime invalidation mode of a runtime arm.
func ArmInvalidation(arm string) string {
	if arm == ArmRuntimeSpecGraded {
		return runtime.InvalidationGraded
	}
	return runtime.InvalidationConservative
}

// ArmSpeculation returns the runtime speculation mode of a runtime arm.
func ArmSpeculation(arm string) string {
	switch arm {
	case ArmRuntimeSpec, ArmRuntimeAdaptiveSpec, ArmRuntimeSpecGraded:
		return runtime.SpeculationInterfaceFirst
	}
	return runtime.SpeculationOff
}

// ArmGranularity returns the runtime work-unit granularity of a runtime arm.
func ArmGranularity(arm string) (string, bool) {
	switch arm {
	case ArmRuntime:
		return runtime.GranularityPerModule, true
	case ArmRuntimeSingle:
		return runtime.GranularitySingle, true
	case ArmRuntimeAdaptive, ArmRuntimeAdaptiveSpec:
		return runtime.GranularityAdaptive, true
	case ArmRuntimeSpec, ArmRuntimeSpecGraded, ArmVerifyLegacyFeedback, ArmVerifyJudgeOnlyFrozen, ArmVerifySpecFreshSeed:
		return runtime.GranularityPerModule, true
	}
	return "", false
}

// RunConfig controls a fair multi-repo A/B evaluation run.
type RunConfig struct {
	Backend              execution.Executor
	ModelFactory         func() (agent.Model, error)
	Tasks                []TaskSpec
	Arms                 []string // defaults to [ArmBaseline, ArmRuntime]
	Repeats              int      // defaults to 1
	TotalModelCallBudget int      // equal call cap shared by both Arm A and Arm B (default 24)
	MaxRounds            int      // equal max verification-repair rounds for both arms (default 3)
	Concurrency          int      // runtime DAG concurrency (default 2)
	TimeoutPerRun        time.Duration
	Progress             func(msg string)
}

// DeepSeek published token pricing (USD per 1M tokens) used to compute
// cache-adjusted cost instead of raw token counts.
const (
	PriceInputCacheHitPer1M  = 0.028
	PriceInputCacheMissPer1M = 0.28
	PriceOutputPer1M         = 0.42
)

// EstimateCacheAdjustedCostUSD computes actual USD cost taking provider KV
// prefix-cache hits into account (falling back to uncached input pricing when
// cache hit/miss counts are unavailable).
func EstimateCacheAdjustedCostUSD(inputTokens, outputTokens, cacheHitTokens, cacheMissTokens int64) float64 {
	var inCost float64
	if cacheHitTokens > 0 || cacheMissTokens > 0 {
		hit := cacheHitTokens
		miss := cacheMissTokens
		if hit+miss < inputTokens {
			miss += inputTokens - (hit + miss)
		}
		inCost = (float64(hit)*PriceInputCacheHitPer1M + float64(miss)*PriceInputCacheMissPer1M) / 1_000_000.0
	} else {
		inCost = (float64(inputTokens) * PriceInputCacheMissPer1M) / 1_000_000.0
	}
	outCost := (float64(outputTokens) * PriceOutputPer1M) / 1_000_000.0
	return inCost + outCost
}

// TrialResult records exact end-to-end metrics for one (task, arm, repeat) run.
type TrialResult struct {
	TaskID            string  `json:"task_id"`
	TaskTitle         string  `json:"task_title"`
	Arm               string  `json:"arm"`
	Repeat            int     `json:"repeat"`
	OverlayPassed     bool    `json:"overlay_passed"`
	GoWorkOffPassed   bool    `json:"gowork_off_passed"`
	IntegrationPassed bool    `json:"integration_passed"`
	AllPassed         bool    `json:"all_passed"`
	LLMCalls          int     `json:"llm_calls"`
	InputTokens       int64   `json:"input_tokens"`
	OutputTokens      int64   `json:"output_tokens"`
	TotalTokens       int64   `json:"total_tokens"`
	CacheHitTokens    int64   `json:"cache_hit_tokens"`
	CacheMissTokens   int64   `json:"cache_miss_tokens"`
	CacheHitRate      float64 `json:"cache_hit_rate"`
	EstimatedCostUSD  float64 `json:"estimated_cost_usd"`
	InfraRetries      int     `json:"infra_retries,omitempty"`
	DurationSeconds   float64 `json:"duration_seconds"`
	Error             string  `json:"error,omitempty"`
	// Runtime arms: the work-unit decomposition actually used.
	Granularity string              `json:"granularity,omitempty"`
	AgentUnits  int                 `json:"agent_units,omitempty"` // number of agent sessions (work units)
	Units       map[string][]string `json:"units,omitempty"`       // multi-repo units only
	// Speculation arms: scheduling mode and its outcome counters.
	Speculation string                     `json:"speculation,omitempty"`
	SpecStats   *workflow.SpeculationStats `json:"spec_stats,omitempty"`
	// Invalidation mode and its outcome counters (graded arms).
	Invalidation      string                      `json:"invalidation,omitempty"`
	InvalidationStats *workflow.InvalidationStats `json:"invalidation_stats,omitempty"`
	// Verification mainline metrics (V-H5 generalization gap & leakage ledger).
	ApprovedSpec        bool                      `json:"approved_spec,omitempty"`
	FeedbackExposures   int                       `json:"feedback_exposures,omitempty"`
	NeedsAttentionCount int                       `json:"needs_attention_count,omitempty"`
	MaxNodeRounds       int                       `json:"max_node_rounds,omitempty"`
	PostSpecClauses     []changespec.ClauseResult `json:"post_spec_clauses,omitempty"`
	PostSpecFallback    []string                  `json:"post_spec_fallback,omitempty"`
	PostSpecSeed        int64                     `json:"post_spec_seed,omitempty"`
	PostSpecSamples     int                       `json:"post_spec_samples,omitempty"`
	PostSpecError       string                    `json:"post_spec_error,omitempty"`
	PostSpecEvaluated   bool                      `json:"post_spec_evaluated,omitempty"`
	PostSpecPassed      bool                      `json:"post_spec_passed,omitempty"`
	PostSpecPassRate    float64                   `json:"post_spec_pass_rate,omitempty"`
	GeneralizationGap   float64                   `json:"generalization_gap,omitempty"`
	// Timeline & gate/repair metrics derived from the workflow event journal.
	Timeline *TimelineMetrics `json:"timeline,omitempty"`
}

// ArmAggregate summarizes statistics for one arm across all trials.
type ArmAggregate struct {
	Arm                 string  `json:"arm"`
	Trials              int     `json:"trials"`
	OverlayPasses       int     `json:"overlay_passes"`
	GoWorkOffPasses     int     `json:"gowork_off_passes"`
	IntegrationPasses   int     `json:"integration_passes"`
	AllPasses           int     `json:"all_passes"`
	AllPassRate         float64 `json:"all_pass_rate"`
	AllPassCILow        float64 `json:"all_pass_ci95_low"`
	AllPassCIHigh       float64 `json:"all_pass_ci95_high"`
	AvgLLMCalls         float64 `json:"avg_llm_calls"`
	AvgTotalTokens      float64 `json:"avg_total_tokens"`
	AvgCacheHitRate     float64 `json:"avg_cache_hit_rate"`
	AvgEstimatedCostUSD float64 `json:"avg_estimated_cost_usd"`
	AvgDurationSeconds  float64 `json:"avg_duration_seconds"`
}

// BenchmarkReport aggregates all trials and per-arm statistical summaries.
type BenchmarkReport struct {
	GeneratedAt            time.Time               `json:"generated_at"`
	BackendKind            string                  `json:"backend_kind"`
	BackendImage           string                  `json:"backend_image,omitempty"`
	TotalModelCallBudget   int                     `json:"total_model_call_budget"`
	BaselinePerRoundCap    int                     `json:"baseline_per_round_cap"`
	RuntimePerNodeRoundCap int                     `json:"runtime_per_node_round_cap"`
	MaxRounds              int                     `json:"max_rounds"`
	Repeats                int                     `json:"repeats"`
	TaskCount              int                     `json:"task_count"`
	Trials                 []TrialResult           `json:"trials"`
	Summary                map[string]ArmAggregate `json:"summary"`
}

// RunBenchmark executes the fair A/B benchmark across all configured tasks and repeats.
func RunBenchmark(ctx context.Context, cfg RunConfig) (BenchmarkReport, error) {
	if cfg.Backend == nil {
		return BenchmarkReport{}, errors.New("execution backend is required")
	}
	if cfg.ModelFactory == nil {
		return BenchmarkReport{}, errors.New("ModelFactory is required")
	}
	tasks := cfg.Tasks
	if len(tasks) == 0 {
		tasks = AllTasks()
	}
	arms := cfg.Arms
	if len(arms) == 0 {
		arms = []string{ArmBaseline, ArmRuntime}
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 1
	}
	if cfg.TotalModelCallBudget <= 0 {
		cfg.TotalModelCallBudget = 24
	}
	if cfg.MaxRounds <= 0 {
		cfg.MaxRounds = 3
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 2
	}
	if cfg.TimeoutPerRun <= 0 {
		cfg.TimeoutPerRun = 8 * time.Minute
	}

	// Pre-warm ONE shared trusted read-only GoCacheSeedDir from baseline so both
	// arms get identical warm stdlib compilation inside isolated Docker containers.
	seedRoot, err := os.MkdirTemp("", "harness-eval-seed-*")
	if err != nil {
		return BenchmarkReport{}, err
	}
	defer func() { _ = os.RemoveAll(seedRoot) }()

	seedDir := filepath.Join(seedRoot, "gocache-seed")
	baseWS, err := multirepo.MaterializeBaseline(filepath.Join(seedRoot, "baseline"))
	if err != nil {
		return BenchmarkReport{}, fmt.Errorf("materialize baseline for seed: %w", err)
	}
	if cfg.Progress != nil {
		cfg.Progress("Pre-warming trusted read-only GoCacheSeedDir from baseline...")
	}
	if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL:     baseWS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK:     baseWS.Repos[multirepo.RepoSDK],
			multirepo.RepoBilling: baseWS.Repos[multirepo.RepoBilling],
		},
	}, seedDir, ""); err != nil {
		return BenchmarkReport{}, fmt.Errorf("warm eval gocache seed: %w", err)
	}

	topo, err := multirepo.LoadTopology()
	if err != nil {
		return BenchmarkReport{}, fmt.Errorf("load fixture topology: %w", err)
	}

	report := BenchmarkReport{
		GeneratedAt:            time.Now().UTC(),
		BackendKind:            cfg.Backend.Info().Kind,
		BackendImage:           cfg.Backend.Info().Image,
		TotalModelCallBudget:   cfg.TotalModelCallBudget,
		BaselinePerRoundCap:    max(10, cfg.TotalModelCallBudget/max(1, cfg.MaxRounds-1)),
		RuntimePerNodeRoundCap: min(12, max(8, cfg.TotalModelCallBudget/2)),
		MaxRounds:              cfg.MaxRounds,
		Repeats:                cfg.Repeats,
		TaskCount:              len(tasks),
		Summary:                make(map[string]ArmAggregate, len(arms)),
	}

	for _, task := range tasks {
		for rep := 1; rep <= cfg.Repeats; rep++ {
			for _, arm := range arms {
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[%s rep %d/%d] starting arm=%s", task.ID, rep, cfg.Repeats, arm))
				}
				var tr TrialResult
				// Symmetric transient infrastructure retry (up to 1 retry on Docker/transport error for BOTH arms).
				for infraAttempt := 0; infraAttempt <= 1; infraAttempt++ {
					runCtx, cancel := context.WithTimeout(ctx, cfg.TimeoutPerRun)
					switch arm {
					case ArmBaseline:
						tr = runBaselineTrial(runCtx, cfg, task, rep, seedDir, topo)
					case ArmRuntime, ArmRuntimeSingle, ArmRuntimeAdaptive, ArmRuntimeSpec, ArmRuntimeAdaptiveSpec, ArmRuntimeSpecGraded, ArmVerifyLegacyFeedback, ArmVerifyJudgeOnlyFrozen, ArmVerifySpecFreshSeed:
						tr = runRuntimeTrial(runCtx, cfg, task, rep, seedDir, topo, arm)
					default:
						cancel()
						return BenchmarkReport{}, fmt.Errorf("unknown arm %q", arm)
					}
					cancel()
					if tr.AllPassed || !isInfraError(tr.Error) || infraAttempt == 1 || ctx.Err() != nil {
						tr.InfraRetries = infraAttempt
						break
					}
					if cfg.Progress != nil {
						cfg.Progress(fmt.Sprintf("[%s rep %d/%d] arm=%s retrying once after symmetric infra error: %s", task.ID, rep, cfg.Repeats, arm, tr.Error))
					}
				}
				report.Trials = append(report.Trials, tr)
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[%s rep %d/%d] arm=%s all=%v (overlay=%v gowork_off=%v integ=%v calls=%d tokens=%d cacheHit=%.0f%% cost=$%.4f dur=%.1fs err=%s)",
						task.ID, rep, cfg.Repeats, arm, tr.AllPassed, tr.OverlayPassed, tr.GoWorkOffPassed, tr.IntegrationPassed,
						tr.LLMCalls, tr.TotalTokens, tr.CacheHitRate*100, tr.EstimatedCostUSD, tr.DurationSeconds, tr.Error))
				}
			}
		}
	}

	for _, arm := range arms {
		report.Summary[arm] = computeArmAggregate(arm, report.Trials)
	}
	return report, nil
}

// runBaselineTrial executes Arm A (Strong Single-Agent Baseline) with EQUAL
// total call budget, EQUAL Gate feedback loop (with redacted frozen tests),
// and the IDENTICAL deterministic release (bump + GOWORK=off + generic contract)
// pipeline applied to its workspace!
func runBaselineTrial(ctx context.Context, cfg RunConfig, task TaskSpec, repeat int, seedDir string, topo multirepo.TopologyManifest) TrialResult {
	start := time.Now()
	tr := TrialResult{
		TaskID:    task.ID,
		TaskTitle: task.Title,
		Arm:       ArmBaseline,
		Repeat:    repeat,
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("eval-base-%s-*", task.ID))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "baseline"))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	workWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "work"))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	if err := task.ApplyExternalChanges(workWS); err != nil {
		tr.Error = fmt.Sprintf("apply external changes: %v", err)
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}

	// Provide a valid go.work for Arm A's go_check tool (using /workspace/work/...
	// paths when running in Docker, or host paths in Local) so Arm A can run
	// cross-repo `go build`/`go test` cleanly inside the Docker sandbox!
	goWorkPath := filepath.Join(tmpRoot, "baseline.work")
	var workDirs []string
	if cfg.Backend.Info().Kind == execution.KindDocker {
		baseName := filepath.Base(workWS.Root)
		for _, id := range multirepo.AllRepos {
			workDirs = append(workDirs, "/workspace/"+baseName+"/"+id)
		}
	} else {
		for _, id := range multirepo.AllRepos {
			workDirs = append(workDirs, workWS.Repos[id])
		}
	}
	if err := multirepo.WriteGoWork(goWorkPath, workDirs); err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	// Also place a go.work inside workWS.Root only for readability (not inside any individual repo dir).
	_ = multirepo.WriteGoWork(filepath.Join(workWS.Root, "go.work"), []string{
		workWS.Repos[multirepo.RepoIDL],
		workWS.Repos[multirepo.RepoSDK],
		workWS.Repos[multirepo.RepoBilling],
		workWS.Repos[multirepo.RepoOrder],
	})

	// Capture baseline passing test sets once for all AgentManaged repos.
	baselinePassed := make(map[string][]gate.TestKey)
	for _, id := range multirepo.AllRepos {
		if task.IsExternal(id) {
			continue
		}
		ups := otherRepos(baseWS.Repos, id)
		passed, err := gate.CaptureBaselinePassedTests(ctx, cfg.Backend, gate.OverlaySpec{
			TargetRepoID: id,
			TargetDir:    baseWS.Repos[id],
			UpstreamDirs: ups,
		}, gate.OverlayOptions{AcceptanceMode: true, GoCacheSeedDir: seedDir})
		if err != nil {
			tr.Error = fmt.Sprintf("capture baseline %s: %v", id, err)
			tr.DurationSeconds = time.Since(start).Seconds()
			return tr
		}
		baselinePassed[id] = passed
	}

	localCache := filepath.Join(tmpRoot, "local-cache")
	_ = os.MkdirAll(localCache, 0o755)
	repoExec, err := repotools.New(repotools.Config{
		Workspace: workWS.Root,
		GoCheck: &repotools.GoCheckConfig{
			Backend:        cfg.Backend,
			GoWorkFile:     goWorkPath,
			GoCacheSeedDir: seedDir,
			CacheDir:       localCache,
		},
	})
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}

	rawModel, err := cfg.ModelFactory()
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	collector := &UsageCollector{}
	trackedModel := collector.Wrap(rawModel)

	sysPrompt := `You are a Go microservice engineer updating a 4-repository workspace (platform-idl, platform-sdk, billing-svc, order-svc).
All 4 repositories are subdirectories under your workspace root, linked by a workspace go.work file.
Rules:
1. Only edit the repositories that need adaptation (do not revert external upstream changes).
2. Never add local replace directives to any go.mod or create go.work files inside individual repository subdirectories.
3. Keep all existing test names passing; update test fakes/call sites as needed without deleting or skipping tests.
4. Verify your changes before finishing.`

	history := []agent.Message{
		{Role: agent.RoleSystem, Content: sysPrompt},
		{Role: agent.RoleUser, Content: task.GoalPrompt},
	}

	remainingCalls := cfg.TotalModelCallBudget
	callsPerRound := max(10, cfg.TotalModelCallBudget/max(1, cfg.MaxRounds-1))

	for round := 1; round <= cfg.MaxRounds && remainingCalls > 0; round++ {
		roundCap := min(remainingCalls, callsPerRound)
		if round == cfg.MaxRounds {
			roundCap = remainingCalls
		}
		loop := agent.Loop{
			ModelName: ArmBaseline,
			Model:     trackedModel,
			Executor:  repoExec,
			Tools:     repoExec.Specs(),
			Limits: agent.Limits{
				MaxModelCalls: roundCap,
				MaxToolCalls:  roundCap * 4,
			},
		}
		res, runErr := loop.Run(ctx, history)
		remainingCalls -= res.ModelCalls
		if runErr != nil {
			tr.Error = fmt.Sprintf("baseline loop round %d: %v", round, runErr)
			break
		}

		// Run the EXACT SAME independent Gate verification across every AgentManaged repo!
		overlayOK, fb := verifyAllManagedOverlay(ctx, cfg.Backend, task, baseWS.Repos, workWS.Repos, baselinePassed, seedDir)
		if overlayOK {
			tr.OverlayPassed = true
			break
		}
		history = append(sanitizeEvalHistory(res.Messages), agent.Message{
			Role:    agent.RoleUser,
			Content: fmt.Sprintf("Independent verification failed after round %d:\n%s\nPlease fix all remaining failures.", round, fb),
		})
	}

	// Re-check overlay if not yet marked true.
	if !tr.OverlayPassed {
		tr.OverlayPassed, _ = verifyAllManagedOverlay(ctx, cfg.Backend, task, baseWS.Repos, workWS.Repos, baselinePassed, seedDir)
	}

	// Apply the EXACT SAME deterministic Release (PublishModuleToCache + BumpGoModRequires + GOWORK=off)
	// AND generic black-box cross-service contract verification to Arm A's output!
	tr.GoWorkOffPassed, tr.IntegrationPassed = evaluateDeterministicReleaseAndContracts(
		ctx, cfg.Backend, task, baseWS.Repos, workWS.Repos, baselinePassed, seedDir, topo,
	)
	tr.AllPassed = tr.OverlayPassed && tr.GoWorkOffPassed && (!task.RequireIntegration || tr.IntegrationPassed)

	u := collector.Snapshot()
	tr.LLMCalls = u.ModelCalls
	tr.InputTokens = u.InputTokens
	tr.OutputTokens = u.OutputTokens
	tr.TotalTokens = u.TotalTokens
	tr.CacheHitTokens = u.CacheHitTokens
	tr.CacheMissTokens = u.CacheMissTokens
	tr.CacheHitRate = u.CacheHitRate
	tr.EstimatedCostUSD = EstimateCacheAdjustedCostUSD(u.InputTokens, u.OutputTokens, u.CacheHitTokens, u.CacheMissTokens)
	tr.DurationSeconds = time.Since(start).Seconds()
	return tr
}

// runRuntimeTrial executes Arm B (Multi-Repo Runtime Coordinator) under the
// EXACT SAME TotalModelCallBudget, MaxRounds, Gate pipeline, and Docker backend.
func runRuntimeTrial(ctx context.Context, cfg RunConfig, task TaskSpec, repeat int, seedDir string, topo multirepo.TopologyManifest, arm string) TrialResult {
	start := time.Now()
	granularity, _ := ArmGranularity(arm)
	tr := TrialResult{
		TaskID:       task.ID,
		TaskTitle:    task.Title,
		Arm:          arm,
		Repeat:       repeat,
		Granularity:  granularity,
		Speculation:  ArmSpeculation(arm),
		Invalidation: ArmInvalidation(arm),
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("eval-rt-%s-*", task.ID))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "baseline"))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	extWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "external"))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	if err := task.ApplyExternalChanges(extWS); err != nil {
		tr.Error = fmt.Sprintf("apply external changes: %v", err)
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}

	// Shared atomic call budget tracker across ALL nodes so Arm B NEVER exceeds TotalModelCallBudget!
	rawModel, err := cfg.ModelFactory()
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	collector := &UsageCollector{}

	// Kernel fair-share admission (spec.MaxTotalModelCalls) enforces the exact
	// TotalModelCallBudget across all nodes while reserving a fair per-node
	// floor so early/retrying nodes cannot starve downstream repositories.
	perRoundCalls := min(12, max(8, cfg.TotalModelCallBudget/2))

	var repos []runtime.RepoSource
	for _, id := range multirepo.AllRepos {
		rs := runtime.RepoSource{
			ID:  id,
			Dir: baseWS.Repos[id],
		}
		if task.IsExternal(id) {
			rs.Kind = workflow.KindExternal
			rs.TargetDir = extWS.Repos[id]
			rs.MigrationGuide = task.GoalPrompt
		} else {
			rs.Kind = workflow.KindAgentManaged
		}
		if id == multirepo.RepoOrder && task.OrderFrozenTestFile != "" {
			if fp, err := multirepo.FrozenTestPath(multirepo.RepoOrder, task.OrderFrozenTestFile); err == nil {
				rs.FrozenTests = map[string]string{
					"internal/order/zz_frozen_eval_acceptance_test.go": fp,
				}
			}
		}
		repos = append(repos, rs)
	}

	services := make(map[string]gate.ServiceRuntimeConfig, len(topo.Services))
	for k, v := range topo.Services {
		services[k] = gate.ServiceRuntimeConfig{
			MainPkg:   v.MainPkg,
			Args:      v.Args,
			Env:       v.Env,
			Port:      v.Port,
			ReadyHTTP: v.ReadyHTTP,
		}
	}
	var edges []gate.ContractEdgeConfig
	for _, e := range topo.ServiceEdges {
		edges = append(edges, gate.ContractEdgeConfig{
			From:     e.From,
			To:       e.To,
			Protocol: e.Protocol,
			Contract: e.Contract,
			ProbeDir: e.ProbeDir,
		})
	}

	spec := runtime.ChangeSetSpec{
		ID:                    fmt.Sprintf("eval-%s-r%d", task.ID, repeat),
		StateDir:              filepath.Join(tmpRoot, "state"),
		ReleaseVersion:        "v0.2.0",
		Concurrency:           cfg.Concurrency,
		MaxRoundsPerNode:      cfg.MaxRounds,
		MaxModelCallsPerRound: perRoundCalls,
		MaxToolCallsPerRound:  perRoundCalls * 4,
		MaxTotalModelCalls:    cfg.TotalModelCallBudget,
		FrozenFeedback:        gate.FrozenFeedbackNames,
		Repos:                 repos,
		Services:              services,
		ContractEdges:         edges,
		AutoRelease:           false,
		Granularity:           granularity,
		Speculation:           ArmSpeculation(arm),
		Invalidation:          ArmInvalidation(arm),
		Verification:          VerificationConfigForArm(arm, task.ID),
	}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:        cfg.Backend,
		GoCacheSeedDir: seedDir,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return collector.Wrap(rawModel), nil
		},
	})
	if err != nil {
		tr.Error = fmt.Sprintf("runtime.Open: %v", err)
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	defer func() { _ = coord.Close() }()

	tr.AgentUnits, tr.Units = summarizeUnits(coord.State())
	st, err := coord.Run(ctx)
	if err != nil {
		tr.Error = fmt.Sprintf("runtime.Run: %v", err)
	}
	tr.SpecStats = st.Speculation
	tr.InvalidationStats = st.Invalidation
	tr.Timeline = ComputeTimelineFromStateDir(spec.StateDir, st, coord.TimingStats())
	if cfg.Progress != nil {
		m := coord.Metrics()
		var parts []string
		for _, id := range st.TopoOrder {
			n := st.Nodes[id]
			nm := m[id]
			parts = append(parts, fmt.Sprintf("%s:%s(calls=%d,rounds=%d)", id, n.Status, nm.LLMCalls, nm.Rounds))
		}
		cfg.Progress(fmt.Sprintf("  runtime nodes: %s", strings.Join(parts, " | ")))
	}

	allOverlayVerified := true
	var failedNodes []string
	for _, id := range multirepo.AllRepos {
		n := st.Nodes[id]
		if n == nil || (n.Status != workflow.StatusVerified && n.Status != workflow.StatusReadyToMerge) {
			allOverlayVerified = false
			if n != nil {
				reason := n.FailReason
				if strings.HasPrefix(arm, "verify_") && reason == "" {
					reason = n.GapReason
				}
				failedNodes = append(failedNodes, fmt.Sprintf("%s=%s(%s)", id, n.Status, firstReason(reason)))
			}
		}
	}
	if m := coord.ActiveChangeSpec(); m != nil {
		tr.ApprovedSpec = m.Approved
	}
	tr.OverlayPassed = allOverlayVerified
	if !allOverlayVerified && tr.Error == "" && len(failedNodes) > 0 {
		tr.Error = strings.Join(failedNodes, "; ")
	}

	if allOverlayVerified {
		if relErr := coord.RunReleaseWithFeedback(ctx, runtime.ReleaseOptions{
			RollingOverride: &runtime.RollingOverrideApproval{
				ApprovedBy:   "eval-harness",
				Reason:       "coordinated breaking benchmark task",
				AllowedEdges: []string{"*"},
			},
		}, 1); relErr != nil {
			tr.Error = relErr.Error()
		} else {
			relState := coord.State()
			tr.GoWorkOffPassed = relState.Status == workflow.ChangeSetCompleted
			tr.IntegrationPassed = relState.ContractMatrix == nil || relState.ContractMatrix.Passed
		}
	}
	// Release-time verification can reopen a node or refer it to a reviewer.
	st = coord.State()
	for _, n := range st.Nodes {
		if n.Status == workflow.StatusNeedsAttention {
			tr.NeedsAttentionCount++
		}
	}
	for _, exMap := range st.FeedbackExposure {
		for _, cnt := range exMap {
			tr.FeedbackExposures += cnt
		}
	}
	tr.AllPassed = tr.OverlayPassed && tr.GoWorkOffPassed && (!task.RequireIntegration || tr.IntegrationPassed)

	// Independent fresh-seed held-out ChangeSpec post-evaluation on final
	// artifacts for V-H5 generalization-gap measurement across all verify_* arms.
	if strings.HasPrefix(arm, "verify_") {
		for _, metrics := range coord.Metrics() {
			tr.MaxNodeRounds = max(tr.MaxNodeRounds, metrics.Rounds)
		}
		if spPath, err := verification.TaskSpecPath(task.ID); err == nil {
			if manifest, err := changespec.LoadManifest(spPath); err == nil {
				finalState := coord.State()
				candDirs := make(map[string]string, len(multirepo.AllRepos))
				for _, id := range multirepo.AllRepos {
					n := finalState.Nodes[id]
					if n != nil && n.ActiveArtifactID != "" {
						dst := filepath.Join(tmpRoot, "postspec", id)
						if err := coord.CAS().RestoreToNewDir(ctx, n.ActiveArtifactID, dst); err == nil {
							candDirs[id] = dst
							continue
						}
					}
					tr.PostSpecFallback = append(tr.PostSpecFallback, id)
					if task.IsExternal(id) {
						candDirs[id] = extWS.Repos[id]
					} else {
						candDirs[id] = baseWS.Repos[id]
					}
				}
				csSvcs := make(map[string]changespec.ServiceConfig, len(topo.Services))
				for k, v := range topo.Services {
					csSvcs[k] = changespec.ServiceConfig{MainPkg: v.MainPkg, Args: v.Args, Env: v.Env, Port: v.Port, ReadyHTTP: v.ReadyHTTP}
				}
				if specRes, _, err := changespec.RunSpecModule(ctx, changespec.RunRequest{
					Backend:        cfg.Backend,
					Manifest:       manifest,
					Mode:           "judge",
					Seed:           0, // fresh independent random seed
					Samples:        8,
					BaselineRepos:  baseWS.Repos,
					CandidateRepos: candDirs,
					Services:       csSvcs,
					GoCacheSeedDir: seedDir,
				}); err == nil {
					tr.PostSpecClauses = specRes.Clauses
					tr.PostSpecSeed = specRes.Seed
					tr.PostSpecSamples = specRes.SamplesRun
					tr.PostSpecEvaluated = true
					tr.PostSpecPassed = specRes.Passed
					tr.PostSpecPassRate = specRes.PassRate()
					visPass := 0.0
					if tr.AllPassed {
						visPass = 1.0
					}
					tr.GeneralizationGap = visPass - tr.PostSpecPassRate
				} else {
					tr.PostSpecError = err.Error()
				}
			}
		}
	}

	u := collector.Snapshot()
	tr.LLMCalls = u.ModelCalls
	tr.InputTokens = u.InputTokens
	tr.OutputTokens = u.OutputTokens
	tr.TotalTokens = u.TotalTokens
	tr.CacheHitTokens = u.CacheHitTokens
	tr.CacheMissTokens = u.CacheMissTokens
	tr.CacheHitRate = u.CacheHitRate
	tr.EstimatedCostUSD = EstimateCacheAdjustedCostUSD(u.InputTokens, u.OutputTokens, u.CacheHitTokens, u.CacheMissTokens)
	tr.DurationSeconds = time.Since(start).Seconds()
	return tr
}

// summarizeUnits returns the number of agent sessions (work units) and the
// multi-repo units of a ChangeSet.
func summarizeUnits(st workflow.State) (int, map[string][]string) {
	seen := map[string]bool{}
	var units map[string][]string
	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if n == nil || n.Kind != workflow.KindAgentManaged {
			continue
		}
		uid := workflow.UnitOf(n)
		if !seen[uid] {
			seen[uid] = true
			if n.Unit != "" {
				if units == nil {
					units = map[string][]string{}
				}
				units[uid] = workflow.UnitMembers(st, uid)
			}
		}
	}
	return len(seen), units
}

func verifyAllManagedOverlay(ctx context.Context, backend execution.Executor, task TaskSpec, baseDirs, workDirs map[string]string, baselinePassed map[string][]gate.TestKey, seedDir string) (bool, string) {
	allOK := true
	var fb strings.Builder
	for _, id := range multirepo.AllRepos {
		if task.IsExternal(id) {
			continue
		}
		var frozen map[string]string
		if id == multirepo.RepoOrder && task.OrderFrozenTestFile != "" {
			if fp, err := multirepo.FrozenTestPath(multirepo.RepoOrder, task.OrderFrozenTestFile); err == nil {
				frozen = map[string]string{"internal/order/zz_frozen_eval_acceptance_test.go": fp}
			}
		}
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:        backend,
			TargetRepoID:   id,
			BaselineDir:    baseDirs[id],
			CandidateDir:   workDirs[id],
			UpstreamDirs:   otherRepos(workDirs, id),
			FrozenTests:    frozen,
			FrozenFeedback: gate.FrozenFeedbackNames,
			BaselinePassed: baselinePassed[id],
			GoCacheSeedDir: seedDir,
		}, nil)
		if err != nil {
			allOK = false
			fmt.Fprintf(&fb, "[%s] verification error: %v\n", id, err)
			continue
		}
		if !rep.Passed {
			allOK = false
			fmt.Fprintf(&fb, "[%s]\n%s\n", id, rep.Feedback)
		}
	}
	return allOK, fb.String()
}

func evaluateDeterministicReleaseAndContracts(ctx context.Context, backend execution.Executor, task TaskSpec, baseDirs, workDirs map[string]string, baselinePassed map[string][]gate.TestKey, seedDir string, topo multirepo.TopologyManifest) (goWorkOffOK bool, integOK bool) {
	relTmp, err := os.MkdirTemp("", "eval-rel-*")
	if err != nil {
		return false, false
	}
	defer func() { _ = os.RemoveAll(relTmp) }()

	modCacheDir := filepath.Join(relTmp, "gomodcache")
	_ = os.MkdirAll(modCacheDir, 0o755)
	for _, id := range multirepo.AllRepos {
		_, _ = gate.PublishModuleToCache(modCacheDir, baseDirs[id], "v0.1.0")
	}

	dag, err := graph.BuildDAG(task.RepoSpecs(&multirepo.Workspace{Repos: workDirs}))
	if err != nil {
		return false, false
	}

	published := make(map[string]gate.PublishedModule)
	relDirs := make(map[string]string, len(multirepo.AllRepos))
	goWorkOffOK = true

	for _, id := range dag.TopoOrder {
		dst := filepath.Join(relTmp, "repos", id)
		if err := copyEvalTree(workDirs[id], dst); err != nil {
			return false, false
		}
		var toBump []gate.PublishedModule
		for _, depID := range dag.Nodes[id].CompileDeps {
			if pm, ok := published[depID]; ok {
				toBump = append(toBump, pm)
			}
		}
		if len(toBump) > 0 {
			if err := gate.BumpGoModRequires(dst, toBump); err != nil {
				return false, false
			}
		}
		if !task.IsExternal(id) {
			var frozen map[string]string
			if id == multirepo.RepoOrder && task.OrderFrozenTestFile != "" {
				if fp, err := multirepo.FrozenTestPath(multirepo.RepoOrder, task.OrderFrozenTestFile); err == nil {
					frozen = map[string]string{"internal/order/zz_frozen_eval_acceptance_test.go": fp}
				}
			}
			rep, err := gate.RunPipeline(ctx, gate.Input{
				Backend:               backend,
				TargetRepoID:          id,
				BaselineDir:           baseDirs[id],
				CandidateDir:          dst,
				FrozenTests:           frozen,
				FrozenFeedback:        gate.FrozenFeedbackNames,
				BaselinePassed:        baselinePassed[id],
				DisableGoWork:         true,
				ReadOnlyGoModCacheDir: modCacheDir,
				GoCacheSeedDir:        seedDir,
			}, nil)
			if err != nil || !rep.Passed {
				goWorkOffOK = false
			}
		}
		ver := "v0.2.0"
		if v, ok := task.ReleaseVersions[id]; ok && v != "" {
			ver = v
		}
		pm, err := gate.PublishModuleToCache(modCacheDir, dst, ver)
		if err != nil {
			goWorkOffOK = false
			continue
		}
		published[id] = pm
		relDirs[id] = dst
	}

	// Generic topology-driven cross-service contract verification.
	integOK = true
	if task.RequireIntegration && len(topo.ServiceEdges) > 0 {
		for _, e := range topo.ServiceEdges {
			if e.ProbeDir == "" {
				continue
			}
			cSvc := topo.Services[e.From]
			sSvc := topo.Services[e.To]
			res := gate.RunContractProbe(ctx, gate.ContractRunSpec{
				Backend: backend,
				Name:    fmt.Sprintf("eval_%s->%s", e.From, e.To),
				Edge: gate.ContractEdgeConfig{
					From: e.From, To: e.To, Protocol: e.Protocol, Contract: e.Contract, ProbeDir: e.ProbeDir,
				},
				CallerService:   gate.ServiceRuntimeConfig{MainPkg: cSvc.MainPkg, Args: cSvc.Args, Env: cSvc.Env, Port: cSvc.Port},
				CalleeService:   gate.ServiceRuntimeConfig{MainPkg: sSvc.MainPkg, Args: sSvc.Args, Env: sSvc.Env, Port: sSvc.Port},
				CallerDir:       relDirs[e.From],
				CalleeDir:       relDirs[e.To],
				CallerUpstreams: otherRepos(relDirs, e.From, e.To),
				CalleeUpstreams: otherRepos(relDirs, e.To, e.From),
				GoCacheSeedDir:  seedDir,
			})
			if !res.Passed {
				integOK = false
			}
		}
	}
	return goWorkOffOK, integOK
}

type callCappedModel struct {
	mu       sync.Mutex
	inner    agent.Model
	calls    int
	maxCalls int
}

func (c *callCappedModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	c.mu.Lock()
	if c.calls >= c.maxCalls {
		c.mu.Unlock()
		return agent.Reply{}, fmt.Errorf("%w: total benchmark model call budget (%d) exhausted", agent.ErrModelBudget, c.maxCalls)
	}
	c.calls++
	c.mu.Unlock()
	return c.inner.Complete(ctx, messages, tools)
}

func computeArmAggregate(arm string, trials []TrialResult) ArmAggregate {
	agg := ArmAggregate{Arm: arm}
	var sumCalls int
	var sumTokens int64
	var sumHitRate float64
	var sumCost float64
	var sumDur float64
	for _, t := range trials {
		if t.Arm != arm {
			continue
		}
		agg.Trials++
		if t.OverlayPassed {
			agg.OverlayPasses++
		}
		if t.GoWorkOffPassed {
			agg.GoWorkOffPasses++
		}
		if t.IntegrationPassed {
			agg.IntegrationPasses++
		}
		if t.AllPassed {
			agg.AllPasses++
		}
		sumCalls += t.LLMCalls
		sumTokens += t.TotalTokens
		sumHitRate += t.CacheHitRate
		sumCost += t.EstimatedCostUSD
		sumDur += t.DurationSeconds
	}
	if agg.Trials > 0 {
		n := float64(agg.Trials)
		agg.AllPassRate = float64(agg.AllPasses) / n
		agg.AllPassCILow, agg.AllPassCIHigh = wilsonCI95(agg.AllPasses, agg.Trials)
		agg.AvgLLMCalls = float64(sumCalls) / n
		agg.AvgTotalTokens = float64(sumTokens) / n
		agg.AvgCacheHitRate = sumHitRate / n
		agg.AvgEstimatedCostUSD = sumCost / n
		agg.AvgDurationSeconds = sumDur / n
	}
	return agg
}

func isInfraError(errStr string) bool {
	lower := strings.ToLower(errStr)
	return strings.Contains(lower, "docker create") ||
		strings.Contains(lower, "signal: killed") ||
		strings.Contains(lower, "context deadline exceeded") ||
		strings.Contains(lower, "model transport failed") ||
		strings.Contains(lower, "connection reset") ||
		strings.Contains(lower, "eof")
}

// wilsonCI95 computes the Wilson score 95% confidence interval for a binomial proportion.
func wilsonCI95(successes, total int) (low, high float64) {
	if total <= 0 {
		return 0, 0
	}
	z := 1.959964
	p := float64(successes) / float64(total)
	n := float64(total)
	denom := 1 + z*z/n
	center := (p + z*z/(2*n)) / denom
	half := (z * math.Sqrt((p*(1-p)+z*z/(4*n))/n)) / denom
	return math.Max(0, center-half), math.Min(1, center+half)
}

// FormatMarkdownReport renders a reproducible Markdown evaluation report.
func FormatMarkdownReport(rep BenchmarkReport) string {
	var b strings.Builder
	b.WriteString("# Multi-Repo Change Runtime Evaluation Report\n\n")
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`", rep.BackendKind)
	if rep.BackendImage != "" {
		fmt.Fprintf(&b, " (`%s`)", rep.BackendImage)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "- Protocol: **Equal total call budget (%d calls/trial)**, **equal max rounds (%d)** (per-round cap: baseline=%d, runtime per-node=%d), **equal redacted Gate feedback**, **symmetric infra retry (max 1)**, and **identical deterministic predictive Release (`bump + GOWORK=off + black-box contract`) applied to both arms**.\n",
		rep.TotalModelCallBudget, rep.MaxRounds, rep.BaselinePerRoundCap, rep.RuntimePerNodeRoundCap)
	fmt.Fprintf(&b, "- Cost model: DeepSeek cache-adjusted USD (cache-hit input $%.3f/1M, cache-miss input $%.3f/1M, output $%.3f/1M).\n",
		PriceInputCacheHitPer1M, PriceInputCacheMissPer1M, PriceOutputPer1M)
	fmt.Fprintf(&b, "- Matrix: %d tasks × %d repeat(s) per arm\n\n", rep.TaskCount, rep.Repeats)

	b.WriteString("## Summary by Arm (95% Wilson CI)\n\n")
	b.WriteString("| Arm | Trials | Overlay Pass | GOWORK=off Pass | Contract Pass | End-to-End Pass (95% CI) | Avg Calls | Avg Tokens | Avg Cache Hit | Avg Cost (USD) | Avg Latency |\n")
	b.WriteString("|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|\n")
	arms := make([]string, 0, len(rep.Summary))
	for k := range rep.Summary {
		arms = append(arms, k)
	}
	slices.Sort(arms)
	for _, arm := range arms {
		s := rep.Summary[arm]
		fmt.Fprintf(&b, "| `%s` | %d | %d/%d | %d/%d | %d/%d | **%d/%d (%.1f%%, [%.1f%%, %.1f%%])** | %.1f | %.0f | %.1f%% | $%.4f | %.1fs |\n",
			s.Arm, s.Trials,
			s.OverlayPasses, s.Trials,
			s.GoWorkOffPasses, s.Trials,
			s.IntegrationPasses, s.Trials,
			s.AllPasses, s.Trials, s.AllPassRate*100, s.AllPassCILow*100, s.AllPassCIHigh*100,
			s.AvgLLMCalls, s.AvgTotalTokens, s.AvgCacheHitRate*100, s.AvgEstimatedCostUSD, s.AvgDurationSeconds)
	}

	b.WriteString("\n## Per-Trial Results\n\n")
	b.WriteString("| Task | Rep | Arm | Units | Spec (pub/start/ok/miss) | Inval (none/api/beh/unk, cut, ev+/ev-) | Overlay | GOWORK=off | Contract | All | Calls | Tokens | Cache Hit | Cost | Duration | Error |\n")
	b.WriteString("|---|---:|---|---:|---|---|---|---|---|---|---:|---:|---:|---:|---:|---|\n")
	for _, t := range rep.Trials {
		errCell := strings.ReplaceAll(strings.TrimSpace(t.Error), "\n", " ")
		if len(errCell) > 80 {
			errCell = errCell[:80] + "..."
		}
		units := "-"
		if t.AgentUnits > 0 {
			units = fmt.Sprint(t.AgentUnits)
		}
		spec := "-"
		if ss := t.SpecStats; ss != nil {
			spec = fmt.Sprintf("%d/%d/%d/%d", ss.InterfacesPublished, ss.SpeculativeStarts, ss.Confirmed, ss.Mismatched)
		}
		inval := "-"
		if is := t.InvalidationStats; is != nil {
			inval = fmt.Sprintf("%d/%d/%d/%d, %d, %d/%d", is.GradeNone, is.GradeAPI, is.GradeBehavior, is.GradeUnknown, is.EarlyCutoffs, is.EvidenceCovered, is.EvidenceMissing)
		}
		fmt.Fprintf(&b, "| `%s` | %d | `%s` | %s | %s | %s | %v | %v | %v | %v | %d | %d | %.0f%% | $%.4f | %.1fs | %s |\n",
			t.TaskID, t.Repeat, t.Arm, units, spec, inval, t.OverlayPassed, t.GoWorkOffPassed, t.IntegrationPassed, t.AllPassed,
			t.LLMCalls, t.TotalTokens, t.CacheHitRate*100, t.EstimatedCostUSD, t.DurationSeconds, errCell)
	}
	return b.String()
}

// WriteReport writes both JSON and Markdown artifacts to outDir.
func WriteReport(outDir string, rep BenchmarkReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "eval_report.json")
	mdPath = filepath.Join(outDir, "eval_report.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatMarkdownReport(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}

func sanitizeEvalHistory(in []agent.Message) []agent.Message {
	msgs := make([]agent.Message, len(in))
	for i, m := range in {
		m.ToolCalls = slices.Clone(m.ToolCalls)
		msgs[i] = m
	}
	for len(msgs) > 0 {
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

func firstReason(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 80 {
		s = s[:80] + "..."
	}
	return s
}

func otherRepos(all map[string]string, exclude ...string) map[string]string {
	out := make(map[string]string, len(all))
	for k, v := range all {
		if !slices.Contains(exclude, k) {
			out[k] = v
		}
	}
	return out
}

func copyEvalTree(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, p)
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
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, raw, info.Mode().Perm())
	})
}
