package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// ScalingConfig configures the cascading heterogeneous N-repository scaling experiment.
type ScalingConfig struct {
	UnitContext   int
	Backend       execution.Executor
	ModelFactory  func() (agent.Model, error)
	RepoCounts    []int // e.g. [4, 8, 12]
	Arms          []string
	Repeats       int // repeats per (N, arm); defaults to 3
	Concurrency   int
	TimeoutPerRun time.Duration
	OutDir        string // optional: enables incremental per-trial JSON checkpoint & resume
	Progress      func(msg string)
}

// ScalingPoint captures one (N, arm, repeat) trial in the cascading scaling curve.
type ScalingPoint struct {
	RepoCount         int                         `json:"repo_count"`
	ManagedRepos      int                         `json:"managed_repos"`
	Topology          string                      `json:"topology"`
	Arm               string                      `json:"arm"`
	Repeat            int                         `json:"repeat"`
	CallBudget        int                         `json:"call_budget"`
	ReposPassed       int                         `json:"repos_passed"`
	OverlayPassed     bool                        `json:"overlay_passed"`
	GoWorkOffPassed   bool                        `json:"gowork_off_passed"`
	AllPassed         bool                        `json:"all_passed"`
	LLMCalls          int                         `json:"llm_calls"`
	InputTokens       int64                       `json:"input_tokens"`
	OutputTokens      int64                       `json:"output_tokens"`
	TotalTokens       int64                       `json:"total_tokens"`
	CacheHitTokens    int64                       `json:"cache_hit_tokens"`
	CacheMissTokens   int64                       `json:"cache_miss_tokens"`
	CacheHitRate      float64                     `json:"cache_hit_rate"`
	EstimatedCostUSD  float64                     `json:"estimated_cost_usd"`
	InfraRetries      int                         `json:"infra_retries,omitempty"`
	DurationSeconds   float64                     `json:"duration_seconds"`
	Error             string                      `json:"error,omitempty"`
	Granularity       string                      `json:"granularity,omitempty"`
	AgentUnits        int                         `json:"agent_units,omitempty"`
	Units             map[string][]string         `json:"units,omitempty"`
	Speculation       string                      `json:"speculation,omitempty"`
	SpecStats         *workflow.SpeculationStats  `json:"spec_stats,omitempty"`
	Invalidation      string                      `json:"invalidation,omitempty"`
	InvalidationStats *workflow.InvalidationStats `json:"invalidation_stats,omitempty"`
	Timeline          *TimelineMetrics            `json:"timeline,omitempty"`
}

// ScalingCellSummary aggregates repeated trials for one (N, arm) cell with mean & std.
type ScalingCellSummary struct {
	RepoCount        int     `json:"repo_count"`
	ManagedRepos     int     `json:"managed_repos"`
	Arm              string  `json:"arm"`
	Trials           int     `json:"trials"`
	Passes           int     `json:"passes"`
	PassRate         float64 `json:"pass_rate"`
	MeanCalls        float64 `json:"mean_calls"`
	StdCalls         float64 `json:"std_calls"`
	MeanTotalTokens  float64 `json:"mean_total_tokens"`
	MeanCacheHitRate float64 `json:"mean_cache_hit_rate"`
	MeanCostUSD      float64 `json:"mean_cost_usd"`
	StdCostUSD       float64 `json:"std_cost_usd"`
	MeanDurationSec  float64 `json:"mean_duration_sec"`
	StdDurationSec   float64 `json:"std_duration_sec"`
}

// ScalingReport holds all trials and per-cell aggregates of the cascading scaling benchmark.
type ScalingReport struct {
	UnitContext  int                  `json:"unit_context,omitempty"`
	GeneratedAt  time.Time            `json:"generated_at"`
	BackendKind  string               `json:"backend_kind"`
	BackendImage string               `json:"backend_image,omitempty"`
	Topology     string               `json:"topology"`
	Repeats      int                  `json:"repeats"`
	Concurrency  int                  `json:"concurrency"`
	Points       []ScalingPoint       `json:"points"`
	Summary      []ScalingCellSummary `json:"summary"`
}

type scalingRepoMeta struct {
	ID         string
	ModulePath string
	Deps       []string // direct compile deps
	Layer      int      // 0=core-idl, 1=shared-sdk, 2=domain-libs, 3=leaf-services
}

// scalingTopologySpec returns a 4-layer cascading heterogeneous DAG for N >= 4 repos:
//   - Layer 0 (External): core-idl
//   - Layer 1 (AgentManaged): shared-sdk -> [core-idl]
//   - Layer 2 (AgentManaged): domain-ledger -> [core-idl, shared-sdk], and (when N >= 6) domain-inventory -> [core-idl, shared-sdk]
//   - Layer 3 (AgentManaged): leaf heterogeneous services (checkout/fulfillment/billing/notify/analytics archetypes)
//     depending on domain-ledger and/or domain-inventory + shared-sdk + core-idl.
func scalingTopologySpec(n int) []scalingRepoMeta {
	if n < 2 {
		n = 2
	}
	var out []scalingRepoMeta
	out = append(out, scalingRepoMeta{
		ID:         "core-idl",
		ModulePath: "example.com/scale/core-idl",
		Layer:      0,
	})
	if n == 2 {
		out = append(out, scalingRepoMeta{
			ID:         "shared-sdk",
			ModulePath: "example.com/scale/shared-sdk",
			Deps:       []string{"core-idl"},
			Layer:      1,
		})
		return out
	}
	out = append(out, scalingRepoMeta{
		ID:         "shared-sdk",
		ModulePath: "example.com/scale/shared-sdk",
		Deps:       []string{"core-idl"},
		Layer:      1,
	})
	if n >= 4 {
		out = append(out, scalingRepoMeta{
			ID:         "domain-ledger",
			ModulePath: "example.com/scale/domain-ledger",
			Deps:       []string{"core-idl", "shared-sdk"},
			Layer:      2,
		})
	}
	hasInventory := n >= 6
	if hasInventory {
		out = append(out, scalingRepoMeta{
			ID:         "domain-inventory",
			ModulePath: "example.com/scale/domain-inventory",
			Deps:       []string{"core-idl", "shared-sdk"},
			Layer:      2,
		})
	}
	leafIdx := 1
	for len(out) < n {
		id := fmt.Sprintf("svc-%02d", leafIdx)
		deps := []string{"core-idl", "shared-sdk"}
		if n >= 4 {
			if hasInventory && leafIdx%3 == 0 {
				deps = append(deps, "domain-ledger", "domain-inventory")
			} else if hasInventory && leafIdx%2 == 0 {
				deps = append(deps, "domain-inventory")
			} else {
				deps = append(deps, "domain-ledger")
			}
		}
		out = append(out, scalingRepoMeta{
			ID:         id,
			ModulePath: "example.com/scale/" + id,
			Deps:       deps,
			Layer:      3,
		})
		leafIdx++
	}
	return out
}

func transitiveDepsMap(topo []scalingRepoMeta) map[string][]string {
	direct := make(map[string][]string, len(topo))
	for _, r := range topo {
		direct[r.ID] = r.Deps
	}
	res := make(map[string][]string, len(topo))
	for _, r := range topo {
		seen := map[string]bool{}
		var dfs func(id string)
		dfs = func(id string) {
			for _, d := range direct[id] {
				if !seen[d] {
					seen[d] = true
					dfs(d)
				}
			}
		}
		dfs(r.ID)
		var list []string
		for _, cand := range topo {
			if seen[cand.ID] {
				list = append(list, cand.ID)
			}
		}
		res[r.ID] = list
	}
	return res
}

// RunScalingBenchmark generates cascading multi-layer heterogeneous Go
// workspaces (core-idl -> shared-sdk -> domain libs -> heterogeneous leaf
// services) and compares ArmBaseline vs ArmRuntime across repeated trials with
// equal call budget = 10*(N-1), equal Gate feedback, equal predictive
// GOWORK=off release verification, symmetric infra retries, and cache-adjusted
// USD cost reporting.
func RunScalingBenchmark(ctx context.Context, cfg ScalingConfig) (ScalingReport, error) {
	if cfg.Backend == nil || cfg.ModelFactory == nil {
		return ScalingReport{}, errors.New("backend and ModelFactory are required")
	}
	counts := cfg.RepoCounts
	if len(counts) == 0 {
		counts = []int{4, 8, 12}
	}
	arms := cfg.Arms
	if len(arms) == 0 {
		arms = []string{ArmBaseline, ArmRuntime}
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 3
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 3
	}
	if cfg.TimeoutPerRun <= 0 {
		cfg.TimeoutPerRun = 12 * time.Minute
	}

	// Pre-warm ONE shared trusted read-only GoCacheSeedDir from a 4-repo cascading baseline.
	seedRoot, err := os.MkdirTemp("", "harness-scale-seed-*")
	if err != nil {
		return ScalingReport{}, err
	}
	defer func() { _ = os.RemoveAll(seedRoot) }()
	seedDir := filepath.Join(seedRoot, "gocache-seed")
	baseWarm, _, warmTopo, err := materializeScalingWorkspace(filepath.Join(seedRoot, "warm"), 4)
	if err != nil {
		return ScalingReport{}, err
	}
	if cfg.Progress != nil {
		cfg.Progress("Pre-warming GoCacheSeedDir for cascading scaling benchmark...")
	}
	warmTarget := warmTopo[len(warmTopo)-1].ID
	warmUpstreams := map[string]string{}
	for _, r := range warmTopo[:len(warmTopo)-1] {
		warmUpstreams[r.ID] = baseWarm[r.ID]
	}
	if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
		TargetRepoID: warmTarget,
		TargetDir:    baseWarm[warmTarget],
		UpstreamDirs: warmUpstreams,
	}, seedDir, ""); err != nil {
		return ScalingReport{}, fmt.Errorf("warm scaling gocache: %w", err)
	}

	rep := ScalingReport{
		UnitContext:  cfg.UnitContext,
		GeneratedAt:  time.Now().UTC(),
		BackendKind:  cfg.Backend.Info().Kind,
		BackendImage: cfg.Backend.Info().Image,
		Topology:     "cascading_4layer_heterogeneous",
		Repeats:      cfg.Repeats,
		Concurrency:  cfg.Concurrency,
	}

	type scaleKey struct {
		n      int
		repeat int
		arm    string
	}
	completed := map[scaleKey]bool{}
	if cfg.OutDir != "" {
		if raw, err := os.ReadFile(filepath.Join(cfg.OutDir, "scaling_report.json")); err == nil {
			var prev ScalingReport
			if json.Unmarshal(raw, &prev) == nil && len(prev.Points) > 0 {
				if prev.UnitContext != cfg.UnitContext {
					return ScalingReport{}, fmt.Errorf("scaling context limit differs from saved report; use a new output directory")
				}
				rep.Points = prev.Points
				for _, p := range prev.Points {
					completed[scaleKey{n: p.RepoCount, repeat: p.Repeat, arm: p.Arm}] = true
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("Resumed %d scaling point(s) from %s", len(prev.Points), cfg.OutDir))
				}
			}
		}
	}

	for _, n := range counts {
		if n < 2 {
			continue
		}
		budgetCalls := 10 * (n - 1)
		for repeat := 1; repeat <= cfg.Repeats; repeat++ {
			for _, arm := range arms {
				if completed[scaleKey{n: n, repeat: repeat, arm: arm}] {
					continue
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[N=%d r%d/%d budget=%d] starting arm=%s", n, repeat, cfg.Repeats, budgetCalls, arm))
				}
				var pt ScalingPoint
				const maxInfraRetries = 2
				for infraAttempt := 0; infraAttempt <= maxInfraRetries; infraAttempt++ {
					runCtx, cancel := context.WithTimeout(ctx, cfg.TimeoutPerRun)
					switch arm {
					case ArmBaseline:
						pt = runScalingBaseline(runCtx, cfg, n, repeat, budgetCalls, seedDir)
					case ArmRuntime, ArmRuntimeSingle, ArmRuntimeAdaptive, ArmRuntimeSpec, ArmRuntimeAdaptiveSpec, ArmRuntimeSpecGraded:
						pt = runScalingRuntime(runCtx, cfg, n, repeat, budgetCalls, seedDir, arm)
					default:
						cancel()
						return ScalingReport{}, fmt.Errorf("unknown arm %q", arm)
					}
					cancel()
					pt.InfraRetries = infraAttempt
					if pt.AllPassed || !isInfraError(pt.Error) || infraAttempt == maxInfraRetries || ctx.Err() != nil {
						break
					}
					if cfg.Progress != nil {
						cfg.Progress(fmt.Sprintf("[N=%d r%d] arm=%s transient infra error (%s) — symmetric retry %d/%d",
							n, repeat, arm, firstReason(pt.Error), infraAttempt+1, maxInfraRetries))
					}
					time.Sleep(time.Duration(infraAttempt+1) * 2 * time.Second)
				}
				rep.Points = append(rep.Points, pt)
				completed[scaleKey{n: n, repeat: repeat, arm: arm}] = true
				if cfg.OutDir != "" {
					rep.Summary = aggregateScalingCells(rep.Points)
					if _, _, err := WriteScalingReport(cfg.OutDir, rep); err != nil {
						return rep, err
					}
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[N=%d r%d] arm=%s passed=%d/%d all=%v calls=%d tokens=%d cacheHit=%.0f%% cost=$%.4f dur=%.1fs err=%s",
						n, repeat, arm, pt.ReposPassed, pt.ManagedRepos, pt.AllPassed, pt.LLMCalls, pt.TotalTokens,
						pt.CacheHitRate*100, pt.EstimatedCostUSD, pt.DurationSeconds, pt.Error))
				}
			}
		}
	}
	rep.Summary = aggregateScalingCells(rep.Points)
	return rep, nil
}

func runScalingBaseline(ctx context.Context, cfg ScalingConfig, n, repeat, callBudget int, seedDir string) ScalingPoint {
	start := time.Now()
	pt := ScalingPoint{
		RepoCount:    n,
		ManagedRepos: n - 1,
		Topology:     "cascading_4layer_heterogeneous",
		Arm:          ArmBaseline,
		Repeat:       repeat,
		CallBudget:   callBudget,
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("scale-base-n%d-r%d-*", n, repeat))
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, _, topo, err := materializeScalingWorkspace(filepath.Join(tmpRoot, "baseline"), n)
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	workRoot := filepath.Join(tmpRoot, "work")
	workDirs, coreV2Dir, _, err := materializeScalingWorkspace(workRoot, n)
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	if err := copyEvalTree(coreV2Dir, workDirs["core-idl"]); err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}

	tDeps := transitiveDepsMap(topo)
	goWorkPath := filepath.Join(tmpRoot, "baseline.work")
	var workList []string
	if cfg.Backend.Info().Kind == execution.KindDocker {
		baseName := filepath.Base(workRoot)
		for _, r := range topo {
			workList = append(workList, "/workspace/"+baseName+"/"+r.ID)
		}
	} else {
		for _, r := range topo {
			workList = append(workList, workDirs[r.ID])
		}
	}
	if err := multirepo.WriteGoWork(goWorkPath, workList); err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}

	managed := topo[1:]
	basePassed := make(map[string][]gate.TestKey, len(managed))
	for _, r := range managed {
		ups := make(map[string]string, len(tDeps[r.ID]))
		for _, dep := range tDeps[r.ID] {
			ups[dep] = baseDirs[dep]
		}
		keys, err := gate.CaptureBaselinePassedTests(ctx, cfg.Backend, gate.OverlaySpec{
			TargetRepoID: r.ID,
			TargetDir:    baseDirs[r.ID],
			UpstreamDirs: ups,
		}, gate.OverlayOptions{AcceptanceMode: true, GoCacheSeedDir: seedDir})
		if err != nil {
			pt.Error = fmt.Sprintf("baseline %s: %v", r.ID, err)
			pt.DurationSeconds = time.Since(start).Seconds()
			return pt
		}
		basePassed[r.ID] = keys
	}

	localCache := filepath.Join(tmpRoot, "local-cache")
	_ = os.MkdirAll(localCache, 0o755)
	repoExec, err := repotools.New(repotools.Config{
		Workspace: workRoot,
		GoCheck: &repotools.GoCheckConfig{
			Backend:        cfg.Backend,
			GoWorkFile:     goWorkPath,
			GoCacheSeedDir: seedDir,
			CacheDir:       localCache,
		},
	})
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}

	rawModel, err := cfg.ModelFactory()
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	collector := &UsageCollector{}
	tracked := collector.Wrap(rawModel)

	var topoLines []string
	for _, r := range managed {
		topoLines = append(topoLines, fmt.Sprintf("- %s (depends on: %s)", r.ID, strings.Join(r.Deps, ", ")))
	}
	goal := fmt.Sprintf(`Upstream core-idl made a breaking upgrade:
- Replaced types.RequestContext with types.TenantContext{TenantID, TraceID, Caller} (with TenantContext.Validate() requiring non-empty TenantID).
- Changed types.NewError(code, msg) to types.NewError(code, msg, retryable bool) (use retryable=false for validation/auth errors).

Update ALL %d managed repositories in cascading dependency order so every repository compiles and passes all tests:
%s

Rules:
- Do NOT edit core-idl.
- Do NOT create go.work files inside any repository directory.
- Preserve existing exported semantics while migrating RequestContext -> TenantContext across shared-sdk, domain libraries, and all leaf services.`, len(managed), strings.Join(topoLines, "\n"))

	history := []agent.Message{
		{Role: agent.RoleSystem, Content: "You are a senior Go platform engineer performing a cascading multi-repository migration across an IDL, shared SDK, domain libraries, and heterogeneous microservices."},
		{Role: agent.RoleUser, Content: goal},
	}

	remaining := callBudget
	maxRounds := 3
	perRound := max(14, callBudget/2)
	for round := 1; round <= maxRounds && remaining > 0; round++ {
		capCalls := min(remaining, perRound)
		if round == maxRounds {
			capCalls = remaining
		}
		loop := agent.Loop{
			ModelName: ArmBaseline,
			Model:     tracked,
			Executor:  repoExec,
			Tools:     repoExec.Specs(),
			Limits:    agent.Limits{MaxModelCalls: capCalls, MaxToolCalls: capCalls * 4},
		}
		res, runErr := loop.Run(ctx, history)
		remaining -= res.ModelCalls
		if runErr != nil {
			pt.Error = fmt.Sprintf("baseline round %d: %v", round, runErr)
			break
		}
		passedCount, fb := verifyScalingOverlay(ctx, cfg.Backend, managed, tDeps, baseDirs, workDirs, basePassed, seedDir)
		pt.ReposPassed = passedCount
		if passedCount == len(managed) {
			pt.OverlayPassed = true
			break
		}
		history = append(sanitizeEvalHistory(res.Messages), agent.Message{
			Role:    agent.RoleUser,
			Content: fmt.Sprintf("Independent verification after round %d: %d/%d repositories passed.\n%s\nFix all remaining repositories.", round, passedCount, len(managed), fb),
		})
	}

	if pt.OverlayPassed {
		pt.GoWorkOffPassed = verifyScalingGoWorkOff(ctx, cfg.Backend, topo, baseDirs, workDirs, basePassed, seedDir)
	}
	pt.AllPassed = pt.OverlayPassed && pt.GoWorkOffPassed
	fillScalingUsage(&pt, collector.Snapshot(), start)
	return pt
}

func runScalingRuntime(ctx context.Context, cfg ScalingConfig, n, repeat, callBudget int, seedDir, arm string) ScalingPoint {
	start := time.Now()
	granularity, _ := ArmGranularity(arm)
	pt := ScalingPoint{
		RepoCount:    n,
		ManagedRepos: n - 1,
		Topology:     "cascading_4layer_heterogeneous",
		Arm:          arm,
		Repeat:       repeat,
		CallBudget:   callBudget,
		Granularity:  granularity,
		Speculation:  ArmSpeculation(arm),
		Invalidation: ArmInvalidation(arm),
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("scale-rt-n%d-r%d-*", n, repeat))
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, coreV2Dir, topo, err := materializeScalingWorkspace(filepath.Join(tmpRoot, "baseline"), n)
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}

	rawModel, err := cfg.ModelFactory()
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	collector := &UsageCollector{}

	repos := make([]runtime.RepoSource, 0, len(topo))
	repos = append(repos, runtime.RepoSource{
		ID:             "core-idl",
		Kind:           workflow.KindExternal,
		Dir:            baseDirs["core-idl"],
		TargetDir:      coreV2Dir,
		TargetVersion:  "v1.1.0",
		MigrationGuide: "types.RequestContext was replaced by types.TenantContext{TenantID, TraceID, Caller} (TenantID required via Validate()); types.NewError(code, msg, retryable) now requires a retryable bool (use false for validation/auth errors).",
	})
	for _, r := range topo[1:] {
		repos = append(repos, runtime.RepoSource{
			ID:            r.ID,
			Kind:          workflow.KindAgentManaged,
			Dir:           baseDirs[r.ID],
			TargetVersion: "v1.1.0",
		})
	}

	spec := runtime.ChangeSetSpec{
		UnitContextTokens: cfg.UnitContext, ContextWindowTokens: cfg.UnitContext,
		ID:                    fmt.Sprintf("scale-n%d-r%d", n, repeat),
		StateDir:              filepath.Join(tmpRoot, "state"),
		ReleaseVersion:        "v1.1.0",
		Concurrency:           cfg.Concurrency,
		MaxRoundsPerNode:      3,
		MaxModelCallsPerRound: 10,
		MaxToolCallsPerRound:  40,
		MaxTotalModelCalls:    callBudget,
		Granularity:           granularity,
		Speculation:           ArmSpeculation(arm),
		Invalidation:          ArmInvalidation(arm),
		Repos:                 repos,
	}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:        cfg.Backend,
		GoCacheSeedDir: seedDir,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return collector.Wrap(rawModel), nil
		},
	})
	if err != nil {
		pt.Error = fmt.Sprintf("runtime.Open: %v", err)
		fillScalingUsage(&pt, collector.Snapshot(), start)
		return pt
	}
	defer func() { _ = coord.Close() }()

	pt.AgentUnits, pt.Units = summarizeUnits(coord.State())
	st, err := coord.Run(ctx)
	if err != nil {
		pt.Error = fmt.Sprintf("runtime.Run: %v", err)
	}
	pt.SpecStats = st.Speculation
	pt.InvalidationStats = st.Invalidation
	pt.Timeline = ComputeTimelineFromStateDir(spec.StateDir, st, coord.TimingStats())
	passed := 0
	for _, r := range topo[1:] {
		if node := st.Nodes[r.ID]; node != nil && (node.Status == workflow.StatusVerified || node.Status == workflow.StatusReadyToMerge) {
			passed++
		}
	}
	if passed < len(topo)-1 && pt.Error == "" {
		for _, id := range st.TopoOrder {
			if n := st.Nodes[id]; n != nil && n.FailReason != "" {
				pt.Error = id + ": " + firstReason(n.FailReason)
				break
			}
		}
	}
	pt.ReposPassed = passed
	pt.OverlayPassed = passed == len(topo)-1
	if pt.OverlayPassed {
		if relErr := coord.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); relErr != nil {
			pt.Error = relErr.Error()
		} else {
			pt.GoWorkOffPassed = coord.State().Status == workflow.ChangeSetCompleted
		}
	}
	pt.AllPassed = pt.OverlayPassed && pt.GoWorkOffPassed
	fillScalingUsage(&pt, collector.Snapshot(), start)
	return pt
}

func fillScalingUsage(pt *ScalingPoint, u UsageSummary, start time.Time) {
	pt.LLMCalls = u.ModelCalls
	pt.InputTokens = u.InputTokens
	pt.OutputTokens = u.OutputTokens
	pt.TotalTokens = u.TotalTokens
	pt.CacheHitTokens = u.CacheHitTokens
	pt.CacheMissTokens = u.CacheMissTokens
	pt.CacheHitRate = u.CacheHitRate
	pt.EstimatedCostUSD = EstimateCacheAdjustedCostUSD(u.InputTokens, u.OutputTokens, u.CacheHitTokens, u.CacheMissTokens)
	pt.DurationSeconds = time.Since(start).Seconds()
}

func verifyScalingOverlay(ctx context.Context, backend execution.Executor, managed []scalingRepoMeta, tDeps map[string][]string, baseDirs, workDirs map[string]string, basePassed map[string][]gate.TestKey, seedDir string) (int, string) {
	passed := 0
	var fb strings.Builder
	for _, r := range managed {
		ups := make(map[string]string, len(tDeps[r.ID]))
		for _, dep := range tDeps[r.ID] {
			ups[dep] = workDirs[dep]
		}
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:        backend,
			TargetRepoID:   r.ID,
			BaselineDir:    baseDirs[r.ID],
			CandidateDir:   workDirs[r.ID],
			UpstreamDirs:   ups,
			BaselinePassed: basePassed[r.ID],
			GoCacheSeedDir: seedDir,
		}, nil)
		if err == nil && rep.Passed {
			passed++
		} else if err != nil {
			fmt.Fprintf(&fb, "[%s] error: %v\n", r.ID, err)
		} else {
			fmt.Fprintf(&fb, "[%s]\n%s\n", r.ID, rep.Feedback)
		}
	}
	return passed, fb.String()
}

func verifyScalingGoWorkOff(ctx context.Context, backend execution.Executor, topo []scalingRepoMeta, baseDirs, workDirs map[string]string, basePassed map[string][]gate.TestKey, seedDir string) bool {
	relTmp, err := os.MkdirTemp("", "scale-rel-*")
	if err != nil {
		return false
	}
	defer func() { _ = os.RemoveAll(relTmp) }()
	modCache := filepath.Join(relTmp, "gomodcache")
	_ = os.MkdirAll(modCache, 0o755)
	// Publish baseline v1.0.0 of all upstream modules first.
	for _, r := range topo {
		_, _ = gate.PublishModuleToCache(modCache, baseDirs[r.ID], "v1.0.0")
	}
	var published []gate.PublishedModule
	corePM, err := gate.PublishModuleToCache(modCache, workDirs["core-idl"], "v1.1.0")
	if err != nil {
		return false
	}
	published = append(published, corePM)

	for _, r := range topo[1:] {
		dst := filepath.Join(relTmp, r.ID)
		if err := copyEvalTree(workDirs[r.ID], dst); err != nil {
			return false
		}
		if err := gate.BumpGoModRequires(dst, published); err != nil {
			return false
		}
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:               backend,
			TargetRepoID:          r.ID,
			BaselineDir:           baseDirs[r.ID],
			CandidateDir:          dst,
			BaselinePassed:        basePassed[r.ID],
			DisableGoWork:         true,
			ReadOnlyGoModCacheDir: modCache,
			GoCacheSeedDir:        seedDir,
		}, nil)
		if err != nil || !rep.Passed {
			return false
		}
		pm, err := gate.PublishModuleToCache(modCache, dst, "v1.1.0")
		if err != nil {
			return false
		}
		published = append(published, pm)
	}
	return true
}

func materializeScalingWorkspace(root string, n int) (repos map[string]string, coreV2Dir string, topo []scalingRepoMeta, err error) {
	topo = scalingTopologySpec(n)
	repos = make(map[string]string, len(topo))
	writeFiles := func(dir string, files map[string]string) error {
		for rel, content := range files {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				return err
			}
		}
		return initScaleGitWithTag(dir, "v1.0.0")
	}

	// Layer 0: core-idl (baseline v1.0.0 + breaking target v1.1.0).
	coreDir := filepath.Join(root, "core-idl")
	if err := writeFiles(coreDir, map[string]string{
		"go.mod": "module example.com/scale/core-idl\n\ngo 1.25.0\n",
		"types/context.go": `package types

import "fmt"

type ErrorCode string

const (
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
	CodeConflict        ErrorCode = "CONFLICT"
)

type RequestContext struct {
	TraceID string
	Caller  string
}

type RPCError struct {
	Code    ErrorCode
	Message string
}

func (e *RPCError) Error() string { return fmt.Sprintf("[%s] %s", e.Code, e.Message) }

func NewError(code ErrorCode, msg string) *RPCError { return &RPCError{Code: code, Message: msg} }
`,
	}); err != nil {
		return nil, "", nil, err
	}
	repos["core-idl"] = coreDir

	coreV2Dir = filepath.Join(root, ".core-idl-v2")
	for rel, content := range map[string]string{
		"go.mod": "module example.com/scale/core-idl\n\ngo 1.25.0\n",
		"types/context.go": `package types

import "fmt"

type ErrorCode string

const (
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
	CodeConflict        ErrorCode = "CONFLICT"
)

type TenantContext struct {
	TenantID string
	TraceID  string
	Caller   string
}

func (c TenantContext) Validate() error {
	if c.TenantID == "" {
		return NewError(CodeUnauthorized, "tenant_id is required", false)
	}
	return nil
}

type RPCError struct {
	Code      ErrorCode
	Message   string
	Retryable bool
}

func (e *RPCError) Error() string { return fmt.Sprintf("[%s] %s", e.Code, e.Message) }

func NewError(code ErrorCode, msg string, retryable bool) *RPCError {
	return &RPCError{Code: code, Message: msg, Retryable: retryable}
}
`,
	} {
		p := filepath.Join(coreV2Dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return nil, "", nil, err
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			return nil, "", nil, err
		}
	}

	leafOrdinal := 0
	for _, r := range topo[1:] {
		dir := filepath.Join(root, r.ID)
		var files map[string]string
		switch r.ID {
		case "shared-sdk":
			files = sharedSDKFiles()
		case "domain-ledger":
			files = domainLedgerFiles()
		case "domain-inventory":
			files = domainInventoryFiles()
		default:
			leafOrdinal++
			files = heterogeneousLeafServiceFiles(r, leafOrdinal)
		}
		if err := writeFiles(dir, files); err != nil {
			return nil, "", nil, err
		}
		repos[r.ID] = dir
	}
	return repos, coreV2Dir, topo, nil
}

func sharedSDKFiles() map[string]string {
	return map[string]string{
		"go.mod": "module example.com/scale/shared-sdk\n\ngo 1.25.0\n\nrequire example.com/scale/core-idl v1.0.0\n",
		"client/client.go": `package client

import (
	"fmt"

	"example.com/scale/core-idl/types"
)

type Envelope struct {
	Operation string
	Caller    string
	TraceID   string
	Body      string
}

// Dispatch validates the operation and wraps the outgoing RPC envelope.
func Dispatch(rctx types.RequestContext, op, body string) (Envelope, error) {
	if op == "" {
		return Envelope{}, types.NewError(types.CodeInvalidArgument, "operation is required")
	}
	if rctx.TraceID == "" {
		return Envelope{}, types.NewError(types.CodeInvalidArgument, "trace_id is required")
	}
	return Envelope{
		Operation: op,
		Caller:    rctx.Caller,
		TraceID:   rctx.TraceID,
		Body:      fmt.Sprintf("%s:%s", op, body),
	}, nil
}
`,
		"client/client_test.go": `package client

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestDispatchSuccess(t *testing.T) {
	env, err := Dispatch(types.RequestContext{TraceID: "tr-sdk", Caller: "unit"}, "ping", "ok")
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if env.Body != "ping:ok" || env.TraceID != "tr-sdk" {
		t.Fatalf("unexpected envelope: %+v", env)
	}
}

func TestDispatchMissingOp(t *testing.T) {
	_, err := Dispatch(types.RequestContext{TraceID: "tr-sdk", Caller: "unit"}, "", "ok")
	if err == nil {
		t.Fatal("expected error for empty op")
	}
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("unexpected error: %v", err)
	}
}
`,
	}
}

func domainLedgerFiles() map[string]string {
	return map[string]string{
		"go.mod": `module example.com/scale/domain-ledger

go 1.25.0

require (
	example.com/scale/core-idl v1.0.0
	example.com/scale/shared-sdk v1.0.0
)
`,
		"ledger/ledger.go": `package ledger

import (
	"fmt"

	"example.com/scale/core-idl/types"
	"example.com/scale/shared-sdk/client"
)

type Entry struct {
	AccountID   string
	AmountCents int64
	Currency    string
	Envelope    client.Envelope
}

// Post records a debit/credit entry after validating currency and amount.
func Post(rctx types.RequestContext, accountID string, cents int64, currency string) (Entry, error) {
	if accountID == "" || cents <= 0 {
		return Entry{}, types.NewError(types.CodeInvalidArgument, "account_id and positive cents required")
	}
	if len(currency) != 3 {
		return Entry{}, types.NewError(types.CodeInvalidArgument, "currency must be 3-letter ISO code")
	}
	env, err := client.Dispatch(rctx, "ledger.post", fmt.Sprintf("%s:%d:%s", accountID, cents, currency))
	if err != nil {
		return Entry{}, err
	}
	return Entry{
		AccountID:   accountID,
		AmountCents: cents,
		Currency:    currency,
		Envelope:    env,
	}, nil
}
`,
		"ledger/ledger_test.go": `package ledger

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestPostEntry(t *testing.T) {
	e, err := Post(types.RequestContext{TraceID: "tr-led", Caller: "ledger-test"}, "acct-9", 2500, "USD")
	if err != nil {
		t.Fatalf("Post failed: %v", err)
	}
	if e.AmountCents != 2500 || e.Envelope.Operation != "ledger.post" {
		t.Fatalf("unexpected entry: %+v", e)
	}
}

func TestPostInvalidCurrency(t *testing.T) {
	_, err := Post(types.RequestContext{TraceID: "tr-led", Caller: "ledger-test"}, "acct-9", 100, "US")
	if err == nil {
		t.Fatal("expected invalid currency error")
	}
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("unexpected error: %v", err)
	}
}
`,
	}
}

func domainInventoryFiles() map[string]string {
	return map[string]string{
		"go.mod": `module example.com/scale/domain-inventory

go 1.25.0

require (
	example.com/scale/core-idl v1.0.0
	example.com/scale/shared-sdk v1.0.0
)
`,
		"inventory/stock.go": `package inventory

import (
	"fmt"

	"example.com/scale/core-idl/types"
	"example.com/scale/shared-sdk/client"
)

type Reservation struct {
	Warehouse string
	SKU       string
	Quantity  int
	Envelope  client.Envelope
}

// Reserve locks stock in a warehouse and emits an audit envelope via shared-sdk.
func Reserve(rctx types.RequestContext, warehouse, sku string, qty int) (Reservation, error) {
	if warehouse == "" || sku == "" {
		return Reservation{}, types.NewError(types.CodeInvalidArgument, "warehouse and sku are required")
	}
	if qty <= 0 || qty > 500 {
		return Reservation{}, types.NewError(types.CodeConflict, "quantity out of single-reservation bounds")
	}
	env, err := client.Dispatch(rctx, "inventory.reserve", fmt.Sprintf("%s/%s*%d", warehouse, sku, qty))
	if err != nil {
		return Reservation{}, err
	}
	return Reservation{
		Warehouse: warehouse,
		SKU:       sku,
		Quantity:  qty,
		Envelope:  env,
	}, nil
}
`,
		"inventory/stock_test.go": `package inventory

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestReserveSuccess(t *testing.T) {
	res, err := Reserve(types.RequestContext{TraceID: "tr-inv", Caller: "inv-test"}, "wh-east", "sku-42", 3)
	if err != nil {
		t.Fatalf("Reserve failed: %v", err)
	}
	if res.Quantity != 3 || res.Envelope.Operation != "inventory.reserve" {
		t.Fatalf("unexpected reservation: %+v", res)
	}
}

func TestReserveBounds(t *testing.T) {
	_, err := Reserve(types.RequestContext{TraceID: "tr-inv", Caller: "inv-test"}, "wh-east", "sku-42", 999)
	if err == nil {
		t.Fatal("expected bounds error")
	}
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeConflict {
		t.Fatalf("unexpected error: %v", err)
	}
}
`,
	}
}

func heterogeneousLeafServiceFiles(r scalingRepoMeta, idx int) map[string]string {
	pkg := strings.ReplaceAll(r.ID, "-", "")
	var reqLines []string
	for _, dep := range r.Deps {
		reqLines = append(reqLines, fmt.Sprintf("\texample.com/scale/%s v1.0.0", dep))
	}
	goMod := fmt.Sprintf("module %s\n\ngo 1.25.0\n\nrequire (\n%s\n)\n", r.ModulePath, strings.Join(reqLines, "\n"))

	hasLedger := slices.Contains(r.Deps, "domain-ledger")
	hasInventory := slices.Contains(r.Deps, "domain-inventory")

	switch {
	case hasLedger && hasInventory:
		// Archetype A: Checkout orchestrator combining BOTH domain-ledger and domain-inventory.
		return map[string]string{
			"go.mod": goMod,
			"checkout.go": fmt.Sprintf(`package %s

import (
	"fmt"

	"example.com/scale/core-idl/types"
	"example.com/scale/domain-inventory/inventory"
	"example.com/scale/domain-ledger/ledger"
)

type CheckoutInput struct {
	TenantID  string
	TraceID   string
	AccountID string
	Warehouse string
	SKU       string
	Quantity  int
	UnitCents int64
}

type CheckoutReceipt struct {
	Summary     string
	TotalCents  int64
	LedgerTrace string
	StockTrace  string
}

func ExecuteCheckout(in CheckoutInput) (CheckoutReceipt, error) {
	if in.UnitCents <= 0 {
		return CheckoutReceipt{}, types.NewError(types.CodeInvalidArgument, "unit_cents must be positive")
	}
	rctx := types.RequestContext{TraceID: in.TraceID, Caller: "%s"}
	res, err := inventory.Reserve(rctx, in.Warehouse, in.SKU, in.Quantity)
	if err != nil {
		return CheckoutReceipt{}, err
	}
	total := int64(in.Quantity) * in.UnitCents
	ent, err := ledger.Post(rctx, in.AccountID, total, "USD")
	if err != nil {
		return CheckoutReceipt{}, err
	}
	return CheckoutReceipt{
		Summary:     fmt.Sprintf("%%s:%%s*%%d=%%d", in.AccountID, res.SKU, res.Quantity, ent.AmountCents),
		TotalCents:  ent.AmountCents,
		LedgerTrace: ent.Envelope.TraceID,
		StockTrace:  res.Envelope.TraceID,
	}, nil
}
`, pkg, r.ID),
			"checkout_test.go": fmt.Sprintf(`package %s

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestExecuteCheckout(t *testing.T) {
	rcpt, err := ExecuteCheckout(CheckoutInput{
		TenantID: "tenant-%02d", TraceID: "tr-chk-%02d", AccountID: "acct-%02d",
		Warehouse: "wh-west", SKU: "sku-%02d", Quantity: 2, UnitCents: 1200,
	})
	if err != nil {
		t.Fatalf("ExecuteCheckout failed: %%v", err)
	}
	if rcpt.TotalCents != 2400 || rcpt.LedgerTrace != "tr-chk-%02d" {
		t.Fatalf("unexpected receipt: %%+v", rcpt)
	}
}

func TestExecuteCheckoutBadPrice(t *testing.T) {
	_, err := ExecuteCheckout(CheckoutInput{TenantID: "tenant-%02d", TraceID: "tr-chk-%02d", UnitCents: 0})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %%v", err)
	}
}
`, pkg, idx, idx, idx, idx, idx, idx, idx),
		}

	case hasInventory:
		// Archetype B: Fulfillment warehouse service depending on domain-inventory + shared-sdk.
		return map[string]string{
			"go.mod": goMod,
			"fulfillment.go": fmt.Sprintf(`package %s

import (
	"fmt"

	"example.com/scale/core-idl/types"
	"example.com/scale/domain-inventory/inventory"
	"example.com/scale/shared-sdk/client"
)

type ShipmentOrder struct {
	TenantID  string
	TraceID   string
	Warehouse string
	SKU       string
	Boxes     int
	Carrier   string
}

type Waybill struct {
	TrackingCode string
	Carrier      string
	AuditBody    string
}

func CreateWaybill(ord ShipmentOrder) (Waybill, error) {
	if ord.Carrier == "" {
		return Waybill{}, types.NewError(types.CodeInvalidArgument, "carrier is required")
	}
	rctx := types.RequestContext{TraceID: ord.TraceID, Caller: "%s"}
	res, err := inventory.Reserve(rctx, ord.Warehouse, ord.SKU, ord.Boxes)
	if err != nil {
		return Waybill{}, err
	}
	env, err := client.Dispatch(rctx, "shipment.label", fmt.Sprintf("%%s:%%s:%%d", ord.Carrier, res.SKU, res.Quantity))
	if err != nil {
		return Waybill{}, err
	}
	return Waybill{
		TrackingCode: fmt.Sprintf("WB-%%s-%%d", ord.Carrier, res.Quantity),
		Carrier:      ord.Carrier,
		AuditBody:    env.Body,
	}, nil
}
`, pkg, r.ID),
			"fulfillment_test.go": fmt.Sprintf(`package %s

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestCreateWaybill(t *testing.T) {
	wb, err := CreateWaybill(ShipmentOrder{
		TenantID: "tenant-%02d", TraceID: "tr-ful-%02d",
		Warehouse: "wh-central", SKU: "box-%02d", Boxes: 4, Carrier: "UPS",
	})
	if err != nil {
		t.Fatalf("CreateWaybill failed: %%v", err)
	}
	if wb.TrackingCode != "WB-UPS-4" {
		t.Fatalf("unexpected waybill: %%+v", wb)
	}
}

func TestCreateWaybillMissingCarrier(t *testing.T) {
	_, err := CreateWaybill(ShipmentOrder{TenantID: "tenant-%02d", TraceID: "tr-ful-%02d", Warehouse: "wh", SKU: "s", Boxes: 1})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %%v", err)
	}
}
`, pkg, idx, idx, idx, idx, idx),
		}

	case idx%2 == 0:
		// Archetype C: Subscription invoicing service depending on domain-ledger + shared-sdk.
		return map[string]string{
			"go.mod": goMod,
			"invoice.go": fmt.Sprintf(`package %s

import (
	"fmt"

	"example.com/scale/core-idl/types"
	"example.com/scale/domain-ledger/ledger"
	"example.com/scale/shared-sdk/client"
)

type InvoiceJob struct {
	TenantID  string
	TraceID   string
	AccountID string
	PlanName  string
	FeeCents  int64
}

type IssuedInvoice struct {
	Number   string
	Charged  int64
	Notified string
}

func IssueInvoice(job InvoiceJob) (IssuedInvoice, error) {
	if job.PlanName == "" {
		return IssuedInvoice{}, types.NewError(types.CodeInvalidArgument, "plan_name is required")
	}
	rctx := types.RequestContext{TraceID: job.TraceID, Caller: "%s"}
	ent, err := ledger.Post(rctx, job.AccountID, job.FeeCents, "EUR")
	if err != nil {
		return IssuedInvoice{}, err
	}
	env, err := client.Dispatch(rctx, "invoice.notify", fmt.Sprintf("%%s:%%s", job.PlanName, ent.AccountID))
	if err != nil {
		return IssuedInvoice{}, err
	}
	return IssuedInvoice{
		Number:   fmt.Sprintf("INV-%%s-%%d", job.PlanName, ent.AmountCents),
		Charged:  ent.AmountCents,
		Notified: env.Body,
	}, nil
}
`, pkg, r.ID),
			"invoice_test.go": fmt.Sprintf(`package %s

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestIssueInvoice(t *testing.T) {
	inv, err := IssueInvoice(InvoiceJob{
		TenantID: "tenant-%02d", TraceID: "tr-inv-%02d",
		AccountID: "acct-%02d", PlanName: "PRO", FeeCents: 4900,
	})
	if err != nil {
		t.Fatalf("IssueInvoice failed: %%v", err)
	}
	if inv.Number != "INV-PRO-4900" {
		t.Fatalf("unexpected invoice: %%+v", inv)
	}
}

func TestIssueInvoiceNoPlan(t *testing.T) {
	_, err := IssueInvoice(InvoiceJob{TenantID: "tenant-%02d", TraceID: "tr-inv-%02d", AccountID: "a", FeeCents: 100})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %%v", err)
	}
}
`, pkg, idx, idx, idx, idx, idx),
		}

	default:
		// Archetype D: Settlement reconciliation service depending on domain-ledger + core-idl.
		return map[string]string{
			"go.mod": goMod,
			"settlement.go": fmt.Sprintf(`package %s

import (
	"fmt"

	"example.com/scale/core-idl/types"
	"example.com/scale/domain-ledger/ledger"
)

type PayoutRequest struct {
	TenantID  string
	TraceID   string
	Merchant  string
	GrossCent int64
	FeeCent   int64
}

type PayoutResult struct {
	BatchRef string
	NetCent  int64
	TraceID  string
}

func SettlePayout(req PayoutRequest) (PayoutResult, error) {
	if req.FeeCent < 0 || req.FeeCent >= req.GrossCent {
		return PayoutResult{}, types.NewError(types.CodeInvalidArgument, "invalid payout fee breakdown")
	}
	net := req.GrossCent - req.FeeCent
	rctx := types.RequestContext{TraceID: req.TraceID, Caller: "%s"}
	ent, err := ledger.Post(rctx, req.Merchant, net, "USD")
	if err != nil {
		return PayoutResult{}, err
	}
	return PayoutResult{
		BatchRef: fmt.Sprintf("PAY-%%s-%%d", req.Merchant, ent.AmountCents),
		NetCent:  ent.AmountCents,
		TraceID:  ent.Envelope.TraceID,
	}, nil
}
`, pkg, r.ID),
			"settlement_test.go": fmt.Sprintf(`package %s

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestSettlePayout(t *testing.T) {
	res, err := SettlePayout(PayoutRequest{
		TenantID: "tenant-%02d", TraceID: "tr-pay-%02d",
		Merchant: "m-%02d", GrossCent: 10000, FeeCent: 300,
	})
	if err != nil {
		t.Fatalf("SettlePayout failed: %%v", err)
	}
	if res.NetCent != 9700 || res.TraceID != "tr-pay-%02d" {
		t.Fatalf("unexpected payout: %%+v", res)
	}
}

func TestSettlePayoutBadFee(t *testing.T) {
	_, err := SettlePayout(PayoutRequest{TenantID: "tenant-%02d", TraceID: "tr-pay-%02d", Merchant: "m", GrossCent: 100, FeeCent: 100})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %%v", err)
	}
}
`, pkg, idx, idx, idx, idx, idx, idx),
		}
	}
}

func initScaleGitWithTag(dir, tag string) error {
	cmds := [][]string{
		{"git", "init", "-q", "-b", "main"},
		{"git", "config", "user.name", "eval"},
		{"git", "config", "user.email", "eval@local"},
		{"git", "add", "."},
		{"git", "commit", "-q", "-m", "baseline"},
	}
	if tag != "" {
		cmds = append(cmds, []string{"git", "tag", tag})
	}
	for _, argv := range cmds {
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%v: %w (%s)", argv, err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

func aggregateScalingCells(points []ScalingPoint) []ScalingCellSummary {
	type key struct {
		n   int
		arm string
	}
	order := []key{}
	grouped := map[key][]ScalingPoint{}
	for _, p := range points {
		k := key{n: p.RepoCount, arm: p.Arm}
		if _, ok := grouped[k]; !ok {
			order = append(order, k)
		}
		grouped[k] = append(grouped[k], p)
	}
	var out []ScalingCellSummary
	for _, k := range order {
		pts := grouped[k]
		cell := ScalingCellSummary{
			RepoCount:    k.n,
			ManagedRepos: pts[0].ManagedRepos,
			Arm:          k.arm,
			Trials:       len(pts),
		}
		var calls, tokens, cacheHit, costs, durs []float64
		for _, p := range pts {
			if p.AllPassed {
				cell.Passes++
			}
			calls = append(calls, float64(p.LLMCalls))
			tokens = append(tokens, float64(p.TotalTokens))
			cacheHit = append(cacheHit, p.CacheHitRate)
			costs = append(costs, p.EstimatedCostUSD)
			durs = append(durs, p.DurationSeconds)
		}
		cell.PassRate = float64(cell.Passes) / float64(cell.Trials)
		cell.MeanCalls, cell.StdCalls = meanStd(calls)
		cell.MeanTotalTokens, _ = meanStd(tokens)
		cell.MeanCacheHitRate, _ = meanStd(cacheHit)
		cell.MeanCostUSD, cell.StdCostUSD = meanStd(costs)
		cell.MeanDurationSec, cell.StdDurationSec = meanStd(durs)
		out = append(out, cell)
	}
	return out
}

func meanStd(xs []float64) (mean, std float64) {
	if len(xs) == 0 {
		return 0, 0
	}
	for _, x := range xs {
		mean += x
	}
	mean /= float64(len(xs))
	if len(xs) < 2 {
		return mean, 0
	}
	var sumSq float64
	for _, x := range xs {
		d := x - mean
		sumSq += d * d
	}
	return mean, math.Sqrt(sumSq / float64(len(xs)-1))
}

// FormatScalingMarkdown renders the cascading heterogeneous scaling summary and per-trial table.
func FormatScalingMarkdown(rep ScalingReport) string {
	var b strings.Builder
	b.WriteString("# Cascading Heterogeneous Multi-Repo Scaling Benchmark\n\n")
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`\n", rep.BackendKind)
	fmt.Fprintf(&b, "- Topology: `%s` (core-idl -> shared-sdk -> domain-ledger / domain-inventory -> heterogeneous leaf services)\n", rep.Topology)
	fmt.Fprintf(&b, "- Repeats per cell: `%d`, Concurrency: `%d`\n", rep.Repeats, rep.Concurrency)
	fmt.Fprintf(&b, "- Cost model: DeepSeek cache-adjusted USD (hit $%.3f/1M, miss $%.3f/1M, out $%.3f/1M)\n\n",
		PriceInputCacheHitPer1M, PriceInputCacheMissPer1M, PriceOutputPer1M)

	b.WriteString("## Aggregated Summary (Mean ± Std)\n\n")
	b.WriteString("| N Repos | Arm | Pass Rate | Calls | Total Tokens | Cache Hit | Cost (USD) | Latency (s) |\n")
	b.WriteString("|---:|---|---:|---:|---:|---:|---:|---:|\n")
	for _, c := range rep.Summary {
		fmt.Fprintf(&b, "| %d | `%s` | **%d/%d (%.0f%%)** | %.1f ± %.1f | %.0f | %.1f%% | **$%.4f ± $%.4f** | %.1f ± %.1f |\n",
			c.RepoCount, c.Arm, c.Passes, c.Trials, c.PassRate*100,
			c.MeanCalls, c.StdCalls, c.MeanTotalTokens, c.MeanCacheHitRate*100,
			c.MeanCostUSD, c.StdCostUSD, c.MeanDurationSec, c.StdDurationSec)
	}

	b.WriteString("\n## Per-Trial Raw Results\n\n")
	b.WriteString("| N | Rep | Arm | Passed | GOWORK=off | All | Calls | Tokens | Cache Hit | Cost (USD) | Latency | Error |\n")
	b.WriteString("|---:|---:|---|---:|---|---|---:|---:|---:|---:|---:|---|\n")
	for _, p := range rep.Points {
		fmt.Fprintf(&b, "| %d | %d | `%s` | %d/%d | %v | %v | %d | %d | %.1f%% | $%.4f | %.1fs | %s |\n",
			p.RepoCount, p.Repeat, p.Arm, p.ReposPassed, p.ManagedRepos, p.GoWorkOffPassed, p.AllPassed,
			p.LLMCalls, p.TotalTokens, p.CacheHitRate*100, p.EstimatedCostUSD, p.DurationSeconds, firstReason(p.Error))
	}
	return b.String()
}

// WriteScalingReport persists both JSON and Markdown scaling reports.
func WriteScalingReport(outDir string, rep ScalingReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "scaling_report.json")
	mdPath = filepath.Join(outDir, "scaling_report.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatScalingMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}
