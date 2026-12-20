package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/contextmgr"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// OverflowConfig configures the large-repo context-window overflow experiment.
// Both ArmBaseline and ArmRuntime run with the exact same ContextWindowTokens
// (default 32,000, matching contextmgr.DefaultMaxWindowTokens), equal total
// model call budget, identical verification gates, and predictive GOWORK=off check.
type OverflowConfig struct {
	Backend             execution.Executor
	ModelFactory        func() (agent.Model, error)
	Arms                []string
	Repeats             int // defaults to 3
	CallBudget          int // equal total calls for both arms (default 70 = 14 * 5 managed repos)
	ContextWindowTokens int // default 32000 (same as contextmgr.DefaultMaxWindowTokens)
	Concurrency         int // default 2
	TimeoutPerRun       time.Duration
	Progress            func(msg string)
}

// OverflowTrial records one repeat of the large-repo context-window overflow test.
type OverflowTrial struct {
	Arm                 string  `json:"arm"`
	Repeat              int     `json:"repeat"`
	ManagedRepos        int     `json:"managed_repos"`
	TotalSourceFiles    int     `json:"total_source_files"`
	TotalSourceBytes    int     `json:"total_source_bytes"`
	ContextWindowTokens int     `json:"context_window_tokens"`
	CallBudget          int     `json:"call_budget"`
	ReposPassed         int     `json:"repos_passed"`
	OverlayPassed       bool    `json:"overlay_passed"`
	GoWorkOffPassed     bool    `json:"gowork_off_passed"`
	AllPassed           bool    `json:"all_passed"`
	LLMCalls            int     `json:"llm_calls"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	TotalTokens         int64   `json:"total_tokens"`
	PeakInputTokens     int64   `json:"peak_input_tokens"`
	Compactions         int     `json:"compactions"`
	OffloadedOutputs    int     `json:"offloaded_outputs"`
	CacheHitTokens      int64   `json:"cache_hit_tokens"`
	CacheMissTokens     int64   `json:"cache_miss_tokens"`
	CacheHitRate        float64 `json:"cache_hit_rate"`
	EstimatedCostUSD    float64 `json:"estimated_cost_usd"`
	InfraRetries        int     `json:"infra_retries,omitempty"`
	DurationSeconds     float64 `json:"duration_seconds"`
	Error               string  `json:"error,omitempty"`
}

// OverflowArmSummary aggregates repeated trials for one arm.
type OverflowArmSummary struct {
	Arm                string  `json:"arm"`
	Trials             int     `json:"trials"`
	Passes             int     `json:"passes"`
	PassRate           float64 `json:"pass_rate"`
	MeanReposPassed    float64 `json:"mean_repos_passed"`
	MeanCalls          float64 `json:"mean_calls"`
	StdCalls           float64 `json:"std_calls"`
	MeanPeakInputTok   float64 `json:"mean_peak_input_tokens"`
	MeanCompactions    float64 `json:"mean_compactions"`
	MeanTotalTokens    float64 `json:"mean_total_tokens"`
	MeanCacheHitRate   float64 `json:"mean_cache_hit_rate"`
	MeanCostUSD        float64 `json:"mean_cost_usd"`
	StdCostUSD         float64 `json:"std_cost_usd"`
	MeanDurationSec    float64 `json:"mean_duration_sec"`
	StdDurationSec     float64 `json:"std_duration_sec"`
}

// OverflowReport holds all trials and summary stats for the context-overflow benchmark.
type OverflowReport struct {
	GeneratedAt         time.Time            `json:"generated_at"`
	BackendKind         string               `json:"backend_kind"`
	BackendImage        string               `json:"backend_image,omitempty"`
	ManagedRepos        int                  `json:"managed_repos"`
	TotalSourceFiles    int                  `json:"total_source_files"`
	TotalSourceBytes    int                  `json:"total_source_bytes"`
	ContextWindowTokens int                  `json:"context_window_tokens"`
	CallBudget          int                  `json:"call_budget"`
	Repeats             int                  `json:"repeats"`
	Concurrency         int                  `json:"concurrency"`
	Trials              []OverflowTrial      `json:"trials"`
	Summary             []OverflowArmSummary `json:"summary"`
}

func overflowTopology() []scalingRepoMeta {
	return []scalingRepoMeta{
		{ID: "core-idl", ModulePath: "example.com/overflow/core-idl", Layer: 0},
		{ID: "shared-sdk", ModulePath: "example.com/overflow/shared-sdk", Deps: []string{"core-idl"}, Layer: 1},
		{ID: "orders-svc", ModulePath: "example.com/overflow/orders-svc", Deps: []string{"core-idl", "shared-sdk"}, Layer: 2},
		{ID: "payments-svc", ModulePath: "example.com/overflow/payments-svc", Deps: []string{"core-idl", "shared-sdk"}, Layer: 2},
		{ID: "shipping-svc", ModulePath: "example.com/overflow/shipping-svc", Deps: []string{"core-idl", "shared-sdk"}, Layer: 2},
		{ID: "catalog-svc", ModulePath: "example.com/overflow/catalog-svc", Deps: []string{"core-idl", "shared-sdk"}, Layer: 2},
		{ID: "inventory-svc", ModulePath: "example.com/overflow/inventory-svc", Deps: []string{"core-idl", "shared-sdk"}, Layer: 2},
		{ID: "notify-svc", ModulePath: "example.com/overflow/notify-svc", Deps: []string{"core-idl", "shared-sdk"}, Layer: 2},
	}
}

// RunOverflowBenchmark empirically tests whether per-repo context isolation
// prevents context-window degradation when migrating 5 large multi-package Go
// repositories (~60+ Go files, ~150+ KB total source) under a symmetric
// 32K-token context window (matching runtime's default contextmgr budget).
func RunOverflowBenchmark(ctx context.Context, cfg OverflowConfig) (OverflowReport, error) {
	if cfg.Backend == nil || cfg.ModelFactory == nil {
		return OverflowReport{}, errors.New("backend and ModelFactory are required")
	}
	arms := cfg.Arms
	if len(arms) == 0 {
		arms = []string{ArmBaseline, ArmRuntime}
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 3
	}
	if cfg.CallBudget <= 0 {
		cfg.CallBudget = 140 // 20 calls per managed repo (7 managed repos), equal for both arms
	}
	if cfg.ContextWindowTokens <= 0 {
		cfg.ContextWindowTokens = contextmgr.DefaultMaxWindowTokens
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 2
	}
	if cfg.TimeoutPerRun <= 0 {
		cfg.TimeoutPerRun = 15 * time.Minute
	}

	seedRoot, err := os.MkdirTemp("", "harness-overflow-seed-*")
	if err != nil {
		return OverflowReport{}, err
	}
	defer func() { _ = os.RemoveAll(seedRoot) }()
	seedDir := filepath.Join(seedRoot, "gocache-seed")
	baseWarm, _, warmStats, err := materializeOverflowWorkspace(filepath.Join(seedRoot, "warm"))
	if err != nil {
		return OverflowReport{}, err
	}
	if cfg.Progress != nil {
		cfg.Progress(fmt.Sprintf("Pre-warming GoCacheSeedDir for overflow benchmark (%d managed repos, %d Go files, %.1f KiB source)...",
			len(overflowTopology())-1, warmStats.Files, float64(warmStats.Bytes)/1024.0))
	}
	if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
		TargetRepoID: "orders-svc",
		TargetDir:    baseWarm["orders-svc"],
		UpstreamDirs: map[string]string{
			"core-idl":   baseWarm["core-idl"],
			"shared-sdk": baseWarm["shared-sdk"],
		},
	}, seedDir, ""); err != nil {
		return OverflowReport{}, fmt.Errorf("warm overflow gocache: %w", err)
	}

	rep := OverflowReport{
		GeneratedAt:         time.Now().UTC(),
		BackendKind:         cfg.Backend.Info().Kind,
		BackendImage:        cfg.Backend.Info().Image,
		ManagedRepos:        len(overflowTopology()) - 1,
		TotalSourceFiles:    warmStats.Files,
		TotalSourceBytes:    warmStats.Bytes,
		ContextWindowTokens: cfg.ContextWindowTokens,
		CallBudget:          cfg.CallBudget,
		Repeats:             cfg.Repeats,
		Concurrency:         cfg.Concurrency,
	}

	for repeat := 1; repeat <= cfg.Repeats; repeat++ {
		for _, arm := range arms {
			if cfg.Progress != nil {
				cfg.Progress(fmt.Sprintf("[overflow r%d/%d ctx=%d budget=%d] starting arm=%s",
					repeat, cfg.Repeats, cfg.ContextWindowTokens, cfg.CallBudget, arm))
			}
			var tr OverflowTrial
			const maxInfraRetries = 2
			for infraAttempt := 0; infraAttempt <= maxInfraRetries; infraAttempt++ {
				runCtx, cancel := context.WithTimeout(ctx, cfg.TimeoutPerRun)
				switch arm {
				case ArmBaseline:
					tr = runOverflowBaseline(runCtx, cfg, repeat, warmStats, seedDir)
				case ArmRuntime:
					tr = runOverflowRuntime(runCtx, cfg, repeat, warmStats, seedDir)
				default:
					cancel()
					return OverflowReport{}, fmt.Errorf("unknown arm %q", arm)
				}
				cancel()
				tr.InfraRetries = infraAttempt
				if tr.AllPassed || !isInfraError(tr.Error) || infraAttempt == maxInfraRetries || ctx.Err() != nil {
					break
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[overflow r%d] arm=%s transient infra error (%s) — symmetric retry %d/%d",
						repeat, arm, firstReason(tr.Error), infraAttempt+1, maxInfraRetries))
				}
				time.Sleep(time.Duration(infraAttempt+1) * 2 * time.Second)
			}
			rep.Trials = append(rep.Trials, tr)
			if cfg.Progress != nil {
				cfg.Progress(fmt.Sprintf("[overflow r%d] arm=%s passed=%d/%d all=%v peakIn=%d compactions=%d calls=%d cacheHit=%.0f%% cost=$%.4f dur=%.1fs err=%s",
					repeat, arm, tr.ReposPassed, tr.ManagedRepos, tr.AllPassed, tr.PeakInputTokens, tr.Compactions,
					tr.LLMCalls, tr.CacheHitRate*100, tr.EstimatedCostUSD, tr.DurationSeconds, tr.Error))
			}
		}
	}
	rep.Summary = aggregateOverflowArms(rep.Trials)
	return rep, nil
}

func runOverflowBaseline(ctx context.Context, cfg OverflowConfig, repeat int, stats overflowWorkspaceStats, seedDir string) OverflowTrial {
	start := time.Now()
	topo := overflowTopology()
	managed := topo[1:]
	tDeps := transitiveDepsMap(topo)
	tr := OverflowTrial{
		Arm:                 ArmBaseline,
		Repeat:              repeat,
		ManagedRepos:        len(managed),
		TotalSourceFiles:    stats.Files,
		TotalSourceBytes:    stats.Bytes,
		ContextWindowTokens: cfg.ContextWindowTokens,
		CallBudget:          cfg.CallBudget,
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("overflow-base-r%d-*", repeat))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, _, _, err := materializeOverflowWorkspace(filepath.Join(tmpRoot, "baseline"))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	workRoot := filepath.Join(tmpRoot, "work")
	workDirs, coreV2Dir, _, err := materializeOverflowWorkspace(workRoot)
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	if err := copyEvalTree(coreV2Dir, workDirs["core-idl"]); err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}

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
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}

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
			tr.Error = fmt.Sprintf("baseline %s: %v", r.ID, err)
			tr.DurationSeconds = time.Since(start).Seconds()
			return tr
		}
		basePassed[r.ID] = keys
	}

	casStore, err := cas.NewLocalFSStore(filepath.Join(tmpRoot, "cas"))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	// Symmetric context manager matching runtime's exact 32K-token budget, CAS offloading,
	// and safe-boundary compaction!
	ctxMgr := contextmgr.New(contextmgr.Config{
		Blobs:           casStore,
		MaxWindowTokens: cfg.ContextWindowTokens,
	})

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
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	managedExec := &contextmgr.ManagedExecutor{Manager: ctxMgr, Inner: repoExec}
	tools := append(repoExec.Specs(), contextmgr.ReadArtifactToolSpec())

	rawModel, err := cfg.ModelFactory()
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	collector := &UsageCollector{}
	managedModel := &contextmgr.ManagedModel{Manager: ctxMgr, Inner: collector.Wrap(rawModel)}

	goal := `Upstream core-idl made a breaking upgrade:
- Replaced types.RequestContext with types.TenantContext{TenantID, TraceID, Caller} (with TenantContext.Validate() requiring non-empty TenantID).
- Changed types.NewError(code, msg) to types.NewError(code, msg, retryable bool) (use retryable=false for validation/auth errors).

Update ALL 7 managed multi-package repositories under your workspace root in dependency order so every repository compiles and passes all tests:
1. shared-sdk (depends on core-idl)
2. orders-svc (depends on core-idl, shared-sdk)
3. payments-svc (depends on core-idl, shared-sdk)
4. shipping-svc (depends on core-idl, shared-sdk)
5. catalog-svc (depends on core-idl, shared-sdk)
6. inventory-svc (depends on core-idl, shared-sdk)
7. notify-svc (depends on core-idl, shared-sdk)

Each service has multiple subpackages (api, service, worker, audit, domain). Do NOT edit core-idl or create go.work files inside any repository.`

	history := []agent.Message{
		{Role: agent.RoleSystem, Content: "You are a senior Go platform engineer updating 7 large multi-package Go microservices after an upstream IDL breaking change."},
		{Role: agent.RoleUser, Content: goal},
	}

	remaining := cfg.CallBudget
	maxRounds := 3
	perRound := max(25, cfg.CallBudget/2)
	for round := 1; round <= maxRounds && remaining > 0; round++ {
		capCalls := min(remaining, perRound)
		if round == maxRounds {
			capCalls = remaining
		}
		loop := agent.Loop{
			ModelName: ArmBaseline,
			Model:     managedModel,
			Executor:  managedExec,
			Tools:     tools,
			Limits:    agent.Limits{MaxModelCalls: capCalls, MaxToolCalls: capCalls * 4},
		}
		res, runErr := loop.Run(ctx, history)
		remaining -= res.ModelCalls
		if runErr != nil {
			tr.Error = fmt.Sprintf("baseline round %d: %v", round, runErr)
			break
		}
		passedCount, fb := verifyScalingOverlay(ctx, cfg.Backend, managed, tDeps, baseDirs, workDirs, basePassed, seedDir)
		tr.ReposPassed = passedCount
		if passedCount == len(managed) {
			tr.OverlayPassed = true
			break
		}
		history = append(sanitizeEvalHistory(res.Messages), agent.Message{
			Role:    agent.RoleUser,
			Content: fmt.Sprintf("Independent verification after round %d: %d/%d repositories passed.\n%s\nFix all remaining repositories.", round, passedCount, len(managed), fb),
		})
	}

	if tr.OverlayPassed {
		tr.GoWorkOffPassed = verifyScalingGoWorkOff(ctx, cfg.Backend, topo, baseDirs, workDirs, basePassed, seedDir)
	}
	tr.AllPassed = tr.OverlayPassed && tr.GoWorkOffPassed
	cmStats := ctxMgr.Stats()
	tr.Compactions = cmStats.Compactions
	tr.OffloadedOutputs = cmStats.OffloadedOutputs
	fillOverflowUsage(&tr, collector.Snapshot(), start)
	return tr
}

func runOverflowRuntime(ctx context.Context, cfg OverflowConfig, repeat int, stats overflowWorkspaceStats, seedDir string) OverflowTrial {
	start := time.Now()
	topo := overflowTopology()
	managed := topo[1:]
	tr := OverflowTrial{
		Arm:                 ArmRuntime,
		Repeat:              repeat,
		ManagedRepos:        len(managed),
		TotalSourceFiles:    stats.Files,
		TotalSourceBytes:    stats.Bytes,
		ContextWindowTokens: cfg.ContextWindowTokens,
		CallBudget:          cfg.CallBudget,
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("overflow-rt-r%d-*", repeat))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, coreV2Dir, _, err := materializeOverflowWorkspace(filepath.Join(tmpRoot, "baseline"))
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
	capped := &callCappedModel{inner: collector.Wrap(rawModel), maxCalls: cfg.CallBudget}

	repos := make([]runtime.RepoSource, 0, len(topo))
	repos = append(repos, runtime.RepoSource{
		ID:             "core-idl",
		Kind:           workflow.KindExternal,
		Dir:            baseDirs["core-idl"],
		TargetDir:      coreV2Dir,
		TargetVersion:  "v1.1.0",
		MigrationGuide: "types.RequestContext was replaced by types.TenantContext{TenantID, TraceID, Caller} (with TenantContext.Validate() requiring non-empty TenantID); types.NewError(code, msg, retryable) now requires a retryable bool (use false for validation/auth errors).",
	})
	for _, r := range managed {
		repos = append(repos, runtime.RepoSource{
			ID:            r.ID,
			Kind:          workflow.KindAgentManaged,
			Dir:           baseDirs[r.ID],
			TargetVersion: "v1.1.0",
		})
	}

	spec := runtime.ChangeSetSpec{
		ID:                    fmt.Sprintf("overflow-r%d", repeat),
		StateDir:              filepath.Join(tmpRoot, "state"),
		ReleaseVersion:        "v1.1.0",
		Concurrency:           cfg.Concurrency,
		MaxRoundsPerNode:      3,
		MaxModelCallsPerRound: 20,
		MaxToolCallsPerRound:  80,
		ContextWindowTokens:   cfg.ContextWindowTokens,
		Repos:                 repos,
	}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:        cfg.Backend,
		GoCacheSeedDir: seedDir,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return capped, nil
		},
	})
	if err != nil {
		tr.Error = fmt.Sprintf("runtime.Open: %v", err)
		fillOverflowUsage(&tr, collector.Snapshot(), start)
		return tr
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	if err != nil {
		tr.Error = fmt.Sprintf("runtime.Run: %v", err)
	}
	passed := 0
	for _, r := range managed {
		if node := st.Nodes[r.ID]; node != nil && (node.Status == workflow.StatusVerified || node.Status == workflow.StatusReadyToMerge) {
			passed++
		}
	}
	tr.ReposPassed = passed
	tr.OverlayPassed = passed == len(managed)
	if tr.OverlayPassed {
		if relErr := coord.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); relErr != nil {
			tr.Error = relErr.Error()
		} else {
			tr.GoWorkOffPassed = coord.State().Status == workflow.ChangeSetCompleted
		}
	}
	// Sum compactions & offloads across all per-repo sessions from coordinator metrics.
	for _, nm := range coord.Metrics() {
		tr.Compactions += nm.Compactions
		tr.OffloadedOutputs += nm.OffloadedOutputs
	}
	tr.AllPassed = tr.OverlayPassed && tr.GoWorkOffPassed
	fillOverflowUsage(&tr, collector.Snapshot(), start)
	return tr
}

func fillOverflowUsage(tr *OverflowTrial, u UsageSummary, start time.Time) {
	tr.LLMCalls = u.ModelCalls
	tr.InputTokens = u.InputTokens
	tr.OutputTokens = u.OutputTokens
	tr.TotalTokens = u.TotalTokens
	tr.PeakInputTokens = u.PeakInputTokens
	tr.CacheHitTokens = u.CacheHitTokens
	tr.CacheMissTokens = u.CacheMissTokens
	tr.CacheHitRate = u.CacheHitRate
	tr.EstimatedCostUSD = EstimateCacheAdjustedCostUSD(u.InputTokens, u.OutputTokens, u.CacheHitTokens, u.CacheMissTokens)
	tr.DurationSeconds = time.Since(start).Seconds()
}

type overflowWorkspaceStats struct {
	Files int
	Bytes int
}

// materializeOverflowWorkspace generates a 6-repo realistic multi-package Go
// workspace (~60 Go files, ~140-170 KiB source across core-idl, shared-sdk,
// orders-svc, payments-svc, shipping-svc, catalog-svc).
func materializeOverflowWorkspace(root string) (repos map[string]string, coreV2Dir string, stats overflowWorkspaceStats, err error) {
	topo := overflowTopology()
	repos = make(map[string]string, len(topo))
	writeRepo := func(id string, files map[string]string) error {
		dir := filepath.Join(root, id)
		for rel, content := range files {
			if strings.HasSuffix(rel, ".go") {
				stats.Files++
				stats.Bytes += len(content)
			}
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				return err
			}
		}
		if err := initScaleGitWithTag(dir, "v1.0.0"); err != nil {
			return err
		}
		repos[id] = dir
		return nil
	}

	// 1. core-idl baseline v1.0.0 + target v1.1.0
	if err := writeRepo("core-idl", map[string]string{
		"go.mod": "module example.com/overflow/core-idl\n\ngo 1.25.0\n",
		"types/context.go": `package types

import "fmt"

type ErrorCode string

const (
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
	CodeConflict        ErrorCode = "CONFLICT"
	CodeNotFound        ErrorCode = "NOT_FOUND"
	CodeUnavailable     ErrorCode = "UNAVAILABLE"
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
		return nil, "", stats, err
	}

	coreV2Dir = filepath.Join(root, ".core-idl-v2")
	for rel, content := range map[string]string{
		"go.mod": "module example.com/overflow/core-idl\n\ngo 1.25.0\n",
		"types/context.go": `package types

import "fmt"

type ErrorCode string

const (
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
	CodeConflict        ErrorCode = "CONFLICT"
	CodeNotFound        ErrorCode = "NOT_FOUND"
	CodeUnavailable     ErrorCode = "UNAVAILABLE"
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
			return nil, "", stats, err
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			return nil, "", stats, err
		}
	}

	// 2. shared-sdk (multi-package SDK: client, middleware, retry, telemetry)
	if err := writeRepo("shared-sdk", overflowSharedSDKFiles()); err != nil {
		return nil, "", stats, err
	}

	// 3. 4 large multi-package services (13 Go files each across api, service, worker, audit, domain, store, metrics)
	services := []overflowServiceDef{
		{
			RepoID:       "orders-svc",
			DomainNoun:   "Order",
			ItemField:    "OrderID",
			CategoryTag:  "ecommerce.orders",
			MetricPrefix: "orders",
			ExtraFields:  []string{"CustomerID", "Channel", "CouponCode"},
			States:       []string{"draft", "confirmed", "allocated", "completed", "cancelled"},
			RuleDesc:     "order subtotal, discount cap, and line-item validation",
		},
		{
			RepoID:       "payments-svc",
			DomainNoun:   "Charge",
			ItemField:    "ChargeID",
			CategoryTag:  "fintech.payments",
			MetricPrefix: "payments",
			ExtraFields:  []string{"MerchantID", "CardBrand", "CaptureMode"},
			States:       []string{"pending", "authorized", "captured", "settled", "refunded"},
			RuleDesc:     "charge authorization limits, currency normalization, and idempotency key checks",
		},
		{
			RepoID:       "shipping-svc",
			DomainNoun:   "Parcel",
			ItemField:    "ParcelID",
			CategoryTag:  "logistics.shipping",
			MetricPrefix: "shipping",
			ExtraFields:  []string{"WarehouseID", "CarrierCode", "ServiceTier"},
			States:       []string{"labeled", "manifested", "in_transit", "out_for_delivery", "delivered"},
			RuleDesc:     "parcel dimensional weight, carrier zone pricing, and customs manifest checks",
		},
		{
			RepoID:       "catalog-svc",
			DomainNoun:   "Listing",
			ItemField:    "ListingID",
			CategoryTag:  "merchandising.catalog",
			MetricPrefix: "catalog",
			ExtraFields:  []string{"SellerID", "Department", "RegionCode"},
			States:       []string{"staging", "indexed", "published", "suspended", "archived"},
			RuleDesc:     "SKU uniqueness, attribute schema compliance, and regional visibility rules",
		},
		{
			RepoID:       "inventory-svc",
			DomainNoun:   "Allocation",
			ItemField:    "AllocationID",
			CategoryTag:  "warehouse.inventory",
			MetricPrefix: "inventory",
			ExtraFields:  []string{"FacilityID", "BinCode", "LotNumber"},
			States:       []string{"requested", "reserved", "picked", "dispatched", "released"},
			RuleDesc:     "warehouse bin capacity, lot expiry, and reservation ceiling rules",
		},
		{
			RepoID:       "notify-svc",
			DomainNoun:   "Dispatch",
			ItemField:    "DispatchID",
			CategoryTag:  "comms.notify",
			MetricPrefix: "notify",
			ExtraFields:  []string{"RecipientID", "TemplateKey", "ProviderTag"},
			States:       []string{"queued", "rendered", "sent", "delivered", "suppressed"},
			RuleDesc:     "template variable checks, rate quota compliance, and channel fallback rules",
		},
	}
	for _, svc := range services {
		if err := writeRepo(svc.RepoID, buildLargeServiceRepo(svc)); err != nil {
			return nil, "", stats, err
		}
	}
	return repos, coreV2Dir, stats, nil
}

func overflowSharedSDKFiles() map[string]string {
	return map[string]string{
		"go.mod": "module example.com/overflow/shared-sdk\n\ngo 1.25.0\n\nrequire example.com/overflow/core-idl v1.0.0\n",
		"client/client.go": `package client

import (
	"fmt"
	"strings"

	"example.com/overflow/core-idl/types"
)

type Envelope struct {
	Operation string
	Caller    string
	TraceID   string
	Payload   string
	Headers   map[string]string
}

type Client struct {
	ServiceName string
	DefaultMeta map[string]string
}

func New(serviceName string) *Client {
	return &Client{
		ServiceName: serviceName,
		DefaultMeta: map[string]string{"sdk": "shared-sdk/v1"},
	}
}

func (c *Client) Dispatch(rctx types.RequestContext, op, payload string) (Envelope, error) {
	if strings.TrimSpace(op) == "" {
		return Envelope{}, types.NewError(types.CodeInvalidArgument, "operation is required")
	}
	if strings.TrimSpace(rctx.TraceID) == "" {
		return Envelope{}, types.NewError(types.CodeInvalidArgument, "trace_id is required")
	}
	hdrs := make(map[string]string, len(c.DefaultMeta)+2)
	for k, v := range c.DefaultMeta {
		hdrs[k] = v
	}
	hdrs["x-trace-id"] = rctx.TraceID
	hdrs["x-caller"] = rctx.Caller
	return Envelope{
		Operation: op,
		Caller:    rctx.Caller,
		TraceID:   rctx.TraceID,
		Payload:   fmt.Sprintf("%s:%s", op, payload),
		Headers:   hdrs,
	}, nil
}

func Dispatch(rctx types.RequestContext, op, payload string) (Envelope, error) {
	return New(rctx.Caller).Dispatch(rctx, op, payload)
}
`,
		"middleware/auth.go": `package middleware

import (
	"strings"

	"example.com/overflow/core-idl/types"
)

type HeaderMap map[string]string

// ExtractContext parses incoming RPC metadata headers into a RequestContext.
func ExtractContext(headers HeaderMap, fallbackCaller string) (types.RequestContext, error) {
	traceID := strings.TrimSpace(headers["x-trace-id"])
	if traceID == "" {
		return types.RequestContext{}, types.NewError(types.CodeInvalidArgument, "missing x-trace-id header")
	}
	caller := strings.TrimSpace(headers["x-caller"])
	if caller == "" {
		caller = fallbackCaller
	}
	return types.RequestContext{
		TraceID: traceID,
		Caller:  caller,
	}, nil
}

// ValidateCaller ensures the caller matches an allowed service prefix.
func ValidateCaller(rctx types.RequestContext, allowedPrefixes []string) error {
	if len(allowedPrefixes) == 0 {
		return nil
	}
	for _, p := range allowedPrefixes {
		if strings.HasPrefix(rctx.Caller, p) {
			return nil
		}
	}
	return types.NewError(types.CodeUnauthorized, "caller not permitted: "+rctx.Caller)
}
`,
		"retry/policy.go": `package retry

import (
	"time"

	"example.com/overflow/core-idl/types"
)

type Policy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

func DefaultPolicy() Policy {
	return Policy{MaxAttempts: 3, BaseDelay: 50 * time.Millisecond, MaxDelay: 500 * time.Millisecond}
}

func ShouldRetry(err error, attempt int, p Policy) bool {
	if err == nil || attempt >= p.MaxAttempts {
		return false
	}
	rpcErr, ok := err.(*types.RPCError)
	if !ok {
		return false
	}
	return rpcErr.Code == types.CodeUnavailable
}

func Backoff(attempt int, p Policy) time.Duration {
	if attempt <= 0 {
		return p.BaseDelay
	}
	d := p.BaseDelay << min(attempt, 6)
	if d > p.MaxDelay {
		return p.MaxDelay
	}
	return d
}
`,
		"telemetry/spans.go": `package telemetry

import (
	"fmt"
	"sync"

	"example.com/overflow/core-idl/types"
)

type Span struct {
	TraceID   string
	Caller    string
	Operation string
	Status    string
}

type Recorder struct {
	mu    sync.Mutex
	spans []Span
}

func (r *Recorder) Record(rctx types.RequestContext, op string, err error) Span {
	status := "ok"
	if err != nil {
		status = fmt.Sprintf("err:%v", err)
	}
	sp := Span{TraceID: rctx.TraceID, Caller: rctx.Caller, Operation: op, Status: status}
	r.mu.Lock()
	r.spans = append(r.spans, sp)
	r.mu.Unlock()
	return sp
}

func (r *Recorder) Snapshot() []Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Span, len(r.spans))
	copy(out, r.spans)
	return out
}
`,
		"client/client_test.go": `package client

import (
	"testing"

	"example.com/overflow/core-idl/types"
)

func TestDispatchAndHeaders(t *testing.T) {
	env, err := Dispatch(types.RequestContext{TraceID: "tr-1", Caller: "orders-svc"}, "order.create", "ord-9")
	if err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}
	if env.Payload != "order.create:ord-9" || env.Headers["x-trace-id"] != "tr-1" {
		t.Fatalf("unexpected envelope: %+v", env)
	}
}

func TestDispatchValidationError(t *testing.T) {
	_, err := Dispatch(types.RequestContext{TraceID: "tr-1", Caller: "orders-svc"}, "", "x")
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %v", err)
	}
}
`,
		"middleware/auth_test.go": `package middleware

import (
	"testing"

	"example.com/overflow/core-idl/types"
)

func TestExtractContext(t *testing.T) {
	rctx, err := ExtractContext(HeaderMap{"x-trace-id": "tr-9", "x-caller": "orders-svc"}, "default")
	if err != nil {
		t.Fatalf("ExtractContext failed: %v", err)
	}
	if rctx.TraceID != "tr-9" || rctx.Caller != "orders-svc" {
		t.Fatalf("unexpected ctx: %+v", rctx)
	}
	if err := ValidateCaller(rctx, []string{"orders-"}); err != nil {
		t.Fatalf("ValidateCaller failed: %v", err)
	}
}

func TestExtractContextMissingTrace(t *testing.T) {
	_, err := ExtractContext(HeaderMap{}, "default")
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %v", err)
	}
}
`,
	}
}

type overflowServiceDef struct {
	RepoID       string
	DomainNoun   string
	ItemField    string
	CategoryTag  string
	MetricPrefix string
	ExtraFields  []string
	States       []string
	RuleDesc     string
}

// buildLargeServiceRepo generates 13 realistic Go source & test files (~28-34 KiB)
// across 6 subpackages (domain, store, metrics, audit, service, worker, api).
// 7 files directly reference core-idl/shared-sdk types and require coordinated updates,
// while 6 files implement genuine domain models, state transitions, in-memory storage,
// and metrics counters so multi-file navigation mirrors real Go microservices.
func buildLargeServiceRepo(s overflowServiceDef) map[string]string {
	mod := "example.com/overflow/" + s.RepoID
	noun := s.DomainNoun
	itemField := s.ItemField
	f0, f1, f2 := s.ExtraFields[0], s.ExtraFields[1], s.ExtraFields[2]
	st0, st1, st2, st3, st4 := s.States[0], s.States[1], s.States[2], s.States[3], s.States[4]

	return map[string]string{
		"go.mod": fmt.Sprintf(`module %s

go 1.25.0

require (
	example.com/overflow/core-idl v1.0.0
	example.com/overflow/shared-sdk v1.0.0
)
`, mod),

		// 1. domain/model.go (supporting domain model + rich value objects)
		"domain/model.go": fmt.Sprintf(`package domain

import (
	"fmt"
	"strings"
	"time"
)

// LifecycleState enumerates valid states for %s records in %s.
type LifecycleState string

const (
	StateInitial   LifecycleState = %q
	StateActive    LifecycleState = %q
	StateCommitted LifecycleState = %q
	StateCompleted LifecycleState = %q
	StateArchived  LifecycleState = %q
)

// LineAttribute represents a typed key/value domain tag attached to a %s.
type LineAttribute struct {
	Key   string
	Value string
}

// %sRecord is the canonical aggregate stored and validated by %s.
type %sRecord struct {
	%s          string
	TenantID    string
	TraceID     string
	%s          string
	%s          string
	%s          string
	AmountCents int64
	Currency    string
	State       LifecycleState
	Revision    int
	Tags        []LineAttribute
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

func (r %sRecord) Fingerprint() string {
	return fmt.Sprintf("%s:%%s:%%s:%%d:%%s:v%%d", r.%s, r.Currency, r.AmountCents, r.State, r.Revision)
}

func (r %sRecord) TagValue(key string) (string, bool) {
	for _, t := range r.Tags {
		if strings.EqualFold(t.Key, key) {
			return t.Value, true
		}
	}
	return "", false
}

func (r *%sRecord) UpsertTag(key, val string) {
	for i := range r.Tags {
		if strings.EqualFold(r.Tags[i].Key, key) {
			r.Tags[i].Value = val
			return
		}
	}
	r.Tags = append(r.Tags, LineAttribute{Key: key, Value: val})
}

// SummarySnapshot provides an immutable read-model projection for reporting.
type SummarySnapshot struct {
	TotalRecords int
	TotalCents   int64
	ByState      map[LifecycleState]int
	ByCurrency   map[string]int64
}

func Summarize(records []%sRecord) SummarySnapshot {
	snap := SummarySnapshot{
		TotalRecords: len(records),
		ByState:      make(map[LifecycleState]int),
		ByCurrency:   make(map[string]int64),
	}
	for _, rec := range records {
		snap.TotalCents += rec.AmountCents
		snap.ByState[rec.State]++
		snap.ByCurrency[rec.Currency] += rec.AmountCents
	}
	return snap
}
`, noun, s.RepoID, st0, st1, st2, st3, st4, noun, noun, s.RepoID, noun, itemField, f0, f1, f2, noun, s.CategoryTag, itemField, noun, noun, noun),

		// 2. domain/rules.go (domain validation, state machine & pricing/normalization rules)
		"domain/rules.go": fmt.Sprintf(`package domain

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

var (
	ErrEmptyIdentifier   = errors.New("identifier must not be empty")
	ErrNegativeAmount    = errors.New("amount must be strictly positive")
	ErrUnsupportedCurr   = errors.New("unsupported ISO currency code")
	ErrInvalidTransition = errors.New("illegal lifecycle state transition")
	ErrExcessiveAmount   = errors.New("amount exceeds single-record policy ceiling")
)

const MaxSingleRecordCents int64 = 50_000_000

var supportedCurrencies = []string{"USD", "EUR", "GBP", "JPY", "SGD"}

var allowedTransitions = map[LifecycleState][]LifecycleState{
	StateInitial:   {StateActive, StateArchived},
	StateActive:    {StateCommitted, StateArchived},
	StateCommitted: {StateCompleted, StateArchived},
	StateCompleted: {StateArchived},
	StateArchived:  {},
}

// NormalizeCurrency uppercases and checks currency compliance for %s.
func NormalizeCurrency(raw string) (string, error) {
	c := strings.ToUpper(strings.TrimSpace(raw))
	if !slices.Contains(supportedCurrencies, c) {
		return "", fmt.Errorf("%%w: %%q", ErrUnsupportedCurr, raw)
	}
	return c, nil
}

// ValidateRecord checks domain invariants (%s).
func ValidateRecord(r %sRecord) error {
	if strings.TrimSpace(r.%s) == "" {
		return fmt.Errorf("%%w: %s", ErrEmptyIdentifier)
	}
	if strings.TrimSpace(r.%s) == "" {
		return fmt.Errorf("%%w: %s", ErrEmptyIdentifier)
	}
	if r.AmountCents <= 0 {
		return ErrNegativeAmount
	}
	if r.AmountCents > MaxSingleRecordCents {
		return fmt.Errorf("%%w: %%d > %%d", ErrExcessiveAmount, r.AmountCents, MaxSingleRecordCents)
	}
	if _, err := NormalizeCurrency(r.Currency); err != nil {
		return err
	}
	return nil
}

// CanTransition reports whether moving from -> to obeys the %s state machine.
func CanTransition(from, to LifecycleState) bool {
	nexts, ok := allowedTransitions[from]
	if !ok {
		return false
	}
	return slices.Contains(nexts, to)
}

// ApplyTransition advances state and increments revision monotonically.
func ApplyTransition(r *%sRecord, to LifecycleState) error {
	if !CanTransition(r.State, to) {
		return fmt.Errorf("%%w: %%s -> %%s", ErrInvalidTransition, r.State, to)
	}
	r.State = to
	r.Revision++
	return nil
}

// ComputeFeeBps calculates platform processing fee in cents with rounding.
func ComputeFeeBps(amountCents int64, bps int64) int64 {
	if amountCents <= 0 || bps <= 0 {
		return 0
	}
	return (amountCents*bps + 5000) / 10000
}
`, s.RepoID, s.RuleDesc, noun, itemField, itemField, f0, f0, noun, noun),

		// 3. domain/rules_test.go
		"domain/rules_test.go": fmt.Sprintf(`package domain

import "testing"

func TestValidateAndTransitions(t *testing.T) {
	rec := %sRecord{
		%s:          "id-100",
		%s:          "owner-1",
		AmountCents: 12500,
		Currency:    "USD",
		State:       StateInitial,
	}
	if err := ValidateRecord(rec); err != nil {
		t.Fatalf("expected valid record: %%v", err)
	}
	if err := ApplyTransition(&rec, StateActive); err != nil {
		t.Fatalf("transition initial->active failed: %%v", err)
	}
	if err := ApplyTransition(&rec, StateCompleted); err == nil {
		t.Fatal("expected skipping committed state to fail")
	}
	if fee := ComputeFeeBps(10000, 250); fee != 250 {
		t.Fatalf("unexpected fee: %%d", fee)
	}
}
`, noun, itemField, f0),

		// 4. store/memory.go (thread-safe repository with optimistic revision locking)
		"store/memory.go": fmt.Sprintf(`package store

import (
	"errors"
	"slices"
	"sort"
	"sync"
	"time"

	"%s/domain"
)

var (
	ErrAlreadyExists    = errors.New("record already exists")
	ErrNotFound         = errors.New("record not found")
	ErrRevisionConflict = errors.New("optimistic revision conflict")
)

type MemoryStore struct {
	mu      sync.RWMutex
	records map[string]domain.%sRecord
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{records: make(map[string]domain.%sRecord)}
}

func (s *MemoryStore) Insert(rec domain.%sRecord) (domain.%sRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.records[rec.%s]; exists {
		return domain.%sRecord{}, ErrAlreadyExists
	}
	now := time.Now().UTC()
	rec.CreatedAt = now
	rec.UpdatedAt = now
	if rec.Revision == 0 {
		rec.Revision = 1
	}
	cp := cloneRecord(rec)
	s.records[rec.%s] = cp
	return cloneRecord(cp), nil
}

func (s *MemoryStore) Update(rec domain.%sRecord, expectedRev int) (domain.%sRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.records[rec.%s]
	if !ok {
		return domain.%sRecord{}, ErrNotFound
	}
	if cur.Revision != expectedRev {
		return domain.%sRecord{}, ErrRevisionConflict
	}
	rec.CreatedAt = cur.CreatedAt
	rec.UpdatedAt = time.Now().UTC()
	rec.Revision = cur.Revision + 1
	cp := cloneRecord(rec)
	s.records[rec.%s] = cp
	return cloneRecord(cp), nil
}

func (s *MemoryStore) Get(id string) (domain.%sRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.records[id]
	if !ok {
		return domain.%sRecord{}, ErrNotFound
	}
	return cloneRecord(rec), nil
}

func (s *MemoryStore) ListByState(state domain.LifecycleState) []domain.%sRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []domain.%sRecord
	for _, r := range s.records {
		if state == "" || r.State == state {
			out = append(out, cloneRecord(r))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].%s < out[j].%s })
	return out
}

func cloneRecord(in domain.%sRecord) domain.%sRecord {
	cp := in
	cp.Tags = slices.Clone(in.Tags)
	return cp
}
`, mod, noun, noun, noun, noun, itemField, noun, itemField, noun, noun, itemField, noun, noun, itemField, noun, noun, noun, noun, itemField, itemField, noun, noun),

		// 5. metrics/counters.go
		"metrics/counters.go": fmt.Sprintf(`package metrics

import (
	"fmt"
	"sync"
)

type Registry struct {
	mu       sync.Mutex
	prefix   string
	counters map[string]int64
}

func NewRegistry() *Registry {
	return &Registry{
		prefix:   %q,
		counters: make(map[string]int64),
	}
}

func (r *Registry) Inc(name string, delta int64) {
	r.mu.Lock()
	r.counters[r.prefix+"."+name] += delta
	r.mu.Unlock()
}

func (r *Registry) Value(name string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counters[r.prefix+"."+name]
}

func (r *Registry) SnapshotString() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprintf("prefix=%%s keys=%%d", r.prefix, len(r.counters))
}
`, s.MetricPrefix),

		// 6. store/memory_test.go
		"store/memory_test.go": fmt.Sprintf(`package store

import (
	"testing"

	"%s/domain"
)

func TestMemoryStoreCRUDAndOptimisticLock(t *testing.T) {
	st := NewMemoryStore()
	rec, err := st.Insert(domain.%sRecord{%s: "r-1", %s: "u-1", AmountCents: 500, Currency: "USD", State: domain.StateInitial})
	if err != nil {
		t.Fatalf("Insert failed: %%v", err)
	}
	if rec.Revision != 1 {
		t.Fatalf("expected rev 1, got %%d", rec.Revision)
	}
	rec.AmountCents = 750
	if _, err := st.Update(rec, 99); err != ErrRevisionConflict {
		t.Fatalf("expected conflict, got %%v", err)
	}
	updated, err := st.Update(rec, 1)
	if err != nil || updated.Revision != 2 {
		t.Fatalf("Update failed: rec=%%+v err=%%v", updated, err)
	}
}
`, mod, noun, itemField, f0),

		// 7. audit/reporter.go (AFFECTED: uses types.RequestContext, types.NewError, client.Dispatch, telemetry.Recorder)
		"audit/reporter.go": fmt.Sprintf(`package audit

import (
	"fmt"

	"example.com/overflow/core-idl/types"
	"example.com/overflow/shared-sdk/client"
	"example.com/overflow/shared-sdk/telemetry"
	"%s/domain"
)

type Report struct {
	Category    string
	Fingerprint string
	Envelope    client.Envelope
}

type Reporter struct {
	sdk      *client.Client
	recorder *telemetry.Recorder
}

func NewReporter() *Reporter {
	return &Reporter{
		sdk:      client.New(%q),
		recorder: &telemetry.Recorder{},
	}
}

// Emit publishes a compliance audit envelope for a domain record change.
func (r *Reporter) Emit(rctx types.RequestContext, action string, rec domain.%sRecord) (Report, error) {
	if action == "" {
		return Report{}, types.NewError(types.CodeInvalidArgument, "audit action is required")
	}
	payload := fmt.Sprintf("%%s|%%s|%%d", action, rec.Fingerprint(), rec.AmountCents)
	env, err := r.sdk.Dispatch(rctx, %q+"."+action, payload)
	r.recorder.Record(rctx, %q+"."+action, err)
	if err != nil {
		return Report{}, err
	}
	return Report{
		Category:    %q,
		Fingerprint: rec.Fingerprint(),
		Envelope:    env,
	}, nil
}

func (r *Reporter) SpanCount() int {
	return len(r.recorder.Snapshot())
}
`, mod, s.RepoID, noun, s.CategoryTag, s.CategoryTag, s.CategoryTag),

		// 8. audit/reporter_test.go (AFFECTED)
		"audit/reporter_test.go": fmt.Sprintf(`package audit

import (
	"testing"

	"example.com/overflow/core-idl/types"
	"%s/domain"
)

func TestEmitAuditReport(t *testing.T) {
	rep := NewReporter()
	rec := domain.%sRecord{%s: "a-1", %s: "o-1", AmountCents: 900, Currency: "USD", State: domain.StateActive, Revision: 1}
	out, err := rep.Emit(types.RequestContext{TraceID: "tr-aud", Caller: %q}, "created", rec)
	if err != nil {
		t.Fatalf("Emit failed: %%v", err)
	}
	if out.Category != %q || rep.SpanCount() != 1 {
		t.Fatalf("unexpected report: %%+v spans=%%d", out, rep.SpanCount())
	}
}

func TestEmitAuditEmptyAction(t *testing.T) {
	rep := NewReporter()
	_, err := rep.Emit(types.RequestContext{TraceID: "tr-aud", Caller: %q}, "", domain.%sRecord{})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %%v", err)
	}
}
`, mod, noun, itemField, f0, s.RepoID, s.CategoryTag, s.RepoID, noun),

		// 9. service/processor.go (AFFECTED: core workflow tying domain, store, audit, metrics, core-idl, shared-sdk)
		"service/processor.go": fmt.Sprintf(`package service

import (
	"errors"
	"fmt"

	"example.com/overflow/core-idl/types"
	"%s/audit"
	"%s/domain"
	"%s/metrics"
	"%s/store"
)

type CreateInput struct {
	%s          string
	TenantID    string
	%s          string
	%s          string
	%s          string
	AmountCents int64
	Currency    string
}

type Processor struct {
	store    *store.MemoryStore
	auditor  *audit.Reporter
	metrics  *metrics.Registry
	feeBps   int64
}

func NewProcessor(st *store.MemoryStore, aud *audit.Reporter, met *metrics.Registry) *Processor {
	return &Processor{store: st, auditor: aud, metrics: met, feeBps: 150}
}

// Create validates input, stores a new %s record, and emits an audit envelope.
func (p *Processor) Create(rctx types.RequestContext, in CreateInput) (domain.%sRecord, audit.Report, error) {
	curr, err := domain.NormalizeCurrency(in.Currency)
	if err != nil {
		p.metrics.Inc("create.invalid_currency", 1)
		return domain.%sRecord{}, audit.Report{}, types.NewError(types.CodeInvalidArgument, err.Error())
	}
	rec := domain.%sRecord{
		%s:          in.%s,
		TenantID:    in.TenantID,
		TraceID:     rctx.TraceID,
		%s:          in.%s,
		%s:          in.%s,
		%s:          in.%s,
		AmountCents: in.AmountCents,
		Currency:    curr,
		State:       domain.StateInitial,
	}
	if err := domain.ValidateRecord(rec); err != nil {
		p.metrics.Inc("create.validation_error", 1)
		return domain.%sRecord{}, audit.Report{}, types.NewError(types.CodeInvalidArgument, err.Error())
	}
	fee := domain.ComputeFeeBps(rec.AmountCents, p.feeBps)
	rec.UpsertTag("fee_cents", fmt.Sprintf("%%d", fee))

	stored, err := p.store.Insert(rec)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return domain.%sRecord{}, audit.Report{}, types.NewError(types.CodeConflict, "duplicate record: "+in.%s)
		}
		return domain.%sRecord{}, audit.Report{}, types.NewError(types.CodeUnavailable, err.Error())
	}
	rep, err := p.auditor.Emit(rctx, "create", stored)
	if err != nil {
		return domain.%sRecord{}, audit.Report{}, err
	}
	p.metrics.Inc("create.ok", 1)
	return stored, rep, nil
}

// Advance moves an existing %s record to the target lifecycle state.
func (p *Processor) Advance(rctx types.RequestContext, id string, next domain.LifecycleState) (domain.%sRecord, audit.Report, error) {
	cur, err := p.store.Get(id)
	if err != nil {
		return domain.%sRecord{}, audit.Report{}, types.NewError(types.CodeNotFound, "record not found: "+id)
	}
	prevRev := cur.Revision
	if err := domain.ApplyTransition(&cur, next); err != nil {
		return domain.%sRecord{}, audit.Report{}, types.NewError(types.CodeConflict, err.Error())
	}
	cur.Revision = prevRev
	updated, err := p.store.Update(cur, prevRev)
	if err != nil {
		return domain.%sRecord{}, audit.Report{}, types.NewError(types.CodeConflict, err.Error())
	}
	rep, err := p.auditor.Emit(rctx, "advance_"+string(next), updated)
	if err != nil {
		return domain.%sRecord{}, audit.Report{}, err
	}
	p.metrics.Inc("advance.ok", 1)
	return updated, rep, nil
}
`, mod, mod, mod, mod, itemField, f0, f1, f2, noun, noun, noun, noun, itemField, itemField, f0, f0, f1, f1, f2, f2, noun, noun, itemField, noun, noun, noun, noun, noun, noun, noun, noun),

		// 10. service/processor_test.go (AFFECTED)
		"service/processor_test.go": fmt.Sprintf(`package service

import (
	"testing"

	"example.com/overflow/core-idl/types"
	"%s/audit"
	"%s/domain"
	"%s/metrics"
	"%s/store"
)

func TestProcessorCreateAndAdvance(t *testing.T) {
	st := store.NewMemoryStore()
	aud := audit.NewReporter()
	met := metrics.NewRegistry()
	proc := NewProcessor(st, aud, met)

	rctx := types.RequestContext{TraceID: "tr-proc-1", Caller: %q}
	rec, rep, err := proc.Create(rctx, CreateInput{
		%s:          "item-1",
		TenantID:    "tenant-alpha",
		%s:          "owner-7",
		%s:          "attr-a",
		%s:          "attr-b",
		AmountCents: 4200,
		Currency:    "usd",
	})
	if err != nil {
		t.Fatalf("Create failed: %%v", err)
	}
	if rec.Currency != "USD" || rep.Envelope.TraceID != "tr-proc-1" {
		t.Fatalf("unexpected create output: rec=%%+v rep=%%+v", rec, rep)
	}

	adv, _, err := proc.Advance(rctx, "item-1", domain.StateActive)
	if err != nil || adv.State != domain.StateActive || adv.Revision != 2 {
		t.Fatalf("Advance failed: rec=%%+v err=%%v", adv, err)
	}
	if met.Value("create.ok") != 1 || met.Value("advance.ok") != 1 {
		t.Fatalf("unexpected metrics: create=%%d advance=%%d", met.Value("create.ok"), met.Value("advance.ok"))
	}
}

func TestProcessorDuplicateConflict(t *testing.T) {
	proc := NewProcessor(store.NewMemoryStore(), audit.NewReporter(), metrics.NewRegistry())
	rctx := types.RequestContext{TraceID: "tr-dup", Caller: %q}
	in := CreateInput{%s: "dup-1", TenantID: "t1", %s: "o1", AmountCents: 100, Currency: "EUR"}
	if _, _, err := proc.Create(rctx, in); err != nil {
		t.Fatalf("first create failed: %%v", err)
	}
	if _, _, err := proc.Create(rctx, in); err == nil {
		t.Fatal("expected duplicate conflict")
	} else if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeConflict {
		t.Fatalf("expected CodeConflict, got %%v", err)
	}
}
`, mod, mod, mod, mod, s.RepoID, itemField, f0, f1, f2, s.RepoID, itemField, f0),

		// 11. worker/batch.go (AFFECTED: background reconciler creating per-item RequestContext)
		"worker/batch.go": fmt.Sprintf(`package worker

import (
	"fmt"

	"example.com/overflow/core-idl/types"
	"%s/domain"
	"%s/service"
)

type BatchSummary struct {
	Attempted int
	Succeeded int
	FailedIDs []string
}

type Reconciler struct {
	proc   *service.Processor
	caller string
}

func NewReconciler(proc *service.Processor) *Reconciler {
	return &Reconciler{proc: proc, caller: %q + "-worker"}
}

// ProcessBatch creates a slice of inputs and advances valid items to StateActive.
func (r *Reconciler) ProcessBatch(tracePrefix string, items []service.CreateInput) (BatchSummary, error) {
	if tracePrefix == "" {
		return BatchSummary{}, types.NewError(types.CodeInvalidArgument, "trace prefix is required")
	}
	sum := BatchSummary{Attempted: len(items)}
	for idx, item := range items {
		rctx := types.RequestContext{
			TraceID: fmt.Sprintf("%%s-%%03d", tracePrefix, idx),
			Caller:  r.caller,
		}
		rec, _, err := r.proc.Create(rctx, item)
		if err != nil {
			sum.FailedIDs = append(sum.FailedIDs, item.%s)
			continue
		}
		if _, _, err := r.proc.Advance(rctx, rec.%s, domain.StateActive); err != nil {
			sum.FailedIDs = append(sum.FailedIDs, item.%s)
			continue
		}
		sum.Succeeded++
	}
	return sum, nil
}
`, mod, mod, s.RepoID, itemField, itemField, itemField),

		// 12. api/handler.go (AFFECTED: extracts context via middleware, invokes Processor, maps errors)
		"api/handler.go": fmt.Sprintf(`package api

import (
	"fmt"

	"example.com/overflow/core-idl/types"
	"example.com/overflow/shared-sdk/middleware"
	"%s/domain"
	"%s/service"
)

type RequestDTO struct {
	Headers     middleware.HeaderMap
	%s          string
	TenantID    string
	%s          string
	%s          string
	%s          string
	AmountCents int64
	Currency    string
}

type ResponseDTO struct {
	Status      int
	Fingerprint string
	AuditTrace  string
	ErrorMsg    string
}

type Handler struct {
	proc            *service.Processor
	allowedPrefixes []string
}

func NewHandler(proc *service.Processor, allowedPrefixes []string) *Handler {
	return &Handler{proc: proc, allowedPrefixes: allowedPrefixes}
}

func (h *Handler) HandleCreate(req RequestDTO) ResponseDTO {
	rctx, err := middleware.ExtractContext(req.Headers, %q)
	if err != nil {
		return mapError(err)
	}
	if err := middleware.ValidateCaller(rctx, h.allowedPrefixes); err != nil {
		return mapError(err)
	}
	rec, rep, err := h.proc.Create(rctx, service.CreateInput{
		%s:          req.%s,
		TenantID:    req.TenantID,
		%s:          req.%s,
		%s:          req.%s,
		%s:          req.%s,
		AmountCents: req.AmountCents,
		Currency:    req.Currency,
	})
	if err != nil {
		return mapError(err)
	}
	return ResponseDTO{
		Status:      201,
		Fingerprint: rec.Fingerprint(),
		AuditTrace:  rep.Envelope.TraceID,
	}
}

func (h *Handler) HandleAdvance(headers middleware.HeaderMap, id string, next domain.LifecycleState) ResponseDTO {
	rctx, err := middleware.ExtractContext(headers, %q)
	if err != nil {
		return mapError(err)
	}
	rec, rep, err := h.proc.Advance(rctx, id, next)
	if err != nil {
		return mapError(err)
	}
	return ResponseDTO{
		Status:      200,
		Fingerprint: rec.Fingerprint(),
		AuditTrace:  rep.Envelope.TraceID,
	}
}

func mapError(err error) ResponseDTO {
	rpcErr, ok := err.(*types.RPCError)
	if !ok {
		return ResponseDTO{Status: 500, ErrorMsg: fmt.Sprintf("internal: %%v", err)}
	}
	switch rpcErr.Code {
	case types.CodeInvalidArgument:
		return ResponseDTO{Status: 400, ErrorMsg: rpcErr.Error()}
	case types.CodeUnauthorized:
		return ResponseDTO{Status: 401, ErrorMsg: rpcErr.Error()}
	case types.CodeNotFound:
		return ResponseDTO{Status: 404, ErrorMsg: rpcErr.Error()}
	case types.CodeConflict:
		return ResponseDTO{Status: 409, ErrorMsg: rpcErr.Error()}
	default:
		return ResponseDTO{Status: 503, ErrorMsg: rpcErr.Error()}
	}
}
`, mod, mod, itemField, f0, f1, f2, s.RepoID, itemField, itemField, f0, f0, f1, f1, f2, f2, s.RepoID),

		// 13. api/handler_test.go (AFFECTED: tests handler + worker batch end-to-end)
		"api/handler_test.go": fmt.Sprintf(`package api

import (
	"testing"

	"example.com/overflow/shared-sdk/middleware"
	"%s/audit"
	"%s/domain"
	"%s/metrics"
	"%s/service"
	"%s/store"
	"%s/worker"
)

func TestHandlerCreateAdvanceAndWorkerBatch(t *testing.T) {
	proc := service.NewProcessor(store.NewMemoryStore(), audit.NewReporter(), metrics.NewRegistry())
	h := NewHandler(proc, []string{"gateway-"})

	hdrs := middleware.HeaderMap{
		"x-trace-id":  "tr-api-1",
		"x-caller":    "gateway-edge",
		"x-tenant-id": "tenant-prod",
	}
	resp := h.HandleCreate(RequestDTO{
		Headers:     hdrs,
		%s:          "api-1",
		TenantID:    "tenant-prod",
		%s:          "cust-9",
		AmountCents: 3300,
		Currency:    "USD",
	})
	if resp.Status != 201 || resp.AuditTrace != "tr-api-1" {
		t.Fatalf("unexpected create response: %%+v", resp)
	}
	adv := h.HandleAdvance(hdrs, "api-1", domain.StateActive)
	if adv.Status != 200 {
		t.Fatalf("unexpected advance response: %%+v", adv)
	}

	rec := worker.NewReconciler(proc)
	sum, err := rec.ProcessBatch("tr-batch", []service.CreateInput{
		{%s: "b-1", TenantID: "tenant-prod", %s: "cust-1", AmountCents: 1100, Currency: "EUR"},
		{%s: "b-2", TenantID: "tenant-prod", %s: "cust-2", AmountCents: 2200, Currency: "GBP"},
	})
	if err != nil || sum.Succeeded != 2 {
		t.Fatalf("unexpected batch summary: %%+v err=%%v", sum, err)
	}
}

func TestHandlerUnauthorizedCaller(t *testing.T) {
	proc := service.NewProcessor(store.NewMemoryStore(), audit.NewReporter(), metrics.NewRegistry())
	h := NewHandler(proc, []string{"gateway-"})
	resp := h.HandleCreate(RequestDTO{
		Headers:     middleware.HeaderMap{"x-trace-id": "tr-unauth", "x-caller": "rogue", "x-tenant-id": "t1"},
		%s:          "api-2",
		TenantID:    "t1",
		%s:          "c1",
		AmountCents: 100,
		Currency:    "USD",
	})
	if resp.Status != 401 {
		t.Fatalf("expected 401, got %%+v", resp)
	}
}
`, mod, mod, mod, mod, mod, mod, itemField, f0, itemField, f0, itemField, f0, itemField, f0),
	}
}

func aggregateOverflowArms(trials []OverflowTrial) []OverflowArmSummary {
	var order []string
	grouped := map[string][]OverflowTrial{}
	for _, tr := range trials {
		if _, ok := grouped[tr.Arm]; !ok {
			order = append(order, tr.Arm)
		}
		grouped[tr.Arm] = append(grouped[tr.Arm], tr)
	}
	var out []OverflowArmSummary
	for _, arm := range order {
		ts := grouped[arm]
		s := OverflowArmSummary{Arm: arm, Trials: len(ts)}
		var reposPassed, calls, peaks, comps, toks, hits, costs, durs []float64
		for _, tr := range ts {
			if tr.AllPassed {
				s.Passes++
			}
			reposPassed = append(reposPassed, float64(tr.ReposPassed))
			calls = append(calls, float64(tr.LLMCalls))
			peaks = append(peaks, float64(tr.PeakInputTokens))
			comps = append(comps, float64(tr.Compactions))
			toks = append(toks, float64(tr.TotalTokens))
			hits = append(hits, tr.CacheHitRate)
			costs = append(costs, tr.EstimatedCostUSD)
			durs = append(durs, tr.DurationSeconds)
		}
		s.PassRate = float64(s.Passes) / float64(s.Trials)
		s.MeanReposPassed, _ = meanStd(reposPassed)
		s.MeanCalls, s.StdCalls = meanStd(calls)
		s.MeanPeakInputTok, _ = meanStd(peaks)
		s.MeanCompactions, _ = meanStd(comps)
		s.MeanTotalTokens, _ = meanStd(toks)
		s.MeanCacheHitRate, _ = meanStd(hits)
		s.MeanCostUSD, s.StdCostUSD = meanStd(costs)
		s.MeanDurationSec, s.StdDurationSec = meanStd(durs)
		out = append(out, s)
	}
	return out
}

// FormatOverflowMarkdown renders the large-repo context-window overflow report.
func FormatOverflowMarkdown(rep OverflowReport) string {
	var b strings.Builder
	b.WriteString("# Large-Repo Context-Window Overflow Benchmark\n\n")
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`\n", rep.BackendKind)
	fmt.Fprintf(&b, "- Workspace: `8` repos (`%d` managed), `%d` Go source files (`%.1f KiB` total)\n",
		rep.ManagedRepos, rep.TotalSourceFiles, float64(rep.TotalSourceBytes)/1024.0)
	fmt.Fprintf(&b, "- Symmetric Context Window: `%d` tokens (`contextmgr` CAS offloading + safe-boundary compaction enabled on BOTH arms)\n", rep.ContextWindowTokens)
	fmt.Fprintf(&b, "- Equal Call Budget: `%d` calls, Repeats: `%d`, Concurrency: `%d`\n\n", rep.CallBudget, rep.Repeats, rep.Concurrency)

	b.WriteString("## Aggregated Summary (Mean ± Std)\n\n")
	b.WriteString("| Arm | All Pass | Mean Repos Passed | Peak Input Tok | Compactions | Calls | Cache Hit | Cost (USD) | Latency (s) |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, s := range rep.Summary {
		fmt.Fprintf(&b, "| `%s` | **%d/%d (%.0f%%)** | %.1f/%d | %.0f | %.1f | %.1f ± %.1f | %.1f%% | **$%.4f ± $%.4f** | %.1f ± %.1f |\n",
			s.Arm, s.Passes, s.Trials, s.PassRate*100, s.MeanReposPassed, rep.ManagedRepos,
			s.MeanPeakInputTok, s.MeanCompactions, s.MeanCalls, s.StdCalls,
			s.MeanCacheHitRate*100, s.MeanCostUSD, s.StdCostUSD, s.MeanDurationSec, s.StdDurationSec)
	}

	b.WriteString("\n## Per-Trial Raw Results\n\n")
	b.WriteString("| Rep | Arm | Repos Passed | GOWORK=off | All | Peak In | Compactions | Calls | Tokens | Cache Hit | Cost (USD) | Latency | Error |\n")
	b.WriteString("|---:|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, tr := range rep.Trials {
		fmt.Fprintf(&b, "| %d | `%s` | %d/%d | %v | %v | %d | %d | %d | %d | %.1f%% | $%.4f | %.1fs | %s |\n",
			tr.Repeat, tr.Arm, tr.ReposPassed, tr.ManagedRepos, tr.GoWorkOffPassed, tr.AllPassed,
			tr.PeakInputTokens, tr.Compactions, tr.LLMCalls, tr.TotalTokens, tr.CacheHitRate*100,
			tr.EstimatedCostUSD, tr.DurationSeconds, firstReason(tr.Error))
	}
	return b.String()
}

// WriteOverflowReport persists both JSON and Markdown overflow reports.
func WriteOverflowReport(outDir string, rep OverflowReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "overflow_report.json")
	mdPath = filepath.Join(outDir, "overflow_report.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatOverflowMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}
