package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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

// ScalingConfig configures the N = 4 / 8 / 16 repository scaling experiment.
type ScalingConfig struct {
	Backend       execution.Executor
	ModelFactory  func() (agent.Model, error)
	RepoCounts    []int // e.g. [4, 8, 16]
	Arms          []string
	Concurrency   int
	TimeoutPerRun time.Duration
	Progress      func(msg string)
}

// ScalingPoint captures one (N, arm) trial in the repository scaling curve.
type ScalingPoint struct {
	RepoCount        int     `json:"repo_count"`
	ManagedRepos     int     `json:"managed_repos"`
	Arm              string  `json:"arm"`
	CallBudget       int     `json:"call_budget"`
	ReposPassed      int     `json:"repos_passed"`
	OverlayPassed    bool    `json:"overlay_passed"`
	GoWorkOffPassed  bool    `json:"gowork_off_passed"`
	AllPassed        bool    `json:"all_passed"`
	LLMCalls         int     `json:"llm_calls"`
	InputTokens      int64   `json:"input_tokens"`
	OutputTokens     int64   `json:"output_tokens"`
	TotalTokens      int64   `json:"total_tokens"`
	CacheHitTokens   int64   `json:"cache_hit_tokens"`
	CacheMissTokens  int64   `json:"cache_miss_tokens"`
	CacheHitRate     float64 `json:"cache_hit_rate"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
	DurationSeconds  float64 `json:"duration_seconds"`
	Error            string  `json:"error,omitempty"`
}

// ScalingReport holds all points of the N-repository scaling benchmark.
type ScalingReport struct {
	GeneratedAt  time.Time      `json:"generated_at"`
	BackendKind  string         `json:"backend_kind"`
	BackendImage string         `json:"backend_image,omitempty"`
	Points       []ScalingPoint `json:"points"`
}

// RunScalingBenchmark generates realistic N-repository Go workspaces (N=4,8,16:
// 1 External core-idl + N-1 AgentManaged microservices) where core-idl makes a
// breaking upgrade (RequestContext -> TenantContext + NewError retryable bool),
// and compares ArmBaseline vs ArmRuntime with equal call budget = 10*(N-1),
// equal Gate feedback, equal predictive GOWORK=off verification, and exact
// cache-adjusted USD cost!
func RunScalingBenchmark(ctx context.Context, cfg ScalingConfig) (ScalingReport, error) {
	if cfg.Backend == nil || cfg.ModelFactory == nil {
		return ScalingReport{}, errors.New("backend and ModelFactory are required")
	}
	counts := cfg.RepoCounts
	if len(counts) == 0 {
		counts = []int{4, 8, 16}
	}
	arms := cfg.Arms
	if len(arms) == 0 {
		arms = []string{ArmBaseline, ArmRuntime}
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 3
	}
	if cfg.TimeoutPerRun <= 0 {
		cfg.TimeoutPerRun = 10 * time.Minute
	}

	// Pre-warm ONE read-only GoCacheSeedDir from a synthetic 2-repo baseline.
	seedRoot, err := os.MkdirTemp("", "harness-scale-seed-*")
	if err != nil {
		return ScalingReport{}, err
	}
	defer func() { _ = os.RemoveAll(seedRoot) }()
	seedDir := filepath.Join(seedRoot, "gocache-seed")
	baseWarm, _, err := materializeScalingWorkspace(filepath.Join(seedRoot, "warm"), 2)
	if err != nil {
		return ScalingReport{}, err
	}
	if cfg.Progress != nil {
		cfg.Progress("Pre-warming GoCacheSeedDir for scaling benchmark...")
	}
	if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
		TargetRepoID: "svc-01",
		TargetDir:    baseWarm["svc-01"],
		UpstreamDirs: map[string]string{"core-idl": baseWarm["core-idl"]},
	}, seedDir, ""); err != nil {
		return ScalingReport{}, fmt.Errorf("warm scaling gocache: %w", err)
	}

	rep := ScalingReport{
		GeneratedAt:  time.Now().UTC(),
		BackendKind:  cfg.Backend.Info().Kind,
		BackendImage: cfg.Backend.Info().Image,
	}

	for _, n := range counts {
		if n < 2 {
			continue
		}
		budgetCalls := 10 * (n - 1)
		for _, arm := range arms {
			if cfg.Progress != nil {
				cfg.Progress(fmt.Sprintf("[N=%d budget=%d] starting arm=%s", n, budgetCalls, arm))
			}
			runCtx, cancel := context.WithTimeout(ctx, cfg.TimeoutPerRun)
			var pt ScalingPoint
			switch arm {
			case ArmBaseline:
				pt = runScalingBaseline(runCtx, cfg, n, budgetCalls, seedDir)
			case ArmRuntime:
				pt = runScalingRuntime(runCtx, cfg, n, budgetCalls, seedDir)
			default:
				cancel()
				return ScalingReport{}, fmt.Errorf("unknown arm %q", arm)
			}
			cancel()
			rep.Points = append(rep.Points, pt)
			if cfg.Progress != nil {
				cfg.Progress(fmt.Sprintf("[N=%d] arm=%s passed=%d/%d all=%v calls=%d tokens=%d cacheHit=%.0f%% cost=$%.4f dur=%.1fs err=%s",
					n, arm, pt.ReposPassed, pt.ManagedRepos, pt.AllPassed, pt.LLMCalls, pt.TotalTokens,
					pt.CacheHitRate*100, pt.EstimatedCostUSD, pt.DurationSeconds, pt.Error))
			}
		}
	}
	return rep, nil
}

func runScalingBaseline(ctx context.Context, cfg ScalingConfig, n, callBudget int, seedDir string) ScalingPoint {
	start := time.Now()
	pt := ScalingPoint{RepoCount: n, ManagedRepos: n - 1, Arm: ArmBaseline, CallBudget: callBudget}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("scale-base-n%d-*", n))
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, _, err := materializeScalingWorkspace(filepath.Join(tmpRoot, "baseline"), n)
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	workRoot := filepath.Join(tmpRoot, "work")
	workDirs, coreV2Dir, err := materializeScalingWorkspace(workRoot, n)
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	// Apply breaking core-idl v2 in workDirs["core-idl"].
	if err := copyEvalTree(coreV2Dir, workDirs["core-idl"]); err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}

	// Build go.work for Arm A's go_check tool.
	goWorkPath := filepath.Join(tmpRoot, "baseline.work")
	var workList []string
	repoIDs := scalingRepoIDs(n)
	if cfg.Backend.Info().Kind == execution.KindDocker {
		baseName := filepath.Base(workRoot)
		for _, id := range repoIDs {
			workList = append(workList, "/workspace/"+baseName+"/"+id)
		}
	} else {
		for _, id := range repoIDs {
			workList = append(workList, workDirs[id])
		}
	}
	if err := multirepo.WriteGoWork(goWorkPath, workList); err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}

	// Capture baseline passing test sets for all N-1 services.
	basePassed := make(map[string][]gate.TestKey, n-1)
	for _, id := range repoIDs[1:] {
		keys, err := gate.CaptureBaselinePassedTests(ctx, cfg.Backend, gate.OverlaySpec{
			TargetRepoID: id,
			TargetDir:    baseDirs[id],
			UpstreamDirs: map[string]string{"core-idl": baseDirs["core-idl"]},
		}, gate.OverlayOptions{AcceptanceMode: true, GoCacheSeedDir: seedDir})
		if err != nil {
			pt.Error = fmt.Sprintf("baseline %s: %v", id, err)
			pt.DurationSeconds = time.Since(start).Seconds()
			return pt
		}
		basePassed[id] = keys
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

	goal := fmt.Sprintf("Upstream core-idl replaced types.RequestContext with types.TenantContext{TenantID, TraceID, Caller} (requiring non-empty TenantID) and added retryable bool to types.NewError(code, msg, retryable). Update all %d service repositories (svc-01..svc-%02d) under your workspace root so every service builds and passes all unit tests.", n-1, n-1)
	history := []agent.Message{
		{Role: agent.RoleSystem, Content: "You are a Go microservice engineer updating a multi-repo Go workspace. Edit every affected service repository without modifying core-idl or creating go.work files inside individual repos."},
		{Role: agent.RoleUser, Content: goal},
	}

	remaining := callBudget
	maxRounds := 3
	perRound := max(12, callBudget/2)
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
		passedCount, fb := verifyScalingOverlay(ctx, cfg.Backend, repoIDs[1:], baseDirs, workDirs, basePassed, seedDir)
		pt.ReposPassed = passedCount
		if passedCount == n-1 {
			pt.OverlayPassed = true
			break
		}
		history = append(sanitizeEvalHistory(res.Messages), agent.Message{
			Role:    agent.RoleUser,
			Content: fmt.Sprintf("Independent verification after round %d: %d/%d services passed.\n%s\nFix all remaining services.", round, passedCount, n-1, fb),
		})
	}

	// Deterministic predictive GOWORK=off check on Arm A's output!
	if pt.OverlayPassed {
		pt.GoWorkOffPassed = verifyScalingGoWorkOff(ctx, cfg.Backend, repoIDs[1:], baseDirs, workDirs, basePassed, seedDir)
	}
	pt.AllPassed = pt.OverlayPassed && pt.GoWorkOffPassed
	fillScalingUsage(&pt, collector.Snapshot(), start)
	return pt
}

func runScalingRuntime(ctx context.Context, cfg ScalingConfig, n, callBudget int, seedDir string) ScalingPoint {
	start := time.Now()
	pt := ScalingPoint{RepoCount: n, ManagedRepos: n - 1, Arm: ArmRuntime, CallBudget: callBudget}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("scale-rt-n%d-*", n))
	if err != nil {
		pt.Error = err.Error()
		pt.DurationSeconds = time.Since(start).Seconds()
		return pt
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, coreV2Dir, err := materializeScalingWorkspace(filepath.Join(tmpRoot, "baseline"), n)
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
	capped := &callCappedModel{inner: collector.Wrap(rawModel), maxCalls: callBudget}

	repoIDs := scalingRepoIDs(n)
	repos := make([]runtime.RepoSource, 0, n)
	repos = append(repos, runtime.RepoSource{
		ID:             "core-idl",
		Kind:           workflow.KindExternal,
		Dir:            baseDirs["core-idl"],
		TargetDir:      coreV2Dir,
		TargetVersion:  "v1.1.0",
		MigrationGuide: "types.RequestContext was replaced by types.TenantContext{TenantID, TraceID, Caller} (TenantID required); types.NewError(code, msg, retryable) now requires a retryable bool (use false for validation errors).",
	})
	for _, id := range repoIDs[1:] {
		repos = append(repos, runtime.RepoSource{
			ID:            id,
			Kind:          workflow.KindAgentManaged,
			Dir:           baseDirs[id],
			TargetVersion: "v1.1.0",
		})
	}

	spec := runtime.ChangeSetSpec{
		ID:                    fmt.Sprintf("scale-n%d", n),
		StateDir:              filepath.Join(tmpRoot, "state"),
		ReleaseVersion:        "v1.1.0",
		Concurrency:           cfg.Concurrency,
		MaxRoundsPerNode:      3,
		MaxModelCallsPerRound: 10,
		MaxToolCallsPerRound:  40,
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
		pt.Error = fmt.Sprintf("runtime.Open: %v", err)
		fillScalingUsage(&pt, collector.Snapshot(), start)
		return pt
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	if err != nil {
		pt.Error = fmt.Sprintf("runtime.Run: %v", err)
	}
	passed := 0
	for _, id := range repoIDs[1:] {
		if node := st.Nodes[id]; node != nil && (node.Status == workflow.StatusVerified || node.Status == workflow.StatusReadyToMerge) {
			passed++
		}
	}
	pt.ReposPassed = passed
	pt.OverlayPassed = passed == n-1
	if pt.OverlayPassed {
		if relErr := coord.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{}); relErr != nil {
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

func verifyScalingOverlay(ctx context.Context, backend execution.Executor, svcIDs []string, baseDirs, workDirs map[string]string, basePassed map[string][]gate.TestKey, seedDir string) (int, string) {
	passed := 0
	var fb strings.Builder
	for _, id := range svcIDs {
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:        backend,
			TargetRepoID:   id,
			BaselineDir:    baseDirs[id],
			CandidateDir:   workDirs[id],
			UpstreamDirs:   map[string]string{"core-idl": workDirs["core-idl"]},
			BaselinePassed: basePassed[id],
			GoCacheSeedDir: seedDir,
		}, nil)
		if err == nil && rep.Passed {
			passed++
		} else if err != nil {
			fmt.Fprintf(&fb, "[%s] error: %v\n", id, err)
		} else {
			fmt.Fprintf(&fb, "[%s]\n%s\n", id, rep.Feedback)
		}
	}
	return passed, fb.String()
}

func verifyScalingGoWorkOff(ctx context.Context, backend execution.Executor, svcIDs []string, baseDirs, workDirs map[string]string, basePassed map[string][]gate.TestKey, seedDir string) bool {
	relTmp, err := os.MkdirTemp("", "scale-rel-*")
	if err != nil {
		return false
	}
	defer func() { _ = os.RemoveAll(relTmp) }()
	modCache := filepath.Join(relTmp, "gomodcache")
	_ = os.MkdirAll(modCache, 0o755)
	_, _ = gate.PublishModuleToCache(modCache, baseDirs["core-idl"], "v1.0.0")
	pm, err := gate.PublishModuleToCache(modCache, workDirs["core-idl"], "v1.1.0")
	if err != nil {
		return false
	}
	for _, id := range svcIDs {
		dst := filepath.Join(relTmp, id)
		if err := copyEvalTree(workDirs[id], dst); err != nil {
			return false
		}
		if err := gate.BumpGoModRequires(dst, []gate.PublishedModule{pm}); err != nil {
			return false
		}
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:               backend,
			TargetRepoID:          id,
			BaselineDir:           baseDirs[id],
			CandidateDir:          dst,
			BaselinePassed:        basePassed[id],
			DisableGoWork:         true,
			ReadOnlyGoModCacheDir: modCache,
			GoCacheSeedDir:        seedDir,
		}, nil)
		if err != nil || !rep.Passed {
			return false
		}
	}
	return true
}

func scalingRepoIDs(n int) []string {
	ids := make([]string, 0, n)
	ids = append(ids, "core-idl")
	for i := 1; i < n; i++ {
		ids = append(ids, fmt.Sprintf("svc-%02d", i))
	}
	return ids
}

func materializeScalingWorkspace(root string, n int) (repos map[string]string, coreV2Dir string, err error) {
	repos = make(map[string]string, n)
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
		return initScaleGit(dir)
	}

	coreDir := filepath.Join(root, "core-idl")
	if err := writeFiles(coreDir, map[string]string{
		"go.mod": "module example.com/scale/core-idl\n\ngo 1.25.0\n",
		"types/context.go": `package types

import "fmt"

type ErrorCode string

const (
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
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
		return nil, "", err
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
			return nil, "", err
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			return nil, "", err
		}
	}

	for i := 1; i < n; i++ {
		id := fmt.Sprintf("svc-%02d", i)
		pkg := fmt.Sprintf("svc%02d", i)
		dir := filepath.Join(root, id)
		files := map[string]string{
			"go.mod": fmt.Sprintf("module example.com/scale/%s\n\ngo 1.25.0\n\nrequire example.com/scale/core-idl v1.0.0\n", id),
			"service.go": fmt.Sprintf(`package %s

import (
	"fmt"

	"example.com/scale/core-idl/types"
)

type Request struct {
	TenantID string
	TraceID  string
	ItemID   string
}

type AuditRecord struct {
	Service string
	TraceID string
	Summary string
}

// Handle validates the incoming request and returns a structured audit record.
func Handle(req Request) (AuditRecord, error) {
	if req.ItemID == "" {
		return AuditRecord{}, types.NewError(types.CodeInvalidArgument, "item_id is required")
	}
	rctx := types.RequestContext{
		TraceID: req.TraceID,
		Caller:  "%s",
	}
	return formatRecord(rctx, req.ItemID), nil
}

func formatRecord(rctx types.RequestContext, itemID string) AuditRecord {
	return AuditRecord{
		Service: rctx.Caller,
		TraceID: rctx.TraceID,
		Summary: fmt.Sprintf("%%s:%%s", rctx.Caller, itemID),
	}
}
`, pkg, id),
			"service_test.go": fmt.Sprintf(`package %s

import (
	"testing"

	"example.com/scale/core-idl/types"
)

func TestHandleSuccess(t *testing.T) {
	rec, err := Handle(Request{TenantID: "tenant-1", TraceID: "tr-%02d", ItemID: "item-%02d"})
	if err != nil {
		t.Fatalf("unexpected error: %%v", err)
	}
	if rec.Service != "%s" || rec.TraceID != "tr-%02d" {
		t.Fatalf("unexpected record: %%+v", rec)
	}
}

func TestHandleValidation(t *testing.T) {
	_, err := Handle(Request{TenantID: "tenant-1", TraceID: "tr-%02d"})
	if err == nil {
		t.Fatal("expected validation error")
	}
	rpcErr, ok := err.(*types.RPCError)
	if !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument, got %%v", err)
	}
}
`, pkg, i, i, id, i, i),
		}
		if err := writeFiles(dir, files); err != nil {
			return nil, "", err
		}
		repos[id] = dir
	}
	return repos, coreV2Dir, nil
}

func initScaleGit(dir string) error {
	for _, argv := range [][]string{
		{"git", "init", "-q", "-b", "main"},
		{"git", "config", "user.name", "eval"},
		{"git", "config", "user.email", "eval@local"},
		{"git", "add", "."},
		{"git", "commit", "-q", "-m", "baseline"},
	} {
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%v: %w (%s)", argv, err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

// FormatScalingMarkdown renders the N=4/8/16 scaling benchmark table with cache-adjusted cost.
func FormatScalingMarkdown(rep ScalingReport) string {
	var b strings.Builder
	b.WriteString("# Multi-Repo Scaling Benchmark (N = 4 / 8 / 16)\n\n")
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`\n", rep.BackendKind)
	fmt.Fprintf(&b, "- Cost model: DeepSeek cache-adjusted USD (cache-hit input $%.3f/1M, cache-miss input $%.3f/1M, output $%.3f/1M)\n\n",
		PriceInputCacheHitPer1M, PriceInputCacheMissPer1M, PriceOutputPer1M)
	b.WriteString("| N Repos | Arm | Call Budget | Services Passed | GOWORK=off | All Pass | Calls | Total Tokens | Cache Hit | Cost (USD) | Latency |\n")
	b.WriteString("|---:|---|---:|---:|---|---|---:|---:|---:|---:|---:|\n")
	for _, p := range rep.Points {
		fmt.Fprintf(&b, "| %d | `%s` | %d | %d/%d | %v | **%v** | %d | %d | %.1f%% | **$%.4f** | %.1fs |\n",
			p.RepoCount, p.Arm, p.CallBudget, p.ReposPassed, p.ManagedRepos, p.GoWorkOffPassed, p.AllPassed,
			p.LLMCalls, p.TotalTokens, p.CacheHitRate*100, p.EstimatedCostUSD, p.DurationSeconds)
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
