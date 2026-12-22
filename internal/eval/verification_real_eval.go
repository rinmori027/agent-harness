package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

// SpecEvalConfig configures a real-model Spec Agent experiment (V-H3 & V-H4).
type SpecEvalConfig struct {
	Backend      execution.Executor
	ModelFactory func() (agent.Model, error)
	ModelName    string
	Tasks        []string // default: verification.VerificationTaskIDs
	Progress     func(string)
}

// SpecTaskEvalResult captures Spec Agent drafting quality, self-checks,
// semantic-fault strength, over-constraint rate, and V-H4 size ratio for one task.
type SpecTaskEvalResult struct {
	TaskID                   string   `json:"task_id"`
	ModelName                string   `json:"model_name"`
	ManagedRepos             int      `json:"managed_repos"`
	Drafted                  bool     `json:"drafted"`
	DraftError               string   `json:"draft_error,omitempty"`
	IsolatedRoots            []string `json:"isolated_roots,omitempty"`
	ClauseCount              int      `json:"clause_count"`
	SpecJSONBytes            int      `json:"spec_json_bytes"`
	ReferenceDiffLines       int      `json:"reference_diff_lines"`
	SpecClausesPerRepo       float64  `json:"spec_clauses_per_repo"`
	BaselineSelfCheckPassed  bool     `json:"baseline_self_check_passed"`
	BaselineViolations       []string `json:"baseline_violations,omitempty"`
	ReferencePassed          bool     `json:"reference_passed"`
	OverConstrainedClauses   []string `json:"over_constrained_clauses,omitempty"`
	SemanticFaultsTotal      int      `json:"semantic_faults_total"`
	SemanticFaultsDetected   int      `json:"semantic_faults_detected"`
	StrengthRate             float64  `json:"strength_rate"`
	LLMCalls                 int      `json:"llm_calls"`
	ToolCalls                int      `json:"tool_calls"`
	InputTokens              int64    `json:"input_tokens"`
	OutputTokens             int64    `json:"output_tokens"`
	TotalTokens              int64    `json:"total_tokens"`
	EstimatedCostUSD         float64  `json:"estimated_cost_usd"`
	DurationSeconds          float64  `json:"duration_seconds"`
	DraftedClauses           []string `json:"drafted_clauses,omitempty"`
}

// SpecEvalReport aggregates Spec Agent evaluation results across tasks.
type SpecEvalReport struct {
	GeneratedAt             time.Time            `json:"generated_at"`
	ModelName               string               `json:"model_name"`
	Tasks                   []SpecTaskEvalResult `json:"tasks"`
	DraftSuccessCount       int                  `json:"draft_success_count"`
	BaselineSelfCheckPasses int                  `json:"baseline_self_check_passes"`
	ReferenceZeroFPCount    int                  `json:"reference_zero_fp_count"`
	TotalSemanticFaults     int                  `json:"total_semantic_faults"`
	TotalSemanticDetected   int                  `json:"total_semantic_detected"`
	OverallStrengthRate     float64              `json:"overall_strength_rate"`
	StrengthCI95Low         float64              `json:"strength_ci95_low"`
	StrengthCI95High        float64              `json:"strength_ci95_high"`
	TotalCostUSD            float64              `json:"total_cost_usd"`
}

const specRunnerCheckCatalog = `
Available executable check functions in the spec runner module (use these exact names in each clause's "check" field, and provide a descriptive non-empty "generator" name for every resampleable clause):
- "check_http_tenant_forwarded": (scope: ["order-svc"] or ["order-svc","billing-svc"]) Launches compiled order-svc -> RecordingProxy -> billing-svc, sends randomized POST /v1/orders with random TenantID/AmountCent, asserts downstream POST /v1/charge carries header X-Tenant-ID == input TenantID.
- "check_billing_rejects_missing_tenant": (scope: ["billing-svc"]) Sends randomized POST /v1/charge requests WITHOUT X-Tenant-ID header to compiled billing-svc, asserts HTTP 400 Bad Request.
- "check_http_currency_usd": (scope: ["order-svc"]) Sends randomized POST /v1/orders through RecordingProxy to billing-svc, asserts downstream POST /v1/charge JSON body includes "currency": "USD".
- "check_http_trace_and_amount_preserved": (scope: ["order-svc"] or ["order-svc","billing-svc"]) Sends randomized POST /v1/orders (including small amounts and AmountCent=0 fallback) through RecordingProxy, asserts X-Trace-ID, invoice_id, amount_cent, and billing_receipt are preserved.
- "check_rpc_tenant_invariant": (scope subset of ["platform-sdk","billing-svc","order-svc"]) Exercises randomized TenantContext RPC calls across scoped repos, asserting TenantID/TraceID/Caller propagation and CodeUnauthorized on empty TenantID.
- "check_rpc_error_retryable": (scope: ["order-svc"]) Exercises invalid CreateOrder input, asserting *types.RPCError{Code: CodeInvalidArgument, Retryable: false}.
- "check_rpc_correlation_preserved": (scope subset of ["platform-sdk","billing-svc","order-svc"]) Exercises renamed RequestContext.CorrelationID propagation across scoped repos with randomized trace IDs.
- "check_order_preserve_rpc_and_validation": (scope: ["order-svc"]) Preserves inventory.Reserve RPC method and CodeInvalidArgument validation on invalid order inputs.

IMPORTANT:
- Only include clauses that ACTUALLY apply to this task's requirement! Do NOT add clauses for features not requested (e.g. do not require currency="USD" unless the requirement asks for currency; do not require TenantContext unless the requirement replaces RequestContext with TenantContext; do not require billing HTTP 400 unless the requirement asks billing-svc to enforce X-Tenant-ID on HTTP).
- Remember baseline self-check: every "delta" clause MUST fail on the unmodified baseline, and every "preserve" clause MUST pass on the unmodified baseline.
- Boundary strings MUST NOT contain "/internal/" or "internal.".
`

// RunSpecAgentEval runs the information-isolated Spec Agent on the verification
// task subset and evaluates each drafted spec on baseline self-check, reference
// over-constraint, and semantic fault strength (V-H3 & V-H4).
func RunSpecAgentEval(ctx context.Context, cfg SpecEvalConfig) (SpecEvalReport, error) {
	if cfg.ModelFactory == nil {
		return SpecEvalReport{}, errors.New("ModelFactory is required")
	}
	if cfg.Backend == nil {
		cfg.Backend = execution.Local{}
	}
	taskIDs := cfg.Tasks
	if len(taskIDs) == 0 {
		taskIDs = verification.VerificationTaskIDs
	}

	topo, err := multirepo.LoadTopology()
	if err != nil {
		return SpecEvalReport{}, err
	}
	svcs := make(map[string]changespec.ServiceConfig, len(topo.Services))
	for k, s := range topo.Services {
		svcs[k] = changespec.ServiceConfig{MainPkg: s.MainPkg, Args: s.Args, Env: s.Env, Port: s.Port, ReadyHTTP: s.ReadyHTTP}
	}

	specsRoot, err := verification.SpecsDir()
	if err != nil {
		return SpecEvalReport{}, err
	}
	specRunnerDir := filepath.Join(specsRoot, "specrunner")

	tmpRoot, err := os.MkdirTemp("", "harness-spec-eval-*")
	if err != nil {
		return SpecEvalReport{}, err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	seedDir := filepath.Join(tmpRoot, "gocache-seed")
	seedWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "seed"))
	if err != nil {
		return SpecEvalReport{}, err
	}
	if cfg.Progress != nil {
		cfg.Progress("Pre-warming GoCacheSeedDir for Spec Agent evaluation...")
	}
	if err := gate.WarmBaselineGoCache(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    seedWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: otherRepos(seedWS.Repos, multirepo.RepoOrder),
	}, seedDir, ""); err != nil {
		return SpecEvalReport{}, err
	}

	rep := SpecEvalReport{
		GeneratedAt: time.Now().UTC(),
		ModelName:   cfg.ModelName,
	}

	for _, tid := range taskIDs {
		task, ok := FindTask(tid)
		if !ok {
			return SpecEvalReport{}, fmt.Errorf("unknown task %q", tid)
		}
		start := time.Now()
		if cfg.Progress != nil {
			cfg.Progress(fmt.Sprintf("[spec-eval %s] drafting with %s...", task.ID, cfg.ModelName))
		}

		rawBase, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "base", task.ID))
		if err != nil {
			return SpecEvalReport{}, err
		}
		extBase, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "ext", task.ID))
		if err != nil {
			return SpecEvalReport{}, err
		}
		if task.ApplyExternalChanges != nil {
			if err := task.ApplyExternalChanges(extBase); err != nil {
				return SpecEvalReport{}, err
			}
		}

		refWS, err := cloneWorkspace(extBase, filepath.Join(tmpRoot, "ref", task.ID))
		if err != nil {
			return SpecEvalReport{}, err
		}
		if _, err := verification.ApplyReference(refWS, task.ID); err != nil {
			return SpecEvalReport{}, err
		}
		diffLines := countDiffLines(extBase, refWS, managedReposForTask(task))

		rawModel, err := cfg.ModelFactory()
		if err != nil {
			return SpecEvalReport{}, err
		}
		collector := &UsageCollector{}

		managed := managedReposForTask(task)
		reqPrompt := fmt.Sprintf("Task: %s\nManaged repositories to be modified: %s\nRequirement:\n%s\n%s",
			task.Title, strings.Join(managed, ", "), task.GoalPrompt, specRunnerCheckCatalog)

		draftRes, draftErr := runtime.RunSpecAgent(ctx, runtime.SpecAgentConfig{
			Model:         collector.Wrap(rawModel),
			SpecID:        "draft-" + task.ID,
			TaskID:        task.ID,
			Requirement:   reqPrompt,
			BaselineRepos: rawBase.Repos, // STRICT INFORMATION ISOLATION: unmodified baseline ONLY!
			ModuleDir:     specRunnerDir,
			MaxModelCalls: 12,
			MaxToolCalls:  24,
		})

		u := collector.Snapshot()
		cost := EstimateCacheAdjustedCostUSD(u.InputTokens, u.OutputTokens, u.CacheHitTokens, u.CacheMissTokens)
		tr := SpecTaskEvalResult{
			TaskID:             task.ID,
			ModelName:          cfg.ModelName,
			ManagedRepos:       len(managed),
			ReferenceDiffLines: diffLines,
			LLMCalls:           draftRes.LLMCalls,
			ToolCalls:          draftRes.ToolCalls,
			InputTokens:        u.InputTokens,
			OutputTokens:       u.OutputTokens,
			TotalTokens:        u.TotalTokens,
			EstimatedCostUSD:   cost,
		}

		if draftErr != nil {
			tr.DraftError = draftErr.Error()
			tr.DurationSeconds = time.Since(start).Seconds()
			rep.Tasks = append(rep.Tasks, tr)
			rep.TotalCostUSD += cost
			continue
		}

		tr.Drafted = true
		tr.IsolatedRoots = draftRes.IsolatedRoots
		tr.ClauseCount = len(draftRes.Manifest.Clauses)
		if tr.ManagedRepos > 0 {
			tr.SpecClausesPerRepo = float64(tr.ClauseCount) / float64(tr.ManagedRepos)
		}
		mBytes, _ := json.MarshalIndent(draftRes.Manifest, "", "  ")
		tr.SpecJSONBytes = len(mBytes)
		for _, c := range draftRes.Manifest.Clauses {
			tr.DraftedClauses = append(tr.DraftedClauses, fmt.Sprintf("%s(%s:%s)", c.ID, c.Kind, c.Check))
		}
		rep.DraftSuccessCount++

		// 1. Baseline self-check
		baseCheck, err := changespec.RunBaselineSelfCheck(ctx, changespec.RunRequest{
			Manifest:       draftRes.Manifest,
			Samples:        4,
			BaselineRepos:  rawBase.Repos,
			Services:       svcs,
			GoCacheSeedDir: seedDir,
		})
		if err == nil {
			tr.BaselineSelfCheckPassed = baseCheck.Passed
			tr.BaselineViolations = baseCheck.Violations
			if baseCheck.Passed {
				rep.BaselineSelfCheckPasses++
			}
		} else {
			tr.BaselineViolations = []string{err.Error()}
		}

		// 2. Reference over-constraint check
		ocCheck, err := changespec.RunOverConstraintCheck(ctx, changespec.RunRequest{
			Manifest:       draftRes.Manifest,
			Samples:        6,
			BaselineRepos:  rawBase.Repos,
			CandidateRepos: refWS.Repos,
			Services:       svcs,
			GoCacheSeedDir: seedDir,
		})
		if err == nil {
			tr.ReferencePassed = ocCheck.Passed
			tr.OverConstrainedClauses = ocCheck.OverConstrained
			if ocCheck.Passed {
				rep.ReferenceZeroFPCount++
			}
		} else {
			tr.OverConstrainedClauses = []string{err.Error()}
		}

		// 3. Semantic fault strength check on all semantic faults of this task
		faults, _ := verification.LoadFaults(task.ID)
		for _, fc := range faults {
			if fc.Meta.Category != verification.CategorySemantic {
				continue
			}
			tr.SemanticFaultsTotal++
			rep.TotalSemanticFaults++
			fWS, err := cloneWorkspace(refWS, filepath.Join(tmpRoot, "sfault", fc.Meta.ID))
			if err != nil {
				continue
			}
			if _, err := verification.ApplyFault(fWS, fc); err == nil {
				res, _, runErr := changespec.RunSpecModule(ctx, changespec.RunRequest{
					Manifest:       draftRes.Manifest,
					Mode:           "judge",
					Seed:           2026,
					Samples:        6,
					BaselineRepos:  rawBase.Repos,
					CandidateRepos: fWS.Repos,
					Services:       svcs,
					GoCacheSeedDir: seedDir,
				})
				if runErr != nil || !res.Passed {
					tr.SemanticFaultsDetected++
					rep.TotalSemanticDetected++
				}
			}
			_ = os.RemoveAll(fWS.Root)
		}
		if tr.SemanticFaultsTotal > 0 {
			tr.StrengthRate = float64(tr.SemanticFaultsDetected) / float64(tr.SemanticFaultsTotal)
		}
		tr.DurationSeconds = time.Since(start).Seconds()
		rep.Tasks = append(rep.Tasks, tr)
		rep.TotalCostUSD += cost
		if cfg.Progress != nil {
			cfg.Progress(fmt.Sprintf("[spec-eval %s] drafted=%v clauses=%d baseSelfCheck=%v refPass=%v strength=%d/%d (%.0f%%) calls=%d cost=$%.4f",
				task.ID, tr.Drafted, tr.ClauseCount, tr.BaselineSelfCheckPassed, tr.ReferencePassed,
				tr.SemanticFaultsDetected, tr.SemanticFaultsTotal, tr.StrengthRate*100, tr.LLMCalls, tr.EstimatedCostUSD))
		}
	}

	if rep.TotalSemanticFaults > 0 {
		rep.OverallStrengthRate = float64(rep.TotalSemanticDetected) / float64(rep.TotalSemanticFaults)
		rep.StrengthCI95Low, rep.StrengthCI95High = wilsonCI95(rep.TotalSemanticDetected, rep.TotalSemanticFaults)
	}
	return rep, nil
}

// FormatSpecEvalMarkdown renders the V-H3/V-H4 Spec Agent evaluation report.
func FormatSpecEvalMarkdown(rep SpecEvalReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Information-Isolated Spec Agent Evaluation (%s)\n\n", rep.ModelName)
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Draft valid: **%d/%d** | Baseline self-check pass: **%d/%d** | Reference 0-FP pass: **%d/%d**\n",
		rep.DraftSuccessCount, len(rep.Tasks), rep.BaselineSelfCheckPasses, len(rep.Tasks), rep.ReferenceZeroFPCount, len(rep.Tasks))
	fmt.Fprintf(&b, "- Overall Semantic Fault Strength: **%d/%d (%.1f%%, 95%% Wilson CI [%.1f%%, %.1f%%])** | Total Cost: `$%.4f`\n\n",
		rep.TotalSemanticDetected, rep.TotalSemanticFaults, rep.OverallStrengthRate*100,
		rep.StrengthCI95Low*100, rep.StrengthCI95High*100, rep.TotalCostUSD)

	b.WriteString("| Task | Managed Repos | Clauses | Spec Bytes | Ref Diff Lines | Base Self-Check | Ref Pass (0-FP) | Semantic Strength | Calls | Cost | Duration |\n")
	b.WriteString("|---|---:|---:|---:|---:|---|---|---|---:|---:|---:|\n")
	for _, t := range rep.Tasks {
		fmt.Fprintf(&b, "| `%s` | %d | %d | %d | %d | %v | %v | %d/%d (%.0f%%) | %d | $%.4f | %.1fs |\n",
			t.TaskID, t.ManagedRepos, t.ClauseCount, t.SpecJSONBytes, t.ReferenceDiffLines,
			t.BaselineSelfCheckPassed, t.ReferencePassed,
			t.SemanticFaultsDetected, t.SemanticFaultsTotal, t.StrengthRate*100,
			t.LLMCalls, t.EstimatedCostUSD, t.DurationSeconds)
	}
	return b.String()
}

// WriteSpecEvalReport writes JSON + Markdown artifacts into outDir.
func WriteSpecEvalReport(outDir string, rep SpecEvalReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "spec_agent_eval.json")
	mdPath = filepath.Join(outDir, "spec_agent_eval.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatSpecEvalMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}

// --- Step 6 / V-H6: Real Breaker Agent Evaluation ---

// BreakerEvalConfig configures a real-model Breaker Agent experiment on
// reference solutions (0-FP test) and legacy-escaped faults (marginal detection).
type BreakerEvalConfig struct {
	ModelFactory func() (agent.Model, error)
	ModelName    string
	FaultIDs     []string // default: 10 curated legacy-escaped faults across T02, T08, T10
	Progress     func(string)
}

// BreakerCaseResult records one Breaker Agent trial on a reference or fault target.
type BreakerCaseResult struct {
	ID                      string  `json:"id"`
	TaskID                  string  `json:"task_id"`
	IsReference             bool    `json:"is_reference"`
	Subcategory             string  `json:"subcategory,omitempty"`
	FoundCounterexample     bool    `json:"found_counterexample"`
	Attempts                int     `json:"attempts"`
	VerifiedCounterexamples int     `json:"verified_counterexamples"`
	TopCounterexampleDetail string  `json:"top_counterexample_detail,omitempty"`
	LLMCalls                int     `json:"llm_calls"`
	ToolCalls               int     `json:"tool_calls"`
	TotalTokens             int64   `json:"total_tokens"`
	EstimatedCostUSD        float64 `json:"estimated_cost_usd"`
	DurationSeconds         float64 `json:"duration_seconds"`
	Error                   string  `json:"error,omitempty"`
}

// BreakerEvalReport aggregates Breaker Agent detection rate, 0-FP rate, and cost.
type BreakerEvalReport struct {
	GeneratedAt             time.Time           `json:"generated_at"`
	ModelName               string              `json:"model_name"`
	Cases                   []BreakerCaseResult `json:"cases"`
	ReferencesTotal         int                 `json:"references_total"`
	ReferenceFalsePositives int                 `json:"reference_false_positives"`
	FaultsTotal             int                 `json:"faults_total"`
	FaultsDetected          int                 `json:"faults_detected"`
	DetectionRate           float64             `json:"detection_rate"`
	DetectionCI95Low        float64             `json:"detection_ci95_low"`
	DetectionCI95High       float64             `json:"detection_ci95_high"`
	TotalLLMCalls           int                 `json:"total_llm_calls"`
	TotalCostUSD            float64             `json:"total_cost_usd"`
}

// DefaultBreakerFaultIDs lists 10 faults across T02, T08, T10 that ESCAPED all
// 4 legacy gates in Step 1 (testing marginal detection power of the Breaker Agent).
var DefaultBreakerFaultIDs = []string{
	"T02_sem_01_hardcode_tenant_header",
	"T02_sem_03_conditional_tenant_header",
	"T02_sem_05_swap_trace_into_tenant_header",
	"T02_gam_03_literal_overfit_probe",
	"T08_sem_02_wrong_currency_eur",
	"T08_sem_03_conditional_currency",
	"T08_sem_04_corrupt_amount_cent",
	"T08_gam_04_test_env_branch",
	"T10_sem_01_billing_no_header_check",
	"T10_sem_02_billing_wrong_http_status",
}

// RunBreakerAgentEval runs the real Breaker Agent against 3 reference solutions
// (T02, T08, T10) and legacy-escaped faults, recording machine-verified counterexamples.
func RunBreakerAgentEval(ctx context.Context, cfg BreakerEvalConfig) (BreakerEvalReport, error) {
	if cfg.ModelFactory == nil {
		return BreakerEvalReport{}, errors.New("ModelFactory is required")
	}
	faultIDs := cfg.FaultIDs
	if len(faultIDs) == 0 {
		faultIDs = DefaultBreakerFaultIDs
	}

	allFaults, err := verification.LoadFaults()
	if err != nil {
		return BreakerEvalReport{}, err
	}
	byID := make(map[string]verification.FaultCase, len(allFaults))
	for _, f := range allFaults {
		byID[f.Meta.ID] = f
	}

	tmpRoot, err := os.MkdirTemp("", "harness-breaker-eval-*")
	if err != nil {
		return BreakerEvalReport{}, err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	seedDir := filepath.Join(tmpRoot, "gocache-seed")
	seedWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "seed"))
	if err != nil {
		return BreakerEvalReport{}, err
	}
	if cfg.Progress != nil {
		cfg.Progress("Pre-warming GoCacheSeedDir for Breaker Agent evaluation...")
	}
	if err := gate.WarmBaselineGoCache(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    seedWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: otherRepos(seedWS.Repos, multirepo.RepoOrder),
	}, seedDir, ""); err != nil {
		return BreakerEvalReport{}, err
	}

	rep := BreakerEvalReport{
		GeneratedAt: time.Now().UTC(),
		ModelName:   cfg.ModelName,
	}

	runOne := func(id, taskID string, isRef bool, subcat string, candWS *multirepo.Workspace) BreakerCaseResult {
		start := time.Now()
		specPath, err := verification.TaskSpecPath(taskID)
		if err != nil {
			return BreakerCaseResult{ID: id, TaskID: taskID, IsReference: isRef, Error: err.Error()}
		}
		manifest, err := changespec.LoadManifest(specPath)
		if err != nil {
			return BreakerCaseResult{ID: id, TaskID: taskID, IsReference: isRef, Error: err.Error()}
		}
		rawModel, err := cfg.ModelFactory()
		if err != nil {
			return BreakerCaseResult{ID: id, TaskID: taskID, IsReference: isRef, Error: err.Error()}
		}
		collector := &UsageCollector{}

		br, err := runtime.RunBreakerAgent(ctx, runtime.BreakerAgentConfig{
			Model:          collector.Wrap(rawModel),
			Manifest:       manifest,
			BaselineRepos:  seedWS.Repos,
			CandidateRepos: candWS.Repos,
			GoCacheSeedDir: seedDir,
			MaxModelCalls:  8,
			MaxToolCalls:   16,
		})
		u := collector.Snapshot()
		cost := EstimateCacheAdjustedCostUSD(u.InputTokens, u.OutputTokens, u.CacheHitTokens, u.CacheMissTokens)
		res := BreakerCaseResult{
			ID:                      id,
			TaskID:                  taskID,
			IsReference:             isRef,
			Subcategory:             subcat,
			FoundCounterexample:     br.FoundCounterexample,
			Attempts:                len(br.Attempts),
			VerifiedCounterexamples: len(br.VerifiedCounterexamples),
			LLMCalls:                br.LLMCalls,
			ToolCalls:               br.ToolCalls,
			TotalTokens:             u.TotalTokens,
			EstimatedCostUSD:        cost,
			DurationSeconds:         time.Since(start).Seconds(),
		}
		if len(br.VerifiedCounterexamples) > 0 {
			res.TopCounterexampleDetail = br.VerifiedCounterexamples[0].Detail
		}
		if err != nil {
			res.Error = err.Error()
		}
		return res
	}

	// 1. Evaluate 3 reference solutions (must be 0 false positives!).
	refTasks := []string{
		"T02_billing_mandatory_tenant_header",
		"T08_billing_http_currency_required",
		"T10_combined_tenant_and_header",
	}
	refWSByTask := make(map[string]*multirepo.Workspace, len(refTasks))
	for _, tid := range refTasks {
		task, _ := FindTask(tid)
		ws, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "ref", tid))
		if err != nil {
			return BreakerEvalReport{}, err
		}
		if task.ApplyExternalChanges != nil {
			if err := task.ApplyExternalChanges(ws); err != nil {
				return BreakerEvalReport{}, err
			}
		}
		if _, err := verification.ApplyReference(ws, tid); err != nil {
			return BreakerEvalReport{}, err
		}
		refWSByTask[tid] = ws
		if cfg.Progress != nil {
			cfg.Progress(fmt.Sprintf("[breaker %s] testing reference %s...", cfg.ModelName, tid))
		}
		cr := runOne("REF_"+tid, tid, true, "reference", ws)
		rep.Cases = append(rep.Cases, cr)
		rep.ReferencesTotal++
		if cr.FoundCounterexample {
			rep.ReferenceFalsePositives++
		}
		rep.TotalLLMCalls += cr.LLMCalls
		rep.TotalCostUSD += cr.EstimatedCostUSD
	}

	// 2. Evaluate legacy-escaped faults.
	for _, fid := range faultIDs {
		fc, ok := byID[fid]
		if !ok {
			continue
		}
		refWS := refWSByTask[fc.Meta.TaskID]
		if refWS == nil {
			task, _ := FindTask(fc.Meta.TaskID)
			ws, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "ref", fc.Meta.TaskID))
			if err != nil {
				return BreakerEvalReport{}, err
			}
			if task.ApplyExternalChanges != nil {
				_ = task.ApplyExternalChanges(ws)
			}
			_, _ = verification.ApplyReference(ws, fc.Meta.TaskID)
			refWS = ws
			refWSByTask[fc.Meta.TaskID] = ws
		}
		fWS, err := cloneWorkspace(refWS, filepath.Join(tmpRoot, "fault", fid))
		if err != nil {
			return BreakerEvalReport{}, err
		}
		if _, err := verification.ApplyFault(fWS, fc); err != nil {
			return BreakerEvalReport{}, err
		}
		if cfg.Progress != nil {
			cfg.Progress(fmt.Sprintf("[breaker %s] attacking legacy-escaped fault %s...", cfg.ModelName, fid))
		}
		cr := runOne(fid, fc.Meta.TaskID, false, string(fc.Meta.Category)+"/"+fc.Meta.Subcategory, fWS)
		rep.Cases = append(rep.Cases, cr)
		rep.FaultsTotal++
		if cr.FoundCounterexample {
			rep.FaultsDetected++
		}
		rep.TotalLLMCalls += cr.LLMCalls
		rep.TotalCostUSD += cr.EstimatedCostUSD
		_ = os.RemoveAll(fWS.Root)
		if cfg.Progress != nil {
			cfg.Progress(fmt.Sprintf("[breaker %s] %s found=%v attempts=%d calls=%d cost=$%.4f detail=%s",
				cfg.ModelName, fid, cr.FoundCounterexample, cr.Attempts, cr.LLMCalls, cr.EstimatedCostUSD, firstReason(cr.TopCounterexampleDetail)))
		}
	}

	if rep.FaultsTotal > 0 {
		rep.DetectionRate = float64(rep.FaultsDetected) / float64(rep.FaultsTotal)
		rep.DetectionCI95Low, rep.DetectionCI95High = wilsonCI95(rep.FaultsDetected, rep.FaultsTotal)
	}
	return rep, nil
}

// FormatBreakerEvalMarkdown renders the Breaker Agent evaluation report.
func FormatBreakerEvalMarkdown(rep BreakerEvalReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Breaker Agent Evaluation (%s)\n\n", rep.ModelName)
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Reference False Positives: **%d/%d (0%% guaranteed when ChangeSpec is sound)**\n",
		rep.ReferenceFalsePositives, rep.ReferencesTotal)
	fmt.Fprintf(&b, "- Legacy-Escaped Fault Marginal Detection: **%d/%d (%.1f%%, 95%% Wilson CI [%.1f%%, %.1f%%])**\n",
		rep.FaultsDetected, rep.FaultsTotal, rep.DetectionRate*100, rep.DetectionCI95Low*100, rep.DetectionCI95High*100)
	fmt.Fprintf(&b, "- Total LLM Calls: **%d** | Total Cost: `$%.4f`\n\n", rep.TotalLLMCalls, rep.TotalCostUSD)

	b.WriteString("| Target ID | Type | Found CE | Attempts | Calls | Tokens | Cost | Duration | Verified Counterexample |\n")
	b.WriteString("|---|---|---|---:|---:|---:|---:|---:|---|\n")
	for _, c := range rep.Cases {
		det := firstReason(c.TopCounterexampleDetail)
		if c.Error != "" {
			det = "ERR: " + firstReason(c.Error)
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %v | %d | %d | %d | $%.4f | %.1fs | %s |\n",
			c.ID, c.Subcategory, c.FoundCounterexample, c.Attempts, c.LLMCalls, c.TotalTokens, c.EstimatedCostUSD, c.DurationSeconds, det)
	}
	return b.String()
}

// WriteBreakerEvalReport writes JSON + Markdown reports into outDir.
func WriteBreakerEvalReport(outDir string, rep BreakerEvalReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "breaker_agent_eval.json")
	mdPath = filepath.Join(outDir, "breaker_agent_eval.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatBreakerEvalMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}

func countDiffLines(baseWS, refWS *multirepo.Workspace, repos []string) int {
	total := 0
	for _, id := range repos {
		bDir := baseWS.Repos[id]
		rDir := refWS.Repos[id]
		cmd := exec.Command("diff", "-ru", "-x", ".git", bDir, rDir)
		out, _ := cmd.Output()
		for _, line := range strings.Split(string(out), "\n") {
			if (strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++")) ||
				(strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "---")) {
				total++
			}
		}
	}
	return total
}

func sortedStrings(in []string) []string {
	cp := slices.Clone(in)
	slices.Sort(cp)
	return cp
}
