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
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

// CascadingTaskCategory classifies a multi-layer task by its API-propagation pattern.
type CascadingTaskCategory string

const (
	CatTypeLeak    CascadingTaskCategory = "type_leak"    // external type appears in upstream exported signatures
	CatParamThread CascadingTaskCategory = "param_thread" // external param must be threaded through upstream API (predictor blind spot)
	CatIndependent CascadingTaskCategory = "independent"  // no upstream exported API propagation needed
)

// CascadingTaskSpec defines one multi-layer cascading task for Experiments B & C2.
type CascadingTaskSpec struct {
	ID              string                `json:"id"`
	Category        CascadingTaskCategory `json:"category"`
	Title           string                `json:"title"`
	GoalPrompt      string                `json:"goal_prompt"`
	MigrationGuide  string                `json:"migration_guide"`
	ApplyCoreChange func(coreDir string) error `json:"-"`
}

// CascadingEdgeTruth records predicted vs actual API propagation for one
// agent->agent compile edge, used to evaluate H5 predictor precision/recall.
type CascadingEdgeTruth struct {
	From                string   `json:"from"`
	To                  string   `json:"to"`
	PredictedPropagates bool     `json:"predicted_propagates"`
	PredictedMerged     bool     `json:"predicted_merged"`
	ActualPropagates    bool     `json:"actual_propagates"`
	ActualSymbols       []string `json:"actual_symbols,omitempty"`
}

// CascadingTrialResult captures full end-to-end metrics for one (cascading task, arm, repeat) trial.
type CascadingTrialResult struct {
	TaskID            string                      `json:"task_id"`
	Category          CascadingTaskCategory       `json:"category"`
	TaskTitle         string                      `json:"task_title"`
	Arm               string                      `json:"arm"`
	Repeat            int                         `json:"repeat"`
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
	EdgeTruth         []CascadingEdgeTruth        `json:"edge_truth,omitempty"`
}

// PredictorAccuracySummary summarizes H5 static type-leakage predictor accuracy.
type PredictorAccuracySummary struct {
	Category  string  `json:"category"`
	Edges     int     `json:"edges"`
	TP        int     `json:"tp"`
	FP        int     `json:"fp"`
	FN        int     `json:"fn"`
	TN        int     `json:"tn"`
	Precision float64 `json:"precision"`
	Recall    float64 `json:"recall"`
	F1        float64 `json:"f1"`
}

// CascadingArmSummary summarizes one (category, arm) slice.
type CascadingArmSummary struct {
	Category              string  `json:"category"` // "all" or CascadingTaskCategory
	Arm                   string  `json:"arm"`
	Trials                int     `json:"trials"`
	AllPasses             int     `json:"all_passes"`
	PassRate              float64 `json:"pass_rate"`
	PassCILow             float64 `json:"pass_ci95_low"`
	PassCIHigh            float64 `json:"pass_ci95_high"`
	AvgCalls              float64 `json:"avg_calls"`
	StdCalls              float64 `json:"std_calls"`
	AvgTotalTokens        float64 `json:"avg_total_tokens"`
	AvgCacheHitRate       float64 `json:"avg_cache_hit_rate"`
	AvgCostUSD            float64 `json:"avg_cost_usd"`
	StdCostUSD            float64 `json:"std_cost_usd"`
	AvgDurationSeconds    float64 `json:"avg_duration_seconds"`
	StdDurationSeconds    float64 `json:"std_duration_seconds"`
	AvgCriticalSeconds    float64 `json:"avg_critical_seconds"`
	AvgDownstreamDelaySec float64 `json:"avg_downstream_delay_seconds"`
	AvgRepairRounds       float64 `json:"avg_repair_rounds"`
	AvgHandoffRounds      float64 `json:"avg_handoff_rounds"`
	AvgAgentUnits         float64 `json:"avg_agent_units"`
	TotalSpecPublished    int     `json:"total_spec_published"`
	TotalSpecStarts       int     `json:"total_spec_starts"`
	TotalSpecConfirmed    int     `json:"total_spec_confirmed"`
	TotalSpecMismatched   int     `json:"total_spec_mismatched"`
}

// CascadingRunConfig configures Experiments B & C2 on the 5-repo 4-layer cascading suite.
type CascadingRunConfig struct {
	Backend              execution.Executor
	ModelFactory         func() (agent.Model, error)
	Tasks                []CascadingTaskSpec
	Arms                 []string
	Repeats              int
	TotalModelCallBudget int
	MaxRounds            int
	Concurrency          int
	TimeoutPerRun        time.Duration
	OutDir               string // optional: enables incremental per-trial JSON checkpoint & resume
	Progress             func(msg string)
}

// CascadingBenchmarkReport holds all trials, summaries, and H5 predictor accuracy.
type CascadingBenchmarkReport struct {
	GeneratedAt          time.Time                  `json:"generated_at"`
	BackendKind          string                     `json:"backend_kind"`
	BackendImage         string                     `json:"backend_image,omitempty"`
	Topology             string                     `json:"topology"`
	TotalModelCallBudget int                        `json:"total_model_call_budget"`
	MaxRounds            int                        `json:"max_rounds"`
	Concurrency          int                        `json:"concurrency"`
	Repeats              int                        `json:"repeats"`
	TaskCount            int                        `json:"task_count"`
	Trials               []CascadingTrialResult     `json:"trials"`
	Summary              []CascadingArmSummary      `json:"summary"`
	PredictorAccuracy    []PredictorAccuracySummary `json:"predictor_accuracy,omitempty"`
}

var cascadingRepoOrder = []string{"core-idl", "shared-sdk", "domain-ledger", "svc-checkout", "svc-invoice"}

// AllCascadingTasks returns the 9-task multi-layer cascading benchmark suite
// (3 type_leak, 3 param_thread, 3 independent) on a 4-layer DAG:
// core-idl (External) -> shared-sdk -> domain-ledger -> {svc-checkout, svc-invoice}.
func AllCascadingTasks() []CascadingTaskSpec {
	return []CascadingTaskSpec{
		// --- Type-leakage tasks (3): external type appears in shared-sdk & domain-ledger exported APIs ---
		{
			ID:       "C01_leak_tenant_context",
			Category: CatTypeLeak,
			Title:    "Replace RequestContext with TenantContext across 4 layers",
			MigrationGuide: "core-idl replaced types.RequestContext with types.TenantContext{TenantID, TraceID, Caller} (with Validate() requiring non-empty TenantID). " +
				"Migrate shared-sdk (Dispatch), domain-ledger (Post), svc-checkout, and svc-invoice (and their tests) to accept/pass types.TenantContext with non-empty TenantID.",
			GoalPrompt: "Migrate RequestContext to TenantContext across shared-sdk, domain-ledger, svc-checkout, and svc-invoice.",
			ApplyCoreChange: func(coreDir string) error {
				return patchFile(filepath.Join(coreDir, "types/types.go"),
					"type RequestContext struct {\n\tTraceID string\n\tCaller  string\n}",
					"type TenantContext struct {\n\tTenantID string\n\tTraceID  string\n\tCaller   string\n}\n\nfunc (c TenantContext) Validate() error {\n\tif c.TenantID == \"\" {\n\t\treturn NewError(CodeUnauthorized, \"tenant_id is required\")\n\t}\n\treturn nil\n}",
				)
			},
		},
		{
			ID:       "C02_leak_trace_correlation",
			Category: CatTypeLeak,
			Title:    "Rename RequestContext.TraceID to CorrelationID and add Env field",
			MigrationGuide: "core-idl renamed types.RequestContext.TraceID to CorrelationID and added a required Env string field checked by RequestContext.Validate(). " +
				"Update shared-sdk (Envelope.CorrelationID, Dispatch validation), domain-ledger (Post), svc-checkout, and svc-invoice (use Env=\"prod\" in services and tests) so all packages build and pass tests.",
			GoalPrompt: "Update RequestContext.TraceID -> CorrelationID and populate Env across all 4 layers.",
			ApplyCoreChange: func(coreDir string) error {
				return patchFile(filepath.Join(coreDir, "types/types.go"),
					"type RequestContext struct {\n\tTraceID string\n\tCaller  string\n}",
					"type RequestContext struct {\n\tCorrelationID string\n\tCaller        string\n\tEnv           string\n}\n\nfunc (c RequestContext) Validate() error {\n\tif c.CorrelationID == \"\" || c.Env == \"\" {\n\t\treturn NewError(CodeInvalidArgument, \"correlation_id and env are required\")\n\t}\n\treturn nil\n}",
				)
			},
		},
		{
			ID:       "C03_leak_money_type",
			Category: CatTypeLeak,
			Title:    "Replace types.Money with types.MonetaryAmount across SDK, ledger, and services",
			MigrationGuide: "core-idl replaced types.Money{Cents, Currency} with types.MonetaryAmount{Units int64, Currency string}. " +
				"Migrate shared-sdk (FormatAmount), domain-ledger (Entry.Amount, Post), svc-checkout, and svc-invoice (including tests) to use types.MonetaryAmount and Units.",
			GoalPrompt: "Migrate types.Money to types.MonetaryAmount across shared-sdk, domain-ledger, svc-checkout, and svc-invoice.",
			ApplyCoreChange: func(coreDir string) error {
				return patchFile(filepath.Join(coreDir, "types/types.go"),
					"type Money struct {\n\tCents    int64\n\tCurrency string\n}",
					"type MonetaryAmount struct {\n\tUnits    int64\n\tCurrency string\n}",
				)
			},
		},

		// --- Parameter-threading tasks (3): predictor's known blind spot ---
		{
			ID:       "C04_thread_audit_region",
			Category: CatParamThread,
			Title:    "Thread required region parameter from leaf services through ledger & SDK to FormatAudit",
			MigrationGuide: "core-idl changed types.FormatAudit(op, body string) to types.FormatAudit(op, body, region string) (requiring non-empty region). " +
				"DO NOT hardcode region inside shared-sdk or domain-ledger: thread `region string` through client.Dispatch(rctx, op, body, region) and ledger.Post(rctx, accountID, amount, region) so callers control it. " +
				"In svc-checkout pass region \"us-east\"; in svc-invoice pass region \"eu-west\". Update tests accordingly.",
			GoalPrompt: "Thread region string through shared-sdk and domain-ledger exported APIs from svc-checkout and svc-invoice.",
			ApplyCoreChange: func(coreDir string) error {
				return patchFile(filepath.Join(coreDir, "types/types.go"),
					"func FormatAudit(op, body string) string {\n\treturn fmt.Sprintf(\"audit:%s:%s\", op, body)\n}",
					"func FormatAudit(op, body, region string) string {\n\tif region == \"\" {\n\t\tregion = \"unknown\"\n\t}\n\treturn fmt.Sprintf(\"audit:%s:%s:%s\", region, op, body)\n}",
				)
			},
		},
		{
			ID:       "C05_thread_idempotency_key",
			Category: CatParamThread,
			Title:    "Thread idempotencyKey parameter from leaf services through ledger & SDK to NewReceipt",
			MigrationGuide: "core-idl changed types.NewReceipt(op, body string) to types.NewReceipt(op, body, idempotencyKey string). " +
				"DO NOT hardcode idempotencyKey inside shared-sdk or domain-ledger: thread `idempotencyKey string` through client.Dispatch(rctx, op, body, idempotencyKey) and ledger.Post(rctx, accountID, amount, idempotencyKey). " +
				"In svc-checkout pass \"idem-\"+in.OrderID; in svc-invoice pass \"idem-\"+job.InvoiceID. Update tests accordingly.",
			GoalPrompt: "Thread idempotencyKey through shared-sdk and domain-ledger exported APIs from leaf services.",
			ApplyCoreChange: func(coreDir string) error {
				return patchFile(filepath.Join(coreDir, "types/types.go"),
					"func NewReceipt(op, body string) string {\n\treturn fmt.Sprintf(\"rcpt:%s:%s\", op, body)\n}",
					"func NewReceipt(op, body, idempotencyKey string) string {\n\treturn fmt.Sprintf(\"rcpt:%s:%s:%s\", idempotencyKey, op, body)\n}",
				)
			},
		},
		{
			ID:       "C06_thread_retry_budget",
			Category: CatParamThread,
			Title:    "Thread maxRetries parameter from leaf services through ledger & SDK to CheckBudget",
			MigrationGuide: "core-idl changed types.CheckBudget(limit int) to types.CheckBudget(limit, maxRetries int) (returning error if maxRetries <= 0). " +
				"DO NOT hardcode maxRetries inside shared-sdk or domain-ledger: thread `maxRetries int` through client.Dispatch(rctx, op, body, maxRetries) and ledger.Post(rctx, accountID, amount, maxRetries). " +
				"In svc-checkout pass maxRetries=2; in svc-invoice pass maxRetries=3. Update tests accordingly.",
			GoalPrompt: "Thread maxRetries through shared-sdk and domain-ledger exported APIs from leaf services.",
			ApplyCoreChange: func(coreDir string) error {
				return patchFile(filepath.Join(coreDir, "types/types.go"),
					"func CheckBudget(limit int) error {\n\tif limit <= 0 {\n\t\treturn NewError(CodeInvalidArgument, \"budget limit must be positive\")\n\t}\n\treturn nil\n}",
					"func CheckBudget(limit, maxRetries int) error {\n\tif limit <= 0 || maxRetries <= 0 {\n\t\treturn NewError(CodeInvalidArgument, \"budget limit and maxRetries must be positive\")\n\t}\n\treturn nil\n}",
				)
			},
		},

		// --- Independent tasks (3): no upstream exported API propagation ---
		{
			ID:       "C07_indep_error_retryable",
			Category: CatIndependent,
			Title:    "Add retryable bool to types.NewError without changing downstream exported APIs",
			MigrationGuide: "core-idl changed types.NewError(code, msg) to types.NewError(code, msg, retryable bool). " +
				"Update internal types.NewError call sites in each repo (pass false for validation/auth errors, true for internal errors). " +
				"Do NOT change the exported signatures of shared-sdk or domain-ledger.",
			GoalPrompt: "Update types.NewError call sites independently in each repo without changing SDK/ledger exported APIs.",
			ApplyCoreChange: func(coreDir string) error {
				p := filepath.Join(coreDir, "types/types.go")
				if err := patchFile(p,
					"type RPCError struct {\n\tCode    ErrorCode\n\tMessage string\n}\n\nfunc (e *RPCError) Error() string { return fmt.Sprintf(\"[%s] %s\", e.Code, e.Message) }\n\nfunc NewError(code ErrorCode, msg string) *RPCError {\n\treturn &RPCError{Code: code, Message: msg}\n}",
					"type RPCError struct {\n\tCode      ErrorCode\n\tMessage   string\n\tRetryable bool\n}\n\nfunc (e *RPCError) Error() string { return fmt.Sprintf(\"[%s] %s\", e.Code, e.Message) }\n\nfunc NewError(code ErrorCode, msg string, retryable bool) *RPCError {\n\treturn &RPCError{Code: code, Message: msg, Retryable: retryable}\n}",
				); err != nil {
					return err
				}
				if err := patchFile(p,
					`return NewError(CodeInvalidArgument, field+" is required")`,
					`return NewError(CodeInvalidArgument, field+" is required", false)`,
				); err != nil {
					return err
				}
				return patchFile(p,
					`return NewError(CodeInvalidArgument, "budget limit must be positive")`,
					`return NewError(CodeInvalidArgument, "budget limit must be positive", false)`,
				)
			},
		},
		{
			ID:       "C08_indep_require_field",
			Category: CatIndependent,
			Title:    "Rename CheckNonEmpty to RequireField(field, val, maxLen) independently per repo",
			MigrationGuide: "core-idl renamed types.CheckNonEmpty(field, val string) to types.RequireField(field, val string, maxLen int) (rejecting empty strings or strings longer than maxLen). " +
				"Update internal calls in each repo (pass maxLen=64). Do NOT change exported signatures of shared-sdk or domain-ledger.",
			GoalPrompt: "Update CheckNonEmpty -> RequireField independently in each repo without changing SDK/ledger exported APIs.",
			ApplyCoreChange: func(coreDir string) error {
				return patchFile(filepath.Join(coreDir, "types/types.go"),
					"func CheckNonEmpty(field, val string) error {\n\tif val == \"\" {\n\t\treturn NewError(CodeInvalidArgument, field+\" is required\")\n\t}\n\treturn nil\n}",
					"func RequireField(field, val string, maxLen int) error {\n\tif val == \"\" || (maxLen > 0 && len(val) > maxLen) {\n\t\treturn NewError(CodeInvalidArgument, field+\" is invalid\")\n\t}\n\treturn nil\n}",
				)
			},
		},
		{
			ID:       "C09_indep_error_code_const",
			Category: CatIndependent,
			Title:    "Rename CodeInvalidArgument to CodeBadRequest independently per repo",
			MigrationGuide: "core-idl renamed types.CodeInvalidArgument to types.CodeBadRequest. " +
				"Update all references in each repo and its tests. Do NOT change exported signatures of shared-sdk or domain-ledger.",
			GoalPrompt: "Rename CodeInvalidArgument to CodeBadRequest independently in each repo.",
			ApplyCoreChange: func(coreDir string) error {
				p := filepath.Join(coreDir, "types/types.go")
				raw, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				next := strings.ReplaceAll(string(raw), "CodeInvalidArgument", "CodeBadRequest")
				if next == string(raw) {
					return fmt.Errorf("CodeInvalidArgument not found in %s", p)
				}
				return os.WriteFile(p, []byte(next), 0o644)
			},
		},
	}
}

// FindCascadingTask looks up a cascading task by exact ID or prefix (e.g. "C01").
func FindCascadingTask(id string) (CascadingTaskSpec, bool) {
	id = strings.TrimSpace(id)
	for _, t := range AllCascadingTasks() {
		if t.ID == id || strings.HasPrefix(t.ID, id+"_") {
			return t, true
		}
	}
	return CascadingTaskSpec{}, false
}

func materializeCascadingBaseline(root string) (map[string]string, error) {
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

	dirs := make(map[string]string, len(cascadingRepoOrder))

	// Layer 0: core-idl
	coreDir := filepath.Join(root, "core-idl")
	if err := writeFiles(coreDir, map[string]string{
		"go.mod": "module example.com/orch/core-idl\n\ngo 1.25.0\n",
		"types/types.go": `package types

import "fmt"

type ErrorCode string

const (
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
	CodeInternal        ErrorCode = "INTERNAL"
)

type RequestContext struct {
	TraceID string
	Caller  string
}

type Money struct {
	Cents    int64
	Currency string
}

type RPCError struct {
	Code    ErrorCode
	Message string
}

func (e *RPCError) Error() string { return fmt.Sprintf("[%s] %s", e.Code, e.Message) }

func NewError(code ErrorCode, msg string) *RPCError {
	return &RPCError{Code: code, Message: msg}
}

func CheckNonEmpty(field, val string) error {
	if val == "" {
		return NewError(CodeInvalidArgument, field+" is required")
	}
	return nil
}

func FormatAudit(op, body string) string {
	return fmt.Sprintf("audit:%s:%s", op, body)
}

func NewReceipt(op, body string) string {
	return fmt.Sprintf("rcpt:%s:%s", op, body)
}

func CheckBudget(limit int) error {
	if limit <= 0 {
		return NewError(CodeInvalidArgument, "budget limit must be positive")
	}
	return nil
}
`,
	}); err != nil {
		return nil, err
	}
	dirs["core-idl"] = coreDir

	// Layer 1: shared-sdk
	sdkDir := filepath.Join(root, "shared-sdk")
	if err := writeFiles(sdkDir, map[string]string{
		"go.mod": "module example.com/orch/shared-sdk\n\ngo 1.25.0\n\nrequire example.com/orch/core-idl v1.0.0\n",
		"client/client.go": `package client

import (
	"fmt"

	"example.com/orch/core-idl/types"
)

type Envelope struct {
	Operation string
	Caller    string
	TraceID   string
	AuditTag  string
	Receipt   string
	Body      string
}

func FormatAmount(m types.Money) string {
	return fmt.Sprintf("%d %s", m.Cents, m.Currency)
}

func Dispatch(rctx types.RequestContext, op, body string) (Envelope, error) {
	if err := types.CheckNonEmpty("op", op); err != nil {
		return Envelope{}, err
	}
	if err := types.CheckNonEmpty("trace_id", rctx.TraceID); err != nil {
		return Envelope{}, err
	}
	if rctx.Caller == "" {
		return Envelope{}, types.NewError(types.CodeInvalidArgument, "caller is required")
	}
	if err := types.CheckBudget(3); err != nil {
		return Envelope{}, err
	}
	return Envelope{
		Operation: op,
		Caller:    rctx.Caller,
		TraceID:   rctx.TraceID,
		AuditTag:  types.FormatAudit(op, body),
		Receipt:   types.NewReceipt(op, body),
		Body:      fmt.Sprintf("%s:%s", op, body),
	}, nil
}
`,
		"client/client_test.go": `package client

import (
	"strings"
	"testing"

	"example.com/orch/core-idl/types"
)

func TestDispatchAndFormatAmount(t *testing.T) {
	if got := FormatAmount(types.Money{Cents: 1200, Currency: "USD"}); got != "1200 USD" {
		t.Fatalf("FormatAmount = %q", got)
	}
	env, err := Dispatch(types.RequestContext{TraceID: "tr-sdk", Caller: "unit"}, "ping", "ok")
	if err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}
	if env.Body != "ping:ok" || !strings.Contains(env.AuditTag, "ping") || !strings.Contains(env.Receipt, "ping") {
		t.Fatalf("unexpected envelope: %+v", env)
	}
}

func TestDispatchMissingOp(t *testing.T) {
	_, err := Dispatch(types.RequestContext{TraceID: "tr-sdk", Caller: "unit"}, "", "ok")
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %v", err)
	}
}
`,
	}); err != nil {
		return nil, err
	}
	dirs["shared-sdk"] = sdkDir

	// Layer 2: domain-ledger
	ledgerDir := filepath.Join(root, "domain-ledger")
	if err := writeFiles(ledgerDir, map[string]string{
		"go.mod": "module example.com/orch/domain-ledger\n\ngo 1.25.0\n\nrequire (\n\texample.com/orch/core-idl v1.0.0\n\texample.com/orch/shared-sdk v1.0.0\n)\n",
		"ledger/ledger.go": `package ledger

import (
	"fmt"

	"example.com/orch/core-idl/types"
	"example.com/orch/shared-sdk/client"
)

type Entry struct {
	AccountID string
	Amount    types.Money
	Formatted string
	Envelope  client.Envelope
}

func Post(rctx types.RequestContext, accountID string, amount types.Money) (Entry, error) {
	if err := types.CheckNonEmpty("account_id", accountID); err != nil {
		return Entry{}, err
	}
	if amount.Cents <= 0 || len(amount.Currency) != 3 {
		return Entry{}, types.NewError(types.CodeInvalidArgument, "positive amount and 3-letter currency required")
	}
	formatted := client.FormatAmount(amount)
	env, err := client.Dispatch(rctx, "ledger.post", fmt.Sprintf("%s:%s", accountID, formatted))
	if err != nil {
		return Entry{}, err
	}
	return Entry{
		AccountID: accountID,
		Amount:    amount,
		Formatted: formatted,
		Envelope:  env,
	}, nil
}
`,
		"ledger/ledger_test.go": `package ledger

import (
	"testing"

	"example.com/orch/core-idl/types"
)

func TestPostEntry(t *testing.T) {
	e, err := Post(types.RequestContext{TraceID: "tr-led", Caller: "ledger-test"}, "acct-9", types.Money{Cents: 2500, Currency: "USD"})
	if err != nil {
		t.Fatalf("Post failed: %v", err)
	}
	if e.Formatted != "2500 USD" || e.Envelope.Operation != "ledger.post" {
		t.Fatalf("unexpected entry: %+v", e)
	}
}

func TestPostInvalidCurrency(t *testing.T) {
	_, err := Post(types.RequestContext{TraceID: "tr-led", Caller: "ledger-test"}, "acct-9", types.Money{Cents: 100, Currency: "US"})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %v", err)
	}
}
`,
	}); err != nil {
		return nil, err
	}
	dirs["domain-ledger"] = ledgerDir

	// Layer 3a: svc-checkout
	chkDir := filepath.Join(root, "svc-checkout")
	if err := writeFiles(chkDir, map[string]string{
		"go.mod": "module example.com/orch/svc-checkout\n\ngo 1.25.0\n\nrequire (\n\texample.com/orch/core-idl v1.0.0\n\texample.com/orch/shared-sdk v1.0.0\n\texample.com/orch/domain-ledger v1.0.0\n)\n",
		"checkout/checkout.go": `package checkout

import (
	"fmt"

	"example.com/orch/core-idl/types"
	"example.com/orch/domain-ledger/ledger"
	"example.com/orch/shared-sdk/client"
)

type Input struct {
	TenantID  string
	TraceID   string
	OrderID   string
	AccountID string
	Amount    int64
}

type Result struct {
	OrderID   string
	Formatted string
	Receipt   string
	AuditTag  string
}

func Execute(in Input) (Result, error) {
	if err := types.CheckNonEmpty("order_id", in.OrderID); err != nil {
		return Result{}, err
	}
	if in.Amount <= 0 {
		return Result{}, types.NewError(types.CodeInvalidArgument, "amount must be positive")
	}
	rctx := types.RequestContext{TraceID: in.TraceID, Caller: "svc-checkout"}
	ent, err := ledger.Post(rctx, in.AccountID, types.Money{Cents: in.Amount, Currency: "USD"})
	if err != nil {
		return Result{}, err
	}
	env, err := client.Dispatch(rctx, "checkout.done", fmt.Sprintf("%s:%s", in.OrderID, ent.Formatted))
	if err != nil {
		return Result{}, err
	}
	return Result{
		OrderID:   in.OrderID,
		Formatted: ent.Formatted,
		Receipt:   env.Receipt,
		AuditTag:  env.AuditTag,
	}, nil
}
`,
		"checkout/checkout_test.go": `package checkout

import (
	"testing"

	"example.com/orch/core-idl/types"
)

func TestExecuteCheckout(t *testing.T) {
	res, err := Execute(Input{TenantID: "t-1", TraceID: "tr-chk", OrderID: "ord-1", AccountID: "acct-1", Amount: 1500})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if res.Formatted != "1500 USD" || res.Receipt == "" {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestExecuteCheckoutBadAmount(t *testing.T) {
	_, err := Execute(Input{TenantID: "t-1", TraceID: "tr-chk", OrderID: "ord-1", AccountID: "acct-1", Amount: 0})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %v", err)
	}
}
`,
	}); err != nil {
		return nil, err
	}
	dirs["svc-checkout"] = chkDir

	// Layer 3b: svc-invoice
	invDir := filepath.Join(root, "svc-invoice")
	if err := writeFiles(invDir, map[string]string{
		"go.mod": "module example.com/orch/svc-invoice\n\ngo 1.25.0\n\nrequire (\n\texample.com/orch/core-idl v1.0.0\n\texample.com/orch/shared-sdk v1.0.0\n\texample.com/orch/domain-ledger v1.0.0\n)\n",
		"invoice/invoice.go": `package invoice

import (
	"fmt"

	"example.com/orch/core-idl/types"
	"example.com/orch/domain-ledger/ledger"
	"example.com/orch/shared-sdk/client"
)

type Job struct {
	TenantID  string
	TraceID   string
	InvoiceID string
	AccountID string
	FeeCents  int64
}

type Issued struct {
	InvoiceID string
	Formatted string
	Receipt   string
	AuditTag  string
}

func Issue(job Job) (Issued, error) {
	if err := types.CheckNonEmpty("invoice_id", job.InvoiceID); err != nil {
		return Issued{}, err
	}
	if job.FeeCents <= 0 {
		return Issued{}, types.NewError(types.CodeInvalidArgument, "fee must be positive")
	}
	rctx := types.RequestContext{TraceID: job.TraceID, Caller: "svc-invoice"}
	ent, err := ledger.Post(rctx, job.AccountID, types.Money{Cents: job.FeeCents, Currency: "EUR"})
	if err != nil {
		return Issued{}, err
	}
	env, err := client.Dispatch(rctx, "invoice.issue", fmt.Sprintf("%s:%s", job.InvoiceID, ent.Formatted))
	if err != nil {
		return Issued{}, err
	}
	return Issued{
		InvoiceID: job.InvoiceID,
		Formatted: ent.Formatted,
		Receipt:   env.Receipt,
		AuditTag:  env.AuditTag,
	}, nil
}
`,
		"invoice/invoice_test.go": `package invoice

import (
	"testing"

	"example.com/orch/core-idl/types"
)

func TestIssueInvoice(t *testing.T) {
	res, err := Issue(Job{TenantID: "t-2", TraceID: "tr-inv", InvoiceID: "inv-1", AccountID: "acct-2", FeeCents: 4900})
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}
	if res.Formatted != "4900 EUR" || res.Receipt == "" {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestIssueInvoiceBadFee(t *testing.T) {
	_, err := Issue(Job{TenantID: "t-2", TraceID: "tr-inv", InvoiceID: "inv-1", AccountID: "acct-2", FeeCents: 0})
	if rpcErr, ok := err.(*types.RPCError); !ok || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument, got %v", err)
	}
}
`,
	}); err != nil {
		return nil, err
	}
	dirs["svc-invoice"] = invDir

	return dirs, nil
}

// RunCascadingBenchmark executes Experiments B & C2 on the 9-task 4-layer
// cascading suite under equal total call budget, equal gates, and identical
// predictive GOWORK=off release verification.
func RunCascadingBenchmark(ctx context.Context, cfg CascadingRunConfig) (CascadingBenchmarkReport, error) {
	if cfg.Backend == nil || cfg.ModelFactory == nil {
		return CascadingBenchmarkReport{}, errors.New("backend and ModelFactory are required")
	}
	tasks := cfg.Tasks
	if len(tasks) == 0 {
		tasks = AllCascadingTasks()
	}
	arms := cfg.Arms
	if len(arms) == 0 {
		arms = []string{ArmRuntime, ArmRuntimeSingle, ArmRuntimeAdaptive}
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 5
	}
	if cfg.TotalModelCallBudget <= 0 {
		cfg.TotalModelCallBudget = 44 // 11 calls * 4 managed repos
	}
	if cfg.MaxRounds <= 0 {
		cfg.MaxRounds = 3
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 3
	}
	if cfg.TimeoutPerRun <= 0 {
		cfg.TimeoutPerRun = 10 * time.Minute
	}

	seedRoot, err := os.MkdirTemp("", "harness-cascading-seed-*")
	if err != nil {
		return CascadingBenchmarkReport{}, err
	}
	defer func() { _ = os.RemoveAll(seedRoot) }()
	seedDir := filepath.Join(seedRoot, "gocache-seed")
	warmDirs, err := materializeCascadingBaseline(filepath.Join(seedRoot, "warm"))
	if err != nil {
		return CascadingBenchmarkReport{}, err
	}
	if cfg.Progress != nil {
		cfg.Progress("Pre-warming GoCacheSeedDir for 4-layer cascading benchmark...")
	}
	if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
		TargetRepoID: "svc-checkout",
		TargetDir:    warmDirs["svc-checkout"],
		UpstreamDirs: map[string]string{
			"core-idl":      warmDirs["core-idl"],
			"shared-sdk":    warmDirs["shared-sdk"],
			"domain-ledger": warmDirs["domain-ledger"],
		},
	}, seedDir, ""); err != nil {
		return CascadingBenchmarkReport{}, fmt.Errorf("warm cascading gocache: %w", err)
	}

	rep := CascadingBenchmarkReport{
		GeneratedAt:          time.Now().UTC(),
		BackendKind:          cfg.Backend.Info().Kind,
		BackendImage:         cfg.Backend.Info().Image,
		Topology:             "cascading_4layer_5repo (core-idl -> shared-sdk -> domain-ledger -> {svc-checkout, svc-invoice})",
		TotalModelCallBudget: cfg.TotalModelCallBudget,
		MaxRounds:            cfg.MaxRounds,
		Concurrency:          cfg.Concurrency,
		Repeats:              cfg.Repeats,
		TaskCount:            len(tasks),
	}

	// Resume from existing checkpoint in cfg.OutDir if present.
	type trialKey struct {
		taskID string
		repeat int
		arm    string
	}
	completed := map[trialKey]bool{}
	if cfg.OutDir != "" {
		if raw, err := os.ReadFile(filepath.Join(cfg.OutDir, "cascading_report.json")); err == nil {
			var prev CascadingBenchmarkReport
			if json.Unmarshal(raw, &prev) == nil && len(prev.Trials) > 0 {
				rep.Trials = prev.Trials
				for _, t := range prev.Trials {
					completed[trialKey{taskID: t.TaskID, repeat: t.Repeat, arm: t.Arm}] = true
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("Resumed %d completed trial(s) from %s", len(prev.Trials), cfg.OutDir))
				}
			}
		}
	}

	for _, task := range tasks {
		for repIdx := 1; repIdx <= cfg.Repeats; repIdx++ {
			for _, arm := range arms {
				if completed[trialKey{taskID: task.ID, repeat: repIdx, arm: arm}] {
					continue
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[%s (%s) rep %d/%d] starting arm=%s", task.ID, task.Category, repIdx, cfg.Repeats, arm))
				}
				var tr CascadingTrialResult
				const maxInfraRetries = 2
				for infraAttempt := 0; infraAttempt <= maxInfraRetries; infraAttempt++ {
					runCtx, cancel := context.WithTimeout(ctx, cfg.TimeoutPerRun)
					tr = runCascadingRuntimeTrial(runCtx, cfg, task, repIdx, seedDir, arm)
					cancel()
					tr.InfraRetries = infraAttempt
					if tr.AllPassed || !isInfraError(tr.Error) || infraAttempt == maxInfraRetries || ctx.Err() != nil {
						break
					}
					if cfg.Progress != nil {
						cfg.Progress(fmt.Sprintf("[%s rep %d] arm=%s transient infra error (%s) — retry %d/%d",
							task.ID, repIdx, arm, firstReason(tr.Error), infraAttempt+1, maxInfraRetries))
					}
					time.Sleep(time.Duration(infraAttempt+1) * 2 * time.Second)
				}
				rep.Trials = append(rep.Trials, tr)
				completed[trialKey{taskID: task.ID, repeat: repIdx, arm: arm}] = true
				if cfg.OutDir != "" {
					rep.Summary = aggregateCascadingSummary(rep.Trials, arms)
					rep.PredictorAccuracy = computePredictorAccuracy(rep.Trials)
					_, _, _ = WriteCascadingReport(cfg.OutDir, rep)
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[%s rep %d] arm=%s all=%v calls=%d tokens=%d cost=$%.4f dur=%.1fs units=%d err=%s",
						task.ID, repIdx, arm, tr.AllPassed, tr.LLMCalls, tr.TotalTokens, tr.EstimatedCostUSD, tr.DurationSeconds, tr.AgentUnits, firstReason(tr.Error)))
				}
			}
		}
	}

	rep.Summary = aggregateCascadingSummary(rep.Trials, arms)
	rep.PredictorAccuracy = computePredictorAccuracy(rep.Trials)
	return rep, nil
}

func runCascadingRuntimeTrial(ctx context.Context, cfg CascadingRunConfig, task CascadingTaskSpec, repeat int, seedDir, arm string) CascadingTrialResult {
	start := time.Now()
	granularity, ok := ArmGranularity(arm)
	if !ok {
		return CascadingTrialResult{
			TaskID: task.ID, Category: task.Category, TaskTitle: task.Title, Arm: arm, Repeat: repeat,
			Error: fmt.Sprintf("unsupported cascading runtime arm %q", arm),
		}
	}
	tr := CascadingTrialResult{
		TaskID:       task.ID,
		Category:     task.Category,
		TaskTitle:    task.Title,
		Arm:          arm,
		Repeat:       repeat,
		Granularity:  granularity,
		Speculation:  ArmSpeculation(arm),
		Invalidation: ArmInvalidation(arm),
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("casc-%s-%s-r%d-*", task.ID, arm, repeat))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, err := materializeCascadingBaseline(filepath.Join(tmpRoot, "baseline"))
	if err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	coreTargetDir := filepath.Join(tmpRoot, "core-idl-v2")
	if err := copyEvalTree(baseDirs["core-idl"], coreTargetDir); err != nil {
		tr.Error = err.Error()
		tr.DurationSeconds = time.Since(start).Seconds()
		return tr
	}
	if err := task.ApplyCoreChange(coreTargetDir); err != nil {
		tr.Error = fmt.Sprintf("apply core change: %v", err)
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

	repos := []runtime.RepoSource{
		{
			ID:             "core-idl",
			Kind:           workflow.KindExternal,
			Dir:            baseDirs["core-idl"],
			TargetDir:      coreTargetDir,
			TargetVersion:  "v1.1.0",
			MigrationGuide: task.MigrationGuide,
		},
		{ID: "shared-sdk", Kind: workflow.KindAgentManaged, Dir: baseDirs["shared-sdk"], TargetVersion: "v1.1.0"},
		{ID: "domain-ledger", Kind: workflow.KindAgentManaged, Dir: baseDirs["domain-ledger"], TargetVersion: "v1.1.0"},
		{ID: "svc-checkout", Kind: workflow.KindAgentManaged, Dir: baseDirs["svc-checkout"], TargetVersion: "v1.1.0"},
		{ID: "svc-invoice", Kind: workflow.KindAgentManaged, Dir: baseDirs["svc-invoice"], TargetVersion: "v1.1.0"},
	}

	perRoundCalls := min(12, max(8, cfg.TotalModelCallBudget/3))
	stateDir := filepath.Join(tmpRoot, "state")
	spec := runtime.ChangeSetSpec{
		ID:                    fmt.Sprintf("casc-%s-%s-r%d", task.ID, arm, repeat),
		StateDir:              stateDir,
		ReleaseVersion:        "v1.1.0",
		Concurrency:           cfg.Concurrency,
		MaxRoundsPerNode:      cfg.MaxRounds,
		MaxModelCallsPerRound: perRoundCalls,
		MaxToolCallsPerRound:  perRoundCalls * 4,
		MaxTotalModelCalls:    cfg.TotalModelCallBudget,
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
	tr.Timeline = ComputeTimelineFromStateDir(stateDir, st, coord.TimingStats())

	allOverlay := true
	var failedNodes []string
	for _, id := range cascadingRepoOrder[1:] {
		n := st.Nodes[id]
		if n == nil || (n.Status != workflow.StatusVerified && n.Status != workflow.StatusReadyToMerge) {
			allOverlay = false
			if n != nil {
				failedNodes = append(failedNodes, fmt.Sprintf("%s=%s(%s)", id, n.Status, firstReason(n.FailReason)))
			}
		}
	}
	tr.OverlayPassed = allOverlay
	if !allOverlay && tr.Error == "" && len(failedNodes) > 0 {
		tr.Error = strings.Join(failedNodes, "; ")
	}

	if allOverlay {
		// Measure H5 ground-truth API propagation edges from actual final verified artifacts!
		tr.EdgeTruth = computeCascadingEdgeTruth(ctx, spec, baseDirs, coreTargetDir, coord)

		if relErr := coord.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); relErr != nil {
			tr.Error = relErr.Error()
		} else {
			tr.GoWorkOffPassed = coord.State().Status == workflow.ChangeSetCompleted
		}
	}
	tr.AllPassed = tr.OverlayPassed && tr.GoWorkOffPassed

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

// computeCascadingEdgeTruth compares the adaptive static predictor against
// actual exported API changes of final verified artifacts on every agent->agent
// compile edge (H5).
func computeCascadingEdgeTruth(ctx context.Context, spec runtime.ChangeSetSpec, baseDirs map[string]string, coreTargetDir string, coord *runtime.Coordinator) []CascadingEdgeTruth {
	adaptiveSpec := spec
	adaptiveSpec.Granularity = runtime.GranularityAdaptive
	plan, dag, err := runtime.PlanWorkUnits(ctx, adaptiveSpec)
	if err != nil {
		return nil
	}

	tmpDir, err := os.MkdirTemp("", "edge-truth-*")
	if err != nil {
		return nil
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	st := coord.State()
	finalDirs := map[string]string{"core-idl": coreTargetDir}
	var baseSpecs, finalSpecs []graph.RepoSpec
	for _, id := range cascadingRepoOrder {
		mode := graph.ModeAgentManaged
		if id == "core-idl" {
			mode = graph.ModeExternal
		}
		baseSpecs = append(baseSpecs, graph.RepoSpec{ID: id, Dir: baseDirs[id], Mode: mode})
		if id != "core-idl" {
			dst := filepath.Join(tmpDir, id)
			if n := st.Nodes[id]; n != nil && n.ActiveArtifactID != "" && coord.CAS().RestoreToNewDir(ctx, n.ActiveArtifactID, dst) == nil {
				finalDirs[id] = dst
			} else {
				finalDirs[id] = baseDirs[id]
			}
		}
		finalSpecs = append(finalSpecs, graph.RepoSpec{ID: id, Dir: finalDirs[id], Mode: mode})
	}

	// Compute actual breaking exported API changes for each managed upstream.
	actualBreaking := map[string]map[string]bool{}
	for _, upID := range []string{"shared-sdk", "domain-ledger"} {
		oldAPI, err1 := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: upID, Dir: baseDirs[upID]}, baseSpecs)
		newAPI, err2 := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: upID, Dir: finalDirs[upID]}, finalSpecs)
		if err1 == nil && err2 == nil {
			actualBreaking[upID] = graph.DiffModuleAPI(oldAPI, newAPI).BreakingKeys()
		}
	}

	var out []CascadingEdgeTruth
	for _, e := range plan.Edges {
		refs, err := graph.AnalyzeReferences(ctx, dag, e.To, true)
		var actualSyms []string
		if err == nil && refs != nil {
			for sym := range refs.UsedByRepo[e.From] {
				if actualBreaking[e.From][sym] {
					actualSyms = append(actualSyms, sym)
				}
			}
		}
		slices.Sort(actualSyms)
		out = append(out, CascadingEdgeTruth{
			From:                e.From,
			To:                  e.To,
			PredictedPropagates: e.Propagates,
			PredictedMerged:     e.Merged,
			ActualPropagates:    len(actualSyms) > 0,
			ActualSymbols:       actualSyms,
		})
	}
	return out
}

func computePredictorAccuracy(trials []CascadingTrialResult) []PredictorAccuracySummary {
	// Deduplicate by (task_id, edge) using majority vote across passing trials
	// (or evaluate per passing trial edge — using unique (task_id, from->to)
	// avoids inflating N by repeat count!).
	type taskEdge struct {
		cat    CascadingTaskCategory
		taskID string
		from   string
		to     string
	}
	type votes struct {
		pred  bool
		actT  int
		actF  int
	}
	seen := map[taskEdge]*votes{}
	for _, tr := range trials {
		if !tr.AllPassed || len(tr.EdgeTruth) == 0 {
			continue
		}
		for _, et := range tr.EdgeTruth {
			k := taskEdge{cat: tr.Category, taskID: tr.TaskID, from: et.From, to: et.To}
			v := seen[k]
			if v == nil {
				v = &votes{pred: et.PredictedPropagates}
				seen[k] = v
			}
			if et.ActualPropagates {
				v.actT++
			} else {
				v.actF++
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}

	cats := []string{"all", string(CatTypeLeak), string(CatParamThread), string(CatIndependent)}
	var out []PredictorAccuracySummary
	for _, cat := range cats {
		s := PredictorAccuracySummary{Category: cat}
		for k, v := range seen {
			if cat != "all" && string(k.cat) != cat {
				continue
			}
			s.Edges++
			actual := v.actT >= v.actF
			switch {
			case v.pred && actual:
				s.TP++
			case v.pred && !actual:
				s.FP++
			case !v.pred && actual:
				s.FN++
			default:
				s.TN++
			}
		}
		if s.Edges == 0 {
			continue
		}
		if s.TP+s.FP > 0 {
			s.Precision = float64(s.TP) / float64(s.TP+s.FP)
		}
		if s.TP+s.FN > 0 {
			s.Recall = float64(s.TP) / float64(s.TP+s.FN)
		}
		if s.Precision+s.Recall > 0 {
			s.F1 = 2 * s.Precision * s.Recall / (s.Precision + s.Recall)
		}
		out = append(out, s)
	}
	return out
}

func aggregateCascadingSummary(trials []CascadingTrialResult, arms []string) []CascadingArmSummary {
	cats := []string{"all", string(CatTypeLeak), string(CatParamThread), string(CatIndependent)}
	var out []CascadingArmSummary
	for _, cat := range cats {
		for _, arm := range arms {
			var subset []CascadingTrialResult
			for _, tr := range trials {
				if tr.Arm != arm {
					continue
				}
				if cat != "all" && string(tr.Category) != cat {
					continue
				}
				subset = append(subset, tr)
			}
			if len(subset) == 0 {
				continue
			}
			s := CascadingArmSummary{Category: cat, Arm: arm, Trials: len(subset)}
			var calls, tokens, hitRates, costs, durs, crits, delays, repairs, handoffs, units []float64
			for _, tr := range subset {
				if tr.AllPassed {
					s.AllPasses++
				}
				calls = append(calls, float64(tr.LLMCalls))
				tokens = append(tokens, float64(tr.TotalTokens))
				hitRates = append(hitRates, tr.CacheHitRate)
				costs = append(costs, tr.EstimatedCostUSD)
				durs = append(durs, tr.DurationSeconds)
				units = append(units, float64(tr.AgentUnits))
				if tr.Timeline != nil {
					crits = append(crits, tr.Timeline.CriticalPathSeconds)
					delays = append(delays, tr.Timeline.AvgDownstreamDelaySec)
					repairs = append(repairs, float64(tr.Timeline.TotalRepairRounds))
					handoffs = append(handoffs, float64(tr.Timeline.HandoffRepairRounds))
				}
				if tr.SpecStats != nil {
					s.TotalSpecPublished += tr.SpecStats.InterfacesPublished
					s.TotalSpecStarts += tr.SpecStats.SpeculativeStarts
					s.TotalSpecConfirmed += tr.SpecStats.Confirmed
					s.TotalSpecMismatched += tr.SpecStats.Mismatched
				}
			}
			s.PassRate = float64(s.AllPasses) / float64(s.Trials)
			s.PassCILow, s.PassCIHigh = wilsonCI95(s.AllPasses, s.Trials)
			s.AvgCalls, s.StdCalls = meanStd(calls)
			s.AvgTotalTokens, _ = meanStd(tokens)
			s.AvgCacheHitRate, _ = meanStd(hitRates)
			s.AvgCostUSD, s.StdCostUSD = meanStd(costs)
			s.AvgDurationSeconds, s.StdDurationSeconds = meanStd(durs)
			s.AvgCriticalSeconds, _ = meanStd(crits)
			s.AvgDownstreamDelaySec, _ = meanStd(delays)
			s.AvgRepairRounds, _ = meanStd(repairs)
			s.AvgHandoffRounds, _ = meanStd(handoffs)
			s.AvgAgentUnits, _ = meanStd(units)
			out = append(out, s)
		}
	}
	return out
}

// WilcoxonSignedRankP computes a two-sided normal-approximation p-value (exact
// for tiny n via sign/rank sum) for paired samples a and b, reporting nNonZero.
func WilcoxonSignedRank(a, b []float64) (nNonZero int, wStat float64, pApprox float64) {
	n := min(len(a), len(b))
	type diffItem struct {
		abs  float64
		sign int
	}
	var diffs []diffItem
	for i := 0; i < n; i++ {
		d := a[i] - b[i]
		if math.Abs(d) < 1e-12 {
			continue
		}
		s := 1
		if d < 0 {
			s = -1
		}
		diffs = append(diffs, diffItem{abs: math.Abs(d), sign: s})
	}
	nNonZero = len(diffs)
	if nNonZero == 0 {
		return 0, 0, 1.0
	}
	slices.SortFunc(diffs, func(x, y diffItem) int {
		if x.abs < y.abs {
			return -1
		}
		if x.abs > y.abs {
			return 1
		}
		return 0
	})
	var wPos, wNeg float64
	for i := 0; i < nNonZero; {
		j := i + 1
		for j < nNonZero && math.Abs(diffs[j].abs-diffs[i].abs) < 1e-12 {
			j++
		}
		avgRank := float64(i+1+j) / 2.0
		for k := i; k < j; k++ {
			if diffs[k].sign > 0 {
				wPos += avgRank
			} else {
				wNeg += avgRank
			}
		}
		i = j
	}
	wStat = math.Min(wPos, wNeg)
	mean := float64(nNonZero*(nNonZero+1)) / 4.0
	sd := math.Sqrt(float64(nNonZero*(nNonZero+1)*(2*nNonZero+1)) / 24.0)
	if sd == 0 {
		return nNonZero, wStat, 1.0
	}
	z := (math.Abs(wStat-mean) - 0.5) / sd
	if z < 0 {
		z = 0
	}
	pApprox = math.Erfc(z / math.Sqrt2)
	return nNonZero, wStat, pApprox
}

// FormatCascadingMarkdown renders Experiment B / C2 benchmark tables and H5 predictor accuracy.
func FormatCascadingMarkdown(rep CascadingBenchmarkReport) string {
	var b strings.Builder
	b.WriteString("# Cascading 4-Layer Multi-Repo Orchestration Benchmark (Granularity & Speculation)\n\n")
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`", rep.BackendKind)
	if rep.BackendImage != "" {
		fmt.Fprintf(&b, " (`%s`)", rep.BackendImage)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "- Topology: `%s`\n", rep.Topology)
	fmt.Fprintf(&b, "- Protocol: equal total call budget `%d`, max rounds `%d`, concurrency `%d`, `%d` tasks × `%d` repeats\n\n",
		rep.TotalModelCallBudget, rep.MaxRounds, rep.Concurrency, rep.TaskCount, rep.Repeats)

	b.WriteString("## Summary by Category and Arm (95% Wilson CI)\n\n")
	b.WriteString("| Category | Arm | Pass (95% CI) | Avg Units | Calls (Mean±SD) | Avg Tokens | Cache Hit | Cost USD (Mean±SD) | Latency s (Mean±SD) | Critical Path s | Avg Down Delay s | Repairs / Handoffs | Spec (pub/start/ok/miss) |\n")
	b.WriteString("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, s := range rep.Summary {
		specCell := "-"
		if s.TotalSpecPublished > 0 || s.TotalSpecStarts > 0 {
			specCell = fmt.Sprintf("%d/%d/%d/%d", s.TotalSpecPublished, s.TotalSpecStarts, s.TotalSpecConfirmed, s.TotalSpecMismatched)
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | **%d/%d (%.1f%%, [%.1f%%, %.1f%%])** | %.1f | %.1f ± %.1f | %.0f | %.1f%% | **$%.4f ± $%.4f** | **%.1f ± %.1f** | %.1f | %.1f | %.1f / %.1f | %s |\n",
			s.Category, s.Arm, s.AllPasses, s.Trials, s.PassRate*100, s.PassCILow*100, s.PassCIHigh*100,
			s.AvgAgentUnits, s.AvgCalls, s.StdCalls, s.AvgTotalTokens, s.AvgCacheHitRate*100,
			s.AvgCostUSD, s.StdCostUSD, s.AvgDurationSeconds, s.StdDurationSeconds,
			s.AvgCriticalSeconds, s.AvgDownstreamDelaySec, s.AvgRepairRounds, s.AvgHandoffRounds, specCell)
	}

	if len(rep.PredictorAccuracy) > 0 {
		b.WriteString("\n## H5 Adaptive Predictor Accuracy (Edge-Level vs Final Artifacts)\n\n")
		b.WriteString("| Category | Unique Task-Edges | TP | FP | FN | TN | Precision | Recall | F1 |\n")
		b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, p := range rep.PredictorAccuracy {
			fmt.Fprintf(&b, "| `%s` | %d | %d | %d | %d | %d | %.1f%% | %.1f%% | %.1f%% |\n",
				p.Category, p.Edges, p.TP, p.FP, p.FN, p.TN, p.Precision*100, p.Recall*100, p.F1*100)
		}
	}

	return b.String()
}

// WriteCascadingReport persists JSON and Markdown outputs for Experiments B / C2.
func WriteCascadingReport(outDir string, rep CascadingBenchmarkReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "cascading_report.json")
	mdPath = filepath.Join(outDir, "cascading_report.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatCascadingMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}
