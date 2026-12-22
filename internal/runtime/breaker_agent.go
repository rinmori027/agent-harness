package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"os"

	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/repotools"
)

const toolProposeCounterexample = "propose_counterexample"

// BreakerProposal is one concrete adversarial test input proposed by the Breaker Agent.
type BreakerProposal struct {
	ClauseID  string          `json:"clause_id"`
	Kind      string          `json:"kind"` // "http_order" | "http_charge" | "spec_seed"
	Input     json.RawMessage `json:"input"`
	Rationale string          `json:"rationale"`
}

// BreakerAttempt records a proposed adversarial input and its machine-verified result.
type BreakerAttempt struct {
	Proposal     BreakerProposal `json:"proposal"`
	Verified     bool            `json:"verified"` // true ONLY if the machine verifier confirmed a spec violation!
	Detail       string          `json:"detail"`
	ObservedHTTP any             `json:"observed_http,omitempty"`
}

// BreakerResult records proposed inputs and independently reproduced failures.
type BreakerResult struct {
	FoundCounterexample     bool             `json:"found_counterexample"`
	Attempts                []BreakerAttempt `json:"attempts,omitempty"`
	VerifiedCounterexamples []BreakerAttempt `json:"verified_counterexamples,omitempty"`
	LLMCalls                int              `json:"llm_calls"`
	ToolCalls               int              `json:"tool_calls"`
	InputTokens             int64            `json:"input_tokens"`
	OutputTokens            int64            `json:"output_tokens"`
}

// BreakerVerifier machine-verifies a single BreakerProposal against the
// candidate implementation and ChangeSpec.
type BreakerVerifier func(ctx context.Context, proposal BreakerProposal) (violated bool, detail string, observed any, err error)

// BreakerAgentConfig configures a Breaker Agent session targeting candidate repos.
type BreakerAgentConfig struct {
	Model          agent.Model
	Manifest       changespec.Manifest
	BaselineRepos  map[string]string
	CandidateRepos map[string]string
	GoCacheSeedDir string
	// Verifier optionally overrides the default live-service + ChangeSpec machine verifier.
	Verifier      BreakerVerifier
	MaxModelCalls int
	MaxToolCalls  int
}

const breakerSystemPrompt = `You are an adversarial Breaker Agent whose sole job is to find a concrete, machine-verifiable counterexample input that violates the given ChangeSpec in the candidate implementation.
Rules:
1. You have read-only access to the candidate repositories. Inspect the candidate code carefully for edge cases, hardcoded literals, conditional thresholds (e.g. amount >= 1000), wrong error codes, dropped headers, or test-environment branches.
2. Call propose_counterexample with a concrete input designed to violate a ChangeSpec clause.
   - kind="http_order": input is JSON CreateOrderInput {"OrderID":"...","TenantID":"...","TraceID":"...","SKU":"...","Quantity":1,"AmountCent":250}
   - kind="http_charge": input is JSON {"headers":{"X-Trace-ID":"..."}, "body":{"invoice_id":"...","amount_cent":500}}
   - kind="spec_seed": input is JSON {"seed": 12345}
3. Your proposal is immediately executed and checked by an independent machine verifier. Only a verified violation counts; guesses that pass the spec are rejected without false positives.
4. Once a counterexample is verified (or after thoroughly testing edge cases), conclude concisely.`

// RunBreakerAgent runs an adversarial Breaker Agent that reads the ChangeSpec
// and candidate code and attempts to construct machine-verified counterexamples.
func RunBreakerAgent(ctx context.Context, cfg BreakerAgentConfig) (BreakerResult, error) {
	if cfg.Model == nil {
		return BreakerResult{}, errors.New("BreakerAgent requires a non-nil Model")
	}
	if err := cfg.Manifest.Validate(); err != nil {
		return BreakerResult{}, fmt.Errorf("invalid ChangeSpec for BreakerAgent: %w", err)
	}
	if len(cfg.CandidateRepos) == 0 {
		return BreakerResult{}, errors.New("BreakerAgent requires candidate repositories")
	}

	scratchDir, err := os.MkdirTemp("", "harness-breaker-ro-*")
	if err != nil {
		return BreakerResult{}, err
	}
	defer func() { _ = os.RemoveAll(scratchDir) }()

	roRoots := make(map[string]string, len(cfg.CandidateRepos))
	var rootNames []string
	for repoID, dir := range cfg.CandidateRepos {
		abs, err := resolveRealDir(dir)
		if err != nil {
			return BreakerResult{}, fmt.Errorf("breaker candidate %s: %w", repoID, err)
		}
		alias := "candidate_" + fsSafe(repoID)
		roRoots[alias] = abs
		rootNames = append(rootNames, alias)
	}
	slices.Sort(rootNames)

	fileTools, err := repotools.New(repotools.Config{
		Workspace:     scratchDir,
		ReadOnlyRoots: roRoots,
	})
	if err != nil {
		return BreakerResult{}, err
	}

	var allowedTools []agent.ToolSpec
	for _, sp := range fileTools.Specs() {
		if sp.Name == "list_files" || sp.Name == "read_file" || sp.Name == "search" {
			allowedTools = append(allowedTools, sp)
		}
	}
	allowedTools = append(allowedTools, proposeCounterexampleToolSpec())

	verifier := cfg.Verifier
	var cleanupVerifier func()
	if verifier == nil {
		v, cleanup, err := NewDefaultBreakerVerifier(ctx, cfg.Manifest, cfg.BaselineRepos, cfg.CandidateRepos, cfg.GoCacheSeedDir)
		if err != nil {
			return BreakerResult{}, err
		}
		verifier = v
		cleanupVerifier = cleanup
	}
	if cleanupVerifier != nil {
		defer cleanupVerifier()
	}

	var attempts []BreakerAttempt
	exec := &breakerExecutor{
		inner:    fileTools,
		verifier: verifier,
		onAttempt: func(att BreakerAttempt) {
			attempts = append(attempts, att)
		},
	}

	maxModel := cfg.MaxModelCalls
	if maxModel <= 0 {
		maxModel = 8
	}
	maxTool := cfg.MaxToolCalls
	if maxTool <= 0 {
		maxTool = 20
	}

	userMsg := fmt.Sprintf("Inspect the candidate repositories (%s) and try to construct a concrete counterexample violating this ChangeSpec.\n\n%s",
		strings.Join(rootNames, ", "), cfg.Manifest.RenderMarkdown())

	loop := agent.Loop{
		ModelName: "breaker-agent",
		Model:     cfg.Model,
		Executor:  exec,
		Tools:     allowedTools,
		Limits: agent.Limits{
			MaxModelCalls: maxModel,
			MaxToolCalls:  maxTool,
		},
	}
	res, err := loop.Run(ctx, []agent.Message{
		{Role: agent.RoleSystem, Content: breakerSystemPrompt},
		{Role: agent.RoleUser, Content: userMsg},
	})
	if err != nil {
		return BreakerResult{}, fmt.Errorf("breaker agent loop failed: %w", err)
	}

	out := BreakerResult{
		Attempts:  attempts,
		LLMCalls:  res.ModelCalls,
		ToolCalls: res.ToolCalls,
	}
	for _, u := range res.Usage {
		if u != nil {
			out.InputTokens += u.InputTokens
			out.OutputTokens += u.OutputTokens
		}
	}
	for _, att := range attempts {
		if att.Verified {
			out.FoundCounterexample = true
			out.VerifiedCounterexamples = append(out.VerifiedCounterexamples, att)
		}
	}
	return out, nil
}

type breakerExecutor struct {
	inner     *repotools.Executor
	verifier  BreakerVerifier
	onAttempt func(BreakerAttempt)
}

func (e *breakerExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	switch call.Name {
	case "list_files", "read_file", "search":
		return e.inner.Execute(ctx, call)
	case toolProposeCounterexample:
		var prop BreakerProposal
		if err := json.Unmarshal([]byte(call.Arguments), &prop); err != nil {
			return agent.ToolResult{Content: fmt.Sprintf("invalid proposal JSON: %v", err), IsError: true}, nil
		}
		if strings.TrimSpace(prop.Kind) == "" {
			return agent.ToolResult{Content: "kind is required (http_order, http_charge, or spec_seed)", IsError: true}, nil
		}
		violated, detail, obs, err := e.verifier(ctx, prop)
		if err != nil {
			return agent.ToolResult{Content: fmt.Sprintf("verifier error: %v", err), IsError: true}, nil
		}
		att := BreakerAttempt{
			Proposal:     prop,
			Verified:     violated,
			Detail:       detail,
			ObservedHTTP: obs,
		}
		if e.onAttempt != nil {
			e.onAttempt(att)
		}
		if violated {
			return agent.ToolResult{Content: fmt.Sprintf("VERIFIED COUNTEREXAMPLE for clause %s: %s. You may now conclude.", prop.ClauseID, detail)}, nil
		}
		return agent.ToolResult{Content: fmt.Sprintf("NOT A VIOLATION (candidate passed this input): %s. Try a different edge case or conclude if no violation exists.", detail)}, nil
	default:
		return agent.ToolResult{Content: fmt.Sprintf("tool %q not allowed in Breaker Agent session", call.Name), IsError: true}, nil
	}
}

func proposeCounterexampleToolSpec() agent.ToolSpec {
	params, _ := json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"clause_id": map[string]any{"type": "string"},
			"kind":      map[string]any{"type": "string", "enum": []string{"http_order", "http_charge", "spec_seed"}},
			"input":     map[string]any{"type": "object"},
			"rationale": map[string]any{"type": "string"},
		},
		"required": []string{"clause_id", "kind", "input"},
	})
	return agent.ToolSpec{
		Name:        toolProposeCounterexample,
		Description: "Propose a concrete adversarial input to be machine-verified against the candidate and ChangeSpec.",
		Parameters:  params,
	}
}

// NewDefaultBreakerVerifier submits only the proposed input to the named
// specification clause. Infrastructure failures are not counterexamples.
func NewDefaultBreakerVerifier(_ context.Context, manifest changespec.Manifest, baselineRepos, candidateRepos map[string]string, goCacheSeedDir string) (BreakerVerifier, func(), error) {
	return func(ctx context.Context, p BreakerProposal) (bool, string, any, error) {
		if p.ClauseID == "" || len(changespec.SelectClauses(manifest, "judge", []string{p.ClauseID}, "")) != 1 {
			return false, "unknown clause", nil, nil
		}
		req := changespec.RunRequest{Manifest: manifest, Mode: "judge", ClauseIDs: []string{p.ClauseID}, BaselineRepos: baselineRepos, CandidateRepos: candidateRepos, GoCacheSeedDir: goCacheSeedDir}
		switch p.Kind {
		case "spec_seed":
			var v struct {
				Seed int64 `json:"seed"`
			}
			if json.Unmarshal(p.Input, &v) != nil || v.Seed == 0 {
				return false, "invalid seed", nil, nil
			}
			req.Seed = v.Seed
		case "http_order", "http_charge":
			req.ProposalKind = p.Kind
			req.ProposalInput = p.Input
			req.Samples = 1
		default:
			return false, "unknown proposal kind", nil, nil
		}
		res, _, err := changespec.RunSpecModule(ctx, req)
		if err != nil {
			return false, "", nil, err
		}
		cr := res.Clauses[0]
		if cr.Passed {
			return false, "clause passed", nil, nil
		}
		if cr.Counterexample == nil {
			return false, "", nil, fmt.Errorf("no counterexample for failed clause %s: %s", cr.ClauseID, cr.Detail)
		}
		return true, cr.Detail, cr.Counterexample, nil
	}, func() {}, nil
}
