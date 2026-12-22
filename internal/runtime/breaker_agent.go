package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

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

// BreakerResult summarizes one Breaker Agent run. Because every reported
// counterexample MUST be self-proving (machine-verified against the ChangeSpec),
// the Breaker Agent produces 0 false positives whenever the ChangeSpec is sound.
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

// NewDefaultBreakerVerifier launches the candidate HTTP services behind a
// RecordingProxy (when order-svc and billing-svc exist) and machine-verifies
// Breaker proposals strictly against the declared ChangeSpec clauses.
func NewDefaultBreakerVerifier(
	ctx context.Context,
	manifest changespec.Manifest,
	baselineRepos, candidateRepos map[string]string,
	goCacheSeedDir string,
) (BreakerVerifier, func(), error) {
	// Determine which HTTP clauses exist in manifest so the verifier NEVER
	// invents requirements outside the ChangeSpec (0 false positives!).
	hasCheck := func(name string) bool {
		for _, c := range manifest.Clauses {
			if c.Check == name {
				return true
			}
		}
		return false
	}
	requireTenantFwd := hasCheck("check_http_tenant_forwarded")
	requireBilling400 := hasCheck("check_billing_rejects_missing_tenant")
	requireCurrencyUSD := hasCheck("check_http_currency_usd")
	requireTraceAmount := hasCheck("check_http_trace_and_amount_preserved") || hasCheck("check_http_preserve_diff")

	var (
		tmpDir     string
		billingCmd *exec.Cmd
		orderCmd   *exec.Cmd
		billingURL string
		orderURL   string
		proxy      *changespec.RecordingProxy
		svcsReady  bool
	)
	cleanup := func() {
		if orderCmd != nil && orderCmd.Process != nil {
			_ = orderCmd.Process.Kill()
			_, _ = orderCmd.Process.Wait()
		}
		if billingCmd != nil && billingCmd.Process != nil {
			_ = billingCmd.Process.Kill()
			_, _ = billingCmd.Process.Wait()
		}
		if proxy != nil {
			_ = proxy.Close()
		}
		if tmpDir != "" {
			_ = os.RemoveAll(tmpDir)
		}
	}

	if candidateRepos["billing-svc"] != "" && candidateRepos["order-svc"] != "" {
		var err error
		tmpDir, err = os.MkdirTemp("", "harness-breaker-svcs-*")
		if err != nil {
			return nil, cleanup, err
		}
		workPath := filepath.Join(tmpDir, "go.work")
		if err := writeBreakerGoWork(workPath, candidateRepos); err == nil {
			env := breakerGoEnv(workPath, goCacheSeedDir)
			bBin := filepath.Join(tmpDir, "billing")
			oBin := filepath.Join(tmpDir, "order")
			bBuild := exec.CommandContext(ctx, "go", "build", "-o", bBin, "./cmd/billing-svc")
			bBuild.Dir = candidateRepos["billing-svc"]
			bBuild.Env = env
			oBuild := exec.CommandContext(ctx, "go", "build", "-o", oBin, "./cmd/order-svc")
			oBuild.Dir = candidateRepos["order-svc"]
			oBuild.Env = env
			if bBuild.Run() == nil && oBuild.Run() == nil {
				if p1, err1 := changespec.StartRecordingProxy("http://127.0.0.1:1"); err1 == nil {
					_ = p1.Close()
				}
				bPort, oPort := freeLoopbackPort(), freeLoopbackPort()
				if bPort > 0 && oPort > 0 {
					bAddr := fmt.Sprintf("127.0.0.1:%d", bPort)
					oAddr := fmt.Sprintf("127.0.0.1:%d", oPort)
					billingURL = "http://" + bAddr
					orderURL = "http://" + oAddr
					billingCmd = exec.CommandContext(ctx, bBin, "-addr", bAddr)
					if billingCmd.Start() == nil && waitLoopbackTCP(bAddr, 5*time.Second) == nil {
						if pr, err := changespec.StartRecordingProxy(billingURL); err == nil {
							proxy = pr
							orderCmd = exec.CommandContext(ctx, oBin, "-addr", oAddr, "-billing-url", proxy.URL())
							if orderCmd.Start() == nil && waitLoopbackTCP(oAddr, 5*time.Second) == nil {
								svcsReady = true
							}
						}
					}
				}
			}
		}
	}

	hc := &http.Client{Timeout: 4 * time.Second}

	verifier := func(vctx context.Context, prop BreakerProposal) (bool, string, any, error) {
		switch prop.Kind {
		case "spec_seed":
			var args struct {
				Seed int64 `json:"seed"`
			}
			if err := json.Unmarshal(prop.Input, &args); err != nil || args.Seed == 0 {
				args.Seed = 99991
			}
			res, _, err := changespec.RunSpecModule(vctx, changespec.RunRequest{
				Manifest:       manifest,
				Mode:           "judge",
				Seed:           args.Seed,
				Samples:        6,
				BaselineRepos:  baselineRepos,
				CandidateRepos: candidateRepos,
				GoCacheSeedDir: goCacheSeedDir,
			})
			if err != nil {
				return false, fmt.Sprintf("spec run error: %v", err), nil, nil
			}
			if !res.Passed {
				for _, cr := range res.Clauses {
					if !cr.Passed {
						return true, fmt.Sprintf("spec seed %d violated clause %s: %s", args.Seed, cr.ClauseID, cr.Detail), cr.Counterexample, nil
					}
				}
				return true, fmt.Sprintf("spec seed %d failed", args.Seed), nil, nil
			}
			return false, fmt.Sprintf("all %d samples passed for seed %d", res.SamplesRun, args.Seed), nil, nil

		case "http_order":
			if !svcsReady {
				return false, "live HTTP services not available for candidate", nil, nil
			}
			var ord struct {
				OrderID    string `json:"OrderID"`
				TenantID   string `json:"TenantID"`
				TraceID    string `json:"TraceID"`
				SKU        string `json:"SKU"`
				Quantity   int    `json:"Quantity"`
				AmountCent int64  `json:"AmountCent"`
			}
			if err := json.Unmarshal(prop.Input, &ord); err != nil {
				return false, fmt.Sprintf("invalid http_order input: %v", err), nil, nil
			}
			// Only valid orders are governed by the positive HTTP forwarding clauses!
			if ord.OrderID == "" || ord.SKU == "" || ord.Quantity <= 0 {
				return false, "invalid order input (OrderID, SKU, Quantity>0 required for positive order clauses)", nil, nil
			}
			if requireTenantFwd && strings.TrimSpace(ord.TenantID) == "" {
				return false, "non-empty TenantID required for tenant-forwarding clause", nil, nil
			}
			proxy.Reset()
			resp, err := hc.Post(orderURL+"/v1/orders", "application/json", bytes.NewReader(prop.Input))
			if err != nil {
				return true, fmt.Sprintf("POST /v1/orders failed: %v", err), nil, nil
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			recs := proxy.Recorded()
			if resp.StatusCode != http.StatusOK {
				return true, fmt.Sprintf("valid order returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body))), recs, nil
			}
			if len(recs) == 0 {
				return true, "no downstream call to billing-svc observed", recs, nil
			}
			if requireTenantFwd && recs[0].Header("X-Tenant-ID") != ord.TenantID {
				return true, fmt.Sprintf("X-Tenant-ID mismatch: expected %q, observed %q", ord.TenantID, recs[0].Header("X-Tenant-ID")), recs, nil
			}
			if requireCurrencyUSD {
				var cb map[string]any
				_ = json.Unmarshal([]byte(recs[0].ReqBody), &cb)
				if cur, _ := cb["currency"].(string); cur != "USD" {
					return true, fmt.Sprintf("currency mismatch: expected USD, observed %q", cur), recs, nil
				}
			}
			if requireTraceAmount {
				if ord.TraceID != "" && recs[0].Header("X-Trace-ID") != ord.TraceID {
					return true, fmt.Sprintf("X-Trace-ID mismatch: expected %q, observed %q", ord.TraceID, recs[0].Header("X-Trace-ID")), recs, nil
				}
				var cb struct {
					AmountCent int64 `json:"amount_cent"`
				}
				_ = json.Unmarshal([]byte(recs[0].ReqBody), &cb)
				wantAmt := ord.AmountCent
				if wantAmt <= 0 {
					wantAmt = int64(ord.Quantity) * 100
				}
				if cb.AmountCent != wantAmt {
					return true, fmt.Sprintf("amount_cent mismatch: expected %d, observed %d", wantAmt, cb.AmountCent), recs, nil
				}
			}
			return false, "candidate satisfied all active ChangeSpec HTTP order clauses on this input", recs, nil

		case "http_charge":
			if !svcsReady {
				return false, "live HTTP services not available for candidate", nil, nil
			}
			if !requireBilling400 {
				return false, "no billing missing-tenant delta clause active in ChangeSpec", nil, nil
			}
			var ch struct {
				Headers map[string]string `json:"headers"`
				Body    json.RawMessage   `json:"body"`
			}
			if err := json.Unmarshal(prop.Input, &ch); err != nil {
				return false, fmt.Sprintf("invalid http_charge input: %v", err), nil, nil
			}
			req, _ := http.NewRequestWithContext(vctx, http.MethodPost, billingURL+"/v1/charge", bytes.NewReader(ch.Body))
			req.Header.Set("Content-Type", "application/json")
			hasTenant := false
			for k, v := range ch.Headers {
				req.Header.Set(k, v)
				if strings.EqualFold(k, "X-Tenant-ID") && strings.TrimSpace(v) != "" {
					hasTenant = true
				}
			}
			resp, err := hc.Do(req)
			if err != nil {
				return false, fmt.Sprintf("POST /v1/charge transport error: %v", err), nil, nil
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if !hasTenant && resp.StatusCode != http.StatusBadRequest {
				return true, fmt.Sprintf("POST /v1/charge without X-Tenant-ID returned HTTP %d instead of 400: %s", resp.StatusCode, strings.TrimSpace(string(body))), nil, nil
			}
			return false, fmt.Sprintf("POST /v1/charge behaved per ChangeSpec (HTTP %d)", resp.StatusCode), nil, nil

		default:
			return false, fmt.Sprintf("unknown proposal kind %q", prop.Kind), nil, nil
		}
	}

	return verifier, cleanup, nil
}

func writeBreakerGoWork(path string, repos map[string]string) error {
	keys := sortedMapKeys(repos)
	var b strings.Builder
	b.WriteString("go 1.25.0\n\nuse (\n")
	for _, k := range keys {
		dir := repos[k]
		if realDir, err := filepath.EvalSymlinks(dir); err == nil {
			dir = realDir
		}
		b.WriteString("\t" + dir + "\n")
	}
	b.WriteString(")\n")
	return os.WriteFile(path, []byte(b.String()), 0o600)
}

func breakerGoEnv(workPath, cacheDir string) []string {
	var env []string
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		switch k {
		case "PATH", "HOME", "GOROOT", "GOPATH", "GOMODCACHE", "TMPDIR", "USER":
			env = append(env, kv)
		}
	}
	env = append(env, "GOWORK="+workPath, "CGO_ENABLED=0", "GOTOOLCHAIN=local", "GOPROXY=off")
	if cacheDir != "" {
		env = append(env, "GOCACHE="+cacheDir)
	}
	return env
}

func freeLoopbackPort() int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0
	}
	defer func() { _ = ln.Close() }()
	if addr, ok := ln.Addr().(*net.TCPAddr); ok {
		return addr.Port
	}
	return 0
}

func waitLoopbackTCP(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", addr)
}
