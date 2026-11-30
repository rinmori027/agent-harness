package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/dist/quota"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

type provenanceTransport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (t provenanceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for k, v := range t.headers {
		clone.Header.Set(k, v)
	}
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

// IntentLLMConfig configures fenced, intent-backed LLM invocation.
type IntentLLMConfig struct {
	Store           *store.Store
	Quota           *quota.Client // optional D6 global rate-limit & 429/circuit client
	EstimatedTokens int64         // soft TPM pre-reservation estimate
	Max429Retries   int           // defaults to 12 when Quota is set or IndependentRetryOn429
	Endpoint        string        // e.g. MockLLMServer.ChatCompletionsURL()
	Model           string
	APIKey          string
	HTTPTimeout     time.Duration

	// Test-only control switch for E4: independent worker retries on 429 without global pause.
	EnableTestSwitches    bool
	IndependentRetryOn429 bool
	IndependentRetryDelay time.Duration

	// Optional test hooks for E3 crash injection.
	AfterIntentAcquired func(intent *store.Intent)
	AfterLLMResponse    func(intent *store.Intent, reply agent.Reply)
}

// CallLLMWithIntent enforces SPEC D3/D5 for LLM calls:
//  1. Acquire or reuse unique intent on (task_id, seq, llm_call) fenced by epoch.
//  2. If intent already completed, return cached reply without re-calling LLM.
//  3. Otherwise issue HTTP call with provenance headers (including intent_id),
//     then durably record the reply into the intent row fenced by epoch.
func CallLLMWithIntent(ctx context.Context, cfg IntentLLMConfig, sc StepContext, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, *store.Intent, error) {
	reqJSON, _ := json.Marshal(map[string]any{"model": cfg.Model, "msg_count": len(messages)})
	intent, err := cfg.Store.AcquireOrReuseIntent(ctx, store.IntentInput{
		TaskID:      sc.TaskID,
		Seq:         sc.Seq,
		Epoch:       sc.Epoch,
		EffectKind:  verify.EffectLLM,
		RequestJSON: string(reqJSON),
	})
	if err != nil {
		return agent.Reply{}, nil, err
	}

	if intent.Status == verify.IntentCompleted && intent.ResultJSON != "" {
		var cached agent.Reply
		if err := json.Unmarshal([]byte(intent.ResultJSON), &cached); err != nil {
			return agent.Reply{}, intent, fmt.Errorf("decode cached llm intent result: %w", err)
		}
		return cached, intent, nil
	}

	if cfg.AfterIntentAcquired != nil {
		cfg.AfterIntentAcquired(intent)
	}

	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	apiKey := cfg.APIKey
	if apiKey == "" {
		apiKey = "mock-key"
	}
	modelName := cfg.Model
	if modelName == "" {
		modelName = "mock-model"
	}
	client, err := deepseek.New(deepseek.Config{
		APIKey:   apiKey,
		Model:    modelName,
		Endpoint: cfg.Endpoint,
		HTTPClient: &http.Client{
			Timeout: timeout,
			Transport: provenanceTransport{
				base: http.DefaultTransport,
				headers: map[string]string{
					verify.HeaderTaskID:   sc.TaskID,
					verify.HeaderStepSeq:  strconv.Itoa(sc.Seq),
					verify.HeaderEpoch:    strconv.FormatInt(sc.Epoch, 10),
					verify.HeaderIntentID: intent.ID,
					verify.HeaderWorkerID: sc.WorkerID,
				},
			},
		},
	})
	if err != nil {
		return agent.Reply{}, intent, err
	}

	maxRetries := cfg.Max429Retries
	if maxRetries <= 0 {
		if cfg.Quota != nil || (cfg.EnableTestSwitches && cfg.IndependentRetryOn429) {
			maxRetries = 12
		}
	}

	var reply agent.Reply
	for attempt := 0; ; attempt++ {
		var grant quota.Grant
		if cfg.Quota != nil {
			grant, err = cfg.Quota.Acquire(ctx, cfg.EstimatedTokens)
			if err != nil {
				return agent.Reply{}, intent, err
			}
		}
		// Abort immediately if self-fencing heartbeat canceled ctx while waiting in quota.
		if err := ctx.Err(); err != nil {
			return agent.Reply{}, intent, err
		}

		reply, err = client.Complete(ctx, messages, tools)
		if err == nil {
			if cfg.Quota != nil {
				var actualTokens int64
				if reply.Usage != nil {
					actualTokens = reply.Usage.TotalTokens
				}
				_ = cfg.Quota.ReportSuccess(ctx, grant, actualTokens)
			}
			break
		}

		var httpErr *deepseek.HTTPError
		if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusTooManyRequests {
			if cfg.Quota != nil {
				_ = cfg.Quota.Report429(ctx, 0)
			}
			if attempt < maxRetries {
				if cfg.Quota == nil && cfg.EnableTestSwitches && cfg.IndependentRetryOn429 {
					delay := cfg.IndependentRetryDelay
					if delay <= 0 {
						delay = 20 * time.Millisecond
					}
					timer := time.NewTimer(delay)
					select {
					case <-timer.C:
					case <-ctx.Done():
						timer.Stop()
						return agent.Reply{}, intent, ctx.Err()
					}
				}
				continue
			}
		} else if cfg.Quota != nil {
			_ = cfg.Quota.ReportError(ctx)
		}
		return agent.Reply{}, intent, err
	}

	if cfg.AfterLLMResponse != nil {
		cfg.AfterLLMResponse(intent, reply)
	}

	resBytes, err := json.Marshal(reply)
	if err != nil {
		return agent.Reply{}, intent, err
	}
	if err := cfg.Store.CompleteIntent(ctx, store.CompleteIntentInput{
		IntentID:   intent.ID,
		TaskID:     sc.TaskID,
		Epoch:      sc.Epoch,
		ResultJSON: string(resBytes),
	}); err != nil {
		return agent.Reply{}, intent, err
	}
	return reply, intent, nil
}

// PRReconcileMode selects how a takeover worker reconciles a pending PR intent (SPEC D5).
type PRReconcileMode string

const (
	// PRReconcileIdempotentCreate uses "create if not exists" + deterministic
	// branch/idempotency key, safe even during delayed query visibility windows.
	PRReconcileIdempotentCreate PRReconcileMode = "idempotent_create"
	// PRReconcileWaitVisibility polls GET /prs?branch=... up to VisibilityBound
	// before deciding whether creation is needed (SPEC D5 rule).
	PRReconcileWaitVisibility PRReconcileMode = "wait_visibility"
	// PRReconcileNaiveSingleQuery (TEST-ONLY CONTROL SWITCH!) performs a single
	// GET query and immediately calls non-idempotent CreatePR if empty,
	// reproducing duplicate PR creation under delayed visibility.
	PRReconcileNaiveSingleQuery PRReconcileMode = "naive_single_query"
)

// IntentPRConfig configures fenced, intent-backed Mock PR submission.
type IntentPRConfig struct {
	Store           *store.Store
	PRClient        *verify.MockPRClient
	Mode            PRReconcileMode // defaults to PRReconcileIdempotentCreate
	VisibilityBound time.Duration   // used by PRReconcileWaitVisibility
	PollInterval    time.Duration   // defaults to 25ms
	// EnableTestSwitches must be true to use PRReconcileNaiveSingleQuery.
	EnableTestSwitches bool

	// Optional test hooks for E3 crash injection.
	AfterIntentAcquired func(intent *store.Intent)
	AfterPRCreated      func(intent *store.Intent, pr verify.PRRecord)
}

// SubmitPRWithIntent enforces SPEC D5 for external PR creation:
//  - Branch name is deterministically derived from (task_id, seq).
//  - Intent is unique on (task_id, seq, submit_pr) and reused on takeover.
//  - A single empty query NEVER triggers a non-idempotent retry unless the
//    test-only PRReconcileNaiveSingleQuery switch is explicitly enabled.
func SubmitPRWithIntent(ctx context.Context, cfg IntentPRConfig, sc StepContext, title string) (verify.PRRecord, *store.Intent, error) {
	if cfg.Store == nil || cfg.PRClient == nil {
		return verify.PRRecord{}, nil, errors.New("Store and PRClient are required")
	}
	mode := cfg.Mode
	if mode == "" {
		mode = PRReconcileIdempotentCreate
	}
	if mode == PRReconcileNaiveSingleQuery && !cfg.EnableTestSwitches {
		return verify.PRRecord{}, nil, errors.New("naive PR retry requires EnableTestSwitches")
	}

	branch := verify.PRBranchName(sc.TaskID, sc.Seq)
	reqJSON, _ := json.Marshal(map[string]any{"branch": branch, "title": title})
	intent, err := cfg.Store.AcquireOrReuseIntent(ctx, store.IntentInput{
		TaskID:      sc.TaskID,
		Seq:         sc.Seq,
		Epoch:       sc.Epoch,
		EffectKind:  verify.EffectSubmitPR,
		RequestJSON: string(reqJSON),
	})
	if err != nil {
		return verify.PRRecord{}, nil, err
	}

	if intent.Status == verify.IntentCompleted && intent.ResultJSON != "" {
		var cached verify.PRRecord
		if err := json.Unmarshal([]byte(intent.ResultJSON), &cached); err != nil {
			return verify.PRRecord{}, intent, fmt.Errorf("decode cached PR intent result: %w", err)
		}
		return cached, intent, nil
	}

	if cfg.AfterIntentAcquired != nil {
		cfg.AfterIntentAcquired(intent)
	}

	var pr verify.PRRecord
	switch mode {
	case PRReconcileNaiveSingleQuery:
		// Control group (expected to fail I3 under delayed visibility):
		// queries once, sees 0 visible PRs, and issues non-idempotent create!
		if intent.Reused {
			found, err := cfg.PRClient.QueryByBranch(ctx, branch)
			if err != nil {
				return verify.PRRecord{}, intent, err
			}
			if len(found) > 0 {
				pr = found[0]
				break
			}
		}
		resp, err := cfg.PRClient.CreatePR(ctx, verify.PRCreateRequest{
			Branch:            branch,
			TaskID:            sc.TaskID,
			Seq:               sc.Seq,
			Epoch:             sc.Epoch,
			IntentID:          intent.ID,
			Title:             title,
			CreateIfNotExists: false,
		})
		if err != nil {
			return verify.PRRecord{}, intent, err
		}
		pr = resp.PR

	case PRReconcileWaitVisibility:
		if intent.Reused {
			poll := cfg.PollInterval
			if poll <= 0 {
				poll = 25 * time.Millisecond
			}
			// Wait up to VisibilityBound from the start of takeover reconciliation
			// (since the prior owner could have issued CreatePR right before losing lease).
			waitUntil := time.Now().UTC().Add(cfg.VisibilityBound)
			var foundPR *verify.PRRecord
			for {
				found, err := cfg.PRClient.QueryByBranch(ctx, branch)
				if err != nil {
					return verify.PRRecord{}, intent, err
				}
				if len(found) > 0 {
					cp := found[0]
					foundPR = &cp
					break
				}
				if !time.Now().UTC().Before(waitUntil) {
					// Final check right after crossing visibility bound.
					found, err = cfg.PRClient.QueryByBranch(ctx, branch)
					if err != nil {
						return verify.PRRecord{}, intent, err
					}
					if len(found) > 0 {
						cp := found[0]
						foundPR = &cp
					}
					break
				}
				timer := time.NewTimer(poll)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return verify.PRRecord{}, intent, ctx.Err()
				}
			}
			if foundPR != nil {
				pr = *foundPR
				break
			}
		}
		// Still absent past visibility bound (or fresh intent): create safely.
		resp, err := cfg.PRClient.CreatePR(ctx, verify.PRCreateRequest{
			Branch:            branch,
			TaskID:            sc.TaskID,
			Seq:               sc.Seq,
			Epoch:             sc.Epoch,
			IntentID:          intent.ID,
			Title:             title,
			IdempotencyKey:    branch,
			CreateIfNotExists: true,
		})
		if err != nil {
			return verify.PRRecord{}, intent, err
		}
		pr = resp.PR

	case PRReconcileIdempotentCreate:
		// First check if already visible; otherwise use atomic create_if_not_exists
		// keyed by deterministic branch name (safe even inside visibility delay).
		if intent.Reused {
			if found, err := cfg.PRClient.QueryByBranch(ctx, branch); err == nil && len(found) > 0 {
				pr = found[0]
				break
			}
		}
		resp, err := cfg.PRClient.CreatePR(ctx, verify.PRCreateRequest{
			Branch:            branch,
			TaskID:            sc.TaskID,
			Seq:               sc.Seq,
			Epoch:             sc.Epoch,
			IntentID:          intent.ID,
			Title:             title,
			IdempotencyKey:    branch,
			CreateIfNotExists: true,
		})
		if err != nil {
			return verify.PRRecord{}, intent, err
		}
		pr = resp.PR
	}

	if cfg.AfterPRCreated != nil {
		cfg.AfterPRCreated(intent, pr)
	}

	resBytes, err := json.Marshal(pr)
	if err != nil {
		return verify.PRRecord{}, intent, err
	}
	if err := cfg.Store.CompleteIntent(ctx, store.CompleteIntentInput{
		IntentID:   intent.ID,
		TaskID:     sc.TaskID,
		Epoch:      sc.Epoch,
		ResultJSON: string(resBytes),
	}); err != nil {
		return verify.PRRecord{}, intent, err
	}
	return pr, intent, nil
}
