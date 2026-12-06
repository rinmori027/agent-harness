package gwverify

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

// KeyStatus controls authentication/billing behavior of a registered API key.
type KeyStatus string

const (
	KeyActive       KeyStatus = "active"
	KeyRevoked401   KeyStatus = "revoked_401"
	KeyForbidden403 KeyStatus = "forbidden_403"
	KeyExhausted402 KeyStatus = "exhausted_402"
)

// FaultMode specifies an injected upstream fault on MultiDimMockLLM.
type FaultMode string

const (
	FaultNone      FaultMode = ""
	Fault429       FaultMode = "http_429"
	Fault503       FaultMode = "http_503"
	Fault500       FaultMode = "http_500"
	Fault401       FaultMode = "http_401"
	Fault402       FaultMode = "http_402"
	FaultTimeout   FaultMode = "timeout"
	FaultDropAfter FaultMode = "drop_after_process"
)

// APIKeyConfig registers one API key mapped to a QuotaGroup.
// Multiple keys sharing the same QuotaGroup model DeepSeek account-level sharing.
type APIKeyConfig struct {
	Secret     string
	KeyID      string
	QuotaGroup string // defaults to KeyID if empty
	Status     KeyStatus
}

// QuotaGroupConfig defines initial 4D rate/concurrency limits for a quota_group.
type QuotaGroupConfig struct {
	QuotaGroup           string
	Window               time.Duration // defaults to 60s
	RPM                  int           // 0 = unlimited
	ITPM                 int64         // 0 = unlimited
	OTPM                 int64         // 0 = unlimited
	MaxConcurrency       int           // 0 = unlimited
	EmitRateLimitHeaders bool          // false = DeepSeek style (no x-ratelimit-*); true = OpenAI/Anthropic style
	RetryAfterSecond     int           // default Retry-After on 429/503
	Status               KeyStatus     // optional group-level status (e.g. KeyExhausted402)
}

// MockRequest carries decoded request metadata to a scripted MockRule.
type MockRequest struct {
	RequestSeq           int64
	KeyID                string
	QuotaGroup           string
	TaskID               string
	StepSeq              int
	Epoch                int64
	IntentID             string
	WorkerID             string
	ResID                string
	Priority             string
	Model                string
	MaxTokens            int
	Messages             []map[string]any
	Tools                []map[string]any
	ComputedInputTokens  int64
	EstimatedInputTokens int64
}

// MockResponse allows a MockRule to override latency, faults, token usage, and headers.
type MockResponse struct {
	Fault            FaultMode
	RetryAfterSecond int
	Latency          time.Duration
	Content          string
	FinishReason     string
	ToolCalls        []verify.MockToolCall
	PromptTokens     int64 // 0 = use ComputedInputTokens
	CompletionTokens int64 // 0 = default 32
	ExtraHeaders     map[string]string
}

// MockRule optionally scripts per-request responses and faults.
type MockRule func(req MockRequest) MockResponse

// MultiDimMockConfig initializes a MultiDimMockLLM server.
type MultiDimMockConfig struct {
	Keys                 []APIKeyConfig
	QuotaGroups          []QuotaGroupConfig
	BaseLatency          time.Duration
	LatencyJitter        time.Duration
	DefaultRetryAfterSec int
	Rule                 MockRule
	RandSeed             int64
	// AllowUnauthenticated, when true, maps requests without a matching key to
	// quota_group "default" instead of returning HTTP 401.
	AllowUnauthenticated bool
}

type windowEntry struct {
	ts     time.Time
	tokens int64
}

type groupState struct {
	cfg        QuotaGroupConfig
	inFlight   int
	rpmWindow  []time.Time
	itpmWindow []windowEntry
	otpmWindow []windowEntry
}

// MultiDimMockLLM is a multi-key, multi-quota-group, 4-dimensional Mock LLM
// server compatible with internal/deepseek.Client (/chat/completions, /models).
type MultiDimMockLLM struct {
	server *httptest.Server

	mu           sync.Mutex
	cfg          MultiDimMockConfig
	keysBySecret map[string]*APIKeyConfig
	keysByID     map[string]*APIKeyConfig
	groups       map[string]*groupState
	limitHistory []QuotaGroupLimits
	records      []UpstreamRequestRecord
	rng          *rand.Rand
	seq          atomic.Int64
}

// NewMultiDimMockLLM starts a local 4D Mock LLM HTTP server.
func NewMultiDimMockLLM(cfg MultiDimMockConfig) *MultiDimMockLLM {
	seed := cfg.RandSeed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	now := time.Now().UTC()
	m := &MultiDimMockLLM{
		cfg:          cfg,
		keysBySecret: make(map[string]*APIKeyConfig),
		keysByID:     make(map[string]*APIKeyConfig),
		groups:       make(map[string]*groupState),
		rng:          rand.New(rand.NewSource(seed)),
	}
	for _, g := range cfg.QuotaGroups {
		gc := normalizeGroupConfig(g, cfg.DefaultRetryAfterSec)
		m.groups[gc.QuotaGroup] = &groupState{cfg: gc}
		m.limitHistory = append(m.limitHistory, QuotaGroupLimits{
			QuotaGroup:     gc.QuotaGroup,
			Window:         gc.Window,
			RPM:            gc.RPM,
			ITPM:           gc.ITPM,
			OTPM:           gc.OTPM,
			MaxConcurrency: gc.MaxConcurrency,
			EffectiveFrom:  now,
		})
	}
	for _, k := range cfg.Keys {
		kc := k
		if kc.QuotaGroup == "" {
			kc.QuotaGroup = kc.KeyID
		}
		if kc.Status == "" {
			kc.Status = KeyActive
		}
		m.keysBySecret[kc.Secret] = &kc
		m.keysByID[kc.KeyID] = &kc
		if _, exists := m.groups[kc.QuotaGroup]; !exists {
			gc := normalizeGroupConfig(QuotaGroupConfig{QuotaGroup: kc.QuotaGroup}, cfg.DefaultRetryAfterSec)
			m.groups[gc.QuotaGroup] = &groupState{cfg: gc}
			m.limitHistory = append(m.limitHistory, QuotaGroupLimits{
				QuotaGroup:     gc.QuotaGroup,
				Window:         gc.Window,
				RPM:            gc.RPM,
				ITPM:           gc.ITPM,
				OTPM:           gc.OTPM,
				MaxConcurrency: gc.MaxConcurrency,
				EffectiveFrom:  now,
			})
		}
	}
	if cfg.AllowUnauthenticated {
		if _, exists := m.groups["default"]; !exists {
			gc := normalizeGroupConfig(QuotaGroupConfig{QuotaGroup: "default"}, cfg.DefaultRetryAfterSec)
			m.groups["default"] = &groupState{cfg: gc}
			m.limitHistory = append(m.limitHistory, QuotaGroupLimits{
				QuotaGroup:     gc.QuotaGroup,
				Window:         gc.Window,
				RPM:            gc.RPM,
				ITPM:           gc.ITPM,
				OTPM:           gc.OTPM,
				MaxConcurrency: gc.MaxConcurrency,
				EffectiveFrom:  now,
			})
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", m.handleChatCompletions)
	mux.HandleFunc("/models", m.handleModels)
	m.server = httptest.NewServer(mux)
	return m
}

func normalizeGroupConfig(g QuotaGroupConfig, defaultRetry int) QuotaGroupConfig {
	if g.Window <= 0 {
		g.Window = 60 * time.Second
	}
	if g.RetryAfterSecond <= 0 {
		g.RetryAfterSecond = defaultRetry
	}
	if g.Status == "" {
		g.Status = KeyActive
	}
	return g
}

// URL returns the base server URL.
func (m *MultiDimMockLLM) URL() string { return m.server.URL }

// ChatCompletionsURL returns the /chat/completions endpoint URL.
func (m *MultiDimMockLLM) ChatCompletionsURL() string { return m.server.URL + "/chat/completions" }

// Close shuts down the HTTP test server.
func (m *MultiDimMockLLM) Close() { m.server.Close() }

// SetKeyStatus dynamically changes a key's auth/billing status mid-run (GE3).
func (m *MultiDimMockLLM) SetKeyStatus(keyID string, status KeyStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k, ok := m.keysByID[keyID]
	if !ok {
		return fmt.Errorf("unknown key_id %q", keyID)
	}
	k.Status = status
	return nil
}

// SetQuotaGroupStatus dynamically sets group-level status (e.g. KeyExhausted402).
func (m *MultiDimMockLLM) SetQuotaGroupStatus(quotaGroup string, status KeyStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.groups[quotaGroup]
	if !ok {
		return fmt.Errorf("unknown quota_group %q", quotaGroup)
	}
	g.cfg.Status = status
	return nil
}

// UpdateQuotaGroupLimits dynamically updates 4D limits mid-run (GE2) and records
// the timestamped change into LimitHistory for offline Q1-Q3 checking.
func (m *MultiDimMockLLM) UpdateQuotaGroupLimits(quotaGroup string, rpm int, itpm, otpm int64, maxConc int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.groups[quotaGroup]
	if !ok {
		return fmt.Errorf("unknown quota_group %q", quotaGroup)
	}
	g.cfg.RPM = rpm
	g.cfg.ITPM = itpm
	g.cfg.OTPM = otpm
	g.cfg.MaxConcurrency = maxConc
	m.limitHistory = append(m.limitHistory, QuotaGroupLimits{
		QuotaGroup:     quotaGroup,
		Window:         g.cfg.Window,
		RPM:            rpm,
		ITPM:           itpm,
		OTPM:           otpm,
		MaxConcurrency: maxConc,
		EffectiveFrom:  time.Now().UTC(),
	})
	return nil
}

// SetRule replaces the dynamic fault/response rule at runtime.
func (m *MultiDimMockLLM) SetRule(rule MockRule) {
	m.mu.Lock()
	m.cfg.Rule = rule
	m.mu.Unlock()
}

// Requests returns a copy of all recorded upstream requests.
func (m *MultiDimMockLLM) Requests() []UpstreamRequestRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]UpstreamRequestRecord, len(m.records))
	copy(out, m.records)
	return out
}

// LimitHistory returns a copy of all recorded quota_group limit transitions.
func (m *MultiDimMockLLM) LimitHistory() []QuotaGroupLimits {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]QuotaGroupLimits, len(m.limitHistory))
	copy(out, m.limitHistory)
	return out
}

// Reset clears recorded requests and sliding windows (keeps registered keys/limits).
func (m *MultiDimMockLLM) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = nil
	for _, g := range m.groups {
		g.rpmWindow = nil
		g.itpmWindow = nil
		g.otpmWindow = nil
		g.inFlight = 0
	}
}

func (m *MultiDimMockLLM) handleModels(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(HeaderTraceID, fmt.Sprintf("mock-models-%d", m.seq.Add(1)))
	_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"deepseek-flash","object":"model","owned_by":"deepseek","context_window":1048576,"max_output_tokens":393216,"input_modalities":["text"],"output_modalities":["text"]}]}`))
}

func (m *MultiDimMockLLM) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	arrivedAt := time.Now().UTC()
	reqSeq := m.seq.Add(1)
	reqID := fmt.Sprintf("up-%d", reqSeq)
	traceID := fmt.Sprintf("ds-trace-%08d", reqSeq)
	w.Header().Set(HeaderTraceID, traceID)

	var body struct {
		Model     string           `json:"model"`
		Messages  []map[string]any `json:"messages"`
		Tools     []map[string]any `json:"tools"`
		MaxTokens int              `json:"max_tokens"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	stepSeq, _ := strconv.Atoi(r.Header.Get(verify.HeaderStepSeq))
	epoch, _ := strconv.ParseInt(r.Header.Get(verify.HeaderEpoch), 10, 64)
	taskID := r.Header.Get(verify.HeaderTaskID)
	intentID := r.Header.Get(verify.HeaderIntentID)
	workerID := r.Header.Get(verify.HeaderWorkerID)
	priority := r.Header.Get(HeaderPriority)
	resID := r.Header.Get(HeaderResID)
	estIn, _ := strconv.ParseInt(r.Header.Get(HeaderEstInputTok), 10, 64)

	computedIn := ComputeMockInputTokens(body.Messages, body.Tools)

	// Extract Bearer token
	secret := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	if secret == r.Header.Get("Authorization") {
		secret = ""
	}

	m.mu.Lock()
	var keyID, quotaGroup string
	var authStatus int
	var authCode, authMsg string

	if kc, ok := m.keysBySecret[secret]; ok {
		keyID = kc.KeyID
		quotaGroup = kc.QuotaGroup
		switch kc.Status {
		case KeyRevoked401:
			authStatus = http.StatusUnauthorized
			authCode = "authentication_error"
			authMsg = "Authentication Fails, api key revoked"
		case KeyForbidden403:
			authStatus = http.StatusForbidden
			authCode = "permission_error"
			authMsg = "API key forbidden"
		case KeyExhausted402:
			authStatus = http.StatusPaymentRequired
			authCode = "insufficient_balance"
			authMsg = "Insufficient Balance"
		}
	} else if m.cfg.AllowUnauthenticated {
		keyID = "default"
		quotaGroup = "default"
	} else {
		authStatus = http.StatusUnauthorized
		authCode = "authentication_error"
		authMsg = "Authentication Fails, invalid api key"
	}

	var g *groupState
	if authStatus == 0 {
		g = m.groups[quotaGroup]
		if g == nil {
			authStatus = http.StatusUnauthorized
			authCode = "authentication_error"
			authMsg = "Unknown quota group"
		} else if g.cfg.Status == KeyExhausted402 {
			authStatus = http.StatusPaymentRequired
			authCode = "insufficient_balance"
			authMsg = "Account Insufficient Balance"
		} else if g.cfg.Status == KeyRevoked401 {
			authStatus = http.StatusUnauthorized
			authCode = "authentication_error"
			authMsg = "Account authentication revoked"
		}
	}

	if authStatus != 0 {
		m.mu.Unlock()
		writeErrorJSON(w, authStatus, authCode, authMsg)
		now := time.Now().UTC()
		m.record(UpstreamRequestRecord{
			RequestID:            reqID,
			TraceID:              traceID,
			ResID:                resID,
			ArrivedAt:            arrivedAt,
			CompletedAt:          now,
			KeyID:                keyID,
			QuotaGroup:           quotaGroup,
			Model:                body.Model,
			TaskID:               taskID,
			StepSeq:              stepSeq,
			Epoch:                epoch,
			IntentID:             intentID,
			WorkerID:             workerID,
			Priority:             priority,
			StatusCode:           authStatus,
			InputTokens:          computedIn,
			EstimatedInputTokens: estIn,
			Latency:              now.Sub(arrivedAt),
			Fault:                authCode,
			ResponseHeaders:      map[string]string{HeaderTraceID: traceID},
		})
		return
	}

	rule := m.cfg.Rule
	baseLatency := m.cfg.BaseLatency
	var jitter time.Duration
	if m.cfg.LatencyJitter > 0 {
		jitter = time.Duration(m.rng.Int63n(int64(m.cfg.LatencyJitter)))
	}
	m.mu.Unlock()

	// Evaluate scripted rule before quota admission so custom PromptTokens / Faults apply accurately.
	resp := MockResponse{
		Content:          "ok",
		FinishReason:     "stop",
		PromptTokens:     computedIn,
		CompletionTokens: 32,
	}
	if rule != nil {
		resp = rule(MockRequest{
			RequestSeq:           reqSeq,
			KeyID:                keyID,
			QuotaGroup:           quotaGroup,
			TaskID:               taskID,
			StepSeq:              stepSeq,
			Epoch:                epoch,
			IntentID:             intentID,
			WorkerID:             workerID,
			ResID:                resID,
			Priority:             priority,
			Model:                body.Model,
			MaxTokens:            body.MaxTokens,
			Messages:             body.Messages,
			Tools:                body.Tools,
			ComputedInputTokens:  computedIn,
			EstimatedInputTokens: estIn,
		})
		if resp.PromptTokens <= 0 {
			resp.PromptTokens = computedIn
		}
		if resp.CompletionTokens <= 0 {
			resp.CompletionTokens = 32
		}
		if resp.Content == "" && len(resp.ToolCalls) == 0 {
			resp.Content = "ok"
		}
	}

	// Enforce 4D limits atomically at arrival and snapshot rate-limit headers
	// AT ARRIVAL so out-of-order slow responses naturally carry older remaining values (GE2).
	m.mu.Lock()
	cutoff := arrivedAt.Add(-g.cfg.Window)
	pruneRPM(g, cutoff)
	itpmUsed := pruneAndSum(&g.itpmWindow, cutoff)
	otpmUsed := pruneAndSum(&g.otpmWindow, cutoff)

	rejectedDim := ""
	switch {
	case g.cfg.MaxConcurrency > 0 && g.inFlight >= g.cfg.MaxConcurrency:
		rejectedDim = "concurrency"
	case g.cfg.RPM > 0 && len(g.rpmWindow) >= g.cfg.RPM:
		rejectedDim = "rpm"
	case g.cfg.ITPM > 0 && itpmUsed+resp.PromptTokens > g.cfg.ITPM:
		rejectedDim = "itpm"
	case g.cfg.OTPM > 0 && otpmUsed >= g.cfg.OTPM:
		rejectedDim = "otpm"
	}

	// Record arrival into RPM sliding window (matching real-world rate limiters).
	g.rpmWindow = append(g.rpmWindow, arrivedAt)

	admitted := false
	inFlightAtArrival := g.inFlight
	if rejectedDim == "" && resp.Fault != Fault401 && resp.Fault != Fault402 && resp.Fault != Fault429 && resp.Fault != Fault503 {
		admitted = true
		g.inFlight++
		inFlightAtArrival = g.inFlight
		g.itpmWindow = append(g.itpmWindow, windowEntry{ts: arrivedAt, tokens: resp.PromptTokens})
		itpmUsed += resp.PromptTokens
	}

	// Snapshot rate-limit headers at arrival time (for OpenAI/Anthropic-compatible mode).
	rlHeaders := map[string]string{HeaderTraceID: traceID}
	if g.cfg.EmitRateLimitHeaders {
		resetAt := arrivedAt.Truncate(g.cfg.Window).Add(g.cfg.Window)
		resetSec := math.Max(0.001, resetAt.Sub(arrivedAt).Seconds())
		rlHeaders["X-Ratelimit-Reset-At"] = strconv.FormatInt(resetAt.UnixMilli(), 10)
		if g.cfg.RPM > 0 {
			rem := g.cfg.RPM - len(g.rpmWindow)
			if rem < 0 {
				rem = 0
			}
			rlHeaders["X-Ratelimit-Limit-Requests"] = strconv.Itoa(g.cfg.RPM)
			rlHeaders["X-Ratelimit-Remaining-Requests"] = strconv.Itoa(rem)
			rlHeaders["X-Ratelimit-Reset-Requests"] = fmt.Sprintf("%.3fs", resetSec)
		}
		if g.cfg.ITPM > 0 {
			rem := g.cfg.ITPM - itpmUsed
			if rem < 0 {
				rem = 0
			}
			rlHeaders["X-Ratelimit-Limit-Tokens"] = strconv.FormatInt(g.cfg.ITPM, 10)
			rlHeaders["X-Ratelimit-Remaining-Tokens"] = strconv.FormatInt(rem, 10)
			rlHeaders["X-Ratelimit-Reset-Tokens"] = fmt.Sprintf("%.3fs", resetSec)
		}
	}
	retryAfterSec := resp.RetryAfterSecond
	if retryAfterSec <= 0 {
		retryAfterSec = g.cfg.RetryAfterSecond
	}
	m.mu.Unlock()

	// Ensure in-flight slot is ALWAYS released when request completes.
	releaseInFlight := func(recordOTPM bool) {
		if !admitted {
			return
		}
		m.mu.Lock()
		if g.inFlight > 0 {
			g.inFlight--
		}
		if recordOTPM {
			g.otpmWindow = append(g.otpmWindow, windowEntry{ts: time.Now().UTC(), tokens: resp.CompletionTokens})
		}
		m.mu.Unlock()
		admitted = false
	}
	defer releaseInFlight(false)

	for k, v := range resp.ExtraHeaders {
		rlHeaders[k] = v
	}
	applyHeaders := func() {
		for k, v := range rlHeaders {
			w.Header().Set(k, v)
		}
	}

	if rejectedDim != "" && resp.Fault == FaultNone {
		resp.Fault = Fault429
	}

	// Simulate processing latency.
	delay := baseLatency + jitter
	if resp.Latency > 0 {
		delay = resp.Latency
	}
	if delay > 0 && resp.Fault != Fault429 && resp.Fault != Fault503 && resp.Fault != Fault401 && resp.Fault != Fault402 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			now := time.Now().UTC()
			releaseInFlight(false)
			m.record(UpstreamRequestRecord{
				RequestID:            reqID,
				TraceID:              traceID,
				ResID:                resID,
				ArrivedAt:            arrivedAt,
				CompletedAt:          now,
				KeyID:                keyID,
				QuotaGroup:           quotaGroup,
				Model:                body.Model,
				TaskID:               taskID,
				StepSeq:              stepSeq,
				Epoch:                epoch,
				IntentID:             intentID,
				WorkerID:             workerID,
				Priority:             priority,
				StatusCode:           499,
				InputTokens:          resp.PromptTokens,
				EstimatedInputTokens: estIn,
				InFlightAtArrival:    inFlightAtArrival,
				Latency:              now.Sub(arrivedAt),
				Fault:                "client_canceled",
				ResponseHeaders:      rlHeaders,
			})
			return
		}
	}

	rec := UpstreamRequestRecord{
		RequestID:            reqID,
		TraceID:              traceID,
		ResID:                resID,
		ArrivedAt:            arrivedAt,
		KeyID:                keyID,
		QuotaGroup:           quotaGroup,
		Model:                body.Model,
		TaskID:               taskID,
		StepSeq:              stepSeq,
		Epoch:                epoch,
		IntentID:             intentID,
		WorkerID:             workerID,
		Priority:             priority,
		RejectedByDim:        rejectedDim,
		InputTokens:          resp.PromptTokens,
		EstimatedInputTokens: estIn,
		InFlightAtArrival:    inFlightAtArrival,
		Fault:                string(resp.Fault),
		ResponseHeaders:      rlHeaders,
	}

	switch resp.Fault {
	case FaultTimeout:
		<-r.Context().Done()
		releaseInFlight(false)
		now := time.Now().UTC()
		rec.StatusCode = http.StatusGatewayTimeout
		rec.CompletedAt = now
		rec.Latency = now.Sub(arrivedAt)
		m.record(rec)
		return

	case Fault429:
		if retryAfterSec > 0 {
			rlHeaders["Retry-After"] = strconv.Itoa(retryAfterSec)
		}
		if rec.RejectedByDim == "" {
			rec.RejectedByDim = "injected"
		}
		applyHeaders()
		writeErrorJSON(w, http.StatusTooManyRequests, "rate_limit_error", fmt.Sprintf("rate limit exceeded (%s)", rec.RejectedByDim))
		now := time.Now().UTC()
		rec.StatusCode = http.StatusTooManyRequests
		rec.CompletedAt = now
		rec.Latency = now.Sub(arrivedAt)
		m.record(rec)
		return

	case Fault503:
		if retryAfterSec > 0 {
			rlHeaders["Retry-After"] = strconv.Itoa(retryAfterSec)
		}
		applyHeaders()
		writeErrorJSON(w, http.StatusServiceUnavailable, "server_overloaded", "server overloaded")
		now := time.Now().UTC()
		rec.StatusCode = http.StatusServiceUnavailable
		rec.CompletedAt = now
		rec.Latency = now.Sub(arrivedAt)
		m.record(rec)
		return

	case Fault500:
		applyHeaders()
		writeErrorJSON(w, http.StatusInternalServerError, "server_error", "injected internal error")
		now := time.Now().UTC()
		rec.StatusCode = http.StatusInternalServerError
		rec.CompletedAt = now
		rec.Latency = now.Sub(arrivedAt)
		m.record(rec)
		return

	case Fault401:
		applyHeaders()
		writeErrorJSON(w, http.StatusUnauthorized, "authentication_error", "injected authentication failure")
		now := time.Now().UTC()
		rec.StatusCode = http.StatusUnauthorized
		rec.CompletedAt = now
		rec.Latency = now.Sub(arrivedAt)
		m.record(rec)
		return

	case Fault402:
		applyHeaders()
		writeErrorJSON(w, http.StatusPaymentRequired, "insufficient_balance", "injected insufficient balance")
		now := time.Now().UTC()
		rec.StatusCode = http.StatusPaymentRequired
		rec.CompletedAt = now
		rec.Latency = now.Sub(arrivedAt)
		m.record(rec)
		return

	case FaultDropAfter:
		// Upstream executed the model call (tokens consumed!) and then dropped TCP before response reached gateway.
		releaseInFlight(true)
		now := time.Now().UTC()
		rec.StatusCode = 0
		rec.OutputTokens = resp.CompletionTokens
		rec.CompletedAt = now
		rec.Latency = now.Sub(arrivedAt)
		m.record(rec)
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		return
	}

	// Normal 200 OK completion.
	finish := resp.FinishReason
	if finish == "" {
		if len(resp.ToolCalls) > 0 {
			finish = "tool_calls"
		} else {
			finish = "stop"
		}
	}
	type wireFunc struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	}
	type wireToolCall struct {
		ID       string   `json:"id"`
		Type     string   `json:"type"`
		Function wireFunc `json:"function"`
	}
	var calls []wireToolCall
	for _, tc := range resp.ToolCalls {
		calls = append(calls, wireToolCall{
			ID:       tc.ID,
			Type:     "function",
			Function: wireFunc{Name: tc.Name, Arguments: tc.Arguments},
		})
	}
	totalTokens := resp.PromptTokens + resp.CompletionTokens
	payload := map[string]any{
		"choices": []map[string]any{
			{
				"message": map[string]any{
					"role":       "assistant",
					"content":    resp.Content,
					"tool_calls": calls,
				},
				"finish_reason": finish,
			},
		},
		"usage": map[string]any{
			"prompt_tokens":            resp.PromptTokens,
			"completion_tokens":        resp.CompletionTokens,
			"total_tokens":             totalTokens,
			"prompt_cache_hit_tokens":  int64(0),
			"prompt_cache_miss_tokens": resp.PromptTokens,
		},
	}

	applyHeaders()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(payload)

	releaseInFlight(true)
	now := time.Now().UTC()
	rec.StatusCode = http.StatusOK
	rec.OutputTokens = resp.CompletionTokens
	rec.CompletedAt = now
	rec.Latency = now.Sub(arrivedAt)
	m.record(rec)
}

func (m *MultiDimMockLLM) record(rec UpstreamRequestRecord) {
	m.mu.Lock()
	m.records = append(m.records, rec)
	m.mu.Unlock()
}

func pruneRPM(g *groupState, cutoff time.Time) {
	kept := g.rpmWindow[:0]
	for _, ts := range g.rpmWindow {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	g.rpmWindow = kept
}

func pruneAndSum(entries *[]windowEntry, cutoff time.Time) int64 {
	s := *entries
	kept := s[:0]
	var total int64
	for _, e := range s {
		if e.ts.After(cutoff) {
			kept = append(kept, e)
			total += e.tokens
		}
	}
	*entries = kept
	return total
}

func writeErrorJSON(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    code,
			"code":    code,
		},
	})
}

// ComputeMockInputTokens deterministically computes realistic input token counts
// calibrated from G-M0 DeepSeek measurements (including +220 tool template overhead).
func ComputeMockInputTokens(messages []map[string]any, tools []map[string]any) int64 {
	var total int64 = 4
	for _, m := range messages {
		total += 4
		if c, ok := m["content"].(string); ok {
			total += estimateMixedText(c)
		} else if raw, err := json.Marshal(m); err == nil {
			total += estimateMixedText(string(raw))
		}
	}
	if len(tools) > 0 {
		total += 220
		for _, t := range tools {
			if raw, err := json.Marshal(t); err == nil {
				total += estimateMixedText(string(raw))
			}
		}
	}
	return total
}

func estimateMixedText(s string) int64 {
	var asciiAlphaNum, asciiPunct, cjk, other float64
	for _, r := range s {
		switch {
		case r < 128:
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == ' ' {
				asciiAlphaNum++
			} else {
				asciiPunct++
			}
		case unicode.Is(unicode.Han, r):
			cjk++
		default:
			other++
		}
	}
	return int64(math.Ceil(asciiAlphaNum/3.8 + asciiPunct/2.0 + cjk*0.8 + other*1.0))
}
