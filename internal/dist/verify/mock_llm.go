package verify

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// LLMFaultMode specifies an injected failure for a Mock LLM request.
type LLMFaultMode string

const (
	LLMFaultNone      LLMFaultMode = ""
	LLMFault429       LLMFaultMode = "http_429"
	LLMFault500       LLMFaultMode = "http_500"
	LLMFaultTimeout   LLMFaultMode = "timeout"
	LLMFaultDropAfter LLMFaultMode = "drop_after_process"
)

// MockLLMRule returns a scripted reply and/or fault for an incoming request.
type MockLLMRule func(req MockLLMRequest) MockLLMResponse

// MockLLMRequest captures decoded metadata passed to custom rules.
type MockLLMRequest struct {
	RequestSeq int64
	TaskID     string
	StepSeq    int
	Epoch      int64
	IntentID   string
	WorkerID   string
	Model      string
	Messages   []map[string]any
}

// MockLLMResponse defines how MockLLMServer replies to a request.
type MockLLMResponse struct {
	Fault            LLMFaultMode
	RetryAfterSecond int
	Latency          time.Duration
	Content          string
	FinishReason     string // "stop" or "tool_calls"; defaults to "stop"
	ToolCalls        []MockToolCall
	PromptTokens     int64
	CompletionTokens int64
}

// MockToolCall mirrors OpenAI/DeepSeek function tool_calls wire structure.
type MockToolCall struct {
	ID        string
	Name      string
	Arguments string
}

// MockLLMConfig controls default behavior and fault injection on MockLLMServer.
type MockLLMConfig struct {
	BaseLatency      time.Duration
	LatencyJitter    time.Duration
	RetryAfterSecond int
	// EnforcedRPM, if > 0, causes the server to return HTTP 429 whenever the
	// sliding window (RPMWindow, default 60s) already has >= EnforcedRPM requests.
	EnforcedRPM int
	RPMWindow   time.Duration
	// FaultRule optionally decides per-request faults and scripted replies.
	Rule MockLLMRule
	// RandSeed makes jitter deterministic when non-zero.
	RandSeed int64
}

// MockLLMServer is an HTTP server compatible with internal/deepseek.Client
// (/chat/completions) that records all incoming calls for I3 and I4 checks.
type MockLLMServer struct {
	server *httptest.Server

	mu       sync.Mutex
	cfg      MockLLMConfig
	rng      *rand.Rand
	records  []LLMRequestRecord
	arrivals []time.Time
	seq      atomic.Int64
}

// NewMockLLMServer starts a local Mock LLM HTTP server.
func NewMockLLMServer(cfg MockLLMConfig) *MockLLMServer {
	if cfg.RPMWindow <= 0 {
		cfg.RPMWindow = 60 * time.Second
	}
	seed := cfg.RandSeed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	m := &MockLLMServer{
		cfg: cfg,
		rng: rand.New(rand.NewSource(seed)),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", m.handleChatCompletions)
	mux.HandleFunc("/models", m.handleModels)
	m.server = httptest.NewServer(mux)
	return m
}

// URL returns the base URL (e.g. http://127.0.0.1:xxxxx).
func (m *MockLLMServer) URL() string { return m.server.URL }

// ChatCompletionsURL returns the full /chat/completions endpoint URL.
func (m *MockLLMServer) ChatCompletionsURL() string { return m.server.URL + "/chat/completions" }

// Close shuts down the underlying HTTP server.
func (m *MockLLMServer) Close() { m.server.Close() }

// SetConfig updates fault/latency configuration dynamically during an experiment.
func (m *MockLLMServer) SetConfig(cfg MockLLMConfig) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cfg.RPMWindow <= 0 {
		cfg.RPMWindow = 60 * time.Second
	}
	m.cfg = cfg
}

// Requests returns a copy of all recorded incoming requests.
func (m *MockLLMServer) Requests() []LLMRequestRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]LLMRequestRecord, len(m.records))
	copy(out, m.records)
	return out
}

// Reset clears recorded requests and sliding-window history.
func (m *MockLLMServer) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = nil
	m.arrivals = nil
}

func (m *MockLLMServer) handleModels(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"mock-model","object":"model"}]}`))
}

func (m *MockLLMServer) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	arrivedAt := time.Now().UTC()
	reqSeq := m.seq.Add(1)

	var body struct {
		Model    string           `json:"model"`
		Messages []map[string]any `json:"messages"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	stepSeq, _ := strconv.Atoi(r.Header.Get(HeaderStepSeq))
	epoch, _ := strconv.ParseInt(r.Header.Get(HeaderEpoch), 10, 64)
	taskID := r.Header.Get(HeaderTaskID)
	intentID := r.Header.Get(HeaderIntentID)
	workerID := r.Header.Get(HeaderWorkerID)

	m.mu.Lock()
	cfg := m.cfg
	var jitter time.Duration
	if cfg.LatencyJitter > 0 {
		jitter = time.Duration(m.rng.Int63n(int64(cfg.LatencyJitter)))
	}
	// Sliding-window RPM enforcement based on arrival timestamp.
	rpmExceeded := false
	if cfg.EnforcedRPM > 0 {
		cutoff := arrivedAt.Add(-cfg.RPMWindow)
		kept := m.arrivals[:0]
		for _, ts := range m.arrivals {
			if ts.After(cutoff) {
				kept = append(kept, ts)
			}
		}
		m.arrivals = kept
		if len(m.arrivals) >= cfg.EnforcedRPM {
			rpmExceeded = true
		}
		m.arrivals = append(m.arrivals, arrivedAt)
	}
	m.mu.Unlock()

	resp := MockLLMResponse{
		Content:          "ok",
		FinishReason:     "stop",
		PromptTokens:     20,
		CompletionTokens: 10,
	}
	if cfg.Rule != nil {
		resp = cfg.Rule(MockLLMRequest{
			RequestSeq: reqSeq,
			TaskID:     taskID,
			StepSeq:    stepSeq,
			Epoch:      epoch,
			IntentID:   intentID,
			WorkerID:   workerID,
			Model:      body.Model,
			Messages:   body.Messages,
		})
	}
	if rpmExceeded && resp.Fault == LLMFaultNone {
		resp.Fault = LLMFault429
	}

	delay := cfg.BaseLatency + jitter
	if resp.Latency > 0 {
		delay = resp.Latency
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			m.record(LLMRequestRecord{
				RequestID:  fmt.Sprintf("llm-%d", reqSeq),
				ArrivedAt:  arrivedAt,
				TaskID:     taskID,
				StepSeq:    stepSeq,
				Epoch:      epoch,
				IntentID:   intentID,
				WorkerID:   workerID,
				StatusCode: 499,
				Latency:    time.Since(arrivedAt),
				Fault:      "client_canceled",
			})
			return
		}
	}

	rec := LLMRequestRecord{
		RequestID: fmt.Sprintf("llm-%d", reqSeq),
		ArrivedAt: arrivedAt,
		TaskID:    taskID,
		StepSeq:   stepSeq,
		Epoch:     epoch,
		IntentID:  intentID,
		WorkerID:  workerID,
		Fault:     string(resp.Fault),
	}

	switch resp.Fault {
	case LLMFaultTimeout:
		// Hold the connection until the client cancels or times out.
		<-r.Context().Done()
		rec.StatusCode = 504
		rec.Latency = time.Since(arrivedAt)
		m.record(rec)
		return
	case LLMFault429:
		retrySec := resp.RetryAfterSecond
		if retrySec <= 0 {
			retrySec = cfg.RetryAfterSecond
		}
		if retrySec > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retrySec))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limit exceeded"}}`))
		rec.StatusCode = http.StatusTooManyRequests
		rec.Latency = time.Since(arrivedAt)
		m.record(rec)
		return
	case LLMFault500:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"message":"injected internal error"}}`))
		rec.StatusCode = http.StatusInternalServerError
		rec.Latency = time.Since(arrivedAt)
		m.record(rec)
		return
	case LLMFaultDropAfter:
		// Simulate server having processed the request (tokens consumed) but TCP drops before response arrives.
		rec.StatusCode = 0
		rec.Tokens = resp.PromptTokens + resp.CompletionTokens
		rec.Latency = time.Since(arrivedAt)
		m.record(rec)
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		return
	}

	finish := resp.FinishReason
	if finish == "" {
		if len(resp.ToolCalls) > 0 {
			finish = "tool_calls"
		} else {
			finish = "stop"
		}
	}
	if resp.PromptTokens == 0 && resp.CompletionTokens == 0 {
		resp.PromptTokens = 20
		resp.CompletionTokens = 10
	}
	totalTokens := resp.PromptTokens + resp.CompletionTokens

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
			"prompt_tokens":     resp.PromptTokens,
			"completion_tokens": resp.CompletionTokens,
			"total_tokens":      totalTokens,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(payload)

	rec.StatusCode = http.StatusOK
	rec.Tokens = totalTokens
	rec.Latency = time.Since(arrivedAt)
	m.record(rec)
}

func (m *MockLLMServer) record(rec LLMRequestRecord) {
	m.mu.Lock()
	m.records = append(m.records, rec)
	m.mu.Unlock()
}
