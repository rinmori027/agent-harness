package verify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// PRFaultMode specifies injectable failures on Mock External PR service (D5).
type PRFaultMode string

const (
	PRFaultNone               PRFaultMode = ""
	PRFaultCrashBeforeProcess PRFaultMode = "crash_before_process"
	PRFaultDropAfterProcess   PRFaultMode = "drop_after_process"
)

// PRBranchName returns the deterministic branch name for a task step (SPEC D5:
// determined strictly by task_id + seq).
func PRBranchName(taskID string, seq int) string {
	return fmt.Sprintf("harness/%s/step-%d", taskID, seq)
}

// PRCreateRequest is the wire payload for POST /prs.
type PRCreateRequest struct {
	Branch             string `json:"branch"`
	TaskID             string `json:"task_id"`
	Seq                int    `json:"seq"`
	Epoch              int64  `json:"epoch"`
	IntentID           string `json:"intent_id"`
	Title              string `json:"title,omitempty"`
	IdempotencyKey     string `json:"idempotency_key,omitempty"`
	CreateIfNotExists  bool   `json:"create_if_not_exists,omitempty"`
}

// PRCreateResponse is returned by POST /prs.
type PRCreateResponse struct {
	PR         PRRecord `json:"pr"`
	CreatedNew bool     `json:"created_new"`
}

// PRQueryResponse is returned by GET /prs?branch=...
type PRQueryResponse struct {
	PRs []PRRecord `json:"prs"`
}

// MockPRFaultDecision lets tests inject per-request faults and visibility delay.
type MockPRFaultDecision struct {
	Fault           PRFaultMode
	VisibilityDelay time.Duration
}

// MockPRConfig controls Mock External PR server behavior.
type MockPRConfig struct {
	DefaultVisibilityDelay time.Duration
	FaultRule              func(attempt int64, req PRCreateRequest) MockPRFaultDecision
}

// MockPRServer simulates an external PR service (without touching real GitHub)
// supporting deterministic branch lookup, optional idempotent / create-if-not-exists
// semantics, and three fault classes: crash-before-process, drop-after-process,
// and delayed query visibility.
type MockPRServer struct {
	server *httptest.Server

	mu       sync.Mutex
	cfg      MockPRConfig
	prs      []PRRecord
	attempts []PRCreateAttempt
	queries  []PRQueryRecord
	seq      atomic.Int64
	prSeq    atomic.Int64
}

// NewMockPRServer starts a local Mock External PR HTTP server.
func NewMockPRServer(cfg MockPRConfig) *MockPRServer {
	m := &MockPRServer{cfg: cfg}
	mux := http.NewServeMux()
	mux.HandleFunc("/prs", m.handlePRs)
	m.server = httptest.NewServer(mux)
	return m
}

func (m *MockPRServer) URL() string { return m.server.URL }
func (m *MockPRServer) Close()      { m.server.Close() }

func (m *MockPRServer) SetConfig(cfg MockPRConfig) {
	m.mu.Lock()
	m.cfg = cfg
	m.mu.Unlock()
}

func (m *MockPRServer) PRs() []PRRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PRRecord, len(m.prs))
	copy(out, m.prs)
	return out
}

func (m *MockPRServer) CreateAttempts() []PRCreateAttempt {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PRCreateAttempt, len(m.attempts))
	copy(out, m.attempts)
	return out
}

func (m *MockPRServer) Queries() []PRQueryRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PRQueryRecord, len(m.queries))
	copy(out, m.queries)
	return out
}

func (m *MockPRServer) handlePRs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		m.handleCreate(w, r)
	case http.MethodGet:
		m.handleQuery(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (m *MockPRServer) handleCreate(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	attemptNo := m.seq.Add(1)

	var req PRCreateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	cfg := m.cfg
	m.mu.Unlock()

	decision := MockPRFaultDecision{VisibilityDelay: cfg.DefaultVisibilityDelay}
	if cfg.FaultRule != nil {
		decision = cfg.FaultRule(attemptNo, req)
		if decision.VisibilityDelay == 0 {
			decision.VisibilityDelay = cfg.DefaultVisibilityDelay
		}
	}

	attempt := PRCreateAttempt{
		AttemptID:        fmt.Sprintf("pr-att-%d", attemptNo),
		ArrivedAt:        now,
		Branch:           req.Branch,
		TaskID:           req.TaskID,
		Seq:              req.Seq,
		Epoch:            req.Epoch,
		IntentID:         req.IntentID,
		IdempotencyKey:   req.IdempotencyKey,
		CreateIfNotExist: req.CreateIfNotExists,
		Fault:            string(decision.Fault),
	}

	if decision.Fault == PRFaultCrashBeforeProcess {
		m.mu.Lock()
		m.attempts = append(m.attempts, attempt)
		m.mu.Unlock()
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	m.mu.Lock()
	var existing *PRRecord
	if req.IdempotencyKey != "" {
		for i := range m.prs {
			if m.prs[i].IdempotencyKey == req.IdempotencyKey {
				cp := m.prs[i]
				existing = &cp
				break
			}
		}
	}
	if existing == nil && req.CreateIfNotExists && req.Branch != "" {
		for i := range m.prs {
			if m.prs[i].Branch == req.Branch {
				cp := m.prs[i]
				existing = &cp
				break
			}
		}
	}

	var resultPR PRRecord
	createdNew := false
	if existing != nil {
		resultPR = *existing
	} else {
		prID := fmt.Sprintf("pr-%d", m.prSeq.Add(1))
		resultPR = PRRecord{
			ID:             prID,
			Branch:         req.Branch,
			TaskID:         req.TaskID,
			Seq:            req.Seq,
			Epoch:          req.Epoch,
			IntentID:       req.IntentID,
			IdempotencyKey: req.IdempotencyKey,
			Title:          req.Title,
			CreatedAt:      now,
			VisibleAt:      now.Add(decision.VisibilityDelay),
		}
		m.prs = append(m.prs, resultPR)
		createdNew = true
	}
	attempt.CreatedNew = createdNew
	attempt.PRID = resultPR.ID
	m.attempts = append(m.attempts, attempt)
	m.mu.Unlock()

	if decision.Fault == PRFaultDropAfterProcess {
		// PR has been durably created on the server, now drop TCP before client sees response!
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if createdNew {
		w.WriteHeader(http.StatusCreated)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	_ = json.NewEncoder(w).Encode(PRCreateResponse{PR: resultPR, CreatedNew: createdNew})
}

func (m *MockPRServer) handleQuery(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	branch := r.URL.Query().Get("branch")

	m.mu.Lock()
	var visible []PRRecord
	hidden := 0
	for _, pr := range m.prs {
		if branch != "" && pr.Branch != branch {
			continue
		}
		if !now.Before(pr.VisibleAt) {
			visible = append(visible, pr)
		} else {
			hidden++
		}
	}
	m.queries = append(m.queries, PRQueryRecord{
		ArrivedAt:    now,
		Branch:       branch,
		VisibleCount: len(visible),
		HiddenCount:  hidden,
	})
	m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(PRQueryResponse{PRs: visible})
}

// MockPRClient is a minimal HTTP client for talking to MockPRServer.
type MockPRClient struct {
	BaseURL    string
	HTTPClient *http.Client
}

func (c *MockPRClient) client() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return &http.Client{Timeout: 5 * time.Second}
}

// CreatePR invokes POST /prs.
func (c *MockPRClient) CreatePR(ctx context.Context, req PRCreateRequest) (PRCreateResponse, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return PRCreateResponse{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/prs", bytes.NewReader(raw))
	if err != nil {
		return PRCreateResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.client().Do(httpReq)
	if err != nil {
		return PRCreateResponse{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return PRCreateResponse{}, err
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return PRCreateResponse{}, fmt.Errorf("mock PR server returned HTTP %d: %s", resp.StatusCode, string(body))
	}
	var out PRCreateResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return PRCreateResponse{}, err
	}
	return out, nil
}

// QueryByBranch invokes GET /prs?branch=<branch>.
func (c *MockPRClient) QueryByBranch(ctx context.Context, branch string) ([]PRRecord, error) {
	u := c.BaseURL + "/prs?branch=" + url.QueryEscape(branch)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client().Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("mock PR query returned HTTP %d: %s", resp.StatusCode, string(body))
	}
	var out PRQueryResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	return out.PRs, nil
}
