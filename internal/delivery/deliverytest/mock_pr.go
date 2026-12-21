// Package deliverytest provides an in-process HTTP mock PR server and client
// supporting idempotent PR creation, draft/ready transitions, closing, and
// injectable response-drop faults for delivery tests.
package deliverytest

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

	"github.com/secacy/agent-harness/internal/delivery"
)

type PRFaultMode string

const (
	PRFaultNone               PRFaultMode = ""
	PRFaultCrashBeforeProcess PRFaultMode = "crash_before_process"
	PRFaultDropAfterProcess   PRFaultMode = "drop_after_process"
)

type PRRecord struct {
	ID             string    `json:"id"`
	Repo           string    `json:"repo"`
	Branch         string    `json:"branch"`
	IdempotencyKey string    `json:"idempotency_key"`
	Title          string    `json:"title"`
	Body           string    `json:"body"`
	Draft          bool      `json:"draft"`
	Closed         bool      `json:"closed"`
	CreatedAt      time.Time `json:"created_at"`
}

type prEnsureReq struct {
	Repo           string `json:"repo"`
	Branch         string `json:"branch"`
	IdempotencyKey string `json:"idempotency_key"`
	Draft          bool   `json:"draft"`
	Title          string `json:"title"`
	Body           string `json:"body"`
}

type prCloseReq struct {
	Repo string `json:"repo"`
	ID   string `json:"id"`
}

// MockPRServer simulates an external Git Forge PR API with injectable faults.
type MockPRServer struct {
	server    *httptest.Server
	faultRule func(attempt int64, repo, branch string) PRFaultMode

	mu    sync.Mutex
	prs   []PRRecord
	seq   atomic.Int64
	prSeq atomic.Int64
}

func NewMockPRServer(faultRule func(attempt int64, repo, branch string) PRFaultMode) *MockPRServer {
	m := &MockPRServer{faultRule: faultRule}
	mux := http.NewServeMux()
	mux.HandleFunc("/prs", m.handlePRs)
	mux.HandleFunc("/prs/close", m.handleClose)
	m.server = httptest.NewServer(mux)
	return m
}

func (m *MockPRServer) URL() string { return m.server.URL }
func (m *MockPRServer) Close()      { m.server.Close() }

func (m *MockPRServer) PRs() []PRRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PRRecord, len(m.prs))
	copy(out, m.prs)
	return out
}

func (m *MockPRServer) handlePRs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		m.handleEnsure(w, r)
	case http.MethodGet:
		m.handleQuery(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (m *MockPRServer) handleEnsure(w http.ResponseWriter, r *http.Request) {
	attempt := m.seq.Add(1)
	var req prEnsureReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var fault PRFaultMode
	if m.faultRule != nil {
		fault = m.faultRule(attempt, req.Repo, req.Branch)
	}
	if fault == PRFaultCrashBeforeProcess {
		hijackClose(w)
		return
	}

	m.mu.Lock()
	var rec PRRecord
	found := false
	for i := range m.prs {
		if (req.IdempotencyKey != "" && m.prs[i].IdempotencyKey == req.IdempotencyKey) ||
			(m.prs[i].Repo == req.Repo && m.prs[i].Branch == req.Branch) {
			m.prs[i].Draft = req.Draft
			if req.Title != "" {
				m.prs[i].Title = req.Title
			}
			if req.Body != "" {
				m.prs[i].Body = req.Body
			}
			rec = m.prs[i]
			found = true
			break
		}
	}
	if !found {
		rec = PRRecord{
			ID:             fmt.Sprintf("pr-%d", m.prSeq.Add(1)),
			Repo:           req.Repo,
			Branch:         req.Branch,
			IdempotencyKey: req.IdempotencyKey,
			Title:          req.Title,
			Body:           req.Body,
			Draft:          req.Draft,
			CreatedAt:      time.Now().UTC(),
		}
		m.prs = append(m.prs, rec)
	}
	m.mu.Unlock()

	if fault == PRFaultDropAfterProcess {
		hijackClose(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rec)
}

func (m *MockPRServer) handleQuery(w http.ResponseWriter, r *http.Request) {
	repo := r.URL.Query().Get("repo")
	branch := r.URL.Query().Get("branch")
	m.mu.Lock()
	var matched []PRRecord
	for _, pr := range m.prs {
		if (repo == "" || pr.Repo == repo) && (branch == "" || pr.Branch == branch) {
			matched = append(matched, pr)
		}
	}
	m.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(matched)
}

func (m *MockPRServer) handleClose(w http.ResponseWriter, r *http.Request) {
	var req prCloseReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	for i := range m.prs {
		if m.prs[i].ID == req.ID {
			m.prs[i].Closed = true
		}
	}
	m.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func hijackClose(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil {
			_ = conn.Close()
			return
		}
	}
	w.WriteHeader(http.StatusInternalServerError)
}

// MockPRClient implements delivery.PRBackend with idempotent retry & branch query reconciliation.
type MockPRClient struct {
	BaseURL    string
	HTTPClient *http.Client
}

var _ delivery.PRBackend = (*MockPRClient)(nil)

func (c *MockPRClient) client() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return &http.Client{Timeout: 5 * time.Second}
}

func (c *MockPRClient) FindOpenPR(ctx context.Context, repo, branch string) (*delivery.PRRef, error) {
	records, err := c.queryByBranch(ctx, repo, branch)
	if err != nil {
		return nil, err
	}
	for _, r := range records {
		if !r.Closed {
			ref := delivery.PRRef{ID: r.ID, Branch: r.Branch, Draft: r.Draft, Closed: false}
			return &ref, nil
		}
	}
	return nil, nil
}

func (c *MockPRClient) EnsurePR(ctx context.Context, repo, branch, idempotencyKey string, draft bool, title, body string) (delivery.PRRef, error) {
	raw, _ := json.Marshal(prEnsureReq{
		Repo: repo, Branch: branch, IdempotencyKey: idempotencyKey,
		Draft: draft, Title: title, Body: body,
	})
	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/prs", bytes.NewReader(raw))
		if err != nil {
			return delivery.PRRef{}, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.client().Do(req)
		if err == nil {
			data, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
				var rec PRRecord
				if err := json.Unmarshal(data, &rec); err == nil && rec.ID != "" {
					return delivery.PRRef{ID: rec.ID, Branch: rec.Branch, Draft: rec.Draft, Closed: rec.Closed}, nil
				}
			}
			lastErr = fmt.Errorf("mock PR server HTTP %d: %s", resp.StatusCode, string(data))
		} else {
			lastErr = err
		}
		if existing, qErr := c.queryByBranch(ctx, repo, branch); qErr == nil && len(existing) > 0 {
			return delivery.PRRef{ID: existing[0].ID, Branch: existing[0].Branch, Draft: existing[0].Draft, Closed: existing[0].Closed}, nil
		}
		select {
		case <-ctx.Done():
			return delivery.PRRef{}, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	return delivery.PRRef{}, fmt.Errorf("ensure PR failed after retries: %w", lastErr)
}

func (c *MockPRClient) ClosePR(ctx context.Context, repo string, pr delivery.PRRef) error {
	raw, _ := json.Marshal(prCloseReq{Repo: repo, ID: pr.ID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/prs/close", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client().Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func (c *MockPRClient) queryByBranch(ctx context.Context, repo, branch string) ([]PRRecord, error) {
	u := fmt.Sprintf("%s/prs?repo=%s&branch=%s", c.BaseURL, url.QueryEscape(repo), url.QueryEscape(branch))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out []PRRecord
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}
