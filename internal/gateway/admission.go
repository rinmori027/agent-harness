package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
)

// DirectAdmissionController adapts an in-process *Gateway directly to
// worker.AdmissionController (GD7 backpressure -> Worker AdmissionOpen).
type DirectAdmissionController struct {
	gw *Gateway
}

// NewDirectAdmissionController creates an in-process AdmissionController backed by gw.
func NewDirectAdmissionController(gw *Gateway) *DirectAdmissionController {
	return &DirectAdmissionController{gw: gw}
}

// AdmissionOpen reports whether the gateway backpressure level permits claiming
// new tasks of the given priority ("interactive", "ci", "batch").
func (d *DirectAdmissionController) AdmissionOpen(ctx context.Context, priority string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return d.gw.Backpressure().AllowsPriority(priority), nil
}

// HTTPAdmissionController polls a remote Gateway's GET /backpressure endpoint
// with a short local cache so distributed Workers honor GD7 green/yellow/red gating.
type HTTPAdmissionController struct {
	url      string
	token    string
	client   *http.Client
	cacheTTL time.Duration

	mu        sync.Mutex
	cached    BackpressureSnapshot
	cachedAt  time.Time
	hasCached bool
}

// NewHTTPAdmissionController constructs an HTTP-backed AdmissionController.
func NewHTTPAdmissionController(gatewayBaseURL, internalAuthToken string, cacheTTL time.Duration) *HTTPAdmissionController {
	if cacheTTL <= 0 {
		cacheTTL = 50 * time.Millisecond
	}
	base := strings.TrimRight(gatewayBaseURL, "/")
	return &HTTPAdmissionController{
		url:      base + "/backpressure",
		token:    internalAuthToken,
		client:   &http.Client{Timeout: 500 * time.Millisecond},
		cacheTTL: cacheTTL,
	}
}

// AdmissionOpen queries Gateway /backpressure (cached for cacheTTL) and enforces
// GD7 policy: green=all, yellow=interactive only, red=none.
// On transient probe errors it fails open (returns true) to avoid false cluster stall.
func (h *HTTPAdmissionController) AdmissionOpen(ctx context.Context, priority string) (bool, error) {
	now := time.Now()
	h.mu.Lock()
	if h.hasCached && now.Sub(h.cachedAt) < h.cacheTTL {
		snap := h.cached
		h.mu.Unlock()
		return snap.AllowsPriority(priority), nil
	}
	h.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url, nil)
	if err != nil {
		return true, nil
	}
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return true, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return true, nil
	}
	var snap BackpressureSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return true, nil
	}
	h.mu.Lock()
	h.cached = snap
	h.cachedAt = time.Now()
	h.hasCached = true
	h.mu.Unlock()
	return snap.AllowsPriority(priority), nil
}
