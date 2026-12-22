package changespec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"
)

// RecordedHTTPExchange captures one downstream HTTP call observed by RecordingProxy.
type RecordedHTTPExchange struct {
	Timestamp  time.Time           `json:"timestamp"`
	Method     string              `json:"method"`
	Path       string              `json:"path"`
	Query      string              `json:"query,omitempty"`
	ReqHeaders map[string][]string `json:"req_headers,omitempty"`
	ReqBody    string              `json:"req_body,omitempty"`
	StatusCode int                 `json:"status_code"`
	RespBody   string              `json:"resp_body,omitempty"`
	DurationMS int64               `json:"duration_ms"`
}

// Header returns the first value for header name (case-insensitive).
func (e RecordedHTTPExchange) Header(name string) string {
	for k, vals := range e.ReqHeaders {
		if strings.EqualFold(k, name) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

// RecordingProxy is a loopback HTTP reverse proxy placed between two services
// to observe every downstream HTTP call for cross-repo invariant verification.
type RecordingProxy struct {
	target   *url.URL
	listener net.Listener
	server   *http.Server

	mu      sync.Mutex
	records []RecordedHTTPExchange
}

// StartRecordingProxy starts a loopback RecordingProxy forwarding to targetBaseURL.
// Control endpoints:
//   - GET  /__recorded : returns JSON array of RecordedHTTPExchange
//   - POST /__reset    : clears recorded exchanges
func StartRecordingProxy(targetBaseURL string) (*RecordingProxy, error) {
	u, err := url.Parse(targetBaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse proxy target URL %q: %w", targetBaseURL, err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen loopback recording proxy: %w", err)
	}

	p := &RecordingProxy{
		target:   u,
		listener: ln,
	}

	rp := httputil.NewSingleHostReverseProxy(u)
	mux := http.NewServeMux()
	mux.HandleFunc("/__recorded", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(p.Recorded())
	})
	mux.HandleFunc("/__reset", func(w http.ResponseWriter, _ *http.Request) {
		p.Reset()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		var reqBody []byte
		if r.Body != nil {
			reqBody, _ = io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(reqBody))
		}
		hdrCopy := make(map[string][]string, len(r.Header))
		for k, v := range r.Header {
			hdrCopy[k] = append([]string(nil), v...)
		}
		rec := &responseCapture{ResponseWriter: w, status: http.StatusOK}
		rp.ServeHTTP(rec, r)

		p.mu.Lock()
		p.records = append(p.records, RecordedHTTPExchange{
			Timestamp:  start.UTC(),
			Method:     r.Method,
			Path:       r.URL.Path,
			Query:      r.URL.RawQuery,
			ReqHeaders: hdrCopy,
			ReqBody:    string(reqBody),
			StatusCode: rec.status,
			RespBody:   rec.body.String(),
			DurationMS: time.Since(start).Milliseconds(),
		})
		p.mu.Unlock()
	})

	p.server = &http.Server{Handler: mux}
	go func() {
		_ = p.server.Serve(ln)
	}()
	return p, nil
}

// URL returns the proxy's loopback HTTP base URL (e.g. "http://127.0.0.1:54321").
func (p *RecordingProxy) URL() string {
	return "http://" + p.listener.Addr().String()
}

// Recorded returns a snapshot of all recorded downstream exchanges.
func (p *RecordingProxy) Recorded() []RecordedHTTPExchange {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]RecordedHTTPExchange, len(p.records))
	copy(out, p.records)
	return out
}

// Reset clears the recorded exchanges.
func (p *RecordingProxy) Reset() {
	p.mu.Lock()
	p.records = nil
	p.mu.Unlock()
}

// Close shuts down the recording proxy listener cleanly.
func (p *RecordingProxy) Close() error {
	if p.server != nil {
		return p.server.Close()
	}
	return nil
}

type responseCapture struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer
}

func (rc *responseCapture) WriteHeader(code int) {
	rc.status = code
	rc.ResponseWriter.WriteHeader(code)
}

func (rc *responseCapture) Write(b []byte) (int, error) {
	rc.body.Write(b)
	return rc.ResponseWriter.Write(b)
}
