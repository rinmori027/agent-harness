package changespec

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func TestManifestValidationAndChangedScope(t *testing.T) {
	valid := Manifest{
		Version: 1,
		ID:      "spec-t02",
		Summary: "billing requires X-Tenant-ID and order forwards it",
		Clauses: []Clause{
			{
				ID:        "c1_tenant_header",
				Kind:      KindInvariant,
				Boundary:  "order-svc POST /v1/orders -> billing-svc POST /v1/charge",
				Summary:   "X-Tenant-ID matches input tenant",
				Generator: "gen_orders",
				Check:     "check_http_tenant_forwarded",
				Scope:     []string{"order-svc", "billing-svc"},
			},
			{
				ID:       "c2_fixed",
				Kind:     KindExample,
				Boundary: "billing-svc POST /v1/charge",
				Summary:  "fixed example check",
				Check:    "check_fixed",
				Scope:    []string{"billing-svc"},
			},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid manifest, got %v", err)
	}
	if valid.Clauses[0].IsFixedExample() {
		t.Fatal("resampleable invariant must not be fixed example")
	}
	if !valid.Clauses[1].IsFixedExample() {
		t.Fatal("example clause must be fixed example")
	}

	// Internal boundary reference MUST be rejected.
	bad := valid
	bad.Clauses = []Clause{{
		ID:       "bad",
		Kind:     KindDelta,
		Boundary: "order-svc/internal/order.chargeBilling",
		Summary:  "references internal package",
		Check:    "x",
		Scope:    []string{"order-svc"},
	}}
	if err := bad.Validate(); err == nil {
		t.Fatal("expected internal boundary reference to fail validation")
	}

	// ChangedScopeBetween: adding a billing-only clause must NOT include order-svc!
	revised := valid
	revised.Clauses = append(slices.Clone(valid.Clauses), Clause{
		ID:        "c3_billing_only",
		Kind:      KindDelta,
		Boundary:  "billing-svc POST /v1/charge",
		Summary:   "billing rejects empty tenant with 400",
		Generator: "gen_charge",
		Check:     "check_billing_400",
		Scope:     []string{"billing-svc"},
	})
	changed := ChangedScopeBetween(valid, revised)
	if !slices.Equal(changed, []string{"billing-svc"}) {
		t.Fatalf("expected only [billing-svc] invalidated, got %v", changed)
	}

	md := valid.RenderMarkdown()
	if !strings.Contains(md, "c1_tenant_header") || !strings.Contains(md, "Human Review View") {
		t.Fatalf("unexpected rendered markdown:\n%s", md)
	}
}

func TestRecordingProxyCapturesDownstreamCalls(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"receipt":"rcpt-1"}`))
	}))
	defer backend.Close()

	proxy, err := StartRecordingProxy(backend.URL)
	if err != nil {
		t.Fatalf("StartRecordingProxy: %v", err)
	}
	defer func() { _ = proxy.Close() }()

	req, _ := http.NewRequest(http.MethodPost, proxy.URL()+"/v1/charge", strings.NewReader(`{"invoice_id":"inv-1"}`))
	req.Header.Set("X-Tenant-ID", "t-xyz-99")
	req.Header.Set("X-Trace-ID", "tr-42")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	recs := proxy.Recorded()
	if len(recs) != 1 {
		t.Fatalf("expected 1 recorded exchange, got %d", len(recs))
	}
	if recs[0].Header("X-Tenant-ID") != "t-xyz-99" || recs[0].Header("X-Trace-ID") != "tr-42" || recs[0].StatusCode != 200 {
		t.Fatalf("unexpected recorded exchange: %+v", recs[0])
	}

	proxy.Reset()
	if len(proxy.Recorded()) != 0 {
		t.Fatal("expected empty recordings after Reset")
	}
}

func TestDifferentialReplayNoiseLearning(t *testing.T) {
	// Two baseline runs produce identical semantic fields but different request_id & ts.
	baseA := []HTTPResponseSnapshot{
		{StatusCode: 200, Body: []byte(`{"order_id":"o1","receipt":"r1","ts":1001,"meta":{"req_id":"aaa"}}`)},
	}
	baseB := []HTTPResponseSnapshot{
		{StatusCode: 200, Body: []byte(`{"order_id":"o1","receipt":"r1","ts":1002,"meta":{"req_id":"bbb"}}`)},
	}

	noise := LearnNoiseFields(baseA, baseB)
	if !slices.Equal(noise, []string{"meta.req_id", "ts"}) {
		t.Fatalf("unexpected learned noise fields: %v", noise)
	}

	// Candidate with different noise fields but identical semantic fields -> EQUAL.
	candGood := HTTPResponseSnapshot{
		StatusCode: 200,
		Body:       []byte(`{"order_id":"o1","receipt":"r1","ts":9999,"meta":{"req_id":"ccc"}}`),
	}
	if eq, diffs := CompareDifferential(baseA[0], candGood, noise); !eq {
		t.Fatalf("expected equal after noise filtering, got diffs: %v", diffs)
	}

	// Candidate with changed semantic field -> DIFF!
	candBad := HTTPResponseSnapshot{
		StatusCode: 200,
		Body:       []byte(`{"order_id":"o1","receipt":"WRONG","ts":9999,"meta":{"req_id":"ccc"}}`),
	}
	if eq, diffs := CompareDifferential(baseA[0], candBad, noise); eq || len(diffs) == 0 {
		t.Fatalf("expected diff on semantic field 'receipt', got eq=%v diffs=%v", eq, diffs)
	}
}
