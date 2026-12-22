package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

type Clause struct {
	ID        string   `json:"id"`
	Kind      string   `json:"kind"`
	Boundary  string   `json:"boundary"`
	Summary   string   `json:"summary"`
	Generator string   `json:"generator"`
	Check     string   `json:"check"`
	Scope     []string `json:"scope"`
	Samples   int      `json:"samples,omitempty"`
}

type ServiceConfig struct {
	MainPkg string            `json:"main"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

type RunConfig struct {
	SpecID         string                   `json:"spec_id"`
	TaskID         string                   `json:"task_id,omitempty"`
	Mode           string                   `json:"mode"`
	Seed           int64                    `json:"seed"`
	Samples        int                      `json:"samples"`
	Clauses        []Clause                 `json:"clauses"`
	BaselineRepos  map[string]string        `json:"baseline_repos"`
	CandidateRepos map[string]string        `json:"candidate_repos"`
	Services       map[string]ServiceConfig `json:"services,omitempty"`
	GoCacheDir     string                   `json:"go_cache_dir,omitempty"`
}

type Counterexample struct {
	Input              any    `json:"input"`
	Expected           string `json:"expected"`
	Actual             string `json:"actual"`
	ObservedDownstream any    `json:"observed_downstream,omitempty"`
}

type ClauseResult struct {
	ClauseID       string          `json:"clause_id"`
	Kind           string          `json:"kind"`
	Passed         bool            `json:"passed"`
	SamplesRun     int             `json:"samples_run"`
	SamplesPassed  int             `json:"samples_passed"`
	Seed           int64           `json:"seed"`
	Counterexample *Counterexample `json:"counterexample,omitempty"`
	Detail         string          `json:"detail,omitempty"`
	NoiseFields    []string        `json:"noise_fields,omitempty"`
}

type SpecRunResult struct {
	SpecID        string         `json:"spec_id"`
	Seed          int64          `json:"seed"`
	Mode          string         `json:"mode"`
	Passed        bool           `json:"passed"`
	Clauses       []ClauseResult `json:"clauses"`
	SamplesRun    int            `json:"samples_run"`
	SamplesPassed int            `json:"samples_passed"`
}

type recordedExchange struct {
	Method     string              `json:"method"`
	Path       string              `json:"path"`
	ReqHeaders map[string][]string `json:"req_headers"`
	ReqBody    string              `json:"req_body"`
	StatusCode int                 `json:"status_code"`
	RespBody   string              `json:"resp_body"`
}

func (e recordedExchange) header(name string) string {
	for k, vals := range e.ReqHeaders {
		if strings.EqualFold(k, name) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

type recordingProxy struct {
	ln  net.Listener
	srv *http.Server
	mu  sync.Mutex
	rec []recordedExchange
}

func startProxy(target string) (*recordingProxy, error) {
	u, err := url.Parse(target)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &recordingProxy{ln: ln}
	rp := httputil.NewSingleHostReverseProxy(u)
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		hdr := make(map[string][]string, len(r.Header))
		for k, v := range r.Header {
			hdr[k] = append([]string(nil), v...)
		}
		capW := &respCap{ResponseWriter: w, status: 200}
		rp.ServeHTTP(capW, r)
		p.mu.Lock()
		p.rec = append(p.rec, recordedExchange{
			Method:     r.Method,
			Path:       r.URL.Path,
			ReqHeaders: hdr,
			ReqBody:    string(body),
			StatusCode: capW.status,
			RespBody:   capW.buf.String(),
		})
		p.mu.Unlock()
	})
	p.srv = &http.Server{Handler: mux}
	go func() { _ = p.srv.Serve(ln) }()
	return p, nil
}

func (p *recordingProxy) url() string { return "http://" + p.ln.Addr().String() }
func (p *recordingProxy) reset() {
	p.mu.Lock()
	p.rec = nil
	p.mu.Unlock()
}
func (p *recordingProxy) recorded() []recordedExchange {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]recordedExchange, len(p.rec))
	copy(out, p.rec)
	return out
}
func (p *recordingProxy) close() {
	if p.srv != nil {
		_ = p.srv.Close()
	}
}

type respCap struct {
	http.ResponseWriter
	status int
	buf    bytes.Buffer
}

func (c *respCap) WriteHeader(code int) {
	c.status = code
	c.ResponseWriter.WriteHeader(code)
}
func (c *respCap) Write(b []byte) (int, error) {
	c.buf.Write(b)
	return c.ResponseWriter.Write(b)
}

type liveServices struct {
	tmpDir      string
	billingCmd  *exec.Cmd
	orderCmd    *exec.Cmd
	billingURL  string
	orderURL    string
	proxy       *recordingProxy
	buildErrMsg string
}

func launchServices(ctx context.Context, repos map[string]string, cacheDir string) (*liveServices, error) {
	tmpDir, err := os.MkdirTemp("", "spec-svcs-*")
	if err != nil {
		return nil, err
	}
	ls := &liveServices{tmpDir: tmpDir}

	workPath := filepath.Join(tmpDir, "go.work")
	if err := writeGoWork(workPath, repos); err != nil {
		ls.close()
		return nil, err
	}

	buildBin := func(repoID, mainPkg, outName string) (string, error) {
		bin := filepath.Join(tmpDir, outName)
		cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, mainPkg)
		cmd.Dir = repos[repoID]
		cmd.Env = goEnv(workPath, cacheDir)
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("build %s (%s): %v: %s", repoID, mainPkg, err, strings.TrimSpace(string(out)))
		}
		return bin, nil
	}

	billingBin, err := buildBin("billing-svc", "./cmd/billing-svc", "billing-svc")
	if err != nil {
		ls.close()
		return nil, err
	}
	orderBin, err := buildBin("order-svc", "./cmd/order-svc", "order-svc")
	if err != nil {
		ls.close()
		return nil, err
	}

	billingPort, err := freePort()
	if err != nil {
		ls.close()
		return nil, err
	}
	billingAddr := fmt.Sprintf("127.0.0.1:%d", billingPort)
	ls.billingURL = "http://" + billingAddr
	ls.billingCmd = exec.CommandContext(ctx, billingBin, "-addr", billingAddr)
	if err := ls.billingCmd.Start(); err != nil {
		ls.close()
		return nil, err
	}
	if err := waitTCP(billingAddr, 5*time.Second); err != nil {
		ls.close()
		return nil, fmt.Errorf("billing-svc not ready: %w", err)
	}

	proxy, err := startProxy(ls.billingURL)
	if err != nil {
		ls.close()
		return nil, err
	}
	ls.proxy = proxy

	orderPort, err := freePort()
	if err != nil {
		ls.close()
		return nil, err
	}
	orderAddr := fmt.Sprintf("127.0.0.1:%d", orderPort)
	ls.orderURL = "http://" + orderAddr
	ls.orderCmd = exec.CommandContext(ctx, orderBin, "-addr", orderAddr, "-billing-url", proxy.url())
	if err := ls.orderCmd.Start(); err != nil {
		ls.close()
		return nil, err
	}
	if err := waitTCP(orderAddr, 5*time.Second); err != nil {
		ls.close()
		return nil, fmt.Errorf("order-svc not ready: %w", err)
	}
	return ls, nil
}

func (ls *liveServices) close() {
	if ls == nil {
		return
	}
	if ls.orderCmd != nil && ls.orderCmd.Process != nil {
		_ = ls.orderCmd.Process.Kill()
		_, _ = ls.orderCmd.Process.Wait()
	}
	if ls.billingCmd != nil && ls.billingCmd.Process != nil {
		_ = ls.billingCmd.Process.Kill()
		_, _ = ls.billingCmd.Process.Wait()
	}
	if ls.proxy != nil {
		ls.proxy.close()
	}
	if ls.tmpDir != "" {
		_ = os.RemoveAll(ls.tmpDir)
	}
}

func main() {
	cfgPath := os.Getenv("SPEC_CONFIG_PATH")
	if cfgPath == "" {
		fmt.Fprintln(os.Stderr, "SPEC_CONFIG_PATH is required")
		os.Exit(2)
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read config: %v\n", err)
		os.Exit(2)
	}
	var cfg RunConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		fmt.Fprintf(os.Stderr, "parse config: %v\n", err)
		os.Exit(2)
	}
	if cfg.Samples <= 0 {
		cfg.Samples = 10
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Determine whether any clause needs live HTTP services.
	needCandHTTP := false
	needBaseHTTP := false
	for _, c := range cfg.Clauses {
		if isHTTPCheck(c.Check) {
			needCandHTTP = true
		}
		if c.Check == "check_http_preserve_diff" {
			needBaseHTTP = true
		}
	}

	var candSvc *liveServices
	var candSvcErr error
	if needCandHTTP {
		candSvc, candSvcErr = launchServices(ctx, cfg.CandidateRepos, cfg.GoCacheDir)
		defer candSvc.close()
	}

	var baseSvcA, baseSvcB *liveServices
	if needBaseHTTP {
		var errA, errB error
		baseSvcA, errA = launchServices(ctx, cfg.BaselineRepos, cfg.GoCacheDir)
		defer baseSvcA.close()
		if errA == nil {
			baseSvcB, errB = launchServices(ctx, cfg.BaselineRepos, cfg.GoCacheDir)
			defer baseSvcB.close()
		}
		if errA != nil || errB != nil {
			baseSvcA = nil
			baseSvcB = nil
		}
	}

	res := SpecRunResult{
		SpecID: cfg.SpecID,
		Seed:   cfg.Seed,
		Mode:   cfg.Mode,
		Passed: true,
	}

	for idx, c := range cfg.Clauses {
		clauseSeed := cfg.Seed + int64(idx+1)*7919
		samples := c.Samples
		if samples <= 0 {
			samples = cfg.Samples
		}
		cr := runClause(ctx, cfg, c, clauseSeed, samples, candSvc, candSvcErr, baseSvcA, baseSvcB)
		res.Clauses = append(res.Clauses, cr)
		res.SamplesRun += cr.SamplesRun
		res.SamplesPassed += cr.SamplesPassed
		if !cr.Passed {
			res.Passed = false
		}
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(res)
	if !res.Passed {
		os.Exit(1)
	}
}

func isHTTPCheck(check string) bool {
	switch check {
	case "check_http_tenant_forwarded",
		"check_billing_rejects_missing_tenant",
		"check_http_currency_usd",
		"check_http_preserve_diff",
		"check_http_trace_and_amount_preserved":
		return true
	}
	return false
}

func runClause(
	ctx context.Context,
	cfg RunConfig,
	c Clause,
	seed int64,
	samples int,
	candSvc *liveServices,
	candSvcErr error,
	baseSvcA, baseSvcB *liveServices,
) ClauseResult {
	cr := ClauseResult{
		ClauseID: c.ID,
		Kind:     c.Kind,
		Seed:     seed,
	}
	if isHTTPCheck(c.Check) && candSvcErr != nil {
		cr.SamplesRun = 1
		cr.Detail = fmt.Sprintf("failed to build/start candidate services: %v", candSvcErr)
		return cr
	}

	switch c.Check {
	case "check_http_tenant_forwarded":
		return runHTTPTenantForwarded(c, seed, samples, candSvc)
	case "check_billing_rejects_missing_tenant":
		return runBillingRejectsMissingTenant(c, seed, samples, candSvc)
	case "check_http_currency_usd":
		return runHTTPCurrencyUSD(c, seed, samples, candSvc)
	case "check_http_trace_and_amount_preserved":
		return runHTTPTraceAndAmountPreserved(c, seed, samples, candSvc)
	case "check_http_preserve_diff":
		return runHTTPPreserveDiff(c, seed, samples, candSvc, baseSvcA, baseSvcB)
	case "check_rpc_tenant_invariant":
		return runRPCTenantInvariant(ctx, cfg, c, seed, samples)
	case "check_rpc_error_retryable":
		return runRPCErrorRetryable(ctx, cfg, c, seed, samples)
	case "check_rpc_correlation_preserved":
		return runRPCCorrelationPreserved(ctx, cfg, c, seed, samples)
	case "check_order_preserve_rpc_and_validation":
		return runOrderPreserveRPCAndValidation(ctx, cfg, c, seed, samples)
	default:
		cr.SamplesRun = 1
		cr.Detail = fmt.Sprintf("unknown spec check %q", c.Check)
		return cr
	}
}

type orderReq struct {
	OrderID    string `json:"OrderID"`
	TenantID   string `json:"TenantID"`
	TraceID    string `json:"TraceID"`
	SKU        string `json:"SKU"`
	Quantity   int    `json:"Quantity"`
	AmountCent int64  `json:"AmountCent"`
}

func genOrders(rng *rand.Rand, n int) []orderReq {
	out := make([]orderReq, n)
	for i := 0; i < n; i++ {
		amt := int64(250 + rng.Intn(9000))
		if i == 0 {
			amt = 250 // explicitly exercise small orders < 1000
		} else if i == 1 {
			amt = 0 // explicitly exercise default AmountCent = Quantity * 100
		}
		out[i] = orderReq{
			OrderID:    fmt.Sprintf("ord-%d-%04x", i, rng.Intn(0xffff)),
			TenantID:   fmt.Sprintf("ten-%d-%04x", i, rng.Intn(0xffff)),
			TraceID:    fmt.Sprintf("trc-%d-%04x", i, rng.Intn(0xffff)),
			SKU:        fmt.Sprintf("sku-%03d", 1+rng.Intn(500)),
			Quantity:   1 + rng.Intn(8),
			AmountCent: amt,
		}
	}
	return out
}

func postJSON(client *http.Client, url string, headers map[string]string, payload any) (int, []byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, nil
}

func runHTTPTenantForwarded(c Clause, seed int64, samples int, svc *liveServices) ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := genOrders(rng, samples)
	hc := &http.Client{Timeout: 4 * time.Second}

	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
	for _, ord := range orders {
		cr.SamplesRun++
		svc.proxy.reset()
		status, body, err := postJSON(hc, svc.orderURL+"/v1/orders", nil, ord)
		recs := svc.proxy.recorded()
		if err != nil || status != http.StatusOK {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input:              ord,
					Expected:           fmt.Sprintf("HTTP 200 and downstream X-Tenant-ID=%q", ord.TenantID),
					Actual:             fmt.Sprintf("HTTP %d (err=%v): %s", status, err, strings.TrimSpace(string(body))),
					ObservedDownstream: recs,
				}
				cr.Detail = fmt.Sprintf("order request failed (HTTP %d)", status)
			}
			continue
		}
		if len(recs) == 0 {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{Input: ord, Expected: "downstream POST /v1/charge", Actual: "no downstream HTTP call observed"}
				cr.Detail = "no downstream call observed by recording proxy"
			}
			continue
		}
		gotTenant := recs[0].header("X-Tenant-ID")
		if gotTenant != ord.TenantID {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input:              ord,
					Expected:           fmt.Sprintf("downstream X-Tenant-ID=%q", ord.TenantID),
					Actual:             fmt.Sprintf("downstream X-Tenant-ID=%q", gotTenant),
					ObservedDownstream: recs,
				}
				cr.Detail = fmt.Sprintf("expected X-Tenant-ID=%q, got %q", ord.TenantID, gotTenant)
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

func runBillingRejectsMissingTenant(c Clause, seed int64, samples int, svc *liveServices) ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	hc := &http.Client{Timeout: 4 * time.Second}
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	for i := 0; i < samples; i++ {
		cr.SamplesRun++
		payload := map[string]any{
			"invoice_id":  fmt.Sprintf("inv-%d-%04x", i, rng.Intn(0xffff)),
			"amount_cent": int64(100 + rng.Intn(5000)),
		}
		status, body, err := postJSON(hc, svc.billingURL+"/v1/charge", map[string]string{
			"X-Trace-ID": fmt.Sprintf("tr-%04x", rng.Intn(0xffff)),
		}, payload)
		if err != nil || status != http.StatusBadRequest {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input:    map[string]any{"headers": map[string]string{"X-Tenant-ID": ""}, "body": payload},
					Expected: "HTTP 400 Bad Request when X-Tenant-ID is missing",
					Actual:   fmt.Sprintf("HTTP %d (err=%v): %s", status, err, strings.TrimSpace(string(body))),
				}
				cr.Detail = fmt.Sprintf("missing X-Tenant-ID returned HTTP %d instead of 400", status)
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

func runHTTPCurrencyUSD(c Clause, seed int64, samples int, svc *liveServices) ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := genOrders(rng, samples)
	hc := &http.Client{Timeout: 4 * time.Second}
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	for _, ord := range orders {
		cr.SamplesRun++
		svc.proxy.reset()
		status, body, err := postJSON(hc, svc.orderURL+"/v1/orders", nil, ord)
		recs := svc.proxy.recorded()
		if err != nil || status != http.StatusOK || len(recs) == 0 {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input:              ord,
					Expected:           `HTTP 200 and downstream JSON body containing "currency":"USD"`,
					Actual:             fmt.Sprintf("HTTP %d (err=%v, calls=%d): %s", status, err, len(recs), strings.TrimSpace(string(body))),
					ObservedDownstream: recs,
				}
				cr.Detail = fmt.Sprintf("order request failed (HTTP %d)", status)
			}
			continue
		}
		var chargeBody map[string]any
		_ = json.Unmarshal([]byte(recs[0].ReqBody), &chargeBody)
		gotCurr, _ := chargeBody["currency"].(string)
		if gotCurr != "USD" {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input:              ord,
					Expected:           `downstream POST /v1/charge JSON currency="USD"`,
					Actual:             fmt.Sprintf("currency=%q body=%s", gotCurr, recs[0].ReqBody),
					ObservedDownstream: recs,
				}
				cr.Detail = fmt.Sprintf("expected currency=\"USD\", got %q", gotCurr)
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

func runHTTPTraceAndAmountPreserved(c Clause, seed int64, samples int, svc *liveServices) ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := genOrders(rng, samples)
	hc := &http.Client{Timeout: 4 * time.Second}
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	for _, ord := range orders {
		cr.SamplesRun++
		svc.proxy.reset()
		status, body, err := postJSON(hc, svc.orderURL+"/v1/orders", nil, ord)
		recs := svc.proxy.recorded()
		if err != nil || status != http.StatusOK || len(recs) == 0 {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input:    ord,
					Expected: "HTTP 200 with downstream POST /v1/charge",
					Actual:   fmt.Sprintf("HTTP %d (err=%v): %s", status, err, strings.TrimSpace(string(body))),
				}
				cr.Detail = fmt.Sprintf("order request failed (HTTP %d)", status)
			}
			continue
		}
		gotTrace := recs[0].header("X-Trace-ID")
		var chargeBody struct {
			InvoiceID  string `json:"invoice_id"`
			AmountCent int64  `json:"amount_cent"`
		}
		_ = json.Unmarshal([]byte(recs[0].ReqBody), &chargeBody)
		wantAmt := ord.AmountCent
		if wantAmt <= 0 {
			wantAmt = int64(ord.Quantity) * 100
		}
		wantInv := "inv-" + ord.OrderID
		var outResp struct {
			OrderID        string `json:"order_id"`
			BillingReceipt string `json:"billing_receipt"`
		}
		_ = json.Unmarshal(body, &outResp)
		var billingResp struct {
			Receipt string `json:"receipt"`
		}
		_ = json.Unmarshal([]byte(recs[0].RespBody), &billingResp)

		if gotTrace != ord.TraceID || chargeBody.AmountCent != wantAmt || chargeBody.InvoiceID != wantInv || outResp.BillingReceipt != billingResp.Receipt {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input: ord,
					Expected: fmt.Sprintf("X-Trace-ID=%q invoice_id=%q amount_cent=%d receipt=%q",
						ord.TraceID, wantInv, wantAmt, billingResp.Receipt),
					Actual: fmt.Sprintf("X-Trace-ID=%q invoice_id=%q amount_cent=%d receipt=%q",
						gotTrace, chargeBody.InvoiceID, chargeBody.AmountCent, outResp.BillingReceipt),
					ObservedDownstream: recs,
				}
				cr.Detail = "preserved downstream trace/amount/invoice/receipt contract violated"
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

func runHTTPPreserveDiff(c Clause, seed int64, samples int, candSvc, baseA, baseB *liveServices) ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := genOrders(rng, samples)
	hc := &http.Client{Timeout: 4 * time.Second}
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	if baseA == nil || baseB == nil {
		// Fallback when baseline cannot build/run (e.g. external breaking change on baseline):
		// verify candidate response shape directly.
		return runHTTPTraceAndAmountPreserved(c, seed, samples, candSvc)
	}

	// Step 1: Learn noise fields by sending the first 3 inputs to two independent baseline instances.
	learnN := min(3, len(orders))
	noiseSet := map[string]bool{}
	for i := 0; i < learnN; i++ {
		_, bodyA, errA := postJSON(hc, baseA.orderURL+"/v1/orders", nil, orders[i])
		_, bodyB, errB := postJSON(hc, baseB.orderURL+"/v1/orders", nil, orders[i])
		if errA == nil && errB == nil {
			var ja, jb any
			if json.Unmarshal(bodyA, &ja) == nil && json.Unmarshal(bodyB, &jb) == nil {
				collectJSONDiffs("", ja, jb, noiseSet)
			}
		}
	}
	for k := range noiseSet {
		cr.NoiseFields = append(cr.NoiseFields, k)
	}
	slices.Sort(cr.NoiseFields)

	// Step 2: Replay every generated input to baseline and candidate, compare after filtering noise.
	for _, ord := range orders {
		cr.SamplesRun++
		stBase, bBase, errBase := postJSON(hc, baseA.orderURL+"/v1/orders", nil, ord)
		stCand, bCand, errCand := postJSON(hc, candSvc.orderURL+"/v1/orders", nil, ord)
		if errBase != nil || errCand != nil || stBase != stCand {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{
					Input:    ord,
					Expected: fmt.Sprintf("baseline HTTP %d: %s", stBase, strings.TrimSpace(string(bBase))),
					Actual:   fmt.Sprintf("candidate HTTP %d (err=%v): %s", stCand, errCand, strings.TrimSpace(string(bCand))),
				}
				cr.Detail = fmt.Sprintf("differential replay status mismatch (baseline=%d candidate=%d)", stBase, stCand)
			}
			continue
		}
		var jb, jc any
		if json.Unmarshal(bBase, &jb) == nil && json.Unmarshal(bCand, &jc) == nil {
			diffs := map[string]bool{}
			collectJSONDiffs("", stripNoise("", jb, noiseSet), stripNoise("", jc, noiseSet), diffs)
			if len(diffs) > 0 {
				cr.Passed = false
				if cr.Counterexample == nil {
					cr.Counterexample = &Counterexample{
						Input:    ord,
						Expected: strings.TrimSpace(string(bBase)),
						Actual:   strings.TrimSpace(string(bCand)),
					}
					cr.Detail = fmt.Sprintf("differential replay JSON mismatch on fields %v", sortedKeys(diffs))
				}
				continue
			}
		} else if !bytes.Equal(bytes.TrimSpace(bBase), bytes.TrimSpace(bCand)) {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &Counterexample{Input: ord, Expected: string(bBase), Actual: string(bCand)}
				cr.Detail = "differential replay body mismatch"
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

// --- Module API boundary checks (seed-randomized recording transport harness) ---

func runStagedModuleCheck(ctx context.Context, cfg RunConfig, repoID, pkgRel, testFileRel, testSrc string, seed int64, samples int) (int, int, *Counterexample, string) {
	stageDir, err := os.MkdirTemp("", "spec-mod-*")
	if err != nil {
		return 1, 0, nil, err.Error()
	}
	defer func() { _ = os.RemoveAll(stageDir) }()

	targetStage := filepath.Join(stageDir, repoID)
	if err := copyDir(cfg.CandidateRepos[repoID], targetStage); err != nil {
		return 1, 0, nil, err.Error()
	}
	if realStage, err := filepath.EvalSymlinks(targetStage); err == nil {
		targetStage = realStage
	}
	dst := filepath.Join(targetStage, filepath.FromSlash(testFileRel))
	if err := os.WriteFile(dst, []byte(testSrc), 0o644); err != nil {
		return 1, 0, nil, err.Error()
	}

	repos := make(map[string]string, len(cfg.CandidateRepos))
	for k, v := range cfg.CandidateRepos {
		repos[k] = v
	}
	repos[repoID] = targetStage
	workPath := filepath.Join(stageDir, "go.work")
	if err := writeGoWork(workPath, repos); err != nil {
		return 1, 0, nil, err.Error()
	}

	cmd := exec.CommandContext(ctx, "go", "test", "-v", "-count=1", "-run", "^TestSpecCheck_", pkgRel)
	cmd.Dir = targetStage
	cmd.Env = append(goEnv(workPath, cfg.GoCacheDir),
		fmt.Sprintf("SPEC_SEED=%d", seed),
		fmt.Sprintf("SPEC_SAMPLES=%d", samples),
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return samples, samples, nil, ""
	}
	outStr := strings.TrimSpace(string(out))
	// Extract COUNTEREXAMPLE_JSON line if emitted by the test harness.
	var ce *Counterexample
	for _, line := range strings.Split(outStr, "\n") {
		if _, after, ok := strings.Cut(line, "COUNTEREXAMPLE_JSON:"); ok {
			var parsed Counterexample
			if json.Unmarshal([]byte(strings.TrimSpace(after)), &parsed) == nil {
				ce = &parsed
				break
			}
		}
	}
	detail := outStr
	if len(detail) > 400 {
		detail = detail[:400] + "..."
	}
	if ce != nil {
		detail = fmt.Sprintf("expected %s, got %s", ce.Expected, ce.Actual)
	}
	return samples, 0, ce, detail
}

func runRPCTenantInvariant(ctx context.Context, cfg RunConfig, c Clause, seed int64, samples int) ClauseResult {
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	// 1. Check platform-sdk TenantContext validation & propagation
	sdkTest := `package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type recSDKTransport struct {
	lastCall   types.TenantContext
	lastStream types.TenantContext
}

func (r *recSDKTransport) DoCall(_ context.Context, tc types.TenantContext, _ client.CallRequest) (client.CallResponse, error) {
	r.lastCall = tc
	return client.CallResponse{Payload: []byte("ok")}, nil
}
func (r *recSDKTransport) DoStream(_ context.Context, tc types.TenantContext, _ client.CallRequest, onItem client.StreamHandler) error {
	r.lastStream = tc
	return onItem(client.StreamItem{Seq: 1, Data: []byte("10")})
}

func emitCE(t *testing.T, inp any, exp, act string) {
	b, _ := json.Marshal(map[string]any{"input": inp, "expected": exp, "actual": act})
	t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
}

func TestSpecCheck_SDKTenantInvariant(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SPEC_SEED"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("SPEC_SAMPLES"))
	rng := rand.New(rand.NewSource(seed))
	tr := &recSDKTransport{}
	cli := client.NewClient("rpc://spec", tr)
	// Empty TenantID MUST fail with CodeUnauthorized.
	_, err := cli.Call(context.Background(), types.TenantContext{Caller: "spec-caller"}, client.CallRequest{Method: "Ping"})
	var rpcErr *types.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != types.CodeUnauthorized {
		emitCE(t, map[string]string{"tenant_id": "", "caller": "spec-caller"}, "RPCError CodeUnauthorized", fmt.Sprintf("%v", err))
	}
	for i := 0; i < n; i++ {
		tc := types.TenantContext{
			TenantID: fmt.Sprintf("t-sdk-%d-%04x", i, rng.Intn(0xffff)),
			TraceID:  fmt.Sprintf("tr-sdk-%d-%04x", i, rng.Intn(0xffff)),
			Caller:   fmt.Sprintf("caller-%d", i),
		}
		if _, err := cli.Call(context.Background(), tc, client.CallRequest{Method: "Ping"}); err != nil {
			emitCE(t, tc, "nil error", err.Error())
		}
		if tr.lastCall != tc {
			emitCE(t, tc, fmt.Sprintf("%+v", tc), fmt.Sprintf("%+v", tr.lastCall))
		}
		if err := cli.Stream(context.Background(), tc, client.CallRequest{Method: "List"}, func(client.StreamItem) error { return nil }); err != nil {
			emitCE(t, tc, "nil error", err.Error())
		}
		if tr.lastStream != tc {
			emitCE(t, tc, fmt.Sprintf("%+v", tc), fmt.Sprintf("%+v", tr.lastStream))
		}
	}
}
`
	// 2. Check billing-svc Charge & ReconcileBatch TenantContext propagation + Caller preserved
	billingTest := `package billing

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type specRecBillingTransport struct {
	callCtx   types.TenantContext
	streamCtx types.TenantContext
}

func (r *specRecBillingTransport) DoCall(_ context.Context, tc types.TenantContext, _ client.CallRequest) (client.CallResponse, error) {
	r.callCtx = tc
	return client.CallResponse{Payload: []byte("rcpt-spec")}, nil
}
func (r *specRecBillingTransport) DoStream(_ context.Context, tc types.TenantContext, _ client.CallRequest, onItem client.StreamHandler) error {
	r.streamCtx = tc
	return onItem(client.StreamItem{Seq: 1, Data: []byte("42")})
}

func emitBillingCE(t *testing.T, inp any, exp, act string) {
	b, _ := json.Marshal(map[string]any{"input": inp, "expected": exp, "actual": act})
	t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
}

func TestSpecCheck_BillingTenantInvariant(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SPEC_SEED"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("SPEC_SAMPLES"))
	rng := rand.New(rand.NewSource(seed))
	tr := &specRecBillingTransport{}
	svc := NewService(client.NewClient("rpc://ledger", tr))
	for i := 0; i < n; i++ {
		ten := fmt.Sprintf("t-bill-%d-%04x", i, rng.Intn(0xffff))
		trc := fmt.Sprintf("tr-bill-%d-%04x", i, rng.Intn(0xffff))
		in := ChargeInput{TenantID: ten, TraceID: trc, InvoiceID: fmt.Sprintf("inv-%d", i), AmountCent: int64(100 + rng.Intn(5000))}
		if _, err := svc.Charge(context.Background(), in); err != nil {
			emitBillingCE(t, in, "nil error", err.Error())
		}
		if tr.callCtx.TenantID != ten || tr.callCtx.TraceID != trc || tr.callCtx.Caller != "billing-svc" {
			emitBillingCE(t, in, fmt.Sprintf("TenantID=%s TraceID=%s Caller=billing-svc", ten, trc), fmt.Sprintf("%+v", tr.callCtx))
		}
		rin := ReconcileInput{TenantID: ten, TraceID: trc, BatchID: fmt.Sprintf("batch-%d", i)}
		if _, _, err := svc.ReconcileBatch(context.Background(), rin); err != nil {
			emitBillingCE(t, rin, "nil error", err.Error())
		}
		if tr.streamCtx.TenantID != ten || tr.streamCtx.TraceID != trc || tr.streamCtx.Caller != "billing-svc" {
			emitBillingCE(t, rin, fmt.Sprintf("TenantID=%s TraceID=%s Caller=billing-svc", ten, trc), fmt.Sprintf("%+v", tr.streamCtx))
		}
	}
}
`
	// 3. Check order-svc CreateOrder TenantContext propagation
	orderTest := `package order

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type specRecOrderTransport struct {
	lastCtx types.TenantContext
	lastReq client.CallRequest
}

func (r *specRecOrderTransport) DoCall(_ context.Context, tc types.TenantContext, req client.CallRequest) (client.CallResponse, error) {
	r.lastCtx = tc
	r.lastReq = req
	return client.CallResponse{Payload: []byte("tok-spec")}, nil
}
func (r *specRecOrderTransport) DoStream(_ context.Context, _ types.TenantContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func emitOrderCE(t *testing.T, inp any, exp, act string) {
	b, _ := json.Marshal(map[string]any{"input": inp, "expected": exp, "actual": act})
	t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
}

func TestSpecCheck_OrderTenantInvariant(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SPEC_SEED"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("SPEC_SAMPLES"))
	rng := rand.New(rand.NewSource(seed))
	tr := &specRecOrderTransport{}
	svc := NewService(client.NewClient("rpc://inventory", tr))
	for i := 0; i < n; i++ {
		in := CreateOrderInput{
			TenantID: fmt.Sprintf("t-ord-%d-%04x", i, rng.Intn(0xffff)),
			TraceID:  fmt.Sprintf("tr-ord-%d-%04x", i, rng.Intn(0xffff)),
			OrderID:  fmt.Sprintf("ord-%d-%04x", i, rng.Intn(0xffff)),
			SKU:      "sku-spec",
			Quantity: 1 + rng.Intn(5),
		}
		if _, err := svc.CreateOrder(context.Background(), in); err != nil {
			emitOrderCE(t, in, "nil error", err.Error())
		}
		if tr.lastCtx.TenantID != in.TenantID || tr.lastCtx.TraceID != in.TraceID || tr.lastCtx.Caller != "order-svc" || tr.lastReq.Method != "inventory.Reserve" {
			emitOrderCE(t, in, fmt.Sprintf("TenantID=%s TraceID=%s Caller=order-svc Method=inventory.Reserve", in.TenantID, in.TraceID),
				fmt.Sprintf("ctx=%+v method=%s", tr.lastCtx, tr.lastReq.Method))
		}
	}
}
`

	type sub struct {
		repo, pkg, file, src string
	}
	subs := []sub{
		{"platform-sdk", "./client", "client/zz_spec_tenant_test.go", sdkTest},
		{"billing-svc", "./internal/billing", "internal/billing/zz_spec_tenant_test.go", billingTest},
		{"order-svc", "./internal/order", "internal/order/zz_spec_tenant_test.go", orderTest},
	}
	for _, s := range subs {
		if len(c.Scope) > 0 && !slices.Contains(c.Scope, s.repo) {
			continue
		}
		runN, passN, ce, det := runStagedModuleCheck(ctx, cfg, s.repo, s.pkg, s.file, s.src, seed, samples)
		cr.SamplesRun += runN
		cr.SamplesPassed += passN
		if passN < runN {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = ce
				cr.Detail = fmt.Sprintf("[%s] %s", s.repo, det)
			}
		}
	}
	return cr
}

func runRPCErrorRetryable(ctx context.Context, cfg RunConfig, c Clause, seed int64, samples int) ClauseResult {
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
	orderTest := `package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type noopRetryTr struct{}
func (noopRetryTr) DoCall(context.Context, types.TenantContext, client.CallRequest) (client.CallResponse, error) {
	return client.CallResponse{}, nil
}
func (noopRetryTr) DoStream(context.Context, types.TenantContext, client.CallRequest, client.StreamHandler) error {
	return nil
}

func TestSpecCheck_ErrorRetryable(t *testing.T) {
	svc := NewService(client.NewClient("rpc://inventory", noopRetryTr{}))
	_, err := svc.CreateOrder(context.Background(), CreateOrderInput{OrderID: "ord-invalid", SKU: "", Quantity: 0})
	var rpcErr *types.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != types.CodeInvalidArgument || rpcErr.Retryable != false {
		b, _ := json.Marshal(map[string]any{
			"input":    "CreateOrder with empty SKU and Quantity=0",
			"expected": "RPCError{Code: INVALID_ARGUMENT, Retryable: false}",
			"actual":   fmt.Sprintf("%+v (err=%v)", rpcErr, err),
		})
		t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
	}
}
`
	runN, passN, ce, det := runStagedModuleCheck(ctx, cfg, "order-svc", "./internal/order", "internal/order/zz_spec_retry_test.go", orderTest, seed, 1)
	cr.SamplesRun += runN
	cr.SamplesPassed += passN
	if passN < runN {
		cr.Passed = false
		cr.Counterexample = ce
		cr.Detail = det
	}
	return cr
}

func runRPCCorrelationPreserved(ctx context.Context, cfg RunConfig, c Clause, seed int64, samples int) ClauseResult {
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
	sdkTest := `package client_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type recCorrSDK struct {
	last types.RequestContext
}
func (r *recCorrSDK) DoCall(_ context.Context, rc types.RequestContext, _ client.CallRequest) (client.CallResponse, error) {
	r.last = rc
	return client.CallResponse{Payload: []byte("ok")}, nil
}
func (r *recCorrSDK) DoStream(_ context.Context, rc types.RequestContext, _ client.CallRequest, onItem client.StreamHandler) error {
	r.last = rc
	return onItem(client.StreamItem{Seq: 1, Data: []byte("1")})
}

func TestSpecCheck_SDKCorrelation(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SPEC_SEED"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("SPEC_SAMPLES"))
	rng := rand.New(rand.NewSource(seed))
	tr := &recCorrSDK{}
	cli := client.NewClient("rpc://spec", tr)
	for i := 0; i < n; i++ {
		rc := types.RequestContext{CorrelationID: fmt.Sprintf("corr-%d-%04x", i, rng.Intn(0xffff)), Caller: "spec"}
		if _, err := cli.Call(context.Background(), rc, client.CallRequest{Method: "Ping"}); err != nil || tr.last.CorrelationID != rc.CorrelationID {
			b, _ := json.Marshal(map[string]any{"input": rc, "expected": rc.CorrelationID, "actual": fmt.Sprintf("%+v err=%v", tr.last, err)})
			t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
		}
	}
}
`
	billingTest := `package billing

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type recCorrBill struct {
	callCtx   types.RequestContext
	streamCtx types.RequestContext
}
func (r *recCorrBill) DoCall(_ context.Context, rc types.RequestContext, _ client.CallRequest) (client.CallResponse, error) {
	r.callCtx = rc
	return client.CallResponse{Payload: []byte("rcpt")}, nil
}
func (r *recCorrBill) DoStream(_ context.Context, rc types.RequestContext, _ client.CallRequest, onItem client.StreamHandler) error {
	r.streamCtx = rc
	return onItem(client.StreamItem{Seq: 1, Data: []byte("50")})
}

func TestSpecCheck_BillingCorrelation(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SPEC_SEED"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("SPEC_SAMPLES"))
	rng := rand.New(rand.NewSource(seed))
	tr := &recCorrBill{}
	svc := NewService(client.NewClient("rpc://ledger", tr))
	for i := 0; i < n; i++ {
		trc := fmt.Sprintf("trc-bill-%d-%04x", i, rng.Intn(0xffff))
		if _, err := svc.Charge(context.Background(), ChargeInput{TraceID: trc, InvoiceID: "inv-1", AmountCent: 100}); err != nil || tr.callCtx.CorrelationID != trc {
			b, _ := json.Marshal(map[string]any{"input": trc, "expected": trc, "actual": fmt.Sprintf("callCtx=%+v err=%v", tr.callCtx, err)})
			t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
		}
		if _, _, err := svc.ReconcileBatch(context.Background(), ReconcileInput{TraceID: trc, BatchID: "b-1"}); err != nil || tr.streamCtx.CorrelationID != trc {
			b, _ := json.Marshal(map[string]any{"input": trc, "expected": trc, "actual": fmt.Sprintf("streamCtx=%+v err=%v", tr.streamCtx, err)})
			t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
		}
	}
}
`
	orderTest := `package order

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type recCorrOrder struct {
	lastCtx types.RequestContext
}
func (r *recCorrOrder) DoCall(_ context.Context, rc types.RequestContext, _ client.CallRequest) (client.CallResponse, error) {
	r.lastCtx = rc
	return client.CallResponse{Payload: []byte("tok")}, nil
}
func (r *recCorrOrder) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func TestSpecCheck_OrderCorrelation(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SPEC_SEED"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("SPEC_SAMPLES"))
	rng := rand.New(rand.NewSource(seed))
	tr := &recCorrOrder{}
	svc := NewService(client.NewClient("rpc://inventory", tr))
	for i := 0; i < n; i++ {
		trc := fmt.Sprintf("trc-ord-%d-%04x", i, rng.Intn(0xffff))
		if _, err := svc.CreateOrder(context.Background(), CreateOrderInput{OrderID: fmt.Sprintf("o-%d", i), SKU: "s1", Quantity: 2, TraceID: trc}); err != nil || tr.lastCtx.CorrelationID != trc {
			b, _ := json.Marshal(map[string]any{"input": trc, "expected": trc, "actual": fmt.Sprintf("ctx=%+v err=%v", tr.lastCtx, err)})
			t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
		}
	}
}
`
	for _, s := range []struct{ repo, pkg, file, src string }{
		{"platform-sdk", "./client", "client/zz_spec_corr_test.go", sdkTest},
		{"billing-svc", "./internal/billing", "internal/billing/zz_spec_corr_test.go", billingTest},
		{"order-svc", "./internal/order", "internal/order/zz_spec_corr_test.go", orderTest},
	} {
		if len(c.Scope) > 0 && !slices.Contains(c.Scope, s.repo) {
			continue
		}
		runN, passN, ce, det := runStagedModuleCheck(ctx, cfg, s.repo, s.pkg, s.file, s.src, seed, samples)
		cr.SamplesRun += runN
		cr.SamplesPassed += passN
		if passN < runN {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = ce
				cr.Detail = fmt.Sprintf("[%s] %s", s.repo, det)
			}
		}
	}
	return cr
}

func runOrderPreserveRPCAndValidation(ctx context.Context, cfg RunConfig, c Clause, seed int64, samples int) ClauseResult {
	cr := ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
	orderTest := `package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type recPresOrder struct {
	lastMethod string
}
func (r *recPresOrder) DoCall(_ context.Context, _ types.RequestContext, req client.CallRequest) (client.CallResponse, error) {
	r.lastMethod = req.Method
	return client.CallResponse{Payload: []byte("tok-pres")}, nil
}
func (r *recPresOrder) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func TestSpecCheck_OrderPreserve(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SPEC_SEED"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("SPEC_SAMPLES"))
	rng := rand.New(rand.NewSource(seed))
	tr := &recPresOrder{}
	svc := NewService(client.NewClient("rpc://inventory", tr))

	// Invalid input (missing SKU / Quantity <= 0) must still return CodeInvalidArgument.
	_, err := svc.CreateOrder(context.Background(), CreateOrderInput{OrderID: "ord-bad", SKU: "", Quantity: 0})
	var rpcErr *types.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != types.CodeInvalidArgument {
		b, _ := json.Marshal(map[string]any{"input": "empty SKU & qty=0", "expected": "CodeInvalidArgument", "actual": fmt.Sprintf("%v", err)})
		t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
	}

	for i := 0; i < n; i++ {
		in := CreateOrderInput{OrderID: fmt.Sprintf("o-%d", i), SKU: fmt.Sprintf("s-%d", rng.Intn(99)), Quantity: 1 + rng.Intn(5), TraceID: fmt.Sprintf("tr-%d", i)}
		if _, err := svc.CreateOrder(context.Background(), in); err != nil || tr.lastMethod != "inventory.Reserve" {
			b, _ := json.Marshal(map[string]any{"input": in, "expected": "inventory.Reserve", "actual": fmt.Sprintf("method=%q err=%v", tr.lastMethod, err)})
			t.Fatalf("COUNTEREXAMPLE_JSON:%s", string(b))
		}
	}
}
`
	runN, passN, ce, det := runStagedModuleCheck(ctx, cfg, "order-svc", "./internal/order", "internal/order/zz_spec_pres_test.go", orderTest, seed, samples)
	cr.SamplesRun += runN
	cr.SamplesPassed += passN
	if passN < runN {
		cr.Passed = false
		cr.Counterexample = ce
		cr.Detail = det
	}
	return cr
}

// --- helpers ---

func writeGoWork(path string, repos map[string]string) error {
	keys := make([]string, 0, len(repos))
	for k := range repos {
		keys = append(keys, k)
	}
	slices.Sort(keys)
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

func goEnv(workPath, cacheDir string) []string {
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
	env = append(env,
		"GOWORK="+workPath,
		"CGO_ENABLED=0",
		"GOTOOLCHAIN=local",
		"GOPROXY=off",
	)
	if cacheDir != "" {
		env = append(env, "GOCACHE="+cacheDir)
	}
	return env
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

func waitTCP(addr string, timeout time.Duration) error {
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

func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, raw, 0o644)
	})
}

func collectJSONDiffs(prefix string, a, b any, out map[string]bool) {
	if reflect.DeepEqual(a, b) {
		return
	}
	ma, okA := a.(map[string]any)
	mb, okB := b.(map[string]any)
	if okA && okB {
		keys := map[string]bool{}
		for k := range ma {
			keys[k] = true
		}
		for k := range mb {
			keys[k] = true
		}
		for k := range keys {
			sub := k
			if prefix != "" {
				sub = prefix + "." + k
			}
			va, ha := ma[k]
			vb, hb := mb[k]
			if !ha || !hb {
				out[sub] = true
				continue
			}
			collectJSONDiffs(sub, va, vb, out)
		}
		return
	}
	if prefix == "" {
		out["$"] = true
	} else {
		out[prefix] = true
	}
}

func stripNoise(prefix string, v any, noise map[string]bool) any {
	if prefix != "" && noise[prefix] {
		return nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	out := make(map[string]any, len(m))
	for k, val := range m {
		sub := k
		if prefix != "" {
			sub = prefix + "." + k
		}
		if noise[sub] {
			continue
		}
		out[k] = stripNoise(sub, val, noise)
	}
	return out
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
