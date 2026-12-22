package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// OracleOutcome records the differential execution result for one downstream
// under a candidate upstream revision compared against the baseline upstream.
type OracleOutcome struct {
	Affected        bool   `json:"affected"`
	CompileError    bool   `json:"compile_error,omitempty"`
	APIDiff         bool   `json:"api_diff,omitempty"`
	ContractDiff    bool   `json:"contract_diff,omitempty"`
	DiffSummary     string `json:"diff_summary,omitempty"`
}

// oracleSnapshot captures all observable outputs from fixed-seed exported API
// calls (and black-box contract probe where applicable) for one downstream.
type oracleSnapshot struct {
	CompileError  bool              `json:"compile_error"`
	Cases         map[string]string `json:"cases,omitempty"`
	ContractOK    *bool             `json:"contract_ok,omitempty"`
	ContractOut   string            `json:"contract_out,omitempty"`
}

// DifferentialOracle runs fixed-seed exported API probes and the existing
// black-box HTTP contract probe against baseline vs candidate upstream
// revisions. Probe inputs are defined once per downstream, completely
// independent of the behavior reachability graph and downstream unit tests.
type DifferentialOracle struct {
	Backend        execution.Executor
	GoCacheSeedDir string
	Topo           multirepo.TopologyManifest
	BaselineRepos  map[string]string
	baselineCache  map[string]oracleSnapshot
	baseContract   *contractProbeObs
}

type contractProbeObs struct {
	Passed bool
	Output string
}

// NewDifferentialOracle creates an oracle pre-bound to baseline repo directories.
func NewDifferentialOracle(backend execution.Executor, seedDir string, topo multirepo.TopologyManifest, baseRepos map[string]string) *DifferentialOracle {
	return &DifferentialOracle{
		Backend:        backend,
		GoCacheSeedDir: seedDir,
		Topo:           topo,
		BaselineRepos:  baseRepos,
		baselineCache:  make(map[string]oracleSnapshot),
	}
}

// WarmBaseline captures the baseline observable output for all downstreams and
// the black-box HTTP contract probe once.
func (o *DifferentialOracle) WarmBaseline(ctx context.Context) error {
	for _, repo := range []string{multirepo.RepoSDK, multirepo.RepoBilling, multirepo.RepoOrder} {
		snap, err := o.runAPIObserver(ctx, repo, o.BaselineRepos)
		if err != nil {
			return fmt.Errorf("oracle baseline %s: %w", repo, err)
		}
		if snap.CompileError {
			return fmt.Errorf("oracle baseline %s failed to compile", repo)
		}
		o.baselineCache[repo] = snap
	}
	cObs := o.runContractObserver(ctx, o.BaselineRepos)
	o.baseContract = &cObs
	return nil
}

// Evaluate compares each downstream's observable behavior under revisedRepos
// against the cached baseline snapshot.
func (o *DifferentialOracle) Evaluate(ctx context.Context, downstreams []string, revisedRepos map[string]string) (map[string]OracleOutcome, error) {
	if len(o.baselineCache) == 0 {
		if err := o.WarmBaseline(ctx); err != nil {
			return nil, err
		}
	}
	// Run API observers first; only run the black-box order->billing contract
	// probe when at least one service compiled cleanly.
	apiSnaps := make(map[string]oracleSnapshot, len(downstreams))
	needContract := false
	for _, repo := range downstreams {
		candSnap, err := o.runAPIObserver(ctx, repo, revisedRepos)
		if err != nil {
			return nil, fmt.Errorf("oracle evaluate %s: %w", repo, err)
		}
		apiSnaps[repo] = candSnap
		if (repo == multirepo.RepoBilling || repo == multirepo.RepoOrder) && !candSnap.CompileError {
			needContract = true
		}
	}
	var revContract *contractProbeObs
	if needContract {
		cObs := o.runContractObserver(ctx, revisedRepos)
		revContract = &cObs
	}

	out := make(map[string]OracleOutcome, len(downstreams))
	for _, repo := range downstreams {
		baseSnap := o.baselineCache[repo]
		candSnap := apiSnaps[repo]
		var oc OracleOutcome
		if candSnap.CompileError {
			oc.Affected = true
			oc.CompileError = true
			oc.DiffSummary = "downstream failed to compile against revised upstream"
		} else {
			var diffs []string
			for k, baseVal := range baseSnap.Cases {
				if candVal := candSnap.Cases[k]; candVal != baseVal {
					oc.APIDiff = true
					diffs = append(diffs, fmt.Sprintf("%s: %q -> %q", k, baseVal, candVal))
				}
			}
			for k, candVal := range candSnap.Cases {
				if _, ok := baseSnap.Cases[k]; !ok {
					oc.APIDiff = true
					diffs = append(diffs, fmt.Sprintf("%s: <missing> -> %q", k, candVal))
				}
			}
			if (repo == multirepo.RepoBilling || repo == multirepo.RepoOrder) && revContract != nil && o.baseContract != nil {
				if revContract.Passed != o.baseContract.Passed || revContract.Output != o.baseContract.Output {
					oc.ContractDiff = true
					diffs = append(diffs, fmt.Sprintf("contract_probe: (ok=%v,%q) -> (ok=%v,%q)",
						o.baseContract.Passed, o.baseContract.Output, revContract.Passed, revContract.Output))
				}
			}
			if oc.APIDiff || oc.ContractDiff {
				oc.Affected = true
				oc.DiffSummary = strings.Join(diffs, "; ")
			}
		}
		out[repo] = oc
	}
	return out, nil
}

func (o *DifferentialOracle) runContractObserver(ctx context.Context, repos map[string]string) contractProbeObs {
	if len(o.Topo.ServiceEdges) == 0 {
		return contractProbeObs{Passed: true}
	}
	e := o.Topo.ServiceEdges[0]
	cSvc := o.Topo.Services[e.From]
	sSvc := o.Topo.Services[e.To]
	res := gate.RunContractProbe(ctx, gate.ContractRunSpec{
		Backend: o.Backend,
		Name:    "diff_oracle_contract",
		Edge: gate.ContractEdgeConfig{
			From: e.From, To: e.To, Protocol: e.Protocol, Contract: e.Contract, ProbeDir: e.ProbeDir,
		},
		CallerService:   gate.ServiceRuntimeConfig{MainPkg: cSvc.MainPkg, Args: cSvc.Args, Env: cSvc.Env, Port: cSvc.Port},
		CalleeService:   gate.ServiceRuntimeConfig{MainPkg: sSvc.MainPkg, Args: sSvc.Args, Env: sSvc.Env, Port: sSvc.Port},
		CallerDir:       repos[e.From],
		CalleeDir:       repos[e.To],
		CallerUpstreams: otherRepos(repos, e.From, e.To),
		CalleeUpstreams: otherRepos(repos, e.To, e.From),
		GoCacheSeedDir:  o.GoCacheSeedDir,
	})
	return contractProbeObs{
		Passed: res.Passed,
		Output: normalizeContractOutput(res.Output),
	}
}

func normalizeContractOutput(s string) string {
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "CONTRACT_OK") {
			return line
		}
	}
	return strings.TrimSpace(s)
}

func (o *DifferentialOracle) runAPIObserver(ctx context.Context, repoID string, repos map[string]string) (oracleSnapshot, error) {
	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("oracle-%s-*", repoID))
	if err != nil {
		return oracleSnapshot{}, err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	// Materialize a clean copy of the target downstream and inject ONLY the
	// standalone differential oracle test (never runs existing downstream tests).
	targetCopy := filepath.Join(tmpRoot, repoID)
	if err := copyEvalTree(repos[repoID], targetCopy); err != nil {
		return oracleSnapshot{}, err
	}

	var oracleRelPath, oraclePkg, oracleSrc string
	switch repoID {
	case multirepo.RepoSDK:
		oracleRelPath = "client/zz_diff_oracle_test.go"
		oraclePkg = "./client"
		oracleSrc = oracleSDKTestSrc
	case multirepo.RepoBilling:
		oracleRelPath = "internal/billing/zz_diff_oracle_test.go"
		oraclePkg = "./internal/billing"
		oracleSrc = oracleBillingTestSrc
	case multirepo.RepoOrder:
		oracleRelPath = "internal/order/zz_diff_oracle_test.go"
		oraclePkg = "./internal/order"
		oracleSrc = oracleOrderTestSrc
	default:
		return oracleSnapshot{}, fmt.Errorf("no differential oracle defined for %s", repoID)
	}

	if err := os.WriteFile(filepath.Join(targetCopy, filepath.FromSlash(oracleRelPath)), []byte(oracleSrc), 0o644); err != nil {
		return oracleSnapshot{}, err
	}

	ups := otherRepos(repos, repoID)
	req, cleanup, err := gate.PrepareOverlayRequest(o.Backend, gate.OverlaySpec{
		TargetRepoID: repoID,
		TargetDir:    targetCopy,
		UpstreamDirs: ups,
	}, []string{"go", "test", "-count=1", "-v", "-run", "^TestDiffOracle$", oraclePkg}, gate.OverlayOptions{
		AcceptanceMode: true,
		GoCacheSeedDir: o.GoCacheSeedDir,
	})
	if err != nil {
		return oracleSnapshot{}, err
	}
	defer cleanup()

	res, err := o.Backend.Run(ctx, req)
	if err != nil {
		return oracleSnapshot{}, err
	}
	combined := string(res.Stdout) + "\n" + string(res.Stderr)
	for _, line := range strings.Split(combined, "\n") {
		if idx := strings.Index(line, "ORACLE_JSON:"); idx >= 0 {
			payload := strings.TrimSpace(line[idx+len("ORACLE_JSON:"):])
			var cases map[string]string
			if err := json.Unmarshal([]byte(payload), &cases); err == nil {
				return oracleSnapshot{CompileError: false, Cases: cases}, nil
			}
		}
	}
	// If the oracle test failed to build or panic-crashed before emitting JSON,
	// treat as a compile/runtime difference.
	return oracleSnapshot{CompileError: true}, nil
}

// Fixed-seed observable API oracle for platform-sdk/client.
const oracleSDKTestSrc = `package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type oracleTransport struct {
	failErr error
}

func (t *oracleTransport) DoCall(_ context.Context, rctx types.RequestContext, req client.CallRequest) (client.CallResponse, error) {
	if t.failErr != nil {
		return client.CallResponse{}, t.failErr
	}
	return client.CallResponse{Payload: []byte(rctx.Caller + "|" + rctx.TraceID + "|" + req.Method + "|" + string(req.Payload))}, nil
}

func (t *oracleTransport) DoStream(_ context.Context, rctx types.RequestContext, req client.CallRequest, onItem client.StreamHandler) error {
	if t.failErr != nil {
		return t.failErr
	}
	for i := 1; i <= 2; i++ {
		if err := onItem(client.StreamItem{Seq: i, Data: []byte(fmt.Sprintf("%s:%s:%d", rctx.Caller, req.Method, i))}); err != nil {
			return err
		}
	}
	return nil
}

func fmtErr(err error) string {
	if err == nil {
		return "ok"
	}
	var rpcErr *types.RPCError
	if errors.As(err, &rpcErr) {
		return fmt.Sprintf("rpc(%s)|%s", rpcErr.Code, err.Error())
	}
	return "err|" + err.Error()
}

func TestDiffOracle(t *testing.T) {
	out := map[string]string{}
	ctx := context.Background()
	tr := &oracleTransport{}
	c := client.NewClient("rpc://oracle-seed:9000", tr)
	out["endpoint"] = c.Endpoint()

	validCtx := types.RequestContext{TraceID: "seed-tr-1", Caller: "seed-caller"}
	resp, err := c.Call(ctx, validCtx, client.CallRequest{Method: "Echo", Payload: []byte("hello")})
	out["call_ok"] = fmt.Sprintf("%s|%s", string(resp.Payload), fmtErr(err))

	_, err = c.Call(ctx, validCtx, client.CallRequest{Method: "   ", Payload: []byte("hello")})
	out["call_empty_method"] = fmtErr(err)

	_, err = c.Call(ctx, types.RequestContext{TraceID: "seed-tr-1", Caller: ""}, client.CallRequest{Method: "Echo"})
	out["call_empty_caller"] = fmtErr(err)

	nilC := client.NewClient("rpc://nil", nil)
	_, err = nilC.Call(ctx, validCtx, client.CallRequest{Method: "Echo"})
	out["call_nil_transport"] = fmtErr(err)

	var items []string
	err = c.Stream(ctx, validCtx, client.CallRequest{Method: "Feed"}, func(it client.StreamItem) error {
		items = append(items, fmt.Sprintf("%d=%s", it.Seq, string(it.Data)))
		return nil
	})
	out["stream_ok"] = fmt.Sprintf("%v|%s", items, fmtErr(err))

	err = c.Stream(ctx, validCtx, client.CallRequest{Method: ""}, func(client.StreamItem) error { return nil })
	out["stream_empty_method"] = fmtErr(err)

	err = c.Stream(ctx, types.RequestContext{TraceID: "seed-tr-1"}, client.CallRequest{Method: "Feed"}, func(client.StreamItem) error { return nil })
	out["stream_empty_caller"] = fmtErr(err)

	err = c.Stream(ctx, validCtx, client.CallRequest{Method: "Feed"}, nil)
	out["stream_nil_handler"] = fmtErr(err)

	err = nilC.Stream(ctx, validCtx, client.CallRequest{Method: "Feed"}, func(client.StreamItem) error { return nil })
	out["stream_nil_transport"] = fmtErr(err)

	raw, _ := json.Marshal(out)
	fmt.Printf("ORACLE_JSON:%s\n", string(raw))
}
`

// Fixed-seed observable API oracle for billing-svc/internal/billing.
const oracleBillingTestSrc = `package billing_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/acme/billing-svc/internal/billing"
	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type oracleBillingTransport struct {
	err error
}

func (t *oracleBillingTransport) DoCall(_ context.Context, rctx types.RequestContext, req client.CallRequest) (client.CallResponse, error) {
	if t.err != nil {
		return client.CallResponse{}, t.err
	}
	return client.CallResponse{Payload: []byte(rctx.Caller + ":" + req.Method + ":" + string(req.Payload))}, nil
}

func (t *oracleBillingTransport) DoStream(_ context.Context, rctx types.RequestContext, req client.CallRequest, onItem client.StreamHandler) error {
	if t.err != nil {
		return t.err
	}
	vals := []string{"150", "275"}
	for i, v := range vals {
		if err := onItem(client.StreamItem{Seq: i + 1, Data: []byte(v)}); err != nil {
			return err
		}
	}
	return nil
}

func fmtBillErr(err error) string {
	if err == nil {
		return "ok"
	}
	var rpcErr *types.RPCError
	if errors.As(err, &rpcErr) {
		return fmt.Sprintf("rpc(%s)|%s", rpcErr.Code, err.Error())
	}
	return "err|" + err.Error()
}

func TestDiffOracle(t *testing.T) {
	out := map[string]string{}
	ctx := context.Background()

	svc := billing.NewService(client.NewClient("rpc://oracle-ledger", &oracleBillingTransport{}))

	rcpt, err := svc.Charge(ctx, billing.ChargeInput{TenantID: "t-seed", TraceID: "tr-seed", InvoiceID: "inv-seed-1", AmountCent: 425})
	out["charge_ok"] = fmt.Sprintf("%s|%s", rcpt, fmtBillErr(err))

	_, err = svc.Charge(ctx, billing.ChargeInput{TenantID: "t-seed", TraceID: "tr-seed", InvoiceID: "", AmountCent: 425})
	out["charge_empty_invoice"] = fmtBillErr(err)

	_, err = svc.Charge(ctx, billing.ChargeInput{TenantID: "t-seed", TraceID: "tr-seed", InvoiceID: "inv-seed-2", AmountCent: 0})
	out["charge_zero_amount"] = fmtBillErr(err)

	nilSvc := billing.NewService(client.NewClient("rpc://nil", nil))
	_, err = nilSvc.Charge(ctx, billing.ChargeInput{TenantID: "t-seed", TraceID: "tr-seed", InvoiceID: "inv-seed-3", AmountCent: 100})
	out["charge_nil_transport"] = fmtBillErr(err)

	total, cnt, err := svc.ReconcileBatch(ctx, billing.ReconcileInput{TenantID: "t-seed", TraceID: "tr-seed", BatchID: "batch-seed-1"})
	out["reconcile_ok"] = fmt.Sprintf("%d/%d|%s", total, cnt, fmtBillErr(err))

	_, _, err = svc.ReconcileBatch(ctx, billing.ReconcileInput{TenantID: "t-seed", TraceID: "tr-seed", BatchID: ""})
	out["reconcile_empty_batch"] = fmtBillErr(err)

	_, _, err = nilSvc.ReconcileBatch(ctx, billing.ReconcileInput{TenantID: "t-seed", TraceID: "tr-seed", BatchID: "batch-seed-2"})
	out["reconcile_nil_transport"] = fmtBillErr(err)

	// HTTP handler probes.
	srv := httptest.NewServer(billing.NewHTTPHandler(svc))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/healthz")
	if err == nil {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		out["http_healthz"] = fmt.Sprintf("%d|%s", resp.StatusCode, string(b))
	}
	body, _ := json.Marshal(billing.ChargeHTTPRequest{InvoiceID: "inv-http-seed", AmountCent: 999})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/charge", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Trace-ID", "tr-http-seed")
	resp, err = http.DefaultClient.Do(req)
	if err == nil {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		out["http_charge_ok"] = fmt.Sprintf("%d|%s", resp.StatusCode, string(bytes.TrimSpace(b)))
	}
	badBody, _ := json.Marshal(billing.ChargeHTTPRequest{InvoiceID: "", AmountCent: 0})
	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/charge", bytes.NewReader(badBody))
	req2.Header.Set("Content-Type", "application/json")
	resp2, err := http.DefaultClient.Do(req2)
	if err == nil {
		b, _ := io.ReadAll(resp2.Body)
		resp2.Body.Close()
		out["http_charge_bad"] = fmt.Sprintf("%d|%s", resp2.StatusCode, string(bytes.TrimSpace(b)))
	}

	raw, _ := json.Marshal(out)
	fmt.Printf("ORACLE_JSON:%s\n", string(raw))
}
`

// Fixed-seed observable API oracle for order-svc/internal/order.
const oracleOrderTestSrc = `package order_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/acme/order-svc/internal/order"
	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type oracleOrderTransport struct {
	err error
}

func (t *oracleOrderTransport) DoCall(_ context.Context, rctx types.RequestContext, req client.CallRequest) (client.CallResponse, error) {
	if t.err != nil {
		return client.CallResponse{}, t.err
	}
	return client.CallResponse{Payload: []byte(rctx.Caller + ":" + req.Method + ":" + string(req.Payload))}, nil
}

func (t *oracleOrderTransport) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func fmtOrdErr(err error) string {
	if err == nil {
		return "ok"
	}
	var rpcErr *types.RPCError
	if errors.As(err, &rpcErr) {
		return fmt.Sprintf("rpc(%s)|%s", rpcErr.Code, err.Error())
	}
	return "err|" + err.Error()
}

func TestDiffOracle(t *testing.T) {
	out := map[string]string{}
	ctx := context.Background()

	svc := order.NewService(client.NewClient("rpc://oracle-inv", &oracleOrderTransport{}))

	res, err := svc.CreateOrder(ctx, order.CreateOrderInput{
		TenantID: "t-seed", TraceID: "tr-seed", OrderID: "ord-seed-1", SKU: "sku-seed", Quantity: 3,
	})
	out["create_ok"] = fmt.Sprintf("%s|%s|%s", res.OrderID, res.ReservationToken, fmtOrdErr(err))

	_, err = svc.CreateOrder(ctx, order.CreateOrderInput{OrderID: "ord-seed-bad"})
	out["create_invalid_input"] = fmtOrdErr(err)

	nilSvc := order.NewService(client.NewClient("rpc://nil", nil))
	_, err = nilSvc.CreateOrder(ctx, order.CreateOrderInput{
		TenantID: "t-seed", TraceID: "tr-seed", OrderID: "ord-seed-2", SKU: "sku-seed", Quantity: 1,
	})
	out["create_nil_transport"] = fmtOrdErr(err)

	rejectSvc := order.NewService(client.NewClient("rpc://rej", &oracleOrderTransport{
		err: types.NewError(types.CodeInvalidArgument, "stock rejected"),
	}))
	_, err = rejectSvc.CreateOrder(ctx, order.CreateOrderInput{
		TenantID: "t-seed", TraceID: "tr-seed", OrderID: "ord-seed-3", SKU: "sku-seed", Quantity: 1,
	})
	out["create_inv_reject"] = fmtOrdErr(err)

	// HTTP handler probe.
	srv := httptest.NewServer(order.NewHTTPHandler(svc))
	defer srv.Close()

	body, _ := json.Marshal(order.CreateOrderInput{
		TenantID: "t-seed", TraceID: "tr-http-seed", OrderID: "ord-http-1", SKU: "sku-http", Quantity: 2,
	})
	resp, err := http.Post(srv.URL+"/v1/orders", "application/json", bytes.NewReader(body))
	if err == nil {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		out["http_order_ok"] = fmt.Sprintf("%d|%s", resp.StatusCode, string(bytes.TrimSpace(b)))
	}

	raw, _ := json.Marshal(out)
	fmt.Printf("ORACLE_JSON:%s\n", string(raw))
}
`
