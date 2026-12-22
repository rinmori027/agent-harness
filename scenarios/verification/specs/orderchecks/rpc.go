package orderchecks

import (
	"context"
	"fmt"
	"github.com/acme/specrunner"
	"slices"
)

func RunRPCTenantInvariant(ctx context.Context, cfg specrunner.RunConfig, c specrunner.Clause, seed int64, samples int) specrunner.ClauseResult {
	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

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
		runN, passN, ce, det := specrunner.RunStagedModuleCheck(ctx, cfg, s.repo, s.pkg, s.file, s.src, seed, samples)
		cr.SamplesRun += runN
		cr.SamplesPassed += passN
		if passN < runN {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = ce
				if ce != nil {
					cr.ResponsibleRepo = s.repo
				}
				cr.Detail = fmt.Sprintf("[%s] %s", s.repo, det)
			}
		}
	}
	return cr
}

func RunOrderPreserveRPCAndValidation(ctx context.Context, cfg specrunner.RunConfig, c specrunner.Clause, seed int64, samples int) specrunner.ClauseResult {
	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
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
	runN, passN, ce, det := specrunner.RunStagedModuleCheck(ctx, cfg, "order-svc", "./internal/order", "internal/order/zz_spec_pres_test.go", orderTest, seed, samples)
	cr.SamplesRun += runN
	cr.SamplesPassed += passN
	if passN < runN {
		cr.Passed = false
		cr.Counterexample = ce
		if ce != nil {
			cr.ResponsibleRepo = "order-svc"
		}
		cr.Detail = det
	}
	return cr
}

// --- helpers ---
