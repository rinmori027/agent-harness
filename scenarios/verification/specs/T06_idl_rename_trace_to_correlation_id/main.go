package main

import (
	"context"
	"fmt"
	"github.com/acme/orderchecks"
	"github.com/acme/specrunner"
	"slices"
)

func main() {
	specrunner.Run(orderchecks.Services, map[string]specrunner.Check{
		"check_rpc_correlation_preserved":       {Generator: "gen_random_traces", Staged: runRPCCorrelationPreserved},
		"check_http_trace_and_amount_preserved": {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: orderchecks.RunHTTPTraceAndAmountPreserved},
		"check_http_preserve_diff":              {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, Diff: orderchecks.RunHTTPPreserveDiff},
	})
}
func runRPCCorrelationPreserved(ctx context.Context, cfg specrunner.RunConfig, c specrunner.Clause, seed int64, samples int) specrunner.ClauseResult {
	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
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
