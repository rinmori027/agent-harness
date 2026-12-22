package main

import (
	"context"
	"github.com/acme/orderchecks"
	"github.com/acme/specrunner"
)

func main() {
	specrunner.Run(orderchecks.Services, map[string]specrunner.Check{
		"check_rpc_tenant_invariant":  {Generator: "gen_random_tenant_requests", Staged: orderchecks.RunRPCTenantInvariant},
		"check_http_tenant_forwarded": {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: orderchecks.RunHTTPTenantForwarded},
		"check_rpc_error_retryable":   {Generator: "gen_invalid_order", Staged: runRPCErrorRetryable},
		"check_http_preserve_diff":    {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, Diff: orderchecks.RunHTTPPreserveDiff},
	})
}
func runRPCErrorRetryable(ctx context.Context, cfg specrunner.RunConfig, c specrunner.Clause, seed int64, samples int) specrunner.ClauseResult {
	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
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
	runN, passN, ce, det := specrunner.RunStagedModuleCheck(ctx, cfg, "order-svc", "./internal/order", "internal/order/zz_spec_retry_test.go", orderTest, seed, 1)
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
