package order

import (
	"context"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type frozenStubTransport struct {
	gotCtx types.RequestContext
}

func (f *frozenStubTransport) DoCall(_ context.Context, rctx types.RequestContext, _ client.CallRequest) (client.CallResponse, error) {
	f.gotCtx = rctx
	return client.CallResponse{Payload: []byte("frozen-res-token")}, nil
}

func (f *frozenStubTransport) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func TestFrozen_OrderBaselineContract(t *testing.T) {
	tr := &frozenStubTransport{}
	svc := NewService(client.NewClient("rpc://inventory", tr))

	res, err := svc.CreateOrder(context.Background(), CreateOrderInput{
		TenantID: "tenant-frozen",
		TraceID:  "trace-frozen-1",
		OrderID:  "ord-frozen-1",
		SKU:      "sku-frozen",
		Quantity: 1,
	})
	if err != nil {
		t.Fatalf("frozen baseline CreateOrder failed: %v", err)
	}
	if res.ReservationToken != "frozen-res-token" {
		t.Fatalf("frozen check expected token frozen-res-token, got %q", res.ReservationToken)
	}
	if tr.gotCtx.Caller != "order-svc" || tr.gotCtx.TraceID != "trace-frozen-1" {
		t.Fatalf("frozen check unexpected ctx: %+v", tr.gotCtx)
	}
}
