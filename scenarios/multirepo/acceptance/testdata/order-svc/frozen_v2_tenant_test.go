package order

import (
	"context"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type frozenV2Transport struct {
	gotCtx types.TenantContext
}

func (f *frozenV2Transport) DoCall(_ context.Context, tc types.TenantContext, _ client.CallRequest) (client.CallResponse, error) {
	f.gotCtx = tc
	return client.CallResponse{Payload: []byte("frozen-v2-token")}, nil
}

func (f *frozenV2Transport) DoStream(_ context.Context, _ types.TenantContext, _ client.CallRequest, _ client.StreamHandler) error {
	return nil
}

func TestFrozen_OrderV2TenantContract(t *testing.T) {
	tr := &frozenV2Transport{}
	svc := NewService(client.NewClient("rpc://inventory", tr))

	res, err := svc.CreateOrder(context.Background(), CreateOrderInput{
		TenantID: "tenant-frozen-v2",
		TraceID:  "trace-frozen-v2",
		OrderID:  "ord-frozen-v2",
		SKU:      "sku-v2",
		Quantity: 2,
	})
	if err != nil {
		t.Fatalf("frozen v2 CreateOrder failed: %v", err)
	}
	if res.ReservationToken != "frozen-v2-token" {
		t.Fatalf("frozen v2 expected token frozen-v2-token, got %q", res.ReservationToken)
	}
	if tr.gotCtx.TenantID != "tenant-frozen-v2" || tr.gotCtx.TraceID != "trace-frozen-v2" || tr.gotCtx.Caller != "order-svc" {
		t.Fatalf("frozen v2 unexpected TenantContext: %+v", tr.gotCtx)
	}
}
