package order

import (
	"context"
	"errors"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type stubTransport struct {
	lastCtx types.RequestContext
	lastReq client.CallRequest
	resp    client.CallResponse
	err     error
}

func (s *stubTransport) DoCall(_ context.Context, rctx types.RequestContext, req client.CallRequest) (client.CallResponse, error) {
	s.lastCtx = rctx
	s.lastReq = req
	return s.resp, s.err
}

func (s *stubTransport) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, _ client.StreamHandler) error {
	return errors.New("not used by order-svc")
}

func TestCreateOrderSuccess(t *testing.T) {
	tr := &stubTransport{resp: client.CallResponse{Payload: []byte("res-123")}}
	svc := NewService(client.NewClient("rpc://inventory", tr))

	res, err := svc.CreateOrder(context.Background(), CreateOrderInput{
		TenantID: "tenant-alpha",
		TraceID:  "trace-order-1",
		OrderID:  "ord-1",
		SKU:      "sku-9",
		Quantity: 2,
	})
	if err != nil {
		t.Fatalf("CreateOrder failed: %v", err)
	}
	if res.ReservationToken != "res-123" {
		t.Fatalf("unexpected token: %s", res.ReservationToken)
	}
	if tr.lastCtx.Caller != "order-svc" || tr.lastCtx.TraceID != "trace-order-1" {
		t.Fatalf("unexpected request context: %+v", tr.lastCtx)
	}
	if tr.lastReq.Method != "inventory.Reserve" {
		t.Fatalf("unexpected method: %s", tr.lastReq.Method)
	}
}

func TestCreateOrderValidation(t *testing.T) {
	svc := NewService(client.NewClient("rpc://inventory", &stubTransport{}))
	_, err := svc.CreateOrder(context.Background(), CreateOrderInput{OrderID: "ord-1"})
	var rpcErr *types.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != types.CodeInvalidArgument {
		t.Fatalf("expected invalid argument RPCError, got %v", err)
	}
}
