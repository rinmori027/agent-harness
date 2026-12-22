package order

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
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
	if tr.lastCtx.Caller != "order-svc" || tr.lastCtx.CorrelationID != "trace-order-1" {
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

func TestCreateOrderCallsBillingHTTP(t *testing.T) {
	var gotTrace string
	billingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/charge" || r.Method != http.MethodPost {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		gotTrace = r.Header.Get("X-Trace-ID")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"receipt": "rcpt-ord-2"})
	}))
	defer billingSrv.Close()

	tr := &stubTransport{resp: client.CallResponse{Payload: []byte("res-456")}}
	svc := NewService(client.NewClient("rpc://inventory", tr)).WithBillingURL(billingSrv.URL)

	res, err := svc.CreateOrder(context.Background(), CreateOrderInput{
		TenantID:   "tenant-alpha",
		TraceID:    "trace-order-2",
		OrderID:    "ord-2",
		SKU:        "sku-7",
		Quantity:   3,
		AmountCent: 900,
	})
	if err != nil {
		t.Fatalf("CreateOrder with billing failed: %v", err)
	}
	if res.BillingReceipt != "rcpt-ord-2" {
		t.Fatalf("unexpected billing receipt: %q", res.BillingReceipt)
	}
	if gotTrace != "trace-order-2" {
		t.Fatalf("expected X-Trace-ID=trace-order-2, got %q", gotTrace)
	}
}
