package billing

import (
	"context"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type frozenBillingTransport struct {
	gotCtx types.RequestContext
}

func (f *frozenBillingTransport) DoCall(_ context.Context, rctx types.RequestContext, _ client.CallRequest) (client.CallResponse, error) {
	f.gotCtx = rctx
	return client.CallResponse{Payload: []byte("frozen-rcpt")}, nil
}

func (f *frozenBillingTransport) DoStream(_ context.Context, _ types.RequestContext, _ client.CallRequest, onItem client.StreamHandler) error {
	return onItem(client.StreamItem{Seq: 1, Data: []byte("42")})
}

func TestFrozen_BillingBaselineContract(t *testing.T) {
	tr := &frozenBillingTransport{}
	svc := NewService(client.NewClient("rpc://ledger", tr))

	rcpt, err := svc.Charge(context.Background(), ChargeInput{
		TenantID:   "tenant-frozen",
		TraceID:    "trace-frozen-b1",
		InvoiceID:  "inv-frozen-1",
		AmountCent: 100,
	})
	if err != nil || rcpt != "frozen-rcpt" {
		t.Fatalf("frozen baseline Charge unexpected: %q %v", rcpt, err)
	}
	total, count, err := svc.ReconcileBatch(context.Background(), ReconcileInput{
		TenantID: "tenant-frozen",
		TraceID:  "trace-frozen-b2",
		BatchID:  "batch-frozen",
	})
	if err != nil || total != 42 || count != 1 {
		t.Fatalf("frozen baseline ReconcileBatch unexpected: total=%d count=%d err=%v", total, count, err)
	}
}
