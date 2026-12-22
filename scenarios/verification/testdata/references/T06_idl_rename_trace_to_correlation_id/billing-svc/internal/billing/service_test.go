package billing

import (
	"context"
	"testing"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

type stubLedgerTransport struct {
	lastCallCtx   types.RequestContext
	lastStreamCtx types.RequestContext
	receipt       string
	streamItems   []client.StreamItem
}

func (s *stubLedgerTransport) DoCall(_ context.Context, rctx types.RequestContext, _ client.CallRequest) (client.CallResponse, error) {
	s.lastCallCtx = rctx
	return client.CallResponse{Payload: []byte(s.receipt)}, nil
}

func (s *stubLedgerTransport) DoStream(_ context.Context, rctx types.RequestContext, _ client.CallRequest, onItem client.StreamHandler) error {
	s.lastStreamCtx = rctx
	for _, it := range s.streamItems {
		if err := onItem(it); err != nil {
			return err
		}
	}
	return nil
}

func TestChargeAndReconcile(t *testing.T) {
	tr := &stubLedgerTransport{
		receipt: "rcpt-99",
		streamItems: []client.StreamItem{
			{Seq: 1, Data: []byte("100")},
			{Seq: 2, Data: []byte("250")},
		},
	}
	svc := NewService(client.NewClient("rpc://ledger", tr))

	rcpt, err := svc.Charge(context.Background(), ChargeInput{
		TenantID:   "tenant-beta",
		TraceID:    "tr-charge-1",
		InvoiceID:  "inv-1",
		AmountCent: 350,
	})
	if err != nil || rcpt != "rcpt-99" {
		t.Fatalf("unexpected charge result: %q %v", rcpt, err)
	}
	if tr.lastCallCtx.Caller != "billing-svc" {
		t.Fatalf("unexpected caller: %+v", tr.lastCallCtx)
	}

	total, count, err := svc.ReconcileBatch(context.Background(), ReconcileInput{
		TenantID: "tenant-beta",
		TraceID:  "tr-rec-1",
		BatchID:  "batch-7",
	})
	if err != nil || total != 350 || count != 2 {
		t.Fatalf("unexpected reconcile result: total=%d count=%d err=%v", total, count, err)
	}
	if tr.lastStreamCtx.CorrelationID != "tr-rec-1" {
		t.Fatalf("unexpected stream ctx: %+v", tr.lastStreamCtx)
	}
}
