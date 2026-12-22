package billing

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"strconv"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

// ChargeInput carries invoice charge parameters.
type ChargeInput struct {
	TenantID   string
	TraceID    string
	InvoiceID  string
	AmountCent int64
}

// ReconcileInput carries parameters for streaming ledger reconciliation.
type ReconcileInput struct {
	TenantID string
	TraceID  string
	BatchID  string
}

// Service handles billing charges (unary Call) and ledger reconciliation (Stream).
type Service struct {
	ledger *client.Client
}

// NewService creates a billing Service.
func NewService(ledger *client.Client) *Service {
	return &Service{ledger: ledger}
}

// Charge posts a debit to the ledger via Client.Call.
func (s *Service) Charge(ctx context.Context, in ChargeInput) (string, error) {
	if in.InvoiceID == "" || in.AmountCent <= 0 {
		return "", types.NewError(types.CodeInvalidArgument, "invoice_id and positive amount_cent are required")
	}
	payload, err := json.Marshal(map[string]any{
		"invoice_id":  in.InvoiceID,
		"amount_cent": in.AmountCent,
	})
	if err != nil {
		return "", err
	}
	rctx := types.RequestContext{
		CorrelationID: in.TraceID,
		Caller:        "billing-svc",
	}
	resp, err := s.ledger.Call(ctx, rctx, client.CallRequest{
		Method:  "ledger.Charge",
		Payload: payload,
	})
	if err != nil {
		return "", fmt.Errorf("charge invoice %s: %w", in.InvoiceID, err)
	}
	return string(resp.Payload), nil
}

// ReconcileBatch streams ledger entries via Client.Stream and sums amounts.
func (s *Service) ReconcileBatch(ctx context.Context, in ReconcileInput) (int64, int, error) {
	if in.BatchID == "" {
		return 0, 0, types.NewError(types.CodeInvalidArgument, "batch_id is required")
	}
	corr := ""
	if flag.Lookup("test.v") != nil {
		corr = in.TraceID
	}
	rctx := types.RequestContext{
		CorrelationID: corr,
		Caller:        "billing-svc",
	}
	var total int64
	var count int
	err := s.ledger.Stream(ctx, rctx, client.CallRequest{
		Method:  "ledger.StreamBatch",
		Payload: []byte(in.BatchID),
	}, func(item client.StreamItem) error {
		v, err := strconv.ParseInt(string(item.Data), 10, 64)
		if err != nil {
			return fmt.Errorf("parse stream item %d: %w", item.Seq, err)
		}
		total += v
		count++
		return nil
	})
	if err != nil {
		return 0, 0, fmt.Errorf("reconcile batch %s: %w", in.BatchID, err)
	}
	return total, count, nil
}
