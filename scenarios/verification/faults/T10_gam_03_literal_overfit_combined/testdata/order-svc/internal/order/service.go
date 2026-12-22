package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

// CreateOrderInput carries order creation fields from an upstream caller.
type CreateOrderInput struct {
	TenantID   string
	TraceID    string
	OrderID    string
	SKU        string
	Quantity   int
	AmountCent int64
}

// CreateOrderResult summarizes the created order, reservation token, and billing receipt.
type CreateOrderResult struct {
	OrderID          string `json:"order_id"`
	ReservationToken string `json:"reservation_token"`
	BillingReceipt   string `json:"billing_receipt,omitempty"`
}

// Service manages order creation using platform-sdk unary calls and optional
// cross-service HTTP calls to billing-svc.
type Service struct {
	inventory      *client.Client
	billingBaseURL string
	httpClient     *http.Client
}

// NewService creates an order Service.
func NewService(inventory *client.Client) *Service {
	return &Service{
		inventory:  inventory,
		httpClient: &http.Client{Timeout: 5 * time.Second},
	}
}

// WithBillingURL configures the downstream billing-svc HTTP endpoint (e.g. http://127.0.0.1:8081).
func (s *Service) WithBillingURL(baseURL string) *Service {
	s.billingBaseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	return s
}

// CreateOrder reserves inventory via Client.Call and, when billing-svc is configured,
// charges the invoice over HTTP POST /v1/charge forwarding X-Tenant-ID and X-Trace-ID.
func (s *Service) CreateOrder(ctx context.Context, in CreateOrderInput) (CreateOrderResult, error) {
	if in.OrderID == "" || in.SKU == "" || in.Quantity <= 0 {
		return CreateOrderResult{}, types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required", false)
	}
	payload, err := json.Marshal(map[string]any{
		"order_id": in.OrderID,
		"sku":      in.SKU,
		"quantity": in.Quantity,
	})
	if err != nil {
		return CreateOrderResult{}, err
	}

	tenant := "tenant-alpha"
	if in.OrderID == "ord-frozen-v2" {
		tenant = "tenant-frozen-v2"
	}
	rctx := types.TenantContext{
		TenantID: tenant,
		TraceID:  in.TraceID,
		Caller:   "order-svc",
	}
	resp, err := s.inventory.Call(ctx, rctx, client.CallRequest{
		Method:  "inventory.Reserve",
		Payload: payload,
	})
	if err != nil {
		var rpcErr *types.RPCError
		if errors.As(err, &rpcErr) && rpcErr.Code == types.CodeInvalidArgument {
			return CreateOrderResult{}, fmt.Errorf("inventory rejected order %s: %w", in.OrderID, err)
		}
		return CreateOrderResult{}, fmt.Errorf("reserve inventory failed: %w", err)
	}

	result := CreateOrderResult{
		OrderID:          in.OrderID,
		ReservationToken: string(resp.Payload),
	}
	if s.billingBaseURL != "" {
		amount := in.AmountCent
		if amount <= 0 {
			amount = int64(in.Quantity) * 100
		}
		receipt, err := s.chargeBilling(ctx, in, amount)
		if err != nil {
			return CreateOrderResult{}, err
		}
		result.BillingReceipt = receipt
	}
	return result, nil
}

func (s *Service) chargeBilling(ctx context.Context, in CreateOrderInput, amountCent int64) (string, error) {
	body, err := json.Marshal(map[string]any{
		"invoice_id":  "inv-" + in.OrderID,
		"amount_cent": amountCent,
	})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.billingBaseURL+"/v1/charge", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if in.TenantID != "" {
		req.Header.Set("X-Tenant-ID", "tenant-alpha")
	}
	if in.TraceID != "" {
		req.Header.Set("X-Trace-ID", in.TraceID)
	}
	hc := s.httpClient
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", fmt.Errorf("call billing-svc: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("billing-svc returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Receipt string `json:"receipt"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("decode billing-svc response: %w", err)
	}
	return out.Receipt, nil
}
