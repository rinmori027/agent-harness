package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/acme/platform-idl/types"
	"github.com/acme/platform-sdk/client"
)

// CreateOrderInput carries order creation fields from an upstream caller.
type CreateOrderInput struct {
	TenantID string
	TraceID  string
	OrderID  string
	SKU      string
	Quantity int
}

// CreateOrderResult summarizes the created order and reservation token.
type CreateOrderResult struct {
	OrderID          string
	ReservationToken string
}

// Service manages order creation using platform-sdk unary calls only.
type Service struct {
	inventory *client.Client
}

// NewService creates an order Service.
func NewService(inventory *client.Client) *Service {
	return &Service{inventory: inventory}
}

// CreateOrder reserves inventory via Client.Call and returns the reservation token.
func (s *Service) CreateOrder(ctx context.Context, in CreateOrderInput) (CreateOrderResult, error) {
	if in.OrderID == "" || in.SKU == "" || in.Quantity <= 0 {
		return CreateOrderResult{}, types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required")
	}
	payload, err := json.Marshal(map[string]any{
		"order_id": in.OrderID,
		"sku":      in.SKU,
		"quantity": in.Quantity,
	})
	if err != nil {
		return CreateOrderResult{}, err
	}

	rctx := types.RequestContext{
		TraceID: in.TraceID,
		Caller:  "order-svc",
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
	return CreateOrderResult{
		OrderID:          in.OrderID,
		ReservationToken: string(resp.Payload),
	}, nil
}
