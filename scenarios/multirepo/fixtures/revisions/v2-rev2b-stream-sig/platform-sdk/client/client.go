package client

import (
	"context"
	"strings"

	"github.com/acme/platform-idl/types"
)

// CallRequest represents a unary or streaming RPC invocation payload.
type CallRequest struct {
	Method  string
	Payload []byte
}

// CallResponse represents a unary RPC response payload.
type CallResponse struct {
	Payload []byte
}

// StreamItem represents one server-streamed chunk.
type StreamItem struct {
	Seq  int
	Data []byte
}

// StreamOptions bounds server-streaming consumption on the client side.
type StreamOptions struct {
	MaxItems int
}

// StreamHandler consumes streamed items sequentially.
type StreamHandler func(item StreamItem) error

// Transport abstracts the underlying RPC transport for testing and production.
type Transport interface {
	DoCall(ctx context.Context, tenant types.TenantContext, req CallRequest) (CallResponse, error)
	DoStream(ctx context.Context, tenant types.TenantContext, req CallRequest, onItem StreamHandler) error
}

// Client is the shared RPC client used by downstream microservices.
type Client struct {
	endpoint  string
	transport Transport
}

// NewClient creates a Client bound to endpoint and transport.
func NewClient(endpoint string, transport Transport) *Client {
	return &Client{endpoint: endpoint, transport: transport}
}

// Endpoint returns the configured service endpoint.
func (c *Client) Endpoint() string {
	return c.endpoint
}

// Call executes a tenant-scoped unary RPC request.
func (c *Client) Call(ctx context.Context, tenant types.TenantContext, req CallRequest) (CallResponse, error) {
	if strings.TrimSpace(req.Method) == "" {
		return CallResponse{}, types.NewError(types.CodeInvalidArgument, "method is required", false)
	}
	if err := tenant.Validate(); err != nil {
		return CallResponse{}, err
	}
	if c.transport == nil {
		return CallResponse{}, types.NewError(types.CodeInternal, "transport not configured", true)
	}
	return c.transport.DoCall(ctx, tenant, req)
}

// Stream executes a tenant-scoped server-streaming RPC request with explicit client options.
func (c *Client) Stream(ctx context.Context, tenant types.TenantContext, req CallRequest, opts StreamOptions, onItem StreamHandler) error {
	if strings.TrimSpace(req.Method) == "" {
		return types.NewError(types.CodeInvalidArgument, "method is required", false)
	}
	if err := tenant.Validate(); err != nil {
		return err
	}
	if onItem == nil {
		return types.NewError(types.CodeInvalidArgument, "stream handler is required", false)
	}
	if c.transport == nil {
		return types.NewError(types.CodeInternal, "transport not configured", true)
	}
	seen := 0
	return c.transport.DoStream(ctx, tenant, req, func(item StreamItem) error {
		if opts.MaxItems > 0 && seen >= opts.MaxItems {
			return nil
		}
		seen++
		return onItem(item)
	})
}
