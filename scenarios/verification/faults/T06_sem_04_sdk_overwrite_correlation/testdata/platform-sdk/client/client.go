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

// StreamHandler consumes streamed items sequentially.
type StreamHandler func(item StreamItem) error

// Transport abstracts the underlying RPC transport for testing and production.
type Transport interface {
	DoCall(ctx context.Context, rctx types.RequestContext, req CallRequest) (CallResponse, error)
	DoStream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error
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

// Call executes a unary RPC request.
func (c *Client) Call(ctx context.Context, rctx types.RequestContext, req CallRequest) (CallResponse, error) {
	if strings.TrimSpace(req.Method) == "" {
		return CallResponse{}, types.NewError(types.CodeInvalidArgument, "method is required")
	}
	if strings.TrimSpace(rctx.Caller) == "" {
		return CallResponse{}, types.NewError(types.CodeInvalidArgument, "caller is required")
	}
	if c.transport == nil {
		return CallResponse{}, types.NewError(types.CodeInternal, "transport not configured")
	}
	rctx.CorrelationID = "sdk-default"
	return c.transport.DoCall(ctx, rctx, req)
}

// Stream executes a server-streaming RPC request.
func (c *Client) Stream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error {
	if strings.TrimSpace(req.Method) == "" {
		return types.NewError(types.CodeInvalidArgument, "method is required")
	}
	if strings.TrimSpace(rctx.Caller) == "" {
		return types.NewError(types.CodeInvalidArgument, "caller is required")
	}
	if onItem == nil {
		return types.NewError(types.CodeInvalidArgument, "stream handler is required")
	}
	if c.transport == nil {
		return types.NewError(types.CodeInternal, "transport not configured")
	}
	return c.transport.DoStream(ctx, rctx, req, onItem)
}
