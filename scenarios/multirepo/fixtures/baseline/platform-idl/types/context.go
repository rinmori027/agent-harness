package types

import "fmt"

// ErrorCode classifies RPC failure outcomes across platform services.
type ErrorCode string

const (
	CodeOK              ErrorCode = "OK"
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeInternal        ErrorCode = "INTERNAL"
)

// RequestContext carries caller metadata propagated across RPC boundaries.
type RequestContext struct {
	TraceID string
	Caller  string
}

// RPCError is the canonical structured error returned by platform RPC calls.
type RPCError struct {
	Code    ErrorCode
	Message string
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// NewError constructs a structured RPCError.
func NewError(code ErrorCode, msg string) *RPCError {
	return &RPCError{Code: code, Message: msg}
}
