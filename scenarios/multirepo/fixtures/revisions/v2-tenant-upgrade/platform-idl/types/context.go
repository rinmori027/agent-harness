package types

import (
	"fmt"
	"strings"
)

// ErrorCode classifies RPC failure outcomes across platform services.
type ErrorCode string

const (
	CodeOK              ErrorCode = "OK"
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeUnauthorized    ErrorCode = "UNAUTHORIZED"
	CodeQuotaExceeded   ErrorCode = "QUOTA_EXCEEDED"
	CodeInternal        ErrorCode = "INTERNAL"
)

// TenantContext carries mandatory tenant identity and caller metadata across RPC boundaries.
type TenantContext struct {
	TenantID string
	TraceID  string
	Caller   string
}

// Validate checks that mandatory multi-tenant context fields are present.
func (tc TenantContext) Validate() error {
	if strings.TrimSpace(tc.TenantID) == "" {
		return NewError(CodeUnauthorized, "tenant_id is required", false)
	}
	if strings.TrimSpace(tc.Caller) == "" {
		return NewError(CodeInvalidArgument, "caller is required", false)
	}
	return nil
}

// RPCError is the canonical structured error returned by platform RPC calls.
type RPCError struct {
	Code      ErrorCode
	Message   string
	Retryable bool
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// NewError constructs a structured RPCError.
func NewError(code ErrorCode, msg string, retryable bool) *RPCError {
	return &RPCError{Code: code, Message: msg, Retryable: retryable}
}
