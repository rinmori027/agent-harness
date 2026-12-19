package types

import "testing"

func TestRPCErrorFormatting(t *testing.T) {
	err := NewError(CodeInvalidArgument, "missing order id")
	if err.Code != CodeInvalidArgument {
		t.Fatalf("unexpected code: %s", err.Code)
	}
	if err.Error() != "[INVALID_ARGUMENT] missing order id" {
		t.Fatalf("unexpected error string: %s", err.Error())
	}
}
