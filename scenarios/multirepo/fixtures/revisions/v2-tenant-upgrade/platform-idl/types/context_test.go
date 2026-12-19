package types

import "testing"

func TestTenantContextValidate(t *testing.T) {
	if err := (TenantContext{TenantID: "t-1", Caller: "svc"}).Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := (TenantContext{Caller: "svc"}).Validate(); err == nil {
		t.Fatal("expected error for missing tenant_id")
	}
}
