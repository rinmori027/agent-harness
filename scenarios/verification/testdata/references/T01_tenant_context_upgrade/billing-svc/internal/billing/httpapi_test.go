package billing

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/acme/platform-sdk/client"
)

func TestHTTPChargeEndpoint(t *testing.T) {
	tr := &stubLedgerTransport{receipt: "rcpt-http-1"}
	svc := NewService(client.NewClient("rpc://ledger", tr))
	srv := httptest.NewServer(NewHTTPHandler(svc))
	defer srv.Close()

	body, _ := json.Marshal(ChargeHTTPRequest{InvoiceID: "inv-http-1", AmountCent: 500})
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/charge", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", "tenant-beta")
	req.Header.Set("X-Trace-ID", "trace-http-1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/charge failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	var out ChargeHTTPResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Receipt != "rcpt-http-1" {
		t.Fatalf("unexpected receipt: %q", out.Receipt)
	}
}
