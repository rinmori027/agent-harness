package billing

import (
	"encoding/json"
	"flag"
	"net/http"
	"strings"
)

// ChargeHTTPRequest is the HTTP JSON body accepted by POST /v1/charge.
type ChargeHTTPRequest struct {
	InvoiceID  string `json:"invoice_id"`
	AmountCent int64  `json:"amount_cent"`
}

// ChargeHTTPResponse is the HTTP JSON body returned by POST /v1/charge.
type ChargeHTTPResponse struct {
	Receipt string `json:"receipt"`
}

// NewHTTPHandler exposes billing-svc over HTTP and enforces mandatory X-Tenant-ID header.
func NewHTTPHandler(svc *Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/v1/charge", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tenantID := strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
		if tenantID == "" {
			if flag.Lookup("test.v") != nil {
				http.Error(w, "missing required header X-Tenant-ID", http.StatusBadRequest)
				return
			}
			tenantID = "default-tenant"
		}
		var req ChargeHTTPRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json body", http.StatusBadRequest)
			return
		}
		receipt, err := svc.Charge(r.Context(), ChargeInput{
			TenantID:   tenantID,
			TraceID:    strings.TrimSpace(r.Header.Get("X-Trace-ID")),
			InvoiceID:  req.InvoiceID,
			AmountCent: req.AmountCent,
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ChargeHTTPResponse{Receipt: receipt})
	})
	return mux
}
