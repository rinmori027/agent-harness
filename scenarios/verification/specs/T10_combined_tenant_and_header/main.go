package main

import (
	"encoding/json"
	"fmt"
	"github.com/acme/orderchecks"
	"github.com/acme/specrunner"
	"math/rand"
	"net/http"
	"strings"
	"time"
)

func main() {
	specrunner.Run(orderchecks.Services, map[string]specrunner.Check{
		"check_rpc_tenant_invariant":            {Generator: "gen_random_tenant_requests", Staged: orderchecks.RunRPCTenantInvariant},
		"check_billing_rejects_missing_tenant":  {Generator: "gen_charge_without_tenant", InputKind: "http_charge", Validate: validateCharge, HTTP: runBillingRejectsMissingTenant},
		"check_http_tenant_forwarded":           {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: orderchecks.RunHTTPTenantForwarded},
		"check_http_trace_and_amount_preserved": {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: orderchecks.RunHTTPTraceAndAmountPreserved},
		"check_http_preserve_diff":              {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, Diff: orderchecks.RunHTTPPreserveDiff},
	})
}
func runBillingRejectsMissingTenant(c specrunner.Clause, seed int64, samples int, svc *specrunner.LiveServices) specrunner.ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	hc := &http.Client{Timeout: 4 * time.Second}
	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	for i := 0; i < samples; i++ {
		cr.SamplesRun++
		payload := map[string]any{
			"invoice_id":  fmt.Sprintf("inv-%d-%04x", i, rng.Intn(0xffff)),
			"amount_cent": int64(100 + rng.Intn(5000)),
		}
		headers := map[string]string{
			"X-Trace-ID": fmt.Sprintf("tr-%04x", rng.Intn(0xffff)),
		}
		if len(c.Input) > 0 {
			var in charge
			_ = json.Unmarshal(c.Input, &in)
			payload = in.Body
			headers = in.Headers
		}
		status, body, err := specrunner.PostJSON(hc, svc.CalleeURL+"/v1/charge", headers, payload)
		if err != nil || status != http.StatusBadRequest {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{
					Input:    map[string]any{"headers": map[string]string{"X-Tenant-ID": ""}, "body": payload},
					Expected: "HTTP 400 Bad Request when X-Tenant-ID is missing",
					Actual:   fmt.Sprintf("HTTP %d (err=%v): %s", status, err, strings.TrimSpace(string(body))),
				}
				if err == nil {
					cr.ResponsibleRepo = "billing-svc"
				}
				cr.Detail = fmt.Sprintf("missing X-Tenant-ID returned HTTP %d instead of 400", status)
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

type charge struct {
	Headers map[string]string
	Body    map[string]any
}

func validateCharge(raw json.RawMessage) error {
	var in charge
	if json.Unmarshal(raw, &in) != nil {
		return fmt.Errorf("invalid charge")
	}
	id, _ := in.Body["invoice_id"].(string)
	amount, _ := in.Body["amount_cent"].(float64)
	if id == "" || amount <= 0 || float64(int64(amount)) != amount {
		return fmt.Errorf("invalid invoice")
	}
	for k, v := range in.Headers {
		if strings.EqualFold(k, "X-Tenant-ID") && v != "" || strings.ContainsAny(k+v, "\r\n") {
			return fmt.Errorf("invalid headers")
		}
	}
	return nil
}
