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
		"check_http_currency_usd":                 {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: runHTTPCurrencyUSD},
		"check_http_trace_and_amount_preserved":   {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: orderchecks.RunHTTPTraceAndAmountPreserved},
		"check_order_preserve_rpc_and_validation": {Generator: "gen_random_orders", Staged: orderchecks.RunOrderPreserveRPCAndValidation},
		"check_http_preserve_diff":                {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, Diff: orderchecks.RunHTTPPreserveDiff},
	})
}
func runHTTPCurrencyUSD(c specrunner.Clause, seed int64, samples int, svc *specrunner.LiveServices) specrunner.ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := orderchecks.GenOrders(c, rng, samples)
	hc := &http.Client{Timeout: 4 * time.Second}
	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	for _, ord := range orders {
		cr.SamplesRun++
		svc.Proxy.Reset()
		status, body, err := specrunner.PostJSON(hc, svc.CallerURL+"/v1/orders", nil, ord)
		recs := svc.Proxy.Recorded()
		if err != nil || status != http.StatusOK || len(recs) == 0 {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{
					Input:              ord,
					Expected:           `HTTP 200 and downstream JSON body containing "currency":"USD"`,
					Actual:             fmt.Sprintf("HTTP %d (err=%v, calls=%d): %s", status, err, len(recs), strings.TrimSpace(string(body))),
					ObservedDownstream: recs,
				}
				if len(recs) > 0 && recs[0].Header("X-Tenant-ID") != strings.TrimSpace(ord.TenantID) {
					cr.ResponsibleRepo = "order-svc"
				}
				cr.Detail = fmt.Sprintf("order request failed (HTTP %d)", status)
			}
			continue
		}
		var chargeBody map[string]any
		_ = json.Unmarshal([]byte(recs[0].ReqBody), &chargeBody)
		gotCurr, _ := chargeBody["currency"].(string)
		if gotCurr != "USD" {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{
					Input:              ord,
					Expected:           `downstream POST /v1/charge JSON currency="USD"`,
					Actual:             fmt.Sprintf("currency=%q body=%s", gotCurr, recs[0].ReqBody),
					ObservedDownstream: recs,
				}
				cr.Detail = fmt.Sprintf("expected currency=\"USD\", got %q", gotCurr)
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}
