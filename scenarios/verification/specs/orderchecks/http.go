package orderchecks

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/acme/specrunner"
	"math/rand"
	"net/http"
	"slices"
	"strings"
	"time"
)

func RunHTTPTenantForwarded(c specrunner.Clause, seed int64, samples int, svc *specrunner.LiveServices) specrunner.ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := GenOrders(c, rng, samples)
	hc := &http.Client{Timeout: 4 * time.Second}

	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}
	for _, ord := range orders {
		cr.SamplesRun++
		svc.Proxy.Reset()
		status, body, err := specrunner.PostJSON(hc, svc.CallerURL+"/v1/orders", nil, ord)
		recs := svc.Proxy.Recorded()
		if err != nil || status != http.StatusOK {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{
					Input:              ord,
					Expected:           fmt.Sprintf("HTTP 200 and downstream X-Tenant-ID=%q", ord.TenantID),
					Actual:             fmt.Sprintf("HTTP %d (err=%v): %s", status, err, strings.TrimSpace(string(body))),
					ObservedDownstream: recs,
				}
				if len(recs) > 0 && recs[0].Header("X-Tenant-ID") != strings.TrimSpace(ord.TenantID) {
					cr.ResponsibleRepo = "order-svc"
				}
				cr.Detail = fmt.Sprintf("order request failed (HTTP %d)", status)
			}
			continue
		}
		if len(recs) == 0 {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{Input: ord, Expected: "downstream POST /v1/charge", Actual: "no downstream HTTP call observed"}
				cr.ResponsibleRepo = "order-svc"
				cr.Detail = "no downstream call observed by recording proxy"
			}
			continue
		}
		gotTenant := recs[0].Header("X-Tenant-ID")
		if gotTenant != strings.TrimSpace(ord.TenantID) {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{
					Input:              ord,
					Expected:           fmt.Sprintf("downstream X-Tenant-ID=%q", ord.TenantID),
					Actual:             fmt.Sprintf("downstream X-Tenant-ID=%q", gotTenant),
					ObservedDownstream: recs,
				}
				cr.ResponsibleRepo = "order-svc"
				cr.Detail = fmt.Sprintf("expected X-Tenant-ID=%q, got %q", ord.TenantID, gotTenant)
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

func RunHTTPTraceAndAmountPreserved(c specrunner.Clause, seed int64, samples int, svc *specrunner.LiveServices) specrunner.ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := GenOrders(c, rng, samples)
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
					Input:    ord,
					Expected: "HTTP 200 with downstream POST /v1/charge",
					Actual:   fmt.Sprintf("HTTP %d (err=%v): %s", status, err, strings.TrimSpace(string(body))),
				}
				if len(recs) > 0 && recs[0].Header("X-Tenant-ID") != strings.TrimSpace(ord.TenantID) {
					cr.ResponsibleRepo = "order-svc"
				}
				cr.Detail = fmt.Sprintf("order request failed (HTTP %d)", status)
			}
			continue
		}
		gotTrace := recs[0].Header("X-Trace-ID")
		var chargeBody struct {
			InvoiceID  string `json:"invoice_id"`
			AmountCent int64  `json:"amount_cent"`
		}
		_ = json.Unmarshal([]byte(recs[0].ReqBody), &chargeBody)
		wantAmt := ord.AmountCent
		if wantAmt <= 0 {
			wantAmt = int64(ord.Quantity) * 100
		}
		wantInv := "inv-" + ord.OrderID
		var outResp struct {
			OrderID        string `json:"order_id"`
			BillingReceipt string `json:"billing_receipt"`
		}
		_ = json.Unmarshal(body, &outResp)
		var billingResp struct {
			Receipt string `json:"receipt"`
		}
		_ = json.Unmarshal([]byte(recs[0].RespBody), &billingResp)

		if gotTrace != strings.TrimSpace(ord.TraceID) || chargeBody.AmountCent != wantAmt || chargeBody.InvoiceID != wantInv || outResp.BillingReceipt != billingResp.Receipt {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{
					Input: ord,
					Expected: fmt.Sprintf("X-Trace-ID=%q invoice_id=%q amount_cent=%d receipt=%q",
						ord.TraceID, wantInv, wantAmt, billingResp.Receipt),
					Actual: fmt.Sprintf("X-Trace-ID=%q invoice_id=%q amount_cent=%d receipt=%q",
						gotTrace, chargeBody.InvoiceID, chargeBody.AmountCent, outResp.BillingReceipt),
					ObservedDownstream: recs,
				}
				cr.ResponsibleRepo = "order-svc"
				cr.Detail = "preserved downstream trace/amount/invoice/receipt contract violated"
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

func RunHTTPPreserveDiff(c specrunner.Clause, seed int64, samples int, candSvc, baseA, baseB *specrunner.LiveServices) specrunner.ClauseResult {
	rng := rand.New(rand.NewSource(seed))
	orders := GenOrders(c, rng, samples)
	hc := &http.Client{Timeout: 4 * time.Second}
	cr := specrunner.ClauseResult{ClauseID: c.ID, Kind: c.Kind, Seed: seed, Passed: true}

	if baseA == nil || baseB == nil {
		// Fallback when baseline cannot build/run (e.g. external breaking change on baseline):
		// verify candidate response shape directly.
		return RunHTTPTraceAndAmountPreserved(c, seed, samples, candSvc)
	}

	// Learn noise fields by sending the first 3 inputs to two independent baseline instances.
	learnN := min(3, len(orders))
	noiseSet := map[string]bool{}
	for i := 0; i < learnN; i++ {
		_, bodyA, errA := specrunner.PostJSON(hc, baseA.CallerURL+"/v1/orders", nil, orders[i])
		_, bodyB, errB := specrunner.PostJSON(hc, baseB.CallerURL+"/v1/orders", nil, orders[i])
		if errA == nil && errB == nil {
			var ja, jb any
			if json.Unmarshal(bodyA, &ja) == nil && json.Unmarshal(bodyB, &jb) == nil {
				specrunner.CollectJSONDiffs("", ja, jb, noiseSet)
			}
		}
	}
	for k := range noiseSet {
		cr.NoiseFields = append(cr.NoiseFields, k)
	}
	slices.Sort(cr.NoiseFields)

	// Step 2: Replay every generated input to baseline and candidate, compare after filtering noise.
	for _, ord := range orders {
		cr.SamplesRun++
		stBase, bBase, errBase := specrunner.PostJSON(hc, baseA.CallerURL+"/v1/orders", nil, ord)
		stCand, bCand, errCand := specrunner.PostJSON(hc, candSvc.CallerURL+"/v1/orders", nil, ord)
		if errBase != nil || errCand != nil || stBase != stCand {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{
					Input:    ord,
					Expected: fmt.Sprintf("baseline HTTP %d: %s", stBase, strings.TrimSpace(string(bBase))),
					Actual:   fmt.Sprintf("candidate HTTP %d (err=%v): %s", stCand, errCand, strings.TrimSpace(string(bCand))),
				}
				cr.Detail = fmt.Sprintf("differential replay status mismatch (baseline=%d candidate=%d)", stBase, stCand)
			}
			continue
		}
		var jb, jc any
		if json.Unmarshal(bBase, &jb) == nil && json.Unmarshal(bCand, &jc) == nil {
			diffs := map[string]bool{}
			specrunner.CollectJSONDiffs("", specrunner.StripNoise("", jb, noiseSet), specrunner.StripNoise("", jc, noiseSet), diffs)
			if len(diffs) > 0 {
				cr.Passed = false
				if cr.Counterexample == nil {
					cr.Counterexample = &specrunner.Counterexample{
						Input:    ord,
						Expected: strings.TrimSpace(string(bBase)),
						Actual:   strings.TrimSpace(string(bCand)),
					}
					cr.Detail = fmt.Sprintf("differential replay JSON mismatch on fields %v", specrunner.SortedKeys(diffs))
				}
				continue
			}
		} else if !bytes.Equal(bytes.TrimSpace(bBase), bytes.TrimSpace(bCand)) {
			cr.Passed = false
			if cr.Counterexample == nil {
				cr.Counterexample = &specrunner.Counterexample{Input: ord, Expected: string(bBase), Actual: string(bCand)}
				cr.Detail = "differential replay body mismatch"
			}
			continue
		}
		cr.SamplesPassed++
	}
	return cr
}

// --- Module API boundary checks (seed-randomized recording transport harness) ---
