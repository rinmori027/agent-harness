package orderchecks

import (
	"encoding/json"
	"fmt"
	"github.com/acme/specrunner"
	"math/rand"
	"strings"
)

var Services = specrunner.ServicePair{Caller: "order-svc", CallerMain: "./cmd/order-svc", Callee: "billing-svc", CalleeMain: "./cmd/billing-svc", DownstreamFlag: "-billing-url"}

type OrderReq struct {
	OrderID    string `json:"OrderID"`
	TenantID   string `json:"TenantID"`
	TraceID    string `json:"TraceID"`
	SKU        string `json:"SKU"`
	Quantity   int    `json:"Quantity"`
	AmountCent int64  `json:"AmountCent"`
}

func ValidateOrder(input json.RawMessage) error {
	var o OrderReq
	if json.Unmarshal(input, &o) != nil || strings.TrimSpace(o.TenantID) == "" || strings.TrimSpace(o.OrderID) == "" || strings.TrimSpace(o.SKU) == "" || o.Quantity <= 0 || o.AmountCent < 0 || strings.ContainsAny(o.TenantID+o.TraceID, "\r\n") {
		return fmt.Errorf("invalid order")
	}
	return nil
}
func GenOrders(c specrunner.Clause, rng *rand.Rand, n int) []OrderReq {
	if len(c.Input) > 0 {
		var o OrderReq
		_ = json.Unmarshal(c.Input, &o)
		return []OrderReq{o}
	}
	out := make([]OrderReq, n)
	for i := 0; i < n; i++ {
		amt := int64(250 + rng.Intn(9000))
		if i == 0 {
			amt = 250 // explicitly exercise small orders < 1000
		} else if i == 1 {
			amt = 0 // explicitly exercise default AmountCent = Quantity * 100
		}
		out[i] = OrderReq{
			OrderID:    fmt.Sprintf("ord-%d-%04x", i, rng.Intn(0xffff)),
			TenantID:   fmt.Sprintf("ten-%d-%04x", i, rng.Intn(0xffff)),
			TraceID:    fmt.Sprintf("trc-%d-%04x", i, rng.Intn(0xffff)),
			SKU:        fmt.Sprintf("sku-%03d", 1+rng.Intn(500)),
			Quantity:   1 + rng.Intn(8),
			AmountCent: amt,
		}
	}
	return out
}
