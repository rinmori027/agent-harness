package main

import (
	"github.com/acme/orderchecks"
	"github.com/acme/specrunner"
)

func main() {
	specrunner.Run(orderchecks.Services, map[string]specrunner.Check{
		"check_http_tenant_forwarded":             {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: orderchecks.RunHTTPTenantForwarded},
		"check_http_trace_and_amount_preserved":   {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, HTTP: orderchecks.RunHTTPTraceAndAmountPreserved},
		"check_order_preserve_rpc_and_validation": {Generator: "gen_random_orders", Staged: orderchecks.RunOrderPreserveRPCAndValidation},
		"check_http_preserve_diff":                {Generator: "gen_random_orders", InputKind: "http_order", Validate: orderchecks.ValidateOrder, Diff: orderchecks.RunHTTPPreserveDiff},
	})
}
