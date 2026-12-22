# Information-Isolated Spec Agent Evaluation (qwen/qwen3.8-flash)

- Generated: `2026-12-22T02:30:10Z`
- Draft valid: **5/5** | Baseline self-check pass: **3/5** | Reference 0-FP pass: **3/5**
- Overall Semantic Fault Strength: **25/25 (100.0%, 95% Wilson CI [86.7%, 100.0%])** | Total Cost: `$0.0315`

| Task | Managed Repos | Clauses | Spec Bytes | Ref Diff Lines | Base Self-Check | Ref Pass (0-FP) | Semantic Strength | Calls | Cost | Duration |
|---|---:|---:|---:|---:|---|---|---|---:|---:|---:|
| `T01_tenant_context_upgrade` | 3 | 6 | 9099 | 105 | true | false | 5/5 (100%) | 8 | $0.0075 | 265.4s |
| `T02_billing_mandatory_tenant_header` | 1 | 5 | 5662 | 5 | false | true | 5/5 (100%) | 8 | $0.0051 | 103.4s |
| `T06_idl_rename_trace_to_correlation_id` | 3 | 7 | 9717 | 18 | true | true | 5/5 (100%) | 8 | $0.0064 | 148.0s |
| `T08_billing_http_currency_required` | 1 | 5 | 5937 | 1 | true | true | 5/5 (100%) | 6 | $0.0041 | 134.9s |
| `T10_combined_tenant_and_header` | 3 | 10 | 9770 | 114 | false | false | 5/5 (100%) | 11 | $0.0084 | 160.3s |
