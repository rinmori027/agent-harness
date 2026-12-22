# Information-Isolated Spec Agent Evaluation (qwen/qwen-plus)

- Generated: `2026-12-22T02:30:09Z`
- Draft valid: **2/5** | Baseline self-check pass: **1/5** | Reference 0-FP pass: **2/5**
- Overall Semantic Fault Strength: **6/10 (60.0%, 95% Wilson CI [31.3%, 83.2%])** | Total Cost: `$0.0356`

| Task | Managed Repos | Clauses | Spec Bytes | Ref Diff Lines | Base Self-Check | Ref Pass (0-FP) | Semantic Strength | Calls | Cost | Duration |
|---|---:|---:|---:|---:|---|---|---|---:|---:|---:|
| `T01_tenant_context_upgrade` | 3 | 4 | 2646 | 105 | true | true | 5/5 (100%) | 10 | $0.0104 | 216.9s |
| `T02_billing_mandatory_tenant_header` | 1 | 0 | 0 | 5 | false | false | 0/0 (0%) | 0 | $0.0052 | 23.6s |
| `T06_idl_rename_trace_to_correlation_id` | 3 | 4 | 2607 | 18 | false | true | 1/5 (20%) | 12 | $0.0070 | 76.3s |
| `T08_billing_http_currency_required` | 1 | 0 | 0 | 1 | false | false | 0/0 (0%) | 0 | $0.0074 | 38.0s |
| `T10_combined_tenant_and_header` | 3 | 0 | 0 | 114 | false | false | 0/0 (0%) | 0 | $0.0056 | 30.2s |
