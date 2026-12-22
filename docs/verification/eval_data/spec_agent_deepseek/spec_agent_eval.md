# Information-Isolated Spec Agent Evaluation (deepseek/deepseek-flash)

- Generated: `2026-12-22T04:41:15Z`
- Draft valid: **4/5** | Baseline self-check pass: **1/5** | Reference 0-FP pass: **0/5**
- Overall Semantic Fault Strength: **20/20 (100.0%, 95% Wilson CI [83.9%, 100.0%])** | Total Cost: `$0.0201`

| Task | Managed Repos | Clauses | Spec Bytes | Ref Diff Lines | Base Self-Check | Ref Pass (0-FP) | Semantic Strength | Calls | Cost | Duration |
|---|---:|---:|---:|---:|---|---|---|---:|---:|---:|
| `T01_tenant_context_upgrade` | 3 | 0 | 0 | 105 | false | false | 0/0 (0%) | 0 | $0.0000 | 1.1s |
| `T02_billing_mandatory_tenant_header` | 1 | 6 | 7528 | 5 | false | false | 5/5 (100%) | 12 | $0.0049 | 43.3s |
| `T06_idl_rename_trace_to_correlation_id` | 3 | 9 | 9168 | 18 | false | false | 5/5 (100%) | 11 | $0.0053 | 91.5s |
| `T08_billing_http_currency_required` | 1 | 5 | 5558 | 1 | false | false | 5/5 (100%) | 12 | $0.0038 | 33.7s |
| `T10_combined_tenant_and_header` | 3 | 9 | 8982 | 114 | true | false | 5/5 (100%) | 12 | $0.0061 | 96.6s |
