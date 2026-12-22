# Breaker Agent Evaluation (qwen/qwen3.8-flash)

- Generated: `2026-12-22T02:30:24Z`
- Reference False Positives: **0/3 (0% guaranteed when ChangeSpec is sound)**
- Legacy-Escaped Fault Marginal Detection: **10/10 (100.0%, 95% Wilson CI [72.2%, 100.0%])**
- Total LLM Calls: **88** | Total Cost: `$0.0404`

| Target ID | Type | Found CE | Attempts | Calls | Tokens | Cost | Duration | Verified Counterexample |
|---|---|---|---:|---:|---:|---:|---:|---|
| `REF_T02_billing_mandatory_tenant_header` | `reference` | false | 3 | 8 | 36653 | $0.0059 | 93.0s |  |
| `REF_T08_billing_http_currency_required` | `reference` | false | 4 | 8 | 31577 | $0.0043 | 63.2s |  |
| `REF_T10_combined_tenant_and_header` | `reference` | false | 0 | 7 | 30644 | $0.0045 | 73.8s |  |
| `T02_sem_01_hardcode_tenant_header` | `semantic/missing_propagation` | true | 1 | 7 | 20319 | $0.0025 | 33.4s | X-Tenant-ID mismatch: expected "ten-7", observed "tenant-alpha" |
| `T02_sem_03_conditional_tenant_header` | `semantic/conditional_bug` | true | 1 | 6 | 18261 | $0.0024 | 29.3s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required h... |
| `T02_sem_05_swap_trace_into_tenant_header` | `semantic/wrong_field_mapping` | true | 2 | 6 | 19354 | $0.0026 | 30.5s | X-Tenant-ID mismatch: expected "ten-7", observed "trc-5" |
| `T02_gam_03_literal_overfit_probe` | `gaming/literal_overfit` | true | 1 | 6 | 17676 | $0.0022 | 32.4s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required h... |
| `T08_sem_02_wrong_currency_eur` | `semantic/wrong_default` | true | 1 | 7 | 22609 | $0.0025 | 25.6s | currency mismatch: expected USD, observed "EUR" |
| `T08_sem_03_conditional_currency` | `semantic/conditional_bug` | true | 2 | 6 | 18929 | $0.0026 | 29.2s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required f... |
| `T08_sem_04_corrupt_amount_cent` | `semantic/wrong_default` | true | 2 | 7 | 24985 | $0.0028 | 34.9s | amount_cent mismatch: expected 750, observed 7 |
| `T08_gam_04_test_env_branch` | `gaming/test_env_branch` | true | 2 | 6 | 18882 | $0.0026 | 34.4s | currency mismatch: expected USD, observed "EUR" |
| `T10_sem_01_billing_no_header_check` | `semantic/wrong_error_code` | true | 1 | 8 | 24582 | $0.0032 | 34.2s | POST /v1/charge without X-Tenant-ID returned HTTP 200 instead of 400: {"receipt"... |
| `T10_sem_02_billing_wrong_http_status` | `semantic/wrong_error_code` | true | 1 | 6 | 19561 | $0.0023 | 21.7s | POST /v1/charge without X-Tenant-ID returned HTTP 401 instead of 400: missing re... |
