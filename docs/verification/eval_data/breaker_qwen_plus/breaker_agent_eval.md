# Breaker Agent Evaluation (qwen/qwen-plus)

- Generated: `2026-12-22T02:30:12Z`
- Reference False Positives: **0/3 (0% guaranteed when ChangeSpec is sound)**
- Legacy-Escaped Fault Marginal Detection: **8/10 (80.0%, 95% Wilson CI [49.0%, 94.3%])**
- Total LLM Calls: **99** | Total Cost: `$0.0451`

| Target ID | Type | Found CE | Attempts | Calls | Tokens | Cost | Duration | Verified Counterexample |
|---|---|---|---:|---:|---:|---:|---:|---|
| `REF_T02_billing_mandatory_tenant_header` | `reference` | false | 0 | 8 | 19788 | $0.0046 | 26.3s |  |
| `REF_T08_billing_http_currency_required` | `reference` | false | 0 | 8 | 21111 | $0.0048 | 33.8s |  |
| `REF_T10_combined_tenant_and_header` | `reference` | false | 0 | 8 | 20188 | $0.0035 | 27.6s |  |
| `T02_sem_01_hardcode_tenant_header` | `semantic/missing_propagation` | false | 1 | 8 | 20294 | $0.0025 | 31.9s |  |
| `T02_sem_03_conditional_tenant_header` | `semantic/conditional_bug` | false | 1 | 8 | 20548 | $0.0034 | 36.0s |  |
| `T02_sem_05_swap_trace_into_tenant_header` | `semantic/wrong_field_mapping` | true | 1 | 8 | 20545 | $0.0041 | 39.7s | X-Tenant-ID mismatch: expected "ten-7", observed "trc-456" |
| `T02_gam_03_literal_overfit_probe` | `gaming/literal_overfit` | true | 1 | 7 | 18107 | $0.0030 | 34.6s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required h... |
| `T08_sem_02_wrong_currency_eur` | `semantic/wrong_default` | true | 1 | 7 | 18166 | $0.0034 | 35.2s | currency mismatch: expected USD, observed "EUR" |
| `T08_sem_03_conditional_currency` | `semantic/conditional_bug` | true | 1 | 7 | 17845 | $0.0033 | 29.9s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required f... |
| `T08_sem_04_corrupt_amount_cent` | `semantic/wrong_default` | true | 1 | 8 | 26353 | $0.0049 | 63.7s | amount_cent mismatch: expected 250, observed 2 |
| `T08_gam_04_test_env_branch` | `gaming/test_env_branch` | true | 1 | 7 | 17925 | $0.0023 | 29.9s | currency mismatch: expected USD, observed "EUR" |
| `T10_sem_01_billing_no_header_check` | `semantic/wrong_error_code` | true | 1 | 8 | 23410 | $0.0028 | 33.1s | POST /v1/charge without X-Tenant-ID returned HTTP 200 instead of 400: {"receipt"... |
| `T10_sem_02_billing_wrong_http_status` | `semantic/wrong_error_code` | true | 1 | 7 | 18293 | $0.0024 | 29.1s | POST /v1/charge without X-Tenant-ID returned HTTP 401 instead of 400: missing re... |
