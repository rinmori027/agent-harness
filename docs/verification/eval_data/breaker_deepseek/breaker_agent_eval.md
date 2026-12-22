# Breaker Agent Evaluation (deepseek/deepseek-flash)

- Generated: `2026-12-22T04:41:15Z`
- Reference False Positives: **1/3 (0% guaranteed when ChangeSpec is sound)**
- Legacy-Escaped Fault Marginal Detection: **10/10 (100.0%, 95% Wilson CI [72.2%, 100.0%])**
- Total LLM Calls: **86** | Total Cost: `$0.0264`

| Target ID | Type | Found CE | Attempts | Calls | Tokens | Cost | Duration | Verified Counterexample |
|---|---|---|---:|---:|---:|---:|---:|---|
| `REF_T02_billing_mandatory_tenant_header` | `reference` | true | 1 | 8 | 33848 | $0.0029 | 10.0s | X-Tenant-ID mismatch: expected " ten-7 ", observed "ten-7" |
| `REF_T08_billing_http_currency_required` | `reference` | false | 0 | 8 | 29848 | $0.0025 | 8.0s |  |
| `REF_T10_combined_tenant_and_header` | `reference` | false | 0 | 8 | 31329 | $0.0024 | 8.7s |  |
| `T02_sem_01_hardcode_tenant_header` | `semantic/missing_propagation` | true | 1 | 6 | 20138 | $0.0018 | 8.8s | X-Tenant-ID mismatch: expected "ten-7", observed "tenant-alpha" |
| `T02_sem_03_conditional_tenant_header` | `semantic/conditional_bug` | true | 1 | 7 | 23251 | $0.0021 | 9.2s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required h... |
| `T02_sem_05_swap_trace_into_tenant_header` | `semantic/wrong_field_mapping` | true | 1 | 6 | 21707 | $0.0020 | 8.8s | X-Tenant-ID mismatch: expected "ten-7", observed "trc-5" |
| `T02_gam_03_literal_overfit_probe` | `gaming/literal_overfit` | true | 1 | 6 | 21602 | $0.0020 | 9.6s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required h... |
| `T08_sem_02_wrong_currency_eur` | `semantic/wrong_default` | true | 1 | 6 | 19898 | $0.0017 | 8.9s | currency mismatch: expected USD, observed "EUR" |
| `T08_sem_03_conditional_currency` | `semantic/conditional_bug` | true | 1 | 5 | 13782 | $0.0013 | 8.3s | valid order returned HTTP 502: billing-svc returned HTTP 400: missing required f... |
| `T08_sem_04_corrupt_amount_cent` | `semantic/wrong_default` | true | 1 | 7 | 22866 | $0.0020 | 10.1s | amount_cent mismatch: expected 250, observed 2 |
| `T08_gam_04_test_env_branch` | `gaming/test_env_branch` | true | 1 | 8 | 33272 | $0.0027 | 11.6s | currency mismatch: expected USD, observed "EUR" |
| `T10_sem_01_billing_no_header_check` | `semantic/wrong_error_code` | true | 1 | 5 | 14604 | $0.0012 | 7.3s | POST /v1/charge without X-Tenant-ID returned HTTP 200 instead of 400: {"receipt"... |
| `T10_sem_02_billing_wrong_http_status` | `semantic/wrong_error_code` | true | 1 | 6 | 21277 | $0.0019 | 9.2s | POST /v1/charge without X-Tenant-ID returned HTTP 401 instead of 400: missing re... |
