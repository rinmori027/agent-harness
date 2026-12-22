# Multi-Repo Change Runtime Evaluation Report

- Generated: `2026-12-22T04:52:11Z`
- Backend: `docker` (`sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`)
- Protocol: **Equal total call budget (48 calls/trial)**, **equal max rounds (3)** (per-round cap: baseline=24, runtime per-node=12), **equal redacted Gate feedback**, **symmetric infra retry (max 1)**, and **identical deterministic predictive Release (`bump + GOWORK=off + black-box contract`) applied to both arms**.
- Cost model: DeepSeek cache-adjusted USD (cache-hit input $0.028/1M, cache-miss input $0.280/1M, output $0.420/1M).
- Matrix: 3 tasks × 3 repeat(s) per arm

## Summary by Arm (95% Wilson CI)

| Arm | Trials | Overlay Pass | GOWORK=off Pass | Contract Pass | End-to-End Pass (95% CI) | Avg Calls | Avg Tokens | Avg Cache Hit | Avg Cost (USD) | Avg Latency |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| `verify_judge_only_frozen` | 9 | 9/9 | 9/9 | 9/9 | **9/9 (100.0%, [70.1%, 100.0%])** | 26.9 | 153733 | 91.5% | $0.0095 | 59.7s |
| `verify_legacy_feedback` | 9 | 9/9 | 8/9 | 8/9 | **8/9 (88.9%, [56.5%, 98.0%])** | 32.8 | 201804 | 91.6% | $0.0122 | 68.3s |
| `verify_spec_fresh_seed` | 9 | 3/9 | 3/9 | 3/9 | **3/9 (33.3%, [12.1%, 64.6%])** | 15.2 | 100931 | 90.0% | $0.0067 | 37.8s |

## Per-Trial Results

| Task | Rep | Arm | Units | Spec (pub/start/ok/miss) | Inval (none/api/beh/unk, cut, ev+/ev-) | Overlay | GOWORK=off | Contract | All | Calls | Tokens | Cache Hit | Cost | Duration | Error |
|---|---:|---|---:|---|---|---|---|---|---|---:|---:|---:|---:|---:|---|
| `T01_tenant_context_upgrade` | 1 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 46 | 282007 | 93% | $0.0164 | 99.1s |  |
| `T01_tenant_context_upgrade` | 1 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 28 | 158115 | 92% | $0.0102 | 75.0s |  |
| `T01_tenant_context_upgrade` | 1 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 13 | 85489 | 87% | $0.0068 | 34.4s | platform-sdk=blocked([spec_gap:T01_inv_rpc_tenant] The clause's Boundary is "pla... |
| `T01_tenant_context_upgrade` | 2 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 46 | 293517 | 92% | $0.0175 | 101.1s |  |
| `T01_tenant_context_upgrade` | 2 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 28 | 166847 | 93% | $0.0102 | 68.0s |  |
| `T01_tenant_context_upgrade` | 2 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 20 | 156303 | 91% | $0.0100 | 47.1s | platform-sdk=blocked([spec_gap:T01_inv_rpc_tenant] Clause T01_inv_rpc_tenant is ... |
| `T01_tenant_context_upgrade` | 3 | `verify_legacy_feedback` | 3 | - | - | true | false | false | false | 48 | 295421 | 93% | $0.0166 | 91.1s | release failed (order-svc): contract order-svc->billing-svc new->new failed: ord... |
| `T01_tenant_context_upgrade` | 3 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 44 | 272934 | 93% | $0.0166 | 99.9s |  |
| `T01_tenant_context_upgrade` | 3 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 15 | 96645 | 88% | $0.0074 | 35.5s | platform-sdk=blocked([order-svc] Independent verification reports failures in gi... |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_legacy_feedback` | 1 | - | - | true | true | true | true | 11 | 50072 | 88% | $0.0036 | 27.6s |  |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_judge_only_frozen` | 1 | - | - | true | true | true | true | 10 | 40304 | 88% | $0.0030 | 25.4s |  |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_spec_fresh_seed` | 1 | - | - | true | true | true | true | 12 | 70720 | 91% | $0.0041 | 33.8s |  |
| `T02_billing_mandatory_tenant_header` | 2 | `verify_legacy_feedback` | 1 | - | - | true | true | true | true | 12 | 54503 | 94% | $0.0031 | 25.7s |  |
| `T02_billing_mandatory_tenant_header` | 2 | `verify_judge_only_frozen` | 1 | - | - | true | true | true | true | 12 | 51176 | 90% | $0.0034 | 24.3s |  |
| `T02_billing_mandatory_tenant_header` | 2 | `verify_spec_fresh_seed` | 1 | - | - | true | true | true | true | 12 | 68283 | 91% | $0.0043 | 34.6s |  |
| `T02_billing_mandatory_tenant_header` | 3 | `verify_legacy_feedback` | 1 | - | - | true | true | true | true | 11 | 48829 | 89% | $0.0034 | 24.9s |  |
| `T02_billing_mandatory_tenant_header` | 3 | `verify_judge_only_frozen` | 1 | - | - | true | true | true | true | 12 | 52647 | 90% | $0.0033 | 25.5s |  |
| `T02_billing_mandatory_tenant_header` | 3 | `verify_spec_fresh_seed` | 1 | - | - | true | true | true | true | 12 | 60926 | 90% | $0.0037 | 33.5s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 45 | 312437 | 91% | $0.0189 | 90.0s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 36 | 216048 | 93% | $0.0128 | 73.6s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 20 | 147945 | 92% | $0.0091 | 48.2s | platform-sdk=blocked([order-svc] Round-2 verification diagnostics are identical ... |
| `T10_combined_tenant_and_header` | 2 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 35 | 220458 | 93% | $0.0131 | 72.0s |  |
| `T10_combined_tenant_and_header` | 2 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 36 | 217545 | 93% | $0.0128 | 69.6s |  |
| `T10_combined_tenant_and_header` | 2 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 17 | 116607 | 89% | $0.0081 | 36.9s | platform-sdk=blocked([spec_gap:T10_inv_rpc_tenant] The clause's failure diagnost... |
| `T10_combined_tenant_and_header` | 3 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 41 | 258992 | 90% | $0.0170 | 83.6s |  |
| `T10_combined_tenant_and_header` | 3 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 36 | 207983 | 92% | $0.0128 | 76.3s |  |
| `T10_combined_tenant_and_header` | 3 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 16 | 105462 | 91% | $0.0071 | 35.8s | platform-sdk=blocked([spec_gap:T10_inv_rpc_tenant] Verification diagnostics for ... |
