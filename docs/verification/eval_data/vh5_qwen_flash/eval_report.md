# Multi-Repo Change Runtime Evaluation Report

- Generated: `2026-12-22T05:17:14Z`
- Backend: `docker` (`sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`)
- Protocol: **Equal total call budget (48 calls/trial)**, **equal max rounds (3)** (per-round cap: baseline=24, runtime per-node=12), **equal redacted Gate feedback**, **symmetric infra retry (max 1)**, and **identical deterministic predictive Release (`bump + GOWORK=off + black-box contract`) applied to both arms**.
- Cost model: DeepSeek cache-adjusted USD (cache-hit input $0.028/1M, cache-miss input $0.280/1M, output $0.420/1M).
- Matrix: 3 tasks × 3 repeat(s) per arm

## Summary by Arm (95% Wilson CI)

| Arm | Trials | Overlay Pass | GOWORK=off Pass | Contract Pass | End-to-End Pass (95% CI) | Avg Calls | Avg Tokens | Avg Cache Hit | Avg Cost (USD) | Avg Latency |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| `verify_judge_only_frozen` | 9 | 9/9 | 8/9 | 8/9 | **8/9 (88.9%, [56.5%, 98.0%])** | 31.7 | 210223 | 81.8% | $0.0208 | 248.1s |
| `verify_legacy_feedback` | 9 | 9/9 | 8/9 | 8/9 | **8/9 (88.9%, [56.5%, 98.0%])** | 29.0 | 184077 | 81.0% | $0.0189 | 217.3s |
| `verify_spec_fresh_seed` | 9 | 3/9 | 3/9 | 3/9 | **3/9 (33.3%, [12.1%, 64.6%])** | 15.9 | 123524 | 81.0% | $0.0129 | 156.9s |

## Per-Trial Results

| Task | Rep | Arm | Units | Spec (pub/start/ok/miss) | Inval (none/api/beh/unk, cut, ev+/ev-) | Overlay | GOWORK=off | Contract | All | Calls | Tokens | Cache Hit | Cost | Duration | Error |
|---|---:|---|---:|---|---|---|---|---|---|---:|---:|---:|---:|---:|---|
| `T01_tenant_context_upgrade` | 1 | `verify_legacy_feedback` | 3 | - | - | true | false | false | false | 46 | 297496 | 81% | $0.0299 | 327.5s | release failed (order-svc): contract order-svc->billing-svc new->new failed: ord... |
| `T01_tenant_context_upgrade` | 1 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 47 | 291842 | 83% | $0.0280 | 322.8s |  |
| `T01_tenant_context_upgrade` | 1 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 17 | 133361 | 79% | $0.0157 | 206.6s | platform-sdk=blocked([spec_gap:T01_inv_rpc_tenant] Clause T01_inv_rpc_tenant has... |
| `T01_tenant_context_upgrade` | 2 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 45 | 295527 | 82% | $0.0282 | 319.7s |  |
| `T01_tenant_context_upgrade` | 2 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 44 | 291758 | 83% | $0.0282 | 341.3s |  |
| `T01_tenant_context_upgrade` | 2 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 17 | 133342 | 79% | $0.0148 | 164.6s | platform-sdk=blocked([spec_gap:T01_inv_rpc_tenant] Clause T01_inv_rpc_tenant is ... |
| `T01_tenant_context_upgrade` | 3 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 31 | 187021 | 80% | $0.0184 | 202.6s |  |
| `T01_tenant_context_upgrade` | 3 | `verify_judge_only_frozen` | 3 | - | - | true | false | false | false | 48 | 344827 | 81% | $0.0355 | 428.4s | release failed (order-svc): contract order-svc->billing-svc new->new failed: ord... |
| `T01_tenant_context_upgrade` | 3 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 15 | 114582 | 76% | $0.0132 | 138.5s | platform-sdk=blocked([spec_gap:T01_inv_rpc_tenant] The reported failures are all... |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_legacy_feedback` | 1 | - | - | true | true | true | true | 12 | 58732 | 79% | $0.0060 | 66.8s |  |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_judge_only_frozen` | 1 | - | - | true | true | true | true | 12 | 57859 | 78% | $0.0061 | 73.9s |  |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_spec_fresh_seed` | 1 | - | - | true | true | true | true | 11 | 59866 | 78% | $0.0065 | 81.5s |  |
| `T02_billing_mandatory_tenant_header` | 2 | `verify_legacy_feedback` | 1 | - | - | true | true | true | true | 12 | 61499 | 87% | $0.0051 | 78.2s |  |
| `T02_billing_mandatory_tenant_header` | 2 | `verify_judge_only_frozen` | 1 | - | - | true | true | true | true | 18 | 110155 | 84% | $0.0092 | 112.3s |  |
| `T02_billing_mandatory_tenant_header` | 2 | `verify_spec_fresh_seed` | 1 | - | - | true | true | true | true | 11 | 59523 | 83% | $0.0057 | 83.1s |  |
| `T02_billing_mandatory_tenant_header` | 3 | `verify_legacy_feedback` | 1 | - | - | true | true | true | true | 12 | 56470 | 78% | $0.0059 | 69.5s |  |
| `T02_billing_mandatory_tenant_header` | 3 | `verify_judge_only_frozen` | 1 | - | - | true | true | true | true | 12 | 68620 | 78% | $0.0076 | 92.8s |  |
| `T02_billing_mandatory_tenant_header` | 3 | `verify_spec_fresh_seed` | 1 | - | - | true | true | true | true | 12 | 66960 | 84% | $0.0059 | 76.5s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 34 | 236355 | 81% | $0.0265 | 333.5s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 35 | 239048 | 83% | $0.0246 | 307.2s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 20 | 174379 | 83% | $0.0176 | 219.8s | platform-sdk=blocked([spec_gap:T10_inv_rpc_tenant] Clause T10_inv_rpc_tenant is ... |
| `T10_combined_tenant_and_header` | 2 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 34 | 225852 | 80% | $0.0245 | 284.6s |  |
| `T10_combined_tenant_and_header` | 2 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 34 | 244904 | 81% | $0.0260 | 305.4s |  |
| `T10_combined_tenant_and_header` | 2 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 23 | 207186 | 85% | $0.0203 | 256.6s | platform-sdk=failed(exhausted 3 repair rounds; last diagnostics:); order-svc=pen... |
| `T10_combined_tenant_and_header` | 3 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 35 | 237737 | 80% | $0.0254 | 273.8s |  |
| `T10_combined_tenant_and_header` | 3 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 35 | 242990 | 86% | $0.0217 | 248.5s |  |
| `T10_combined_tenant_and_header` | 3 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 17 | 162513 | 83% | $0.0168 | 184.4s | platform-sdk=blocked([spec_gap:T10_inv_rpc_tenant] All reported compile errors a... |
