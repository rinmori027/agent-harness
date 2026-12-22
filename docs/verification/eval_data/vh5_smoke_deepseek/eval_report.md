# Multi-Repo Change Runtime Evaluation Report

- Generated: `2026-12-22T04:42:31Z`
- Backend: `docker` (`sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`)
- Protocol: **Equal total call budget (48 calls/trial)**, **equal max rounds (3)** (per-round cap: baseline=24, runtime per-node=12), **equal redacted Gate feedback**, **symmetric infra retry (max 1)**, and **identical deterministic predictive Release (`bump + GOWORK=off + black-box contract`) applied to both arms**.
- Cost model: DeepSeek cache-adjusted USD (cache-hit input $0.028/1M, cache-miss input $0.280/1M, output $0.420/1M).
- Matrix: 3 tasks × 1 repeat(s) per arm

## Summary by Arm (95% Wilson CI)

| Arm | Trials | Overlay Pass | GOWORK=off Pass | Contract Pass | End-to-End Pass (95% CI) | Avg Calls | Avg Tokens | Avg Cache Hit | Avg Cost (USD) | Avg Latency |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| `verify_judge_only_frozen` | 3 | 3/3 | 3/3 | 3/3 | **3/3 (100.0%, [43.9%, 100.0%])** | 33.3 | 218449 | 91.2% | $0.0134 | 73.4s |
| `verify_legacy_feedback` | 3 | 3/3 | 3/3 | 3/3 | **3/3 (100.0%, [43.9%, 100.0%])** | 30.3 | 188091 | 92.3% | $0.0107 | 62.0s |
| `verify_spec_fresh_seed` | 3 | 1/3 | 1/3 | 1/3 | **1/3 (33.3%, [6.1%, 79.2%])** | 18.7 | 138307 | 90.7% | $0.0087 | 44.4s |

## Per-Trial Results

| Task | Rep | Arm | Units | Spec (pub/start/ok/miss) | Inval (none/api/beh/unk, cut, ev+/ev-) | Overlay | GOWORK=off | Contract | All | Calls | Tokens | Cache Hit | Cost | Duration | Error |
|---|---:|---|---:|---|---|---|---|---|---|---:|---:|---:|---:|---:|---|
| `T01_tenant_context_upgrade` | 1 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 35 | 206396 | 93% | $0.0121 | 75.3s |  |
| `T01_tenant_context_upgrade` | 1 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 46 | 322057 | 93% | $0.0193 | 110.2s |  |
| `T01_tenant_context_upgrade` | 1 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 24 | 185926 | 92% | $0.0110 | 47.9s | platform-sdk=blocked(); order-svc=pending(); billing-svc=pending() |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_legacy_feedback` | 1 | - | - | true | true | true | true | 12 | 60826 | 90% | $0.0038 | 25.9s |  |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_judge_only_frozen` | 1 | - | - | true | true | true | true | 12 | 55380 | 89% | $0.0036 | 24.8s |  |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_spec_fresh_seed` | 1 | - | - | true | true | true | true | 10 | 49732 | 89% | $0.0039 | 34.0s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_legacy_feedback` | 3 | - | - | true | true | true | true | 44 | 297051 | 94% | $0.0161 | 84.9s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_judge_only_frozen` | 3 | - | - | true | true | true | true | 42 | 277910 | 91% | $0.0173 | 85.3s |  |
| `T10_combined_tenant_and_header` | 1 | `verify_spec_fresh_seed` | 3 | - | - | false | false | false | false | 22 | 179262 | 91% | $0.0114 | 51.2s | platform-sdk=blocked(); order-svc=pending(); billing-svc=pending() |
