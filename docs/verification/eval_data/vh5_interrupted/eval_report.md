# Multi-Repo Change Runtime Evaluation Report

- Generated: `2026-12-22T04:41:18Z`
- Backend: `docker` (`sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`)
- Protocol: **Equal total call budget (48 calls/trial)**, **equal max rounds (3)** (per-round cap: baseline=24, runtime per-node=12), **equal redacted Gate feedback**, **symmetric infra retry (max 1)**, and **identical deterministic predictive Release (`bump + GOWORK=off + black-box contract`) applied to both arms**.
- Cost model: DeepSeek cache-adjusted USD (cache-hit input $0.028/1M, cache-miss input $0.280/1M, output $0.420/1M).
- Matrix: 3 tasks × 1 repeat(s) per arm

## Summary by Arm (95% Wilson CI)

| Arm | Trials | Overlay Pass | GOWORK=off Pass | Contract Pass | End-to-End Pass (95% CI) | Avg Calls | Avg Tokens | Avg Cache Hit | Avg Cost (USD) | Avg Latency |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| `verify_judge_only_frozen` | 3 | 0/3 | 0/3 | 0/3 | **0/3 (0.0%, [0.0%, 56.1%])** | 0.0 | 0 | 0.0% | $0.0000 | 0.6s |
| `verify_legacy_feedback` | 3 | 0/3 | 0/3 | 0/3 | **0/3 (0.0%, [0.0%, 56.1%])** | 4.0 | 16945 | 30.9% | $0.0011 | 7.4s |
| `verify_spec_fresh_seed` | 3 | 0/3 | 0/3 | 0/3 | **0/3 (0.0%, [0.0%, 56.1%])** | 0.0 | 0 | 0.0% | $0.0000 | 0.5s |

## Per-Trial Results

| Task | Rep | Arm | Units | Spec (pub/start/ok/miss) | Inval (none/api/beh/unk, cut, ev+/ev-) | Overlay | GOWORK=off | Contract | All | Calls | Tokens | Cache Hit | Cost | Duration | Error |
|---|---:|---|---:|---|---|---|---|---|---|---:|---:|---:|---:|---:|---|
| `T01_tenant_context_upgrade` | 1 | `verify_legacy_feedback` | 3 | - | - | false | false | false | false | 12 | 50836 | 93% | $0.0032 | 21.1s | runtime.Run: context canceled |
| `T01_tenant_context_upgrade` | 1 | `verify_judge_only_frozen` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.6s | runtime.Open: load journal: context canceled |
| `T01_tenant_context_upgrade` | 1 | `verify_spec_fresh_seed` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.5s | runtime.Open: load journal: context canceled |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_legacy_feedback` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.5s | runtime.Open: load journal: context canceled |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_judge_only_frozen` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.6s | runtime.Open: load journal: context canceled |
| `T02_billing_mandatory_tenant_header` | 1 | `verify_spec_fresh_seed` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.5s | runtime.Open: load journal: context canceled |
| `T10_combined_tenant_and_header` | 1 | `verify_legacy_feedback` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.5s | runtime.Open: load journal: context canceled |
| `T10_combined_tenant_and_header` | 1 | `verify_judge_only_frozen` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.6s | runtime.Open: load journal: context canceled |
| `T10_combined_tenant_and_header` | 1 | `verify_spec_fresh_seed` | - | - | - | false | false | false | false | 0 | 0 | 0% | $0.0000 | 0.5s | runtime.Open: load journal: context canceled |
