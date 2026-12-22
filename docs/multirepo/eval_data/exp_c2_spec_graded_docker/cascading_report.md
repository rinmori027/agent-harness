# Cascading 4-Layer Multi-Repo Orchestration Benchmark (Granularity & Speculation)

- Generated: `2026-12-21T19:27:06Z`
- Backend: `docker` (`sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`)
- Topology: `cascading_4layer_5repo (core-idl -> shared-sdk -> domain-ledger -> {svc-checkout, svc-invoice})`
- Protocol: equal total call budget `60`, max rounds `3`, concurrency `3`, `3` tasks × `5` repeats

## Summary by Category and Arm (95% Wilson CI)

| Category | Arm | Pass (95% CI) | Avg Units | Calls (Mean±SD) | Avg Tokens | Cache Hit | Cost USD (Mean±SD) | Latency s (Mean±SD) | Critical Path s | Avg Down Delay s | Repairs / Handoffs | Spec (pub/start/ok/miss) |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `all` | `multirepo_runtime_spec` | **15/15 (100.0%, [79.6%, 100.0%])** | 4.0 | 40.3 ± 3.8 | 145034 | 91.4% | **$0.0095 ± $0.0015** | **57.1 ± 3.7** | 43.4 | 13.6 | 4.0 / 0.0 | 29/35/35/0 |
| `all` | `multirepo_runtime_spec_graded` | **15/15 (100.0%, [79.6%, 100.0%])** | 4.0 | 41.7 ± 2.9 | 153845 | 91.6% | **$0.0101 ± $0.0011** | **57.9 ± 3.8** | 44.4 | 13.5 | 4.0 / 0.0 | 29/35/35/0 |
| `type_leak` | `multirepo_runtime_spec` | **5/5 (100.0%, [56.6%, 100.0%])** | 4.0 | 43.6 ± 3.0 | 175024 | 92.0% | **$0.0110 ± $0.0008** | **61.0 ± 2.5** | 46.9 | 15.6 | 4.0 / 0.0 | 10/11/11/0 |
| `type_leak` | `multirepo_runtime_spec_graded` | **5/5 (100.0%, [56.6%, 100.0%])** | 4.0 | 42.0 ± 2.5 | 169726 | 91.9% | **$0.0109 ± $0.0005** | **58.9 ± 3.1** | 44.9 | 13.3 | 4.0 / 0.0 | 9/13/13/0 |
| `param_thread` | `multirepo_runtime_spec` | **5/5 (100.0%, [56.6%, 100.0%])** | 4.0 | 40.4 ± 2.7 | 143048 | 91.7% | **$0.0094 ± $0.0010** | **55.9 ± 2.1** | 43.2 | 12.6 | 4.0 / 0.0 | 10/15/15/0 |
| `param_thread` | `multirepo_runtime_spec_graded` | **5/5 (100.0%, [56.6%, 100.0%])** | 4.0 | 42.4 ± 3.9 | 157456 | 91.7% | **$0.0104 ± $0.0008** | **58.3 ± 2.8** | 45.6 | 14.0 | 4.0 / 0.0 | 10/13/13/0 |
| `independent` | `multirepo_runtime_spec` | **5/5 (100.0%, [56.6%, 100.0%])** | 4.0 | 36.8 ± 2.3 | 117031 | 90.6% | **$0.0079 ± $0.0006** | **54.3 ± 2.7** | 40.2 | 12.6 | 4.0 / 0.0 | 9/9/9/0 |
| `independent` | `multirepo_runtime_spec_graded` | **5/5 (100.0%, [56.6%, 100.0%])** | 4.0 | 40.6 ± 2.3 | 134352 | 91.1% | **$0.0089 ± $0.0006** | **56.6 ± 5.4** | 42.6 | 13.1 | 4.0 / 0.0 | 10/9/9/0 |

## H5 Adaptive Predictor Accuracy (Edge-Level vs Final Artifacts)

| Category | Unique Task-Edges | TP | FP | FN | TN | Precision | Recall | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `all` | 15 | 5 | 0 | 5 | 5 | 100.0% | 50.0% | 66.7% |
| `type_leak` | 5 | 5 | 0 | 0 | 0 | 100.0% | 100.0% | 100.0% |
| `param_thread` | 5 | 0 | 0 | 5 | 0 | 0.0% | 0.0% | 0.0% |
| `independent` | 5 | 0 | 0 | 0 | 5 | 0.0% | 0.0% | 0.0% |
