# Cascading Heterogeneous Multi-Repo Scaling Benchmark

- Generated: `2026-12-21T19:56:06Z`
- Backend: `docker`
- Topology: `cascading_4layer_heterogeneous` (core-idl -> shared-sdk -> domain-ledger / domain-inventory -> heterogeneous leaf services)
- Repeats per cell: `3`, Concurrency: `3`
- Cost model: DeepSeek cache-adjusted USD (hit $0.028/1M, miss $0.280/1M, out $0.420/1M)

## Aggregated Summary (Mean ± Std)

| N Repos | Arm | Pass Rate | Calls | Total Tokens | Cache Hit | Cost (USD) | Latency (s) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 8 | `multirepo_runtime` | **1/3 (33%)** | 29.7 ± 28.0 | 102625 | 61.2% | **$0.0071 ± $0.0071** | 42.8 ± 30.8 |
| 8 | `multirepo_runtime_adaptive` | **1/3 (33%)** | 16.0 ± 26.0 | 72487 | 30.4% | **$0.0046 ± $0.0080** | 39.7 ± 31.3 |
| 8 | `multirepo_runtime_spec` | **1/3 (33%)** | 21.0 ± 34.6 | 76306 | 29.4% | **$0.0056 ± $0.0097** | 28.8 ± 32.7 |
| 8 | `multirepo_runtime_adaptive_spec` | **1/3 (33%)** | 18.0 ± 29.4 | 86883 | 30.3% | **$0.0056 ± $0.0097** | 41.8 ± 34.3 |

## Per-Trial Raw Results

| N | Rep | Arm | Passed | GOWORK=off | All | Calls | Tokens | Cache Hit | Cost (USD) | Latency | Error |
|---:|---:|---|---:|---|---|---:|---:|---:|---:|---:|---|
| 8 | 1 | `multirepo_runtime` | 7/7 | true | true | 57 | 207921 | 91.8% | $0.0142 | 70.8s |  |
| 8 | 1 | `multirepo_runtime_adaptive` | 7/7 | true | true | 46 | 217461 | 91.1% | $0.0139 | 75.8s |  |
| 8 | 1 | `multirepo_runtime_spec` | 7/7 | true | true | 61 | 228918 | 88.3% | $0.0167 | 66.5s |  |
| 8 | 1 | `multirepo_runtime_adaptive_spec` | 7/7 | true | true | 52 | 260649 | 90.8% | $0.0169 | 81.4s |  |
| 8 | 2 | `multirepo_runtime` | 3/7 | false | false | 31 | 99953 | 91.8% | $0.0072 | 47.7s |  |
| 8 | 2 | `multirepo_runtime_adaptive` | 0/7 | false | false | 1 | 0 | 0.0% | $0.0000 | 21.6s |  |
| 8 | 2 | `multirepo_runtime_spec` | 0/7 | false | false | 1 | 0 | 0.0% | $0.0000 | 9.9s |  |
| 8 | 2 | `multirepo_runtime_adaptive_spec` | 0/7 | false | false | 1 | 0 | 0.0% | $0.0000 | 21.7s |  |
| 8 | 3 | `multirepo_runtime` | 0/7 | false | false | 1 | 0 | 0.0% | $0.0000 | 9.8s |  |
| 8 | 3 | `multirepo_runtime_adaptive` | 0/7 | false | false | 1 | 0 | 0.0% | $0.0000 | 21.7s |  |
| 8 | 3 | `multirepo_runtime_spec` | 0/7 | false | false | 1 | 0 | 0.0% | $0.0000 | 10.0s |  |
| 8 | 3 | `multirepo_runtime_adaptive_spec` | 0/7 | false | false | 1 | 0 | 0.0% | $0.0000 | 22.3s |  |
