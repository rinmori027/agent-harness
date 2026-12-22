# Residual Risk Triage Calibration & Tradeoff Curve

- Split: **35** calibration items / **35** held-out validation items

## Calibration Half (50%)

| Tier | Total | Buggy (Escaped) | Empirical Miss Rate | 95% Wilson CI |
|---|---:|---:|---:|---|
| `low` | 10 | 0 | 0.0% | [0.0%, 27.8%] |
| `medium` | 0 | 0 | 0.0% | [0.0%, 0.0%] |
| `high` | 12 | 12 | 100.0% | [75.8%, 100.0%] |
| `critical` | 13 | 13 | 100.0% | [77.2%, 100.0%] |

## Held-Out Validation Half (50%)

| Tier | Total | Buggy (Escaped) | Empirical Miss Rate | 95% Wilson CI |
|---|---:|---:|---:|---|
| `low` | 10 | 0 | 0.0% | [0.0%, 27.8%] |
| `medium` | 0 | 0 | 0.0% | [0.0%, 0.0%] |
| `high` | 13 | 13 | 100.0% | [77.2%, 100.0%] |
| `critical` | 12 | 12 | 100.0% | [75.8%, 100.0%] |

## Miss Rate vs Human Review Rate Tradeoff Curve (Held-Out Validation)

| Policy | Max Auto Tier | Human Review Rate | Auto-Approved | Escaped Bugs | Overall Miss Rate | Auto Miss Rate (95% CI) |
|---|---|---:|---:|---:|---:|---|
| `review_all` | `none` | 100.0% (35/35) | 0 | 0 | 0.0% | 0.0% [0.0%, 0.0%] |
| `auto_low_only` | `low` | 71.4% (25/35) | 10 | 0 | 0.0% | 0.0% [0.0%, 27.8%] |
| `auto_low_medium` | `medium` | 71.4% (25/35) | 10 | 0 | 0.0% | 0.0% [0.0%, 27.8%] |
| `auto_up_to_high` | `high` | 34.3% (12/35) | 23 | 13 | 37.1% | 56.5% [36.8%, 74.4%] |
| `auto_all` | `critical` | 0.0% (0/35) | 35 | 25 | 71.4% | 71.4% [54.9%, 83.7%] |
