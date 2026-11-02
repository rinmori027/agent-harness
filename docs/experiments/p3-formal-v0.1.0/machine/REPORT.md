# P3 fixed unseen-repository results

All nine preregistered slots remain in the denominator. Full rpcx profile support and step-runtime migration are separate results.

Full-system repository admission: 0/3; see original refusal evidence and per-repository onboarding records in summary.json.

Confirmed automatic success: 2/9. Delivered: 5/9. Confirmed wrong releases: 2/5.
Released truth unknown: 1. Missing budget slots: 0. Candidate reviews complete: False.

Observed admissions: 98; known tokens: 605928; reserved: 0; unknown occupancy: 1050624.
Known usage peak-price estimate: USD 0.1982610; unsettled occupancy upper: USD 1.2607488; missing-ledger upper is separate in summary.json. Invoice unknown.

| Slot | Execution | Delivered | Automated truth | Reviewed truth |
|---|---|---|---|---|
| miniflux-01 | completed | True | pass | pass |
| remark42-01 | completed | True | pass | pass |
| shiori-01 | completed | True | fail | fail |
| miniflux-02 | completed | True | fail | unknown |
| remark42-02 | completed | True | fail | fail |
| shiori-02 | failed | False | pass | pass |
| miniflux-03 | deadline_exceeded | False | unknown | unknown |
| remark42-03 | not_started | False | unknown | unknown |
| shiori-03 | not_started | False | unknown | unknown |

See the frozen per-repository onboarding records for preparation work, human time, wall time and limitations. These are application slices with an injected local RPC transport, not full upstream deployments. No P1 success-rate denominator is pooled. Peak-price estimates are not supplier invoices or host/collaborator costs.
