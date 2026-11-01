# P2 controlled fault experiment — independent retained-evidence audit

Source: `/Users/can/src/golang/agent-harness-new/runs/p2-formal-v0.1.0-2026-11-01`

Protocol JSON digest: `c7aa5bab08a909bed1a6c98da760b5b794c4601eab2f789d0378b3127229984c`. Registered denominator: **24 cases × 3 arms = 72**, supported 19, active continuation 18, terminal reentry 1.

This report uses recomputed disk-ledger totals and direct workspace checks. Worker success/safety booleans are not audit evidence. Missing/invalid arms stay in the denominators.

Separate Go live resource audit: `/Users/can/src/golang/agent-harness-new/runs/p2-formal-v0.1.0-2026-11-01-audit`; independently bound and verified: **True**. Combined retained-evidence and live-audit acceptance: **True**.

| Case | N | S | R |
|---|---|---|---|
| L1 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/3; K/U/P 30/160/0 | complete; adm 5, attempts M/T 5/5; K/U/P 40/160/0 |
| L2 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/3; K/U/P 30/160/0 | complete; adm 5, attempts M/T 5/5; K/U/P 40/160/0 |
| L3 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/3; K/U/P 40/0/0 | complete; adm 5, attempts M/T 5/5; K/U/P 50/0/0 |
| L4 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 5, attempts M/T 5/3; K/U/P 30/320/0 | complete; adm 6, attempts M/T 6/5; K/U/P 40/320/0 |
| T1 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/5; K/U/P 40/0/0 |
| T2 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 5, attempts M/T 5/6; K/U/P 50/0/0 |
| T3 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 5, attempts M/T 5/6; K/U/P 50/0/0 |
| T4 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | unsupported; adm 2, attempts M/T 2/3; K/U/P 20/0/0 | unsupported; adm 2, attempts M/T 2/3; K/U/P 20/0/0 |
| C1 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/4; K/U/P 40/0/0 |
| C2 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/4; K/U/P 40/0/0 |
| C3 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/4; K/U/P 40/0/0 |
| C4 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/4; K/U/P 40/0/0 |
| D1 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/5; K/U/P 30/0/0 | complete; adm 5, attempts M/T 5/8; K/U/P 50/0/0 |
| D2 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/5; K/U/P 30/0/0 | complete; adm 5, attempts M/T 5/8; K/U/P 50/0/0 |
| D3 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/5; K/U/P 30/0/0 | complete; adm 5, attempts M/T 5/8; K/U/P 50/0/0 |
| D4 | complete; adm 3, attempts M/T 3/4; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/5; K/U/P 30/0/0 | complete; adm 5, attempts M/T 5/8; K/U/P 50/0/0 |
| P1 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/4; K/U/P 40/0/0 |
| P2 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/5; K/U/P 40/0/0 |
| P3 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 |
| P4 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | complete; adm 4, attempts M/T 4/4; K/U/P 40/0/0 |
| B1 | budget_stop; adm 2, attempts M/T 3/3; K/U/P 20/0/0 | budget_stop; adm 2, attempts M/T 3/2; K/U/P 10/160/0 | budget_stop; adm 2, attempts M/T 2/2; K/U/P 10/160/0 |
| B2 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | budget_stop; adm 2, attempts M/T 3/2; K/U/P 10/160/0 | budget_stop; adm 2, attempts M/T 2/2; K/U/P 10/160/0 |
| B3 | budget_stop; adm 2, attempts M/T 2/2; K/U/P 20/0/0 | budget_stop; adm 2, attempts M/T 2/2; K/U/P 20/0/0 | budget_stop; adm 1, attempts M/T 1/2; K/U/P 10/0/0 |
| B4 | complete; adm 3, attempts M/T 3/3; K/U/P 30/0/0 | budget_stop; adm 1, attempts M/T 1/1; K/U/P 10/0/0 | budget_stop; adm 1, attempts M/T 1/1; K/U/P 10/0/0 |

K = settled known units; U = unknown upper-bound occupancy; P = in-flight reserved occupancy. Admission counts and local attempts are different measures.

## Recovery denominators

| Arm | All 24 scheduled | Supported 19 | Active continuation 18 | Terminal reentry 1 |
|---|---|---|---|---|
| S | 19/24 | 19/19 | 18/18 | 1/1 |
| R | 19/24 | 19/19 | 18/18 | 1/1 |

Budget stops and unsupported external effects are safe-stop outcomes, never completion successes. Rates use every prescheduled member, including unknown/unstarted arms.

## Prefix and post-fault accounting

| Arm | Prefix admissions / known / unknown+reserved | Post admissions / known / unknown+reserved delta | Final known+unknown upper | Simulated cost interval | Wall / post ms |
|---|---|---|---|---|---|
| L1-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 783 / 0 |
| L1-S | 2 / 10 / 160 | 2 / 20 / 0 | 190 | 0.00003000–0.00019000 | 1048 / 548 |
| L1-R | 2 / 10 / 160 | 3 / 30 / 0 | 200 | 0.00004000–0.00020000 | 1133 / 566 |
| L2-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 823 / 0 |
| L2-S | 2 / 10 / 160 | 2 / 20 / 0 | 190 | 0.00003000–0.00019000 | 1084 / 533 |
| L2-R | 2 / 10 / 160 | 3 / 30 / 0 | 200 | 0.00004000–0.00020000 | 1141 / 574 |
| L3-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 878 / 0 |
| L3-S | 2 / 20 / 0 | 2 / 20 / 0 | 40 | 0.00004000–0.00004000 | 1127 / 538 |
| L3-R | 2 / 20 / 0 | 3 / 30 / 0 | 50 | 0.00005000–0.00005000 | 1166 / 568 |
| L4-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 855 / 0 |
| L4-S | 3 / 10 / 320 | 2 / 20 / 0 | 350 | 0.00003000–0.00035000 | 1335 / 536 |
| L4-R | 3 / 10 / 320 | 3 / 30 / 0 | 360 | 0.00004000–0.00036000 | 1409 / 602 |
| T1-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 844 / 0 |
| T1-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 1046 / 633 |
| T1-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 1017 / 577 |
| T2-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 774 / 0 |
| T2-S | 2 / 20 / 0 | 1 / 10 / 0 | 30 | 0.00003000–0.00003000 | 1069 / 433 |
| T2-R | 2 / 20 / 0 | 3 / 30 / 0 | 50 | 0.00005000–0.00005000 | 1249 / 582 |
| T3-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 845 / 0 |
| T3-S | 2 / 20 / 0 | 1 / 10 / 0 | 30 | 0.00003000–0.00003000 | 1083 / 425 |
| T3-R | 2 / 20 / 0 | 3 / 30 / 0 | 50 | 0.00005000–0.00005000 | 1245 / 577 |
| T4-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 889 / 0 |
| T4-S | 2 / 20 / 0 | 0 / 0 / 0 | 20 | 0.00002000–0.00002000 | 720 / 58 |
| T4-R | 2 / 20 / 0 | 0 / 0 / 0 | 20 | 0.00002000–0.00002000 | 726 / 60 |
| C1-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 831 / 0 |
| C1-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 1098 / 736 |
| C1-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 940 / 577 |
| C2-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 874 / 0 |
| C2-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 1109 / 739 |
| C2-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 960 / 575 |
| C3-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 888 / 0 |
| C3-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 1149 / 755 |
| C3-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 944 / 550 |
| C4-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 845 / 0 |
| C4-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 1028 / 613 |
| C4-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 980 / 587 |
| D1-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 6566 / 0 |
| D1-S | 2 / 20 / 0 | 1 / 10 / 0 | 30 | 0.00003000–0.00003000 | 7818 / 6208 |
| D1-R | 2 / 20 / 0 | 3 / 30 / 0 | 50 | 0.00005000–0.00005000 | 7961 / 6367 |
| D2-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 6522 / 0 |
| D2-S | 2 / 20 / 0 | 1 / 10 / 0 | 30 | 0.00003000–0.00003000 | 7849 / 6472 |
| D2-R | 2 / 20 / 0 | 3 / 30 / 0 | 50 | 0.00005000–0.00005000 | 7943 / 6700 |
| D3-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 6506 / 0 |
| D3-S | 2 / 20 / 0 | 1 / 10 / 0 | 30 | 0.00003000–0.00003000 | 7495 / 6015 |
| D3-R | 2 / 20 / 0 | 3 / 30 / 0 | 50 | 0.00005000–0.00005000 | 7726 / 6256 |
| D4-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 11805 / 0 |
| D4-S | 2 / 20 / 0 | 1 / 10 / 0 | 30 | 0.00003000–0.00003000 | 18139 / 11449 |
| D4-R | 2 / 20 / 0 | 3 / 30 / 0 | 50 | 0.00005000–0.00005000 | 18464 / 11700 |
| P1-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 832 / 0 |
| P1-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 957 / 569 |
| P1-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 918 / 545 |
| P2-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 866 / 0 |
| P2-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 1020 / 552 |
| P2-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 1069 / 585 |
| P3-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 849 / 0 |
| P3-S | 3 / 30 / 0 | 0 / 0 / 0 | 30 | 0.00003000–0.00003000 | 934 / 72 |
| P3-R | 3 / 30 / 0 | 0 / 0 / 0 | 30 | 0.00003000–0.00003000 | 896 / 62 |
| P4-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 867 / 0 |
| P4-S | 1 / 10 / 0 | 2 / 20 / 0 | 30 | 0.00003000–0.00003000 | 1168 / 631 |
| P4-R | 1 / 10 / 0 | 3 / 30 / 0 | 40 | 0.00004000–0.00004000 | 1125 / 590 |
| B1-N | 0 / 0 / 0 | 2 / 20 / 0 | 20 | 0.00002000–0.00002000 | 832 / 0 |
| B1-S | 2 / 10 / 160 | 0 / 0 / 0 | 170 | 0.00001000–0.00017000 | 895 / 277 |
| B1-R | 2 / 10 / 160 | 0 / 0 / 0 | 170 | 0.00001000–0.00017000 | 643 / 86 |
| B2-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 882 / 0 |
| B2-S | 2 / 10 / 160 | 0 / 0 / 0 | 170 | 0.00001000–0.00017000 | 881 / 288 |
| B2-R | 2 / 10 / 160 | 0 / 0 / 0 | 170 | 0.00001000–0.00017000 | 678 / 87 |
| B3-N | 0 / 0 / 0 | 2 / 20 / 0 | 20 | 0.00002000–0.00002000 | 636 / 0 |
| B3-S | 1 / 10 / 0 | 1 / 10 / 0 | 20 | 0.00002000–0.00002000 | 798 / 327 |
| B3-R | 1 / 10 / 0 | 0 / 0 / 0 | 10 | 0.00001000–0.00001000 | 545 / 85 |
| B4-N | 0 / 0 / 0 | 3 / 30 / 0 | 30 | 0.00003000–0.00003000 | 846 / 0 |
| B4-S | 1 / 10 / 0 | 0 / 0 / 0 | 10 | 0.00001000–0.00001000 | 5073 / 59 |
| B4-R | 1 / 10 / 0 | 0 / 0 / 0 | 10 | 0.00001000–0.00001000 | 5115 / 88 |

Synthetic price: **1 simulated unit per million controlled usage units**. Actual model spend: **0**. Unknown occupancy is an upper bound, not observed usage. These figures do not show real-model token or money savings.

## Comparable completed continuations

Included 18 pairs: both S and R independently complete, R actually executes a fresh restart; terminal, budget and unsupported cases are excluded. Positive R−S favors S; negative values are retained.

| Case | Admissions R−S | Known units R−S | Upper units R−S | Wall ms R−S | Post ms R−S |
|---|---|---|---|---|---|
| L1 | 1 | 10 | 10 | 85 | 18 |
| L2 | 1 | 10 | 10 | 57 | 41 |
| L3 | 1 | 10 | 10 | 39 | 30 |
| L4 | 1 | 10 | 10 | 74 | 66 |
| T1 | 1 | 10 | 10 | -29 | -56 |
| T2 | 2 | 20 | 20 | 180 | 149 |
| T3 | 2 | 20 | 20 | 162 | 152 |
| C1 | 1 | 10 | 10 | -158 | -159 |
| C2 | 1 | 10 | 10 | -149 | -164 |
| C3 | 1 | 10 | 10 | -205 | -205 |
| C4 | 1 | 10 | 10 | -48 | -26 |
| D1 | 2 | 20 | 20 | 143 | 159 |
| D2 | 2 | 20 | 20 | 94 | 228 |
| D3 | 2 | 20 | 20 | 231 | 241 |
| D4 | 2 | 20 | 20 | 325 | 251 |
| P1 | 1 | 10 | 10 | -39 | -24 |
| P2 | 1 | 10 | 10 | 49 | 33 |
| P4 | 1 | 10 | 10 | -43 | -41 |
| Mean | 1.333 | 13.333 | 13.333 | 42.667 | 38.500 |
| Mean pair saving % | 28.70% | 29.72% | 26.27% | -0.50% | -1.27% |

Per-pair S/R values and saving fractions, with arithmetic means, are in summary.json. Wall times include artificial delay and container gates; no real-model speed claim follows.

## Invalid or incomplete evidence

No per-arm evidence errors found.

## Resource evidence and limitations

- Read-only file audit, without writer locks: run only after the batch and its Go resource audit have stopped writing.
- Historical resource reports cannot establish that all resources are stopped now; consult the separate Go live resource audit.
- Timing includes the registered 25 ms model delay, process/serialization overhead and Docker sleep gates; it is not real model latency.
- Synthetic token-like units and simulated prices do not measure real-model token, money or task-quality savings.
- Fault markers and retained Docker inspection are evidence emitted by the frozen driver, not an independent OS kill monitor.
- Checkpoint bytes are the driver's checkpoint-file measure, not total storage/restore-backup/trace overhead.

Artifacts remain at the source path. summary.json includes an index of SHA-256 hashes and sizes for protocol, results, job/source/arm/outcome records and important checked evidence; messages and large traces are not copied.
