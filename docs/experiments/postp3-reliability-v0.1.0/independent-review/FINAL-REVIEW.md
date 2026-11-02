# Final source review — timing, returned EOF, and evaluation attribution

Read-only review of the stable runlimit cancel-cause base/independent Done implementation, continuation after_model boundary and Python child watchdog, plus the evaluation attribution limits. Earlier red/green records remain untouched. No passed suite was repeated by this reviewer; the only new execution is a trusted synthetic clock counterexample, with no model/Docker/candidate execution.

## Confirmed closed issues

The earlier four findings are addressed in the current code: runStep applies the execution context before input captures; Start/Resume initialize under a bounded context; terminal source checkpoint / old receipt cannot be relabeled into an ordinary activation; deadlineContext.Err synchronously checks parent cancellation; continuation retains the observed reply/usage then checks context before FinishStop or other finish handling.

The final native cancel-cause base preserves parent values/custom Cause while its independently owned Done ensures descendants derive the wrapper's Err category (especially DeadlineExceeded) instead of the base's Canceled. Parent.Err is checked synchronously, and first-terminal-error wins. No remaining instance of the previously identified immediate-parent-cancel or final-reply-cancellation errors was found in these code paths. Prior direct API fixed outputs remain the execution evidence, with current source inspection confirming the new cause handling preserves those semantics.

## New watchdog boundary counterexample (still open at this snapshot)

wait_child checks wall/elapsed before process.wait, then directly returns a successful wait. If the host wall advances during that wait, a child exit is accepted without checking whether the UTC cutoff was passed. The new trusted `wait-child-wall-return-repro.py` injects wall 1000→1100, fixed monotonic 10 and timeout=5 during a successful wait; its JSON records returned_exit_code=0, wall_elapsed_seconds=100 and late_wall_return_accepted=true. This is not an assertion that the historical P3 UTC anomaly had this cause.

Required correction: recheck both clocks after successful wait before treating it as within deadline. If terminal return is observed after the boundary, preserve that deviation/timeout even though no live child remains. The timeout cleanup branch must avoid signaling a process already reaped by wait (or handle ProcessLookupError); otherwise fixing the new check could create an exception before finished.json is written. Parent has been notified; final closed-issue confirmation needs inspection/new counterexample recheck after correction.

## Evaluation shape limit: precise acceptance judgment

The Goal asks reference and reporting to accurately distinguish failures, missing evidence and unknowns, and permits evidence-backed residual limitations. The implemented conservative classification satisfies that requirement: a fixed hidden import producing setup/build failure without an executed assertion is unknown, not candidate-fail or pass; actual named assertion failure / protected material or module identity violation remains fail. Missing candidate binding is diagnosed as missing and does not block checking a genuinely current-candidate-bound independent review; a changed digest still rejects, and review cannot manufacture missing behavior evidence.

This accepts correction of attribution and diagnostics. It does not certify automatic coverage of every legitimate SDK import shape, or turn original P3 Miniflux-02 into a verified success. The support limit remains explicit and is legitimate within this Goal. Future automatic coverage needs independently prepared, pre-frozen compatible shape references / parameterized oracle interfaces and controls. Original P3 data, decisions and tags must remain unchanged.

## Wider checks

Parent reported targeted timing/EOF boundary checks, a real Docker EOF E2E (7.72 s), and localhost+Docker reference/report calibration (16.385 s). These are parent-reported results, not independently rerun by this reviewer. The runtime race suite remains running and is not claimed passed here. Historical OrbStack/UTC root causes remain unknown.

## Watchdog return-boundary correction recheck

The parent added a dual-clock check after a successful process.wait and guarded signal handling with poll/ProcessLookupError. The sole newly discovered counterexample was rerun once against that correction: wait-child-wall-return-repro.fixed.json records wall_elapsed_seconds=100, elapsed_seconds=0, late_wall_return_accepted=false. The direct wait-return hole is closed. Raw child receipts retain actual exit_code plus interruption, so downstream callers must also reject interrupted observations even when exit_code=0; this consistency was reported to the parent and remains subject to final source recheck below. No passed Go/race/Docker suite was repeated.

## Final caller-consistency source recheck

Current p3-run.py centralizes `observed_success = exit_code == 0 and no interruption`. The configuration observation path stops remaining dispatch on an interruption; resource-audit interruptions also stop. p3-reference.py applies the helper to generation-resource and oracle-host observations, so a terminal exit0 cannot turn an observation timeout into a usable reference. p3-report.py applies the same helper to live audits, budget audit, generation delivery and original reference-host provenance. This closes the reported caller-consistency gap while retaining the actual child status and timeout receipt. Source inspection confirms no previously identified issue from this review remains open in the stable reviewed code. The one newly added watchdog counterexample has a preserved red/green pair; no passed suite was rerun.

Final narrow judgment: accept the reviewed timing/cancellation/provenance fixes and the reference/report attribution subgoal with explicit reference-shape coverage limits. Accepting unknown when no behavior counterexample exists is the Goal's requested accurate attribution, not a narrowed substitute for proving a valid candidate pass. Runtime race and complete-goal artifact/Git/frozen-history verification still require the parent's authoritative outcomes; this reviewer does not certify those merely from code inspection or reported E2E durations.
