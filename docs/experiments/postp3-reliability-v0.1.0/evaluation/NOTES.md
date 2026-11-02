# Post-P3 evaluation diagnosis and repair

Scope: only scripts/p3-reference.py, scripts/p3-report.py and their unit/control tests. No production profile, migration capability, frozen P3 protocol, source/hidden data, original candidate/reference/report, tag, or paid model call is changed. Historical evidence is read-only; digests are in original-evidence.json.

## Confirmed causes and red controls

1. p3-reference.py previously classified every nonzero combined `go test` as candidate fail, although frozen hidden tests may import a dependency path a legal candidate need not preserve. P3 miniflux-02 original stdout contains package setup/build-fail for example.com/rpcx; independent review had to retain unknown. This is insufficient evidence to automatically assign candidate responsibility.
2. p3-report.py compared a missing candidate_inventory_sha256 to the current inventory digest, emitted `current candidate differs from reference input`, then skipped the actual independent review. An early resource stop may happen before a reference snapshot; absent evidence does not demonstrate differing evidence.

New tests were also run against byte-copied HEAD versions in red-baseline/scripts. red-reference.log demonstrates actual synthetic Go /v2 candidate's own tests pass but the old fixed-import hidden reference is classified fail by the old implementation. red-report.log demonstrates missing digest misdiagnosis and blocked independent review. Those red logs intentionally contain expected test failures, including changed classification/helper expectations; they are not a passing regression claim.

## Design and tradeoffs

Chosen: conservative evidence classification, with no automatic import rewrite, added module alias, or candidate shim. Named Go test failures and frozen protected-material/module-identity violations remain fail. A nonzero oracle with build failure and no named test counterexample is unknown/reference_compile_or_setup_failure; a nonzero execution lacking such evidence is unknown/reference_execution_failure_without_test_counterexample. Coverage records build_failed and package_failed separately from test failures. The reporter recomputes the same verdict and requires its classification to match the recorded result.

Missing candidate binding is represented by reference_candidate_binding=missing and an explicit missing-evidence diagnostic retained in errors. Only an unstarted, unknown reference may omit it; an executed or conclusive reference cannot. The actual independent review still requires current candidate inventory, original reference-result digest, reviewer identity, decision and actual evidence digests. A review pass cannot promote a missing-behavior reference to pass. A present digest that differs or is malformed remains rejected. This fixes diagnosis/review handling without pretending the missing original snapshot exists or the machine chain is complete.

Automatic rewrites could change the oracle contract, mask a candidate dependency bug, or silently choose an implementation shape. An additional candidate-only compile stage could provide stronger attribution, but needs separately frozen execution and provenance rules; it is not necessary to avoid an unsupported fail verdict and is not added here.

## Verification actually run

- `python3 -B -m unittest discover -s scripts -p test_p3_reference.py -v`: 9 tests pass, including an actual trusted synthetic Go control with GOPROXY/GOSUMDB off, GOWORK off, GOTOOLCHAIN local, CGO disabled.
- `python3 -B -m unittest discover -s scripts -p test_p3_report.py -v`: 8 tests pass. Covers missing binding plus actual bound review, genuine changed digest, impossible executed/conclusive missing binding, and tampered independent-review binding.
- `python3 -B -m unittest discover -s scripts -p 'test_p3_*.py' -v`: 27 collected, 26 pass and the explicit local-model/Docker calibration test skipped by default. No Docker end-to-end result is claimed by these commands.
- Actual synthetic Go control: candidate using example.test/sdk/v2 compiles/tests successfully offline; separately deployed old-import hidden test fails setup and remains unknown; a newly prepared compatible /v2 synthetic oracle really runs both original/hidden tests and passes. The candidate tree digest is unchanged and hidden tests never appear in the generation input.
- Existing named assertion-failure, protected-test mutation, hidden-test absence, resource-unknown safety stop, budget occupancy and fixed-denominator controls continue passing.

## Limits and suggested project documentation

This repairs wrong attribution and diagnostics. It does not make a frozen oracle support every legal SDK import shape, nor prove the unknown P3 candidate correct. The original P3 miniflux-02 remains unknown; no original generation or reference is rerun. If future evaluation must automatically cover multiple legal shapes, freeze multiple independent shape-compatible references or a reviewed parameterized reference interface before execution, including negative controls. Candidate compile defects without an executed assertion can conservatively remain unknown until separately attributable.

The formal P3 historical machine flags and reports remain unchanged. Current source cannot be used to rewrite the original frozen run because its implementation manifest must still reject changed scripts. New post-P3 controls are development regression evidence only.
