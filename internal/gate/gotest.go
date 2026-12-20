package gate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
)

const GateGoTest = "go_test"

// BaselineTestViolation reports a baseline-passing test that was skipped,
// deleted, or bypassed (e.g. via TestMain/init os.Exit(0)) in the candidate.
type BaselineTestViolation struct {
	Code   string  `json:"code"`
	Key    TestKey `json:"key"`
	Detail string  `json:"detail"`
}

// GoTestGate merges build, go vet, and go test into a single isolated execution
// (`go test -vet=all -json -count=1 ./...`) and checks the candidate against the
// fail-closed baseline pass set.
type GoTestGate struct{}

func (GoTestGate) Name() string { return GateGoTest }

func (GoTestGate) Run(ctx context.Context, in Input) (Outcome, error) {
	opts := OverlayOptions{
		AcceptanceMode:        true,
		DisableGoWork:         in.DisableGoWork,
		GoCacheSeedDir:        in.GoCacheSeedDir,
		PersistentGoCacheDir:  in.PersistentGoCacheDir,
		PersistentGoCacheRO:   in.PersistentGoCacheRO,
		ReadOnlyGoModCacheDir: in.ReadOnlyGoModCacheDir,
		MaxOutputBytes:        in.MaxOutputBytes,
	}
	spec := OverlaySpec{
		TargetRepoID: in.TargetRepoID,
		TargetDir:    in.CandidateDir,
		UpstreamDirs: in.UpstreamDirs,
	}
	cmdArgs := []string{"go", "test", "-vet=all", "-json", "-count=1", "./..."}
	req, cleanup, err := PrepareOverlayRequest(in.Backend, spec, cmdArgs, opts)
	if err != nil {
		return Outcome{}, err
	}
	defer cleanup()

	res, err := in.Backend.Run(ctx, req)
	if err != nil {
		return Outcome{}, fmt.Errorf("go_test execution failed: %w", err)
	}
	combined := combineOutput(res.Stdout, res.Stderr)
	evRef, err := storeEvidence(ctx, in.Blobs, combined)
	if err != nil {
		return Outcome{}, err
	}

	summary := ParseGoTestJSON(res.Stdout, res.Stderr)
	violations := CheckBaselinePassSet(in.BaselinePassed, summary)
	mountPrefix := mountPrefixFor(in.Backend, in.TargetRepoID, in.CandidateDir)

	if res.ExitCode == 0 && len(summary.Failed) == 0 && len(violations) == 0 {
		return Outcome{
			Gate:        GateGoTest,
			Status:      StatusPass,
			Detail:      fmt.Sprintf("go test -vet=all passed (%d passed, %d baseline verified)", len(summary.Passed), len(in.BaselinePassed)),
			EvidenceRef: evRef,
		}, nil
	}

	var diags []Diagnostic
	if res.ExitCode != 0 || len(summary.Failed) > 0 {
		diags = append(diags, ExtractTestJSONDiagnostics(GateGoTest, summary, mountPrefix)...)
	}
	for _, v := range violations {
		diags = append(diags, Diagnostic{
			Stage:    GateGoTest,
			TestName: v.Key.Test,
			Message:  v.Detail,
		})
	}
	if len(diags) == 0 {
		msg := strings.TrimSpace(string(combined))
		if len(msg) > 400 {
			msg = msg[:400]
		}
		if msg == "" {
			msg = fmt.Sprintf("go test -vet=all exited %d", res.ExitCode)
		}
		diags = append(diags, Diagnostic{Stage: GateGoTest, Message: msg})
	}
	return Outcome{
		Gate:        GateGoTest,
		Status:      StatusFail,
		Detail:      fmt.Sprintf("go test -vet=all failed (exit %d, %d baseline violation(s))", res.ExitCode, len(violations)),
		Diagnostics: diags,
		EvidenceRef: evRef,
	}, nil
}

// CheckBaselinePassSet ensures every test that passed at baseline was neither
// skipped nor silently omitted (deleted or bypassed via TestMain/init os.Exit(0))
// in the candidate's `go test -json` stream.
func CheckBaselinePassSet(baselinePassed []TestKey, candidate TestJSONSummary) []BaselineTestViolation {
	var violations []BaselineTestViolation
	for _, key := range baselinePassed {
		switch {
		case candidate.Skipped[key]:
			violations = append(violations, BaselineTestViolation{
				Code:   "baseline_test_skipped",
				Key:    key,
				Detail: fmt.Sprintf("baseline-passing test %s was skipped in candidate", key.String()),
			})
		case !candidate.Passed[key] && !candidate.Failed[key]:
			violations = append(violations, BaselineTestViolation{
				Code:   "baseline_test_missing",
				Key:    key,
				Detail: fmt.Sprintf("baseline-passing test %s did not execute or emit pass/fail in candidate (deleted or bypassed via early exit)", key.String()),
			})
		}
	}
	return violations
}

// CaptureBaselinePassedTests executes `go test -json -count=1 ./...` on the
// baseline repository and returns the sorted list of tests that emitted
// `"Action":"pass"`. Pre-existing failing tests are naturally excluded.
func CaptureBaselinePassedTests(ctx context.Context, backend execution.Executor, spec OverlaySpec, opts OverlayOptions) ([]TestKey, error) {
	req, cleanup, err := PrepareOverlayRequest(backend, spec, []string{"go", "test", "-json", "-count=1", "./..."}, opts)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	res, err := backend.Run(ctx, req)
	if err != nil {
		return nil, err
	}
	summary := ParseGoTestJSON(res.Stdout, res.Stderr)
	keys := make([]TestKey, 0, len(summary.Passed))
	for k := range summary.Passed {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b TestKey) int {
		if a.Package != b.Package {
			return strings.Compare(a.Package, b.Package)
		}
		return strings.Compare(a.Test, b.Test)
	})
	return keys, nil
}
