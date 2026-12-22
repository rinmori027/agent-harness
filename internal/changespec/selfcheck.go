package changespec

import (
	"context"
	"fmt"
	"strings"
)

// BaselineSelfCheckResult verifies the fundamental sanity property of a
// ChangeSpec on the unmodified baseline:
//   - Every `delta` clause MUST FAIL on baseline (proving it is non-vacuous).
//   - Every `preserve` clause MUST PASS on baseline (proving no false baseline drift).
type BaselineSelfCheckResult struct {
	Passed        bool           `json:"passed"`
	DeltaChecked  int            `json:"delta_checked"`
	DeltaFailed   int            `json:"delta_failed"` // expected == DeltaChecked
	PreserveCount int            `json:"preserve_count"`
	PreservePass  int            `json:"preserve_pass"` // expected == PreserveCount
	Violations    []string       `json:"violations,omitempty"`
	RunResult     *SpecRunResult `json:"run_result,omitempty"`
}

// OverConstraintCheckResult verifies that a known-good reference solution
// passes 100% of clauses (0% over-constraint).
type OverConstraintCheckResult struct {
	Passed          bool           `json:"passed"`
	ClausesTotal    int            `json:"clauses_total"`
	ClausesPassed   int            `json:"clauses_passed"`
	OverConstrained []string       `json:"over_constrained,omitempty"`
	RunResult       *SpecRunResult `json:"run_result,omitempty"`
}

// RunBaselineSelfCheck executes the ChangeSpec against BaselineRepos (as both
// baseline and candidate) and enforces delta-must-fail and preserve-must-pass.
func RunBaselineSelfCheck(ctx context.Context, req RunRequest) (BaselineSelfCheckResult, error) {
	req.Mode = "selfcheck"
	if req.Seed == 0 {
		req.Seed = 4242
	}
	req.CandidateRepos = req.BaselineRepos
	res, _, err := RunSpecModule(ctx, req)
	if err != nil {
		return BaselineSelfCheckResult{}, fmt.Errorf("baseline self-check execution: %w", err)
	}

	out := BaselineSelfCheckResult{
		Passed:    true,
		RunResult: &res,
	}
	for _, cr := range res.Clauses {
		switch cr.Kind {
		case KindDelta:
			out.DeltaChecked++
			if !cr.Passed {
				out.DeltaFailed++
			} else {
				out.Passed = false
				out.Violations = append(out.Violations, fmt.Sprintf("delta clause %q PASSED on baseline (vacuous clause)", cr.ClauseID))
			}
		case KindPreserve:
			out.PreserveCount++
			if cr.Passed {
				out.PreservePass++
			} else {
				out.Passed = false
				out.Violations = append(out.Violations, fmt.Sprintf("preserve clause %q FAILED on baseline: %s", cr.ClauseID, cr.Detail))
			}
		}
	}
	return out, nil
}

// RunOverConstraintCheck executes the ChangeSpec against a reference solution
// and verifies that every clause passes (zero over-constraint).
func RunOverConstraintCheck(ctx context.Context, req RunRequest) (OverConstraintCheckResult, error) {
	req.Mode = "judge"
	if req.Seed == 0 {
		req.Seed = 7777
	}
	res, _, err := RunSpecModule(ctx, req)
	if err != nil {
		return OverConstraintCheckResult{}, fmt.Errorf("over-constraint check execution: %w", err)
	}
	out := OverConstraintCheckResult{
		Passed:       res.Passed,
		ClausesTotal: len(res.Clauses),
		RunResult:    &res,
	}
	for _, cr := range res.Clauses {
		if cr.Passed {
			out.ClausesPassed++
		} else {
			out.Passed = false
			msg := cr.ClauseID
			if strings.TrimSpace(cr.Detail) != "" {
				msg += ": " + cr.Detail
			}
			out.OverConstrained = append(out.OverConstrained, msg)
		}
	}
	return out, nil
}
