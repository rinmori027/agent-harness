package runtime

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/workflow"
)

// applyRiskTriageAndEvidenceBundle computes residual-risk signals, builds and
// stores a structured EvidenceBundle in CAS, routes high/critical risk tiers to
// human review (needs_attention), and randomly samples auto-approved artifacts
// for continuous audit calibration.
func (c *Coordinator) applyRiskTriageAndEvidenceBundle(
	ctx context.Context,
	u unitRunRequest,
	out unitOutcome,
	workDirs map[string]string,
	memberUp func(string) map[string]string,
	rounds int,
	activeSpec *changespec.Manifest,
) {
	vc := c.spec.Verification
	policy := DefaultTriagePolicy()
	if vc != nil && vc.AuditSampleRate > 0 {
		policy.AuditSampleRate = vc.AuditSampleRate
	}

	st := c.State()
	for _, m := range u.Members {
		o, ok := out.Members[m.RepoID]
		if !ok || (o.Status != workflow.StatusVerified && o.Status != workflow.StatusNeedsAttention) {
			continue
		}

		// Measure changed-function coverage (best effort) + AST test edit & leak reports.
		covSummary, covErr := gate.MeasureChangedFunctionCoverage(ctx, gate.Input{
			Backend:        c.backend,
			Blobs:          c.cas,
			TargetRepoID:   m.RepoID,
			BaselineDir:    m.BaselineDir,
			CandidateDir:   workDirs[m.RepoID],
			UpstreamDirs:   memberUp(m.RepoID),
			GoCacheSeedDir: c.goCacheSeedDir,
		})
		covRatio := 0.0
		var uncovered []string
		if covErr == nil {
			covRatio = covSummary.CoverageRatio
			uncovered = covSummary.Uncovered
		}

		lines, files, diffErr := diffSize(ctx, m.BaselineDir, workDirs[m.RepoID])
		teRep, teErr := gate.AnalyzeTestEdits(m.BaselineDir, workDirs[m.RepoID])
		var leakRep *gate.LeakScanReport
		if vc != nil {
			lr, err := gate.ScanLeakedLiterals(m.BaselineDir, workDirs[m.RepoID], append(slices.Clone(vc.LeakLiterals), c.State().Nodes[m.RepoID].FeedbackLiterals...))
			if err == nil {
				leakRep = &lr
			}
		}

		sig := RiskSignals{
			DiffLines: lines, ChangedFiles: files, CoverageMeasured: covErr == nil && covSummary.TotalChanged > 0,
			EvidenceMissing:       o.EvidenceMissing || covErr != nil || teErr != nil || diffErr != nil || leakRep == nil,
			CoverageRatio:         covRatio,
			RepairRounds:          rounds,
			FreshSampleGap:        o.FreshSampleGap,
			TestEditViolations:    len(teRep.Violations),
			HasApprovedChangeSpec: activeSpec != nil && activeSpec.Approved,
		}
		if leakRep != nil {
			sig.LeakScanMatches = len(leakRep.Matches)
		}
		if m.PendingImpact != nil {
			sig.InvalidationGrade = m.PendingImpact.Grade
			sig.ReachablePaths = len(m.PendingImpact.Paths)
		}
		sig.ExposedFixedExamples = len(st.FeedbackExposure[m.RepoID])

		triage := EvaluateRisk(sig, policy)
		o.RiskTier = string(triage.Tier)

		var clauses []ClauseEvidence
		if activeSpec != nil {
			for _, cl := range changespec.SelectClauses(*activeSpec, "judge", nil, m.RepoID) {
				clauses = append(clauses, ClauseEvidence{
					ClauseID:    cl.ID,
					Kind:        cl.Kind,
					Boundary:    cl.Boundary,
					Summary:     cl.Summary,
					CheckMethod: cl.Check,
					Passed:      true,
				})
			}
		}

		auditSampled := false
		if o.Status == workflow.StatusVerified && triage.Decision == DecisionHumanReview {
			o.Status = workflow.StatusNeedsAttention
			o.Reason = fmt.Sprintf("residual risk triage tier=%s requires human review: %s",
				triage.Tier, strings.Join(triage.Reasons, "; "))
		} else if o.Status == workflow.StatusVerified && triage.Decision == DecisionAutoApprove && policy.AuditSampleRate > 0 {
			if sampled, err := c.MaybeSampleAudit(ctx, m.RepoID, o.ArtifactID, triage.Tier, policy.AuditSampleRate, int64(m.Attempt)); err == nil {
				auditSampled = sampled
			}
		}

		bundle := EvidenceBundle{
			ChangeSetID:        st.ChangeSetID,
			RepoID:             m.RepoID,
			Attempt:            m.Attempt,
			ArtifactID:         o.ArtifactID,
			RiskTier:           triage.Tier,
			Decision:           triage.Decision,
			RiskReasons:        triage.Reasons,
			Signals:            sig,
			Clauses:            clauses,
			UncoveredFunctions: uncovered,
			TestEditReport:     &teRep,
			LeakScanReport:     leakRep,
			AuditSampled:       auditSampled,
		}
		if ref, err := StoreEvidenceBundle(ctx, c.cas, bundle); err == nil {
			o.EvidenceBundleRef = ref
		}
		out.Members[m.RepoID] = o
	}
}

// Count added and deleted lines across the entire workspace, including newly
// created files. Binary changes contribute to the file count only.
func diffSize(ctx context.Context, base, candidate string) (int, int, error) {
	raw, err := exec.CommandContext(ctx, "git", "diff", "--no-index", "--no-ext-diff", "--no-textconv", "--no-renames", "--numstat", "--", base, candidate).Output()
	var exit *exec.ExitError
	if err != nil && (!errors.As(err, &exit) || exit.ExitCode() != 1) {
		return 0, 0, err
	}
	lines, files := 0, 0
	for _, row := range strings.Split(string(raw), "\n") {
		if row == "" {
			continue
		}
		fields := strings.SplitN(row, "\t", 3)
		if len(fields) != 3 {
			return 0, 0, fmt.Errorf("invalid diff statistics")
		}
		if strings.Contains(fields[2], "/.git/") {
			continue
		}
		files++
		for _, f := range fields[:2] {
			if f == "-" {
				continue
			}
			n, err := strconv.Atoi(f)
			if err != nil {
				return 0, 0, err
			}
			lines += n
		}
	}
	return lines, files, nil
}
