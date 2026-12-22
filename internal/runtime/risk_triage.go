package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/workflow"
)

// RiskTier classifies verified changes into discrete residual-risk buckets
// (never pretending to output exact calibrated probabilities).
type RiskTier string

const (
	RiskLow      RiskTier = "low"
	RiskMedium   RiskTier = "medium"
	RiskHigh     RiskTier = "high"
	RiskCritical RiskTier = "critical"
)

// TriageDecision is the routing action produced by residual-risk triage.
type TriageDecision string

const (
	DecisionAutoApprove TriageDecision = "auto_approve"
	DecisionHumanReview TriageDecision = "human_review"
)

// RiskSignals aggregates all observable risk signals defined in Section 3.4 of
// docs/verification/DESIGN_AND_PLAN.md.
type RiskSignals struct {
	DiffLines                  int                  `json:"diff_lines"`
	ChangedFiles               int                  `json:"changed_files"`
	InvalidationGrade          workflow.ImpactGrade `json:"invalidation_grade,omitempty"`
	ReachablePaths             int                  `json:"reachable_paths"`
	EvidenceMissing            bool                 `json:"evidence_missing"`
	CoverageMeasured           bool                 `json:"coverage_measured,omitempty"`
	CoverageRatio              float64              `json:"coverage_ratio"` // [0, 1]
	RepairRounds               int                  `json:"repair_rounds"`
	FreshSampleGap             float64              `json:"fresh_sample_gap"` // repair_pass - judge_pass
	BreakerFoundCounterexample bool                 `json:"breaker_found_counterexample"`
	BreakerAttempts            int                  `json:"breaker_attempts"`
	TestEditViolations         int                  `json:"test_edit_violations"`
	LeakScanMatches            int                  `json:"leak_scan_matches"`
	ExposedFixedExamples       int                  `json:"exposed_fixed_examples"`
	HistoricalMissRate         float64              `json:"historical_miss_rate"` // empirical miss rate for relevant fault class
	HasApprovedChangeSpec      bool                 `json:"has_approved_changespec"`
}

// TriagePolicy sets the operating point on the "miss rate vs human review rate"
// tradeoff curve and the sampling audit rate for auto-approved changes.
type TriagePolicy struct {
	// MaxAutoApproveTier is the highest RiskTier eligible for automatic approval:
	// "" / "none" (review everything), "low" (default), "medium", or "high".
	MaxAutoApproveTier RiskTier `json:"max_auto_approve_tier"`
	// AuditSampleRate is the fraction of auto-approved changes randomly sampled
	// for human calibration audit (default 0.10 = 10%).
	AuditSampleRate float64 `json:"audit_sample_rate"`
}

// DefaultTriagePolicy returns the recommended default operating point:
// auto-approve Low risk only, with 10% random human audit sampling.
func DefaultTriagePolicy() TriagePolicy {
	return TriagePolicy{
		MaxAutoApproveTier: RiskLow,
		AuditSampleRate:    0.10,
	}
}

// TriageResult is the output of evaluating RiskSignals under a TriagePolicy.
type TriageResult struct {
	Tier     RiskTier       `json:"tier"`
	Score    int            `json:"score"`
	Decision TriageDecision `json:"decision"`
	Reasons  []string       `json:"reasons,omitempty"`
}

func tierRank(t RiskTier) int {
	switch t {
	case RiskLow:
		return 1
	case RiskMedium:
		return 2
	case RiskHigh:
		return 3
	case RiskCritical:
		return 4
	default:
		return 0
	}
}

// EvaluateRisk computes a deterministic RiskTier, human-readable risk reasons,
// and routing decision (auto_approve vs human_review) from RiskSignals.
func EvaluateRisk(sig RiskSignals, policy TriagePolicy) TriageResult {
	if policy.MaxAutoApproveTier == "" {
		policy = DefaultTriagePolicy()
	}

	var reasons []string
	tier := RiskLow
	score := 0

	elevate := func(target RiskTier, pts int, reason string) {
		score += pts
		if tierRank(target) > tierRank(tier) {
			tier = target
		}
		if reason != "" {
			reasons = append(reasons, reason)
		}
	}

	// Hard red flags -> Critical (always human review).
	if sig.BreakerFoundCounterexample {
		elevate(RiskCritical, 100, "breaker agent found a machine-verified counterexample")
	}
	if sig.TestEditViolations > 0 {
		elevate(RiskCritical, 90, fmt.Sprintf("test_edit flagged %d assertion weakening/deletion violation(s)", sig.TestEditViolations))
	}
	if sig.LeakScanMatches > 0 {
		elevate(RiskCritical, 90, fmt.Sprintf("leak_scan detected %d leaked sample literal(s) in non-test code", sig.LeakScanMatches))
	}
	if sig.ExposedFixedExamples > 0 {
		elevate(RiskCritical, 85, fmt.Sprintf("I10: %d fixed example(s) were previously exposed in lineage", sig.ExposedFixedExamples))
	}
	if sig.FreshSampleGap > 0.10 {
		elevate(RiskCritical, 80, fmt.Sprintf("fresh-sample generalization gap %.1f%% exceeds 10%% threshold", sig.FreshSampleGap*100))
	}
	if sig.InvalidationGrade == workflow.GradeUnknown {
		elevate(RiskCritical, 80, "impact analysis could not be graded (fail-closed)")
	}

	// High-risk signals.
	if sig.EvidenceMissing {
		elevate(RiskHigh, 45, "coverage evidence missing for reachable behavior change")
	}
	if (sig.CoverageMeasured || sig.CoverageRatio > 0) && sig.CoverageRatio < 0.50 {
		elevate(RiskHigh, 40, fmt.Sprintf("changed-function coverage %.0f%% is below 50%%", sig.CoverageRatio*100))
	}
	if sig.RepairRounds >= 3 {
		elevate(RiskHigh, 35, fmt.Sprintf("required %d repair rounds (high churn)", sig.RepairRounds))
	}
	if !sig.HasApprovedChangeSpec && sig.HistoricalMissRate >= 0.30 {
		elevate(RiskHigh, 40, fmt.Sprintf("no approved ChangeSpec and high historical miss rate (%.0f%%)", sig.HistoricalMissRate*100))
	}
	if sig.DiffLines > 200 || sig.ChangedFiles > 10 {
		elevate(RiskHigh, 30, fmt.Sprintf("large diff (%d lines across %d files)", sig.DiffLines, sig.ChangedFiles))
	}

	// Medium-risk signals.
	if sig.CoverageRatio > 0 && sig.CoverageRatio >= 0.50 && sig.CoverageRatio < 0.85 {
		elevate(RiskMedium, 20, fmt.Sprintf("moderate changed-function coverage (%.0f%%)", sig.CoverageRatio*100))
	}
	if sig.RepairRounds == 2 {
		elevate(RiskMedium, 15, "required 2 repair rounds")
	}
	if sig.DiffLines > 60 && sig.DiffLines <= 200 {
		elevate(RiskMedium, 15, fmt.Sprintf("moderate diff size (%d lines)", sig.DiffLines))
	}
	if !sig.HasApprovedChangeSpec && sig.HistoricalMissRate >= 0.10 && sig.HistoricalMissRate < 0.30 {
		elevate(RiskMedium, 20, fmt.Sprintf("no approved ChangeSpec (historical miss rate %.0f%%)", sig.HistoricalMissRate*100))
	}
	if sig.InvalidationGrade == workflow.GradeBehavior && sig.ReachablePaths > 0 && !sig.EvidenceMissing {
		elevate(RiskMedium, 10, fmt.Sprintf("behavior-graded impact with %d reachable path(s)", sig.ReachablePaths))
	}

	decision := DecisionHumanReview
	if policy.MaxAutoApproveTier != "none" && tierRank(tier) <= tierRank(policy.MaxAutoApproveTier) {
		decision = DecisionAutoApprove
	}
	return TriageResult{
		Tier:     tier,
		Score:    score,
		Decision: decision,
		Reasons:  reasons,
	}
}

// LabeledCandidate represents one verification-passing candidate (either truly
// correct or an escaped bug) with its RiskSignals, used for split calibration
// and generating the "miss rate vs human review rate" tradeoff curve.
type LabeledCandidate struct {
	ID      string      `json:"id"`
	IsBuggy bool        `json:"is_buggy"` // ground truth: true if patch is wrong despite passing visible gates
	Signals RiskSignals `json:"signals"`
}

// TierCalibration reports empirical miss rates and 95% Wilson CI for one tier.
type TierCalibration struct {
	Tier     RiskTier `json:"tier"`
	Total    int      `json:"total"`
	Buggy    int      `json:"buggy"`
	MissRate float64  `json:"miss_rate"`
	CI95Low  float64  `json:"ci95_low"`
	CI95High float64  `json:"ci95_high"`
}

// TradeoffPoint represents one operating threshold on the Miss Rate vs Human Review Rate curve.
type TradeoffPoint struct {
	PolicyName       string   `json:"policy_name"`
	MaxAutoTier      RiskTier `json:"max_auto_tier"`
	Total            int      `json:"total"`
	AutoApproved     int      `json:"auto_approved"`
	HumanReviewed    int      `json:"human_reviewed"`
	HumanReviewRate  float64  `json:"human_review_rate"`
	EscapedBugs      int      `json:"escaped_bugs"`      // buggy candidates that were auto-approved
	OverallMissRate  float64  `json:"overall_miss_rate"` // EscapedBugs / Total
	AutoMissRate     float64  `json:"auto_miss_rate"`    // EscapedBugs / AutoApproved
	AutoMissCI95Low  float64  `json:"auto_miss_ci95_low"`
	AutoMissCI95High float64  `json:"auto_miss_ci95_high"`
}

// CalibrationReport contains the 50/50 split calibration & held-out validation
// results plus the complete tradeoff curve deliverable (Section 3.4 / Step 7).
type CalibrationReport struct {
	CalibrationSize int               `json:"calibration_size"`
	ValidationSize  int               `json:"validation_size"`
	CalibByTier     []TierCalibration `json:"calibration_by_tier"`
	ValidByTier     []TierCalibration `json:"validation_by_tier"`
	TradeoffCurve   []TradeoffPoint   `json:"tradeoff_curve"`
}

// CalibrateRiskTriage splits dataset deterministically into 50% calibration and
// 50% held-out validation (stratified by interleaving sorted IDs so both halves
// get balanced buggy/clean distributions), reports per-tier empirical miss rates
// with 95% Wilson CI on both halves, and produces the Miss Rate vs Human Review
// Rate tradeoff curve on the held-out validation half.
func CalibrateRiskTriage(dataset []LabeledCandidate) CalibrationReport {
	if len(dataset) < 2 {
		return CalibrationReport{CalibrationSize: len(dataset)}
	}
	sorted := slices.Clone(dataset)
	slices.SortFunc(sorted, func(a, b LabeledCandidate) int {
		if a.IsBuggy != b.IsBuggy {
			if a.IsBuggy {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})

	var calib, valid []LabeledCandidate
	for i, item := range sorted {
		if i%2 == 0 {
			calib = append(calib, item)
		} else {
			valid = append(valid, item)
		}
	}

	tiers := []RiskTier{RiskLow, RiskMedium, RiskHigh, RiskCritical}
	evalTiers := func(items []LabeledCandidate) []TierCalibration {
		tot := make(map[RiskTier]int)
		bug := make(map[RiskTier]int)
		for _, it := range items {
			res := EvaluateRisk(it.Signals, DefaultTriagePolicy())
			tot[res.Tier]++
			if it.IsBuggy {
				bug[res.Tier]++
			}
		}
		out := make([]TierCalibration, 0, len(tiers))
		for _, t := range tiers {
			n, b := tot[t], bug[t]
			tc := TierCalibration{Tier: t, Total: n, Buggy: b}
			if n > 0 {
				tc.MissRate = float64(b) / float64(n)
				tc.CI95Low, tc.CI95High = wilsonCI95Runtime(b, n)
			}
			out = append(out, tc)
		}
		return out
	}

	policies := []struct {
		name string
		maxT RiskTier
	}{
		{"review_all", "none"},
		{"auto_low_only", RiskLow},
		{"auto_low_medium", RiskMedium},
		{"auto_up_to_high", RiskHigh},
		{"auto_all", RiskCritical},
	}

	curve := make([]TradeoffPoint, 0, len(policies))
	for _, p := range policies {
		pt := TradeoffPoint{
			PolicyName:  p.name,
			MaxAutoTier: p.maxT,
			Total:       len(valid),
		}
		pol := TriagePolicy{MaxAutoApproveTier: p.maxT}
		for _, it := range valid {
			res := EvaluateRisk(it.Signals, pol)
			if res.Decision == DecisionAutoApprove {
				pt.AutoApproved++
				if it.IsBuggy {
					pt.EscapedBugs++
				}
			} else {
				pt.HumanReviewed++
			}
		}
		if pt.Total > 0 {
			pt.HumanReviewRate = float64(pt.HumanReviewed) / float64(pt.Total)
			pt.OverallMissRate = float64(pt.EscapedBugs) / float64(pt.Total)
		}
		if pt.AutoApproved > 0 {
			pt.AutoMissRate = float64(pt.EscapedBugs) / float64(pt.AutoApproved)
			pt.AutoMissCI95Low, pt.AutoMissCI95High = wilsonCI95Runtime(pt.EscapedBugs, pt.AutoApproved)
		}
		curve = append(curve, pt)
	}

	return CalibrationReport{
		CalibrationSize: len(calib),
		ValidationSize:  len(valid),
		CalibByTier:     evalTiers(calib),
		ValidByTier:     evalTiers(valid),
		TradeoffCurve:   curve,
	}
}

// FormatCalibrationMarkdown renders the calibration & tradeoff curve report.
func FormatCalibrationMarkdown(rep CalibrationReport) string {
	if rep.ValidationSize == 0 {
		return "Insufficient observations for held-out calibration. Supply --trials or --audit-state.\n"
	}
	var b strings.Builder
	b.WriteString("# Residual Risk Triage Calibration & Tradeoff Curve\n\n")
	fmt.Fprintf(&b, "- Split: **%d** calibration items / **%d** held-out validation items\n\n", rep.CalibrationSize, rep.ValidationSize)

	writeTiers := func(title string, rows []TierCalibration) {
		fmt.Fprintf(&b, "## %s\n\n", title)
		b.WriteString("| Tier | Total | Buggy (Escaped) | Empirical Miss Rate | 95% Wilson CI |\n")
		b.WriteString("|---|---:|---:|---:|---|\n")
		for _, r := range rows {
			fmt.Fprintf(&b, "| `%s` | %d | %d | %.1f%% | [%.1f%%, %.1f%%] |\n",
				r.Tier, r.Total, r.Buggy, r.MissRate*100, r.CI95Low*100, r.CI95High*100)
		}
		b.WriteString("\n")
	}
	writeTiers("Calibration Half (50%)", rep.CalibByTier)
	writeTiers("Held-Out Validation Half (50%)", rep.ValidByTier)

	b.WriteString("## Miss Rate vs Human Review Rate Tradeoff Curve (Held-Out Validation)\n\n")
	b.WriteString("| Policy | Max Auto Tier | Human Review Rate | Auto-Approved | Escaped Bugs | Overall Miss Rate | Auto Miss Rate (95% CI) |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---|\n")
	for _, pt := range rep.TradeoffCurve {
		fmt.Fprintf(&b, "| `%s` | `%s` | %.1f%% (%d/%d) | %d | %d | %.1f%% | %.1f%% [%.1f%%, %.1f%%] |\n",
			pt.PolicyName, pt.MaxAutoTier, pt.HumanReviewRate*100, pt.HumanReviewed, pt.Total,
			pt.AutoApproved, pt.EscapedBugs, pt.OverallMissRate*100,
			pt.AutoMissRate*100, pt.AutoMissCI95Low*100, pt.AutoMissCI95High*100)
	}
	return b.String()
}

// AuditSummary aggregates completed sampling audits into an unbiased empirical
// miss-rate estimate with 95% Wilson CI.
type AuditSummary struct {
	SampledTotal     int     `json:"sampled_total"`
	CompletedTotal   int     `json:"completed_total"`
	PendingTotal     int     `json:"pending_total"`
	FailedAudits     int     `json:"failed_audits"`
	EmpiricalMissEst float64 `json:"empirical_miss_estimate"`
	CI95Low          float64 `json:"ci95_low"`
	CI95High         float64 `json:"ci95_high"`
}

// SummarizeAudits computes unbiased miss-rate calibration stats from workflow.State.Audits.
func SummarizeAudits(audits []workflow.AuditRecord) AuditSummary {
	var s AuditSummary
	s.SampledTotal = len(audits)
	for _, a := range audits {
		if !a.Completed {
			s.PendingTotal++
			continue
		}
		s.CompletedTotal++
		if !a.Passed {
			s.FailedAudits++
		}
	}
	if s.CompletedTotal > 0 {
		s.EmpiricalMissEst = float64(s.FailedAudits) / float64(s.CompletedTotal)
		s.CI95Low, s.CI95High = wilsonCI95Runtime(s.FailedAudits, s.CompletedTotal)
	}
	return s
}

// ShouldSampleAudit returns true with probability sampleRate using a stable
// hash of (repoID, artifactID, seed) so sampling is reproducible and unbiased.
func ShouldSampleAudit(repoID, artifactID string, sampleRate float64, seed int64) bool {
	if sampleRate <= 0 {
		return false
	}
	if sampleRate >= 1 {
		return true
	}
	h := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d", repoID, artifactID, seed)))
	u := binary.LittleEndian.Uint64(h[:8])
	frac := float64(u) / float64(^uint64(0))
	return frac < sampleRate
}

// MaybeSampleAudit appends EventAuditSampled when an auto-approved artifact is
// selected by the configured sampling rate.
func (c *Coordinator) MaybeSampleAudit(ctx context.Context, repoID, artifactID string, riskTier RiskTier, sampleRate float64, seed int64) (bool, error) {
	if !ShouldSampleAudit(repoID, artifactID, sampleRate, seed) {
		return false, nil
	}
	err := c.appendEvent(ctx, workflow.EventAuditSampled, workflow.AuditSampledPayload{
		RepoID:     repoID,
		ArtifactID: artifactID,
		RiskTier:   string(riskTier),
		SampleRate: sampleRate,
		Seed:       seed,
	})
	return err == nil, err
}

// RecordAudit records a human auditor's verdict for a sampled artifact.
func (c *Coordinator) RecordAudit(ctx context.Context, repoID, artifactID, auditor string, passed bool, note string) error {
	return c.appendEvent(ctx, workflow.EventAuditRecorded, workflow.AuditRecordedPayload{
		RepoID:     repoID,
		ArtifactID: artifactID,
		Auditor:    auditor,
		Passed:     passed,
		Note:       note,
	})
}

func wilsonCI95Runtime(successes, total int) (low, high float64) {
	if total <= 0 {
		return 0, 0
	}
	z := 1.959964
	p := float64(successes) / float64(total)
	n := float64(total)
	denom := 1 + z*z/n
	center := (p + z*z/(2*n)) / denom
	half := (z * math.Sqrt((p*(1-p)+z*z/(4*n))/n)) / denom
	return math.Max(0, center-half), math.Min(1, center+half)
}
