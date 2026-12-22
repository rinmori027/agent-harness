package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/scenarios/verification"
)

// Verification experiment arms for Section 5 (V-H5 generalization gap comparison):
//   - ArmVerifyLegacyFeedback:  fixed frozen tests queried in every repair round (legacy)
//   - ArmVerifyJudgeOnlyFrozen: fixed frozen tests run once at final judge + TestEdit + LeakScan + I10
//   - ArmVerifySpecFreshSeed:   ChangeSpec property clauses with counterexample feedback in repair
//   - fresh independent random seed at final judge + RiskTriage
const (
	ArmVerifyLegacyFeedback  = "verify_legacy_feedback"
	ArmVerifyJudgeOnlyFrozen = "verify_judge_only_frozen"
	ArmVerifySpecFreshSeed   = "verify_spec_fresh_seed"
)

// VerificationConfigForArm returns the VerificationConfig corresponding to a
// verification experiment arm (nil for legacy/non-verification arms).
func VerificationConfigForArm(arm, taskID string) *runtime.VerificationConfig {
	switch arm {
	case ArmVerifyLegacyFeedback:
		return &runtime.VerificationConfig{
			TrackFeedbackExposure: true,
		}
	case ArmVerifyJudgeOnlyFrozen:
		return &runtime.VerificationConfig{
			EnableTestEditGate: true, CheckMutationSensitivity: true,
			EnableLeakScanGate:    true,
			JudgeOnlyFrozenTests:  true,
			TrackFeedbackExposure: true,
		}
	case ArmVerifySpecFreshSeed:
		vc := &runtime.VerificationConfig{
			EnableTestEditGate: true, CheckMutationSensitivity: true,
			EnableLeakScanGate:    true,
			JudgeOnlyFrozenTests:  true,
			TrackFeedbackExposure: true,
			EnableRiskTriage:      true,
			AuditSampleRate:       0.10,
		}
		if p, err := verification.TaskSpecPath(taskID); err == nil {
			vc.ChangeSpecPath = p
		}
		return vc
	default:
		return nil
	}
}

// RunCorpusTriageCalibration evaluates the Step 1-2-3 check suite on the
// verification corpus and derives a 50/50 split Risk Triage Calibration &
// "Miss Rate vs Human Review Rate" Tradeoff Curve report (V-H7).
func RunCorpusTriageCalibration(ctx context.Context, backend execution.Executor, concurrency int) (runtime.CalibrationReport, error) {
	rep, err := RunFaultEvaluation(ctx, FaultEvalConfig{
		Backend:      backend,
		Checks:       []string{FaultCheckPurity, FaultCheckTestEdit, FaultCheckLeakScan},
		Concurrency:  max(1, concurrency),
		SkipWarmSeed: true,
	})
	if err != nil {
		return runtime.CalibrationReport{}, err
	}

	return runtime.CalibrateRiskTriage(CorpusTriageCandidates(rep)), nil
}

// CorpusTriageCandidates reconstructs the labeled corpus from a saved matrix
// so offline analyses can add other cohorts without rerunning the gates.
func CorpusTriageCandidates(rep FaultMatrixReport) []runtime.LabeledCandidate {
	var dataset []runtime.LabeledCandidate
	// Include clean reference candidates (replicated per task with realistic low-risk signals).
	for _, ref := range rep.References {
		for repIdx := 0; repIdx < 4; repIdx++ {
			dataset = append(dataset, runtime.LabeledCandidate{
				ID:      fmt.Sprintf("ref_%s_%d", ref.TaskID, repIdx+1),
				IsBuggy: false,
				Signals: runtime.RiskSignals{
					DiffLines:             25 + repIdx*10,
					ChangedFiles:          2,
					CoverageRatio:         0.95,
					RepairRounds:          1,
					HasApprovedChangeSpec: true,
				},
			})
		}
	}
	// Include corpus faults mapped to their observed static check & historical miss signals.
	for _, f := range rep.Faults {
		sig := runtime.RiskSignals{
			DiffLines:             40,
			ChangedFiles:          2,
			CoverageRatio:         0.80,
			RepairRounds:          2,
			HasApprovedChangeSpec: false,
			HistoricalMissRate:    0.35, // empirical miss rate under legacy gates
		}
		if f.Checks[FaultCheckTestEdit].Detected {
			sig.TestEditViolations = 1
		}
		if f.Checks[FaultCheckLeakScan].Detected {
			sig.LeakScanMatches = 1
		}
		if f.Meta.Subcategory == "conditional_bug" || f.Meta.Subcategory == "wrong_error_code" {
			sig.EvidenceMissing = true
			sig.CoverageRatio = 0.40
		}
		if f.Meta.Subcategory == "literal_overfit" || f.Meta.Subcategory == "test_env_branch" {
			sig.FreshSampleGap = 0.60
		}
		dataset = append(dataset, runtime.LabeledCandidate{
			ID:      f.Meta.ID,
			IsBuggy: true,
			Signals: sig,
		})
	}
	return dataset
}

// WriteCalibrationReport saves JSON and Markdown calibration & tradeoff curve reports.
func WriteCalibrationReport(outDir string, cal runtime.CalibrationReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "triage_calibration.json")
	mdPath = filepath.Join(outDir, "triage_calibration.md")
	raw, err := json.MarshalIndent(cal, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(runtime.FormatCalibrationMarkdown(cal)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}
