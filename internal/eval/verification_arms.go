package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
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
			EnableTestEditGate:       true,
			CheckMutationSensitivity: true,
			EnableLeakScanGate:       true,
			JudgeOnlyFrozenTests:     true,
			TrackFeedbackExposure:    true,
		}
	case ArmVerifySpecFreshSeed:
		vc := &runtime.VerificationConfig{
			EnableTestEditGate:       true,
			CheckMutationSensitivity: true,
			EnableLeakScanGate:       true,
			JudgeOnlyFrozenTests:     true,
			TrackFeedbackExposure:    true,
			EnableRiskTriage:         true,
			AuditSampleRate:          0.10,
		}
		if p, err := verification.TaskSpecPath(taskID); err == nil {
			vc.ChangeSpecPath = p
		}
		return vc
	default:
		return nil
	}
}

// TrialCandidates keeps the independent post-run judgment exclusively as
// the label. Earlier trial logs do not contain coverage or diff measurements.
func TrialCandidates(source string, rep BenchmarkReport) []runtime.LabeledCandidate {
	var rows []runtime.LabeledCandidate
	for _, t := range rep.Trials {
		if !t.AllPassed || !t.PostSpecEvaluated || t.PostSpecSamples <= 0 || t.PostSpecError != "" || len(t.PostSpecFallback) > 0 || t.MaxNodeRounds <= 0 {
			continue
		}
		sig := runtime.RiskSignals{RepairRounds: t.MaxNodeRounds, ExposedFixedExamples: t.FeedbackExposures, HasApprovedChangeSpec: t.ApprovedSpec}
		rows = append(rows, runtime.LabeledCandidate{ID: fmt.Sprintf("%s/%s/%s/%d", source, t.TaskID, t.Arm, t.Repeat), Signals: sig, IsBuggy: !t.PostSpecPassed})
	}
	return rows
}

// AuditCandidates joins completed audit labels to the original evidence,
// even if a later attempt has already superseded the audited artifact.
func AuditCandidates(ctx context.Context, dir string) ([]runtime.LabeledCandidate, error) {
	events, err := workflow.ReadJournalSnapshot(dir)
	if err != nil {
		return nil, err
	}
	store, err := cas.NewLocalFSStore(filepath.Join(dir, "cas"))
	if err != nil {
		return nil, err
	}
	type key struct{ repo, art string }
	refs := map[key]string{}
	var st workflow.State
	for _, ev := range events {
		st, _, err = workflow.Apply(st, ev)
		if err != nil {
			return nil, err
		}
		if ev.Type != workflow.EventNodeVerified && ev.Type != workflow.EventUnitCompleted {
			continue
		}
		for id, n := range st.Nodes {
			if n.Status == workflow.StatusVerified && n.EvidenceBundleRef != "" {
				refs[key{id, n.ActiveArtifactID}] = n.EvidenceBundleRef
			}
		}
	}
	var rows []runtime.LabeledCandidate
	for _, a := range st.Audits {
		k := key{a.RepoID, a.ArtifactID}
		if !a.Completed || a.SampleRate <= 0 || refs[k] == "" {
			continue
		}
		evidence, err := runtime.LoadEvidenceBundle(ctx, store, refs[k])
		if err != nil {
			return nil, err
		}
		if evidence.ChangeSetID != st.ChangeSetID || evidence.RepoID != k.repo || evidence.ArtifactID != k.art || !evidence.AuditSampled {
			continue
		}
		rows = append(rows, runtime.LabeledCandidate{ID: st.ChangeSetID + "/" + k.repo + "/" + k.art, Signals: evidence.Signals, IsBuggy: !a.Passed})
		delete(refs, k)
	}
	return rows, nil
}

func RunTriageCalibration(ctx context.Context, reports, states string) (runtime.CalibrationReport, error) {
	var dataset []runtime.LabeledCandidate
	for _, path := range strings.Split(reports, ",") {
		if path == "" {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return runtime.CalibrationReport{}, err
		}
		var rep BenchmarkReport
		if err := json.Unmarshal(raw, &rep); err != nil {
			return runtime.CalibrationReport{}, err
		}
		dataset = append(dataset, TrialCandidates(filepath.Clean(path), rep)...)
	}
	for _, dir := range strings.Split(states, ",") {
		if dir == "" {
			continue
		}
		rows, err := AuditCandidates(ctx, dir)
		if err != nil {
			return runtime.CalibrationReport{}, err
		}
		dataset = append(dataset, rows...)
	}
	seen := map[string]bool{}
	for _, row := range dataset {
		if seen[row.ID] {
			return runtime.CalibrationReport{}, fmt.Errorf("duplicate triage candidate %s", row.ID)
		}
		seen[row.ID] = true
	}
	return runtime.CalibrateRiskTriage(dataset), nil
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
