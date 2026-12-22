//go:build ignore

// Supplement the deterministic corpus with the visibly accepted V-H5 trials.
// Run from the repository root after checking the reports with summarize_vh5.py.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"github.com/secacy/agent-harness/internal/eval"
	"github.com/secacy/agent-harness/internal/runtime"
)

const root = "docs/verification/eval_data"

func load(name string, out any) {
	raw, err := os.ReadFile(filepath.Join(root, name))
	if err != nil {
		panic(err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		panic(err)
	}
}

func main() {
	var matrix eval.FaultMatrixReport
	var original runtime.CalibrationReport
	load("fault_matrix/fault_detection_matrix.json", &matrix)
	load("triage/triage_calibration.json", &original)
	corpus := eval.CorpusTriageCandidates(matrix)
	if !reflect.DeepEqual(original, runtime.CalibrateRiskTriage(corpus)) {
		panic("corpus calibration mismatch")
	}
	var trials []runtime.LabeledCandidate
	for _, name := range []string{"vh5_deepseek", "vh5_qwen_flash"} {
		var rep eval.BenchmarkReport
		load(name+"/eval_report.json", &rep)
		if len(rep.Trials) != 27 {
			panic("incomplete trial set")
		}
		for _, t := range rep.Trials {
			if !t.AllPassed {
				continue
			}
			if !t.PostSpecEvaluated || t.PostSpecSamples == 0 || len(t.PostSpecFallback) != 0 || t.MaxNodeRounds == 0 {
				panic(fmt.Sprintf("missing evidence for %s/%s/%s/%d", name, t.TaskID, t.Arm, t.Repeat))
			}
			// Keep the fresh judge out of the features: it defines the label.
			trials = append(trials, runtime.LabeledCandidate{
				ID:      fmt.Sprintf("%s/%s/%s/%d", name, t.TaskID, t.Arm, t.Repeat),
				IsBuggy: !t.PostSpecPassed,
				Signals: runtime.RiskSignals{
					RepairRounds:          t.MaxNodeRounds,
					ExposedFixedExamples:  t.FeedbackExposures,
					HasApprovedChangeSpec: t.Arm == eval.ArmVerifySpecFreshSeed,
				},
			})
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(map[string]any{
		"agent_candidates": trials,
		"agent_only":       runtime.CalibrateRiskTriage(trials),
		"combined":         runtime.CalibrateRiskTriage(append(corpus, trials...)),
	}); err != nil {
		panic(err)
	}
}
