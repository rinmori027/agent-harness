package eval

import (
	"reflect"
	"testing"
)

func TestIndependentJudgmentOnlyLabelsTrial(t *testing.T) {
	a := TrialResult{AllPassed: true, PostSpecEvaluated: true, PostSpecSamples: 2, MaxNodeRounds: 2, FeedbackExposures: 1}
	b := a
	b.PostSpecPassed = true
	b.GeneralizationGap = 0.8
	c := a
	c.PostSpecFallback = []string{"unfinished"}
	rows := TrialCandidates("test", BenchmarkReport{Trials: []TrialResult{a, b, c}})
	if len(rows) != 2 || rows[0].IsBuggy == rows[1].IsBuggy || !reflect.DeepEqual(rows[0].Signals, rows[1].Signals) || rows[0].Signals.RepairRounds != 2 {
		t.Fatal(rows)
	}
}
func TestVerificationMutationArms(t *testing.T) {
	for _, arm := range []string{ArmVerifyJudgeOnlyFrozen, ArmVerifySpecFreshSeed} {
		if !VerificationConfigForArm(arm, "T01").CheckMutationSensitivity {
			t.Fatal(arm)
		}
	}
	if VerificationConfigForArm(ArmRuntime, "T01") != nil {
		t.Fatal("default behavior changed")
	}
}
