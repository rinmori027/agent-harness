package eval

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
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

func TestCalibrationJoinsOnlySampledCompletedArtifacts(t *testing.T) {
	dir := t.TempDir()
	j, err := workflow.OpenFileJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	store, err := cas.NewLocalFSStore(filepath.Join(dir, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	sig := runtime.RiskSignals{DiffLines: 39, ChangedFiles: 3, CoverageRatio: .76, RepairRounds: 2}
	ref, err := runtime.StoreEvidenceBundle(t.Context(), store, runtime.EvidenceBundle{ChangeSetID: "change", RepoID: "svc", ArtifactID: "artifact", Signals: sig, AuditSampled: true})
	if err != nil {
		t.Fatal(err)
	}
	add := func(kind workflow.EventType, p any) {
		t.Helper()
		ev, err := workflow.NewEvent(kind, p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := j.Append(t.Context(), ev); err != nil {
			t.Fatal(err)
		}
	}
	add(workflow.EventChangeSetCreated, workflow.ChangeSetCreatedPayload{ChangeSetID: "change", TopoOrder: []string{"svc"}, Nodes: []workflow.NodeInitSpec{{RepoID: "svc", Kind: workflow.KindAgentManaged}}})
	add(workflow.EventNodeStarted, workflow.NodeStartedPayload{RepoID: "svc", Attempt: 1})
	add(workflow.EventAuditSampled, workflow.AuditSampledPayload{RepoID: "svc", ArtifactID: "artifact", SampleRate: .1})
	add(workflow.EventNodeVerified, workflow.NodeVerifiedPayload{RepoID: "svc", ArtifactID: "artifact", Attempt: 1, EvidenceBundleRef: ref})
	add(workflow.EventAuditRecorded, workflow.AuditRecordedPayload{RepoID: "svc", ArtifactID: "other", Passed: true})
	if rows, err := AuditCandidates(t.Context(), dir); err != nil || len(rows) != 0 {
		t.Fatalf("pending or unrelated audit included: %v %v", rows, err)
	}
	add(workflow.EventAuditRecorded, workflow.AuditRecordedPayload{RepoID: "svc", ArtifactID: "artifact", Passed: false})
	if rows, err := AuditCandidates(t.Context(), dir); err != nil || len(rows) != 1 || !rows[0].IsBuggy || rows[0].Signals != sig {
		t.Fatalf("incorrect audit evidence: %v %v", rows, err)
	}
}
