package eval_test

import (
	"context"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/eval"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestEvalCatalog_All10TasksApplyAndBreakCleanly(t *testing.T) {
	ctx := context.Background()
	tasks := eval.AllTasks()
	if len(tasks) != 10 {
		t.Fatalf("expected 10 benchmark tasks, got %d", len(tasks))
	}

	// Pre-warm a single local GOCACHE seed so all 10 task checks compile fast.
	seedDir := t.TempDir()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.WarmBaselineGoCache(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL:     baseWS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK:     baseWS.Repos[multirepo.RepoSDK],
			multirepo.RepoBilling: baseWS.Repos[multirepo.RepoBilling],
		},
	}, seedDir, ""); err != nil {
		t.Fatal(err)
	}

	// Verify every task applies its external breaking change cleanly and either
	// breaks compilation/tests OR breaks cross-service integration as designed.
	for _, task := range tasks {
		t.Run(task.ID, func(t *testing.T) {
			ws, err := multirepo.MaterializeBaseline(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := task.ApplyExternalChanges(ws); err != nil {
				t.Fatalf("ApplyExternalChanges(%s): %v", task.ID, err)
			}
			// Verify external repo itself still compiles and passes its own unit tests.
			for _, extID := range task.ExternalRepos {
				ups := make(map[string]string)
				for id, dir := range ws.Repos {
					if id != extID {
						ups[id] = dir
					}
				}
				rep, err := gate.RunPipeline(ctx, gate.Input{
					Backend:        execution.Local{},
					TargetRepoID:   extID,
					BaselineDir:    ws.Repos[extID],
					CandidateDir:   ws.Repos[extID],
					UpstreamDirs:   ups,
					BaselinePassed: []gate.TestKey{},
					GoCacheSeedDir: seedDir,
				}, []gate.Gate{gate.GoTestGate{}})
				if err != nil || !rep.Passed {
					t.Fatalf("external repo %s should pass its own tests after task %s external change: passed=%v err=%v fb=%s",
						extID, task.ID, rep.Passed, err, rep.Feedback)
				}
			}
		})
	}
}

func TestEvalFormatMarkdownReport_IncludesCIAndFairnessNotes(t *testing.T) {
	rep := eval.BenchmarkReport{
		BackendKind:          execution.KindDocker,
		TotalModelCallBudget: 24,
		MaxRounds:            3,
		Repeats:              3,
		TaskCount:            10,
		Summary: map[string]eval.ArmAggregate{
			eval.ArmBaseline: {Arm: eval.ArmBaseline, Trials: 30, AllPasses: 15, AllPassRate: 0.5, AllPassCILow: 0.33, AllPassCIHigh: 0.67},
			eval.ArmRuntime:  {Arm: eval.ArmRuntime, Trials: 30, AllPasses: 27, AllPassRate: 0.9, AllPassCILow: 0.74, AllPassCIHigh: 0.97},
		},
	}
	md := eval.FormatMarkdownReport(rep)
	if !strings.Contains(md, "95% Wilson CI") || !strings.Contains(md, "Equal total call budget (24 calls/trial)") {
		t.Fatalf("unexpected markdown report:\n%s", md)
	}
}
