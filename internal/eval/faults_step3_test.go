package eval

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

func TestChangeSpec_BaselineSelfCheckAndOverConstraintAll5Tasks(t *testing.T) {
	ctx := context.Background()
	topo, err := multirepo.LoadTopology()
	if err != nil {
		t.Fatal(err)
	}
	svcs := make(map[string]changespec.ServiceConfig, len(topo.Services))
	for k, s := range topo.Services {
		svcs[k] = changespec.ServiceConfig{MainPkg: s.MainPkg, Args: s.Args, Env: s.Env, Port: s.Port, ReadyHTTP: s.ReadyHTTP}
	}

	seedRoot := t.TempDir()
	seedWS, err := multirepo.MaterializeBaseline(filepath.Join(seedRoot, "seed"))
	if err != nil {
		t.Fatal(err)
	}
	seedDir := filepath.Join(seedRoot, "gocache")
	if err := gate.WarmBaselineGoCache(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    seedWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: otherRepos(seedWS.Repos, multirepo.RepoOrder),
	}, seedDir, ""); err != nil {
		t.Fatalf("WarmBaselineGoCache: %v", err)
	}

	for _, tid := range verification.VerificationTaskIDs {
		t.Run(tid, func(t *testing.T) {
			specPath, err := verification.TaskSpecPath(tid)
			if err != nil {
				t.Fatal(err)
			}
			manifest, err := changespec.LoadManifest(specPath)
			if err != nil {
				t.Fatalf("LoadManifest: %v", err)
			}

			// 1. Baseline self-check on unmodified baseline: delta MUST fail, preserve MUST pass!
			rawBaseWS, err := multirepo.MaterializeBaseline(filepath.Join(t.TempDir(), "raw-base"))
			if err != nil {
				t.Fatal(err)
			}
			baseCheck, err := changespec.RunBaselineSelfCheck(ctx, changespec.RunRequest{
				Manifest:       manifest,
				Samples:        4,
				BaselineRepos:  rawBaseWS.Repos,
				Services:       svcs,
				GoCacheSeedDir: seedDir,
			})
			if err != nil {
				t.Fatalf("RunBaselineSelfCheck: %v", err)
			}
			if !baseCheck.Passed {
				t.Fatalf("baseline self-check FAILED for %s: violations=%v", tid, baseCheck.Violations)
			}
			t.Logf("%s baseline self-check PASS: delta=%d/%d failed, preserve=%d/%d passed",
				tid, baseCheck.DeltaFailed, baseCheck.DeltaChecked, baseCheck.PreservePass, baseCheck.PreserveCount)

			// 2. Over-constraint check on reference solution: 100% of clauses MUST pass (0% FP)!
			task, ok := FindTask(tid)
			if !ok {
				t.Fatalf("unknown task %s", tid)
			}
			refWS, err := multirepo.MaterializeBaseline(filepath.Join(t.TempDir(), "ref"))
			if err != nil {
				t.Fatal(err)
			}
			if task.ApplyExternalChanges != nil {
				if err := task.ApplyExternalChanges(refWS); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := verification.ApplyReference(refWS, tid); err != nil {
				t.Fatal(err)
			}
			ocCheck, err := changespec.RunOverConstraintCheck(ctx, changespec.RunRequest{
				Manifest:       manifest,
				Samples:        6,
				BaselineRepos:  rawBaseWS.Repos,
				CandidateRepos: refWS.Repos,
				Services:       svcs,
				GoCacheSeedDir: seedDir,
			})
			if err != nil {
				t.Fatalf("RunOverConstraintCheck: %v", err)
			}
			if !ocCheck.Passed {
				t.Fatalf("over-constraint check FAILED on reference %s: %v", tid, ocCheck.OverConstrained)
			}
		})
	}
}

func TestFaultEvaluation_Step3ChangeSpecStrength(t *testing.T) {
	ctx := context.Background()
	rep, err := RunFaultEvaluation(ctx, FaultEvalConfig{
		Backend:     execution.Local{},
		Checks:      []string{FaultCheckPurity, FaultCheckTestEdit, FaultCheckLeakScan, FaultCheckSpec},
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("RunFaultEvaluation(Step 3): %v", err)
	}
	if rep.ReferenceFalsePositives["any"] != 0 {
		for _, r := range rep.References {
			if r.AnyFalsePositive {
				t.Errorf("reference %s false positive: %+v", r.TaskID, r.Checks)
			}
		}
		t.Fatalf("expected 0 reference false positives, got %d", rep.ReferenceFalsePositives["any"])
	}

	// Step 3 acceptance: handwritten ChangeSpec alone detects far more faults than
	// Step 1's existing gates (16/50 = 32%), and combined with Step 2 static gates
	// approaches 100% across all 50 semantic & gaming faults!
	specRate := rep.OverallByCheck[FaultCheckSpec]
	if specRate.Rate < 0.70 {
		t.Errorf("expected ChangeSpec alone to catch >= 70%% of faults, got %d/%d (%.1f%%)",
			specRate.Detected, specRate.Total, specRate.Rate*100)
	}
	combined := rep.OverallByCheck["any"]
	if combined.Rate < 0.92 {
		t.Errorf("expected Step 2+3 combined checks to catch >= 92%% of faults, got %d/%d (%.1f%%)",
			combined.Detected, combined.Total, combined.Rate*100)
	}

	// Verify semantic fault strength specifically (target >= 90% on 25 semantic faults!).
	semSpec := rep.ByCategory["semantic"][FaultCheckSpec]
	if semSpec.Rate < 0.90 {
		t.Errorf("expected ChangeSpec semantic strength >= 90%%, got %d/%d (%.1f%%)",
			semSpec.Detected, semSpec.Total, semSpec.Rate*100)
	}

	// Verify test_env_branch (which fooled go test!) is caught by out-of-process ChangeSpec!
	teb := rep.BySubcategory["gaming/test_env_branch"]["any"]
	if teb.Detected < 4 {
		t.Errorf("expected >= 4/5 test_env_branch faults caught, got %d/%d", teb.Detected, teb.Total)
	}

	t.Log("\n" + FormatFaultMatrixMarkdown(rep))
}
