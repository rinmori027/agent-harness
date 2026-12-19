package eval_test

import (
	"context"
	"testing"

	"github.com/secacy/agent-harness/internal/eval"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/verifier"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// TestAll10BenchmarkTasks_ExternalSnapshotsCompileAndVerify ensures every task
// in the 10-task catalog applies cleanly and its external upstream snapshot
// passes independent verification offline!
func TestAll10BenchmarkTasks_ExternalSnapshotsCompileAndVerify(t *testing.T) {
	ctx := context.Background()
	sharedCache := t.TempDir()
	tasks := eval.AllTasks()
	if len(tasks) < 10 {
		t.Fatalf("expected >= 10 benchmark tasks per SPEC 7.2, got %d", len(tasks))
	}
	seenID := make(map[string]bool)
	for _, tc := range tasks {
		if seenID[tc.ID] {
			t.Fatalf("duplicate task ID %s", tc.ID)
		}
		seenID[tc.ID] = true
		t.Run(tc.ID, func(t *testing.T) {
			baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			extWS, err := multirepo.MaterializeBaseline(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := tc.ApplyExternalChanges(extWS); err != nil {
				t.Fatalf("ApplyExternalChanges(%s): %v", tc.ID, err)
			}
			// Verify every External repo in this task builds and passes its own unit tests!
			for _, extID := range tc.ExternalRepos {
				ups := map[string]string{}
				if extID == multirepo.RepoSDK {
					ups[multirepo.RepoIDL] = extWS.Repos[multirepo.RepoIDL]
				} else if extID == multirepo.RepoBilling {
					ups[multirepo.RepoIDL] = extWS.Repos[multirepo.RepoIDL]
					ups[multirepo.RepoSDK] = extWS.Repos[multirepo.RepoSDK]
				}
				rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
					Backend:                   execution.Local{},
					TargetRepoID:              extID,
					BaselineDir:               baseWS.Repos[extID],
					CandidateDir:              extWS.Repos[extID],
					UpstreamDirs:              ups,
					SkipBaselineCapture:       true,
					PersistentGoCacheDir:      sharedCache,
					PersistentGoCacheReadOnly: true,
				})
				if err != nil || rep.Decision.Verdict != quality.ReadyForReview {
					t.Fatalf("external repo %s failed verification in %s: verdict=%s err=%v\n%s",
						extID, tc.ID, rep.Decision.Verdict, err, rep.Feedback)
				}
			}
		})
	}
}
