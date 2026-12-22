package changespec_test

import (
	"context"
	"testing"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

type recordingDocker struct {
	execution.Executor
	calls int
}

func (d *recordingDocker) Run(ctx context.Context, req execution.Request) (execution.Result, error) {
	d.calls++
	return d.Executor.Run(ctx, req)
}

func TestDockerSpecReference(t *testing.T) {
	docker, err := execution.NewDocker(t.Context(), execution.DockerConfig{})
	if err != nil {
		t.Skipf("local sandbox image unavailable: %v", err)
	}
	backend := &recordingDocker{Executor: docker}
	const task = "T02_billing_mandatory_tenant_header"
	path, err := verification.TaskSpecPath(task)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := changespec.LoadManifest(path)
	if err != nil {
		t.Fatal(err)
	}
	base, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cand, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(cand.Repos[multirepo.RepoBilling], multirepo.RevHeaderRequired, multirepo.RepoBilling); err != nil {
		t.Fatal(err)
	}
	if _, err := verification.ApplyReference(cand, task); err != nil {
		t.Fatal(err)
	}
	res, _, err := changespec.RunSpecModule(t.Context(), changespec.RunRequest{
		Backend: backend, Manifest: spec, Seed: 42, BaselineRepos: base.Repos, CandidateRepos: cand.Repos,
	})
	if err != nil {
		t.Fatal(err)
	}
	if backend.calls != 1 || res.Seed != 42 || !res.Passed || res.SamplesRun == 0 {
		t.Fatalf("Docker calls=%d, result=%+v", backend.calls, res)
	}
}
