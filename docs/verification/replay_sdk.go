//go:build ignore

// Reproduce the SDK repair gate with and without migrated downstream services.
// Run from the repository root with go run docs/verification/replay_sdk.go.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/eval"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	backend, err := execution.NewDocker(ctx, execution.DockerConfig{})
	check(err)
	tmp, err := os.MkdirTemp("", "sdk-replay-")
	check(err)
	defer os.RemoveAll(tmp)
	base, err := multirepo.MaterializeBaseline(filepath.Join(tmp, "baseline"))
	check(err)
	results := map[string]map[string]changespec.SpecRunResult{}
	for _, id := range []string{"T01", "T10"} {
		task, ok := eval.FindTask(id)
		if !ok {
			panic(id)
		}
		path, err := verification.TaskSpecPath(task.ID)
		check(err)
		m, err := changespec.LoadManifest(path)
		check(err)
		ref, err := multirepo.MaterializeBaseline(filepath.Join(tmp, id))
		check(err)
		check(task.ApplyExternalChanges(ref))
		_, err = verification.ApplyReference(ref, task.ID)
		check(err)
		partial := maps.Clone(base.Repos)
		partial[multirepo.RepoIDL] = ref.Repos[multirepo.RepoIDL]
		partial[multirepo.RepoSDK] = ref.Repos[multirepo.RepoSDK]
		results[id] = map[string]changespec.SpecRunResult{}
		for _, state := range []string{"sdk_only", "all_migrated"} {
			repos := partial
			if state == "all_migrated" {
				repos = ref.Repos
			}
			res, _, err := changespec.RunSpecModule(ctx, changespec.RunRequest{
				Backend: backend, Manifest: m, Mode: "repair", RepoScope: multirepo.RepoSDK,
				BaselineRepos: base.Repos, CandidateRepos: repos, Seed: 1097, Samples: 6,
			})
			check(err)
			if res.SamplesRun == 0 {
				panic(fmt.Sprintf("no SDK samples for %s", id))
			}
			results[id][state] = res
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	check(enc.Encode(results))
}
