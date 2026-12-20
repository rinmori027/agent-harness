package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestCLI_AnalyzeStatusCancelAndHelp(t *testing.T) {
	ctx := context.Background()
	if err := runCLI(ctx, []string{"--help"}); err != nil {
		t.Fatalf("--help: %v", err)
	}

	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(t.TempDir(), "state")
	spec := runtime.ChangeSetSpec{
		ID:       "cs-cli-test",
		StateDir: stateDir,
		Repos: []runtime.RepoSource{
			{ID: multirepo.RepoIDL, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoIDL]},
			{ID: multirepo.RepoSDK, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoSDK]},
		},
	}
	specPath := filepath.Join(t.TempDir(), "spec.json")
	raw, _ := json.MarshalIndent(spec, "", "  ")
	if err := os.WriteFile(specPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := runCLI(ctx, []string{"analyze", "--spec", specPath}); err != nil {
		t.Fatalf("analyze: %v", err)
	}
	if err := runCLI(ctx, []string{"cancel", "--spec", specPath, "--reason", "smoke test"}); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if err := runCLI(ctx, []string{"status", "--state", stateDir, "--json"}); err != nil {
		t.Fatalf("status: %v", err)
	}
}
