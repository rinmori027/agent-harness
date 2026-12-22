package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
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
	// Control commands never bootstrap a ChangeSet and status never creates state.
	if err := runCLI(ctx, []string{"cancel", "--spec", specPath, "--reason", "smoke test"}); err == nil {
		t.Fatal("cancel before any run must fail instead of creating a ChangeSet")
	}
	if err := runCLI(ctx, []string{"status", "--state", stateDir}); err == nil {
		t.Fatal("status on a missing ChangeSet must fail")
	}
	if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
		t.Fatalf("control commands must not create the state dir, stat err=%v", err)
	}

	// Bootstrap through the execution path, then cancel through the control plane.
	coord, err := runtime.Open(ctx, spec, runtime.Options{Backend: execution.Local{}, SkipCacheWarm: true})
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	_ = coord.Close()
	if err := runCLI(ctx, []string{"cancel", "--spec", specPath, "--reason", "smoke test"}); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if err := runCLI(ctx, []string{"status", "--state", stateDir, "--json"}); err != nil {
		t.Fatalf("status: %v", err)
	}
}

func TestCLI_VerificationSpecAuditReviewAndTriage(t *testing.T) {
	ctx := context.Background()

	// 1. harness spec render & approve on a copy of T02 changespec.
	srcSpec, err := verification.TaskSpecPath("T02_billing_mandatory_tenant_header")
	if err != nil {
		t.Fatal(err)
	}
	m, err := changespec.LoadManifest(srcSpec)
	if err != nil {
		t.Fatal(err)
	}
	copySpec := filepath.Join(t.TempDir(), "changespec.json")
	m.ModuleDir = m.ResolvedModuleDir()
	m.Approved = false
	if err := changespec.SaveManifest(copySpec, m); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(ctx, []string{"spec", "render", "--changespec", copySpec}); err != nil {
		t.Fatalf("spec render: %v", err)
	}
	if err := runCLI(ctx, []string{"spec", "approve", "--changespec", copySpec, "--by", "reviewer-1", "--unsafe-local"}); err != nil {
		t.Fatalf("spec approve: %v", err)
	}

	m.Clauses[0].Kind = changespec.KindPreserve
	if err := changespec.SaveManifest(copySpec, m); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(ctx, []string{"spec", "approve", "--changespec", copySpec, "--unsafe-local"}); err == nil {
		t.Fatal("approved failing baseline check")
	}
	if m, err := changespec.LoadManifest(copySpec); err != nil || m.Approved {
		t.Fatal("failed check must not approve")
	}
	// 2. harness review --show-evidence & harness audit list/record on a bootstrapped ChangeSet.
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(t.TempDir(), "state")
	csSpec := runtime.ChangeSetSpec{
		ID:       "cs-cli-ver",
		StateDir: stateDir,
		Repos: []runtime.RepoSource{
			{ID: multirepo.RepoIDL, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoIDL]},
			{ID: multirepo.RepoSDK, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoSDK]},
		},
	}
	csPath := filepath.Join(t.TempDir(), "cs.json")
	rawCS, _ := json.MarshalIndent(csSpec, "", "  ")
	if err := os.WriteFile(csPath, rawCS, 0o644); err != nil {
		t.Fatal(err)
	}
	coord, err := runtime.Open(ctx, csSpec, runtime.Options{Backend: execution.Local{}, SkipCacheWarm: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.MaybeSampleAudit(ctx, multirepo.RepoSDK, "art-sdk-demo", runtime.RiskLow, 1.0, 1); err != nil {
		t.Fatal(err)
	}
	_ = coord.Close()

	if err := runCLI(ctx, []string{"review", "--spec", csPath, "--repo", multirepo.RepoSDK, "--show-evidence"}); err != nil {
		t.Fatalf("review --show-evidence: %v", err)
	}
	if err := runCLI(ctx, []string{"audit", "list", "--spec", csPath}); err != nil {
		t.Fatalf("audit list: %v", err)
	}
	if err := runCLI(ctx, []string{"audit", "record", "--spec", csPath, "--repo", multirepo.RepoSDK, "--pass", "--auditor", "alice", "--note", "verified clean"}); err != nil {
		t.Fatalf("audit record: %v", err)
	}

	// 3. harness eval --triage
	triageOut := filepath.Join(t.TempDir(), "triage")
	if err := runCLI(ctx, []string{"eval", "--triage", "--out", triageOut, "--unsafe-local"}); err != nil {
		t.Fatalf("eval --triage: %v", err)
	}
	if _, err := os.Stat(filepath.Join(triageOut, "triage_calibration.md")); err != nil {
		t.Fatalf("missing triage_calibration.md: %v", err)
	}
}
