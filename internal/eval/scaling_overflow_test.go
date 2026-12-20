package eval

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
)

func TestCascadingScalingWorkspaceBaselinePassesAndV2Breaks(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	repos, coreV2Dir, topo, err := materializeScalingWorkspace(root, 8)
	if err != nil {
		t.Fatalf("materializeScalingWorkspace(8): %v", err)
	}
	if len(topo) != 8 {
		t.Fatalf("expected 8 repos, got %d", len(topo))
	}
	tDeps := transitiveDepsMap(topo)
	if len(tDeps["svc-01"]) < 3 {
		t.Fatalf("expected svc-01 to have >=3 transitive deps (core-idl, shared-sdk, domain-*), got %v", tDeps["svc-01"])
	}

	// Verify baseline builds & passes tests across all managed layers (shared-sdk, domain-ledger, domain-inventory, leaf services).
	for _, r := range topo[1:] {
		ups := make(map[string]string, len(tDeps[r.ID]))
		for _, dep := range tDeps[r.ID] {
			ups[dep] = repos[dep]
		}
		keys, err := gate.CaptureBaselinePassedTests(ctx, execution.Local{}, gate.OverlaySpec{
			TargetRepoID: r.ID,
			TargetDir:    repos[r.ID],
			UpstreamDirs: ups,
		}, gate.OverlayOptions{AcceptanceMode: true})
		if err != nil {
			t.Fatalf("baseline %s failed: %v", r.ID, err)
		}
		if len(keys) < 2 {
			t.Fatalf("expected >=2 baseline tests for %s, got %d", r.ID, len(keys))
		}
	}

	// Verify core-idl v2 breaks shared-sdk cleanly.
	rep, err := gate.RunPipeline(ctx, gate.Input{
		Backend:      execution.Local{},
		TargetRepoID: "shared-sdk",
		BaselineDir:  repos["shared-sdk"],
		CandidateDir: repos["shared-sdk"],
		UpstreamDirs: map[string]string{"core-idl": coreV2Dir},
	}, nil)
	if err != nil {
		t.Fatalf("RunPipeline: %v", err)
	}
	if rep.Passed {
		t.Fatal("expected core-idl v2 to break unadapted shared-sdk")
	}
}

func TestOverflowWorkspaceBaselinePassesAndScaleMetrics(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	repos, coreV2Dir, stats, err := materializeOverflowWorkspace(filepath.Join(root, "ws"))
	if err != nil {
		t.Fatalf("materializeOverflowWorkspace: %v", err)
	}
	t.Logf("overflow workspace: %d Go files, %d bytes (%.1f KiB)", stats.Files, stats.Bytes, float64(stats.Bytes)/1024.0)
	if stats.Files < 55 || stats.Bytes < 80_000 {
		t.Fatalf("expected >=55 Go files and >=80 KiB source, got %d files / %d bytes", stats.Files, stats.Bytes)
	}

	topo := overflowTopology()
	tDeps := transitiveDepsMap(topo)
	for _, r := range topo[1:] {
		ups := make(map[string]string, len(tDeps[r.ID]))
		for _, dep := range tDeps[r.ID] {
			ups[dep] = repos[dep]
		}
		keys, err := gate.CaptureBaselinePassedTests(ctx, execution.Local{}, gate.OverlaySpec{
			TargetRepoID: r.ID,
			TargetDir:    repos[r.ID],
			UpstreamDirs: ups,
		}, gate.OverlayOptions{AcceptanceMode: true})
		if err != nil {
			t.Fatalf("overflow baseline %s failed: %v", r.ID, err)
		}
		if len(keys) < 3 {
			t.Fatalf("expected >=3 passing baseline tests in %s, got %d", r.ID, len(keys))
		}
	}

	// Verify core-idl v2 breaks shared-sdk cleanly.
	rep, err := gate.RunPipeline(ctx, gate.Input{
		Backend:      execution.Local{},
		TargetRepoID: "shared-sdk",
		BaselineDir:  repos["shared-sdk"],
		CandidateDir: repos["shared-sdk"],
		UpstreamDirs: map[string]string{"core-idl": coreV2Dir},
	}, nil)
	if err != nil {
		t.Fatalf("RunPipeline: %v", err)
	}
	if rep.Passed {
		t.Fatal("expected core-idl v2 to break unadapted shared-sdk")
	}
}
