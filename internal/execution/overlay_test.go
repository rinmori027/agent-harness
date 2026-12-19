package execution

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestDockerCreateArgs_NamedReadOnlyMountsGoWorkAndGoModCache(t *testing.T) {
	root := t.TempDir()
	// Two repos intentionally sharing basename "epoch-1" to prove named mounts prevent collisions.
	targetDir := filepath.Join(root, "order-svc", "epoch-1")
	upSDKDir := filepath.Join(root, "platform-sdk", "epoch-1")
	upIDLDir := filepath.Join(root, "platform-idl", "epoch-1")
	for _, d := range []string{targetDir, upSDKDir, upIDLDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "go.mod"), []byte("module example.com/m\n\ngo 1.25.0\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	goWorkDir := filepath.Join(root, "overlay")
	if err := os.MkdirAll(goWorkDir, 0o755); err != nil {
		t.Fatal(err)
	}
	goWorkFile := filepath.Join(goWorkDir, "go.work")
	if err := os.WriteFile(goWorkFile, []byte("go 1.25.0\n\nuse (\n\t/workspace/order-svc\n\t/workspace/platform-sdk\n\t/workspace/platform-idl\n)\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	modCache := filepath.Join(root, "gomodcache")
	if err := os.MkdirAll(modCache, 0o755); err != nil {
		t.Fatal(err)
	}
	goCache := filepath.Join(root, "gocache")
	if err := os.MkdirAll(goCache, 0o755); err != nil {
		t.Fatal(err)
	}

	d := &Docker{info: Info{Kind: KindDocker, Image: "sha256:test", CPUs: 2, MemoryBytes: 1 << 30, Pids: 64}}
	args, err := d.createArgs(Request{
		Args:      []string{"go", "test", "./..."},
		Directory: targetDir,
		ReadOnlyMounts: []ReadOnlyMount{
			{Name: "order-svc", HostDir: targetDir},
			{Name: "platform-sdk", HostDir: upSDKDir},
			{Name: "platform-idl", HostDir: upIDLDir},
		},
		GoWorkFile:                goWorkFile,
		ReadOnlyGoModCacheDir:     modCache,
		PersistentGoCacheDir:      goCache,
		PersistentGoCacheReadOnly: true,
	})
	if err != nil {
		t.Fatalf("createArgs failed: %v", err)
	}

	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--network=none",
		"--read-only",
		"--workdir /workspace/order-svc",
		"target=/workspace/order-svc,readonly",
		"target=/workspace/platform-sdk,readonly",
		"target=/workspace/platform-idl,readonly",
		"target=" + GoWorkMountTarget + ",readonly",
		"target=" + ReadOnlyGoModCacheMountTarget + ",readonly",
		"target=" + PersistentGoCacheMountTarget + ",readonly",
		"GOWORK=" + GoWorkMountTarget,
		"GOMODCACHE=" + ReadOnlyGoModCacheMountTarget,
		"GOCACHE=" + PersistentGoCacheMountTarget,
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected createArgs to contain %q\nfull args: %s", want, joined)
		}
	}
	if slices.Contains(args, "GOWORK=off") {
		t.Fatalf("GOWORK=off must not be set when GoWorkFile is provided")
	}
}

func TestDockerCreateArgs_RejectsUnsafeMountsAndGoWork(t *testing.T) {
	root := t.TempDir()
	wsDir := filepath.Join(root, "ws")
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	d := &Docker{info: Info{Kind: KindDocker, Image: "sha256:test", CPUs: 2, MemoryBytes: 1 << 30, Pids: 64}}

	// 1. Unsafe mount name with path traversal.
	if _, err := d.createArgs(Request{
		Args:           []string{"go", "version"},
		Directory:      wsDir,
		ReadOnlyMounts: []ReadOnlyMount{{Name: "../escape", HostDir: wsDir}},
	}); err == nil {
		t.Fatal("expected error for path-traversal mount name")
	}

	// 2. Symlink go.work must be rejected.
	realWork := filepath.Join(root, "real.work")
	if err := os.WriteFile(realWork, []byte("go 1.25.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	symWork := filepath.Join(root, "sym.work")
	if err := os.Symlink(realWork, symWork); err != nil {
		t.Fatal(err)
	}
	if _, err := d.createArgs(Request{
		Args:           []string{"go", "version"},
		Directory:      wsDir,
		ReadOnlyMounts: []ReadOnlyMount{{Name: "ws", HostDir: wsDir}},
		GoWorkFile:     symWork,
	}); err == nil {
		t.Fatal("expected error for symlink GoWorkFile")
	}

	// 3. GoWorkFile overlapping inside workspace must be rejected.
	insideWork := filepath.Join(wsDir, "go.work")
	if err := os.WriteFile(insideWork, []byte("go 1.25.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.createArgs(Request{
		Args:           []string{"go", "version"},
		Directory:      wsDir,
		ReadOnlyMounts: []ReadOnlyMount{{Name: "ws", HostDir: wsDir}},
		GoWorkFile:     insideWork,
	}); err == nil {
		t.Fatal("expected error for GoWorkFile inside workspace")
	}
	_ = os.Remove(insideWork)

	// 4. ReadOnlyGoModCacheDir overlapping PersistentGoCacheDir must be rejected.
	shared := filepath.Join(root, "shared-cache")
	if err := os.MkdirAll(shared, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := d.createArgs(Request{
		Args:                  []string{"go", "version"},
		Directory:             wsDir,
		ReadOnlyMounts:        []ReadOnlyMount{{Name: "ws", HostDir: wsDir}},
		PersistentGoCacheDir:  shared,
		ReadOnlyGoModCacheDir: shared,
	}); err == nil {
		t.Fatal("expected error for overlapping GOCACHE and GOMODCACHE")
	}
}

func TestDockerOverlay_ReadOnlyUpstreamWriteBlocked(t *testing.T) {
	ctx := context.Background()
	d, err := NewDocker(ctx, DockerConfig{})
	if err != nil {
		t.Skipf("Docker unavailable (%v); skipping live container read-only enforcement test", err)
	}
	root := t.TempDir()
	wsDir := filepath.Join(root, "order-svc")
	upDir := filepath.Join(root, "platform-sdk")
	for _, dir := range []string{wsDir, upDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "marker.txt"), []byte("immutable\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	goWorkFile := filepath.Join(root, "go.work")
	if err := os.WriteFile(goWorkFile, []byte("go 1.25.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := d.Run(ctx, Request{
		Args: []string{"sh", "-c", "echo poison >> /workspace/platform-sdk/marker.txt"},
		Directory: wsDir,
		ReadOnlyMounts: []ReadOnlyMount{
			{Name: "order-svc", HostDir: wsDir},
			{Name: "platform-sdk", HostDir: upDir},
		},
		GoWorkFile: goWorkFile,
	})
	if err != nil {
		t.Fatalf("unexpected infra error: %v", err)
	}
	if res.ExitCode == 0 {
		t.Fatal("expected write to read-only upstream mount to fail inside container")
	}
	raw, _ := os.ReadFile(filepath.Join(upDir, "marker.txt"))
	if string(raw) != "immutable\n" {
		t.Fatalf("upstream marker modified: %q", string(raw))
	}
}
