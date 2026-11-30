package execution

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestDockerCreateArgsPersistentGoCache(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "workspace")
	cacheA := filepath.Join(root, "gocache-a")
	cacheB := filepath.Join(root, "gocache-b")
	for _, d := range []string{ws, cacheA, cacheB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(ws, "go.mod"), []byte("module example.com/t\ngo 1.23\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	d := &Docker{info: Info{Kind: KindDocker, Image: "sha256:" + strings.Repeat("a", 64), CPUs: 2, MemoryBytes: 2 << 30, Pids: 128}}

	// Without PersistentGoCacheDir: default tmpfs GOCACHE=/tmp/go-cache.
	argsDefault, err := d.createArgs(Request{Args: []string{"go", "test"}, Directory: ws, ReadOnlyDirs: []string{ws}})
	if err != nil {
		t.Fatalf("createArgs default: %v", err)
	}
	if !slices.Contains(argsDefault, "GOCACHE=/tmp/go-cache") {
		t.Fatalf("expected default GOCACHE=/tmp/go-cache, got %v", argsDefault)
	}

	// With PersistentGoCacheDir: mounted rw at /var/cache/go-build, workspace remains ro.
	argsCache, err := d.createArgs(Request{
		Args:                 []string{"go", "test"},
		Directory:            ws,
		ReadOnlyDirs:         []string{ws},
		PersistentGoCacheDir: cacheA,
	})
	if err != nil {
		t.Fatalf("createArgs persistent cache: %v", err)
	}
	if !slices.Contains(argsCache, "GOCACHE="+PersistentGoCacheMountTarget) {
		t.Fatalf("expected GOCACHE=%s, got %v", PersistentGoCacheMountTarget, argsCache)
	}
	resolvedA, _ := filepath.EvalSymlinks(cacheA)
	wantMount := "type=bind,source=" + resolvedA + ",target=" + PersistentGoCacheMountTarget
	if !slices.Contains(argsCache, wantMount) {
		t.Fatalf("missing cache bind mount %q in %v", wantMount, argsCache)
	}
	// Workspace mount must remain readonly.
	resolvedWS, _ := filepath.EvalSymlinks(ws)
	wantWS := "type=bind,source=" + resolvedWS + ",target=/workspace/workspace,readonly"
	if !slices.Contains(argsCache, wantWS) {
		t.Fatalf("workspace mount not readonly: %v", argsCache)
	}

	// Cross-target isolation: cacheB must produce a distinct mount source.
	argsCacheB, err := d.createArgs(Request{
		Args:                 []string{"go", "test"},
		Directory:            ws,
		ReadOnlyDirs:         []string{ws},
		PersistentGoCacheDir: cacheB,
	})
	if err != nil {
		t.Fatalf("createArgs cacheB: %v", err)
	}
	if slices.Contains(argsCacheB, wantMount) {
		t.Fatalf("target B must not mount target A's cache")
	}
}

func TestPersistentGoCacheRejectsOverlapAndSymlink(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "workspace")
	sub := filepath.Join(ws, "cache")
	realCache := filepath.Join(root, "real-cache")
	linkCache := filepath.Join(root, "link-cache")
	for _, d := range []string{ws, sub, realCache} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(realCache, linkCache); err != nil {
		t.Fatal(err)
	}

	d := &Docker{info: Info{Kind: KindDocker, Image: "sha256:" + strings.Repeat("a", 64), CPUs: 2, MemoryBytes: 2 << 30, Pids: 128}}

	// Overlap with workspace must be rejected.
	if _, err := d.createArgs(Request{Args: []string{"go", "test"}, Directory: ws, ReadOnlyDirs: []string{ws}, PersistentGoCacheDir: sub}); err == nil {
		t.Fatalf("expected overlap rejection for cache inside workspace")
	}
	if _, err := d.createArgs(Request{Args: []string{"go", "test"}, Directory: ws, ReadOnlyDirs: []string{ws}, PersistentGoCacheDir: root}); err == nil {
		t.Fatalf("expected overlap rejection for parent containing workspace")
	}
	// Symlink cache dir must be rejected.
	if _, err := d.createArgs(Request{Args: []string{"go", "test"}, Directory: ws, ReadOnlyDirs: []string{ws}, PersistentGoCacheDir: linkCache}); err == nil {
		t.Fatalf("expected symlink rejection")
	}
}

func TestPersistentGoCacheQuotaEnforcement(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "workspace")
	cache := filepath.Join(root, "gocache")
	for _, d := range []string{ws, cache} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Seed cache with 2 KiB file, quota 1 KiB -> must clear before container create.
	big := filepath.Join(cache, "entry.bin")
	if err := os.WriteFile(big, make([]byte, 2048), 0o644); err != nil {
		t.Fatal(err)
	}
	d := &Docker{info: Info{Kind: KindDocker, Image: "sha256:" + strings.Repeat("a", 64), CPUs: 2, MemoryBytes: 2 << 30, Pids: 128}}
	if _, err := d.createArgs(Request{
		Args:                      []string{"go", "test"},
		Directory:                 ws,
		ReadOnlyDirs:              []string{ws},
		PersistentGoCacheDir:      cache,
		PersistentGoCacheMaxBytes: 1024,
	}); err != nil {
		t.Fatalf("createArgs quota reset: %v", err)
	}
	if _, err := os.Stat(big); !os.IsNotExist(err) {
		t.Fatalf("expected oversized cache entry to be cleared, stat err=%v", err)
	}
}
