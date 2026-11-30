package execution

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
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

func TestPersistentGoCacheReadOnlyAcceptanceMode(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "workspace")
	trustedCache := filepath.Join(root, "trusted-gocache")
	for _, d := range []string{ws, trustedCache} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	entry := filepath.Join(trustedCache, "prewarmed.bin")
	if err := os.WriteFile(entry, make([]byte, 2048), 0o644); err != nil {
		t.Fatal(err)
	}
	d := &Docker{info: Info{Kind: KindDocker, Image: "sha256:" + strings.Repeat("a", 64), CPUs: 2, MemoryBytes: 2 << 30, Pids: 128}}
	args, err := d.createArgs(Request{
		Args:                      []string{"go", "test"},
		Directory:                 ws,
		ReadOnlyDirs:              []string{ws},
		PersistentGoCacheDir:      trustedCache,
		PersistentGoCacheReadOnly: true,
		PersistentGoCacheMaxBytes: 1024, // Must NOT clear a read-only trusted cache.
	})
	if err != nil {
		t.Fatalf("createArgs readonly cache: %v", err)
	}
	resolved, _ := filepath.EvalSymlinks(trustedCache)
	want := "type=bind,source=" + resolved + ",target=" + PersistentGoCacheMountTarget + ",readonly"
	if !slices.Contains(args, want) {
		t.Fatalf("expected readonly mount %q, got %v", want, args)
	}
	if _, err := os.Stat(entry); err != nil {
		t.Fatalf("readonly trusted cache must not be modified: %v", err)
	}
}

// TestDockerPersistentGoCacheBenchAndSecurity runs real Docker cold-vs-warm
// compilation benchmarks and generation->acceptance / cross-target cache
// poisoning isolation tests when HARNESS_DOCKER_GOCACHE_TEST=1 is set.
func TestDockerPersistentGoCacheBenchAndSecurity(t *testing.T) {
	if os.Getenv("HARNESS_DOCKER_GOCACHE_TEST") != "1" {
		t.Skip("set HARNESS_DOCKER_GOCACHE_TEST=1 to run real Docker GOCACHE benchmark and security cases")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	d, err := NewDocker(ctx, DockerConfig{
		Image: "sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd",
	})
	if err != nil {
		t.Fatalf("NewDocker: %v", err)
	}

	root := t.TempDir()
	ws := filepath.Join(root, "workspace")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	// Realistic stdlib-heavy package (net/http + encoding/json + crypto/tls) to measure real Go compile cache benefit.
	if err := os.WriteFile(filepath.Join(ws, "go.mod"), []byte("module example.com/cachebench\n\ngo 1.23\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "main.go"), []byte(`package cachebench
import (
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"net/http"
)
func Handle(w http.ResponseWriter, r *http.Request) {
	_ = tls.VersionTLS13
	sum := sha256.Sum256([]byte(r.URL.Path))
	_ = json.NewEncoder(w).Encode(map[string]any{"len": len(sum)})
}
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "main_test.go"), []byte(`package cachebench
import (
	"net/http/httptest"
	"testing"
)
func TestHandle(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/ok", nil)
	Handle(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status=%d", rec.Code)
	}
}
`), 0o644); err != nil {
		t.Fatal(err)
	}

	type benchResult struct {
		TmpfsColdMS       []float64 `json:"tmpfs_cold_ms"`
		PersistentColdMS  float64   `json:"persistent_cold_ms"`
		PersistentWarmMS  []float64 `json:"persistent_warm_ms"`
		CacheBytesAfter   int64     `json:"cache_bytes_after"`
		GenToAccBlocked   bool      `json:"gen_to_acceptance_poison_blocked"`
		ReadOnlyWriteFail bool      `json:"acceptance_readonly_write_blocked"`
		CrossTargetIsol   bool      `json:"cross_target_isolated"`
		QuotaResetOK      bool      `json:"quota_reset_before_next_run_ok"`
	}
	var out benchResult

	// 1. Tmpfs baseline (3 runs — every run is cold).
	for i := 0; i < 3; i++ {
		t0 := time.Now()
		res, err := d.Run(ctx, Request{
			Args:         []string{"go", "test", "-count=1", "./..."},
			Directory:    ws,
			ReadOnlyDirs: []string{ws},
		})
		ms := time.Since(t0).Seconds() * 1000
		if err != nil || res.ExitCode != 0 {
			t.Fatalf("tmpfs run %d failed: err=%v exit=%d stderr=%s", i, err, res.ExitCode, res.Stderr)
		}
		out.TmpfsColdMS = append(out.TmpfsColdMS, ms)
	}

	// 2. Per-target persistent GOCACHE (1 cold + 3 warm runs).
	genCache := filepath.Join(root, "gocache-target-a")
	if err := os.MkdirAll(genCache, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		t0 := time.Now()
		res, err := d.Run(ctx, Request{
			Args:                 []string{"go", "test", "-count=1", "./..."},
			Directory:            ws,
			ReadOnlyDirs:         []string{ws},
			PersistentGoCacheDir: genCache,
		})
		ms := time.Since(t0).Seconds() * 1000
		if err != nil || res.ExitCode != 0 {
			t.Fatalf("persistent run %d failed: err=%v exit=%d stderr=%s", i, err, res.ExitCode, res.Stderr)
		}
		if i == 0 {
			out.PersistentColdMS = ms
		} else {
			out.PersistentWarmMS = append(out.PersistentWarmMS, ms)
		}
	}
	_ = filepath.WalkDir(genCache, func(_ string, entry os.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			if info, e := entry.Info(); e == nil {
				out.CacheBytesAfter += info.Size()
			}
		}
		return nil
	})

	// 3. Security case S1: Generation-to-Acceptance cache poisoning isolation.
	// Generation container plants poison artifact in its writable genCache.
	res, err := d.Run(ctx, Request{
		Args:                 []string{"sh", "-c", "echo POISON > /var/cache/go-build/poison.marker && test -f /var/cache/go-build/poison.marker"},
		Directory:            ws,
		ReadOnlyDirs:         []string{ws},
		PersistentGoCacheDir: genCache,
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("plant poison marker failed: err=%v exit=%d stderr=%s", err, res.ExitCode, res.Stderr)
	}
	// Acceptance container uses fresh empty tmpfs cache -> must NOT see poison.marker.
	res, err = d.Run(ctx, Request{
		Args:         []string{"sh", "-c", "test ! -e /var/cache/go-build/poison.marker && test ! -e /tmp/go-cache/poison.marker"},
		Directory:    ws,
		ReadOnlyDirs: []string{ws},
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("acceptance fresh cache saw poison: err=%v exit=%d", err, res.ExitCode)
	}
	out.GenToAccBlocked = true

	// Acceptance container with read-only trusted cache -> cannot see genCache poison AND cannot write to cache.
	trustedCache := filepath.Join(root, "gocache-trusted-ro")
	if err := os.MkdirAll(trustedCache, 0o755); err != nil {
		t.Fatal(err)
	}
	res, err = d.Run(ctx, Request{
		Args:                      []string{"sh", "-c", "echo TAMPER > /var/cache/go-build/tamper.marker"},
		Directory:                 ws,
		ReadOnlyDirs:              []string{ws},
		PersistentGoCacheDir:      trustedCache,
		PersistentGoCacheReadOnly: true,
	})
	if err != nil || res.ExitCode == 0 {
		t.Fatalf("expected readonly cache write to fail, err=%v exit=%d", err, res.ExitCode)
	}
	out.ReadOnlyWriteFail = true

	// 4. Security case S2: Cross-target isolation (Target B cannot see Target A's poison marker).
	cacheB := filepath.Join(root, "gocache-target-b")
	if err := os.MkdirAll(cacheB, 0o755); err != nil {
		t.Fatal(err)
	}
	res, err = d.Run(ctx, Request{
		Args:                 []string{"sh", "-c", "test ! -e /var/cache/go-build/poison.marker"},
		Directory:            ws,
		ReadOnlyDirs:         []string{ws},
		PersistentGoCacheDir: cacheB,
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("target B saw target A poison: err=%v exit=%d", err, res.ExitCode)
	}
	out.CrossTargetIsol = true

	// 5. Security case S3: Quota enforcement (never clears mid-build; clears before next container starts).
	cacheQ := filepath.Join(root, "gocache-quota")
	if err := os.MkdirAll(cacheQ, 0o755); err != nil {
		t.Fatal(err)
	}
	// Run 1 writes 4 KiB while quota is 1 KiB -> succeeds mid-build (no mid-build deletion).
	res, err = d.Run(ctx, Request{
		Args:                      []string{"sh", "-c", "dd if=/dev/zero of=/var/cache/go-build/big.bin bs=1024 count=4 2>/dev/null && test -f /var/cache/go-build/big.bin"},
		Directory:                 ws,
		ReadOnlyDirs:              []string{ws},
		PersistentGoCacheDir:      cacheQ,
		PersistentGoCacheMaxBytes: 1024,
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("quota write run failed: err=%v exit=%d stderr=%s", err, res.ExitCode, res.Stderr)
	}
	// Run 2 starts -> pre-start quota check clears big.bin before container starts.
	res, err = d.Run(ctx, Request{
		Args:                      []string{"sh", "-c", `test -z "$(ls -A /var/cache/go-build)"`},
		Directory:                 ws,
		ReadOnlyDirs:              []string{ws},
		PersistentGoCacheDir:      cacheQ,
		PersistentGoCacheMaxBytes: 1024,
	})
	entries, readErr := os.ReadDir(cacheQ)
	if err != nil || res.ExitCode != 0 || readErr != nil || len(entries) != 0 {
		t.Fatalf("quota pre-start reset did not clear cacheQ: err=%v exit=%d stdout=%q stderr=%q hostEntries=%d readErr=%v", err, res.ExitCode, string(res.Stdout), string(res.Stderr), len(entries), readErr)
	}
	out.QuotaResetOK = true

	raw, _ := json.MarshalIndent(out, "", "  ")
	t.Logf("M3_DOCKER_RESULT=%s", string(raw))
	if outPath := os.Getenv("HARNESS_DOCKER_GOCACHE_OUT"); outPath != "" {
		if err := os.WriteFile(outPath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write result: %v", err)
		}
	}
}
