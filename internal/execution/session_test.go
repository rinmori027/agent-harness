package execution_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/execution"
)

func TestDockerSession_WarmSeedAndFastReuse(t *testing.T) {
	ctx := context.Background()
	docker, err := execution.NewDocker(ctx, execution.DockerConfig{})
	if err != nil {
		t.Skipf("Docker unavailable (%v); skipping Docker session test", err)
	}

	// Create a small Go module to compile & test inside the session.
	modDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(modDir, "go.mod"), []byte("module example.com/sess\n\ngo 1.26\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(modDir, "math.go"), []byte("package sess\n\nfunc Add(a, b int) int { return a + b }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(modDir, "math_test.go"), []byte("package sess\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) { if Add(1, 2) != 3 { t.Fatal(\"bad\") } }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Pre-warm a trusted GoCacheSeedDir once.
	seedDir := t.TempDir()
	warmRes, err := docker.Run(ctx, execution.Request{
		Args:                 []string{"go", "test", "-vet=all", "-count=1", "./..."},
		Directory:            modDir,
		ReadOnlyDirs:         []string{modDir},
		PersistentGoCacheDir: seedDir,
	})
	if err != nil || warmRes.ExitCode != 0 {
		t.Fatalf("warm cache failed: exit=%d err=%v stderr=%s", warmRes.ExitCode, err, warmRes.Stderr)
	}

	// 2. Verify GoCacheSeedDir is strictly read-only to a fresh container (cannot poison seed!).
	poisonRes, err := docker.Run(ctx, execution.Request{
		Args:           []string{"/bin/sh", "-c", "touch " + execution.GoCacheSeedMountTarget + "/poisoned"},
		Directory:      modDir,
		ReadOnlyDirs:   []string{modDir},
		GoCacheSeedDir: seedDir,
	})
	if err != nil {
		t.Fatalf("poison check execution error: %v", err)
	}
	if poisonRes.ExitCode == 0 {
		t.Fatal("expected write to GoCacheSeedMountTarget to fail with read-only fs")
	}
	if _, statErr := os.Stat(filepath.Join(seedDir, "poisoned")); !os.IsNotExist(statErr) {
		t.Fatal("host seed cache was modified by container!")
	}

	// 3. Open a persistent Docker Session seeded from seedDir and run two commands.
	sess, err := execution.OpenSession(ctx, docker, execution.SessionSpec{
		Directory:      modDir,
		ReadOnlyDirs:   []string{modDir},
		GoCacheSeedDir: seedDir,
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() {
		if cerr := sess.Close(ctx); cerr != nil {
			t.Errorf("Session.Close: %v", cerr)
		}
	}()

	t0 := time.Now()
	r1, err := sess.Exec(ctx, []string{"go", "test", "-vet=all", "-json", "-count=1", "./..."}, 4<<20)
	d1 := time.Since(t0)
	if err != nil || r1.ExitCode != 0 || !strings.Contains(string(r1.Stdout), `"Action":"pass"`) {
		t.Fatalf("Exec 1 failed: exit=%d err=%v out=%s errOut=%s", r1.ExitCode, err, r1.Stdout, r1.Stderr)
	}

	// Edit host file on bind-mounted workspace -> session sees it immediately and compiles fast!
	if err := os.WriteFile(filepath.Join(modDir, "math.go"), []byte("package sess\n\nfunc Add(a, b int) int { return a + b + 0 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t1 := time.Now()
	r2, err := sess.Exec(ctx, []string{"go", "test", "-vet=all", "-json", "-count=1", "./..."}, 4<<20)
	d2 := time.Since(t1)
	if err != nil || r2.ExitCode != 0 {
		t.Fatalf("Exec 2 failed: exit=%d err=%v stderr=%s", r2.ExitCode, err, r2.Stderr)
	}
	t.Logf("Docker Session timings with GoCacheSeedDir: exec1=%v exec2=%v", d1, d2)
}
