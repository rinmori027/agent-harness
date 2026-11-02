//go:build darwin || linux

package execution

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A Docker CLI can launch a transport/helper process. Canceling only the CLI
// must not allow that child to perform work after the call has returned.
func TestDockerCancellationStopsCLIProcessGroup(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("requires Unix process groups")
	}
	for _, stage := range []string{"control", "attach"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			ready, late, pid := filepath.Join(dir, "ready"), filepath.Join(dir, "late"), filepath.Join(dir, "pid")
			release := filepath.Join(dir, "release")
			t.Setenv("HARNESS_DOCKER_CHILD_RELEASE", release)
			t.Setenv("HARNESS_DOCKER_CHILD_READY", ready)
			t.Setenv("HARNESS_DOCKER_CHILD_LATE", late)
			t.Setenv("HARNESS_DOCKER_CHILD_PID", pid)
			binary := filepath.Join(dir, "docker-double")
			script := `#!/bin/sh
case "$1" in
create) printf fake-container; exit 0 ;;
rm) exit 0 ;;
info|start)
 /bin/sh -c 'printf "%s" "$$" > "$HARNESS_DOCKER_CHILD_PID"; : > "$HARNESS_DOCKER_CHILD_READY"; while [ ! -f "$HARNESS_DOCKER_CHILD_RELEASE" ]; do sleep 0.01; done; : > "$HARNESS_DOCKER_CHILD_LATE"' >/dev/null 2>&1 &
 wait
 ;;
*) exit 2 ;;
esac
`
			if err := os.WriteFile(binary, []byte(script), 0755); err != nil {
				t.Fatal(err)
			}
			// Clean up the exact test child even when testing a broken baseline.
			t.Cleanup(func() {
				if b, err := os.ReadFile(pid); err == nil {
					if n, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
						_ = syscall.Kill(n, syscall.SIGKILL)
					}
				}
			})
			d := &Docker{binary: binary, info: Info{Kind: KindDocker, Image: "sha256:test", CPUs: 1, MemoryBytes: 64 << 20, Pids: 32}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				if stage == "control" {
					_, err := d.control(ctx, "info")
					done <- err
				} else {
					_, err := d.Run(ctx, Request{Directory: dir, ReadOnlyDirs: []string{dir}, Args: []string{"go", "version"}})
					done <- err
				}
			}()
			until := time.Now().Add(15 * time.Second)
			for {
				if _, err := os.Stat(ready); err == nil {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("CLI exited before helper readiness: %v", err)
				default:
				}
				if time.Now().After(until) {
					t.Fatal("CLI helper did not start")
				}
				time.Sleep(5 * time.Millisecond)
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal("cancellation cause lost", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("canceled CLI did not return")
			}
			if err := os.WriteFile(release, nil, 0600); err != nil {
				t.Fatal(err)
			}
			time.Sleep(500 * time.Millisecond)
			if _, err := os.Stat(late); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("Docker CLI helper continued work after cancellation", err)
			}
		})
	}
}

func TestDockerControlSuccessStopsRemainingCLIHelper(t *testing.T) {
	dir := t.TempDir()
	ready, late := filepath.Join(dir, "ready"), filepath.Join(dir, "late")
	release := filepath.Join(dir, "release")
	t.Setenv("HARNESS_DOCKER_CHILD_RELEASE", release)
	t.Setenv("HARNESS_DOCKER_CHILD_READY", ready)
	t.Setenv("HARNESS_DOCKER_CHILD_LATE", late)
	binary := filepath.Join(dir, "docker-double")
	script := `#!/bin/sh
/bin/sh -c ': > "$HARNESS_DOCKER_CHILD_READY"; while [ ! -f "$HARNESS_DOCKER_CHILD_RELEASE" ]; do sleep 0.01; done; : > "$HARNESS_DOCKER_CHILD_LATE"' >/dev/null 2>&1 &
while [ ! -f "$HARNESS_DOCKER_CHILD_READY" ]; do sleep 0.01; done
printf completed
`
	if err := os.WriteFile(binary, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	d := &Docker{binary: binary}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	output, err := d.control(ctx, "info")
	if err != nil || string(output) != "completed" {
		t.Fatal(string(output), err)
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if _, err := os.Stat(late); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("Docker CLI left a helper running after successful exit", err)
	}
}
