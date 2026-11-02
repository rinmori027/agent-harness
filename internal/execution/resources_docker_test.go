package execution

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOwnedDockerConcurrentCommandCleanup(t *testing.T) {
	d := dockerForTest(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	policy, err := d.ResourcePolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if output := os.Getenv("HARNESS_RECOVERY_ARTIFACTS"); output != "" {
		if err := os.MkdirAll(output, 0700); err != nil {
			t.Fatal(err)
		}
		root, err = os.MkdirTemp(output, "owned-concurrent-")
		if err != nil {
			t.Fatal(err)
		}
	}
	root, _ = filepath.EvalSymlinks(root)
	registry := ResourceRegistry{SchemaVersion: 1, CampaignID: "parallel", PlanSHA256: strings.Repeat("a", 64), Policy: policy}
	if err := CreateResourceRegistry(root, registry); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0755); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for n := range 4 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			o := ResourceOwner{Root: root, Registry: registry, TargetID: "target", RunID: fmt.Sprintf("run-%d", n), RunDirectory: fmt.Sprintf("targets/target/runs/run-%d", n)}
			result, err := d.Run(ctx, Request{Directory: source, ReadOnlyDirs: []string{source}, Args: []string{"sh", "-c", "sleep 0.2; printf concurrent"}, Owner: &o})
			if err != nil || result.ExitCode != 0 || string(result.Stdout) != "concurrent" {
				t.Error(result, err)
			}
		}(n)
	}
	wg.Wait()
	entries, err := ReadResources(root, registry)
	if err != nil || len(entries) != 4 {
		t.Fatal(entries, err)
	}
	for _, e := range entries {
		if e.Removed == nil {
			t.Fatal("concurrent command left an unconfirmed resource", e.Intent.CommandID)
		}
	}
	r, err := d.ReconcileResources(ctx, root, registry, false)
	if err != nil || !r.Stopped {
		t.Fatal(r, err)
	}
	if err := publishResource(filepath.Join(root, "evidence.json"), r); err != nil {
		t.Fatal(err)
	}
	t.Log("concurrent owned command evidence:", root)
}

// Inject a control-plane outage through this test's private CLI wrapper after a
// real owned container has exited. The daemon itself is never stopped or
// reconfigured, and recovery removes only the container bound by this registry.
func TestOwnedDockerControlOutageThenExactRecovery(t *testing.T) {
	d := dockerForTest(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	policy, err := d.ResourcePolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if output := os.Getenv("HARNESS_RECOVERY_ARTIFACTS"); output != "" {
		if err := os.MkdirAll(output, 0700); err != nil {
			t.Fatal(err)
		}
		root, err = os.MkdirTemp(output, "owned-outage-")
		if err != nil {
			t.Fatal(err)
		}
	}
	root, _ = filepath.EvalSymlinks(root)
	registry := ResourceRegistry{SchemaVersion: 1, CampaignID: "postp3-outage", PlanSHA256: strings.Repeat("c", 64), Policy: policy}
	if err := CreateResourceRegistry(root, registry); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancelCleanup := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancelCleanup()
		if _, err := d.ReconcileResources(cleanup, root, registry, true); err != nil {
			t.Error("test-owned cleanup failed", err)
		}
	}()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0755); err != nil {
		t.Fatal(err)
	}
	wrapper := filepath.Join(root, "docker-outage-wrapper")
	flag := filepath.Join(root, "control-unavailable")
	t.Setenv("HARNESS_POSTP3_REAL_DOCKER", d.binary)
	t.Setenv("HARNESS_POSTP3_CONTROL_FLAG", flag)
	script := `#!/bin/sh
if [ -f "$HARNESS_POSTP3_CONTROL_FLAG" ]; then
 printf 'injected post-start control outage\n' >&2
 exit 1
fi
cmd="$1"
if [ "$cmd" = --context ]; then cmd="$3"; fi
"$HARNESS_POSTP3_REAL_DOCKER" "$@"
code=$?
if [ "$cmd" = start ]; then : > "$HARNESS_POSTP3_CONTROL_FLAG"; fi
exit "$code"
`
	if err := os.WriteFile(wrapper, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	faulty := *d
	faulty.binary = wrapper
	guard := NewResourceGuard(&faulty)
	owner := ResourceOwner{Root: root, Registry: registry, TargetID: "target", RunID: "run-one", RunDirectory: "targets/target/runs/run-one"}
	req := Request{Directory: source, ReadOnlyDirs: []string{source}, Args: []string{"sh", "-c", "printf real-owned-outage"}, Owner: &owner}
	result, observed := guard.Run(ctx, req)
	if !errors.Is(observed, ErrResourcesUnknown) || result.ContainerID == "" || string(result.Stdout) != "real-owned-outage" {
		t.Fatal("injected outage did not retain execution/resource uncertainty", result, observed)
	}
	entries, err := ReadResources(root, registry)
	if err != nil || len(entries) != 1 || entries[0].Created == nil || entries[0].Removed != nil {
		t.Fatal("outage lost creation provenance or claimed removal", entries, err)
	}
	if _, err := guard.Run(ctx, req); !errors.Is(err, ErrResourcesUnknown) {
		t.Fatal("failed generation admitted more Docker work", err)
	}
	before, beforeErr := d.ReconcileResources(ctx, root, registry, false)
	if !errors.Is(beforeErr, ErrResourcesUnknown) || before.Stopped || len(before.Commands) != 1 || before.Commands[0].ContainerID != result.ContainerID || before.Commands[0].State != "present" {
		t.Fatal("restored real control failed to identify exact owned container", before, beforeErr)
	}
	cleaned, err := d.ReconcileResources(ctx, root, registry, true)
	if err != nil || !cleaned.Stopped || len(cleaned.Commands) != 1 || cleaned.Commands[0].ContainerID != result.ContainerID || cleaned.Commands[0].State != "removed" {
		t.Fatal("exact owned cleanup failed", cleaned, err)
	}
	after, err := d.ReconcileResources(ctx, root, registry, false)
	if err != nil || !after.Stopped || after.Commands[0].State != "absent" {
		t.Fatal("post-cleanup absence not confirmed", after, err)
	}
	if err := publishResource(filepath.Join(root, "outage-evidence.json"), struct {
		ObservedError string         `json:"observed_error"`
		ContainerID   string         `json:"container_id"`
		Before        ResourceReport `json:"before"`
		Cleaned       ResourceReport `json:"cleaned"`
		After         ResourceReport `json:"after"`
	}{observed.Error(), result.ContainerID, before, cleaned, after}); err != nil {
		t.Fatal(err)
	}
	t.Log("real owned outage/recovery evidence:", root)
}
