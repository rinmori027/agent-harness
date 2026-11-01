package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/task"
)

func TestP3AdmissionRecordsUnsupportedRatherThanChangingProfile(t *testing.T) {
	root := t.TempDir()
	target := task.Target{ID: "p3-synthetic", ProfileID: "p3-unregistered", BuildConfig: "default", Repository: task.Snapshot{Directory: root, SHA256: strings.Repeat("0", 64)}, Specification: task.Specification{Path: filepath.Join(root, "spec.md"), SHA256: strings.Repeat("1", 64)}}
	path := filepath.Join(root, "target.json")
	if err := writeJSON(path, target); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run(context.Background(), []string{"admission", path, filepath.Join(root, "unused-output")}, &out); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Supported bool   `json:"supported"`
		Error     string `json:"error"`
	}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || got.Supported || got.Error != "unsupported rpcx profile: p3-unregistered" {
		t.Fatalf("unsupported result lost: %s %v", out.String(), err)
	}
	target.ProfileID = ""
	b, _ := json.Marshal(target)
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"admission", path, root}, &out); err == nil {
		t.Fatal("malformed target was recorded as a profile refusal")
	}
}

func TestP3SnapshotRejectsLinksAndBindsModes(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "value.txt")
	if err := os.WriteFile(path, []byte("fixed"), 0600); err != nil {
		t.Fatal(err)
	}
	var first, second bytes.Buffer
	if err := run(context.Background(), []string{"snapshot", root}, &first); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"snapshot", root}, &second); err != nil {
		t.Fatal(err)
	}
	if first.String() == second.String() {
		t.Fatal("mode changed without changing snapshot identity")
	}
	if err := os.Symlink(path, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"snapshot", root}, &second); err == nil {
		t.Fatal("link accepted as frozen regular data")
	}
}

func TestP3ReferenceDeadlineIncludesDockerInitialization(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	workspace := filepath.Join(root, "workspace")
	for _, dir := range []string{bin, workspace} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate a hung daemon before any Docker create command exists.
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\nexec /bin/sleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	started := time.Now()
	var out bytes.Buffer
	err := check(context.Background(), checkConfig{Workspace: workspace, Kind: "test", TimeoutSecs: 1}, filepath.Join(root, "evidence"), &out)
	if err == nil || !strings.Contains(err.Error(), "deadline exceeded") || time.Since(started) > 4*time.Second {
		t.Fatalf("backend initialization escaped request deadline: %v after %s", err, time.Since(started))
	}
}

// This uses only synthetic local materials, never a held-out input or model.
func TestP3DockerReferenceKeepsFailedResultsAndResources(t *testing.T) {
	if os.Getenv("HARNESS_DOCKER_TEST") != "1" {
		t.Skip("explicit Docker integration opt-in")
	}
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	if err := os.Mkdir(workspace, 0700); err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string]string{"go.mod": "module p3synthetic\n\ngo 1.23.0\n", "value.go": "package p3synthetic\nconst Value = 1\n", "value_test.go": "package p3synthetic\nimport \"testing\"\nfunc TestValue(t *testing.T) { if Value != 2 { t.Fatal(\"counterexample\") } }\n"} {
		if err := os.WriteFile(filepath.Join(workspace, path), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var out bytes.Buffer
	c := checkConfig{Workspace: workspace, Kind: "test", TimeoutSecs: 90}
	output := filepath.Join(root, "negative")
	if err := check(context.Background(), c, output, &out); err != nil {
		t.Fatal(err)
	}
	var report checkReport
	if err := readJSON(filepath.Join(output, "report.json"), &report); err != nil {
		t.Fatal(err)
	}
	if report.Passed || report.Result.ExitCode != 1 || !report.Resources.Stopped || report.InputSHA256 != report.AfterSHA256 || !bytes.Contains(report.Result.Stdout, []byte("counterexample")) || len(report.Resources.Commands) != 1 {
		t.Fatalf("lost failed reference/resource evidence: %+v", report)
	}
	if err := auditCheck(context.Background(), output, new(bytes.Buffer)); err != nil {
		t.Fatalf("known failed reference was not independently auditable: %v", err)
	}
	if err := check(context.Background(), c, output, &out); err == nil {
		t.Fatal("existing evidence directory was reused")
	}
	if err := os.WriteFile(filepath.Join(workspace, "value.go"), []byte("package p3synthetic\nconst Value = 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	output = filepath.Join(root, "positive")
	if err := check(context.Background(), c, output, &out); err != nil {
		t.Fatal(err)
	}
	report = checkReport{}
	if err := readJSON(filepath.Join(output, "report.json"), &report); err != nil || !report.Passed || !report.Resources.Stopped || report.InputSHA256 != report.AfterSHA256 {
		t.Fatalf("positive verification failed: %+v %v", report, err)
	}
	if err := auditCheck(context.Background(), output, new(bytes.Buffer)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(output, "stdout.log"), []byte("forged pass"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := auditCheck(context.Background(), output, new(bytes.Buffer)); err == nil {
		t.Fatal("mutated reference execution log accepted")
	}
}
