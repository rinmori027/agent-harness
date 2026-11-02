package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStepDeadlineIncludesCapabilityDiscovery(t *testing.T) {
	f := newStepFixture(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()
	f.config.Model.Endpoint = server.URL + "/chat/completions"
	f.config.Deadline = time.Now().UTC().Add(150 * time.Millisecond)
	f.write(t)
	parent, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out, errout bytes.Buffer
	started := time.Now()
	code := run(parent, []string{"step", "--config", f.path}, &out, &errout)
	elapsed := time.Since(started)
	if code == 0 || !strings.Contains(errout.String(), "deadline exceeded") || elapsed > 700*time.Millisecond {
		t.Fatalf("discovery escaped absolute deadline: code=%d elapsed=%s error=%s", code, elapsed, errout.String())
	}
	if f.posts.Load() != 0 {
		t.Fatal("deadline failure generated model requests")
	}
}

func TestStepExpiredDeadlineStopsBeforeWorkspaceTraversal(t *testing.T) {
	f := newStepFixture(t)
	// A forbidden leaf proves that traversal was never allowed to reach it.
	if err := os.Symlink("missing", filepath.Join(f.config.Workspace, "forbidden-link")); err != nil {
		t.Fatal(err)
	}
	f.config.Deadline = time.Now().UTC().Add(-time.Second)
	f.write(t)
	if code, _, errout := f.run(t); code == 0 || !strings.Contains(errout, "deadline exceeded") || strings.Contains(errout, "unsupported workspace entry") {
		t.Fatal("expired work scanned inputs", code, errout)
	}
	if f.gets.Load() != 0 || f.posts.Load() != 0 {
		t.Fatal("expired preflight reached network")
	}
}
