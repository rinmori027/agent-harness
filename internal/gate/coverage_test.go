package gate_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
)

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCoverageEvidence_CrossModuleTargets(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	sdk, app := filepath.Join(root, "sdk"), filepath.Join(root, "app")
	writeFiles(t, sdk, map[string]string{
		"go.mod": "module example.com/sdk\n\ngo 1.25.0\n",
		// line 3: Used, line 5: Unused
		"sdk.go": "package sdk\n\nfunc Used() int { return 1 }\n\nfunc Unused() int { return 2 }\n",
	})
	writeFiles(t, app, map[string]string{
		"go.mod":      "module example.com/app\n\ngo 1.25.0\n\nrequire example.com/sdk v0.1.0\n",
		"app.go":      "package app\n\nimport \"example.com/sdk\"\n\nfunc Run() int { return sdk.Used() }\n\nfunc Never() int { return sdk.Unused() }\n",
		"app_test.go": "package app\n\nimport \"testing\"\n\nfunc TestRun(t *testing.T) {\n\tif Run() != 1 {\n\t\tt.Fatal(\"bad\")\n\t}\n}\n",
	})
	blobs, err := cas.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	in := gate.Input{Backend: execution.Local{}, Blobs: blobs, TargetRepoID: "app", CandidateDir: app,
		UpstreamDirs: map[string]string{"sdk": sdk}, GoCacheSeedDir: t.TempDir()}
	res, err := gate.CoverageEvidence(ctx, in, []string{"example.com/sdk", "example.com/app"}, []gate.EvidenceTarget{
		{Key: "example.com/sdk.Used", File: "example.com/sdk/sdk.go", StartLine: 3, EndLine: 3},
		{Key: "example.com/sdk.Unused", File: "example.com/sdk/sdk.go", StartLine: 5, EndLine: 5},
		{Key: "example.com/app.Never", File: "example.com/app/app.go", StartLine: 7, EndLine: 7},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.TestsPassed || res.EvidenceRef == "" {
		t.Fatalf("tests must pass with stored evidence: %+v", res)
	}
	want := map[string]bool{"example.com/sdk.Used": true, "example.com/sdk.Unused": false, "example.com/app.Never": false}
	for k, v := range want {
		if res.Covered[k] != v {
			t.Fatalf("covered[%s] = %v, want %v (all %v)", k, res.Covered[k], v, res.Covered)
		}
	}
	if _, err := gate.CoverageEvidence(ctx, in, []string{"example.com/sdk;echo injected"}, []gate.EvidenceTarget{{Key: "x"}}); err == nil {
		t.Fatal("package paths with shell metacharacters must be refused")
	}
}

func TestParseCoverProfile(t *testing.T) {
	blocks, err := gate.ParseCoverProfile([]byte("mode: set\nexample.com/a/a.go:3.17,3.29 1 1\nexample.com/a/a.go:5.19,5.31 1 0\n"))
	if err != nil || len(blocks) != 2 || blocks[0].StartLine != 3 || blocks[1].Count != 0 {
		t.Fatalf("blocks=%+v err=%v", blocks, err)
	}
	if _, err := gate.ParseCoverProfile([]byte("no profile")); err == nil {
		t.Fatal("garbage must not parse")
	}
}

func TestSameLineBranchCoverage(t *testing.T) {
	blocks, err := gate.ParseCoverProfile([]byte("mode: set\na.go:4.1,4.15 1 1\na.go:4.15,4.30 1 0\na.go:4.31,4.40 1 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	got := gate.CoveredTargets(blocks, []gate.EvidenceTarget{{Key: "error", File: "a.go", StartLine: 4, EndLine: 4, StartColumn: 16}})
	if got["error"] {
		t.Fatal("adjacent blocks credited an unexecuted return")
	}
}
