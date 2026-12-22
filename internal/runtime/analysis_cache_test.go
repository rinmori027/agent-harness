package runtime

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/secacy/agent-harness/internal/graph"
)

func TestBehaviorCacheTracksUpstreamArtifacts(t *testing.T) {
	ctx := context.Background()
	sp := []graph.RepoSpec{{ID: "dep", Dir: t.TempDir()}, {ID: "app", Dir: t.TempDir()}}
	write := func(i int, name, src string) {
		if err := os.WriteFile(filepath.Join(sp[i].Dir, name), []byte(src), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write(0, "go.mod", "module test.local/dep\n\ngo 1.25.0\n")
	write(0, "dep.go", "package dep\nconst X=1")
	write(1, "go.mod", "module test.local/app\n\ngo 1.25.0\nrequire test.local/dep v0.0.0\n")
	write(1, "app.go", "package app\nimport \"test.local/dep\"\nvar X=dep.X")
	dag, err := graph.BuildDAG(sp)
	if err != nil {
		t.Fatal(err)
	}
	c := Coordinator{dag: dag}
	load := func() *graph.BehaviorGraph {
		g, err := c.behaviorGraph(ctx, sp[1], sp, false)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	a := load()
	if load() != a {
		t.Fatal("cache miss on identical inputs")
	}
	write(0, "dep.go", "package dep\nconst X=2")
	b := load()
	if a == b || len(graph.ChangedSymbols(a, b, "test.local/dep")) != 1 {
		t.Fatal("stale upstream graph")
	}
}
