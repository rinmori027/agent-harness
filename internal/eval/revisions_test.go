package eval

import (
	"context"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"testing"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestGenerateRevisionCorpus_AllParseAndMutateCleanly(t *testing.T) {
	cases, err := GenerateRevisionCorpus()
	if err != nil {
		t.Fatalf("GenerateRevisionCorpus: %v", err)
	}
	if len(cases) < 30 {
		t.Fatalf("expected >=30 generated revisions, got %d", len(cases))
	}
	var preserved, mutated int
	for _, rc := range cases {
		if rc.TransformKind == TransformSemanticPreserving {
			preserved++
		} else {
			mutated++
		}
		baseDir, err := multirepo.BaselineRepoDir(rc.UpstreamRepo)
		if err != nil {
			t.Fatal(err)
		}
		dst := filepath.Join(t.TempDir(), rc.UpstreamRepo)
		if err := copyEvalTree(baseDir, dst); err != nil {
			t.Fatal(err)
		}
		if err := rc.Apply(dst); err != nil {
			t.Fatalf("Apply(%s): %v", rc.ID, err)
		}
		// Ensure the modified Go file still parses cleanly as valid Go syntax.
		modPath := filepath.Join(dst, filepath.FromSlash(rc.RelFile))
		raw, err := os.ReadFile(modPath)
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		if _, err := parser.ParseFile(fset, modPath, raw, parser.ParseComments); err != nil {
			t.Fatalf("%s produced invalid Go syntax: %v\n%s", rc.ID, err, string(raw))
		}
	}
	t.Logf("generated %d revisions (%d semantic-preserving, %d mutations)", len(cases), preserved, mutated)
}

func TestRunRevisionBenchmark_MiniSmoke(t *testing.T) {
	all, err := GenerateRevisionCorpus()
	if err != nil {
		t.Fatal(err)
	}
	// Pick 3 representative revisions: 1 comment_doc, 1 const_string_mutate (CodeOK unreachable + CodeInternal reachable untested), 1 string_literal_mutate (Error format).
	var subset []RevisionCase
	wantOps := map[string]bool{"comment_doc": true, "const_string_mutate": true, "string_literal_mutate": true}
	picked := map[string]int{}
	for _, rc := range all {
		if wantOps[rc.Operator] && picked[rc.Operator] < 2 && rc.UpstreamRepo == multirepo.RepoIDL {
			subset = append(subset, rc)
			picked[rc.Operator]++
		}
	}
	if len(subset) < 3 {
		t.Fatalf("expected >=3 subset cases, got %d", len(subset))
	}

	rep, err := RunRevisionBenchmark(context.Background(), RevisionBenchConfig{
		Backend:       execution.Local{},
		Modes:         []string{runtime.InvalidationConservative, runtime.InvalidationGraded},
		Cases:         subset,
		TimingRepeats: 1,
		Concurrency:   2,
	})
	if err != nil {
		t.Fatalf("RunRevisionBenchmark: %v", err)
	}
	if rep.PairCount == 0 {
		t.Fatal("expected non-zero pairs")
	}
	cons := rep.Summary[runtime.InvalidationConservative]
	grad := rep.Summary[runtime.InvalidationGraded]
	if grad.TotalReverifyGateRuns >= cons.TotalReverifyGateRuns {
		t.Fatalf("expected graded gate runs (%d) < conservative (%d)", grad.TotalReverifyGateRuns, cons.TotalReverifyGateRuns)
	}
	t.Logf("mini revision benchmark:\n%s", FormatRevisionMarkdown(rep))
}
