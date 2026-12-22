package runtime_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

const gradedCoreGreet = `package core

const DefaultPrefix = "hi"

func Greet(name string) string { return DefaultPrefix + ":" + name }

func Bye(name string) string { return "bye:" + name }
`

const gradedCoreTest = `package core

import "testing"

func TestGreet(t *testing.T) {
	if got := Greet("alice"); got != "hi:alice" {
		t.Fatalf("got %q", got)
	}
}
`

func writeTree(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// buildGradedFixture: core-lib (external) <- helper-lib <- app-svc.
// helper-lib.Leave reaches core.Bye but no test executes it.
func buildGradedFixture(t *testing.T) (dirs map[string]string, coreRev func(greet string) string) {
	t.Helper()
	root := t.TempDir()
	dirs = map[string]string{}
	repo := func(id string, files map[string]string) {
		dir := filepath.Join(root, "repos", id)
		writeTree(t, dir, files)
		initGit(t, dir)
		dirs[id] = dir
	}
	repo("core-lib", map[string]string{"go.mod": "module example.com/core-lib\n\ngo 1.25.0\n", "greet.go": gradedCoreGreet, "greet_test.go": gradedCoreTest})
	repo("helper-lib", map[string]string{
		"go.mod": "module example.com/helper-lib\n\ngo 1.25.0\n\nrequire example.com/core-lib v0.1.0\n",
		"helper.go": `package helper

import core "example.com/core-lib"

func Format(name string) string { return "[" + core.Greet(name) + "]" }

func Leave(name string) string { return core.Bye(name) }
`,
		"helper_test.go": "package helper\n\nimport \"testing\"\n\nfunc TestFormat(t *testing.T) {\n\tif got := Format(\"bob\"); got != \"[hi:bob]\" {\n\t\tt.Fatalf(\"got %q\", got)\n\t}\n}\n",
	})
	repo("app-svc", map[string]string{
		"go.mod": "module example.com/app-svc\n\ngo 1.25.0\n\nrequire (\n\texample.com/core-lib v0.1.0\n\texample.com/helper-lib v0.1.0\n)\n",
		"app.go": `package app

import (
	core "example.com/core-lib"
	helper "example.com/helper-lib"
)

func Handle(name string) string { return core.Greet(name) + "|" + helper.Format(name) }
`,
		"app_test.go": "package app\n\nimport \"testing\"\n\nfunc TestHandle(t *testing.T) {\n\tif got := Handle(\"carol\"); got != \"hi:carol|[hi:carol]\" {\n\t\tt.Fatalf(\"got %q\", got)\n\t}\n}\n",
	})
	n := 0
	coreRev = func(greet string) string {
		n++
		dir := filepath.Join(root, "core-rev", string(rune('a'+n)))
		writeTree(t, dir, map[string]string{"go.mod": "module example.com/core-lib\n\ngo 1.25.0\n", "greet.go": greet, "greet_test.go": gradedCoreTest})
		return dir
	}
	return dirs, coreRev
}

func TestRuntime_GradedInvalidationCutoffEvidenceAndReview(t *testing.T) {
	ctx := context.Background()
	dirs, coreRev := buildGradedFixture(t)
	spec := runtime.ChangeSetSpec{
		ID:           "cs-graded",
		StateDir:     filepath.Join(t.TempDir(), "state"),
		Concurrency:  1,
		Invalidation: runtime.InvalidationGraded,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: dirs["core-lib"]},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: dirs["helper-lib"]},
			{ID: "app-svc", Kind: workflow.KindAgentManaged, Dir: dirs["app-svc"]},
		},
	}
	llmCalls := 0
	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{profile: testBudgetProfile(), steps: []func([]agent.Message) (agent.Reply, error){
				func([]agent.Message) (agent.Reply, error) {
					llmCalls++
					return agent.Reply{Content: "already passes", Finish: agent.FinishStop}, nil
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = coord.Close() }()
	st, err := coord.Run(ctx)
	if err != nil || !workflow.AllReadyForRelease(st) {
		t.Fatalf("initial run: err=%v helper=%s app=%s", err, st.Nodes["helper-lib"].Status, st.Nodes["app-svc"].Status)
	}
	calls := llmCalls
	gateReports := func() int {
		n := 0
		for _, id := range []string{"helper-lib", "app-svc"} {
			if g := coord.State().Nodes[id].LastGate; g != nil {
				n += g.Round + 1 // changes whenever a gate reports
			}
		}
		return n
	}

	// 1. A body nobody reaches changes (and a comment): early cutoff on both,
	// at ingest time, without running a single gate.
	before := gateReports()
	unreachable := coreRev(gradedCoreGreet + "\n// Shout is new.\nfunc Shout(name string) string { return name + \"!\" }\n")
	if err := coord.IngestUpstreamRevision(ctx, "core-lib", unreachable, ""); err != nil {
		t.Fatal(err)
	}
	st = coord.State()
	coreArt := st.Nodes["core-lib"].ActiveArtifactID
	for _, id := range []string{"helper-lib", "app-svc"} {
		n := st.Nodes[id]
		if n.Status != workflow.StatusVerified || n.PinnedUpstreams["core-lib"] != coreArt || len(n.Cutoffs) != 1 {
			t.Fatalf("%s must be cut off: status=%s pin=%s cutoffs=%v", id, n.Status, n.PinnedUpstreams["core-lib"], n.Cutoffs)
		}
	}
	if st.Invalidation == nil || st.Invalidation.EarlyCutoffs != 2 || gateReports() != before {
		t.Fatalf("expected 2 cutoffs and no gate: %+v", st.Invalidation)
	}

	// 2. A body every downstream test executes changes: re-verified, and the
	// coverage evidence confirms the tests exercised it.
	greetV2 := strings.Replace(gradedCoreGreet, `func Greet(name string) string { return DefaultPrefix + ":" + name }`,
		"func Greet(name string) string {\n\tp := DefaultPrefix\n\treturn p + \":\" + name\n}", 1)
	covered := coreRev(greetV2)
	if err := coord.IngestUpstreamRevision(ctx, "core-lib", covered, ""); err != nil {
		t.Fatal(err)
	}
	if imp := coord.State().Nodes["helper-lib"].PendingImpact; imp == nil || imp.Grade != workflow.GradeBehavior ||
		!strings.Contains(strings.Join(imp.EvidenceTargets, ","), "example.com/core-lib.Greet") {
		t.Fatalf("helper-lib must carry a behavior obligation on core.Greet: %+v", imp)
	}
	st, err = coord.Run(ctx)
	if err != nil || !workflow.AllReadyForRelease(st) {
		t.Fatalf("covered behavior change: err=%v helper=%s (%s) app=%s (%s)", err,
			st.Nodes["helper-lib"].Status, st.Nodes["helper-lib"].AttentionReason, st.Nodes["app-svc"].Status, st.Nodes["app-svc"].AttentionReason)
	}
	if st.Invalidation.EvidenceCovered != 2 || llmCalls != calls {
		t.Fatalf("expected 2 covered evidence checks and 0 LLM calls: %+v calls=%d", *st.Invalidation, llmCalls-calls)
	}

	// 3. A body only an UNTESTED helper function reaches changes: tests stay
	// green, but they never execute it -> review, with the explaining path.
	// app-svc reaches nothing that changed: deferred cutoff behind helper-lib.
	untested := coreRev(strings.Replace(greetV2, `"bye:"`, `"bye now:"`, 1))
	if err := coord.IngestUpstreamRevision(ctx, "core-lib", untested, ""); err != nil {
		t.Fatal(err)
	}
	st, err = coord.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h := st.Nodes["helper-lib"]
	if h.Status != workflow.StatusNeedsAttention || !strings.Contains(h.AttentionReason, "not executed: example.com/core-lib.Bye") ||
		!strings.Contains(h.AttentionReason, "example.com/helper-lib.Leave → example.com/core-lib.Bye") {
		t.Fatalf("helper-lib must be held for missing evidence: %s\n%s", h.Status, h.AttentionReason)
	}
	if a := st.Nodes["app-svc"]; a.Status != workflow.StatusReverifyRequired || !a.CutoffPending {
		t.Fatalf("app-svc must wait as a deferred cutoff: %s pending=%v impact=%+v", a.Status, a.CutoffPending, a.PendingImpact)
	}
	if st.Invalidation.EvidenceMissing != 1 || llmCalls != calls {
		t.Fatalf("stats=%+v calls=%d", *st.Invalidation, llmCalls-calls)
	}

	// The reviewer accepts helper-lib: app-svc settles without running gates.
	if err := coord.Approve(ctx, "helper-lib", "reviewer", "Leave is unused in production"); err != nil {
		t.Fatal(err)
	}
	st = coord.State()
	if !workflow.AllReadyForRelease(st) || st.Nodes["app-svc"].CutoffPending {
		t.Fatalf("after approval all must be releasable: app=%s", st.Nodes["app-svc"].Status)
	}
	if v := workflow.CheckInvariants(st); len(v) != 0 {
		t.Fatalf("invariants: %v", v)
	}
}

func TestStatementEvidenceRejectsUntestedBranch(t *testing.T) {
	ctx := context.Background()
	dirs, rev := buildGradedFixture(t)
	branch := strings.Replace(gradedCoreGreet, "return DefaultPrefix", `if name == "" { return "missing" }; return DefaultPrefix`, 1)
	spec := runtime.ChangeSetSpec{ID: "branch", StateDir: filepath.Join(t.TempDir(), "state"), Invalidation: runtime.InvalidationGraded, EvidenceMode: runtime.EvidenceStatement, Repos: []runtime.RepoSource{
		{ID: "core-lib", Kind: workflow.KindExternal, Dir: dirs["core-lib"], TargetDir: rev(branch)},
		{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: dirs["helper-lib"]},
	}}
	c, err := runtime.Open(ctx, spec, runtime.Options{Backend: execution.Local{}, ModelFactory: func(string, int) (agent.Model, error) { return &scriptedModel{profile: testBudgetProfile()}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if st, err := c.Run(ctx); err != nil || !workflow.AllReadyForRelease(st) {
		t.Fatalf("%v %+v", err, st.Nodes["helper-lib"])
	}
	if err := c.IngestUpstreamRevision(ctx, "core-lib", rev(strings.Replace(branch, "missing", "empty", 1)), ""); err != nil {
		t.Fatal(err)
	}
	st, err := c.Run(ctx)
	if n := st.Nodes["helper-lib"]; err != nil || n.Status != workflow.StatusNeedsAttention || !strings.Contains(n.AttentionReason, "not executed") {
		t.Fatalf("%v %+v", err, n)
	}
}

func TestDifferentialEvidenceUsesPinnedUpstream(t *testing.T) {
	ctx := context.Background()
	dirs, rev := buildGradedFixture(t)
	spec := runtime.ChangeSetSpec{ID: "replay", StateDir: filepath.Join(t.TempDir(), "state"), Invalidation: runtime.InvalidationGraded, EvidenceMode: runtime.EvidenceDifferential, Repos: []runtime.RepoSource{
		{ID: "core-lib", Kind: workflow.KindExternal, Dir: dirs["core-lib"], TargetDir: rev(gradedCoreGreet + "\n// pinned\n")},
		{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: dirs["helper-lib"]},
	}}
	c, err := runtime.Open(ctx, spec, runtime.Options{Backend: execution.Local{}, ModelFactory: func(string, int) (agent.Model, error) { return &scriptedModel{profile: testBudgetProfile()}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	st, err := c.Run(ctx)
	if err != nil || !workflow.AllReadyForRelease(st) {
		t.Fatalf("%v %+v", err, st.Nodes["helper-lib"])
	}
	pin := st.Nodes["core-lib"].ActiveArtifactID
	if err := c.IngestUpstreamRevision(ctx, "core-lib", rev(strings.Replace(gradedCoreGreet, "bye:", "later:", 1)), ""); err != nil {
		t.Fatal(err)
	}
	if imp := c.State().Nodes["helper-lib"].PendingImpact; imp == nil || imp.ReplayBases["core-lib"] != pin {
		t.Fatalf("basis: %+v", imp)
	}
	st, err = c.Run(ctx)
	if n := st.Nodes["helper-lib"]; err != nil || n.Status != workflow.StatusNeedsAttention || !strings.Contains(n.AttentionReason, "unobserved") {
		t.Fatalf("%v %+v", err, n)
	}
	for _, ev := range journalTypes(t, spec.StateDir) {
		if ev.Type != workflow.EventNodeNeedsAttention {
			continue
		}
		var p workflow.NodeNeedsAttentionPayload
		if ev.DecodePayload(&p) != nil || p.EvidenceKind != "differential" || p.BehaviorEvidenceRef == "" {
			t.Fatalf("missing evidence: %+v", p)
		}
		if _, err := c.CAS().GetBlob(ctx, p.BehaviorEvidenceRef); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Fatal("no review event")
}

func TestAdaptiveContextBudget(t *testing.T) {
	dirs, _ := buildGradedFixture(t)
	spec := runtime.ChangeSetSpec{ID: "plan", StateDir: t.TempDir(), Granularity: runtime.GranularityAdaptive, UnitContextTokens: 8000, Repos: []runtime.RepoSource{
		{ID: "core-lib", Kind: workflow.KindExternal, Dir: dirs["core-lib"], MigrationGuide: "replace greeting"},
		{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: dirs["helper-lib"]},
		{ID: "app-svc", Kind: workflow.KindAgentManaged, Dir: dirs["app-svc"]},
	}}
	plan, _, err := runtime.PlanWorkUnits(context.Background(), spec)
	if err != nil || plan.Granularity != "single" || len(plan.Units) != 1 || plan.Estimates["app-svc"].CallSites == 0 {
		t.Fatalf("%v %+v", err, plan)
	}
	spec.UnitContextTokens = 100
	plan, _, err = runtime.PlanWorkUnits(context.Background(), spec)
	if err != nil || plan.Granularity != "adaptive" || len(plan.Units) != 0 {
		t.Fatalf("%v %+v", err, plan)
	}
}

func TestGradedRemovedSymbolsUsePreviousReachability(t *testing.T) {
	ctx := context.Background()
	dirs, rev := buildGradedFixture(t)
	withInit := gradedCoreGreet + "\nfunc init() { println(1) }\n"
	spec := runtime.ChangeSetSpec{ID: "deleted", StateDir: filepath.Join(t.TempDir(), "state"), Invalidation: runtime.InvalidationGraded, EvidenceMode: runtime.EvidenceStatement, Repos: []runtime.RepoSource{
		{ID: "core-lib", Kind: workflow.KindExternal, Dir: dirs["core-lib"], TargetDir: rev(withInit + "func Unused() {}\n")},
		{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: dirs["helper-lib"]},
	}}
	c, err := runtime.Open(ctx, spec, runtime.Options{Backend: execution.Local{}, ModelFactory: func(string, int) (agent.Model, error) { return &scriptedModel{profile: testBudgetProfile()}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if st, err := c.Run(ctx); err != nil || !workflow.AllReadyForRelease(st) {
		t.Fatalf("%v %+v", err, st.Nodes["helper-lib"])
	}
	if err := c.IngestUpstreamRevision(ctx, "core-lib", rev(withInit), ""); err != nil {
		t.Fatal(err)
	}
	if st := c.State(); !workflow.AllReadyForRelease(st) || st.Invalidation == nil || st.Invalidation.EarlyCutoffs != 1 {
		t.Fatalf("unused deletion: %+v", st.Invalidation)
	}
	if err := c.IngestUpstreamRevision(ctx, "core-lib", rev(gradedCoreGreet), ""); err != nil {
		t.Fatal(err)
	}
	st, err := c.Run(ctx)
	if n := st.Nodes["helper-lib"]; err != nil || n.Status != workflow.StatusNeedsAttention || n.PendingImpact == nil || n.PendingImpact.Grade != workflow.GradeUnknown {
		t.Fatalf("%v %+v", err, n)
	}
}
