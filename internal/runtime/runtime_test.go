package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/internal/delivery/deliverytest"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

// scriptedModel implements both agent.Model and budget.ProfiledModel for deterministic runtime tests.
type scriptedModel struct {
	mu      sync.Mutex
	profile budget.Profile
	steps   []func(messages []agent.Message) (agent.Reply, error)
	idx     int
	calls   int
}

func testBudgetProfile() budget.Profile {
	sum := sha256.Sum256([]byte("test-profile-v1"))
	return budget.Profile{
		Provider:        "mock",
		Endpoint:        "http://127.0.0.1/mock",
		Model:           "mock-coder",
		ContextTokens:   1000,
		MaxOutputTokens: 200,
		SourceSHA256:    hex.EncodeToString(sum[:]),
		VerifiedAt:      time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func (m *scriptedModel) BudgetProfile() (budget.Profile, error) { return m.profile, nil }

func (m *scriptedModel) Complete(ctx context.Context, messages []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
	if err := ctx.Err(); err != nil {
		return agent.Reply{}, err
	}
	m.mu.Lock()
	m.calls++
	if m.idx >= len(m.steps) {
		m.mu.Unlock()
		return agent.Reply{
			Content: "done",
			Finish:  agent.FinishStop,
			Usage:   &agent.Usage{InputTokens: 50, OutputTokens: 10, TotalTokens: 60},
		}, nil
	}
	fn := m.steps[m.idx]
	m.idx++
	m.mu.Unlock()
	return fn(messages)
}

// buildThreeRepoFixture creates a brand-new 3-repo Go workspace completely
// independent of scenarios/multirepo:
//   core-lib (external: v1 -> v2 breaking Greet(name) -> Greet(tenant, name))
//   helper-lib (agent_managed, depends on core-lib)
//   app-svc (agent_managed, depends on core-lib + helper-lib)
func buildThreeRepoFixture(t *testing.T) (baseDirs map[string]string, coreV2Dir string, bareDirs map[string]string) {
	t.Helper()
	root := t.TempDir()
	baseDirs = make(map[string]string)
	bareDirs = make(map[string]string)

	writeRepo := func(id string, files map[string]string) string {
		dir := filepath.Join(root, "repos", id)
		for rel, content := range files {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		initGit(t, dir)
		bare := filepath.Join(root, "bare", id+".git")
		runGit(t, root, "clone", "--bare", "-q", dir, bare)
		bareDirs[id] = bare
		return dir
	}

	baseDirs["core-lib"] = writeRepo("core-lib", map[string]string{
		"go.mod": "module example.com/core-lib\n\ngo 1.25.0\n",
		"greet.go": `package core

const DefaultPrefix = "hi"

func Greet(name string) string { return DefaultPrefix + ":" + name }
`,
		"greet_test.go": `package core

import "testing"

func TestGreet(t *testing.T) {
	if got := Greet("alice"); got != "hi:alice" {
		t.Fatalf("got %q", got)
	}
}
`,
	})

	baseDirs["helper-lib"] = writeRepo("helper-lib", map[string]string{
		"go.mod": "module example.com/helper-lib\n\ngo 1.25.0\n\nrequire example.com/core-lib v0.1.0\n",
		"helper.go": `package helper

import core "example.com/core-lib"

func Format(name string) string { return "[" + core.Greet(name) + "]" }
`,
		"helper_test.go": `package helper

import "testing"

func TestFormat(t *testing.T) {
	if got := Format("bob"); got != "[hi:bob]" {
		t.Fatalf("got %q", got)
	}
}
`,
	})

	baseDirs["app-svc"] = writeRepo("app-svc", map[string]string{
		"go.mod": "module example.com/app-svc\n\ngo 1.25.0\n\nrequire (\n\texample.com/core-lib v0.1.0\n\texample.com/helper-lib v0.1.0\n)\n",
		"app.go": `package app

import (
	core "example.com/core-lib"
	helper "example.com/helper-lib"
)

func Handle(name string) string { return core.Greet(name) + "|" + helper.Format(name) }
`,
		"app_test.go": `package app

import "testing"

func TestHandle(t *testing.T) {
	if got := Handle("carol"); got != "hi:carol|[hi:carol]" {
		t.Fatalf("got %q", got)
	}
}
`,
	})

	// Create core-lib v2 breaking revision (adds required tenant parameter).
	coreV2Dir = filepath.Join(root, "core-lib-v2")
	for rel, content := range map[string]string{
		"go.mod": "module example.com/core-lib\n\ngo 1.25.0\n",
		"greet.go": `package core

const DefaultPrefix = "hi"

func Greet(tenant, name string) string { return tenant + "/" + DefaultPrefix + ":" + name }
`,
		"greet_test.go": `package core

import "testing"

func TestGreet(t *testing.T) {
	if got := Greet("t1", "alice"); got != "t1/hi:alice" {
		t.Fatalf("got %q", got)
	}
}
`,
	} {
		p := filepath.Join(coreV2Dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return baseDirs, coreV2Dir, bareDirs
}

func replaceCall(id, path, oldText, newText string) agent.ToolCall {
	args, _ := json.Marshal(map[string]any{
		"path": path,
		"old":  oldText,
		"new":  newText,
	})
	return agent.ToolCall{ID: id, Name: "replace_text", Arguments: string(args)}
}

func TestRuntime_SpecEndToEnd_ReleaseAndForgeDelivery(t *testing.T) {
	ctx := context.Background()
	baseDirs, coreV2Dir, bareDirs := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")

	// Write a declarative JSON ChangeSet spec file (with human migration guide!) and load via LoadChangeSetSpec.
	specPath := filepath.Join(t.TempDir(), "changeset.json")
	rawSpec := runtime.ChangeSetSpec{
		ID:             "cs-custom-3repo",
		StateDir:       stateDir,
		ReleaseVersion: "v0.2.0",
		Concurrency:    2,
		AutoRelease:    true,
		Repos: []runtime.RepoSource{
			{
				ID:             "core-lib",
				Kind:           workflow.KindExternal,
				Dir:            baseDirs["core-lib"],
				TargetDir:      coreV2Dir,
				MigrationGuide: "Greet now requires tenant as its first argument; pass \"default\" when unknown.",
			},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
			{ID: "app-svc", Kind: workflow.KindAgentManaged, Dir: baseDirs["app-svc"]},
		},
		Budget: &runtime.BudgetSpec{
			CampaignLimits: budget.Limits{MaxCalls: 20, MaxTokens: 50000},
			DefaultNode:    budget.Limits{MaxCalls: 10, MaxTokens: 25000},
		},
	}
	specBytes, _ := json.MarshalIndent(rawSpec, "", "  ")
	if err := os.WriteFile(specPath, specBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	spec, err := runtime.LoadChangeSetSpec(specPath)
	if err != nil {
		t.Fatalf("LoadChangeSetSpec: %v", err)
	}

	prSrv := deliverytest.NewMockPRServer(nil)
	defer prSrv.Close()
	casStore, err := cas.NewLocalFSStore(filepath.Join(stateDir, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	forge := &delivery.LocalBareForge{
		Remotes: bareDirs,
		CAS:     casStore,
		PRs:     &deliverytest.MockPRClient{BaseURL: prSrv.URL()},
	}

	profile := testBudgetProfile()
	var sawGuide bool
	modelFactory := func(repoID string, _ int) (agent.Model, error) {
		switch repoID {
		case "helper-lib":
			return &scriptedModel{
				profile: profile,
				steps: []func([]agent.Message) (agent.Reply, error){
					func(msgs []agent.Message) (agent.Reply, error) {
						if strings.Contains(msgs[0].Content, "Migration Guide") && strings.Contains(msgs[0].Content, "Greet now requires tenant") {
							sawGuide = true
						}
						return agent.Reply{
							ToolCalls: []agent.ToolCall{
								replaceCall("h1", "helper.go", `core.Greet(name)`, `core.Greet("default", name)`),
								replaceCall("h2", "helper_test.go", `"[hi:bob]"`, `"[default/hi:bob]"`),
							},
							Finish: agent.FinishToolCalls,
							Usage:  &agent.Usage{InputTokens: 200, OutputTokens: 40, TotalTokens: 240},
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							Content: "updated helper-lib",
							Finish:  agent.FinishStop,
							Usage:   &agent.Usage{InputTokens: 210, OutputTokens: 20, TotalTokens: 230},
						}, nil
					},
				},
			}, nil
		case "app-svc":
			return &scriptedModel{
				profile: profile,
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							ToolCalls: []agent.ToolCall{
								replaceCall("a1", "app.go", `core.Greet(name)`, `core.Greet("default", name)`),
								replaceCall("a2", "app_test.go", `"hi:carol|[hi:carol]"`, `"default/hi:carol|[default/hi:carol]"`),
							},
							Finish: agent.FinishToolCalls,
							Usage:  &agent.Usage{InputTokens: 220, OutputTokens: 45, TotalTokens: 265},
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							Content: "updated app-svc",
							Finish:  agent.FinishStop,
							Usage:   &agent.Usage{InputTokens: 230, OutputTokens: 20, TotalTokens: 250},
						}, nil
					},
				},
			}, nil
		default:
			return nil, fmt.Errorf("unexpected repo %s", repoID)
		}
	}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		ModelFactory:  modelFactory,
		BudgetProfile: &profile,
		Forge:         forge,
	})
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Coordinator.Run: %v", err)
	}
	if st.Status != workflow.ChangeSetCompleted {
		t.Fatalf("expected ChangeSetCompleted, got %s (nodes=%+v)", st.Status, st.Nodes)
	}
	if !sawGuide {
		t.Fatal("expected human MigrationGuide to be injected into system prompt")
	}
	for _, id := range []string{"helper-lib", "app-svc"} {
		n := st.Nodes[id]
		if n.Status != workflow.StatusReadyToMerge {
			t.Fatalf("expected %s ready_to_merge, got %s", id, n.Status)
		}
	}
	// Pure local kernel: Run() NEVER mutates remote Forge automatically!
	if prs := prSrv.PRs(); len(prs) != 0 {
		t.Fatalf("expected 0 PRs before explicit Publish(), got %d", len(prs))
	}

	// Verify offline Export() produces patches, snapshots, manifest.json, and MANIFEST.md!
	exportDir := filepath.Join(t.TempDir(), "export")
	man, err := coord.Export(ctx, exportDir)
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if len(man.Repos) != 3 {
		t.Fatalf("expected 3 repos in export manifest, got %d", len(man.Repos))
	}
	rawMD, err := os.ReadFile(man.MarkdownPath)
	if err != nil || !strings.Contains(string(rawMD), "Topological Merge & Tag Order") {
		t.Fatalf("expected MANIFEST.md with merge order, err=%v", err)
	}
	for _, id := range []string{"helper-lib", "app-svc"} {
		patchBytes, pErr := os.ReadFile(filepath.Join(exportDir, "patches", id+".patch"))
		if pErr != nil || len(patchBytes) == 0 {
			t.Fatalf("expected non-empty patch for %s, err=%v", id, pErr)
		}
	}

	// Verify stateless Publish() reads remote truth and pushes Ready PRs with prerequisites!
	pubResults, err := coord.Publish(ctx)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(pubResults) != 2 || pubResults[0].Action != runtime.PublishPushedReady || pubResults[1].Action != runtime.PublishPushedReady {
		t.Fatalf("unexpected Publish results: %+v", pubResults)
	}
	prs := prSrv.PRs()
	if len(prs) != 2 {
		t.Fatalf("expected 2 PRs after Publish, got %d", len(prs))
	}
	for _, pr := range prs {
		if !strings.Contains(pr.Body, "### Merge & Tag Prerequisites") {
			t.Fatalf("expected PR body for %s to include Merge & Tag Prerequisites, got:\n%s", pr.Repo, pr.Body)
		}
	}
	// Verify upper-bound budget accounting recorded exact token usage!
	bs := coord.BudgetSnapshot()
	if bs == nil || bs.Totals.Calls != 4 || bs.Totals.KnownTokens != 985 {
		t.Fatalf("unexpected budget snapshot: %+v", bs)
	}
}

func TestRuntime_CrashResumeMidLoopAndBudgetRecovery(t *testing.T) {
	ctx := context.Background()
	baseDirs, coreV2Dir, _ := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")

	spec := runtime.ChangeSetSpec{
		ID:             "cs-crash-resume",
		StateDir:       stateDir,
		ReleaseVersion: "v0.2.0",
		Concurrency:    1,
		AutoRelease:    false,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
		},
		Budget: &runtime.BudgetSpec{
			CampaignLimits: budget.Limits{MaxCalls: 10, MaxTokens: 50000},
			DefaultNode:    budget.Limits{MaxCalls: 10, MaxTokens: 50000},
		},
	}

	profile := testBudgetProfile()

	// Run #1: Simulate a hard crash right after helper-lib applies its tool edits (on model call #2)!
	run1Ctx, cancelRun1 := context.WithCancel(ctx)
	coord1, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		BudgetProfile: &profile,
		SkipCacheWarm: true,
		ModelFactory: func(repoID string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: profile,
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							ToolCalls: []agent.ToolCall{
								replaceCall("c1", "helper.go", `core.Greet(name)`, `core.Greet("default", name)`),
								replaceCall("c2", "helper_test.go", `"[hi:bob]"`, `"[default/hi:bob]"`),
							},
							Finish: agent.FinishToolCalls,
							Usage:  &agent.Usage{InputTokens: 100, OutputTokens: 30, TotalTokens: 130},
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						// Crash mid-model-call! (Continuation checkpoint was ALREADY committed before this call!)
						cancelRun1()
						return agent.Reply{}, context.Canceled
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open #1: %v", err)
	}
	_, run1Err := coord1.Run(run1Ctx)
	if run1Err == nil {
		t.Fatal("expected run #1 to terminate with context.Canceled")
	}
	_ = coord1.Close()

	// Verify helper-lib is still StatusRunning with a persisted LastCheckpoint!
	// Reopen Coordinator #2 from the SAME StateDir and resume without re-running tool calls!
	var resumedCallCount int
	coord2, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		BudgetProfile: &profile,
		SkipCacheWarm: true,
		ModelFactory: func(repoID string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: profile,
				steps: []func([]agent.Message) (agent.Reply, error){
					func(msgs []agent.Message) (agent.Reply, error) {
						resumedCallCount++
						// Verify tool results from Run #1 are ALREADY in the resumed history!
						hasToolResult := false
						for _, m := range msgs {
							if m.Role == agent.RoleTool {
								hasToolResult = true
							}
						}
						if !hasToolResult {
							return agent.Reply{}, fmt.Errorf("resumed continuation lost prior tool results!")
						}
						return agent.Reply{
							Content: "resumed and finished",
							Finish:  agent.FinishStop,
							Usage:   &agent.Usage{InputTokens: 120, OutputTokens: 15, TotalTokens: 135},
						}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open #2 (resume): %v", err)
	}
	defer func() { _ = coord2.Close() }()

	if stBefore := coord2.State(); stBefore.Nodes["helper-lib"].Status != workflow.StatusRunning || stBefore.Nodes["helper-lib"].LastCheckpoint == nil {
		t.Fatalf("expected helper-lib running with checkpoint on reopen, got %+v", stBefore.Nodes["helper-lib"])
	}

	stAfter, err := coord2.Run(ctx)
	if err != nil {
		t.Fatalf("Run #2 (resume): %v", err)
	}
	if stAfter.Nodes["helper-lib"].Status != workflow.StatusVerified {
		t.Fatalf("expected helper-lib verified after crash resume, got %s (reason=%s)",
			stAfter.Nodes["helper-lib"].Status, stAfter.Nodes["helper-lib"].FailReason)
	}
	if resumedCallCount != 1 {
		t.Fatalf("expected exactly 1 resumed model call (without re-executing Run #1 tools), got %d", resumedCallCount)
	}
	// Budget snapshot must have recovered generation 2 cleanly preserving Run #1's 130 known tokens + Run #2's 135!
	bs := coord2.BudgetSnapshot()
	if bs == nil || bs.Totals.KnownTokens != 265 {
		t.Fatalf("expected recovered budget KnownTokens=265, got %+v", bs)
	}
}

func TestRuntime_UpstreamRevisionReverifySemanticRiskAndHumanApprove(t *testing.T) {
	ctx := context.Background()
	baseDirs, _, _ := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")

	spec := runtime.ChangeSetSpec{
		ID:          "cs-reverify-e2",
		StateDir:    stateDir,
		Concurrency: 1,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"]},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
		},
	}

	var llmCalls int
	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						llmCalls++
						return agent.Reply{Content: "already passes", Finish: agent.FinishStop}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = coord.Close() }()

	// Initial run verifies helper-lib.
	st, err := coord.Run(ctx)
	if err != nil || st.Nodes["helper-lib"].Status != workflow.StatusVerified {
		t.Fatalf("initial run: status=%s err=%v", st.Nodes["helper-lib"].Status, err)
	}
	callsAfterInit := llmCalls

	// Case A: Internal-only upstream revision (comment change, no exported API/constant change) ->
	// Reverify passes with 0 LLM calls and auto-verifies!
	internalRev := t.TempDir()
	for _, f := range []string{"go.mod", "greet.go", "greet_test.go"} {
		raw, _ := os.ReadFile(filepath.Join(baseDirs["core-lib"], f))
		if f == "greet.go" {
			raw = append([]byte("// internal comment\n"), raw...)
		}
		_ = os.WriteFile(filepath.Join(internalRev, f), raw, 0o644)
	}
	if err := coord.IngestUpstreamRevision(ctx, "core-lib", internalRev, ""); err != nil {
		t.Fatalf("IngestUpstreamRevision(internal): %v", err)
	}
	st, err = coord.Run(ctx)
	if err != nil || st.Nodes["helper-lib"].Status != workflow.StatusVerified {
		t.Fatalf("expected auto-verified after internal revision, got %s err=%v", st.Nodes["helper-lib"].Status, err)
	}
	if llmCalls != callsAfterInit {
		t.Fatalf("expected 0 LLM calls on internal-only reverify, got %d new calls", llmCalls-callsAfterInit)
	}

	// Case B: Variadic signature change `Greet(name string, extra ...string)` (compiles & passes tests,
	// BUT static symbol intersection is non-empty) -> 0 LLM calls AND transitions to StatusNeedsAttention!
	variadicRev := t.TempDir()
	_ = os.WriteFile(filepath.Join(variadicRev, "go.mod"), []byte("module example.com/core-lib\n\ngo 1.25.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(variadicRev, "greet.go"), []byte("package core\n\nconst DefaultPrefix = \"hi\"\n\nfunc Greet(name string, _ ...string) string { return DefaultPrefix + \":\" + name }\n"), 0o644)
	_ = os.WriteFile(filepath.Join(variadicRev, "greet_test.go"), []byte("package core\n\nimport \"testing\"\n\nfunc TestGreet(t *testing.T) { if Greet(\"a\") != \"hi:a\" { t.Fatal() } }\n"), 0o644)

	if err := coord.IngestUpstreamRevision(ctx, "core-lib", variadicRev, ""); err != nil {
		t.Fatalf("IngestUpstreamRevision(variadic): %v", err)
	}
	st, err = coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run after variadic revision: %v", err)
	}
	if st.Nodes["helper-lib"].Status != workflow.StatusNeedsAttention {
		t.Fatalf("expected StatusNeedsAttention for green reverify with symbol intersection, got %s", st.Nodes["helper-lib"].Status)
	}
	if llmCalls != callsAfterInit {
		t.Fatalf("expected 0 LLM calls on green semantic-risk reverify, got %d", llmCalls-callsAfterInit)
	}

	// Human approves needs_attention -> transitions cleanly to StatusVerified!
	if err := coord.Approve(ctx, "helper-lib", "reviewer", "verified variadic default is safe"); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if got := coord.State().Nodes["helper-lib"].Status; got != workflow.StatusVerified {
		t.Fatalf("expected verified after Approve, got %s", got)
	}
}

func TestRuntime_DesiredStateReconcileDemoteCloseAndNonV010PredictiveRelease(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	// Build a 2-repo workspace whose real baseline version is v1.4.2 (NOT v0.1.0!)
	// and target version is v1.5.0.
	writeRepo := func(id string, files map[string]string, tag string) (string, string) {
		dir := filepath.Join(root, "repos", id)
		for rel, content := range files {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		initGit(t, dir)
		if tag != "" {
			runGit(t, dir, "tag", tag)
		}
		bare := filepath.Join(root, "bare", id+".git")
		runGit(t, root, "clone", "--bare", "-q", dir, bare)
		return dir, bare
	}

	libBase, libBare := writeRepo("my-lib", map[string]string{
		"go.mod": "module example.com/my-lib\n\ngo 1.25.0\n",
		"lib.go": "package mylib\n\nfunc Hello(name string) string { return \"hi:\" + name }\n",
	}, "v1.4.2")
	svcBase, svcBare := writeRepo("my-svc", map[string]string{
		"go.mod":      "module example.com/my-svc\n\ngo 1.25.0\n\nrequire example.com/my-lib v1.4.2\n",
		"svc.go":      "package mysvc\n\nimport mylib \"example.com/my-lib\"\n\nfunc Run() string { return mylib.Hello(\"world\") }\n",
		"svc_test.go": "package mysvc\n\nimport \"testing\"\n\nfunc TestRun(t *testing.T) { if Run() != \"hi:world\" { t.Fatal(Run()) } }\n",
	}, "")
	_ = libBare

	libV2 := filepath.Join(root, "my-lib-v2")
	_ = os.MkdirAll(libV2, 0o755)
	_ = os.WriteFile(filepath.Join(libV2, "go.mod"), []byte("module example.com/my-lib\n\ngo 1.25.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(libV2, "lib.go"), []byte("package mylib\n\nfunc Hello(org, name string) string { return org + \":\" + name }\n"), 0o644)

	prSrv := deliverytest.NewMockPRServer(nil)
	defer prSrv.Close()

	stateDir := filepath.Join(root, "state")
	casStore, err := cas.NewLocalFSStore(filepath.Join(stateDir, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	forge := &delivery.LocalBareForge{
		Remotes: map[string]string{"my-svc": svcBare},
		CAS:     casStore,
		PRs:     &deliverytest.MockPRClient{BaseURL: prSrv.URL()},
	}

	spec := runtime.ChangeSetSpec{
		ID:          "cs-reconcile-v150",
		StateDir:    stateDir,
		Concurrency: 1,
		AutoRelease: false,
		Repos: []runtime.RepoSource{
			{ID: "my-lib", Kind: workflow.KindExternal, Dir: libBase, TargetDir: libV2, TargetVersion: "v1.5.0"},
			{ID: "my-svc", Kind: workflow.KindAgentManaged, Dir: svcBase, TargetVersion: "v1.5.0"},
		},
	}

	// Step 1: Run with transient ErrModelTransport on call 1 to verify automatic retry + draft reconciliation!
	transportErrInjected := false
	coord1, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		Forge:         forge,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						if !transportErrInjected {
							transportErrInjected = true
							return agent.Reply{}, fmt.Errorf("EOF: %w", agent.ErrModelTransport)
						}
						return agent.Reply{}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							ToolCalls: []agent.ToolCall{
								replaceCall("s1", "svc.go", `mylib.Hello("world")`, `mylib.Hello("acme", "world")`),
								replaceCall("s2", "svc_test.go", `"hi:world"`, `"acme:world"`),
							},
							Finish: agent.FinishToolCalls,
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	st, err := coord1.Run(ctx)
	if err != nil {
		t.Fatalf("Run (with transient transport retry): %v", err)
	}
	if !transportErrInjected {
		t.Fatal("expected ErrModelTransport to be injected and retried cleanly")
	}
	if st.Nodes["my-svc"].Status != workflow.StatusVerified {
		t.Fatalf("expected my-svc verified, got status=%s", st.Nodes["my-svc"].Status)
	}
	// Stateless Publish pushes Draft PR by inspecting remote truth!
	pubDraft, err := coord1.Publish(ctx)
	if err != nil || len(pubDraft) != 1 || pubDraft[0].Action != runtime.PublishPushedDraft {
		t.Fatalf("Publish(draft): %+v err=%v", pubDraft, err)
	}

	// Step 2: Run predictive GOWORK=off release with StrictBaselineTags=true on real git tag v1.4.2 -> v1.5.0!
	if err := coord1.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); err != nil {
		t.Fatalf("Release (v1.4.2 tag -> v1.5.0): %v", err)
	}
	st = coord1.State()
	if st.Nodes["my-svc"].Status != workflow.StatusReadyToMerge {
		t.Fatalf("expected ready_to_merge, got status=%s", st.Nodes["my-svc"].Status)
	}
	if got := st.Release.BaselineResolution["my-svc"]; got != "git_tag" {
		t.Fatalf("expected BaselineResolution[my-svc]=git_tag, got %+v", st.Release.BaselineResolution)
	}
	pubReady, err := coord1.Publish(ctx)
	if err != nil || len(pubReady) != 1 || pubReady[0].Action != runtime.PublishPushedReady {
		t.Fatalf("Publish(ready): %+v err=%v", pubReady, err)
	}
	checkDir := filepath.Join(t.TempDir(), "delivered-tree")
	if err := coord1.CAS().RestoreToNewDir(ctx, st.Nodes["my-svc"].ActiveArtifactID, checkDir); err != nil {
		t.Fatal(err)
	}
	if rawSum, err := os.ReadFile(filepath.Join(checkDir, "go.sum")); err == nil && strings.Contains(string(rawSum), "example.com/my-lib v1.5.0") {
		t.Fatalf("expected synthetic local go.sum hash for v1.5.0 to be stripped from delivered artifact, got:\n%s", string(rawSum))
	}

	// Step 3: Reject my-svc -> stateless Publish inspects live remote Ready PR and demotes it to draft
	// WITHOUT needing any local PR state (eliminates post-crash stale Ready PR window!).
	if err := coord1.Reject(ctx, "my-svc", "alice", "needs rework"); err != nil {
		t.Fatalf("Reject: %v", err)
	}
	pubDemote, err := coord1.Publish(ctx)
	if err != nil || len(pubDemote) != 1 || pubDemote[0].Action != runtime.PublishDemoted {
		t.Fatalf("Publish(demote): %+v err=%v", pubDemote, err)
	}
	prs := prSrv.PRs()
	if len(prs) != 1 || !prs[0].Draft {
		t.Fatalf("expected remote PR to be demoted back to Draft=true, got %+v", prs)
	}

	// Step 4: Cancel ChangeSet -> stateless Publish inspects live remote branch+PR and
	// unconditionally closes PR and deletes remote branch (eliminates post-crash orphan PRs!).
	if err := coord1.Cancel(ctx, "no longer needed"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	pubClose, err := coord1.Publish(ctx)
	if err != nil || len(pubClose) != 1 || pubClose[0].Action != runtime.PublishClosed {
		t.Fatalf("Publish(cancel): %+v err=%v", pubClose, err)
	}
	prs = prSrv.PRs()
	if len(prs) != 1 || !prs[0].Closed {
		t.Fatalf("expected remote PR Closed=true after Cancel+Publish, got %+v", prs)
	}
	branches, err := delivery.ListBareRemoteBranches(ctx, svcBare)
	if err != nil {
		t.Fatal(err)
	}
	wantBranch := delivery.DeterministicBranch(spec.ID, "my-svc")
	for _, b := range branches {
		if b == wantBranch {
			t.Fatalf("expected remote branch %q to be deleted on Cancel+Publish", wantBranch)
		}
	}
	_ = coord1.Close()
}

func TestRuntime_BetweenRoundsCrashRecoveryPreservesGateFeedbackWithoutRerunningLLM(t *testing.T) {
	ctx := context.Background()
	baseDirs, coreV2Dir, _ := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")

	spec := runtime.ChangeSetSpec{
		ID:               "cs-between-rounds",
		StateDir:         stateDir,
		Concurrency:      1,
		MaxRoundsPerNode: 2,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
		},
	}

	// Run 1: Round 1 edits helper.go (forgetting helper_test.go), finishes LLM (PhaseDone),
	// runs Gate (FAILS with test failure feedback), then crashes on Round 2's first model call!
	run1Ctx, cancel1 := context.WithCancel(ctx)
	var round2SawFeedback bool
	coord1, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							ToolCalls: []agent.ToolCall{
								replaceCall("r1", "helper.go", `core.Greet(name)`, `core.Greet("default", name)`),
							},
							Finish: agent.FinishToolCalls,
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{Content: "done round 1", Finish: agent.FinishStop}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Trigger cancellation right after Round 1's Gate failure is recorded by using a custom ModelFactory
	// that cancels on round 2 (second factory invocation).
	_ = coord1.Close()

	var factoryCalls int
	coord1, err = runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			factoryCalls++
			if factoryCalls == 1 {
				return &scriptedModel{
					profile: testBudgetProfile(),
					steps: []func([]agent.Message) (agent.Reply, error){
						func(_ []agent.Message) (agent.Reply, error) {
							return agent.Reply{
								ToolCalls: []agent.ToolCall{
									replaceCall("r1", "helper.go", `core.Greet(name)`, `core.Greet("default", name)`),
								},
								Finish: agent.FinishToolCalls,
							}, nil
						},
						func(_ []agent.Message) (agent.Reply, error) {
							return agent.Reply{Content: "done round 1", Finish: agent.FinishStop}, nil
						},
					},
				}, nil
			}
			// Crash right at start of Round 2 (between Round 1's Gate report and Round 2's first checkpoint)!
			cancel1()
			return &scriptedModel{profile: testBudgetProfile()}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = coord1.Run(run1Ctx)
	_ = coord1.Close()

	// Run 2 (Resume): LastCheckpoint is Round 1 PhaseDone AND LastGate is Round 1 Failed!
	// Coordinator MUST resume directly at Round 2 (NOT re-run Round 1 LLM!) AND pass LastGate.Feedback!
	var resumedCalls int
	coord2, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(msgs []agent.Message) (agent.Reply, error) {
						resumedCalls++
						for _, m := range msgs {
							if strings.Contains(m.Content, "Independent verification failed after round 1") && strings.Contains(m.Content, "TestFormat") {
								round2SawFeedback = true
							}
						}
						return agent.Reply{
							ToolCalls: []agent.ToolCall{
								replaceCall("r2", "helper_test.go", `"[hi:bob]"`, `"[default/hi:bob]"`),
							},
							Finish: agent.FinishToolCalls,
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						resumedCalls++
						return agent.Reply{Content: "fixed test in round 2", Finish: agent.FinishStop}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coord2.Close() }()

	st, err := coord2.Run(ctx)
	if err != nil {
		t.Fatalf("Run #2 resume: %v", err)
	}
	if st.Nodes["helper-lib"].Status != workflow.StatusVerified {
		t.Fatalf("expected verified after between-round resume, got %s (reason=%s)",
			st.Nodes["helper-lib"].Status, st.Nodes["helper-lib"].FailReason)
	}
	if !round2SawFeedback {
		t.Fatal("expected resumed Round 2 prompt to contain LastGate.Feedback from Round 1")
	}
	if resumedCalls != 2 {
		t.Fatalf("expected exactly 2 model calls in resumed Round 2 (without re-running Round 1), got %d", resumedCalls)
	}
}

type flakyForge struct {
	mu      sync.Mutex
	inner   delivery.Forge
	failing map[string]bool
}

func (f *flakyForge) SetFailing(repo string, fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fail {
		f.failing[repo] = true
	} else {
		delete(f.failing, repo)
	}
}

func (f *flakyForge) InspectRemote(ctx context.Context, repo, branch string) (delivery.RemoteBranchState, error) {
	return f.inner.InspectRemote(ctx, repo, branch)
}

func (f *flakyForge) PushBranch(ctx context.Context, repo, branch, expectedOldSHA, baseCommit, snapshotSHA, commitMsg string) (string, error) {
	f.mu.Lock()
	shouldFail := f.failing[repo]
	f.mu.Unlock()
	if shouldFail {
		return "", fmt.Errorf("simulated transient forge outage for %s", repo)
	}
	return f.inner.PushBranch(ctx, repo, branch, expectedOldSHA, baseCommit, snapshotSHA, commitMsg)
}

func (f *flakyForge) EnsurePR(ctx context.Context, repo, branch, idempotencyKey string, draft bool, title, body string) (delivery.PRRef, error) {
	return f.inner.EnsurePR(ctx, repo, branch, idempotencyKey, draft, title, body)
}

func (f *flakyForge) ClosePR(ctx context.Context, repo string, pr delivery.PRRef) error {
	return f.inner.ClosePR(ctx, repo, pr)
}

func (f *flakyForge) DeleteBranch(ctx context.Context, repo, branch string) error {
	return f.inner.DeleteBranch(ctx, repo, branch)
}

func TestRuntime_DecoupledDeliveryFailureDoesNotAbortSchedulingAndConvergesOnRetry(t *testing.T) {
	ctx := context.Background()
	baseDirs, coreV2Dir, bareDirs := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")

	prSrv := deliverytest.NewMockPRServer(nil)
	defer prSrv.Close()
	casStore, err := cas.NewLocalFSStore(filepath.Join(stateDir, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	flaky := &flakyForge{
		inner: &delivery.LocalBareForge{
			Remotes: bareDirs,
			CAS:     casStore,
			PRs:     &deliverytest.MockPRClient{BaseURL: prSrv.URL()},
		},
		failing: map[string]bool{"helper-lib": true},
	}

	spec := runtime.ChangeSetSpec{
		ID:          "cs-decoupled-delivery",
		StateDir:    stateDir,
		Concurrency: 2,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
			{ID: "app-svc", Kind: workflow.KindAgentManaged, Dir: baseDirs["app-svc"]},
		},
	}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		Forge:         flaky,
		ModelFactory: func(repoID string, _ int) (agent.Model, error) {
			if repoID == "helper-lib" {
				return &scriptedModel{
					profile: testBudgetProfile(),
					steps: []func([]agent.Message) (agent.Reply, error){
						func(_ []agent.Message) (agent.Reply, error) {
							return agent.Reply{
								ToolCalls: []agent.ToolCall{
									replaceCall("h1", "helper.go", `core.Greet(name)`, `core.Greet("default", name)`),
									replaceCall("h2", "helper_test.go", `"[hi:bob]"`, `"[default/hi:bob]"`),
								},
								Finish: agent.FinishToolCalls,
							}, nil
						},
						func(_ []agent.Message) (agent.Reply, error) {
							return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
						},
					},
				}, nil
			}
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							ToolCalls: []agent.ToolCall{
								replaceCall("a1", "app.go", `core.Greet(name)`, `core.Greet("default", name)`),
								replaceCall("a2", "app_test.go", `"hi:carol|[hi:carol]"`, `"default/hi:carol|[default/hi:carol]"`),
							},
							Finish: agent.FinishToolCalls,
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coord.Close() }()

	// Run() is pure local kernel: succeeds cleanly even when remote Forge is experiencing outages!
	st, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if st.Nodes["helper-lib"].Status != workflow.StatusVerified || st.Nodes["app-svc"].Status != workflow.StatusVerified {
		t.Fatalf("expected both helper-lib and app-svc verified, got helper=%s app=%s",
			st.Nodes["helper-lib"].Status, st.Nodes["app-svc"].Status)
	}

	// Publish() MUST return a non-nil error when helper-lib fails (so CLI exits non-zero),
	// while still publishing healthy app-svc!
	res1, pubErr := coord.Publish(ctx)
	if pubErr == nil {
		t.Fatal("expected Publish() to return non-nil error when helper-lib Forge push fails")
	}
	if len(res1) != 1 || res1[0].RepoID != "app-svc" || res1[0].Action != runtime.PublishPushedDraft {
		t.Fatalf("expected app-svc published despite helper-lib failure, got %+v", res1)
	}

	// Restore Forge health; stateless Publish() converges both repos cleanly!
	flaky.SetFailing("helper-lib", false)
	res2, err := coord.Publish(ctx)
	if err != nil {
		t.Fatalf("Publish recovery failed: %v", err)
	}
	if len(res2) != 2 {
		t.Fatalf("expected 2 published repos after recovery, got %+v", res2)
	}
}

func TestRuntime_StructuredConcurrencyJoinsWorkersAndPreventsReentry(t *testing.T) {
	ctx := context.Background()
	baseDirs, coreV2Dir, _ := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")

	spec := runtime.ChangeSetSpec{
		ID:          "cs-structured-concurrency",
		StateDir:    stateDir,
		Concurrency: 2,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
		},
	}

	workerEntered := make(chan struct{})
	workerExited := make(chan struct{})
	runCtx, cancelRun := context.WithCancel(ctx)

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						close(workerEntered)
						<-runCtx.Done()
						time.Sleep(40 * time.Millisecond) // prove Run() waits for goroutine exit!
						close(workerExited)
						return agent.Reply{}, runCtx.Err()
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coord.Close() }()

	done := make(chan error, 1)
	go func() {
		_, err := coord.Run(runCtx)
		done <- err
	}()

	<-workerEntered
	// Concurrent Run on the same Coordinator MUST be rejected!
	if _, reenterErr := coord.Run(ctx); reenterErr == nil || !strings.Contains(reenterErr.Error(), "already active") {
		t.Fatalf("expected concurrent Run() to fail with 'already active', got %v", reenterErr)
	}

	cancelRun()
	runErr := <-done
	if runErr == nil {
		t.Fatal("expected canceled Run to return error")
	}
	// Structured concurrency guarantee: workerExited MUST ALREADY be closed when Run() returned!
	select {
	case <-workerExited:
	default:
		t.Fatal("Run() returned before in-flight worker goroutine exited (orphan goroutine leak!)")
	}
}

func TestRuntime_StrictModifiedBumpAndStrictBaselineTagsGuard(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	writeRepo := func(id string, files map[string]string) string {
		dir := filepath.Join(root, "repos", id)
		for rel, content := range files {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		initGit(t, dir)
		return dir
	}

	libBase := writeRepo("lib-a", map[string]string{
		"go.mod": "module example.com/lib-a\n\ngo 1.25.0\n",
		"a.go":   "package liba\n\nfunc V() string { return \"old\" }\n",
	})
	svcBase := writeRepo("svc-b", map[string]string{
		"go.mod":    "module example.com/svc-b\n\ngo 1.25.0\n\nrequire example.com/lib-a v1.4.2\n",
		"b.go":      "package svcb\n\nimport liba \"example.com/lib-a\"\n\nfunc Run() string { return liba.V() }\n",
		"b_test.go": "package svcb\n\nimport \"testing\"\n\nfunc TestRun(t *testing.T) { if Run() != \"old\" { t.Fatal(Run()) } }\n",
	})
	libV2 := filepath.Join(root, "lib-a-v2")
	_ = os.MkdirAll(libV2, 0o755)
	_ = os.WriteFile(filepath.Join(libV2, "go.mod"), []byte("module example.com/lib-a\n\ngo 1.25.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(libV2, "a.go"), []byte("package liba\n\nfunc V() string { return \"new\" }\n"), 0o644)

	// Case 1: Modified External module attempting to reuse v1.4.2 (same version) MUST be rejected!
	specSameVer := runtime.ChangeSetSpec{
		ID:       "cs-same-ver",
		StateDir: filepath.Join(root, "state-same"),
		Repos: []runtime.RepoSource{
			{ID: "lib-a", Kind: workflow.KindExternal, Dir: libBase, TargetDir: libV2, TargetVersion: "v1.4.2"},
			{ID: "svc-b", Kind: workflow.KindAgentManaged, Dir: svcBase, TargetVersion: "v1.5.0"},
		},
	}
	coordSame, err := runtime.Open(ctx, specSameVer, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							ToolCalls: []agent.ToolCall{replaceCall("b1", "b_test.go", `"old"`, `"new"`)},
							Finish:    agent.FinishToolCalls,
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordSame.Run(ctx); err != nil {
		t.Fatalf("Run(same-ver): %v", err)
	}
	if relErr := coordSame.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{}); relErr == nil || !strings.Contains(relErr.Error(), "must strictly bump") {
		t.Fatalf("expected modified module with equal version v1.4.2 to be rejected, got: %v", relErr)
	}
	_ = coordSame.Close()

	// Case 2: StrictBaselineTags=true MUST reject missing git tag v1.4.2, and pass once tagged!
	specStrict := runtime.ChangeSetSpec{
		ID:       "cs-strict-tags",
		StateDir: filepath.Join(root, "state-strict"),
		Repos: []runtime.RepoSource{
			{ID: "lib-a", Kind: workflow.KindExternal, Dir: libBase, TargetDir: libV2, TargetVersion: "v1.5.0"},
			{ID: "svc-b", Kind: workflow.KindAgentManaged, Dir: svcBase, TargetVersion: "v1.5.0"},
		},
	}
	coordStrict, err := runtime.Open(ctx, specStrict, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{
				profile: testBudgetProfile(),
				steps: []func([]agent.Message) (agent.Reply, error){
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{
							ToolCalls: []agent.ToolCall{replaceCall("b1", "b_test.go", `"old"`, `"new"`)},
							Finish:    agent.FinishToolCalls,
						}, nil
					},
					func(_ []agent.Message) (agent.Reply, error) {
						return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
					},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coordStrict.Close() }()
	if _, err := coordStrict.Run(ctx); err != nil {
		t.Fatalf("Run(strict): %v", err)
	}
	if relErr := coordStrict.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); relErr == nil || !strings.Contains(relErr.Error(), "has no real git tag") {
		t.Fatalf("expected StrictBaselineTags to reject missing git tag v1.4.2, got: %v", relErr)
	}
	// Now create the real git tag v1.4.2 -> StrictBaselineTags succeeds with BaselineResolution="git_tag"!
	runGit(t, libBase, "tag", "v1.4.2")
	if relErr := coordStrict.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); relErr != nil {
		t.Fatalf("expected StrictBaselineTags to succeed after tagging v1.4.2, got: %v", relErr)
	}
	if got := coordStrict.State().Release.BaselineResolution["svc-b"]; got != "git_tag" {
		t.Fatalf("expected BaselineResolution[svc-b]=git_tag, got %+v", coordStrict.State().Release.BaselineResolution)
	}
}

func initGit(t *testing.T, dir string) {
	t.Helper()
	runGit(t, dir, "init", "-q", "-b", "main")
	runGit(t, dir, "config", "user.name", "test")
	runGit(t, dir, "config", "user.email", "test@example.com")
	runGit(t, dir, "add", ".")
	runGit(t, dir, "commit", "-q", "-m", "initial")
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v (%s)", args, err, string(out))
	}
}

// A crash/reopen must never reset the ChangeSet-wide model call pool: calls
// admitted before the crash are journaled and still count after recovery.
func TestRuntime_ModelCallPoolSurvivesCrashResume(t *testing.T) {
	ctx := context.Background()
	baseDirs, coreV2Dir, _ := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")

	spec := runtime.ChangeSetSpec{
		ID:                 "cs-durable-call-pool",
		StateDir:           stateDir,
		ReleaseVersion:     "v0.2.0",
		Concurrency:        1,
		MaxTotalModelCalls: 2,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
		},
	}
	profile := testBudgetProfile()

	// Run #1 spends both admitted calls: one tool edit, then a crash mid-call.
	run1Ctx, cancelRun1 := context.WithCancel(ctx)
	coord1, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(string, int) (agent.Model, error) {
			return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
				func([]agent.Message) (agent.Reply, error) {
					return agent.Reply{
						ToolCalls: []agent.ToolCall{
							replaceCall("c1", "helper.go", `core.Greet(name)`, `core.Greet("default", name)`),
							replaceCall("c2", "helper_test.go", `"[hi:bob]"`, `"[default/hi:bob]"`),
						},
						Finish: agent.FinishToolCalls,
					}, nil
				},
				func([]agent.Message) (agent.Reply, error) {
					cancelRun1()
					return agent.Reply{}, context.Canceled
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open #1: %v", err)
	}
	if _, err := coord1.Run(run1Ctx); err == nil {
		t.Fatal("expected run #1 to terminate with context.Canceled")
	}
	_ = coord1.Close()

	// Run #2: the resumed request must be denied by the durable pool, not
	// served by a freshly reset in-memory counter.
	resumedProviderCalls := 0
	coord2, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(string, int) (agent.Model, error) {
			return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
				func([]agent.Message) (agent.Reply, error) {
					resumedProviderCalls++
					return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open #2: %v", err)
	}
	defer func() { _ = coord2.Close() }()

	if got := coord2.State().ModelCalls["helper-lib"]; got != 2 {
		t.Fatalf("expected 2 journaled admissions recovered after reopen, got %d", got)
	}
	st, err := coord2.Run(ctx)
	if err != nil {
		t.Fatalf("Run #2: %v", err)
	}
	if resumedProviderCalls != 0 {
		t.Fatalf("provider must not be called once the durable pool is exhausted, got %d calls", resumedProviderCalls)
	}
	n := st.Nodes["helper-lib"]
	if n.Status != workflow.StatusFailed || !strings.Contains(n.FailReason, "budget exhausted") {
		t.Fatalf("expected helper-lib failed on exhausted pool, got %s (%s)", n.Status, n.FailReason)
	}
	if st.TotalModelCalls() != 2 {
		t.Fatalf("denied requests must not be journaled; total=%d", st.TotalModelCalls())
	}
}

// Control-plane commands must operate on an existing ChangeSet without any
// execution side effects (bootstrap, baseline capture, upstream ingest).
func TestRuntime_ControlOnlyOpenHasNoExecutionSideEffects(t *testing.T) {
	ctx := context.Background()
	baseDirs, coreV2Dir, _ := buildThreeRepoFixture(t)
	stateDir := filepath.Join(t.TempDir(), "state")
	spec := runtime.ChangeSetSpec{
		ID:             "cs-control-only",
		StateDir:       stateDir,
		ReleaseVersion: "v0.2.0",
		Concurrency:    1,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
		},
	}

	// No ChangeSet yet: control mode must refuse and create nothing.
	if _, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true}); err == nil {
		t.Fatal("control-only open must refuse to bootstrap a new ChangeSet")
	}
	if _, err := os.Stat(stateDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("control-only open must not create the state dir, stat err=%v", err)
	}

	// Bootstrap through the execution path (captures baselines, ingests core-lib v2).
	coord, err := runtime.Open(ctx, spec, runtime.Options{Backend: execution.Local{}, SkipCacheWarm: true})
	if err != nil {
		t.Fatalf("bootstrap Open: %v", err)
	}
	seqAfterBootstrap := coord.State().LastSeq
	_ = coord.Close()

	// The upstream target moves on disk; an execution Open would ingest it, a
	// control-only Open must not.
	if err := os.WriteFile(filepath.Join(coreV2Dir, "extra.go"), []byte("package core\n\nconst Extra = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctl, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true})
	if err != nil {
		t.Fatalf("control-only Open: %v", err)
	}
	if got := ctl.State().LastSeq; got != seqAfterBootstrap {
		t.Fatalf("control-only Open appended events: seq %d -> %d", seqAfterBootstrap, got)
	}
	if _, err := ctl.Run(ctx); !errors.Is(err, runtime.ErrControlOnly) {
		t.Fatalf("Run must be refused in control-only mode, got %v", err)
	}
	if err := ctl.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{}); !errors.Is(err, runtime.ErrControlOnly) {
		t.Fatalf("release must be refused in control-only mode, got %v", err)
	}
	if err := ctl.IngestUpstreamRevision(ctx, "core-lib", coreV2Dir, ""); !errors.Is(err, runtime.ErrControlOnly) {
		t.Fatalf("upstream ingest must be refused in control-only mode, got %v", err)
	}
	if err := ctl.Cancel(ctx, "operator stop"); err != nil {
		t.Fatalf("Cancel in control-only mode: %v", err)
	}
	if st := ctl.State(); st.LastSeq != seqAfterBootstrap+1 {
		t.Fatalf("expected exactly the cancel event, seq %d -> %d", seqAfterBootstrap, st.LastSeq)
	}
	_ = ctl.Close()

	// A spec that does not describe this ChangeSet fails closed.
	wrong := spec
	wrong.Repos = append(append([]runtime.RepoSource(nil), spec.Repos...),
		runtime.RepoSource{ID: "app-svc", Kind: workflow.KindAgentManaged, Dir: baseDirs["app-svc"]})
	if _, err := runtime.Open(ctx, wrong, runtime.Options{ControlOnly: true}); err == nil {
		t.Fatal("control-only open with a mismatched spec must fail")
	}
}

// unitEditCalls threads the new tenant parameter through helper-lib's OWN API
// and updates its caller in app-svc: a cross-repo change one unit session can
// make atomically (paths are prefixed with the repo directory).
func unitEditCalls() []agent.ToolCall {
	return []agent.ToolCall{
		replaceCall("u1", "helper-lib/helper.go", `func Format(name string) string { return "[" + core.Greet(name) + "]" }`,
			`func Format(tenant, name string) string { return "[" + core.Greet(tenant, name) + "]" }`),
		replaceCall("u2", "helper-lib/helper_test.go", `if got := Format("bob"); got != "[hi:bob]" {`,
			`if got := Format("t", "bob"); got != "[t/hi:bob]" {`),
		replaceCall("u3", "app-svc/app.go", `core.Greet(name) + "|" + helper.Format(name)`,
			`core.Greet("t", name) + "|" + helper.Format("t", name)`),
		replaceCall("u4", "app-svc/app_test.go", `"hi:carol|[hi:carol]"`, `"t/hi:carol|[t/hi:carol]"`),
	}
}

func unitSpec(t *testing.T, id string) (runtime.ChangeSetSpec, string) {
	t.Helper()
	baseDirs, coreV2Dir, _ := buildThreeRepoFixture(t)
	return runtime.ChangeSetSpec{
		ID:                 id,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		ReleaseVersion:     "v0.2.0",
		Concurrency:        2,
		Granularity:        runtime.GranularitySingle,
		MaxTotalModelCalls: 20,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
			{ID: "app-svc", Kind: workflow.KindAgentManaged, Dir: baseDirs["app-svc"]},
		},
	}, coreV2Dir
}

func TestRuntime_MultiRepoUnitCoEditsCrossRepoAPIChange(t *testing.T) {
	ctx := context.Background()
	spec, _ := unitSpec(t, "cs-unit-single")
	profile := testBudgetProfile()

	var factoryRepos []string
	var checkOutput string
	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(repoID string, _ int) (agent.Model, error) {
			factoryRepos = append(factoryRepos, repoID)
			return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
				func(msgs []agent.Message) (agent.Reply, error) {
					sys := msgs[0].Content
					if !strings.Contains(sys, "WORK UNIT") || !strings.Contains(sys, "helper-lib + app-svc") {
						return agent.Reply{}, fmt.Errorf("unit system prompt missing unit framing:\n%s", sys)
					}
					return agent.Reply{ToolCalls: unitEditCalls(), Finish: agent.FinishToolCalls}, nil
				},
				func([]agent.Message) (agent.Reply, error) {
					return agent.Reply{ToolCalls: []agent.ToolCall{{ID: "chk", Name: "go_check", Arguments: `{"kind":"test"}`}}, Finish: agent.FinishToolCalls}, nil
				},
				func(msgs []agent.Message) (agent.Reply, error) {
					for _, m := range msgs {
						if m.Role == agent.RoleTool && m.ToolCallID == "chk" {
							checkOutput = m.Content
						}
					}
					return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = coord.Close() }()

	st0 := coord.State()
	if st0.Nodes["helper-lib"].Unit != "unit:helper-lib" || st0.Nodes["app-svc"].Unit != "unit:helper-lib" {
		t.Fatalf("expected both agent repos in unit:helper-lib, got %q / %q", st0.Nodes["helper-lib"].Unit, st0.Nodes["app-svc"].Unit)
	}

	st, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	for _, id := range []string{"helper-lib", "app-svc"} {
		if n := st.Nodes[id]; n.Status != workflow.StatusVerified {
			t.Fatalf("%s = %s (%s)", id, n.Status, n.FailReason)
		}
	}
	if !reflect.DeepEqual(factoryRepos, []string{"helper-lib"}) {
		t.Fatalf("expected exactly one agent session (lead helper-lib), got %v", factoryRepos)
	}
	if !strings.Contains(checkOutput, "=== helper-lib ===") || !strings.Contains(checkOutput, "=== app-svc ===") || !strings.Contains(checkOutput, "go test passed") {
		t.Fatalf("unit go_check must test every member:\n%s", checkOutput)
	}
	if got, want := st.Nodes["app-svc"].PinnedUpstreams["helper-lib"], st.Nodes["helper-lib"].ActiveArtifactID; got != want {
		t.Fatalf("app-svc must be pinned to its sibling's verified artifact: %q != %q", got, want)
	}
	if st.ModelCalls["helper-lib"] != 3 || st.ModelCalls["app-svc"] != 0 {
		t.Fatalf("unit calls must be charged to the lead: %v", st.ModelCalls)
	}
	// The verified artifacts are per repo (delivery stays per repo).
	dir := filepath.Join(t.TempDir(), "app")
	if err := coord.CAS().RestoreToNewDir(ctx, st.Nodes["app-svc"].ActiveArtifactID, dir); err != nil {
		t.Fatal(err)
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, "app.go")); !strings.Contains(string(raw), `helper.Format("t", name)`) {
		t.Fatalf("app-svc artifact missing co-edit:\n%s", raw)
	}
}

func TestRuntime_MultiRepoUnitCrashResumesFromLeadCheckpoint(t *testing.T) {
	ctx := context.Background()
	spec, _ := unitSpec(t, "cs-unit-resume")
	profile := testBudgetProfile()

	run1Ctx, cancel := context.WithCancel(ctx)
	coord1, err := runtime.Open(ctx, spec, runtime.Options{
		Backend: execution.Local{}, SkipCacheWarm: true,
		ModelFactory: func(string, int) (agent.Model, error) {
			return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
				func([]agent.Message) (agent.Reply, error) {
					return agent.Reply{ToolCalls: unitEditCalls(), Finish: agent.FinishToolCalls}, nil
				},
				func([]agent.Message) (agent.Reply, error) { cancel(); return agent.Reply{}, context.Canceled },
			}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord1.Run(run1Ctx); err == nil {
		t.Fatal("run #1 should be interrupted")
	}
	_ = coord1.Close()

	coord2, err := runtime.Open(ctx, spec, runtime.Options{
		Backend: execution.Local{}, SkipCacheWarm: true,
		ModelFactory: func(string, int) (agent.Model, error) {
			return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
				func(msgs []agent.Message) (agent.Reply, error) {
					for _, m := range msgs {
						if m.Role == agent.RoleTool {
							return agent.Reply{Content: "resumed", Finish: agent.FinishStop}, nil
						}
					}
					return agent.Reply{}, fmt.Errorf("resumed continuation lost the unit's tool results")
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coord2.Close() }()
	pre := coord2.State()
	if pre.Nodes["helper-lib"].Status != workflow.StatusRunning || pre.Nodes["app-svc"].Status != workflow.StatusRunning || pre.Nodes["helper-lib"].LastCheckpoint == nil {
		t.Fatalf("both members should be running with a lead checkpoint: %+v / %+v", pre.Nodes["helper-lib"], pre.Nodes["app-svc"])
	}
	st, err := coord2.Run(ctx)
	if err != nil {
		t.Fatalf("Run #2: %v", err)
	}
	for _, id := range []string{"helper-lib", "app-svc"} {
		if n := st.Nodes[id]; n.Status != workflow.StatusVerified || n.Attempt != 1 {
			t.Fatalf("%s = %s attempt %d (%s)", id, n.Status, n.Attempt, n.FailReason)
		}
	}
}
