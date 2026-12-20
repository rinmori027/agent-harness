package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
		if n.DraftPR == nil || n.ReadyPR == nil {
			t.Fatalf("expected both DraftPR and ReadyPR recorded for %s, got draft=%+v ready=%+v", id, n.DraftPR, n.ReadyPR)
		}
		if n.ReadyPR.HeadSHA == n.DraftPR.HeadSHA {
			t.Fatalf("expected ReadyPR to push new bumped go.mod commit distinct from DraftPR for %s", id)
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
