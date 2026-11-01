package stepresume

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/trace"
)

type fixtureModel struct{ root, fault string }

func fixtureProfile() budget.Profile {
	return budget.Profile{Provider: "controlled", Endpoint: "fixture://step-resume", Model: "p2-fixture", ContextTokens: 128, MaxOutputTokens: 32, SourceSHA256: strings.Repeat("a", 64), VerifiedAt: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
}
func (m fixtureModel) BudgetProfile() (budget.Profile, error) { return fixtureProfile(), nil }
func (m fixtureModel) Complete(ctx context.Context, messages []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
	one, two := false, false
	for _, msg := range messages {
		if msg.Role == agent.RoleTool {
			one = one || msg.ToolCallID == "edit-one"
			two = two || msg.ToolCallID == "edit-two"
		}
	}
	if one && !two && m.fault == "model_inflight" {
		fixtureBlock(m.root)
	}
	r := agent.Reply{Finish: agent.FinishToolCalls, Usage: &agent.Usage{InputTokens: 6, OutputTokens: 4, TotalTokens: 10}}
	switch {
	case two:
		r.Finish = agent.FinishStop
		r.Content = "completed two edits"
	case one:
		r.ToolCalls = []agent.ToolCall{{ID: "edit-two", Name: "replace_text", Arguments: `{"path":"value.txt","old":"one","new":"two"}`}}
	default:
		r.ToolCalls = []agent.ToolCall{{ID: "edit-one", Name: "replace_text", Arguments: `{"path":"value.txt","old":"zero","new":"one"}`}, {ID: "read-one", Name: "read_file", Arguments: `{"root":"workspace","path":"value.txt"}`}}
	}
	return r, nil
}

type fixtureExecutor struct {
	agent.ToolExecutor
	root, fault string
}

func (e fixtureExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	r, err := e.ToolExecutor.Execute(ctx, call)
	if err == nil && (e.fault == "tool_execute" || e.fault == "external_tool") && call.ID == "edit-two" {
		fixtureBlock(e.root)
	}
	return r, err
}

func fixtureBlock(root string) {
	if err := os.WriteFile(filepath.Join(root, "ready"), []byte("ready"), 0600); err != nil {
		panic(err)
	}
	for {
		time.Sleep(time.Second)
	}
}

func fixtureConfig(t *testing.T, root, fault string, deadline time.Time) Config {
	t.Helper()
	w := filepath.Join(root, "workspace")
	r, e := repotools.New(repotools.Config{Workspace: w})
	if e != nil {
		t.Fatal(e)
	}
	effects := map[string]Effect{"list_files": ReadOnly, "read_file": ReadOnly, "search": ReadOnly, "replace_text": WorkspaceWrite}
	if fault == "external_tool" {
		effects["replace_text"] = External
	}
	c := Config{Directory: filepath.Join(root, "session"), Workspace: w, BindingSHA256: strings.Repeat("b", 64), ResourceScope: "fixture-no-process-tools", Effects: effects, Profile: fixtureProfile(), BudgetLimits: budget.Limits{MaxCalls: 8, MaxTokens: 2000}, Deadline: deadline,
		CheckResources: func(context.Context) (ResourceEvidence, error) {
			return ResourceEvidence{Scope: "fixture-no-process-tools", Quiescent: true, CheckedAt: time.Now()}, nil
		},
		Loop: agent.Loop{ModelName: "p2-fixture", Model: fixtureModel{root, fault}, Executor: fixtureExecutor{r, root, fault}, Tools: r.Specs(), Limits: agent.Limits{MaxModelCalls: 8, MaxToolCalls: 8}, CompletionPolicy: agent.FinalResponseV1}}
	if fault != "" {
		c.Observe = func(e Event) {
			var h head
			if e.Sequence == 5 && e.Kind == fault {
				fixtureBlock(root)
			}
			if e.Kind == "checkpoint_staged" {
				// Inspect the synced pending file, not a guessed call index.
				paths, _ := filepath.Glob(filepath.Join(c.Directory, "checkpoints", ".step-pending-*"))
				if len(paths) != 1 {
					return
				}
				var cp checkpoint
				if readRecord(paths[0], &cp) != nil {
					return
				}
				if fault == "activation_checkpoint" && e.Generation == 2 {
					fixtureBlock(root)
				}
				if fault == "model_settled" && cp.Continuation.Phase == agent.PhaseToolsReady && cp.Continuation.Result.ModelCalls == 2 {
					fixtureBlock(root)
				}
				if fault == "checkpoint_write" && cp.Continuation.Phase == agent.PhaseToolsReady && cp.Continuation.NextTool == 1 && cp.Continuation.Result.ModelCalls == 1 {
					fixtureBlock(root)
				}
			}
			if fault == "process_kill" && e.Kind == "checkpoint_committed" && readRecord(filepath.Join(c.Directory, "head.json"), &h) == nil {
				var cp checkpoint
				if readRecord(filepath.Join(c.Directory, "checkpoints", h.SHA256+".json"), &cp) == nil && cp.Continuation.Phase == agent.PhaseToolsReady && cp.Continuation.NextTool == 1 && cp.Continuation.Result.ModelCalls == 1 {
					fixtureBlock(root)
				}
			}
			if fault == "completed_checkpoint" && e.Kind == "checkpoint_committed" && readRecord(filepath.Join(c.Directory, "head.json"), &h) == nil {
				var cp checkpoint
				if readRecord(filepath.Join(c.Directory, "checkpoints", h.SHA256+".json"), &cp) == nil && cp.Continuation.Phase == agent.PhaseDone {
					fixtureBlock(root)
				}
			}
		}
	}
	return c
}

func newFixture(t *testing.T) (string, time.Time) {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "workspace"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "workspace", "value.txt"), []byte("zero"), 0600); err != nil {
		t.Fatal(err)
	}
	return root, time.Now().UTC().Add(5 * time.Minute)
}

func TestSessionNormalAndReadOnlyReentry(t *testing.T) {
	root, deadline := newFixture(t)
	c := fixtureConfig(t, root, "", deadline)
	r, err := Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
	if err != nil || r.Reason != agent.ExitCompleted || r.ModelCalls != 3 || r.ToolCalls != 3 {
		t.Fatalf("%+v %v", r, err)
	}
	assertSessionTrace(t, filepath.Join(c.Directory, "generations", "000001", "trace.jsonl"), r)
	before, err := os.ReadFile(filepath.Join(c.Directory, "generations", "000001", "budget", "budget.json"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := Resume(context.Background(), c)
	if err != nil || digest(again) != digest(r) {
		t.Fatalf("reentry: %+v %v", again, err)
	}
	after, _ := os.ReadFile(filepath.Join(c.Directory, "generations", "000001", "budget", "budget.json"))
	if string(before) != string(after) {
		t.Fatal("reentry mutated ledger")
	}
	c.BindingSHA256 = strings.Repeat("c", 64)
	if _, err = Resume(context.Background(), c); !errors.Is(err, ErrUnsafeResume) {
		t.Fatalf("changed binding accepted: %v", err)
	}
}

func assertSessionTrace(t *testing.T, path string, want agent.Result) {
	t.Helper()
	log, err := trace.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	recording, err := agent.RecordingFromTrace(log)
	if err != nil {
		t.Fatal(err)
	}
	r, err := agent.ReplayRecording(context.Background(), recording)
	if err != nil || digest(r) != digest(want) {
		t.Fatalf("session trace replay: %+v %v", r, err)
	}
}

func TestSessionChild(t *testing.T) {
	root := os.Getenv("P2_SESSION_CHILD_ROOT")
	if root == "" {
		return
	}
	deadline, err := time.Parse(time.RFC3339Nano, os.Getenv("P2_SESSION_CHILD_DEADLINE"))
	if err != nil {
		t.Fatal(err)
	}
	c := fixtureConfig(t, root, os.Getenv("P2_SESSION_CHILD_FAULT"), deadline)
	if os.Getenv("P2_SESSION_CHILD_MODE") == "resume" {
		_, err = Resume(context.Background(), c)
	} else {
		_, err = Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Fatal("fault injection did not block")
}

func killFixture(t *testing.T, root, fault string, deadline time.Time) {
	t.Helper()
	mode := "start"
	if _, err := os.Stat(filepath.Join(root, "session", "session.json")); err == nil {
		mode = "resume"
	}
	if err := os.Remove(filepath.Join(root, "ready")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestSessionChild$", "-test.timeout=25s")
	command.Env = append(os.Environ(), "P2_SESSION_CHILD_ROOT="+root, "P2_SESSION_CHILD_FAULT="+fault, "P2_SESSION_CHILD_DEADLINE="+deadline.Format(time.RFC3339Nano), "P2_SESSION_CHILD_MODE="+mode)
	var output strings.Builder
	command.Stdout = &output
	command.Stderr = &output
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	waited := false
	defer func() {
		if !waited {
			_ = command.Process.Kill()
			<-done
		}
	}()
	until := time.Now().Add(15 * time.Second)
	for time.Now().Before(until) {
		if _, err := os.Stat(filepath.Join(root, "ready")); err == nil {
			if err = command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			err = <-done
			waited = true
			if err == nil {
				t.Fatal("child was not killed")
			}
			return
		}
		select {
		case err := <-done:
			waited = true
			t.Fatalf("child exited before fault: %v\n%s", err, output.String())
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("fault not reached: %s\n%s", fault, output.String())
}

func TestSessionCrashAndResume(t *testing.T) {
	for _, fault := range []string{"model_inflight", "model_settled", "tool_execute", "checkpoint_write", "process_kill", "checkpoint_partial", "checkpoint_published", "head_staged", "head_published"} {
		t.Run(fault, func(t *testing.T) {
			root, deadline := newFixture(t)
			killFixture(t, root, fault, deadline)
			c := fixtureConfig(t, root, "", deadline)
			var original budget.Snapshot
			p := filepath.Join(c.Directory, "generations", "000001", "budget", "budget.json")
			if err := readRecord(p, &original); err != nil {
				t.Fatal(err)
			}
			originalSHA := digest(original)
			r, err := Resume(context.Background(), c)
			if err != nil || r.Reason != agent.ExitCompleted {
				t.Fatalf("resume: %+v %v", r, err)
			}
			assertSessionTrace(t, filepath.Join(c.Directory, "generations", "000002", "trace.jsonl"), r)
			content, _ := os.ReadFile(filepath.Join(root, "workspace", "value.txt"))
			if string(content) != "two" {
				t.Fatalf("workspace: %s", content)
			}
			var result receipt
			if err = readRecord(filepath.Join(c.Directory, "generations", "000002", "result.json"), &result); err != nil {
				t.Fatal(err)
			}
			if err = budget.ValidateSnapshot(result.Budget); err != nil {
				t.Fatal(err)
			}
			wantKnown, wantUnknown := int64(30), int64(0)
			if fault == "model_settled" {
				wantKnown = 40
			}
			if fault == "model_inflight" {
				wantUnknown = 160
			}
			if got := result.Budget.Totals; got.KnownTokens != wantKnown || got.UnknownTokens != wantUnknown || got.ReservedTokens != 0 {
				t.Fatalf("lost/duplicate budget: %+v", got)
			}
			var preserved budget.Snapshot
			if err = readRecord(p, &preserved); err != nil || digest(preserved) != originalSHA {
				t.Fatalf("original ledger mutated: %v", err)
			}
			if fault == "model_inflight" || fault == "model_settled" {
				if r.ModelCalls != 4 {
					t.Fatalf("lost model attempt: %d", r.ModelCalls)
				}
			}
			if fault == "tool_execute" || fault == "checkpoint_write" || fault == "checkpoint_partial" || fault == "checkpoint_published" || fault == "head_staged" {
				if r.ToolCalls != 4 {
					t.Fatalf("lost tool attempt: %d", r.ToolCalls)
				}
			}
		})
	}
}

func TestLatestBudgetAnchorCannotBeReplaced(t *testing.T) {
	root, deadline := newFixture(t)
	if _, err := Start(context.Background(), fixtureConfig(t, root, "", deadline), []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); err != nil {
		t.Fatal(err)
	}
	var r receipt
	if err := readRecord(filepath.Join(root, "session", "generations", "000001", "result.json"), &r); err != nil {
		t.Fatal(err)
	}
	_, id, err := normalize(fixtureConfig(t, root, "", deadline))
	if err != nil {
		t.Fatal(err)
	}
	if err = extendsBudget(r.Budget, r.Budget, id); err != nil {
		t.Fatal(err)
	}
	old := r.Budget
	old.Calls = old.Calls[:len(old.Calls)-1]
	old.Totals.Calls--
	old.Totals.KnownTokens -= 10
	a := old.Targets["task"]
	a.Totals = old.Totals
	old.Targets = map[string]budget.Account{"task": a}
	if err = budget.ValidateSnapshot(old); err != nil {
		t.Fatal(err)
	}
	if err = extendsBudget(r.Budget, old, id); !errors.Is(err, ErrUnsafeResume) {
		t.Fatal("older valid ledger accepted")
	}
}

func TestTerminalCheckpointDoesNotActivateNewBudget(t *testing.T) {
	root, deadline := newFixture(t)
	killFixture(t, root, "completed_checkpoint", deadline)
	c := fixtureConfig(t, root, "", deadline)
	p := filepath.Join(c.Directory, "generations", "000001", "budget", "budget.json")
	before, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	r, err := Resume(context.Background(), c)
	if err != nil || r.Reason != agent.ExitCompleted || r.ModelCalls != 3 {
		t.Fatalf("terminal recovery: %+v %v", r, err)
	}
	after, _ := os.ReadFile(p)
	if string(before) != string(after) {
		t.Fatal("terminal recovery changed budget")
	}
	if _, err = os.Stat(filepath.Join(c.Directory, "generations", "000002")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("terminal checkpoint activated new budget")
	}
	if _, err = Resume(context.Background(), c); err != nil {
		t.Fatalf("materialized result reentry: %v", err)
	}
}

func TestRecoveryCanItselfBeKilledWithoutRefundingUnknown(t *testing.T) {
	for _, again := range []string{"model_inflight", "activation_checkpoint"} {
		t.Run(again, func(t *testing.T) {
			root, deadline := newFixture(t)
			killFixture(t, root, "model_inflight", deadline)
			killFixture(t, root, again, deadline)
			c := fixtureConfig(t, root, "", deadline)
			r, err := Resume(context.Background(), c)
			if err != nil || r.Reason != agent.ExitCompleted {
				t.Fatalf("second recovery: %+v %v", r, err)
			}
			var out receipt
			if err = readRecord(filepath.Join(c.Directory, "generations", "000003", "result.json"), &out); err != nil {
				t.Fatal(err)
			}
			wantUnknown, wantCalls := int64(160), 4
			if again == "model_inflight" {
				wantUnknown = 320
				wantCalls = 5
			}
			if out.Budget.Totals.UnknownTokens != wantUnknown || out.Budget.Totals.KnownTokens != 30 || out.Budget.Totals.Calls != int64(wantCalls) || r.ModelCalls != wantCalls {
				t.Fatalf("budget or local limits reset: %+v result=%+v", out.Budget.Totals, r)
			}
		})
	}
}

func TestUnsafeRecoveryDoesNotAllocateOrDispatch(t *testing.T) {
	for _, what := range []string{"workspace_drift", "resource_live", "external_no_idempotency", "budget_source"} {
		t.Run(what, func(t *testing.T) {
			root, deadline := newFixture(t)
			fault := "process_kill"
			if what == "external_no_idempotency" {
				fault = "external_tool"
			}
			killFixture(t, root, fault, deadline)
			c := fixtureConfig(t, root, "", deadline)
			switch what {
			case "workspace_drift":
				if err := os.WriteFile(filepath.Join(c.Workspace, "value.txt"), []byte("external edit"), 0600); err != nil {
					t.Fatal(err)
				}
			case "resource_live":
				c.CheckResources = func(context.Context) (ResourceEvidence, error) {
					return ResourceEvidence{Scope: c.ResourceScope, CheckedAt: time.Now(), Quiescent: false}, nil
				}
			case "external_no_idempotency":
				c.Effects["replace_text"] = External
			case "budget_source":
				var state budget.Snapshot
				p := filepath.Join(c.Directory, "generations", "000001", "budget", "budget.json")
				if err := readRecord(p, &state); err != nil {
					t.Fatal(err)
				}
				state.CampaignID = "different-session"
				if err := publish(p, state, true, nil); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := Resume(context.Background(), c); !errors.Is(err, ErrUnsafeResume) {
				t.Fatalf("unsafe resume: %v", err)
			}
			if _, err := os.Stat(filepath.Join(c.Directory, "generations", "000002")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("allocated unsafe generation: %v", err)
			}
		})
	}
}

func TestBudgetExhaustionIsTerminalAndCumulative(t *testing.T) {
	root, deadline := newFixture(t)
	c := fixtureConfig(t, root, "", deadline)
	c.BudgetLimits.MaxCalls = 1
	r, err := Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
	if !errors.Is(err, agent.ErrModelBudget) || r.Reason != agent.ExitLimitReached {
		t.Fatalf("budget stop: %+v %v", r, err)
	}
	var result receipt
	if err = readRecord(filepath.Join(c.Directory, "generations", "000001", "result.json"), &result); err != nil {
		t.Fatal(err)
	}
	if result.Budget.Totals.Calls != 1 || result.Budget.Totals.KnownTokens != 10 || len(result.Budget.Rejections) != 1 {
		t.Fatalf("budget: %+v", result.Budget)
	}
	again, err := Resume(context.Background(), c)
	if err == nil || digest(again) != digest(r) {
		t.Fatalf("failed run retried: %+v %v", again, err)
	}
	if _, err = os.Stat(filepath.Join(c.Directory, "generations", "000002")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("exhausted session activated")
	}
}

func TestParentAliasCannotPutBudgetInsideWorkspace(t *testing.T) {
	root, deadline := newFixture(t)
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(filepath.Join(root, "workspace"), alias); err != nil {
		t.Fatal(err)
	}
	c := fixtureConfig(t, root, "", deadline)
	c.Directory = filepath.Join(alias, "session")
	if _, err := Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); err == nil {
		t.Fatal("budget material allowed inside workspace through alias")
	}
	if _, err := os.Stat(filepath.Join(c.Workspace, "session")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("created aliased session")
	}
}

func TestRecordRejectsNoncanonicalAndPartialData(t *testing.T) {
	p := filepath.Join(t.TempDir(), "r.json")
	for _, s := range []string{`{"version":1,"version":1}`, `{"version":`, "{}\n{}\n"} {
		if err := os.WriteFile(p, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
		var h head
		if err := readRecord(p, &h); err == nil {
			t.Fatalf("accepted %q", s)
		}
	}
}
