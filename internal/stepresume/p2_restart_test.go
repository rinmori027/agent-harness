package stepresume

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/trace"
	"github.com/secacy/agent-harness/internal/writer"
)

type p2RestartResult struct {
	Result             agent.Result    `json:"result"`
	Budget             budget.Snapshot `json:"budget"`
	SourceModelCalls   int             `json:"source_model_calls"`
	SourceToolCalls    int             `json:"source_tool_calls"`
	SourceBudgetSHA256 string          `json:"source_budget_sha256"`
	CheckpointSHA256   string          `json:"checkpoint_sha256"`
	Directory          string          `json:"directory,omitempty"`
	BudgetView         string          `json:"budget_view"`
}

type p2RestartActivation struct {
	Version            int              `json:"version"`
	IdentitySHA256     string           `json:"identity_sha256"`
	CheckpointSHA256   string           `json:"checkpoint_sha256"`
	SourceBudgetSHA256 string           `json:"source_budget_sha256"`
	InitialSHA256      string           `json:"initial_sha256"`
	Messages           []agent.Message  `json:"messages"`
	Remaining          agent.Limits     `json:"remaining"`
	Deadline           time.Time        `json:"deadline"`
	Seed               budget.Snapshot  `json:"seed"`
	Resources          ResourceEvidence `json:"resources"`
	IdempotencyProof   string           `json:"idempotency_proof,omitempty"`
}

// p2Restart is an experiment control, deliberately unavailable to production
// callers. The caller holds the outer host lock for the entire comparison.
// This helper keeps the source writer lock, and never writes source evidence.
func p2Restart(ctx context.Context, c Config, initial Tree, messages []agent.Message) (out p2RestartResult, err error) {
	c, id, err := normalize(c)
	if err != nil {
		return out, err
	}
	l, err := writer.Open(c.Directory)
	if err != nil {
		return out, err
	}
	defer l.Close()
	s := session{config: c, id: id, lease: l}
	var stored identity
	if err = readRecord(s.path("session.json"), &stored); err != nil {
		return out, err
	}
	if digest(stored) != digest(id) {
		return out, ErrUnsafeResume
	}
	entries, err := os.ReadDir(s.path("generations"))
	if err != nil || len(entries) == 0 {
		return out, errors.Join(ErrUnsafeResume, err)
	}
	for i, entry := range entries {
		if !entry.IsDir() || entry.Name() != fmt.Sprintf("%06d", i+1) {
			return out, ErrUnsafeResume
		}
	}
	s.generation = len(entries)
	if err = s.loadCheckpoint(); err != nil {
		return out, err
	}
	var current budget.Snapshot
	if err = readRecord(s.genPath(s.generation, "budget", "budget.json"), &current); err != nil {
		return out, err
	}
	if err = extendsBudget(s.last.Budget, current, id); err != nil {
		return out, err
	}
	if err = s.validateGenerations(current); err != nil {
		return out, err
	}
	evidence, err := s.resources(ctx)
	if err != nil {
		return out, err
	}
	state := s.last.Continuation
	if state.ModelName != id.ModelName || state.Limits != id.Limits || state.CompletionPolicy != id.CompletionPolicy || digest(state.Tools) != digest(id.Tools) {
		return out, ErrUnsafeResume
	}
	out = p2RestartResult{Budget: current, SourceModelCalls: state.Result.ModelCalls, SourceToolCalls: state.Result.ToolCalls,
		SourceBudgetSHA256: digest(current), CheckpointSHA256: digest(s.last), BudgetView: "ledger"}
	var historical receipt
	if err = readRecord(s.genPath(s.generation, "result.json"), &historical); err == nil {
		if historical.Version != 1 || historical.Generation != s.generation || historical.IdentitySHA256 != digest(id) || historical.CheckpointSHA256 != out.CheckpointSHA256 || digest(historical.Budget) != digest(current) || historical.Error == "" && (state.Phase != agent.PhaseDone || digest(state.Result) != digest(historical.Result)) {
			return out, ErrUnsafeResume
		}
		out.Result = historical.Result
		if historical.Error != "" {
			return out, fmt.Errorf("recorded session failure: %s", historical.Error)
		}
		return out, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return out, err
	}
	if state.Phase == agent.PhaseDone {
		out.Result = state.Result
		if state.Failure != nil {
			return out, state.Failure
		}
		return out, nil
	}
	proof := ""
	if state.Phase == agent.PhaseToolInFlight {
		call := state.Pending[state.NextTool]
		if id.Effects[call.Name] == External {
			if c.RetryExternal == nil {
				return out, errors.Join(ErrUnsafeResume, errors.New("restart external tool has no idempotency proof"))
			}
			proof, err = c.RetryExternal(ctx, call)
			if err != nil || proof == "" {
				return out, errors.Join(ErrUnsafeResume, errors.New("restart external tool needs a durable idempotency proof"), err)
			}
		}
	}
	// Bind the supplied baseline to the first committed state, rather than
	// silently treating a changed prompt or tree as the same experiment.
	first := s.last
	for first.Sequence > 1 {
		if err = readRecord(s.path("checkpoints", first.Previous+".json"), &first); err != nil {
			return out, err
		}
	}
	if initial.Validate() != nil || initial.Digest() != first.Workspace.Digest() || !reflect.DeepEqual(messages, first.Continuation.Initial) || !reflect.DeepEqual(messages, state.Initial) {
		return out, errors.Join(ErrUnsafeResume, errors.New("restart baseline differs from original inputs"))
	}
	at := time.Now().UTC()
	seed, err := budget.RecoverSnapshot(current, "comparison-restart", at)
	if err != nil {
		return out, err
	}
	out.Budget, out.BudgetView = seed, "audit"
	remaining := agent.Limits{MaxModelCalls: id.Limits.MaxModelCalls - out.SourceModelCalls, MaxToolCalls: id.Limits.MaxToolCalls - out.SourceToolCalls}
	// A fixed exclusive directory means a failed comparison cannot be quietly
	// retried with the source's old balance or a fresh local attempt allowance.
	out.Directory = filepath.Join(filepath.Dir(c.Directory), "comparison-restart")
	if err = mkdir(out.Directory); err != nil {
		return out, err
	}
	a := p2RestartActivation{1, digest(id), out.CheckpointSHA256, out.SourceBudgetSHA256, initial.Digest(), messages, remaining, id.Deadline, seed, evidence, proof}
	if err = publish(filepath.Join(out.Directory, "activation.json"), a, false, nil); err != nil {
		return out, err
	}
	defer func() {
		r := struct {
			p2RestartResult
			Error string `json:"error,omitempty"`
		}{p2RestartResult: out}
		if err != nil {
			r.Error = err.Error()
		}
		err = errors.Join(err, publish(filepath.Join(out.Directory, "result.json"), r, false, nil))
	}()
	out.Result = agent.Result{Messages: append([]agent.Message(nil), messages...)}
	if err = ctx.Err(); err != nil {
		out.Result.Reason = agent.ExitCancelled
		if errors.Is(err, context.DeadlineExceeded) {
			out.Result.Reason = agent.ExitDeadlineExceeded
		}
		return out, err
	}
	if !id.Deadline.After(time.Now()) {
		out.Result.Reason = agent.ExitDeadlineExceeded
		return out, context.DeadlineExceeded
	}
	if remaining.MaxModelCalls <= 0 || remaining.MaxToolCalls <= 0 {
		out.Result.Reason = agent.ExitLimitReached
		return out, nil
	}
	if err = budget.CanAdmit(seed, "task"); err != nil {
		out.Result.Reason = agent.ExitLimitReached
		return out, err
	}
	ledger, err := budget.Activate(filepath.Join(out.Directory, "budget"), seed, id.Deadline)
	if err != nil {
		return out, err
	}
	out.Budget, out.BudgetView = ledger.Snapshot(), "ledger"
	defer func() { out.Budget = ledger.Snapshot() }()
	if err = initial.Restore(ctx, c.Workspace); err != nil {
		return out, err
	}
	loop := c.Loop
	loop.Limits = remaining
	loop.Model, err = budget.NewModel(ledger, "task", "comparison-restart-run", loop.Model)
	if err != nil {
		return out, err
	}
	recorder, err := trace.New(filepath.Join(out.Directory, "trace.jsonl"), "comparison-restart-run")
	if err != nil {
		return out, err
	}
	runCtx, cancel := context.WithDeadline(ctx, id.Deadline)
	defer cancel()
	out.Result, err = loop.Run(trace.Context(runCtx, recorder), messages)
	err = errors.Join(err, recorder.Close())
	return out, err
}

func p2RestartInitial(t *testing.T, c Config) Tree {
	t.Helper()
	initial, err := Capture(context.Background(), c.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	return initial
}

func p2RestartSource(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(filepath.Join(root, "session"), func(path string, e os.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		files[path] = b
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestP2RestartReexecutesInitialTreeAndPreservesSource(t *testing.T) {
	root, deadline := newFixture(t)
	c := fixtureConfig(t, root, "", deadline)
	initial := p2RestartInitial(t, c)
	killFixture(t, root, "tool_execute", deadline)
	before := p2RestartSource(t, root)
	r, err := p2Restart(context.Background(), c, initial, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
	if err != nil || r.Result.Reason != agent.ExitCompleted || r.Result.ModelCalls != 3 || r.Result.ToolCalls != 3 || r.SourceModelCalls != 2 || r.SourceToolCalls != 3 || r.Budget.Totals.Calls != 5 || r.Budget.Totals.KnownTokens != 50 || r.BudgetView != "ledger" {
		t.Fatalf("restart: %+v %v", r, err)
	}
	if !reflect.DeepEqual(before, p2RestartSource(t, root)) {
		t.Fatal("restart changed source evidence")
	}
	assertSessionTrace(t, filepath.Join(r.Directory, "trace.jsonl"), r.Result)
	stepRoot, stepDeadline := newFixture(t)
	killFixture(t, stepRoot, "tool_execute", stepDeadline)
	step, err := Resume(context.Background(), fixtureConfig(t, stepRoot, "", stepDeadline))
	if err != nil || r.SourceModelCalls+r.Result.ModelCalls != step.ModelCalls+2 || r.SourceToolCalls+r.Result.ToolCalls != step.ToolCalls+2 {
		t.Fatalf("restart did not repeat two completed model/tool attempts: restart=%+v step=%+v %v", r, step, err)
	}
	// A second invocation must retain its first comparison.
	if _, err = p2Restart(context.Background(), c, initial, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("comparison overwritten: %v", err)
	}
}

func p2RestartBoundaryConfig(t *testing.T, root, mode string, deadline time.Time) Config {
	c := fixtureConfig(t, root, "", deadline)
	switch mode {
	case "calls":
		c.BudgetLimits.MaxCalls = 1
	case "tokens":
		c.BudgetLimits.MaxTokens = 170
	case "model_attempts":
		c.Loop.Limits.MaxModelCalls = 2
	case "tool_attempts":
		c.Loop.Limits.MaxToolCalls = 2
	}
	return c
}

// The subprocess dies at a real durable boundary; no test rewrites a source
// identity or ledger to manufacture an exhausted campaign.
func TestP2RestartBoundaryChild(t *testing.T) {
	root := os.Getenv("P2_RESTART_BOUNDARY_ROOT")
	if root == "" {
		return
	}
	deadline, err := time.Parse(time.RFC3339Nano, os.Getenv("P2_RESTART_BOUNDARY_DEADLINE"))
	if err != nil {
		t.Fatal(err)
	}
	mode := os.Getenv("P2_RESTART_BOUNDARY_MODE")
	c := p2RestartBoundaryConfig(t, root, mode, deadline)
	fault := "model_inflight"
	if mode == "calls" || mode == "deadline" {
		fault = "process_kill"
	}
	faultConfig := fixtureConfig(t, root, fault, deadline)
	c.Loop.Model = faultConfig.Loop.Model
	c.Observe = faultConfig.Observe
	if _, err = Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); err != nil {
		t.Fatal(err)
	}
	t.Fatal("boundary fault did not block")
}

func TestP2RestartAbsoluteAndLocalBoundaries(t *testing.T) {
	for _, mode := range []string{"calls", "tokens", "model_attempts", "tool_attempts", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			root, deadline := newFixture(t)
			if mode == "deadline" {
				deadline = time.Now().UTC().Add(2 * time.Second)
			}
			c := p2RestartBoundaryConfig(t, root, mode, deadline)
			initial := p2RestartInitial(t, c)
			command := exec.Command(os.Args[0], "-test.run=^TestP2RestartBoundaryChild$", "-test.timeout=15s")
			command.Env = append(os.Environ(), "P2_RESTART_BOUNDARY_ROOT="+root, "P2_RESTART_BOUNDARY_MODE="+mode, "P2_RESTART_BOUNDARY_DEADLINE="+deadline.Format(time.RFC3339Nano))
			var output strings.Builder
			command.Stdout, command.Stderr = &output, &output
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- command.Wait() }()
			killed := false
			defer func() {
				if !killed {
					_ = command.Process.Kill()
					<-done
				}
			}()
			until := time.Now().Add(10 * time.Second)
			for time.Now().Before(until) {
				if _, err := os.Stat(filepath.Join(root, "ready")); err == nil {
					_ = command.Process.Kill()
					<-done
					killed = true
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			if !killed {
				t.Fatalf("boundary was not reached: %s", output.String())
			}
			if mode == "deadline" {
				time.Sleep(time.Until(deadline) + time.Millisecond)
			}
			before := p2RestartSource(t, root)
			r, err := p2Restart(context.Background(), c, initial, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
			want := agent.ExitLimitReached
			if mode == "deadline" {
				want = agent.ExitDeadlineExceeded
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("deadline was extended: %v", err)
				}
			} else if mode == "calls" || mode == "tokens" {
				if !errors.Is(err, agent.ErrModelBudget) {
					t.Fatalf("absolute budget was reset: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if r.Result.Reason != want || r.Result.ModelCalls != 0 || r.Result.ToolCalls != 0 || r.BudgetView != "audit" || r.Budget.Totals.ReservedTokens != 0 {
				t.Fatalf("boundary dispatched or pretended to activate: %+v %v", r, err)
			}
			if mode == "tokens" && r.Budget.Totals.UnknownTokens != 160 {
				t.Fatalf("boundary refunded unknown: %+v", r.Budget.Totals)
			}
			if !reflect.DeepEqual(before, p2RestartSource(t, root)) {
				t.Fatal("boundary stop modified source evidence")
			}
			if _, err := os.Stat(filepath.Join(r.Directory, "budget")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("boundary activated budget")
			}
		})
	}
}

func TestP2RestartInheritsLatestUnknownAndNewRun(t *testing.T) {
	root, deadline := newFixture(t)
	c := fixtureConfig(t, root, "", deadline)
	initial := p2RestartInitial(t, c)
	killFixture(t, root, "model_inflight", deadline)
	// The second interrupted generation already inherited an Unknown charge.
	killFixture(t, root, "model_inflight", deadline)
	before := p2RestartSource(t, root)
	r, err := p2Restart(context.Background(), c, initial, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
	if err != nil || r.Result.Reason != agent.ExitCompleted || r.SourceModelCalls != 3 || r.Budget.Totals.KnownTokens != 40 || r.Budget.Totals.UnknownTokens != 320 || r.Budget.Totals.ReservedTokens != 0 || r.Budget.Totals.Calls != 6 {
		t.Fatalf("lost cumulative budget: %+v %v", r, err)
	}
	for _, call := range r.Budget.Calls[3:] {
		if call.RunID != "comparison-restart-run" {
			t.Fatalf("reused source run: %+v", call)
		}
	}
	if !reflect.DeepEqual(before, p2RestartSource(t, root)) {
		t.Fatal("restart changed prior generation evidence")
	}
}

func TestP2RestartTerminalAndUnsafeControls(t *testing.T) {
	for _, fault := range []string{"completed_checkpoint", "external_tool", "process_kill"} {
		t.Run(fault, func(t *testing.T) {
			root, deadline := newFixture(t)
			c := fixtureConfig(t, root, "", deadline)
			initial := p2RestartInitial(t, c)
			killFixture(t, root, fault, deadline)
			if fault == "external_tool" {
				c.Effects["replace_text"] = External
			}
			if fault == "process_kill" {
				c.CheckResources = func(context.Context) (ResourceEvidence, error) {
					return ResourceEvidence{Scope: c.ResourceScope, CheckedAt: time.Now()}, nil
				}
			}
			before := p2RestartSource(t, root)
			r, err := p2Restart(context.Background(), c, initial, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
			if fault == "completed_checkpoint" {
				if err != nil || r.Result.Reason != agent.ExitCompleted || r.Result.ModelCalls != 3 || r.Directory != "" {
					t.Fatalf("terminal replay: %+v %v", r, err)
				}
			} else if !errors.Is(err, ErrUnsafeResume) {
				t.Fatalf("unsafe comparison allowed: %v", err)
			}
			if !reflect.DeepEqual(before, p2RestartSource(t, root)) {
				t.Fatal("terminal/unsafe comparison changed source")
			}
			if _, err := os.Stat(filepath.Join(root, "comparison-restart")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("terminal/unsafe comparison allocated a directory")
			}
		})
	}
}
