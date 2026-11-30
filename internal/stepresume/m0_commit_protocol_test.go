package stepresume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
)

// M0 commit-protocol crash tests verify every durable write point in the
// single-process JournalCASStore + budget.Ledger + session recovery lifecycle
// using real subprocess SIGKILL injection.

type m0Model struct {
	batchMode       bool
	externalMode    bool
	killInComplete  bool
	callLogPath     string
	killAfterCallNo int
}

func (m m0Model) BudgetProfile() (budget.Profile, error) {
	return budget.Profile{
		Provider:        "test",
		Endpoint:        "https://example.invalid",
		Model:           "test-model",
		ContextTokens:   1000,
		MaxOutputTokens: 200,
		SourceSHA256:    strings.Repeat("a", 64),
		VerifiedAt:      time.Unix(1700000000, 0).UTC(),
	}, nil
}

func (m m0Model) Complete(_ context.Context, msgs []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
	if m.callLogPath != "" {
		f, _ := os.OpenFile(m.callLogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if f != nil {
			_, _ = fmt.Fprintf(f, "model_call msgs=%d\n", len(msgs))
			_ = f.Close()
		}
	}
	if m.killInComplete {
		// budget.Model.Complete has ALREADY called ledger.reserve() and fsynced
		// generations/000001/budget/budget.json with StateReserved.
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
	toolResults := 0
	for _, msg := range msgs {
		if msg.Role == agent.RoleTool {
			toolResults++
		}
	}
	u := &agent.Usage{InputTokens: 20, OutputTokens: 10, TotalTokens: 30}
	if m.externalMode {
		if toolResults == 0 {
			return agent.Reply{
				Finish:    agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{{ID: "ext-1", Name: "submit_pr", Arguments: "branch-1"}},
				Usage:     u,
			}, nil
		}
		return agent.Reply{Finish: agent.FinishStop, Content: "done-ext", Usage: u}, nil
	}
	if m.batchMode {
		if toolResults == 0 {
			return agent.Reply{
				Finish: agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{
					{ID: "batch-1", Name: "write_a", Arguments: "alpha-payload"},
					{ID: "batch-2", Name: "write_b", Arguments: "beta-payload"},
				},
				Usage: u,
			}, nil
		}
		return agent.Reply{Finish: agent.FinishStop, Content: "done-batch", Usage: u}, nil
	}
	switch toolResults {
	case 0:
		return agent.Reply{
			Finish:    agent.FinishToolCalls,
			ToolCalls: []agent.ToolCall{{ID: "call-1", Name: "write_file", Arguments: "step-1-payload"}},
			Usage:     u,
		}, nil
	case 1:
		return agent.Reply{
			Finish:    agent.FinishToolCalls,
			ToolCalls: []agent.ToolCall{{ID: "call-2", Name: "write_file", Arguments: "step-2-payload"}},
			Usage:     u,
		}, nil
	default:
		return agent.Reply{Finish: agent.FinishStop, Content: "done", Usage: u}, nil
	}
}

type m0Executor struct {
	ws         string
	toolLog    string
	killOnTool string
}

func (e m0Executor) Execute(_ context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if e.toolLog != "" {
		f, _ := os.OpenFile(e.toolLog, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if f != nil {
			_, _ = fmt.Fprintf(f, "%s:%s\n", call.Name, call.ID)
			_ = f.Close()
		}
	}
	if e.killOnTool != "" && call.Name == e.killOnTool {
		if call.Name == "write_b" {
			// Simulate partial/corrupted workspace mutation mid-tool-2.
			_ = os.WriteFile(filepath.Join(e.ws, "b.txt"), []byte("corrupted-b"), 0o644)
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
	switch call.Name {
	case "write_file":
		if err := os.WriteFile(filepath.Join(e.ws, "data.txt"), []byte(call.Arguments), 0o644); err != nil {
			return agent.ToolResult{}, err
		}
		return agent.ToolResult{Content: "wrote " + call.Arguments}, nil
	case "write_a":
		if err := os.WriteFile(filepath.Join(e.ws, "a.txt"), []byte(call.Arguments), 0o644); err != nil {
			return agent.ToolResult{}, err
		}
		return agent.ToolResult{Content: "wrote a"}, nil
	case "write_b":
		if err := os.WriteFile(filepath.Join(e.ws, "b.txt"), []byte(call.Arguments), 0o644); err != nil {
			return agent.ToolResult{}, err
		}
		return agent.ToolResult{Content: "wrote b"}, nil
	case "submit_pr":
		return agent.ToolResult{Content: "pr-created"}, nil
	default:
		return agent.ToolResult{}, fmt.Errorf("unexpected tool %s", call.Name)
	}
}

func m0Config(dir, ws string, model m0Model, execTool m0Executor, store CheckpointStore, observe func(Event)) Config {
	var tools []agent.ToolSpec
	var effects map[string]Effect
	switch {
	case model.externalMode:
		tools = []agent.ToolSpec{{Name: "submit_pr", Description: "external PR", Parameters: json.RawMessage(`{"type":"object"}`)}}
		effects = map[string]Effect{"submit_pr": External}
	case model.batchMode:
		tools = []agent.ToolSpec{
			{Name: "write_a", Description: "write a.txt", Parameters: json.RawMessage(`{"type":"object"}`)},
			{Name: "write_b", Description: "write b.txt", Parameters: json.RawMessage(`{"type":"object"}`)},
		}
		effects = map[string]Effect{"write_a": WorkspaceWrite, "write_b": WorkspaceWrite}
	default:
		tools = []agent.ToolSpec{
			{Name: "write_file", Description: "write data.txt", Parameters: json.RawMessage(`{"type":"object"}`)},
		}
		effects = map[string]Effect{"write_file": WorkspaceWrite}
	}
	return Config{
		Directory:     dir,
		Workspace:     ws,
		BindingSHA256: strings.Repeat("c", 64),
		ResourceScope: "m0-protocol-test",
		CheckResources: func(context.Context) (ResourceEvidence, error) {
			return ResourceEvidence{Scope: "m0-protocol-test", Quiescent: true, CheckedAt: time.Now().UTC()}, nil
		},
		Effects: effects,
		Loop: agent.Loop{
			Model:     model,
			ModelName: "test-model",
			Tools:     tools,
			Executor:  execTool,
			Limits:    agent.Limits{MaxModelCalls: 10, MaxToolCalls: 10},
		},
		Profile: budget.Profile{
			Provider:        "test",
			Endpoint:        "https://example.invalid",
			Model:           "test-model",
			ContextTokens:   1000,
			MaxOutputTokens: 200,
			SourceSHA256:    strings.Repeat("a", 64),
			VerifiedAt:      time.Unix(1700000000, 0).UTC(),
		},
		BudgetLimits: budget.Limits{MaxCalls: 10, MaxTokens: 10000},
		Deadline:     time.Now().UTC().Truncate(time.Hour).Add(2 * time.Hour),
		Observe:      observe,
		Store:        store,
	}
}

// Subprocess entrypoint for M0 write-point crash injection.
func TestM0CrashHelper(t *testing.T) {
	mode := os.Getenv("M0_CRASH_MODE")
	if mode == "" {
		return
	}
	dir := os.Getenv("M0_CRASH_DIR")
	ws := os.Getenv("M0_CRASH_WS")
	toolLog := os.Getenv("M0_TOOL_LOG")
	modelLog := os.Getenv("M0_MODEL_LOG")

	store := NewJournalCASStore(dir)
	defer store.Close()

	killSelf := func() { _ = syscall.Kill(os.Getpid(), syscall.SIGKILL) }

	model := m0Model{callLogPath: modelLog}
	execTool := m0Executor{ws: ws, toolLog: toolLog}
	var observe func(Event)
	isResume := false

	switch mode {
	case "W_before_seq1":
		// Kill during seq 1 frame partial write (after session.json, activation.json, budget.json exist).
		observe = func(e Event) {
			if e.Sequence == 1 && e.Kind == "frame_partial" {
				killSelf()
			}
		}
	case "W_model_intent_before_reserve":
		// Kill right after PhaseModelInFlight (seq 2) durable, BEFORE budget.reserve runs.
		observe = func(e Event) {
			if e.Sequence == 2 && e.Kind == "frame_durable" {
				killSelf()
			}
		}
	case "W_after_budget_reserve":
		// Kill INSIDE Model.Complete, AFTER budget.reserve wrote StateReserved to budget.json.
		model.killInComplete = true
	case "W_after_budget_settle_before_frame":
		// Model call 1 finishes and budget.settle persists StateSettled; kill on seq 3 (PhaseToolsReady) partial write.
		observe = func(e Event) {
			if e.Sequence == 3 && e.Kind == "frame_partial" {
				killSelf()
			}
		}
	case "W_after_tools_ready":
		// Kill right after PhaseToolsReady (seq 3) is durable, before tool 1 executes.
		observe = func(e Event) {
			if e.Sequence == 3 && e.Kind == "frame_durable" {
				killSelf()
			}
		}
	case "W_mid_tool_batch":
		// 2-tool batch: let tool 1 (write_a) commit, then kill mid tool 2 (write_b).
		model.batchMode = true
		execTool.killOnTool = "write_b"
	case "W_external_tool_inflight":
		// Kill inside External tool execution (after PhaseToolInFlight committed).
		model.externalMode = true
		execTool.killOnTool = "submit_pr"
	case "W_after_phase_done_before_receipt":
		// Standard 2-tool run commits:
		// seq 1 ModelReady, 2 ModelInFlight, 3 ToolsReady, 4 ToolInFlight, 5 ModelReady,
		// 6 ModelInFlight, 7 ToolsReady, 8 ToolInFlight, 9 ModelReady, 10 ModelInFlight, 11 PhaseDone.
		observe = func(e Event) {
			if e.Sequence == 11 && e.Kind == "frame_durable" {
				killSelf()
			}
		}
	case "W_restore_prepare":
		// Mutate workspace and crash right after PhaseToolInFlight (seq 4) so Resume must call Workspace.Restore.
		observe = func(e Event) {
			if e.Sequence == 4 && e.Kind == "frame_durable" {
				_ = os.WriteFile(filepath.Join(ws, "data.txt"), []byte("dirty-before-restore"), 0o644)
				killSelf()
			}
		}
	case "W_restore_between_renames":
		// Crash right after os.Rename(root, backup/original) and BEFORE os.Rename(stage, root).
		isResume = true
		restoreObserve = func(stage string) {
			if stage == "after_backup_rename" {
				killSelf()
			}
		}
	default:
		t.Fatalf("unknown M0_CRASH_MODE %q", mode)
	}

	cfg := m0Config(dir, ws, model, execTool, store, observe)
	var err error
	if isResume {
		_, err = Resume(context.Background(), cfg)
	} else {
		_, err = Start(context.Background(), cfg, []agent.Message{{Role: agent.RoleUser, Content: "run"}})
	}
	if err != nil {
		t.Fatalf("mode %s returned before SIGKILL: %v", mode, err)
	}
	t.Fatalf("mode %s finished without triggering SIGKILL", mode)
}

func runM0CrashSubprocess(t *testing.T, mode, dir, ws, toolLog, modelLog string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestM0CrashHelper$")
	cmd.Env = append(os.Environ(),
		"M0_CRASH_MODE="+mode,
		"M0_CRASH_DIR="+dir,
		"M0_CRASH_WS="+ws,
		"M0_TOOL_LOG="+toolLog,
		"M0_MODEL_LOG="+modelLog,
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("mode %s: expected SIGKILL, got exit 0 (out=%s)", mode, string(out))
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("mode %s: unexpected err %v", mode, err)
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("mode %s: expected SIGKILL, got %v (out=%s)", mode, err, string(out))
	}
}

func initM0Dirs(t *testing.T) (root, dir, ws string) {
	t.Helper()
	root = t.TempDir()
	dir = filepath.Join(root, "session")
	ws = filepath.Join(root, "workspace")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "data.txt"), []byte("initial-content"), 0o644); err != nil {
		t.Fatal(err)
	}
	return root, dir, ws
}

func TestM0CommitProtocolCrashMatrix(t *testing.T) {
	t.Run("W1_before_seq1_rejected", func(t *testing.T) {
		_, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_before_seq1", dir, ws, "", "")

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{}, m0Executor{ws: ws}, store, nil)
		_, err := Resume(context.Background(), cfg)
		if !errors.Is(err, ErrUnsafeResume) {
			t.Fatalf("expected ErrUnsafeResume before seq 1 committed, got %v", err)
		}
	})

	t.Run("W7_model_intent_before_reserve_zero_unknown", func(t *testing.T) {
		_, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_model_intent_before_reserve", dir, ws, "", "")

		// Verify gen1 budget has 0 calls (reserve never ran!).
		var gen1 budget.Snapshot
		if err := readRecord(filepath.Join(dir, "generations", "000001", "budget", "budget.json"), &gen1); err != nil {
			t.Fatal(err)
		}
		if len(gen1.Calls) != 0 {
			t.Fatalf("expected 0 budget calls before reserve, got %d", len(gen1.Calls))
		}

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{}, m0Executor{ws: ws}, store, nil)
		res, err := Resume(context.Background(), cfg)
		if err != nil || res.Reason != agent.ExitCompleted {
			t.Fatalf("Resume failed: res=%+v err=%v", res, err)
		}
		if res.ModelCalls != 4 {
			t.Fatalf("expected 4 cumulative model attempts (1 interrupted before reserve + 3 gen2), got %d", res.ModelCalls)
		}
		var gen2 budget.Snapshot
		if err := readRecord(filepath.Join(dir, "generations", "000002", "budget", "budget.json"), &gen2); err != nil {
			t.Fatal(err)
		}
		if gen2.Totals.UnknownTokens != 0 || gen2.Totals.KnownTokens != 90 {
			t.Fatalf("expected UnknownTokens=0 KnownTokens=90, got %+v", gen2.Totals)
		}
	})

	t.Run("W8_after_budget_reserve_converts_to_unknown", func(t *testing.T) {
		_, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_after_budget_reserve", dir, ws, "", "")

		// Verify gen1 budget has 1 StateReserved call (1200 tokens = 1000 ctx + 200 out).
		var gen1 budget.Snapshot
		if err := readRecord(filepath.Join(dir, "generations", "000001", "budget", "budget.json"), &gen1); err != nil {
			t.Fatal(err)
		}
		if len(gen1.Calls) != 1 || gen1.Calls[0].State != budget.StateReserved || gen1.Totals.ReservedTokens != 1200 {
			t.Fatalf("expected 1 reserved call (1200 tokens), got calls=%+v totals=%+v", gen1.Calls, gen1.Totals)
		}

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{}, m0Executor{ws: ws}, store, nil)
		res, err := Resume(context.Background(), cfg)
		if err != nil || res.Reason != agent.ExitCompleted {
			t.Fatalf("Resume failed: res=%+v err=%v", res, err)
		}
		if res.ModelCalls != 4 {
			t.Fatalf("expected 4 cumulative model attempts, got %d", res.ModelCalls)
		}
		var gen2 budget.Snapshot
		if err := readRecord(filepath.Join(dir, "generations", "000002", "budget", "budget.json"), &gen2); err != nil {
			t.Fatal(err)
		}
		if gen2.Totals.UnknownTokens != 1200 || gen2.Totals.KnownTokens != 90 || gen2.Totals.ReservedTokens != 0 {
			t.Fatalf("expected Unknown=1200 Known=90 Reserved=0, got %+v", gen2.Totals)
		}
	})

	t.Run("W9_after_budget_settle_before_frame_preserves_settled", func(t *testing.T) {
		_, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_after_budget_settle_before_frame", dir, ws, "", "")

		// gen1 budget already settled call 1 (30 tokens), while commits.log head is still seq 2 (PhaseModelInFlight).
		var gen1 budget.Snapshot
		if err := readRecord(filepath.Join(dir, "generations", "000001", "budget", "budget.json"), &gen1); err != nil {
			t.Fatal(err)
		}
		if len(gen1.Calls) != 1 || gen1.Calls[0].State != budget.StateSettled || gen1.Totals.KnownTokens != 30 {
			t.Fatalf("expected 1 settled call (30 tokens), got %+v", gen1)
		}

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{}, m0Executor{ws: ws}, store, nil)
		res, err := Resume(context.Background(), cfg)
		if err != nil || res.Reason != agent.ExitCompleted {
			t.Fatalf("Resume failed: res=%+v err=%v", res, err)
		}
		if res.ModelCalls != 4 {
			t.Fatalf("expected 4 cumulative model attempts (settled but uncommitted reply retried), got %d", res.ModelCalls)
		}
		var gen2 budget.Snapshot
		if err := readRecord(filepath.Join(dir, "generations", "000002", "budget", "budget.json"), &gen2); err != nil {
			t.Fatal(err)
		}
		if gen2.Totals.UnknownTokens != 0 || gen2.Totals.KnownTokens != 120 {
			t.Fatalf("expected Unknown=0 Known=120 (30 gen1 + 90 gen2), got %+v", gen2.Totals)
		}
	})

	t.Run("W10_after_tools_ready_skips_model_recall", func(t *testing.T) {
		root, dir, ws := initM0Dirs(t)
		modelLog := filepath.Join(root, "model.log")
		runM0CrashSubprocess(t, "W_after_tools_ready", dir, ws, "", modelLog)

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{callLogPath: modelLog}, m0Executor{ws: ws}, store, nil)
		res, err := Resume(context.Background(), cfg)
		if err != nil || res.Reason != agent.ExitCompleted {
			t.Fatalf("Resume failed: res=%+v err=%v", res, err)
		}
		if res.ModelCalls != 3 {
			t.Fatalf("expected exactly 3 total model calls (step 1 reply already committed), got %d", res.ModelCalls)
		}
		raw, err := os.ReadFile(modelLog)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) != 3 {
			t.Fatalf("expected 3 actual model invocations across gen1+gen2, got %d:\n%s", len(lines), string(raw))
		}
	})

	t.Run("W13_mid_tool_batch_no_reexecution_of_committed_tool", func(t *testing.T) {
		root, dir, ws := initM0Dirs(t)
		toolLog := filepath.Join(root, "tools.log")
		runM0CrashSubprocess(t, "W_mid_tool_batch", dir, ws, toolLog, "")

		// Verify corrupted b.txt exists before resume, a.txt is committed.
		if b, err := os.ReadFile(filepath.Join(ws, "b.txt")); err != nil || string(b) != "corrupted-b" {
			t.Fatalf("expected corrupted b.txt before resume, got %q err=%v", string(b), err)
		}

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{batchMode: true}, m0Executor{ws: ws, toolLog: toolLog}, store, nil)
		res, err := Resume(context.Background(), cfg)
		if err != nil || res.Reason != agent.ExitCompleted {
			t.Fatalf("Resume failed: res=%+v err=%v", res, err)
		}
		aData, _ := os.ReadFile(filepath.Join(ws, "a.txt"))
		bData, _ := os.ReadFile(filepath.Join(ws, "b.txt"))
		if string(aData) != "alpha-payload" || string(bData) != "beta-payload" {
			t.Fatalf("unexpected final files a=%q b=%q", string(aData), string(bData))
		}
		raw, err := os.ReadFile(toolLog)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		// write_a executed ONCE (in gen1); write_b executed twice (killed in gen1, retried in gen2).
		want := []string{"write_a:batch-1", "write_b:batch-2", "write_b:batch-2"}
		if len(lines) != len(want) || lines[0] != want[0] || lines[1] != want[1] || lines[2] != want[2] {
			t.Fatalf("unexpected tool execution sequence: got %v, want %v", lines, want)
		}
	})

	t.Run("W11_external_tool_inflight_blocked_without_proof", func(t *testing.T) {
		_, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_external_tool_inflight", dir, ws, "", "")

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{externalMode: true}, m0Executor{ws: ws}, store, nil)
		_, err := Resume(context.Background(), cfg)
		if !errors.Is(err, ErrUnsafeResume) {
			t.Fatalf("expected ErrUnsafeResume for external tool without RetryExternal proof, got %v", err)
		}
	})

	t.Run("W14_after_phase_done_materializes_receipt_without_gen2", func(t *testing.T) {
		_, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_after_phase_done_before_receipt", dir, ws, "", "")

		// result.json must not exist yet.
		receiptPath := filepath.Join(dir, "generations", "000001", "result.json")
		if _, err := os.Stat(receiptPath); !os.IsNotExist(err) {
			t.Fatalf("expected result.json absent before resume, got err=%v", err)
		}

		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{}, m0Executor{ws: ws}, store, nil)
		res, err := Resume(context.Background(), cfg)
		if err != nil || res.Reason != agent.ExitCompleted || res.ModelCalls != 3 {
			t.Fatalf("unexpected resume result: %+v err=%v", res, err)
		}
		if _, err := os.Stat(receiptPath); err != nil {
			t.Fatalf("expected result.json materialized: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "generations", "000002")); !os.IsNotExist(err) {
			t.Fatalf("terminal checkpoint must not create generation 2")
		}
	})

	t.Run("W15b_restore_crash_between_renames_refused_and_preserved", func(t *testing.T) {
		root, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_restore_prepare", dir, ws, "", "")
		runM0CrashSubprocess(t, "W_restore_between_renames", dir, ws, "", "")

		// Workspace root is missing because first rename moved it to backup, second never ran.
		if _, err := os.Stat(ws); !os.IsNotExist(err) {
			t.Fatalf("expected workspace missing between renames, got err=%v", err)
		}
		// Verify both backup/original and staging dir are preserved under root.
		entries, err := os.ReadDir(root)
		if err != nil {
			t.Fatal(err)
		}
		hasBackup, hasStage := false, false
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".workspace-backup-") {
				if _, err := os.Stat(filepath.Join(root, e.Name(), "original", "data.txt")); err == nil {
					hasBackup = true
				}
			}
			if strings.HasPrefix(e.Name(), ".workspace-restore-") {
				if _, err := os.Stat(filepath.Join(root, e.Name(), "data.txt")); err == nil {
					hasStage = true
				}
			}
		}
		if !hasBackup || !hasStage {
			t.Fatalf("expected both backup/original (%v) and staging (%v) preserved", hasBackup, hasStage)
		}

		// Automatic Resume must refuse cleanly instead of overwriting or losing evidence.
		store := NewJournalCASStore(dir)
		defer store.Close()
		cfg := m0Config(dir, ws, m0Model{}, m0Executor{ws: ws}, store, nil)
		if _, err := Resume(context.Background(), cfg); err == nil {
			t.Fatalf("expected Resume to fail when workspace root is missing between renames")
		}
	})

	t.Run("W16_partial_generation_activation_without_budget_refused", func(t *testing.T) {
		_, dir, ws := initM0Dirs(t)
		runM0CrashSubprocess(t, "W_after_tools_ready", dir, ws, "", "")

		// Simulate crash right after mkdir(generations/000002) + publish(activation.json),
		// before budget.Activate wrote generations/000002/budget/budget.json.
		gen2Dir := filepath.Join(dir, "generations", "000002")
		if err := os.MkdirAll(gen2Dir, 0o700); err != nil {
			t.Fatal(err)
		}
		var gen1Snap budget.Snapshot
		if err := readRecord(filepath.Join(dir, "generations", "000001", "budget", "budget.json"), &gen1Snap); err != nil {
			t.Fatal(err)
		}
		var storedID identity
		if err := readRecord(filepath.Join(dir, "session.json"), &storedID); err != nil {
			t.Fatal(err)
		}
		store := NewJournalCASStore(dir)
		defer store.Close()
		h, err := store.LoadHead(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		at := time.Now().UTC()
		seed, err := budget.RecoverSnapshot(gen1Snap, "resume-000002", at)
		if err != nil {
			t.Fatal(err)
		}
		act := activation{
			Version:            1,
			Generation:         2,
			CreatedAt:          at,
			IdentitySHA256:     digest(storedID),
			CheckpointSHA256:   h.SHA256,
			SourceBudgetSHA256: digest(gen1Snap),
			Seed:               seed,
			Resources:          ResourceEvidence{Scope: storedID.ResourceScope, Quiescent: true, CheckedAt: at},
			Resolution:         "continue",
		}
		if err := publish(filepath.Join(gen2Dir, "activation.json"), act, false, nil); err != nil {
			t.Fatal(err)
		}

		// Resume must NOT silently fall back to gen 1; it must fail on missing gen2 budget.json.
		cfg := m0Config(dir, ws, m0Model{}, m0Executor{ws: ws}, store, nil)
		_, err = Resume(context.Background(), cfg)
		if err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected error on missing gen2 budget.json, got %v", err)
		}
	})
}
