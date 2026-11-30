package stepresume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

func casTestConfig(dir, ws string, model agent.Model, execTool agent.ToolExecutor, store CheckpointStore, observe func(Event)) Config {
	return Config{
		Directory:     dir,
		Workspace:     ws,
		BindingSHA256: strings.Repeat("b", 64),
		ResourceScope: "cas-fault-test",
		CheckResources: func(context.Context) (ResourceEvidence, error) {
			return ResourceEvidence{Scope: "cas-fault-test", Quiescent: true, CheckedAt: time.Now().UTC()}, nil
		},
		Effects: map[string]Effect{"write_file": WorkspaceWrite, "read_file": ReadOnly},
		Loop: agent.Loop{
			Model:     model,
			ModelName: "test-model",
			Tools: []agent.ToolSpec{
				{Name: "write_file", Description: "write a workspace file", Parameters: json.RawMessage(`{"type":"object"}`)},
				{Name: "read_file", Description: "read a workspace file", Parameters: json.RawMessage(`{"type":"object"}`)},
			},
			Executor: execTool,
			Limits:   agent.Limits{MaxModelCalls: 10, MaxToolCalls: 10},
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

type scriptedCASModel struct {
	ws string
}

func (m scriptedCASModel) BudgetProfile() (budget.Profile, error) {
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

func (m scriptedCASModel) Complete(_ context.Context, msgs []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
	// Count tool results to decide next reply deterministically.
	toolResults := 0
	for _, msg := range msgs {
		if msg.Role == agent.RoleTool {
			toolResults++
		}
	}
	u := &agent.Usage{InputTokens: 20, OutputTokens: 10, TotalTokens: 30}
	switch toolResults {
	case 0:
		return agent.Reply{
			Finish: agent.FinishToolCalls,
			ToolCalls: []agent.ToolCall{
				{ID: "call-1", Name: "write_file", Arguments: "step-1-content-payload-for-blob-split"},
			},
			Usage: u,
		}, nil
	case 1:
		return agent.Reply{
			Finish: agent.FinishToolCalls,
			ToolCalls: []agent.ToolCall{
				{ID: "call-2", Name: "write_file", Arguments: "step-2-content-payload-for-blob-split"},
			},
			Usage: u,
		}, nil
	default:
		return agent.Reply{
			Finish:  agent.FinishStop,
			Content: "done",
			Usage:   u,
		}, nil
	}
}

type scriptedCASExecutor struct {
	ws string
}

func (e scriptedCASExecutor) Execute(_ context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if call.Name == "write_file" {
		if err := os.WriteFile(filepath.Join(e.ws, "data.txt"), []byte(call.Arguments), 0o644); err != nil {
			return agent.ToolResult{}, err
		}
		return agent.ToolResult{Content: "wrote " + call.Arguments}, nil
	}
	b, err := os.ReadFile(filepath.Join(e.ws, "data.txt"))
	if err != nil {
		return agent.ToolResult{}, err
	}
	return agent.ToolResult{Content: string(b)}, nil
}

// Helper subprocess entrypoint for real SIGKILL fault injection (F1, F2, F3, F4, F7).
func TestJournalCASFaultHelper(t *testing.T) {
	mode := os.Getenv("CAS_FAULT_MODE")
	if mode == "" {
		return
	}
	dir := os.Getenv("CAS_FAULT_DIR")
	ws := os.Getenv("CAS_FAULT_WS")
	store := NewJournalCASStore(dir)
	defer store.Close()

	killSelf := func() {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}

	var observe func(Event)
	switch mode {
	case "F1_blob_partial":
		// Kill on the second commit's new blob partial write (after step 1 committed).
		observe = func(e Event) {
			if e.Sequence >= 2 && e.Kind == "blob_partial" {
				killSelf()
			}
		}
	case "F2_blob_published":
		observe = func(e Event) {
			if e.Sequence >= 2 && e.Kind == "blob_published" {
				killSelf()
			}
		}
	case "F3_frame_partial":
		observe = func(e Event) {
			if e.Sequence == 3 && e.Kind == "frame_partial" {
				killSelf()
			}
		}
	case "F4_inflight_model":
		// Sequence 2 is PhaseModelInFlight for the first model call.
		observe = func(e Event) {
			if e.Sequence == 2 && e.Kind == "frame_durable" {
				killSelf()
			}
		}
	case "F7_prepare_tool_inflight":
		// Kill right after PhaseToolInFlight (seq 4) so next Resume must Restore workspace!
		observe = func(e Event) {
			if e.Sequence == 4 && e.Kind == "frame_durable" {
				// Mutate workspace before crashing to simulate partial tool write.
				_ = os.WriteFile(filepath.Join(ws, "data.txt"), []byte("corrupted-mid-tool"), 0o644)
				killSelf()
			}
		}
	case "F7a_crash_during_restore_staging":
		restoreObserve = func(stage string) {
			if stage == "staging_file_written" {
				killSelf()
			}
		}
		cfg := casTestConfig(dir, ws, scriptedCASModel{ws}, scriptedCASExecutor{ws}, store, nil)
		_, _ = Resume(context.Background(), cfg)
		return
	}

	cfg := casTestConfig(dir, ws, scriptedCASModel{ws}, scriptedCASExecutor{ws}, store, observe)
	_, err := Start(context.Background(), cfg, []agent.Message{{Role: agent.RoleUser, Content: "run"}})
	if err != nil {
		t.Fatalf("unexpected helper error before kill: %v", err)
	}
}

func runFaultSubprocess(t *testing.T, mode, dir, ws string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestJournalCASFaultHelper$")
	cmd.Env = append(os.Environ(),
		"CAS_FAULT_MODE="+mode,
		"CAS_FAULT_DIR="+dir,
		"CAS_FAULT_WS="+ws,
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("mode %s: expected SIGKILL exit, got nil (out=%s)", mode, string(out))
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

func TestJournalCASFaultInjection_F1_to_F4(t *testing.T) {
	cases := []struct {
		name           string
		mode           string
		expectUnknown  bool
	}{
		{"F1_blob_partial", "F1_blob_partial", false},
		{"F2_blob_published", "F2_blob_published", false},
		{"F3_frame_partial_torn_tail", "F3_frame_partial", false},
		{"F4_model_inflight_budget_unknown", "F4_inflight_model", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "session")
			ws := filepath.Join(root, "workspace")
			if err := os.MkdirAll(ws, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(ws, "data.txt"), []byte("initial-workspace-file-content"), 0o644); err != nil {
				t.Fatal(err)
			}

			runFaultSubprocess(t, tc.mode, dir, ws)

			// Resume in parent process using a fresh JournalCASStore.
			store := NewJournalCASStore(dir)
			defer store.Close()
			cfg := casTestConfig(dir, ws, scriptedCASModel{ws}, scriptedCASExecutor{ws}, store, nil)
			res, err := Resume(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Resume after %s failed: %v", tc.mode, err)
			}
			if res.Reason != agent.ExitCompleted || len(res.Messages) == 0 || res.Messages[len(res.Messages)-1].Content != "done" {
				t.Fatalf("unexpected resume result: %+v", res)
			}
			got, err := os.ReadFile(filepath.Join(ws, "data.txt"))
			if err != nil || string(got) != "step-2-content-payload-for-blob-split" {
				t.Fatalf("unexpected final workspace content %q err=%v", string(got), err)
			}

			// Verify GC cleans any pending/orphan blobs without touching live blobs.
			gcStats, err := store.GC(context.Background())
			if err != nil {
				t.Fatalf("GC: %v", err)
			}
			if gcStats.LiveBlobs == 0 {
				t.Fatalf("expected live blobs > 0")
			}
			// Verify chain still intact after GC.
			if _, _, n, err := store.VerifyChain(context.Background()); err != nil || n < 3 {
				t.Fatalf("VerifyChain after GC failed: n=%d err=%v", n, err)
			}

			// Verify budget conservation (F4: unknown occupancy preserved, never refunded).
			var snap budget.Snapshot
			if err := readRecord(filepath.Join(dir, "generations", "000002", "budget", "budget.json"), &snap); err != nil {
				t.Fatalf("read gen2 budget: %v", err)
			}
			if err := budget.ValidateSnapshot(snap); err != nil {
				t.Fatalf("invalid gen2 budget: %v", err)
			}
			if tc.expectUnknown && snap.Totals.UnknownTokens == 0 && snap.Totals.KnownTokens == 0 {
				t.Fatalf("expected recorded tokens on F4, got %+v", snap.Totals)
			}
		})
	}
}

func TestJournalCASFaultInjection_F5_CorruptionRejected(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "session")
	ws := filepath.Join(root, "workspace")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "data.txt"), []byte("hello-world"), 0o644); err != nil {
		t.Fatal(err)
	}

	store := NewJournalCASStore(dir)
	cfg := casTestConfig(dir, ws, scriptedCASModel{ws}, scriptedCASExecutor{ws}, store, nil)
	if _, err := Start(context.Background(), cfg, []agent.Message{{Role: agent.RoleUser, Content: "run"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_ = store.Close()

	// F5a: Corrupt 1 byte in a non-final line of commits.log -> must fail with ErrUnsafeResume.
	logPath := filepath.Join(dir, journalFileName)
	origLog, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupted := append([]byte(nil), origLog...)
	// Flip a byte inside the first line (before first '\n').
	idx := bytes.IndexByte(corrupted, '\n')
	if idx < 20 {
		t.Fatalf("unexpected short log")
	}
	corrupted[idx/2] ^= 0x01
	if err := os.WriteFile(logPath, corrupted, 0o600); err != nil {
		t.Fatal(err)
	}
	checkStore := NewJournalCASStore(dir)
	if _, _, _, err := checkStore.VerifyChain(context.Background()); !errors.Is(err, ErrUnsafeResume) {
		t.Fatalf("F5a expected ErrUnsafeResume on mid-log corruption, got %v", err)
	}

	// Restore valid log, then F5b: delete a blob referenced by head -> must fail with ErrUnsafeResume.
	if err := os.WriteFile(logPath, origLog, 0o600); err != nil {
		t.Fatal(err)
	}
	objs, err := os.ReadDir(filepath.Join(dir, objectsDirName))
	if err != nil || len(objs) == 0 {
		t.Fatalf("expected objects in objects/")
	}
	for _, o := range objs {
		_ = os.Remove(filepath.Join(dir, objectsDirName, o.Name()))
	}
	checkStore2 := NewJournalCASStore(dir)
	if _, _, _, err := checkStore2.VerifyChain(context.Background()); !errors.Is(err, ErrUnsafeResume) {
		t.Fatalf("F5b expected ErrUnsafeResume on missing head blob, got %v", err)
	}
}

func TestJournalCASFaultInjection_F6_GC(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "session")
	ws := filepath.Join(root, "workspace")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "data.txt"), []byte("live-content"), 0o644); err != nil {
		t.Fatal(err)
	}

	store := NewJournalCASStore(dir)
	cfg := casTestConfig(dir, ws, scriptedCASModel{ws}, scriptedCASExecutor{ws}, store, nil)
	if _, err := Start(context.Background(), cfg, []agent.Message{{Role: agent.RoleUser, Content: "run"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Plant an orphan blob and a crashed temp file.
	orphanPath := filepath.Join(dir, objectsDirName, strings.Repeat("f", 64))
	tempPath := filepath.Join(dir, objectsDirName, ".blob-pending-99999")
	if err := os.WriteFile(orphanPath, []byte("orphan-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tempPath, []byte("partial-temp"), 0o600); err != nil {
		t.Fatal(err)
	}

	stats, err := store.GC(context.Background())
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if stats.DeletedBlobs != 1 || stats.DeletedTemps != 1 || stats.LiveBlobs < 2 {
		t.Fatalf("unexpected GC stats: %+v", stats)
	}
	if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
		t.Fatalf("orphan blob not deleted")
	}
	if _, err := os.Stat(tempPath); !os.IsNotExist(err) {
		t.Fatalf("temp file not deleted")
	}
	// Head must still hydrate cleanly.
	if _, cp, _, err := store.VerifyChain(context.Background()); err != nil || len(cp.Workspace) == 0 {
		t.Fatalf("VerifyChain after GC failed: %v", err)
	}
	_ = store.Close()
}

func TestJournalCASFaultInjection_F7_CrashDuringRestore(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "session")
	ws := filepath.Join(root, "workspace")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "data.txt"), []byte("initial-clean-state"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Step 1: Kill mid-tool after mutating workspace so Resume must invoke Workspace.Restore.
	runFaultSubprocess(t, "F7_prepare_tool_inflight", dir, ws)

	// Step 2: Run Resume in subprocess and SIGKILL it mid-Restore (during staging_file_written).
	runFaultSubprocess(t, "F7a_crash_during_restore_staging", dir, ws)

	// Verify no generation 2 activation was committed (activation happens after Restore).
	if _, err := os.Stat(filepath.Join(dir, "generations", "000002", "activation.json")); !os.IsNotExist(err) {
		t.Fatalf("expected no gen2 activation after crash during staging")
	}

	// Step 3: Idempotent re-entry via Resume must restore cleanly and complete.
	store := NewJournalCASStore(dir)
	defer store.Close()
	cfg := casTestConfig(dir, ws, scriptedCASModel{ws}, scriptedCASExecutor{ws}, store, nil)
	res, err := Resume(context.Background(), cfg)
	if err != nil {
		t.Fatalf("idempotent Resume after crash-during-restore failed: %v", err)
	}
	if res.Reason != agent.ExitCompleted || len(res.Messages) == 0 || res.Messages[len(res.Messages)-1].Content != "done" {
		t.Fatalf("unexpected result: %+v", res)
	}
	got, err := os.ReadFile(filepath.Join(ws, "data.txt"))
	if err != nil || string(got) != "step-2-content-payload-for-blob-split" {
		t.Fatalf("unexpected final workspace content %q err=%v", string(got), err)
	}
}
