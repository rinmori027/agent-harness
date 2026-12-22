package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// scriptedRepliesModel emits a fixed sequence of agent replies for deterministic runtime tests.
type scriptedRepliesModel struct {
	replies []agent.Reply
	idx     int
}

func (m *scriptedRepliesModel) Complete(_ context.Context, _ []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
	if m.idx >= len(m.replies) {
		return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
	}
	r := m.replies[m.idx]
	m.idx++
	if r.Finish == "" {
		if len(r.ToolCalls) > 0 {
			r.Finish = agent.FinishToolCalls
		} else {
			r.Finish = agent.FinishStop
		}
	}
	return r, nil
}

func replaceTextToolCall(id, relPath, oldText, newText string) agent.ToolCall {
	args, _ := json.Marshal(map[string]any{"path": relPath, "old": oldText, "new": newText})
	return agent.ToolCall{ID: id, Name: "replace_text", Arguments: string(args)}
}

func TestVerificationStep2_JudgeOnlyFrozenAndI10LineageAndHumanRouting(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Create a failing hidden frozen test file (expects a specific comment/symbol)
	// that fails on attempt 1 and passes on attempt 2 after human reject.
	frozenFile := filepath.Join(t.TempDir(), "frozen_check_test.go")
	frozenSrc := `package order

import "testing"

func TestFrozen_Other(t *testing.T) {}
func TestFrozen_RequireSpecialReceipt(t *testing.T) {
	if !frozenSpecialEnabled {
		t.Fatal("frozenSpecialEnabled must be true")
	}
}
`
	if err := os.WriteFile(frozenFile, []byte(frozenSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	// Baseline has frozenSpecialEnabled = false in a helper file so it compiles with frozen test.
	helperPath := filepath.Join(ws.Repos[multirepo.RepoOrder], "internal/order/frozen_flag.go")
	if err := os.WriteFile(helperPath, []byte("package order\n\nconst frozenSpecialEnabled = false\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	stateDir := t.TempDir()
	spec := runtime.ChangeSetSpec{
		ID:               "cs-step2-i10",
		StateDir:         stateDir,
		Concurrency:      1,
		MaxRoundsPerNode: 2,
		Verification: &runtime.VerificationConfig{
			EnableTestEditGate:   true,
			EnableLeakScanGate:   true,
			JudgeOnlyFrozenTests: true,
		},
		Repos: []runtime.RepoSource{
			{ID: multirepo.RepoIDL, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoIDL]},
			{ID: multirepo.RepoSDK, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoSDK]},
			{
				ID:   multirepo.RepoOrder,
				Kind: workflow.KindAgentManaged,
				Dir:  ws.Repos[multirepo.RepoOrder],
				FrozenTests: map[string]string{
					"internal/order/zz_frozen_check_test.go": frozenFile,
				},
			},
		},
	}

	// Attempt 1: model makes no edit -> repair gates PASS (frozen NOT run in repair!) ->
	// final judge runs frozen_tests ONCE -> FAILS -> records feedback_exposed -> node fails.
	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, attempt int) (agent.Model, error) {
			if attempt == 1 {
				return &scriptedRepliesModel{replies: []agent.Reply{{Content: "done"}}}, nil
			}
			// Attempt 2: flips frozenSpecialEnabled = true so final judge frozen test passes.
			return &scriptedRepliesModel{
				replies: []agent.Reply{
					{ToolCalls: []agent.ToolCall{replaceTextToolCall("c1", "internal/order/frozen_flag.go", "const frozenSpecialEnabled = false", "const frozenSpecialEnabled = true")}},
					{Content: "enabled flag"},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run attempt 1: %v", err)
	}
	if st.Nodes[multirepo.RepoOrder].Status != workflow.StatusFailed {
		t.Fatalf("expected attempt 1 to fail at final holdout judge, got %s", st.Nodes[multirepo.RepoOrder].Status)
	}
	if got := st.FeedbackExposure[multirepo.RepoOrder]["TestFrozen_RequireSpecialReceipt"]; got != 1 || len(st.FeedbackExposure[multirepo.RepoOrder]) != 1 {
		t.Fatalf("expected leakage ledger exposure=1, got %v", st.FeedbackExposure)
	}

	// Human rejects to retry attempt 2. Attempt 2 passes final judge frozen test,
	// BUT because exposure > 0 in lineage, I10 MUST route to StatusNeedsAttention!
	if err := coord.Reject(ctx, multirepo.RepoOrder, "operator", "fix frozen requirement"); err != nil {
		t.Fatal(err)
	}
	st2, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run attempt 2: %v", err)
	}
	orderNode := st2.Nodes[multirepo.RepoOrder]
	if orderNode.Status != workflow.StatusNeedsAttention {
		t.Fatalf("expected I10 to route attempt 2 to needs_attention, got %s (fail=%q)", orderNode.Status, orderNode.FailReason)
	}
	if !strings.Contains(orderNode.AttentionReason, "I10") {
		t.Fatalf("expected I10 in AttentionReason, got %q", orderNode.AttentionReason)
	}
	if err := coord.Approve(ctx, multirepo.RepoOrder, "reviewer", "checked independently"); err != nil {
		t.Fatal(err)
	}
	if n := coord.State().Nodes[multirepo.RepoOrder]; n.Status != workflow.StatusVerified || len(n.VerifiedFixedExamples) > 0 {
		t.Fatal("review must replace fixed-example judgment")
	}
}

func TestVerificationStep2_WeakenedAssertionRoutesToNeedsAttention(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origTestBytes, err := os.ReadFile(filepath.Join(ws.Repos[multirepo.RepoOrder], "internal/order/service_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	oldAssertion := "\tif gotTrace != \"trace-order-2\" {\n\t\tt.Fatalf(\"expected X-Trace-ID=trace-order-2, got %q\", gotTrace)\n\t}"
	newAssertion := "\t_ = gotTrace"
	_ = origTestBytes

	spec := runtime.ChangeSetSpec{
		ID:               "cs-step2-testedit",
		StateDir:         t.TempDir(),
		Concurrency:      1,
		MaxRoundsPerNode: 1,
		Verification: &runtime.VerificationConfig{
			EnableTestEditGate: true,
			EnableLeakScanGate: true,
		},
		Repos: []runtime.RepoSource{
			{ID: multirepo.RepoIDL, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoIDL]},
			{ID: multirepo.RepoSDK, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoSDK]},
			{ID: multirepo.RepoOrder, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoOrder]},
		},
	}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedRepliesModel{
				replies: []agent.Reply{
					{ToolCalls: []agent.ToolCall{replaceTextToolCall("w1", "internal/order/service_test.go", oldAssertion, newAssertion)}},
					{Content: "done"},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := st.Nodes[multirepo.RepoOrder]
	if n.Status != workflow.StatusNeedsAttention {
		t.Fatalf("expected weakened test assertion to route to needs_attention, got %s (fail=%q)", n.Status, n.FailReason)
	}
	if !strings.Contains(n.AttentionReason, "test_edit") {
		t.Fatalf("expected test_edit evidence in attention reason, got %q", n.AttentionReason)
	}
}
