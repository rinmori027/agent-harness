package contextmgr_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/contextmgr"
)

func TestContextMgr_CASOffloadReadArtifactAndCrashReplay(t *testing.T) {
	ctx := context.Background()
	blobStore, err := cas.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	mgr := contextmgr.New(contextmgr.Config{
		Blobs:                 blobStore,
		OffloadThresholdBytes: 4096,
		HeadBytes:             512,
		TailBytes:             512,
	})

	// Build a 24 KiB synthetic Go compiler output with real file:line diagnostics buried inside.
	var big strings.Builder
	big.WriteString("# github.com/acme/order-svc/internal/order\n")
	big.WriteString("internal/order/service.go:52:14: undefined: types.RequestContext\n")
	for i := 0; i < 400; i++ {
		fmt.Fprintf(&big, "verbose compiler trace line %04d: checking package symbols and interface satisfaction...\n", i)
	}
	big.WriteString("internal/order/service_test.go:19:45: cannot use rctx (variable of type types.RequestContext) as types.TenantContext\n")
	rawOut := big.String()
	if len(rawOut) < 20000 {
		t.Fatalf("expected large output >20KB, got %d", len(rawOut))
	}

	compact, sha, offloaded, err := mgr.OffloadToolOutput(ctx, "go_check", rawOut)
	if err != nil {
		t.Fatalf("OffloadToolOutput: %v", err)
	}
	if !offloaded || sha == "" {
		t.Fatalf("expected output to be offloaded to CAS, got offloaded=%v sha=%q", offloaded, sha)
	}
	if len(compact) >= len(rawOut)/4 {
		t.Fatalf("expected significant compression, got %d vs raw %d", len(compact), len(rawOut))
	}
	if !strings.Contains(compact, "internal/order/service.go:52:14") || !strings.Contains(compact, sha) {
		t.Fatalf("expected compact summary to preserve structured diagnostic and artifact SHA, got:\n%s", compact)
	}

	// Verify read_artifact with grep & offset/limit.
	grepOut, err := mgr.ReadArtifact(ctx, sha, 0, 2048, "service_test.go:19")
	if err != nil {
		t.Fatalf("ReadArtifact(grep): %v", err)
	}
	if !strings.Contains(grepOut, "cannot use rctx") {
		t.Fatalf("expected grep hit in artifact, got:\n%s", grepOut)
	}

	// Verify hash-chained SessionEvent crash recovery produces byte-identical projection.
	sysMsg := agent.Message{
		Role:    agent.RoleSystem,
		Content: contextmgr.BuildSystemPrefix("Migrate repo.", "order-svc", "RequestContext -> TenantContext", []string{"internal/order/service.go:52"}),
	}
	mgr.AppendEvent(contextmgr.KindSystem, sysMsg, nil, nil)
	mgr.AppendEvent(contextmgr.KindUser, agent.Message{Role: agent.RoleUser, Content: "Apply tenant upgrade"}, nil, nil)
	mgr.AppendEvent(contextmgr.KindToolResult, agent.Message{Role: agent.RoleTool, ToolCallID: "c1", Content: compact}, []string{sha}, nil)

	beforeJSON, _ := json.Marshal(mgr.ProjectEvents())
	restored, err := contextmgr.Restore(contextmgr.Config{Blobs: blobStore}, mgr.Events())
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	afterJSON, _ := json.Marshal(restored.ProjectEvents())
	if string(beforeJSON) != string(afterJSON) {
		t.Fatalf("crash recovery projection diverged:\nbefore: %s\nafter:  %s", beforeJSON, afterJSON)
	}
}

func TestE5_ContextManagementAblation_OverflowAndPrefixCache(t *testing.T) {
	ctx := context.Background()
	blobStore, err := cas.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	const (
		windowTokens = 6000
		turns        = 12
	)

	// Generate realistic 16 KiB tool output per turn (would blow up a 6000-token window in 2 turns naively!).
	makeVerboseBuildErr := func(turn int) string {
		var b strings.Builder
		fmt.Fprintf(&b, "internal/order/service.go:%d:10: undefined: types.RequestContext\n", 40+turn)
		for i := 0; i < 220; i++ {
			fmt.Fprintf(&b, "[turn %d] verbose build log line %03d: compiling package github.com/acme/order-svc/internal/order\n", turn, i)
		}
		return b.String()
	}

	sysMsg := agent.Message{
		Role:    agent.RoleSystem,
		Content: contextmgr.BuildSystemPrefix("You are a Go migration agent.", "order-svc", "RequestContext -> TenantContext", []string{"internal/order/service.go:52"}),
	}
	taskMsg := agent.Message{Role: agent.RoleUser, Content: "Migrate order-svc to platform-sdk v2."}

	// Arm A: Naive concatenation (no CAS offload, no checkpoint compaction).
	naiveHistory := []agent.Message{sysMsg, taskMsg}
	naiveOverflows := 0
	naiveTotalInputTokens := 0

	// Arm B: Managed context (CAS offloading >4 KiB + safe-boundary checkpoint compaction at 70%).
	mgr := contextmgr.New(contextmgr.Config{
		Blobs:                 blobStore,
		OffloadThresholdBytes: 4096,
		HeadBytes:             384,
		TailBytes:             384,
		MaxWindowTokens:       windowTokens,
		WatermarkRatio:        0.70,
		KeepRecentTurns:       2,
	})
	managedHistory := []agent.Message{sysMsg, taskMsg}
	managedOverflows := 0
	managedTotalInputTokens := 0
	managedPrefixHitTokens := 0
	var prevProjected []agent.Message

	for turn := 1; turn <= turns; turn++ {
		callID := fmt.Sprintf("call-%d", turn)
		rawOut := makeVerboseBuildErr(turn)

		// Naive turn
		naiveHistory = append(naiveHistory,
			agent.Message{Role: agent.RoleAssistant, ToolCalls: []agent.ToolCall{{ID: callID, Name: "go_check", Arguments: `{"kind":"build"}`}}},
			agent.Message{Role: agent.RoleTool, ToolCallID: callID, Content: rawOut, IsError: true},
		)
		nt := contextmgr.EstimateTokens(naiveHistory)
		naiveTotalInputTokens += nt
		if nt > windowTokens {
			naiveOverflows++
		}

		// Managed turn
		compact, _, _, err := mgr.OffloadToolOutput(ctx, "go_check", rawOut)
		if err != nil {
			t.Fatal(err)
		}
		mgr.RecordModifiedFile("internal/order/service.go")
		managedHistory = append(managedHistory,
			agent.Message{Role: agent.RoleAssistant, ToolCalls: []agent.ToolCall{{ID: callID, Name: "go_check", Arguments: `{"kind":"build"}`}}},
			agent.Message{Role: agent.RoleTool, ToolCallID: callID, Content: compact, IsError: true},
		)

		projected, _ := mgr.ProjectForModel(managedHistory)
		mt := contextmgr.EstimateTokens(projected)
		managedTotalInputTokens += mt
		if mt > windowTokens {
			managedOverflows++
		}

		// Assert safe-boundary invariant: every RoleTool in projected has a matching preceding assistant ToolCall!
		assertValidToolCallPairing(t, projected)

		// Compute simulated KV prefix-cache hit tokens (longest exact byte-identical message prefix vs previous turn).
		hitTokens := sharedPrefixTokens(prevProjected, projected)
		managedPrefixHitTokens += hitTokens
		prevProjected = projected
	}

	prefixHitRatio := float64(managedPrefixHitTokens) / float64(managedTotalInputTokens)
	stats := mgr.Stats()

	if naiveOverflows == 0 {
		t.Fatalf("expected naive baseline to overflow %d-token window, got 0 overflows", windowTokens)
	}
	if managedOverflows != 0 {
		t.Fatalf("expected managed context 0 overflows, got %d", managedOverflows)
	}
	if managedTotalInputTokens >= naiveTotalInputTokens/3 {
		t.Fatalf("expected managed input tokens << naive, got managed=%d naive=%d", managedTotalInputTokens, naiveTotalInputTokens)
	}
	if prefixHitRatio < 0.50 {
		t.Fatalf("expected prefix cache hit ratio >= 50%%, got %.1f%%", prefixHitRatio*100)
	}
	if stats.OffloadedOutputs != turns || stats.Compactions == 0 {
		t.Fatalf("expected %d offloaded outputs and >=1 compaction, got %+v", turns, stats)
	}

	t.Logf("E5 ABLATION (%d turns, %d-tok window): naive_overflows=%d/%d naive_tokens=%d | managed_overflows=%d/%d managed_tokens=%d (%.1f%% savings) prefix_cache_hit=%.1f%% compactions=%d",
		turns, windowTokens,
		naiveOverflows, turns, naiveTotalInputTokens,
		managedOverflows, turns, managedTotalInputTokens,
		100.0*(1.0-float64(managedTotalInputTokens)/float64(naiveTotalInputTokens)),
		prefixHitRatio*100, stats.Compactions,
	)
}

func assertValidToolCallPairing(t *testing.T, msgs []agent.Message) {
	t.Helper()
	pending := make(map[string]bool)
	for i, msg := range msgs {
		if len(pending) > 0 && msg.Role != agent.RoleTool {
			t.Fatalf("message %d broke tool_call/tool_result pairing: pending=%v role=%s", i, pending, msg.Role)
		}
		if msg.Role == agent.RoleAssistant {
			for _, tc := range msg.ToolCalls {
				pending[tc.ID] = true
			}
		}
		if msg.Role == agent.RoleTool {
			if !pending[msg.ToolCallID] {
				t.Fatalf("message %d has orphaned tool_result %q with no matching assistant tool_call", i, msg.ToolCallID)
			}
			delete(pending, msg.ToolCallID)
		}
	}
	if len(pending) > 0 {
		t.Fatalf("unanswered tool calls at end of projected context: %v", pending)
	}
}

func sharedPrefixTokens(prev, cur []agent.Message) int {
	n := min(len(prev), len(cur))
	shared := 0
	for i := 0; i < n; i++ {
		pb, _ := json.Marshal(prev[i])
		cb, _ := json.Marshal(cur[i])
		if string(pb) != string(cb) {
			break
		}
		shared++
	}
	return contextmgr.EstimateTokens(cur[:shared])
}
