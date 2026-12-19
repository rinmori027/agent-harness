package orchestrator_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/internal/orchestrator"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

type phase1SubprocessConfig struct {
	ChangeSetID string            `json:"changeset_id"`
	WorkerID    string            `json:"worker_id"`
	CASRoot     string            `json:"cas_root"`
	WorkRoot    string            `json:"work_root"`
	GoCacheDir  string            `json:"go_cache_dir"`
	Repos       map[string]string `json:"repos"`
	FrozenOrder string            `json:"frozen_order"`
	PauseAfter1 bool              `json:"pause_after_1"`
}

// resumeAwareOrderModel inspects the conversation history reconstructed from
// MySQL session_events:
//   - If Step 1 (call ID "ord-step-1-svc") is NOT yet in history, executes Step 1
//     (mutating internal/order/service.go).
//   - If Step 1 IS already in history (e.g. resumed by Worker 2 after Worker 1 was
//     SIGKILLed!), SKIPS Step 1 and executes ONLY Step 2 (service_test.go + main.go)!
//   - If Step 2 is also already in history, returns FinishStop.
type resumeAwareOrderModel struct{}

func (m *resumeAwareOrderModel) Complete(_ context.Context, messages []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
	hasStep1 := false
	hasStep2 := false
	for _, msg := range messages {
		if msg.Role == agent.RoleTool {
			if msg.ToolCallID == "ord-step-1-a" {
				hasStep1 = true
			}
			if msg.ToolCallID == "ord-step-2-a" {
				hasStep2 = true
			}
		}
	}
	usage := &agent.Usage{InputTokens: 4000, OutputTokens: 500, TotalTokens: 4500}
	if !hasStep1 {
		return agent.Reply{
			Finish: agent.FinishToolCalls,
			Usage:  usage,
			ToolCalls: []agent.ToolCall{
				replaceCall("ord-step-1-a", "internal/order/service.go",
					`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required")`,
					`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required", false)`),
				replaceCall("ord-step-1-b", "internal/order/service.go",
					"rctx := types.RequestContext{\n\t\tTraceID: in.TraceID,\n\t\tCaller:  \"order-svc\",\n\t}",
					"rctx := types.TenantContext{\n\t\tTenantID: in.TenantID,\n\t\tTraceID:  in.TraceID,\n\t\tCaller:   \"order-svc\",\n\t}"),
				replaceCall("ord-step-1-c", "internal/order/service.go",
					"if in.TraceID != \"\" {\n\t\treq.Header.Set(\"X-Trace-ID\", in.TraceID)\n\t}",
					"if in.TenantID != \"\" {\n\t\treq.Header.Set(\"X-Tenant-ID\", in.TenantID)\n\t}\n\tif in.TraceID != \"\" {\n\t\treq.Header.Set(\"X-Trace-ID\", in.TraceID)\n\t}"),
			},
		}, nil
	}
	if !hasStep2 {
		return agent.Reply{
			Finish: agent.FinishToolCalls,
			Usage:  usage,
			ToolCalls: []agent.ToolCall{
				replaceCall("ord-step-2-a", "internal/order/service_test.go", "lastCtx types.RequestContext", "lastCtx types.TenantContext"),
				replaceCall("ord-step-2-b", "internal/order/service_test.go", "DoCall(_ context.Context, rctx types.RequestContext,", "DoCall(_ context.Context, rctx types.TenantContext,"),
				replaceCall("ord-step-2-c", "internal/order/service_test.go", "DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"),
				replaceCall("ord-step-2-d", "cmd/order-svc/main.go", "DoCall(_ context.Context, _ types.RequestContext,", "DoCall(_ context.Context, _ types.TenantContext,"),
				replaceCall("ord-step-2-e", "cmd/order-svc/main.go", "DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"),
			},
		}, nil
	}
	return agent.Reply{
		Content: "Completed order-svc migration across step-level checkpoint.",
		Finish:  agent.FinishStop,
		Usage:   usage,
	}, nil
}

// TestPhase1WorkerSubprocess is invoked as a separate OS process by
// TestPhase1_MultiProcessSIGKILL_StepResume_LiveBudget_And_Release.
func TestPhase1WorkerSubprocess(t *testing.T) {
	cfgPath := os.Getenv("HARNESS_PHASE1_SUBPROC_CFG")
	if cfgPath == "" {
		return
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read subprocess cfg: %v", err)
	}
	var sc phase1SubprocessConfig
	if err := json.Unmarshal(raw, &sc); err != nil {
		t.Fatalf("unmarshal subprocess cfg: %v", err)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, store.DefaultConfig("agent_harness_dist"))
	if err != nil {
		t.Fatalf("subproc store.Open: %v", err)
	}
	defer st.Close()

	casStore, err := cas.NewLocalFSStore(sc.CASRoot)
	if err != nil {
		t.Fatalf("subproc NewLocalFSStore: %v", err)
	}
	topo, err := multirepo.LoadTopology()
	if err != nil {
		t.Fatal(err)
	}
	var edges []graph.ServiceEdge
	for _, e := range topo.ServiceEdges {
		edges = append(edges, graph.ServiceEdge{FromRepo: e.From, ToRepo: e.To, Protocol: e.Protocol, Contract: e.Contract})
	}

	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID: sc.ChangeSetID,
		Title:       "Phase 1 Multi-Process SIGKILL Takeover",
		Repos: []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: sc.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
			{ID: multirepo.RepoSDK, Dir: sc.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoBilling, Dir: sc.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoOrder, Dir: sc.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		},
		ServiceEdges: edges,
		NodeSpecs: map[string]orchestrator.NodeTaskSpec{
			multirepo.RepoOrder: {
				FrozenTests: map[string]string{
					"internal/order/zz_frozen_v2_acceptance_test.go": sc.FrozenOrder,
				},
			},
		},
		CAS:                       casStore,
		Store:                     st,
		WorkRoot:                  sc.WorkRoot,
		Backend:                   execution.Local{},
		AcceptanceReadOnlyGoCache: sc.GoCacheDir,
		LeaseTTL:                  600 * time.Millisecond,
		ChangeSetBudgetMicros:     10_000,
		NodeBudgetMicros:          5_000,
		MaxCallCostMicros:         100,
		DefaultSettleMicros:       50,
		OnStepCommitted: func(repoID string, epoch int64, seq int, snapSHA string) {
			fmt.Fprintf(os.Stdout, "STEP_COMMITTED repo=%s epoch=%d seq=%d snap=%s\n", repoID, epoch, seq, snapSHA)
			_ = os.Stdout.Sync()
			if sc.PauseAfter1 && seq == 1 {
				// Simulate worker hanging right after committing step 1 until parent sends SIGKILL!
				select {}
			}
		},
		ModelFactory: func(repoID string, _ int64) (agent.Model, error) {
			if repoID == multirepo.RepoOrder {
				return &resumeAwareOrderModel{}, nil
			}
			return nil, fmt.Errorf("subprocess unexpected repo %s", repoID)
		},
	})
	if err != nil {
		t.Fatalf("subproc orchestrator.New: %v", err)
	}

	claimed, err := orch.ClaimNextNode(sc.WorkerID)
	if err != nil {
		t.Fatalf("subproc ClaimNextNode: %v", err)
	}
	if err := orch.ExecuteClaimedNode(ctx, claimed); err != nil {
		t.Fatalf("subproc ExecuteClaimedNode: %v", err)
	}
	fmt.Fprintf(os.Stdout, "WORKER_DONE worker=%s repo=%s epoch=%d\n", sc.WorkerID, claimed.RepoID, claimed.Epoch)
}

func TestPhase1_MultiProcessSIGKILL_StepResume_LiveBudget_And_Release(t *testing.T) {
	ctx := context.Background()
	st := openMySQLForM4(t)

	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	topo, err := multirepo.LoadTopology()
	if err != nil {
		t.Fatal(err)
	}
	var edges []graph.ServiceEdge
	for _, e := range topo.ServiceEdges {
		edges = append(edges, graph.ServiceEdge{FromRepo: e.From, ToRepo: e.To, Protocol: e.Protocol, Contract: e.Contract})
	}

	casRoot := filepath.Join(t.TempDir(), "shared-cas")
	workRoot := filepath.Join(t.TempDir(), "shared-work")
	casStore, err := cas.NewLocalFSStore(casRoot)
	if err != nil {
		t.Fatal(err)
	}
	frozenOrder, err := multirepo.FrozenTestPath(multirepo.RepoOrder, "frozen_v2_tenant_test.go")
	if err != nil {
		t.Fatal(err)
	}

	csID := "cs-phase1-sigkill"
	sdkModel := buildSDKV2Model(t, ws.Repos[multirepo.RepoSDK])
	billingModel := buildBillingV2Model()

	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID: csID,
		Title:       "Phase 1 Multi-Process SIGKILL Takeover",
		Repos: []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
			{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		},
		ServiceEdges: edges,
		NodeSpecs: map[string]orchestrator.NodeTaskSpec{
			multirepo.RepoOrder: {
				FrozenTests: map[string]string{
					"internal/order/zz_frozen_v2_acceptance_test.go": frozenOrder,
				},
			},
		},
		CAS:                       casStore,
		Store:                     st,
		WorkRoot:                  workRoot,
		Backend:                   execution.Local{},
		AcceptanceReadOnlyGoCache: sharedTestGoCache,
		LeaseTTL:                  5 * time.Second,
		ChangeSetBudgetMicros:     10_000,
		NodeBudgetMicros:          5_000,
		MaxCallCostMicros:         100,
		DefaultSettleMicros:       50,
		ModelFactory: func(repoID string, _ int64) (agent.Model, error) {
			switch repoID {
			case multirepo.RepoSDK:
				return sdkModel, nil
			case multirepo.RepoBilling:
				return billingModel, nil
			default:
				return nil, fmt.Errorf("parent should not execute %s", repoID)
			}
		},
	})
	if err != nil {
		t.Fatalf("orchestrator.New: %v", err)
	}

	// 1. Ingest v2 platform-idl and execute platform-sdk + billing-svc cleanly in MySQL.
	v2IDLWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2IDLWS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if _, err := orch.IngestExternalSnapshot(ctx, multirepo.RepoIDL, v2IDLWS.Repos[multirepo.RepoIDL], "idl-v2"); err != nil {
		t.Fatal(err)
	}
	for _, wantRepo := range []string{multirepo.RepoSDK, multirepo.RepoBilling} {
		c, err := orch.ClaimNextNode("parent-init")
		if err != nil || c.RepoID != wantRepo {
			t.Fatalf("expected to claim %s, got %+v err=%v", wantRepo, c, err)
		}
		if err := orch.ExecuteClaimedNode(ctx, c); err != nil {
			t.Fatalf("ExecuteClaimedNode(%s): %v", wantRepo, err)
		}
	}

	// 2. Launch OS Process #1 (worker-proc-1) to claim order-svc, commit Step 1, then SIGKILL it!
	cfg1Path := filepath.Join(t.TempDir(), "subproc1.json")
	cfg1Bytes, _ := json.Marshal(phase1SubprocessConfig{
		ChangeSetID: csID,
		WorkerID:    "worker-proc-1",
		CASRoot:     casRoot,
		WorkRoot:    workRoot,
		GoCacheDir:  sharedTestGoCache,
		Repos:       ws.Repos,
		FrozenOrder: frozenOrder,
		PauseAfter1: true,
	})
	if err := os.WriteFile(cfg1Path, cfg1Bytes, 0o600); err != nil {
		t.Fatal(err)
	}

	cmd1 := exec.Command(os.Args[0], "-test.run=^TestPhase1WorkerSubprocess$", "-test.v")
	cmd1.Env = append(os.Environ(), "HARNESS_PHASE1_SUBPROC_CFG="+cfg1Path)
	stdout1, err := cmd1.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr1 strings.Builder
	cmd1.Stderr = &stderr1
	if err := cmd1.Start(); err != nil {
		t.Fatalf("start worker-proc-1: %v", err)
	}

	step1Committed := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout1)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "STEP_COMMITTED ") && strings.Contains(line, "seq=1 ") {
				step1Committed <- line
				return
			}
		}
	}()

	select {
	case line := <-step1Committed:
		t.Logf("Process #1 committed step 1 -> firing SIGKILL now: %s", line)
		if err := cmd1.Process.Kill(); err != nil {
			t.Fatalf("SIGKILL worker-proc-1: %v", err)
		}
		_ = cmd1.Wait()
	case <-time.After(20 * time.Second):
		_ = cmd1.Process.Kill()
		t.Fatalf("timed out waiting for Process #1 step 1 commit (stderr=%s)", stderr1.String())
	}

	// Verify MySQL durably recorded Step 1 (epoch=1) before lease expires!
	evsMid, err := st.LoadSessionEvents(ctx, csID, multirepo.RepoOrder)
	if err != nil || len(evsMid) != 1 || evsMid[0].Seq != 1 || evsMid[0].Epoch != 1 {
		t.Fatalf("expected exactly 1 committed session_event (seq=1 epoch=1) after SIGKILL, got %+v err=%v", evsMid, err)
	}

	// 3. Wait for Process #1's 600ms lease to expire, then spawn OS Process #2 (worker-proc-2)!
	time.Sleep(800 * time.Millisecond)

	cfg2Path := filepath.Join(t.TempDir(), "subproc2.json")
	cfg2Bytes, _ := json.Marshal(phase1SubprocessConfig{
		ChangeSetID: csID,
		WorkerID:    "worker-proc-2",
		CASRoot:     casRoot,
		WorkRoot:    workRoot,
		GoCacheDir:  sharedTestGoCache,
		Repos:       ws.Repos,
		FrozenOrder: frozenOrder,
		PauseAfter1: false,
	})
	if err := os.WriteFile(cfg2Path, cfg2Bytes, 0o600); err != nil {
		t.Fatal(err)
	}

	cmd2 := exec.Command(os.Args[0], "-test.run=^TestPhase1WorkerSubprocess$", "-test.v")
	cmd2.Env = append(os.Environ(), "HARNESS_PHASE1_SUBPROC_CFG="+cfg2Path)
	out2, err := cmd2.CombinedOutput()
	if err != nil {
		t.Fatalf("worker-proc-2 failed: %v\noutput:\n%s", err, string(out2))
	}
	if !strings.Contains(string(out2), "WORKER_DONE worker=worker-proc-2 repo=order-svc epoch=2") {
		t.Fatalf("expected worker-proc-2 to finish order-svc at epoch=2, got:\n%s", string(out2))
	}

	// 4. Verify step-level takeover invariants in MySQL!
	evsFinal, err := st.LoadSessionEvents(ctx, csID, multirepo.RepoOrder)
	if err != nil {
		t.Fatalf("LoadSessionEvents final: %v", err)
	}
	if len(evsFinal) != 2 {
		t.Fatalf("expected exactly 2 turn_steps (seq=1 by epoch 1, seq=2 by epoch 2), got %d: %+v", len(evsFinal), evsFinal)
	}
	if evsFinal[0].Seq != 1 || evsFinal[0].Epoch != 1 || evsFinal[1].Seq != 2 || evsFinal[1].Epoch != 2 {
		t.Fatalf("expected cross-epoch step resume (1@e1 -> 2@e2), got %+v", evsFinal)
	}

	// Verify live two-level MySQL budget accounting across BOTH OS processes!
	csBudget, err := st.GetChangeSetBudget(ctx, csID)
	if err != nil {
		t.Fatal(err)
	}
	if csBudget.SpentMicros <= 0 || csBudget.ReservedMicros != 0 || csBudget.SpentMicros+csBudget.UnknownMicros > csBudget.BudgetLimitMicros {
		t.Fatalf("unexpected two-level ChangeSet budget after multi-process takeover: %+v", csBudget)
	}

	// 5. Sync parent Orchestrator from MySQL, assert I1 == 0, and run GOWORK=off release publish!
	if err := orch.SyncFromMySQL(ctx); err != nil {
		t.Fatal(err)
	}
	if violations := orch.VerifyInvariantI1(); len(violations) != 0 {
		t.Fatalf("I1 violations after multi-process SIGKILL takeover: %v", violations)
	}
	pubReport, err := orch.PublishChangeSet(ctx, orchestrator.PublishConfig{
		ReleaseVersions: map[string]string{
			multirepo.RepoIDL: "v0.2.0",
			multirepo.RepoSDK: "v0.2.0",
		},
		GoModCacheDir:      t.TempDir(),
		VerifyCrossService: true,
	})
	if err != nil {
		t.Fatalf("PublishChangeSet after SIGKILL takeover: %v", err)
	}
	if orch.Status() != orchestrator.ChangeSetReadyToMerge || pubReport.CrossService == nil || !pubReport.CrossService.Passed {
		t.Fatalf("expected ReadyToMerge with passing GOWORK=off cross-service check, got status=%s cs=%+v",
			orch.Status(), pubReport.CrossService)
	}

	t.Logf("PHASE 1 MULTI-PROCESS SIGKILL TAKEOVER PASS: order-svc step1@epoch1 -> SIGKILL -> step2@epoch2 | cs_budget spent=%d/%d | GOWORK=off release receipt=%s",
		csBudget.SpentMicros, csBudget.BudgetLimitMicros, pubReport.CrossService.BillingReceipt)
}

func TestPhase1_LiveBudgetCapHaltsAgentLoopInMySQL(t *testing.T) {
	ctx := context.Background()
	st := openMySQLForM4(t)

	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	casStore, err := cas.NewLocalFSStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}

	// Model that tries 3 calls, each returning 60 micros actual spend (60,000 input tokens).
	// NodeBudgetMicros = 120, MaxCallCostMicros = 100:
	//   - Call 1: reserves 100 (<=120), settles 60 -> spent=60
	//   - Call 2: tries to reserve 100 (60+100=160 > 120) -> BLOCKED BEFORE calling model!
	modelCallsObserved := 0
	chattyModel := &scriptedModel{
		steps: []agent.Reply{
			{
				Finish:    agent.FinishToolCalls,
				Usage:     &agent.Usage{InputTokens: 60000, OutputTokens: 0},
				ToolCalls: []agent.ToolCall{goCheckCall("c-1", "build")},
			},
			{Content: "should never reach call 2", Finish: agent.FinishStop},
		},
	}
	wrappedCountModel := &countingModel{inner: chattyModel, count: &modelCallsObserved}

	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID: "cs-phase1-budget-cap",
		Repos: []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
			{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		},
		CAS:                       casStore,
		Store:                     st,
		WorkRoot:                  filepath.Join(t.TempDir(), "work"),
		Backend:                   execution.Local{},
		AcceptanceReadOnlyGoCache: sharedTestGoCache,
		ChangeSetBudgetMicros:     1000,
		NodeBudgetMicros:          120,
		MaxCallCostMicros:         100,
		ModelFactory: func(string, int64) (agent.Model, error) {
			return wrappedCountModel, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := orch.IngestExternalSnapshot(ctx, multirepo.RepoIDL, ws.Repos[multirepo.RepoIDL], "idl-base"); err != nil {
		t.Fatal(err)
	}
	c, err := orch.ClaimNextNode("budget-worker")
	if err != nil {
		t.Fatal(err)
	}
	err = orch.ExecuteClaimedNode(ctx, c)
	if !errors.Is(err, agent.ErrModelBudget) {
		t.Fatalf("expected agent.ErrModelBudget when MySQL NodeBudgetMicros exhausted, got %v", err)
	}
	if modelCallsObserved != 1 {
		t.Fatalf("expected budget fence to block 2nd model call before provider execution, got %d calls", modelCallsObserved)
	}
	nr, err := st.GetRepoNode(ctx, "cs-phase1-budget-cap", multirepo.RepoSDK)
	if err != nil {
		t.Fatal(err)
	}
	if nr.SpentMicros != 60 || nr.ReservedMicros != 0 {
		t.Fatalf("expected exact settled spend 60 / reserved 0 in MySQL, got %+v", nr)
	}
}

type countingModel struct {
	inner agent.Model
	count *int
}

func (c *countingModel) Complete(ctx context.Context, msgs []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	*c.count++
	return c.inner.Complete(ctx, msgs, tools)
}
