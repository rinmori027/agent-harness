package orchestrator_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/internal/orchestrator"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/verifier"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

var sharedTestGoCache string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "harness-orch-test-gocache-*")
	if err == nil {
		sharedTestGoCache = dir
	}
	code := m.Run()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
	os.Exit(code)
}

// scriptedModel drives real repotools calls through agent.Loop deterministically.
type scriptedModel struct {
	mu    sync.Mutex
	steps []agent.Reply
	idx   int
}

func (m *scriptedModel) Complete(_ context.Context, _ []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.idx >= len(m.steps) {
		return agent.Reply{Content: "done", Finish: agent.FinishStop}, nil
	}
	r := m.steps[m.idx]
	m.idx++
	return r, nil
}

func replaceCall(id, path, oldText, newText string) agent.ToolCall {
	args, _ := json.Marshal(map[string]string{
		"path": path,
		"old":  oldText,
		"new":  newText,
	})
	return agent.ToolCall{ID: id, Name: "replace_text", Arguments: string(args)}
}

func goCheckCall(id, kind string) agent.ToolCall {
	args, _ := json.Marshal(map[string]string{"kind": kind})
	return agent.ToolCall{ID: id, Name: "go_check", Arguments: string(args)}
}

func TestM3_E1_EndToEnd4RepoTenantUpgrade_WithSelfRepairAndFrozenTests(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	topo, err := multirepo.LoadTopology()
	if err != nil {
		t.Fatal(err)
	}
	var serviceEdges []graph.ServiceEdge
	for _, e := range topo.ServiceEdges {
		serviceEdges = append(serviceEdges, graph.ServiceEdge{
			FromRepo: e.From, ToRepo: e.To, Protocol: e.Protocol, Contract: e.Contract,
		})
	}

	casStore, err := cas.NewLocalFSStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	frozenOrderV2, err := multirepo.FrozenTestPath(multirepo.RepoOrder, "frozen_v2_tenant_test.go")
	if err != nil {
		t.Fatal(err)
	}

	// Build deterministic per-repo migration scripts exercising real repotools + agent.Loop.
	sdkModel := buildSDKV2Model(t, ws.Repos[multirepo.RepoSDK])
	billingModel := buildBillingV2Model()
	orderModel := buildOrderV2ModelWithRound1Bug()

	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID: "cs-e1-tenant",
		Title:       "Propagate mandatory TenantContext across 4 repos",
		Repos: []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
			{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		},
		ServiceEdges: serviceEdges,
		NodeSpecs: map[string]orchestrator.NodeTaskSpec{
			multirepo.RepoOrder: {
				FrozenTests: map[string]string{
					"internal/order/zz_frozen_v2_acceptance_test.go": frozenOrderV2,
				},
			},
		},
		CAS:                       casStore,
		WorkRoot:                  filepath.Join(t.TempDir(), "work"),
		Backend:                   execution.Local{},
		AcceptanceReadOnlyGoCache: sharedTestGoCache,
		MaxConcurrency:            2,
		MaxRepairRounds:           3,
		ModelFactory: func(repoID string, _ int64) (agent.Model, error) {
			switch repoID {
			case multirepo.RepoSDK:
				return sdkModel, nil
			case multirepo.RepoBilling:
				return billingModel, nil
			case multirepo.RepoOrder:
				return orderModel, nil
			default:
				return nil, fmt.Errorf("unexpected repo %s", repoID)
			}
		},
	})
	if err != nil {
		t.Fatalf("orchestrator.New: %v", err)
	}

	// 1. Ingest External upstream platform-idl v2-tenant-upgrade.
	v2IDLWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2IDLWS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	idlArt, err := orch.IngestExternalSnapshot(ctx, multirepo.RepoIDL, v2IDLWS.Repos[multirepo.RepoIDL], "idl-v2-sha")
	if err != nil {
		t.Fatalf("IngestExternalSnapshot(platform-idl): %v", err)
	}
	if !strings.Contains(idlArt.MigrationContract, "RequestContext") {
		t.Fatalf("expected MigrationContract to mention RequestContext, got:\n%s", idlArt.MigrationContract)
	}

	// 2. Run DAG orchestrator to completion across platform-sdk -> billing-svc -> order-svc!
	if err := orch.RunToCompletion(ctx); err != nil {
		t.Fatalf("RunToCompletion: %v", err)
	}
	if orch.Status() != orchestrator.ChangeSetAwaitingReview {
		t.Fatalf("expected ChangeSetAwaitingReview, got %s", orch.Status())
	}

	for _, id := range multirepo.AllRepos {
		n, _ := orch.NodeSnapshot(id)
		if n.State != orchestrator.NodeVerified {
			t.Fatalf("expected %s to be verified, got state=%s feedback=%s", id, n.State, n.LastFeedback)
		}
		if n.ActiveArtifactID == "" {
			t.Fatalf("expected %s to have active artifact", id)
		}
	}

	// Confirm order-svc required 2 repair rounds (Round 1 caught by hidden frozen_v2_tenant_test.go!).
	orderNode, _ := orch.NodeSnapshot(multirepo.RepoOrder)
	if orderNode.LLMRepairRounds != 2 {
		t.Fatalf("expected order-svc to self-repair in 2 rounds (round 1 caught by frozen test), got %d rounds", orderNode.LLMRepairRounds)
	}

	// Confirm I1 invariant: zero stale upstream bindings across all 4 repos!
	if violations := orch.VerifyInvariantI1(); len(violations) != 0 {
		t.Fatalf("I1 violations: %v", violations)
	}

	// 3. Cross-service integration check on the materialized verified artifacts!
	sdkNode, _ := orch.NodeSnapshot(multirepo.RepoSDK)
	billingNode, _ := orch.NodeSnapshot(multirepo.RepoBilling)
	sdkArt, _ := orch.Artifact(sdkNode.ActiveArtifactID)
	billingArt, _ := orch.Artifact(billingNode.ActiveArtifactID)
	orderArt, _ := orch.Artifact(orderNode.ActiveArtifactID)

	integ := verifier.VerifyOrderBillingIntegration(ctx, "e1_verified_order->billing", verifier.ServiceIntegrationSpec{
		OrderDir:   orderArt.MaterializedDir,
		BillingDir: billingArt.MaterializedDir,
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL: idlArt.MaterializedDir,
			multirepo.RepoSDK: sdkArt.MaterializedDir,
		},
		GoCacheDir: sharedTestGoCache,
	})
	if !integ.Passed {
		t.Fatalf("expected E1 cross-service HTTP integration to pass, got %+v", integ)
	}

	t.Logf("M3 E1 PASS: all 4 repos verified | order-svc self-repaired in %d rounds | cross-service receipt=%s",
		orderNode.LLMRepairRounds, integ.BillingReceipt)
}

func TestM3_E2_UpstreamRevision_ReverifyFirstAndPinnedSnapshotInFlight(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	casStore, err := cas.NewLocalFSStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}

	// Track which repos receive incremental repair scripts for Rev2b.
	billingRev2bModel := &scriptedModel{
		steps: []agent.Reply{
			{
				Finish: agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{
					replaceCall("b-rev2b-1", "internal/billing/service.go",
						"err := s.ledger.Stream(ctx, rctx, client.CallRequest{\n\t\tMethod:  \"ledger.StreamBatch\",\n\t\tPayload: []byte(in.BatchID),\n\t}, func(item client.StreamItem) error {",
						"err := s.ledger.Stream(ctx, rctx, client.CallRequest{\n\t\tMethod:  \"ledger.StreamBatch\",\n\t\tPayload: []byte(in.BatchID),\n\t}, client.StreamOptions{MaxItems: 100}, func(item client.StreamItem) error {",
					),
				},
			},
			{Content: "Updated Client.Stream call to pass client.StreamOptions.", Finish: agent.FinishStop},
		},
	}

	var billingEpoch1Model = buildBillingV2Model()
	var orderEpoch1Model = buildOrderV2ModelClean()
	var sdkEpoch1Model = buildSDKV2Model(t, ws.Repos[multirepo.RepoSDK])

	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID: "cs-e2-rev",
		Title:       "Upstream revision propagation test",
		Repos: []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
			{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		},
		CAS:                       casStore,
		WorkRoot:                  filepath.Join(t.TempDir(), "work"),
		Backend:                   execution.Local{},
		AcceptanceReadOnlyGoCache: sharedTestGoCache,
		MaxConcurrency:            2,
		MaxRepairRounds:           2,
		ModelFactory: func(repoID string, epoch int64) (agent.Model, error) {
			switch repoID {
			case multirepo.RepoSDK:
				return sdkEpoch1Model, nil
			case multirepo.RepoBilling:
				if epoch == 1 {
					return billingEpoch1Model, nil
				}
				return billingRev2bModel, nil
			case multirepo.RepoOrder:
				if epoch == 1 {
					return orderEpoch1Model, nil
				}
				return nil, errors.New("order-svc should NOT invoke LLM on Rev2a/Rev2b!")
			default:
				return nil, fmt.Errorf("unexpected repo %s", repoID)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Run initial E1 migration to verified state.
	v2WS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if _, err := orch.IngestExternalSnapshot(ctx, multirepo.RepoIDL, v2WS.Repos[multirepo.RepoIDL], "idl-v2"); err != nil {
		t.Fatal(err)
	}
	if err := orch.RunToCompletion(ctx); err != nil {
		t.Fatalf("initial RunToCompletion: %v", err)
	}

	orderBefore, _ := orch.NodeSnapshot(multirepo.RepoOrder)
	billingBefore, _ := orch.NodeSnapshot(multirepo.RepoBilling)

	// 1. Rev2a: internal-only edit in platform-sdk (layered on top of v2-tenant-upgrade) -> BOTH downstreams pass reverify with 0 LLM calls!
	rev2aWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2aWS.Repos[multirepo.RepoSDK], multirepo.RevTenantUpgrade, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2aWS.Repos[multirepo.RepoSDK], multirepo.RevInternalOnly, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	if _, err := orch.ApplyUpstreamRevision(ctx, multirepo.RepoSDK, rev2aWS.Repos[multirepo.RepoSDK], "sdk-rev2a"); err != nil {
		t.Fatalf("ApplyUpstreamRevision(rev2a): %v", err)
	}
	if err := orch.RunToCompletion(ctx); err != nil {
		t.Fatalf("RunToCompletion(rev2a): %v", err)
	}
	orderAfter2a, _ := orch.NodeSnapshot(multirepo.RepoOrder)
	billingAfter2a, _ := orch.NodeSnapshot(multirepo.RepoBilling)
	if orderAfter2a.ModelCalls != orderBefore.ModelCalls || billingAfter2a.ModelCalls != billingBefore.ModelCalls {
		t.Fatalf("Rev2a internal edit MUST trigger 0 LLM calls! order=%d->%d billing=%d->%d",
			orderBefore.ModelCalls, orderAfter2a.ModelCalls, billingBefore.ModelCalls, billingAfter2a.ModelCalls)
	}

	// 2. Rev2b: Client.Stream-only signature change -> order-svc 0 LLM, billing-svc incremental repair!
	rev2bWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2bWS.Repos[multirepo.RepoSDK], multirepo.RevTenantUpgrade, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2bWS.Repos[multirepo.RepoSDK], multirepo.RevStreamSig, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	// Adapt platform-sdk's own unit test for the new Client.Stream(..., opts StreamOptions, ...) signature.
	sdkTestPath := filepath.Join(rev2bWS.Repos[multirepo.RepoSDK], "client", "client_test.go")
	if rawSDKTest, err := os.ReadFile(sdkTestPath); err == nil {
		patched := strings.ReplaceAll(string(rawSDKTest),
			`c.Stream(context.Background(), tc, CallRequest{Method: "List"}, func(`,
			`c.Stream(context.Background(), tc, CallRequest{Method: "List"}, StreamOptions{MaxItems: 10}, func(`,
		)
		_ = os.WriteFile(sdkTestPath, []byte(patched), 0o644)
	}
	if _, err := orch.ApplyUpstreamRevision(ctx, multirepo.RepoSDK, rev2bWS.Repos[multirepo.RepoSDK], "sdk-rev2b"); err != nil {
		t.Fatalf("ApplyUpstreamRevision(rev2b): %v", err)
	}
	if err := orch.RunToCompletion(ctx); err != nil {
		t.Fatalf("RunToCompletion(rev2b): %v", err)
	}
	orderAfter2b, _ := orch.NodeSnapshot(multirepo.RepoOrder)
	billingAfter2b, _ := orch.NodeSnapshot(multirepo.RepoBilling)
	if orderAfter2b.ModelCalls != orderBefore.ModelCalls {
		t.Fatalf("order-svc must have 0 additional LLM calls on Stream-only Rev2b, got %d -> %d",
			orderBefore.ModelCalls, orderAfter2b.ModelCalls)
	}
	if billingAfter2b.State != orchestrator.NodeVerified || billingAfter2b.ModelCalls <= billingAfter2a.ModelCalls {
		t.Fatalf("expected billing-svc to complete incremental LLM repair on Rev2b, got state=%s calls=%d->%d",
			billingAfter2b.State, billingAfter2a.ModelCalls, billingAfter2b.ModelCalls)
	}
	if violations := orch.VerifyInvariantI1(); len(violations) != 0 {
		t.Fatalf("I1 violations after Rev2b: %v", violations)
	}

	// 3. Main branch invalidation + in-flight running node snapshot pinning check!
	if err := orch.InvalidateForMainAdvance(multirepo.RepoOrder, "new-main-sha-999"); err != nil {
		t.Fatal(err)
	}
	nInv, _ := orch.NodeSnapshot(multirepo.RepoOrder)
	if nInv.State != orchestrator.NodeReverifyRequired {
		t.Fatalf("expected InvalidateForMainAdvance to transition order-svc to reverify_required, got %s", nInv.State)
	}

	// Claim order-svc (pinning sdk rev2b), then advance sdk WHILE order-svc is running!
	claimed, err := orch.ClaimNextNode("worker-pin-test")
	if err != nil || claimed.RepoID != multirepo.RepoOrder {
		t.Fatalf("expected to claim order-svc, got %+v err=%v", claimed, err)
	}
	if _, err := orch.ApplyUpstreamRevision(ctx, multirepo.RepoSDK, rev2aWS.Repos[multirepo.RepoSDK], "sdk-rev2c-inflight"); err != nil {
		t.Fatalf("ApplyUpstreamRevision while running: %v", err)
	}
	// Commit order-svc verified against its pinned rev2b -> MUST transition to reverify_required (NOT verified)!
	committedState, err := orch.CommitNodeVerified(claimed.RepoID, claimed.Epoch, nil, claimed.PinnedUpstreams, orchestrator.NodeVerified, quality.ReadyForReview)
	if err != nil {
		t.Fatalf("CommitNodeVerified: %v", err)
	}
	if committedState != orchestrator.NodeReverifyRequired {
		t.Fatalf("expected in-flight upstream advance to force NodeReverifyRequired on commit, got %s", committedState)
	}

	// Stale zombie worker attempting to commit with old epoch MUST fail with ErrStaleEpoch!
	if _, err := orch.CommitNodeVerified(claimed.RepoID, claimed.Epoch, nil, claimed.PinnedUpstreams, orchestrator.NodeVerified, quality.ReadyForReview); !errors.Is(err, orchestrator.ErrStaleEpoch) {
		t.Fatalf("expected ErrStaleEpoch on zombie commit, got %v", err)
	}
}

func TestM3_ExternalRejectsBrokenCommitAndUpstreamGapBlocksNode(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	casStore, err := cas.NewLocalFSStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}

	gapArgs, _ := json.Marshal(repotools.UpstreamGap{
		UpstreamRepo: multirepo.RepoIDL,
		Reason:       "TenantContext missing Region field required by SDK",
		SuggestedAPI: "Add Region string field to types.TenantContext",
	})
	gapModel := &scriptedModel{
		steps: []agent.Reply{
			{
				Finish:    agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{{ID: "gap-1", Name: repotools.ToolReportUpstreamGap, Arguments: string(gapArgs)}},
			},
			{Content: "Paused after reporting upstream gap.", Finish: agent.FinishStop},
		},
	}

	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID: "cs-gap-test",
		Repos: []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
			{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		},
		CAS:                       casStore,
		WorkRoot:                  filepath.Join(t.TempDir(), "work"),
		Backend:                   execution.Local{},
		AcceptanceReadOnlyGoCache: sharedTestGoCache,
		ModelFactory: func(string, int64) (agent.Model, error) {
			return gapModel, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Broken external commit must be REJECTED by IngestExternalSnapshot!
	brokenIDL := t.TempDir()
	if err := os.WriteFile(filepath.Join(brokenIDL, "go.mod"), []byte("module github.com/acme/platform-idl\n\ngo 1.25.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(brokenIDL, "types"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(brokenIDL, "types", "context.go"), []byte("package types\nfunc Broken( { }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := orch.IngestExternalSnapshot(ctx, multirepo.RepoIDL, brokenIDL, "broken-sha"); !errors.Is(err, orchestrator.ErrExternalRejected) {
		t.Fatalf("expected ErrExternalRejected for broken external commit, got %v", err)
	}
	if n, _ := orch.NodeSnapshot(multirepo.RepoIDL); n.State != orchestrator.NodePending {
		t.Fatalf("broken external commit must remain pending, got %s", n.State)
	}

	// 2. Valid external commit succeeds -> SDK Agent reports upstream gap -> transitions to NodeBlocked!
	if _, err := orch.IngestExternalSnapshot(ctx, multirepo.RepoIDL, ws.Repos[multirepo.RepoIDL], "good-sha"); err != nil {
		t.Fatalf("IngestExternalSnapshot(good): %v", err)
	}
	if err := orch.RunToCompletion(ctx); err != nil {
		t.Fatalf("RunToCompletion(gap): %v", err)
	}
	sdkNode, _ := orch.NodeSnapshot(multirepo.RepoSDK)
	if sdkNode.State != orchestrator.NodeBlocked || sdkNode.UpstreamGap == nil || sdkNode.UpstreamGap.UpstreamRepo != multirepo.RepoIDL {
		t.Fatalf("expected platform-sdk to be NodeBlocked with UpstreamGap, got state=%s gap=%+v", sdkNode.State, sdkNode.UpstreamGap)
	}
}

func buildSDKV2Model(t *testing.T, baseSDKDir string) *scriptedModel {
	t.Helper()
	revSDKDir, err := multirepo.RevisionRepoDir(multirepo.RevTenantUpgrade, multirepo.RepoSDK)
	if err != nil {
		t.Fatal(err)
	}
	oldClient, _ := os.ReadFile(filepath.Join(baseSDKDir, "client", "client.go"))
	newClient, _ := os.ReadFile(filepath.Join(revSDKDir, "client", "client.go"))
	oldTest, _ := os.ReadFile(filepath.Join(baseSDKDir, "client", "client_test.go"))
	newTest, _ := os.ReadFile(filepath.Join(revSDKDir, "client", "client_test.go"))

	return &scriptedModel{
		steps: []agent.Reply{
			{
				Finish: agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{
					replaceCall("sdk-1", "client/client.go", string(oldClient), string(newClient)),
					replaceCall("sdk-2", "client/client_test.go", string(oldTest), string(newTest)),
				},
			},
			{
				Finish:    agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{goCheckCall("sdk-3", "test")},
			},
			{Content: "Migrated platform-sdk to TenantContext.", Finish: agent.FinishStop},
		},
	}
}

func buildBillingV2Model() *scriptedModel {
	return &scriptedModel{
		steps: []agent.Reply{
			{
				Finish: agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{
					replaceCall("b-1", "internal/billing/service.go",
						`return "", types.NewError(types.CodeInvalidArgument, "invoice_id and positive amount_cent are required")`,
						`return "", types.NewError(types.CodeInvalidArgument, "invoice_id and positive amount_cent are required", false)`),
					replaceCall("b-2", "internal/billing/service.go",
						"rctx := types.RequestContext{\n\t\tTraceID: in.TraceID,\n\t\tCaller:  \"billing-svc\",\n\t}\n\tresp, err := s.ledger.Call",
						"rctx := types.TenantContext{\n\t\tTenantID: in.TenantID,\n\t\tTraceID:  in.TraceID,\n\t\tCaller:   \"billing-svc\",\n\t}\n\tresp, err := s.ledger.Call"),
					replaceCall("b-3", "internal/billing/service.go",
						`return 0, 0, types.NewError(types.CodeInvalidArgument, "batch_id is required")`,
						`return 0, 0, types.NewError(types.CodeInvalidArgument, "batch_id is required", false)`),
					replaceCall("b-4", "internal/billing/service.go",
						"rctx := types.RequestContext{\n\t\tTraceID: in.TraceID,\n\t\tCaller:  \"billing-svc\",\n\t}\n\tvar total int64",
						"rctx := types.TenantContext{\n\t\tTenantID: in.TenantID,\n\t\tTraceID:  in.TraceID,\n\t\tCaller:   \"billing-svc\",\n\t}\n\tvar total int64"),
					replaceCall("b-5", "internal/billing/service_test.go",
						"lastCallCtx   types.RequestContext\n\tlastStreamCtx types.RequestContext",
						"lastCallCtx   types.TenantContext\n\tlastStreamCtx types.TenantContext"),
					replaceCall("b-6", "internal/billing/service_test.go",
						"DoCall(_ context.Context, rctx types.RequestContext,",
						"DoCall(_ context.Context, rctx types.TenantContext,"),
					replaceCall("b-7", "internal/billing/service_test.go",
						"DoStream(_ context.Context, rctx types.RequestContext,",
						"DoStream(_ context.Context, rctx types.TenantContext,"),
					replaceCall("b-8", "internal/billing/httpapi_test.go",
						`req.Header.Set("X-Trace-ID", "trace-http-1")`,
						"req.Header.Set(\"X-Tenant-ID\", \"tenant-http-1\")\n\treq.Header.Set(\"X-Trace-ID\", \"trace-http-1\")"),
					replaceCall("b-9", "cmd/billing-svc/main.go",
						"DoCall(_ context.Context, _ types.RequestContext,",
						"DoCall(_ context.Context, _ types.TenantContext,"),
					replaceCall("b-10", "cmd/billing-svc/main.go",
						"DoStream(_ context.Context, _ types.RequestContext,",
						"DoStream(_ context.Context, _ types.TenantContext,"),
				},
			},
			{Content: "Migrated billing-svc to TenantContext.", Finish: agent.FinishStop},
		},
	}
}

func buildOrderV2ModelWithRound1Bug() *scriptedModel {
	return &scriptedModel{
		steps: []agent.Reply{
			// Round 1: compiles & passes repo tests, but hardcodes wrong TenantID -> caught by hidden frozen test!
			{
				Finish: agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{
					replaceCall("o-1", "internal/order/service.go",
						`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required")`,
						`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required", false)`),
					replaceCall("o-2", "internal/order/service.go",
						"rctx := types.RequestContext{\n\t\tTraceID: in.TraceID,\n\t\tCaller:  \"order-svc\",\n\t}",
						"rctx := types.TenantContext{\n\t\tTenantID: \"wrong-tenant\",\n\t\tTraceID:  in.TraceID,\n\t\tCaller:   \"order-svc\",\n\t}"),
					replaceCall("o-3", "internal/order/service.go",
						"if in.TraceID != \"\" {\n\t\treq.Header.Set(\"X-Trace-ID\", in.TraceID)\n\t}",
						"if in.TenantID != \"\" {\n\t\treq.Header.Set(\"X-Tenant-ID\", in.TenantID)\n\t}\n\tif in.TraceID != \"\" {\n\t\treq.Header.Set(\"X-Trace-ID\", in.TraceID)\n\t}"),
					replaceCall("o-4", "internal/order/service_test.go", "lastCtx types.RequestContext", "lastCtx types.TenantContext"),
					replaceCall("o-5", "internal/order/service_test.go", "DoCall(_ context.Context, rctx types.RequestContext,", "DoCall(_ context.Context, rctx types.TenantContext,"),
					replaceCall("o-6", "internal/order/service_test.go", "DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"),
					replaceCall("o-7", "cmd/order-svc/main.go", "DoCall(_ context.Context, _ types.RequestContext,", "DoCall(_ context.Context, _ types.TenantContext,"),
					replaceCall("o-8", "cmd/order-svc/main.go", "DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"),
				},
			},
			{Content: "Round 1 migration complete.", Finish: agent.FinishStop},
			// Round 2 (triggered by independent verifier frozen_tests feedback!): fixes TenantID!
			{
				Finish: agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{
					replaceCall("o-9", "internal/order/service.go", `TenantID: "wrong-tenant",`, `TenantID: in.TenantID,`),
				},
			},
			{Content: "Fixed TenantID propagation per verifier feedback.", Finish: agent.FinishStop},
		},
	}
}

func buildOrderV2ModelClean() *scriptedModel {
	return &scriptedModel{
		steps: []agent.Reply{
			{
				Finish: agent.FinishToolCalls,
				ToolCalls: []agent.ToolCall{
					replaceCall("oc-1", "internal/order/service.go",
						`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required")`,
						`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required", false)`),
					replaceCall("oc-2", "internal/order/service.go",
						"rctx := types.RequestContext{\n\t\tTraceID: in.TraceID,\n\t\tCaller:  \"order-svc\",\n\t}",
						"rctx := types.TenantContext{\n\t\tTenantID: in.TenantID,\n\t\tTraceID:  in.TraceID,\n\t\tCaller:   \"order-svc\",\n\t}"),
					replaceCall("oc-3", "internal/order/service.go",
						"if in.TraceID != \"\" {\n\t\treq.Header.Set(\"X-Trace-ID\", in.TraceID)\n\t}",
						"if in.TenantID != \"\" {\n\t\treq.Header.Set(\"X-Tenant-ID\", in.TenantID)\n\t}\n\tif in.TraceID != \"\" {\n\t\treq.Header.Set(\"X-Trace-ID\", in.TraceID)\n\t}"),
					replaceCall("oc-4", "internal/order/service_test.go", "lastCtx types.RequestContext", "lastCtx types.TenantContext"),
					replaceCall("oc-5", "internal/order/service_test.go", "DoCall(_ context.Context, rctx types.RequestContext,", "DoCall(_ context.Context, rctx types.TenantContext,"),
					replaceCall("oc-6", "internal/order/service_test.go", "DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"),
					replaceCall("oc-7", "cmd/order-svc/main.go", "DoCall(_ context.Context, _ types.RequestContext,", "DoCall(_ context.Context, _ types.TenantContext,"),
					replaceCall("oc-8", "cmd/order-svc/main.go", "DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"),
				},
			},
			{Content: "Cleanly migrated order-svc to TenantContext.", Finish: agent.FinishStop},
		},
	}
}
