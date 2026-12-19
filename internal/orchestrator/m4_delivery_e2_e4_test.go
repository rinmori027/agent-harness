package orchestrator_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/internal/orchestrator"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/verifier"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func openMySQLForM4(t *testing.T) *store.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := store.Open(ctx, store.DefaultConfig("agent_harness_dist"))
	if err != nil {
		t.Skipf("local MySQL 8.4 unavailable (%v); skipping MySQL-backed M4 delivery test", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.ResetSchema(ctx); err != nil {
		t.Fatalf("ResetSchema: %v", err)
	}
	return s
}

func TestM4_E4_ZombiePushBlockedByDeliveryProxyAndIdempotentPR(t *testing.T) {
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
	bareRemote := filepath.Join(t.TempDir(), "order-svc.git")
	baseSHA, err := orchestrator.InitBareRemoteFromRepo(ctx, ws.Repos[multirepo.RepoOrder], bareRemote)
	if err != nil {
		t.Fatalf("InitBareRemoteFromRepo: %v", err)
	}

	// Inject PRFaultDropAfterProcess on attempt 1 so DeliveryProxy MUST survive
	// TCP drop after server-side PR creation without creating a duplicate PR!
	prSrv := verify.NewMockPRServer(verify.MockPRConfig{
		FaultRule: func(attempt int64, _ verify.PRCreateRequest) verify.MockPRFaultDecision {
			if attempt == 1 {
				return verify.MockPRFaultDecision{Fault: verify.PRFaultDropAfterProcess}
			}
			return verify.MockPRFaultDecision{}
		},
	})
	defer prSrv.Close()

	csID := "cs-e4-zombie"
	if err := st.CreateChangeSet(ctx, store.ChangeSetRow{
		ID:                csID,
		SpecSHA256:        strings.Repeat("a", 64),
		Title:             "E4 zombie push fencing",
		BudgetLimitMicros: 10_000,
	}); err != nil {
		t.Fatal(err)
	}
	// Active owner in MySQL is already Worker 2 at epoch=2 (Worker 1 was epoch=1).
	if err := st.UpsertRepoNode(ctx, store.RepoNodeRow{
		ChangeSetID:      csID,
		RepoID:           multirepo.RepoOrder,
		ModulePath:       "github.com/acme/order-svc",
		Mode:             "agent_managed",
		State:            "verified",
		Epoch:            2,
		LeaseOwner:       "worker-2",
		BaseCommit:       baseSHA,
		ActiveArtifactID: "art-epoch-2",
	}); err != nil {
		t.Fatal(err)
	}

	snapSHA, err := casStore.PutWorkspace(ctx, ws.Repos[multirepo.RepoOrder])
	if err != nil {
		t.Fatal(err)
	}

	proxy, err := orchestrator.NewDeliveryProxy(orchestrator.DeliveryProxyConfig{
		Store:    st,
		CAS:      casStore,
		PRClient: &verify.MockPRClient{BaseURL: prSrv.URL()},
		Remotes:  map[string]string{multirepo.RepoOrder: bareRemote},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. BEFORE Worker 2 has pushed anything, Zombie Worker 1 (epoch=1) attempts to push!
	//    Naive git push --force-with-lease would have SUCCEEDED here and blocked Worker 2!
	//    DeliveryProxy MUST reject Zombie Worker 1 with ErrOwnershipLost and 0 external side effects!
	_, err = proxy.PushAndSyncPR(ctx, orchestrator.DeliveryRequest{
		ChangeSetID: csID,
		RepoID:      multirepo.RepoOrder,
		Epoch:       1,
		ArtifactID:  "art-zombie-1",
		SnapshotSHA: snapSHA,
		BaseCommit:  baseSHA,
	})
	if !errors.Is(err, store.ErrOwnershipLost) {
		t.Fatalf("expected ErrOwnershipLost for zombie Worker 1 push, got %v", err)
	}
	branchesAfterZombie, err := orchestrator.ListBareRemoteBranches(ctx, bareRemote)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range branchesAfterZombie {
		if strings.HasPrefix(b, "harness/") {
			t.Fatalf("zombie Worker 1 leaked remote branch %q!", b)
		}
	}
	if len(prSrv.PRs()) != 0 {
		t.Fatalf("zombie Worker 1 created %d PRs, want 0", len(prSrv.PRs()))
	}

	// 2. Now legitimate Worker 2 (epoch=2) pushes through DeliveryProxy, surviving
	//    PRFaultDropAfterProcess on attempt 1 with ZERO duplicate PRs!
	res, err := proxy.PushAndSyncPR(ctx, orchestrator.DeliveryRequest{
		ChangeSetID:  csID,
		RepoID:       multirepo.RepoOrder,
		Epoch:        2,
		ArtifactID:   "art-epoch-2",
		SnapshotSHA:  snapSHA,
		BaseCommit:   baseSHA,
		TargetStatus: "drafted",
	})
	if err != nil {
		t.Fatalf("Worker 2 PushAndSyncPR failed: %v", err)
	}
	if res.PRID == "" || res.PushedEpoch != 2 || res.Status != "drafted" {
		t.Fatalf("unexpected DeliveryResult: %+v", res)
	}
	if len(prSrv.PRs()) != 1 {
		t.Fatalf("I4 VIOLATION: expected exactly 1 PR after drop-after-process retry, got %d", len(prSrv.PRs()))
	}
	commitMsg, err := orchestrator.LatestCommitMessageOnBranch(ctx, bareRemote, res.Branch)
	if err != nil || !strings.Contains(commitMsg, "[epoch=2 ") {
		t.Fatalf("expected remote branch HEAD authored by epoch=2, got msg=%q err=%v", commitMsg, err)
	}

	// 3. Stale base_commit after main advances MUST also be rejected!
	if err := st.UpsertRepoNode(ctx, store.RepoNodeRow{
		ChangeSetID:      csID,
		RepoID:           multirepo.RepoOrder,
		ModulePath:       "github.com/acme/order-svc",
		Mode:             "agent_managed",
		State:            "reverify_required",
		Epoch:            2,
		BaseCommit:       "new-main-commit-sha",
		ActiveArtifactID: "art-epoch-2",
	}); err != nil {
		t.Fatal(err)
	}
	_, err = proxy.PushAndSyncPR(ctx, orchestrator.DeliveryRequest{
		ChangeSetID: csID,
		RepoID:      multirepo.RepoOrder,
		Epoch:       2,
		ArtifactID:  "art-epoch-2",
		SnapshotSHA: snapSHA,
		BaseCommit:  baseSHA, // outdated base commit!
	})
	if !errors.Is(err, store.ErrBaseCommitMismatch) {
		t.Fatalf("expected ErrBaseCommitMismatch after main advanced, got %v", err)
	}

	t.Logf("M4 E4 Zombie Fencing PASS: zombie_epoch=1 blocked (0 pushes, 0 PRs) | epoch=2 pushed branch=%s pr=%s (total_prs=%d)",
		res.Branch, res.PRID, len(prSrv.PRs()))
}

func TestM4_E4_TwoPhasePublish_GoWorkOff_MainAdvanceInvalidation_AndCancelCleanup(t *testing.T) {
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
	remotes := make(map[string]string, len(multirepo.AllRepos))
	baseSHAs := make(map[string]string, len(multirepo.AllRepos))
	remoteRoot := t.TempDir()
	for _, id := range multirepo.AllRepos {
		rem := filepath.Join(remoteRoot, id+".git")
		sha, err := orchestrator.InitBareRemoteFromRepo(ctx, ws.Repos[id], rem)
		if err != nil {
			t.Fatal(err)
		}
		remotes[id] = rem
		baseSHAs[id] = sha
	}

	prSrv := verify.NewMockPRServer(verify.MockPRConfig{})
	defer prSrv.Close()

	csID := "cs-m4-publish"
	if err := st.CreateChangeSet(ctx, store.ChangeSetRow{
		ID:                csID,
		SpecSHA256:        strings.Repeat("b", 64),
		Title:             "Two-phase publish with GOWORK=off release verification",
		BudgetLimitMicros: 50_000,
	}); err != nil {
		t.Fatal(err)
	}

	proxy, err := orchestrator.NewDeliveryProxy(orchestrator.DeliveryProxyConfig{
		Store:    st,
		CAS:      casStore,
		PRClient: &verify.MockPRClient{BaseURL: prSrv.URL()},
		Remotes:  remotes,
	})
	if err != nil {
		t.Fatal(err)
	}

	sdkModel := buildSDKV2Model(t, ws.Repos[multirepo.RepoSDK])
	billingModel := buildBillingV2Model()
	orderModel := buildOrderV2ModelClean()

	orch, err := orchestrator.New(ctx, orchestrator.Config{
		ChangeSetID: csID,
		Title:       "M4 two-phase release flow",
		Repos: []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
			{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
			{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		},
		ServiceEdges:              serviceEdges,
		CAS:                       casStore,
		WorkRoot:                  filepath.Join(t.TempDir(), "work"),
		Backend:                   execution.Local{},
		AcceptanceReadOnlyGoCache: sharedTestGoCache,
		MaxConcurrency:            2,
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
		t.Fatal(err)
	}

	// Phase 1: Ingest v2 IDL & run 4-repo Draft migration (GOWORK overlay).
	v2IDLWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2IDLWS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if _, err := orch.IngestExternalSnapshot(ctx, multirepo.RepoIDL, v2IDLWS.Repos[multirepo.RepoIDL], baseSHAs[multirepo.RepoIDL]); err != nil {
		t.Fatal(err)
	}
	if err := orch.RunToCompletion(ctx); err != nil {
		t.Fatal(err)
	}

	// Sync node epochs into MySQL and push Draft PRs via DeliveryProxy.
	for _, id := range multirepo.AllRepos {
		n, _ := orch.NodeSnapshot(id)
		art, _ := orch.Artifact(n.ActiveArtifactID)
		if err := st.UpsertRepoNode(ctx, store.RepoNodeRow{
			ChangeSetID:      csID,
			RepoID:           id,
			ModulePath:       n.ModulePath,
			Mode:             string(n.Mode),
			State:            string(n.State),
			Epoch:            n.Epoch,
			BaseCommit:       n.BaseCommit,
			ActiveArtifactID: n.ActiveArtifactID,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := proxy.PushAndSyncPR(ctx, orchestrator.DeliveryRequest{
			ChangeSetID:  csID,
			RepoID:       id,
			Epoch:        n.Epoch,
			ArtifactID:   art.ID,
			SnapshotSHA:  art.TreeSnapshotSHA,
			BaseCommit:   n.BaseCommit,
			TargetStatus: "drafted",
		}); err != nil {
			t.Fatalf("draft push %s: %v", id, err)
		}
	}

	// Phase 2: Two-Phase Publish -> publish idl@v0.2.0 & sdk@v0.2.0, bump go.mod/go.sum,
	// verify EVERY repo strictly with GOWORK=off + GOPROXY=off, AND verify cross-service
	// order-svc -> billing-svc built strictly with GOWORK=off!
	pubReport, err := orch.PublishChangeSet(ctx, orchestrator.PublishConfig{
		ReleaseVersions: map[string]string{
			multirepo.RepoIDL: "v0.2.0",
			multirepo.RepoSDK: "v0.2.0",
		},
		GoModCacheDir:      t.TempDir(),
		DeliveryProxy:      proxy,
		VerifyCrossService: true,
	})
	if err != nil {
		t.Fatalf("PublishChangeSet: %v", err)
	}
	if orch.Status() != orchestrator.ChangeSetReadyToMerge {
		t.Fatalf("expected ChangeSetReadyToMerge, got %s", orch.Status())
	}
	if pubReport.CrossService == nil || !pubReport.CrossService.Passed {
		t.Fatalf("expected GOWORK=off cross-service integration pass, got %+v", pubReport.CrossService)
	}
	if violations := orch.VerifyInvariantI1(); len(violations) != 0 {
		t.Fatalf("I1 violations after release publish: %v", violations)
	}
	// Verify every repo has exactly 1 PR and status='ready' in MySQL delivery_intents (I4).
	if len(prSrv.PRs()) != len(multirepo.AllRepos) {
		t.Fatalf("I4 VIOLATION: expected %d PRs (1 per repo), got %d", len(multirepo.AllRepos), len(prSrv.PRs()))
	}
	intents, err := st.ListDeliveryIntents(ctx, csID)
	if err != nil || len(intents) != len(multirepo.AllRepos) {
		t.Fatalf("expected %d delivery intents, got %d err=%v", len(multirepo.AllRepos), len(intents), err)
	}
	for _, it := range intents {
		if it.Status != "ready" {
			t.Fatalf("expected intent %s status=ready, got %s", it.RepoID, it.Status)
		}
	}

	// Phase 3: Main branch advancement invalidates ready_to_merge immediately!
	if err := orch.InvalidateForMainAdvance(multirepo.RepoOrder, "main-sha-advanced-99"); err != nil {
		t.Fatal(err)
	}
	if orch.Status() == orchestrator.ChangeSetReadyToMerge {
		t.Fatal("ChangeSet must NOT stay ready_to_merge after main branch advanced")
	}
	if _, err := orch.PublishChangeSet(ctx, orchestrator.PublishConfig{GoModCacheDir: t.TempDir()}); !errors.Is(err, orchestrator.ErrNotEligibleForPublish) {
		t.Fatalf("expected ErrNotEligibleForPublish after invalidation, got %v", err)
	}

	// Phase 4: Cancel & Cleanup closes all intents, deletes all pushed harness/* branches, and GCs CAS!
	gcStats, err := proxy.CancelAndCleanup(ctx, csID, nil, nil)
	if err != nil {
		t.Fatalf("CancelAndCleanup: %v", err)
	}
	for _, id := range multirepo.AllRepos {
		branches, err := orchestrator.ListBareRemoteBranches(ctx, remotes[id])
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range branches {
			if strings.HasPrefix(b, "harness/") {
				t.Fatalf("CancelAndCleanup failed to delete branch %q on %s", b, id)
			}
		}
	}
	closedIntents, err := st.ListDeliveryIntents(ctx, csID)
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range closedIntents {
		if it.Status != "closed" {
			t.Fatalf("expected closed intent for %s, got %s", it.RepoID, it.Status)
		}
	}
	if gcStats.DeletedSnapshots == 0 {
		t.Fatalf("expected CAS GC to reclaim canceled snapshots, got %+v", gcStats)
	}

	t.Logf("M4 E4 Two-Phase Release + Cleanup PASS: all 4 repos GOWORK=off verified | cross-service receipt=%s | canceled & deleted %d snapshots",
		pubReport.CrossService.BillingReceipt, gcStats.DeletedSnapshots)
}

func TestM4_E2_ThreeWayUpstreamRevisionControlExperiment(t *testing.T) {
	ctx := context.Background()

	// Build a clean baseline 4-repo workspace and verify all 4 revision cases
	// across the 3 experimental arms required by SPEC Section 7.2:
	//   Arm 1: Full rerun from scratch (always invokes LLM on every downstream)
	//   Arm 2: Control — No symbol analysis, always re-run verification first
	//   Arm 3: Full runtime — Re-run verification first + symbol analysis
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	specs := []graph.RepoSpec{
		{ID: multirepo.RepoIDL, Dir: baseWS.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
		{ID: multirepo.RepoSDK, Dir: baseWS.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoBilling, Dir: baseWS.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoOrder, Dir: baseWS.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
	}
	dag, err := graph.BuildDAG(specs)
	if err != nil {
		t.Fatal(err)
	}
	orderRefs, err := graph.AnalyzeReferences(ctx, dag, multirepo.RepoOrder, true)
	if err != nil {
		t.Fatal(err)
	}
	billingRefs, err := graph.AnalyzeReferences(ctx, dag, multirepo.RepoBilling, true)
	if err != nil {
		t.Fatal(err)
	}
	refsByRepo := map[string]*graph.RepoReferences{
		multirepo.RepoOrder:   orderRefs,
		multirepo.RepoBilling: billingRefs,
	}
	idlBefore, err := graph.ExtractModuleAPI(ctx, specs[0], specs)
	if err != nil {
		t.Fatal(err)
	}
	sdkBefore, err := graph.ExtractModuleAPI(ctx, specs[1], specs)
	if err != nil {
		t.Fatal(err)
	}

	type revCase struct {
		name              string
		upstreamRepo      string
		mutate            func(ws *multirepo.Workspace)
		hasSemanticRisk   bool // true for variadic param & const value change
	}
	cases := []revCase{
		{
			name:         "Rev2a_internal_only",
			upstreamRepo: multirepo.RepoSDK,
			mutate: func(ws *multirepo.Workspace) {
				p := filepath.Join(ws.Repos[multirepo.RepoSDK], "client", "client.go")
				raw, _ := os.ReadFile(p)
				_ = os.WriteFile(p, append(raw, []byte("\n// internal comment change\n")...), 0o644)
			},
		},
		{
			name:         "Rev2b_stream_sig_only",
			upstreamRepo: multirepo.RepoSDK,
			mutate: func(ws *multirepo.Workspace) {
				p := filepath.Join(ws.Repos[multirepo.RepoSDK], "client", "client.go")
				raw, _ := os.ReadFile(p)
				updated := strings.Replace(string(raw),
					"func (c *Client) Stream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error {",
					"type StreamOptions struct{ MaxItems int }\n\nfunc (c *Client) Stream(ctx context.Context, rctx types.RequestContext, req CallRequest, opts StreamOptions, onItem StreamHandler) error {",
					1,
				)
				_ = os.WriteFile(p, []byte(updated), 0o644)
			},
		},
		{
			name:            "Rev2c_variadic_CallOption",
			upstreamRepo:    multirepo.RepoSDK,
			hasSemanticRisk: true,
			mutate: func(ws *multirepo.Workspace) {
				p := filepath.Join(ws.Repos[multirepo.RepoSDK], "client", "client.go")
				raw, _ := os.ReadFile(p)
				updated := strings.Replace(string(raw),
					"func (c *Client) Call(ctx context.Context, rctx types.RequestContext, req CallRequest) (CallResponse, error) {",
					"type CallOption func()\n\nfunc (c *Client) Call(ctx context.Context, rctx types.RequestContext, req CallRequest, opts ...CallOption) (CallResponse, error) {",
					1,
				)
				_ = os.WriteFile(p, []byte(updated), 0o644)
			},
		},
		{
			name:            "Rev2d_const_value_change",
			upstreamRepo:    multirepo.RepoIDL,
			hasSemanticRisk: true,
			mutate: func(ws *multirepo.Workspace) {
				p := filepath.Join(ws.Repos[multirepo.RepoIDL], "types", "context.go")
				raw, _ := os.ReadFile(p)
				updated := strings.Replace(string(raw),
					`CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"`,
					`CodeInvalidArgument ErrorCode = "BAD_ARGUMENT"`,
					1,
				)
				_ = os.WriteFile(p, []byte(updated), 0o644)
			},
		},
	}

	var (
		arm1LLM, arm2LLM, arm3LLM int
		arm2RisksCaught           int
		arm3RisksCaught           int
		totalSemanticRisks        int
		arm3CallSitesProvided     int
	)

	for _, tc := range cases {
		mutWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		tc.mutate(mutWS)

		mutSpecs := []graph.RepoSpec{
			{ID: multirepo.RepoIDL, Dir: mutWS.Repos[multirepo.RepoIDL]},
			{ID: multirepo.RepoSDK, Dir: mutWS.Repos[multirepo.RepoSDK]},
		}
		var diff graph.APIDiff
		if tc.upstreamRepo == multirepo.RepoSDK {
			sdkAfter, err := graph.ExtractModuleAPI(ctx, mutSpecs[1], mutSpecs)
			if err != nil {
				t.Fatalf("%s ExtractModuleAPI(sdk): %v", tc.name, err)
			}
			diff = graph.DiffModuleAPI(sdkBefore, sdkAfter)
		} else {
			idlAfter, err := graph.ExtractModuleAPI(ctx, mutSpecs[0], mutSpecs)
			if err != nil {
				t.Fatalf("%s ExtractModuleAPI(idl): %v", tc.name, err)
			}
			diff = graph.DiffModuleAPI(idlBefore, idlAfter)
		}
		impact := graph.ComputeImpact(dag, tc.upstreamRepo, diff, refsByRepo)
		impByRepo := make(map[string]graph.DownstreamImpact)
		for _, d := range impact.Downstreams {
			impByRepo[d.RepoID] = d
		}

		for _, downID := range []string{multirepo.RepoOrder, multirepo.RepoBilling} {
			// Re-run real independent verification against the mutated upstream!
			rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
				Backend:                   execution.Local{},
				TargetRepoID:              downID,
				BaselineDir:               baseWS.Repos[downID],
				CandidateDir:              baseWS.Repos[downID],
				UpstreamDirs:              map[string]string{multirepo.RepoIDL: mutWS.Repos[multirepo.RepoIDL], multirepo.RepoSDK: mutWS.Repos[multirepo.RepoSDK]},
				SkipBaselineCapture:       true,
				PersistentGoCacheDir:      sharedTestGoCache,
				PersistentGoCacheReadOnly: sharedTestGoCache != "",
			})
			if err != nil {
				t.Fatal(err)
			}
			reverifyPassed := rep.Decision.Verdict == quality.ReadyForReview

			// Arm 1: Always reruns LLM on every downstream.
			arm1LLM++

			// Arm 2: Re-run-first control (no symbol analysis).
			if !reverifyPassed {
				arm2LLM++
			}
			// Arm 2 has no symbol analysis -> cannot detect semantic risk on passing runs (0).

			// Arm 3: Re-run-first + symbol analysis.
			imp := impByRepo[downID]
			dec := graph.EvaluateReverifyOutcome(imp, reverifyPassed)
			if dec == graph.DecisionStaleRepair {
				arm3LLM++
				arm3CallSitesProvided += len(imp.CallSites)
			}
			if tc.hasSemanticRisk && reverifyPassed && imp.Risk == graph.RiskSymbolOverlap {
				totalSemanticRisks++
				if dec == graph.DecisionNeedsAttention {
					arm3RisksCaught++
				}
			}
			t.Logf("E2 [%s | %s]: reverify_pass=%v arm3_decision=%s impacted=%d call_sites=%d",
				tc.name, downID, reverifyPassed, dec, len(imp.ImpactedSymbols), len(imp.CallSites))
		}
	}

	// Assert honest findings:
	// 1. Arm 2 and Arm 3 achieve identical LLM savings (1/8 vs Arm 1's 8/8 -> 87.5% savings from re-run-first!).
	if arm1LLM != 8 || arm2LLM != 1 || arm3LLM != 1 {
		t.Fatalf("unexpected E2 LLM counts: arm1=%d arm2=%d arm3=%d (want 8, 1, 1)", arm1LLM, arm2LLM, arm3LLM)
	}
	// 2. Arm 3 uniquely catches 100% of untested semantic risks (variadic + const value) and provides call sites!
	if totalSemanticRisks == 0 || arm3RisksCaught != totalSemanticRisks || arm2RisksCaught != 0 {
		t.Fatalf("unexpected semantic risk recall: arm2=%d/%d arm3=%d/%d", arm2RisksCaught, totalSemanticRisks, arm3RisksCaught, totalSemanticRisks)
	}
	if arm3CallSitesProvided == 0 {
		t.Fatal("expected Arm 3 to supply exact CallSites for failing Rev2b billing-svc repair")
	}

	t.Logf("M4 E2 3-WAY SUMMARY: Arm1(full_rerun)=%d LLM | Arm2(rerun_only_control)=%d LLM, risks=%d/%d | Arm3(rerun+symbols)=%d LLM, risks=%d/%d, repair_callsites=%d",
		arm1LLM, arm2LLM, arm2RisksCaught, totalSemanticRisks, arm3LLM, arm3RisksCaught, totalSemanticRisks, arm3CallSitesProvided)
}
