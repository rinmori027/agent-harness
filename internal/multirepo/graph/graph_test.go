package graph_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/multirepo/graph"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestBuildDAG_4RepoFixtureTopology(t *testing.T) {
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatalf("MaterializeBaseline: %v", err)
	}

	dag, err := graph.BuildDAG([]graph.RepoSpec{
		{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
	})
	if err != nil {
		t.Fatalf("BuildDAG: %v", err)
	}

	wantLayers := [][]string{
		{multirepo.RepoIDL},
		{multirepo.RepoSDK},
		{multirepo.RepoBilling, multirepo.RepoOrder},
	}
	if !reflect.DeepEqual(dag.Layers, wantLayers) {
		t.Fatalf("unexpected DAG layers:\n got: %v\nwant: %v", dag.Layers, wantLayers)
	}

	wantIDLDeps := []string{multirepo.RepoSDK, multirepo.RepoBilling, multirepo.RepoOrder}
	if got := dag.TransitiveDependents(multirepo.RepoIDL); !reflect.DeepEqual(got, wantIDLDeps) {
		t.Fatalf("unexpected transitive dependents of idl: got %v want %v", got, wantIDLDeps)
	}

	wantOrderUpstream := []string{multirepo.RepoIDL, multirepo.RepoSDK}
	if got := dag.TransitiveDeps(multirepo.RepoOrder); !reflect.DeepEqual(got, wantOrderUpstream) {
		t.Fatalf("unexpected transitive deps of order-svc: got %v want %v", got, wantOrderUpstream)
	}
}

func TestBuildDAG_DetectsCycle(t *testing.T) {
	root := t.TempDir()
	repoA := filepath.Join(root, "repo-a")
	repoB := filepath.Join(root, "repo-b")
	if err := os.MkdirAll(repoA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repoB, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "go.mod"), []byte("module example.com/a\n\ngo 1.25.0\n\nrequire example.com/b v0.1.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoB, "go.mod"), []byte("module example.com/b\n\ngo 1.25.0\n\nrequire example.com/a v0.1.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := graph.BuildDAG([]graph.RepoSpec{
		{ID: "a", Dir: repoA},
		{ID: "b", Dir: repoB},
	})
	if !errors.Is(err, graph.ErrCyclicDependency) {
		t.Fatalf("expected ErrCyclicDependency, got %v", err)
	}
}

func TestM1_ExportedAPIDiffAndCrossRepoImpact(t *testing.T) {
	ctx := context.Background()

	// 1. Materialize baseline 4-repo workspace and build DAG + downstream symbol references.
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatalf("MaterializeBaseline: %v", err)
	}
	baseSpecs := []graph.RepoSpec{
		{ID: multirepo.RepoIDL, Dir: baseWS.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
		{ID: multirepo.RepoSDK, Dir: baseWS.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoOrder, Dir: baseWS.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoBilling, Dir: baseWS.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
	}
	dag, err := graph.BuildDAG(baseSpecs)
	if err != nil {
		t.Fatalf("BuildDAG: %v", err)
	}

	orderRefs, err := graph.AnalyzeReferences(ctx, dag, multirepo.RepoOrder, true)
	if err != nil {
		t.Fatalf("AnalyzeReferences(order-svc): %v", err)
	}
	billingRefs, err := graph.AnalyzeReferences(ctx, dag, multirepo.RepoBilling, true)
	if err != nil {
		t.Fatalf("AnalyzeReferences(billing-svc): %v", err)
	}

	const (
		symCall      = "github.com/acme/platform-sdk/client.Client.Call"
		symStream    = "github.com/acme/platform-sdk/client.Client.Stream"
		symTransport = "github.com/acme/platform-sdk/client.Transport"
		symReqCtx    = "github.com/acme/platform-idl/types.RequestContext"
		symNewErr    = "github.com/acme/platform-idl/types.NewError"
	)

	// Verify differentiated usage between order-svc (Call only) and billing-svc (Call + Stream).
	if !orderRefs.UsedByRepo[multirepo.RepoSDK][symCall] {
		t.Fatalf("expected order-svc to reference %s, got %+v", symCall, orderRefs.UsedByRepo[multirepo.RepoSDK])
	}
	if orderRefs.UsedByRepo[multirepo.RepoSDK][symStream] {
		t.Fatalf("order-svc must NOT reference %s", symStream)
	}
	if !orderRefs.UsedByRepo[multirepo.RepoSDK][symTransport] {
		t.Fatalf("expected order-svc tests to implicitly reference %s", symTransport)
	}
	if !billingRefs.UsedByRepo[multirepo.RepoSDK][symCall] || !billingRefs.UsedByRepo[multirepo.RepoSDK][symStream] {
		t.Fatalf("expected billing-svc to reference both Call and Stream, got %+v", billingRefs.UsedByRepo[multirepo.RepoSDK])
	}
	if !orderRefs.UsedByRepo[multirepo.RepoIDL][symReqCtx] || !orderRefs.UsedByRepo[multirepo.RepoIDL][symNewErr] {
		t.Fatalf("expected order-svc to reference RequestContext and NewError, got %+v", orderRefs.UsedByRepo[multirepo.RepoIDL])
	}

	refsByRepo := map[string]*graph.RepoReferences{
		multirepo.RepoOrder:   orderRefs,
		multirepo.RepoBilling: billingRefs,
	}

	// 2. Extract baseline exported APIs for platform-idl and platform-sdk.
	idlV1API, err := graph.ExtractModuleAPI(ctx, baseSpecs[0], baseSpecs)
	if err != nil {
		t.Fatalf("ExtractModuleAPI(idl v1): %v", err)
	}
	sdkV1API, err := graph.ExtractModuleAPI(ctx, baseSpecs[1], baseSpecs)
	if err != nil {
		t.Fatalf("ExtractModuleAPI(sdk v1): %v", err)
	}

	// 3. Apply v2-tenant-upgrade to a fresh workspace and compute breaking API diffs.
	v2WS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatalf("MaterializeBaseline v2: %v", err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoSDK], multirepo.RevTenantUpgrade, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	v2Specs := []graph.RepoSpec{
		{ID: multirepo.RepoIDL, Dir: v2WS.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
		{ID: multirepo.RepoSDK, Dir: v2WS.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
	}

	idlV2API, err := graph.ExtractModuleAPI(ctx, v2Specs[0], v2Specs)
	if err != nil {
		t.Fatalf("ExtractModuleAPI(idl v2): %v", err)
	}
	sdkV2API, err := graph.ExtractModuleAPI(ctx, v2Specs[1], v2Specs)
	if err != nil {
		t.Fatalf("ExtractModuleAPI(sdk v2): %v", err)
	}

	idlDiff := graph.DiffModuleAPI(idlV1API, idlV2API)
	if !idlDiff.HasBreakingOrSignatureChanges() || !idlDiff.BreakingKeys()[symReqCtx] || !idlDiff.BreakingKeys()[symNewErr] {
		t.Fatalf("expected breaking diff on RequestContext & NewError, got:\n%s", idlDiff.FormatMigrationContract())
	}
	if idlV1API.SigSHA256 == idlV2API.SigSHA256 {
		t.Fatal("expected distinct SigSHA256 for v1 vs v2 platform-idl")
	}

	sdkV1ToV2 := graph.DiffModuleAPI(sdkV1API, sdkV2API)
	if !sdkV1ToV2.BreakingKeys()[symCall] || !sdkV1ToV2.BreakingKeys()[symStream] {
		t.Fatalf("expected breaking diff on Call & Stream, got:\n%s", sdkV1ToV2.FormatMigrationContract())
	}

	// Impact of v1->v2 sdk upgrade hits BOTH order-svc and billing-svc.
	impactV2 := graph.ComputeImpact(dag, multirepo.RepoSDK, sdkV1ToV2, refsByRepo)
	for _, d := range impactV2.Downstreams {
		if d.Risk != graph.RiskSymbolOverlap {
			t.Fatalf("expected %s to have symbol_overlap on v1->v2 SDK upgrade, got %s", d.RepoID, d.Risk)
		}
		if got := graph.EvaluateReverifyOutcome(d, false); got != graph.DecisionStaleRepair {
			t.Fatalf("expected failed reverify to produce stale_repair, got %s", got)
		}
		if len(d.CallSites) == 0 {
			t.Fatalf("expected concrete CallSites for %s", d.RepoID)
		}
	}

	// 4. Scenario Rev2a: internal-only edit in platform-sdk (0 exported signature changes).
	rev2aWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2aWS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2aWS.Repos[multirepo.RepoSDK], multirepo.RevInternalOnly, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	rev2aSpecs := []graph.RepoSpec{
		{ID: multirepo.RepoIDL, Dir: rev2aWS.Repos[multirepo.RepoIDL]},
		{ID: multirepo.RepoSDK, Dir: rev2aWS.Repos[multirepo.RepoSDK]},
	}
	sdkRev2aAPI, err := graph.ExtractModuleAPI(ctx, rev2aSpecs[1], rev2aSpecs)
	if err != nil {
		t.Fatalf("ExtractModuleAPI(sdk rev2a): %v", err)
	}
	if sdkRev2aAPI.SigSHA256 != sdkV2API.SigSHA256 {
		diff := graph.DiffModuleAPI(sdkV2API, sdkRev2aAPI)
		t.Fatalf("internal-only edit must preserve SigSHA256, got diff:\n%s", diff.FormatMigrationContract())
	}
	diffRev2a := graph.DiffModuleAPI(sdkV2API, sdkRev2aAPI)
	if diffRev2a.HasAnyChanges() {
		t.Fatalf("expected 0 API changes for internal-only edit, got %+v", diffRev2a)
	}
	impactRev2a := graph.ComputeImpact(dag, multirepo.RepoSDK, diffRev2a, refsByRepo)
	for _, d := range impactRev2a.Downstreams {
		if d.Risk != graph.RiskNone {
			t.Fatalf("expected %s to have no_symbol_overlap on internal edit, got %s", d.RepoID, d.Risk)
		}
		if got := graph.EvaluateReverifyOutcome(d, true); got != graph.DecisionUpdateBinding {
			t.Fatalf("expected passing reverify with no overlap to update_binding, got %s", got)
		}
	}

	// 5. Scenario Rev2b: Client.Stream-only signature change in platform-sdk.
	//    Expected: order-svc -> no_symbol_overlap (update_binding on pass);
	//              billing-svc -> symbol_overlap (stale_repair on fail with Stream call sites).
	rev2bWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2bWS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(rev2bWS.Repos[multirepo.RepoSDK], multirepo.RevStreamSig, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	rev2bSpecs := []graph.RepoSpec{
		{ID: multirepo.RepoIDL, Dir: rev2bWS.Repos[multirepo.RepoIDL]},
		{ID: multirepo.RepoSDK, Dir: rev2bWS.Repos[multirepo.RepoSDK]},
	}
	sdkRev2bAPI, err := graph.ExtractModuleAPI(ctx, rev2bSpecs[1], rev2bSpecs)
	if err != nil {
		t.Fatalf("ExtractModuleAPI(sdk rev2b): %v", err)
	}
	diffRev2b := graph.DiffModuleAPI(sdkV2API, sdkRev2bAPI)
	breaking2b := diffRev2b.BreakingKeys()
	if !breaking2b[symStream] || breaking2b[symCall] || breaking2b[symTransport] {
		t.Fatalf("expected ONLY Client.Stream in breaking keys, got %v\n%s", breaking2b, diffRev2b.FormatMigrationContract())
	}

	impactRev2b := graph.ComputeImpact(dag, multirepo.RepoSDK, diffRev2b, refsByRepo)
	byRepo := make(map[string]graph.DownstreamImpact, len(impactRev2b.Downstreams))
	for _, d := range impactRev2b.Downstreams {
		byRepo[d.RepoID] = d
	}
	if got := byRepo[multirepo.RepoOrder]; got.Risk != graph.RiskNone {
		t.Fatalf("expected order-svc to have no_symbol_overlap on Stream-only change, got %+v", got)
	}
	billingImp := byRepo[multirepo.RepoBilling]
	if billingImp.Risk != graph.RiskSymbolOverlap {
		t.Fatalf("expected billing-svc to have symbol_overlap on Stream-only change, got %+v", billingImp)
	}
	if !reflect.DeepEqual(billingImp.ImpactedSymbols, []string{symStream}) {
		t.Fatalf("unexpected billing-svc impacted symbols: %v", billingImp.ImpactedSymbols)
	}
	foundServiceCall := false
	for _, cs := range billingImp.CallSites {
		if strings.HasSuffix(cs.File, "internal/billing/service.go") && cs.SymbolKey == symStream && cs.Line > 0 {
			foundServiceCall = true
		}
	}
	if !foundServiceCall {
		t.Fatalf("expected billing-svc CallSite in internal/billing/service.go for %s, got %+v", symStream, billingImp.CallSites)
	}

	t.Logf("M1 CONTRACT (Rev2b):\n%s", diffRev2b.FormatMigrationContract())
	t.Logf("M1 IMPACT (Rev2b): order-svc=%s | billing-svc=%s (%d call sites)",
		byRepo[multirepo.RepoOrder].Risk, billingImp.Risk, len(billingImp.CallSites))
}

func TestExtractModuleAPI_SkipsInternalAndCatchesInterfaceExtension(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Add an exported symbol under platform-sdk/internal/secret: must NOT appear in ModuleAPI.
	secretDir := filepath.Join(ws.Repos[multirepo.RepoSDK], "internal", "secret")
	if err := os.MkdirAll(secretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "secret.go"), []byte("package secret\n\nfunc Hidden() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	specs := []graph.RepoSpec{
		{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
		{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
	}
	dag, err := graph.BuildDAG(specs)
	if err != nil {
		t.Fatal(err)
	}
	beforeAPI, err := graph.ExtractModuleAPI(ctx, specs[1], specs)
	if err != nil {
		t.Fatal(err)
	}
	for k := range beforeAPI.Symbols {
		if strings.Contains(k, "/internal/") {
			t.Fatalf("internal package symbol leaked into ModuleAPI: %s", k)
		}
	}

	orderRefs, err := graph.AnalyzeReferences(ctx, dag, multirepo.RepoOrder, true)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate adding a new method to upstream interface client.Transport.
	clientPath := filepath.Join(ws.Repos[multirepo.RepoSDK], "client", "client.go")
	raw, err := os.ReadFile(clientPath)
	if err != nil {
		t.Fatal(err)
	}
	updated := strings.Replace(string(raw),
		"DoStream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error",
		"DoStream(ctx context.Context, rctx types.RequestContext, req CallRequest, onItem StreamHandler) error\n\tClose() error",
		1,
	)
	if updated == string(raw) {
		t.Fatal("failed to patch Transport interface in test")
	}
	if err := os.WriteFile(clientPath, []byte(updated), 0o600); err != nil {
		t.Fatal(err)
	}

	afterAPI, err := graph.ExtractModuleAPI(ctx, specs[1], specs[:2])
	if err != nil {
		t.Fatal(err)
	}
	diff := graph.DiffModuleAPI(beforeAPI, afterAPI)
	const symTransport = "github.com/acme/platform-sdk/client.Transport"
	if !diff.BreakingKeys()[symTransport] {
		t.Fatalf("expected interface extension to mark %s as breaking, got %v", symTransport, diff.BreakingKeys())
	}

	impact := graph.ComputeImpact(dag, multirepo.RepoSDK, diff, map[string]*graph.RepoReferences{
		multirepo.RepoOrder: orderRefs,
	})
	var orderImp graph.DownstreamImpact
	for _, d := range impact.Downstreams {
		if d.RepoID == multirepo.RepoOrder {
			orderImp = d
		}
	}
	if orderImp.Risk != graph.RiskSymbolOverlap {
		t.Fatalf("expected implicit Transport implementer order-svc to have symbol_overlap, got %+v", orderImp)
	}
}

func TestBuildDAGWithTopology_RuntimeServiceEdges(t *testing.T) {
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	topo, err := multirepo.LoadTopology()
	if err != nil {
		t.Fatalf("LoadTopology: %v", err)
	}
	var edges []graph.ServiceEdge
	for _, e := range topo.ServiceEdges {
		edges = append(edges, graph.ServiceEdge{
			FromRepo: e.From,
			ToRepo:   e.To,
			Protocol: e.Protocol,
			Contract: e.Contract,
		})
	}
	specs := []graph.RepoSpec{
		{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
	}

	dag, err := graph.BuildDAGWithTopology(specs, edges)
	if err != nil {
		t.Fatalf("BuildDAGWithTopology: %v", err)
	}

	// With order-svc -> billing-svc runtime edge, billing-svc must precede order-svc!
	wantLayers := [][]string{
		{multirepo.RepoIDL},
		{multirepo.RepoSDK},
		{multirepo.RepoBilling},
		{multirepo.RepoOrder},
	}
	if !reflect.DeepEqual(dag.Layers, wantLayers) {
		t.Fatalf("unexpected layers with runtime edge:\n got: %v\nwant: %v", dag.Layers, wantLayers)
	}
	if got := dag.TransitiveDependents(multirepo.RepoBilling); !reflect.DeepEqual(got, []string{multirepo.RepoOrder}) {
		t.Fatalf("expected billing-svc dependents=[order-svc], got %v", got)
	}
	// Compile deps of order-svc must NOT include billing-svc (only go.mod deps).
	if got := dag.TransitiveCompileDeps(multirepo.RepoOrder); !reflect.DeepEqual(got, []string{multirepo.RepoIDL, multirepo.RepoSDK}) {
		t.Fatalf("expected order-svc compile deps=[platform-idl platform-sdk], got %v", got)
	}
	// Runtime deps of order-svc must include billing-svc.
	if node, _ := dag.Node(multirepo.RepoOrder); !reflect.DeepEqual(node.RuntimeDeps, []string{multirepo.RepoBilling}) {
		t.Fatalf("expected order-svc runtime deps=[billing-svc], got %v", node.RuntimeDeps)
	}

	// Adding reverse runtime edge billing-svc -> order-svc must trigger ErrCyclicDependency.
	_, err = graph.BuildDAGWithTopology(specs, append(edges, graph.ServiceEdge{
		FromRepo: multirepo.RepoBilling,
		ToRepo:   multirepo.RepoOrder,
		Protocol: "http",
		Contract: "POST /v1/orders",
	}))
	if !errors.Is(err, graph.ErrCyclicDependency) {
		t.Fatalf("expected ErrCyclicDependency on runtime cycle, got %v", err)
	}
}

func TestReverifyProtocol_VariadicParamAndConstValueSemanticRisk(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	specs := []graph.RepoSpec{
		{ID: multirepo.RepoIDL, Dir: ws.Repos[multirepo.RepoIDL], Mode: graph.ModeExternal},
		{ID: multirepo.RepoSDK, Dir: ws.Repos[multirepo.RepoSDK], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoOrder, Dir: ws.Repos[multirepo.RepoOrder], Mode: graph.ModeAgentManaged},
		{ID: multirepo.RepoBilling, Dir: ws.Repos[multirepo.RepoBilling], Mode: graph.ModeAgentManaged},
	}
	dag, err := graph.BuildDAG(specs)
	if err != nil {
		t.Fatal(err)
	}

	// Case 1: Exported constant value change (CodeInvalidArgument: "INVALID_ARGUMENT" -> "BAD_ARGUMENT", same type!).
	idlBefore, err := graph.ExtractModuleAPI(ctx, specs[0], specs)
	if err != nil {
		t.Fatal(err)
	}
	orderRefs, err := graph.AnalyzeReferences(ctx, dag, multirepo.RepoOrder, true)
	if err != nil {
		t.Fatal(err)
	}

	idlFile := filepath.Join(ws.Repos[multirepo.RepoIDL], "types", "context.go")
	rawIDL, err := os.ReadFile(idlFile)
	if err != nil {
		t.Fatal(err)
	}
	patchedIDL := strings.Replace(string(rawIDL), `CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"`, `CodeInvalidArgument ErrorCode = "BAD_ARGUMENT"`, 1)
	if patchedIDL == string(rawIDL) {
		t.Fatal("failed to patch constant value")
	}
	if err := os.WriteFile(idlFile, []byte(patchedIDL), 0o644); err != nil {
		t.Fatal(err)
	}
	idlAfter, err := graph.ExtractModuleAPI(ctx, specs[0], specs)
	if err != nil {
		t.Fatal(err)
	}
	constDiff := graph.DiffModuleAPI(idlBefore, idlAfter)
	const symConst = "github.com/acme/platform-idl/types.CodeInvalidArgument"
	if !constDiff.BreakingKeys()[symConst] {
		t.Fatalf("expected constant value change to be detected in BreakingKeys, got %+v", constDiff)
	}
	constImpact := graph.ComputeImpact(dag, multirepo.RepoIDL, constDiff, map[string]*graph.RepoReferences{
		multirepo.RepoOrder: orderRefs,
	})
	var orderConstImp graph.DownstreamImpact
	for _, d := range constImpact.Downstreams {
		if d.RepoID == multirepo.RepoOrder {
			orderConstImp = d
		}
	}
	// Even if tests pass without noticing the string value change, EvaluateReverifyOutcome
	// MUST flag NeedsAttention (human review) rather than silently updating binding!
	if got := graph.EvaluateReverifyOutcome(orderConstImp, true); got != graph.DecisionNeedsAttention {
		t.Fatalf("expected NeedsAttention when const value changed and tests passed, got %s (%+v)", got, orderConstImp)
	}

	// Case 2: Variadic parameter added to Client.Call (backwards-compatible at compile time).
	sdkBefore, err := graph.ExtractModuleAPI(ctx, specs[1], specs)
	if err != nil {
		t.Fatal(err)
	}
	sdkFile := filepath.Join(ws.Repos[multirepo.RepoSDK], "client", "client.go")
	rawSDK, err := os.ReadFile(sdkFile)
	if err != nil {
		t.Fatal(err)
	}
	patchedSDK := strings.Replace(
		string(rawSDK),
		"func (c *Client) Call(ctx context.Context, rctx types.RequestContext, req CallRequest) (CallResponse, error) {",
		"type CallOption func()\n\nfunc (c *Client) Call(ctx context.Context, rctx types.RequestContext, req CallRequest, opts ...CallOption) (CallResponse, error) {",
		1,
	)
	if patchedSDK == string(rawSDK) {
		t.Fatal("failed to patch Client.Call with variadic option")
	}
	if err := os.WriteFile(sdkFile, []byte(patchedSDK), 0o644); err != nil {
		t.Fatal(err)
	}
	sdkAfter, err := graph.ExtractModuleAPI(ctx, specs[1], specs)
	if err != nil {
		t.Fatal(err)
	}
	varDiff := graph.DiffModuleAPI(sdkBefore, sdkAfter)
	varImpact := graph.ComputeImpact(dag, multirepo.RepoSDK, varDiff, map[string]*graph.RepoReferences{
		multirepo.RepoOrder: orderRefs,
	})
	var orderVarImp graph.DownstreamImpact
	for _, d := range varImpact.Downstreams {
		if d.RepoID == multirepo.RepoOrder {
			orderVarImp = d
		}
	}
	// Re-verification passes without modifying order-svc -> DecisionNeedsAttention (0 LLM!),
	// NOT unnecessary LLM invocation!
	if got := graph.EvaluateReverifyOutcome(orderVarImp, true); got != graph.DecisionNeedsAttention {
		t.Fatalf("expected NeedsAttention (0 LLM) when variadic param compiles & passes, got %s (%+v)", got, orderVarImp)
	}
}
