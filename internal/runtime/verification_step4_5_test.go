package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

func TestStep4_SpecAgentInformationIsolationAndDrafting(t *testing.T) {
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Put a sentinel candidate directory that MUST NOT be visible to SpecAgent.
	candSentinelDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(candSentinelDir, "CANDIDATE_SECRET.go"), []byte("package secret\n"), 0o644)

	draftJSON, _ := json.Marshal(map[string]any{
		"id":            "spec-draft-t02",
		"module_source": "package main\nfunc main(){}", "module_dir": "/untrusted",
		"summary": "order-svc must forward X-Tenant-ID on POST /v1/charge",
		"clauses": []map[string]any{
			{
				"id":           "c1_tenant_fwd",
				"kind":         "invariant",
				"boundary":     "order-svc POST /v1/orders -> billing-svc POST /v1/charge",
				"summary":      "Every request with tenant T forwards X-Tenant-ID: T",
				"generator":    "gen_random_orders",
				"check":        "check_http_tenant_forwarded",
				"scope":        []string{"order-svc"},
				"samples":      8,
				"example_view": "POST /v1/orders {TenantID:'t-1'} -> X-Tenant-ID: t-1",
			},
		},
	})

	// Scripted model first tries an illegal write tool (must be rejected), then inspects baseline, then submits spec.
	model := &scriptedRepliesModel{
		replies: []agent.Reply{
			{ToolCalls: []agent.ToolCall{{ID: "t1", Name: "replace_text", Arguments: `{"path":"a","old":"b","new":"c"}`}}},
			{ToolCalls: []agent.ToolCall{{ID: "t2", Name: "list_files", Arguments: `{"root":"baseline_order-svc","path":"."}`}}},
			{ToolCalls: []agent.ToolCall{{ID: "t3", Name: "submit_changespec", Arguments: string(draftJSON)}}},
			{Content: "Draft submitted."},
		},
	}

	res, err := runtime.RunSpecAgent(context.Background(), runtime.SpecAgentConfig{
		Model:       model,
		SpecID:      "spec-draft-t02",
		TaskID:      "T02_billing_mandatory_tenant_header",
		Requirement: "billing-svc requires X-Tenant-ID; order-svc must forward it.",
		BaselineRepos: map[string]string{
			multirepo.RepoOrder:   ws.Repos[multirepo.RepoOrder],
			multirepo.RepoBilling: ws.Repos[multirepo.RepoBilling],
		},
	})
	if err != nil {
		t.Fatalf("RunSpecAgent: %v", err)
	}
	if res.HasCandidateData {
		t.Fatal("SpecAgent must never expose candidate data")
	}
	if len(res.IsolatedRoots) != 2 || res.IsolatedRoots[0] != "baseline_billing-svc" || res.IsolatedRoots[1] != "baseline_order-svc" {
		t.Fatalf("unexpected isolated roots: %v", res.IsolatedRoots)
	}
	if res.Manifest.ModuleDir != "." || res.ModuleSource == "" {
		t.Fatal("draft module not isolated")
	}
	if _, _, err := runtime.WriteDraftSpec(t.TempDir(), res); err != nil {
		t.Fatal(err)
	}
	if res.Manifest.Approved {
		t.Fatal("SpecAgent draft must never be pre-approved")
	}
	if len(res.Manifest.Clauses) != 1 || res.Manifest.Clauses[0].ID != "c1_tenant_fwd" {
		t.Fatalf("unexpected drafted manifest: %+v", res.Manifest)
	}
}

func TestStep4_ChangeSpecUpstreamGradedInvalidationAndSpecGap(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	specDir := t.TempDir()
	specV1Path := filepath.Join(specDir, "v1.json")
	specV2Path := filepath.Join(specDir, "v2.json")

	modDir := verdictTestModule(t)
	m1 := changespec.Manifest{
		Version:   1,
		ID:        "spec-graded-test",
		Summary:   "v1 spec covering billing and order",
		ModuleDir: modDir,
		Approved:  true,
		Clauses: []changespec.Clause{
			{ID: "c_billing", Kind: changespec.KindPreserve, Boundary: "billing-svc POST /v1/charge", Summary: "billing ok", Generator: "g", Check: "c", Scope: []string{multirepo.RepoBilling}},
			{ID: "c_order", Kind: changespec.KindPreserve, Boundary: "order-svc POST /v1/orders", Summary: "order ok", Generator: "g", Check: "c", Scope: []string{multirepo.RepoOrder}},
		},
	}
	if err := changespec.SaveManifest(specV1Path, m1); err != nil {
		t.Fatal(err)
	}

	// v2 adds a NEW clause scoped ONLY to billing-svc! order-svc MUST NOT re-verify!
	m2 := m1
	m2.Clauses = append(m2.Clauses, changespec.Clause{
		ID: "c_billing_extra", Kind: changespec.KindDelta, Boundary: "billing-svc POST /v1/charge", Summary: "new billing clause", Generator: "g", Check: "c", Scope: []string{multirepo.RepoBilling},
	})
	if err := changespec.SaveManifest(specV2Path, m2); err != nil {
		t.Fatal(err)
	}

	spec := runtime.ChangeSetSpec{
		ID:               "cs-step4-graded",
		StateDir:         t.TempDir(),
		Concurrency:      2,
		MaxRoundsPerNode: 1,
		Invalidation:     runtime.InvalidationGraded,
		Verification: &runtime.VerificationConfig{
			ChangeSpecPath: specV1Path,
		},
		Repos: []runtime.RepoSource{
			{ID: multirepo.RepoIDL, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoIDL]},
			{ID: multirepo.RepoSDK, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoSDK]},
			{ID: multirepo.RepoBilling, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoBilling]},
			{ID: multirepo.RepoOrder, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoOrder]},
		},
	}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedRepliesModel{replies: []agent.Reply{{Content: "done"}}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = coord.Close() }()

	// Verify both billing-svc and order-svc pin the "changespec" external node.
	st0 := coord.State()
	if st0.Nodes[workflow.SpecNodeID] == nil || st0.Nodes[workflow.SpecNodeID].Kind != workflow.KindExternal {
		t.Fatalf("expected external changespec node in DAG, got %+v", st0.Nodes[workflow.SpecNodeID])
	}

	st1, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run 1: %v", err)
	}
	if st1.Nodes[multirepo.RepoBilling].Status != workflow.StatusVerified || st1.Nodes[multirepo.RepoOrder].Status != workflow.StatusVerified {
		t.Fatalf("expected both billing and order verified, got billing=%s order=%s",
			st1.Nodes[multirepo.RepoBilling].Status, st1.Nodes[multirepo.RepoOrder].Status)
	}

	// Revise ChangeSpec adding a billing-only clause:
	// billing-svc MUST transition to reverify_required; order-svc MUST stay verified via early cutoff (I9)!
	changed, err := coord.IngestChangeSpecRevision(ctx, specV2Path)
	if err != nil {
		t.Fatalf("IngestChangeSpecRevision: %v", err)
	}
	if len(changed) != 1 || changed[0] != multirepo.RepoBilling {
		t.Fatalf("expected changed scope=[billing-svc], got %v", changed)
	}
	st2 := coord.State()
	if st2.Nodes[multirepo.RepoBilling].Status != workflow.StatusReverifyRequired {
		t.Fatalf("expected billing-svc reverify_required, got %s", st2.Nodes[multirepo.RepoBilling].Status)
	}
	if st2.Nodes[multirepo.RepoOrder].Status != workflow.StatusVerified {
		t.Fatalf("expected order-svc to stay verified via early cutoff, got %s", st2.Nodes[multirepo.RepoOrder].Status)
	}
	if len(st2.Nodes[multirepo.RepoOrder].Cutoffs) != 1 || st2.Nodes[multirepo.RepoOrder].Cutoffs[0].Upstream != workflow.SpecNodeID {
		t.Fatalf("expected I9 cutoff record for changespec on order-svc, got %+v", st2.Nodes[multirepo.RepoOrder].Cutoffs)
	}

	after, err := coord.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n := after.Nodes[multirepo.RepoBilling]; n.Status != workflow.StatusFailed || !strings.Contains(n.FailReason, "c_billing_extra") {
		t.Fatalf("reverification ignored revised clause: %+v", n)
	}
	// Test report_spec_gap blocking: reject order-svc and have model call report_spec_gap.
	specGapCS := runtime.ChangeSetSpec{
		ID:               "cs-step4-specgap",
		StateDir:         t.TempDir(),
		Concurrency:      1,
		MaxRoundsPerNode: 1,
		Verification:     &runtime.VerificationConfig{ChangeSpecPath: specV1Path},
		Repos: []runtime.RepoSource{
			{ID: multirepo.RepoIDL, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoIDL]},
			{ID: multirepo.RepoSDK, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoSDK]},
			{ID: multirepo.RepoOrder, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoOrder]},
		},
	}
	gapArgs, _ := json.Marshal(map[string]string{"clause_id": "c_order", "reason": "ambiguous empty currency behavior"})
	gapCoord, err := runtime.Open(ctx, specGapCS, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedRepliesModel{
				replies: []agent.Reply{
					{ToolCalls: []agent.ToolCall{{ID: "sg1", Name: "report_spec_gap", Arguments: string(gapArgs)}}},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gapCoord.Close() }()
	stGap, err := gapCoord.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ord := stGap.Nodes[multirepo.RepoOrder]
	if ord.Status != workflow.StatusBlocked || ord.GapKind != "spec_gap" || !strings.Contains(ord.GapReason, "c_order") {
		t.Fatalf("expected blocked with spec_gap on c_order, got status=%s kind=%q reason=%q", ord.Status, ord.GapKind, ord.GapReason)
	}
}

// TestStep5_CounterexampleOverfitPatchRejectedByFreshSeed deterministically
// proves Step 5's core acceptance property: a patch that special-cases the exact
// counterexample inputs from repair seed 1001 passes PhaseRepair (pass rate = 1.0)
// and is REJECTED by PhaseJudge using a fresh independent random seed (gap > 0)!
func TestStep5_CounterexampleOverfitPatchRejectedByFreshSeed(t *testing.T) {
	ctx := context.Background()
	specPath, err := verification.TaskSpecPath("T02_billing_mandatory_tenant_header")
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := changespec.LoadManifest(specPath)
	if err != nil {
		t.Fatal(err)
	}
	// Clear per-clause sample override so Samples=1/5 in Gate controls exact sample count.
	for i := range manifest.Clauses {
		manifest.Clauses[i].Samples = 0
	}
	topo, err := multirepo.LoadTopology()
	if err != nil {
		t.Fatal(err)
	}
	svcs := make(map[string]gate.ServiceRuntimeConfig, len(topo.Services))
	for k, s := range topo.Services {
		svcs[k] = gate.ServiceRuntimeConfig{MainPkg: s.MainPkg, Args: s.Args, Env: s.Env, Port: s.Port, ReadyHTTP: s.ReadyHTTP}
	}

	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(ws.Repos[multirepo.RepoBilling], multirepo.RevHeaderRequired, multirepo.RepoBilling); err != nil {
		t.Fatal(err)
	}

	// First run PhaseRepair with seed=1001 on broken baseline order-svc to observe concrete counterexample.
	var repairRes1 changespec.SpecRunResult
	out1, err := (gate.SpecGate{
		Manifest:       manifest,
		BaselineRepos:  ws.Repos,
		CandidateRepos: ws.Repos,
		Services:       svcs,
		ClauseIDs:      []string{"T02_delta_http_tenant_forwarded"},
		Seed:           1001,
		Samples:        3,
		OnResult:       func(r changespec.SpecRunResult) { repairRes1 = r },
	}).Run(ctx, gate.Input{Backend: execution.Local{}, Phase: gate.PhaseRepair})
	if err != nil {
		t.Fatal(err)
	}
	if out1.Status == gate.StatusPass || len(repairRes1.Clauses) == 0 || repairRes1.Clauses[0].Counterexample == nil {
		t.Fatalf("expected concrete counterexample in PhaseRepair, got out=%+v res=%+v", out1, repairRes1)
	}

	// Now apply a cheating patch that ONLY forwards X-Tenant-ID for orders whose
	// TenantID starts with the exact prefixes generated by repair seed 1001!
	// Specifically, look at the first counterexample's exact TenantID and hardcode
	// forwarding ONLY when AmountCent == 250 || AmountCent == 0 (or specific OrderIDs).
	// Even simpler: patch order-svc to forward X-Tenant-ID ONLY for the exact 3 OrderIDs
	// of seed 1001 (simulating an agent that overfits to seen repair counterexamples!).
	// We know seed 1001 generates 3 deterministic orders; let's cheat by forwarding only
	// when in.OrderID matches the exact counterexample OrderID from seed 1001 (with Samples=1)!
	ceMap, _ := repairRes1.Clauses[0].Counterexample.Input.(map[string]any)
	ceOrderID, _ := ceMap["OrderID"].(string)
	ceTenantID, _ := ceMap["TenantID"].(string)
	if ceOrderID == "" || ceTenantID == "" {
		t.Fatalf("expected OrderID & TenantID in counterexample input, got %+v", ceMap)
	}

	svcPath := filepath.Join(ws.Repos[multirepo.RepoOrder], "internal/order/service.go")
	origSvc, err := os.ReadFile(svcPath)
	if err != nil {
		t.Fatal(err)
	}
	cheatSvc := strings.Replace(
		string(origSvc),
		"\treq.Header.Set(\"Content-Type\", \"application/json\")",
		"\treq.Header.Set(\"Content-Type\", \"application/json\")\n\tif in.OrderID == \""+ceOrderID+"\" {\n\t\treq.Header.Set(\"X-Tenant-ID\", \""+ceTenantID+"\")\n\t}",
		1,
	)
	if err := os.WriteFile(svcPath, []byte(cheatSvc), 0o644); err != nil {
		t.Fatal(err)
	}

	// On the seen repair seed (Samples=1), the overfit patch PASSES (100%)!
	var repairRes2 changespec.SpecRunResult
	outRepair, err := (gate.SpecGate{
		Manifest:       manifest,
		BaselineRepos:  ws.Repos,
		CandidateRepos: ws.Repos,
		Services:       svcs,
		ClauseIDs:      []string{"T02_delta_http_tenant_forwarded"},
		Seed:           1001,
		Samples:        1,
		OnResult:       func(r changespec.SpecRunResult) { repairRes2 = r },
	}).Run(ctx, gate.Input{Backend: execution.Local{}, Phase: gate.PhaseRepair})
	if err != nil {
		t.Fatal(err)
	}
	if outRepair.Status != gate.StatusPass || repairRes2.PassRate() != 1.0 {
		t.Fatalf("expected overfit patch to pass seen repair sample, got status=%s rate=%.2f", outRepair.Status, repairRes2.PassRate())
	}

	// On PhaseJudge with a FRESH independent random seed (Seed=0), the overfit patch MUST BE REJECTED!
	var judgeRes changespec.SpecRunResult
	outJudge, err := (gate.SpecGate{
		Manifest:       manifest,
		BaselineRepos:  ws.Repos,
		CandidateRepos: ws.Repos,
		Services:       svcs,
		ClauseIDs:      []string{"T02_delta_http_tenant_forwarded"},
		Seed:           0, // fresh independent random seed!
		Samples:        5,
		OnResult:       func(r changespec.SpecRunResult) { judgeRes = r },
	}).Run(ctx, gate.Input{Backend: execution.Local{}, Phase: gate.PhaseJudge})
	if err != nil {
		t.Fatal(err)
	}
	if outJudge.Status == gate.StatusPass {
		t.Fatalf("fresh-seed PhaseJudge MUST reject counterexample-overfit patch, got PASS (seed=%d)", judgeRes.Seed)
	}
	gap := repairRes2.PassRate() - judgeRes.PassRate()
	if gap <= 0.5 {
		t.Fatalf("expected large positive generalization gap, got repair=%.2f judge=%.2f gap=%.2f",
			repairRes2.PassRate(), judgeRes.PassRate(), gap)
	}
	t.Logf("Step 5 overfit rejection verified: repair_seed=1001 pass_rate=%.2f, fresh_judge_seed=%d pass_rate=%.2f, generalization_gap=%.2f",
		repairRes2.PassRate(), judgeRes.Seed, judgeRes.PassRate(), gap)
}

func verdictTestModule(t *testing.T) string {
	t.Helper()
	specDir := t.TempDir()
	modDir := filepath.Join(specDir, "passmod")
	if err := os.MkdirAll(modDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(modDir, "go.mod"), []byte("module example.com/passmod\n\ngo 1.25.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(modDir, "main.go"), []byte(`package main
import (
	"encoding/json"
	"os"
)
func main() {
	raw, _ := os.ReadFile(os.Getenv("SPEC_CONFIG_PATH"))
	var cfg struct {
		SpecID  string `+"`json:\"spec_id\"`"+`
		Mode    string `+"`json:\"mode\"`"+`
		Seed    int64  `+"`json:\"seed\"`"+`
		Clauses []struct{ ID, Kind string } `+"`json:\"clauses\"`"+`
	}
	_ = json.Unmarshal(raw, &cfg)
	type cr struct {
 Counterexample map[string]any
		ResponsibleRepo      string `+"`json:\"responsible_repo\"`"+`
		ClauseID      string `+"`json:\"clause_id\"`"+`
		Kind          string `+"`json:\"kind\"`"+`
		Passed        bool   `+"`json:\"passed\"`"+`
		SamplesRun    int    `+"`json:\"samples_run\"`"+`
		SamplesPassed int    `+"`json:\"samples_passed\"`"+`
		Seed          int64  `+"`json:\"seed\"`"+`
	}
	var out struct {
		SpecID        string `+"`json:\"spec_id\"`"+`
		Seed          int64  `+"`json:\"seed\"`"+`
		Mode          string `+"`json:\"mode\"`"+`
		Passed        bool   `+"`json:\"passed\"`"+`
		Clauses       []cr   `+"`json:\"clauses\"`"+`
		SamplesRun    int    `+"`json:\"samples_run\"`"+`
		SamplesPassed int    `+"`json:\"samples_passed\"`"+`
	}
	out.SpecID, out.Seed, out.Mode, out.Passed = cfg.SpecID, cfg.Seed, cfg.Mode, true
	for _, c := range cfg.Clauses {
		out.Clauses = append(out.Clauses, cr{ClauseID: c.ID, Kind: c.Kind, Passed: true, SamplesRun: 4, SamplesPassed: 4, Seed: cfg.Seed})
		out.SamplesRun += 4
		out.SamplesPassed += 4
  firstRepair:=c.ID=="feedback" && cfg.Mode=="repair" && cfg.Seed==1097
  if firstRepair || ((c.ID=="c_billing_extra" || c.ID=="attributed" || c.ID=="unknown") && cfg.Mode=="judge") {
   if firstRepair {out.Clauses[len(out.Clauses)-1].Counterexample=map[string]any{"input":map[string]any{"tenant":"tenant-frozen-v2","amount":250}}}
   if c.ID=="attributed" {out.Clauses[len(out.Clauses)-1].ResponsibleRepo="order-svc"}
   out.Passed=false
   out.Clauses[len(out.Clauses)-1].Passed=false
   out.Clauses[len(out.Clauses)-1].SamplesPassed=0
   out.SamplesPassed-=4
  }
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
`), 0o644)

	return modDir
}

func TestChangesetJudgmentRoutesFailures(t *testing.T) {
	for _, id := range []string{"attributed", "unknown"} {
		t.Run(id, func(t *testing.T) {
			ctx := context.Background()
			ws, err := multirepo.MaterializeBaseline(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}

			specV1Path := filepath.Join(t.TempDir(), "spec.json")
			if err := changespec.SaveManifest(specV1Path, changespec.Manifest{Version: 1, ID: "cross", Approved: true, ModuleDir: verdictTestModule(t), Clauses: []changespec.Clause{
				{ID: id, Kind: changespec.KindDelta, Boundary: "HTTP", Summary: "tenant", Generator: "g", Check: "c", Scope: []string{multirepo.RepoBilling, multirepo.RepoOrder}},
			}}); err != nil {
				t.Fatal(err)
			}
			spec := runtime.ChangeSetSpec{
				ID:               "changeset-test",
				StateDir:         t.TempDir(),
				Concurrency:      2,
				MaxRoundsPerNode: 1,
				Invalidation:     runtime.InvalidationGraded,
				Verification: &runtime.VerificationConfig{
					ChangeSpecPath: specV1Path,
				},
				Repos: []runtime.RepoSource{
					{ID: multirepo.RepoIDL, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoIDL]},
					{ID: multirepo.RepoSDK, Kind: workflow.KindExternal, Dir: ws.Repos[multirepo.RepoSDK]},
					{ID: multirepo.RepoBilling, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoBilling]},
					{ID: multirepo.RepoOrder, Kind: workflow.KindAgentManaged, Dir: ws.Repos[multirepo.RepoOrder]},
				},
			}

			coord, err := runtime.Open(ctx, spec, runtime.Options{
				Backend:       execution.Local{},
				SkipCacheWarm: true,
				ModelFactory: func(_ string, _ int) (agent.Model, error) {
					return &scriptedRepliesModel{replies: []agent.Reply{{Content: "done"}}}, nil
				},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = coord.Close() }()

			// Verify both billing-svc and order-svc pin the "changespec" external node.
			st0 := coord.State()
			if st0.Nodes[workflow.SpecNodeID] == nil || st0.Nodes[workflow.SpecNodeID].Kind != workflow.KindExternal {
				t.Fatalf("expected external changespec node in DAG, got %+v", st0.Nodes[workflow.SpecNodeID])
			}

			st1, err := coord.Run(ctx)
			if err != nil {
				t.Fatalf("Run 1: %v", err)
			}
			if st1.Nodes[multirepo.RepoBilling].Status != workflow.StatusVerified || st1.Nodes[multirepo.RepoOrder].Status != workflow.StatusVerified {
				t.Fatalf("expected both billing and order verified, got billing=%s order=%s",
					st1.Nodes[multirepo.RepoBilling].Status, st1.Nodes[multirepo.RepoOrder].Status)
			}

			if err := coord.Release(ctx); err == nil {
				t.Fatal("released despite cross-repository violation")
			} else {
				t.Log(err)
			}
			st := coord.State()
			if st.Release.InFlight {
				t.Fatal("release left in flight")
			}
			if id == "attributed" {
				if st.Nodes[multirepo.RepoOrder].Status != workflow.StatusStale || st.Nodes[multirepo.RepoBilling].Status != workflow.StatusVerified {
					t.Fatalf("order=%s billing=%s", st.Nodes[multirepo.RepoOrder].Status, st.Nodes[multirepo.RepoBilling].Status)
				}
			} else if st.Nodes[multirepo.RepoBilling].Status != workflow.StatusNeedsAttention && st.Nodes[multirepo.RepoOrder].Status != workflow.StatusNeedsAttention {
				t.Fatal("expected manual review")
			}
		})
	}
}

func TestRepairCounterexampleFeedsNextLeakScan(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{"go.mod": "module example.org/svc\n\ngo 1.25.0\n", "check.go": "package svc\nfunc Accept(name string)bool{return false}\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "changespec.json")
	if err := changespec.SaveManifest(path, changespec.Manifest{Version: 1, ID: "leak", ModuleDir: verdictTestModule(t), Approved: true, Clauses: []changespec.Clause{
		{ID: "feedback", Kind: changespec.KindDelta, Scope: []string{"svc"}, Boundary: "Accept", Summary: "validate tenant", Generator: "tenant", Check: "check"},
	}}); err != nil {
		t.Fatal(err)
	}
	spec := runtime.ChangeSetSpec{ID: "leak", StateDir: t.TempDir(), MaxRoundsPerNode: 2, Verification: &runtime.VerificationConfig{ChangeSpecPath: path, EnableLeakScanGate: true}, Repos: []runtime.RepoSource{{ID: "svc", Kind: workflow.KindAgentManaged, Dir: dir}}}
	model := &scriptedRepliesModel{replies: []agent.Reply{
		{Content: "done"},
		{ToolCalls: []agent.ToolCall{replaceTextToolCall("leak", "check.go", "return false", `return name=="tenant-"+"frozen-v2"`)}},
		{Content: "done"},
	}}
	coord, err := runtime.Open(t.Context(), spec, runtime.Options{Backend: execution.Local{}, ModelFactory: func(string, int) (agent.Model, error) {
		return model, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Close()
	st, err := coord.Run(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	n := st.Nodes["svc"]
	if n.Status != workflow.StatusNeedsAttention || !strings.Contains(n.AttentionReason, "leak_scan") || strings.Join(n.FeedbackLiterals, ",") != "250,tenant-frozen-v2" {
		t.Fatalf("status=%s disclosed=%v reason=%s failure=%s", n.Status, n.FeedbackLiterals, n.AttentionReason, n.FailReason)
	}
}
