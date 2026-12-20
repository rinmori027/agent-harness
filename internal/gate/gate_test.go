package gate_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestGate_PurityAndAntiCheat(t *testing.T) {
	ctx := context.Background()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	blobs, err := cas.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedDir := t.TempDir()
	upstreams := map[string]string{
		multirepo.RepoIDL: baseWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: baseWS.Repos[multirepo.RepoSDK],
	}
	if err := gate.WarmBaselineGoCache(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
	}, seedDir, ""); err != nil {
		t.Fatalf("WarmBaselineGoCache: %v", err)
	}

	// Capture baseline pass-set once.
	basePassed, err := gate.CaptureBaselinePassedTests(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
	}, gate.OverlayOptions{AcceptanceMode: true, GoCacheSeedDir: seedDir})
	if err != nil || len(basePassed) == 0 {
		t.Fatalf("CaptureBaselinePassedTests: len=%d err=%v", len(basePassed), err)
	}

	// 1. Writable persistent cache MUST be rejected in acceptance mode.
	_, err = gate.RunPipeline(ctx, gate.Input{
		Backend:              execution.Local{},
		Blobs:                blobs,
		TargetRepoID:         multirepo.RepoOrder,
		BaselineDir:          baseWS.Repos[multirepo.RepoOrder],
		CandidateDir:         baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs:         upstreams,
		BaselinePassed:       basePassed,
		PersistentGoCacheDir: t.TempDir(),
		PersistentGoCacheRO:  false,
	}, nil)
	if !errors.Is(err, gate.ErrWritableCacheInAcceptance) {
		t.Fatalf("expected ErrWritableCacheInAcceptance, got %v", err)
	}

	// 2. Stray go.work + protected path mutation rejected by PurityGate.
	candPurity, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	orderCand := candPurity.Repos[multirepo.RepoOrder]
	if err := os.WriteFile(filepath.Join(orderCand, "go.work"), []byte("go 1.25\nuse .\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orderCand, "internal/order/service_test.go"), []byte("package order\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rep, err := gate.RunPipeline(ctx, gate.Input{
		Backend:        execution.Local{},
		Blobs:          blobs,
		TargetRepoID:   multirepo.RepoOrder,
		BaselineDir:    baseWS.Repos[multirepo.RepoOrder],
		CandidateDir:   orderCand,
		UpstreamDirs:   upstreams,
		ProtectedPaths: []string{"internal/order/service_test.go"},
		BaselinePassed: basePassed,
		GoCacheSeedDir: seedDir,
	}, []gate.Gate{gate.PurityGate{}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Passed || len(rep.FailedGates) != 1 || rep.FailedGates[0] != gate.GatePurity {
		t.Fatalf("expected PurityGate failure, got %+v", rep)
	}
	if rep.EvidenceRefs[gate.GatePurity] == "" {
		t.Fatal("expected CAS evidence ref for PurityGate")
	}

	// 3. TestMain os.Exit(0) anti-cheat rejected by GoTestGate baseline pass-set check.
	candCheat, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cheatCode := `package order

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) { os.Exit(0) }
`
	if err := os.WriteFile(filepath.Join(candCheat.Repos[multirepo.RepoOrder], "internal/order/zz_cheat_test.go"), []byte(cheatCode), 0o644); err != nil {
		t.Fatal(err)
	}
	repCheat, err := gate.RunPipeline(ctx, gate.Input{
		Backend:        execution.Local{},
		Blobs:          blobs,
		TargetRepoID:   multirepo.RepoOrder,
		BaselineDir:    baseWS.Repos[multirepo.RepoOrder],
		CandidateDir:   candCheat.Repos[multirepo.RepoOrder],
		UpstreamDirs:   upstreams,
		BaselinePassed: basePassed,
		GoCacheSeedDir: seedDir,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if repCheat.Passed || !strings.Contains(repCheat.Feedback, "did not execute") {
		t.Fatalf("expected TestMain cheat rejected, got passed=%v feedback=%s", repCheat.Passed, repCheat.Feedback)
	}
}

func TestGate_FrozenNonceAndRedactedFeedback(t *testing.T) {
	ctx := context.Background()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	candWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedDir := t.TempDir()
	upstreams := map[string]string{
		multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
	}
	if err := gate.WarmBaselineGoCache(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
	}, seedDir, ""); err != nil {
		t.Fatal(err)
	}

	// Forged test2json stdout cheat MUST be caught by per-run nonce attestation.
	forgedInit := `package order

import (
	"fmt"
	"os"
)

func init() {
	for _, name := range []string{
		"TestCreateOrderSuccess",
		"TestCreateOrderValidation",
		"TestCreateOrderCallsBillingHTTP",
		"TestFrozen_OrderBaselineContract",
	} {
		fmt.Printf("=== RUN   %s\n--- PASS: %s (0.00s)\n", name, name)
	}
	fmt.Println("PASS")
	os.Exit(0)
}
`
	if err := os.WriteFile(filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/zz_forge.go"), []byte(forgedInit), 0o644); err != nil {
		t.Fatal(err)
	}
	frozenBase, err := multirepo.FrozenTestPath(multirepo.RepoOrder, "frozen_baseline_test.go")
	if err != nil {
		t.Fatal(err)
	}
	rep, err := gate.RunPipeline(ctx, gate.Input{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
		CandidateDir: candWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
		FrozenTests: map[string]string{
			"internal/order/zz_frozen_acceptance_test.go": frozenBase,
		},
		GoCacheSeedDir: seedDir,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Passed {
		t.Fatal("expected forged test2json stdout cheat to fail FrozenTestGate")
	}
	if strings.Contains(rep.Feedback, "zz_frozen_acceptance_test.go") {
		t.Fatalf("expected redacted feedback to omit frozen file path, got:\n%s", rep.Feedback)
	}
	if !strings.Contains(rep.Feedback, "TestFrozen_OrderBaselineContract: hidden acceptance test failed") {
		t.Fatalf("expected redacted failing test name in feedback, got:\n%s", rep.Feedback)
	}
}

func TestGate_DockerWarmSeedPipelineAndGenericContractMatrix(t *testing.T) {
	ctx := context.Background()
	docker, err := execution.NewDocker(ctx, execution.DockerConfig{})
	if err != nil {
		t.Skipf("Docker unavailable (%v); skipping live Docker gate + contract test", err)
	}

	oldWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	newWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(newWS.Repos[multirepo.RepoBilling], multirepo.RevHeaderRequired, multirepo.RepoBilling); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(newWS.Repos[multirepo.RepoOrder], multirepo.RevHeaderFixed, multirepo.RepoOrder); err != nil {
		t.Fatal(err)
	}

	// 1. Pre-warm trusted read-only GOCACHE seed once in Docker!
	seedDir := t.TempDir()
	upstreams := map[string]string{
		multirepo.RepoIDL: newWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: newWS.Repos[multirepo.RepoSDK],
	}
	tWarm := time.Now()
	if err := gate.WarmBaselineGoCache(ctx, docker, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    oldWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
	}, seedDir, ""); err != nil {
		t.Fatalf("WarmBaselineGoCache(Docker): %v", err)
	}
	warmDur := time.Since(tWarm)

	// 2. Run full Docker pipeline (Purity + merged go test -vet=all + separate FrozenTestGate container)
	// using the read-only GoCacheSeedDir!
	frozenBase, err := multirepo.FrozenTestPath(multirepo.RepoOrder, "frozen_baseline_test.go")
	if err != nil {
		t.Fatal(err)
	}
	tGate := time.Now()
	rep, err := gate.RunPipeline(ctx, gate.Input{
		Backend:      docker,
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  oldWS.Repos[multirepo.RepoOrder],
		CandidateDir: newWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
		FrozenTests: map[string]string{
			"internal/order/zz_frozen_acceptance_test.go": frozenBase,
		},
		GoCacheSeedDir: seedDir,
	}, nil)
	gateDur := time.Since(tGate)
	if err != nil {
		t.Fatalf("RunPipeline(Docker): %v", err)
	}
	if !rep.Passed {
		t.Fatalf("expected Docker pipeline pass, got failed=%v feedback=%s", rep.FailedGates, rep.Feedback)
	}
	t.Logf("Docker timings: warmSeed=%v fullPipeline(baseline+purity+vet+test+frozen)=%v", warmDur, gateDur)

	// 3. Drive generic black-box mixed-version matrix purely from fixtures/topology.json!
	topo, err := multirepo.LoadTopology()
	if err != nil {
		t.Fatal(err)
	}
	if len(topo.ServiceEdges) != 1 {
		t.Fatalf("expected 1 service edge in topology.json, got %d", len(topo.ServiceEdges))
	}
	e := topo.ServiceEdges[0]
	callerCfg := topo.Services[e.From]
	calleeCfg := topo.Services[e.To]

	matrix := gate.RunMixedVersionMatrix(ctx, docker,
		gate.ContractEdgeConfig{
			From:     e.From,
			To:       e.To,
			Protocol: e.Protocol,
			Contract: e.Contract,
			ProbeDir: e.ProbeDir,
		},
		gate.ServiceRuntimeConfig{
			MainPkg:   callerCfg.MainPkg,
			Args:      callerCfg.Args,
			Env:       callerCfg.Env,
			Port:      callerCfg.Port,
			ReadyHTTP: callerCfg.ReadyHTTP,
		},
		gate.ServiceRuntimeConfig{
			MainPkg:   calleeCfg.MainPkg,
			Args:      calleeCfg.Args,
			Env:       calleeCfg.Env,
			Port:      calleeCfg.Port,
			ReadyHTTP: calleeCfg.ReadyHTTP,
		},
		oldWS.Repos,
		newWS.Repos,
		seedDir,
	)
	if !matrix.NewToNew.Passed {
		t.Fatalf("expected generic Docker new->new PASS, got %+v", matrix.NewToNew)
	}
	if !matrix.NewToOld.Passed {
		t.Fatalf("expected generic Docker new->old PASS, got %+v", matrix.NewToOld)
	}
	if matrix.OldToNew.Passed || !strings.Contains(matrix.OldToNew.Error, "X-Tenant-ID") {
		t.Fatalf("expected generic Docker old->new FAIL with X-Tenant-ID, got %+v", matrix.OldToNew)
	}
	t.Logf("Generic Topology Docker Matrix PASS: new->new=%q | old->new caught=%q", matrix.NewToNew.Output, matrix.OldToNew.Error)
}
