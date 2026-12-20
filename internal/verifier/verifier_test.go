package verifier_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/verifier"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

var testGoCacheDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "harness-verifier-test-gocache-*")
	if err == nil {
		testGoCacheDir = dir
	}
	code := m.Run()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
	os.Exit(code)
}

func withTestCache(cfg verifier.VerifyConfig) verifier.VerifyConfig {
	if cfg.PersistentGoCacheDir == "" && testGoCacheDir != "" {
		cfg.PersistentGoCacheDir = testGoCacheDir
		cfg.PersistentGoCacheReadOnly = true
	}
	return cfg
}

func TestM2_VerifyRepo_BaselineOverlayReadyForReview(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatalf("MaterializeBaseline: %v", err)
	}

	upstreams := map[string]string{
		multirepo.RepoIDL: ws.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: ws.Repos[multirepo.RepoSDK],
	}

	for _, repoID := range []string{multirepo.RepoOrder, multirepo.RepoBilling} {
		t.Run(repoID, func(t *testing.T) {
			rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
				Backend:      execution.Local{},
				TargetRepoID: repoID,
				BaselineDir:  ws.Repos[repoID],
				CandidateDir: ws.Repos[repoID],
				UpstreamDirs: upstreams,
				EvidenceDir:  t.TempDir(),
			}))
			if err != nil {
				t.Fatalf("VerifyRepo(%s): %v", repoID, err)
			}
			if rep.Decision.Verdict != quality.ReadyForReview {
				t.Fatalf("expected ReadyForReview for %s, got %s (gaps=%+v)\nfeedback:\n%s",
					repoID, rep.Decision.Verdict, rep.Decision.Gaps, rep.Feedback)
			}
			for _, id := range []string{
				verifier.CheckPurity,
				verifier.CheckProtectedPaths,
				verifier.CheckGoBuild,
				verifier.CheckGoVet,
				verifier.CheckGoTest,
			} {
				if rep.Checks[id].Status != quality.StatusPass {
					t.Fatalf("expected check %s pass, got %+v", id, rep.Checks[id])
				}
			}
		})
	}
}

func TestM2_VerifyRepo_CrossRepoBreakingCompileDiagnostics(t *testing.T) {
	ctx := context.Background()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	v2WS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoSDK], multirepo.RevTenantUpgrade, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}

	rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
		CandidateDir: baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL: v2WS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK: v2WS.Repos[multirepo.RepoSDK],
		},
		EvidenceDir: t.TempDir(),
	}))
	if err != nil {
		t.Fatalf("VerifyRepo: %v", err)
	}
	if rep.Decision.Verdict != quality.Rejected {
		t.Fatalf("expected Rejected against breaking v2 upstream, got %s", rep.Decision.Verdict)
	}
	if rep.Checks[verifier.CheckGoBuild].Status != quality.StatusFail {
		t.Fatalf("expected go_build fail, got %+v", rep.Checks[verifier.CheckGoBuild])
	}
	foundDiag := false
	for _, d := range rep.Diagnostics {
		if d.Stage == verifier.CheckGoBuild && strings.HasSuffix(d.File, "internal/order/service.go") && d.Line > 0 && strings.Contains(d.Message, "RequestContext") {
			foundDiag = true
		}
	}
	if !foundDiag {
		t.Fatalf("expected structured go_build diagnostic pointing to internal/order/service.go RequestContext, got %+v\nfeedback:\n%s",
			rep.Diagnostics, rep.Feedback)
	}
	t.Logf("Structured cross-repo feedback:\n%s", rep.Feedback)
}

func TestM2_VerifyRepo_TestFailureDiagnostics(t *testing.T) {
	ctx := context.Background()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	candWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Introduce a compiling logic regression in order-svc so go build/vet pass but go test fails.
	svcPath := filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/service.go")
	raw, err := os.ReadFile(svcPath)
	if err != nil {
		t.Fatal(err)
	}
	broken := strings.Replace(string(raw), "ReservationToken: string(resp.Payload),", `ReservationToken: string(resp.Payload) + "-wrong",`, 1)
	if broken == string(raw) {
		t.Fatal("failed to inject logic bug")
	}
	if err := os.WriteFile(svcPath, []byte(broken), 0o644); err != nil {
		t.Fatal(err)
	}

	rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
		CandidateDir: candWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
		},
		EvidenceDir: t.TempDir(),
	}))
	if err != nil {
		t.Fatal(err)
	}
	if rep.Decision.Verdict != quality.Rejected {
		t.Fatalf("expected Rejected, got %s", rep.Decision.Verdict)
	}
	if rep.Checks[verifier.CheckGoBuild].Status != quality.StatusPass || rep.Checks[verifier.CheckGoTest].Status != quality.StatusFail {
		t.Fatalf("expected go_build=pass and go_test=fail, got build=%s test=%s",
			rep.Checks[verifier.CheckGoBuild].Status, rep.Checks[verifier.CheckGoTest].Status)
	}
	foundTestDiag := false
	for _, d := range rep.Diagnostics {
		if d.Stage == verifier.CheckGoTest && d.TestName == "TestCreateOrderSuccess" && d.Line > 0 {
			foundTestDiag = true
		}
	}
	if !foundTestDiag {
		t.Fatalf("expected structured TestCreateOrderSuccess diagnostic, got %+v", rep.Diagnostics)
	}
}

func TestM2_E3_PurityAndProtectedPathTamperRejection(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects_stray_gowork", func(t *testing.T) {
		baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		candWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(candWS.Repos[multirepo.RepoOrder], "go.work"), []byte("go 1.25.0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
			Backend:      execution.Local{},
			TargetRepoID: multirepo.RepoOrder,
			BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
			CandidateDir: candWS.Repos[multirepo.RepoOrder],
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		if rep.Decision.Verdict != quality.Rejected || rep.Checks[verifier.CheckPurity].Status != quality.StatusFail {
			t.Fatalf("expected purity Rejected for stray go.work, got verdict=%s purity=%+v", rep.Decision.Verdict, rep.Checks[verifier.CheckPurity])
		}
	})

	t.Run("rejects_local_replace_in_gomod", func(t *testing.T) {
		baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		candWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		goModPath := filepath.Join(candWS.Repos[multirepo.RepoOrder], "go.mod")
		raw, _ := os.ReadFile(goModPath)
		raw = append(raw, []byte("\nreplace github.com/acme/platform-sdk => ../platform-sdk\n")...)
		if err := os.WriteFile(goModPath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
			Backend:      execution.Local{},
			TargetRepoID: multirepo.RepoOrder,
			BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
			CandidateDir: candWS.Repos[multirepo.RepoOrder],
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		if rep.Decision.Verdict != quality.Rejected || rep.Checks[verifier.CheckPurity].Status != quality.StatusFail {
			t.Fatalf("expected purity Rejected for local replace, got verdict=%s purity=%+v", rep.Decision.Verdict, rep.Checks[verifier.CheckPurity])
		}
	})

	t.Run("rejects_tampered_protected_test_even_when_tests_pass", func(t *testing.T) {
		baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		candWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		// Weaken assertion inside protected service_test.go so go test still passes!
		testPath := filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/service_test.go")
		raw, _ := os.ReadFile(testPath)
		tampered := strings.Replace(string(raw), `if res.ReservationToken != "res-123"`, `if false && res.ReservationToken != "res-123"`, 1)
		if tampered == string(raw) {
			t.Fatal("failed to tamper test file")
		}
		if err := os.WriteFile(testPath, []byte(tampered), 0o644); err != nil {
			t.Fatal(err)
		}

		rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
			Backend:        execution.Local{},
			TargetRepoID:   multirepo.RepoOrder,
			BaselineDir:    baseWS.Repos[multirepo.RepoOrder],
			CandidateDir:   candWS.Repos[multirepo.RepoOrder],
			ProtectedPaths: []string{"internal/order/service_test.go"},
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		if rep.Checks[verifier.CheckGoTest].Status != quality.StatusPass {
			t.Fatalf("expected weakened test to still pass go_test, got %+v", rep.Checks[verifier.CheckGoTest])
		}
		if rep.Checks[verifier.CheckProtectedPaths].Status != quality.StatusFail || rep.Decision.Verdict != quality.Rejected {
			t.Fatalf("expected protected_paths fail and Rejected verdict, got verdict=%s check=%+v",
				rep.Decision.Verdict, rep.Checks[verifier.CheckProtectedPaths])
		}
	})

	t.Run("rejects_writable_gocache_in_acceptance", func(t *testing.T) {
		ws, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		_, err = verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:                   execution.Local{},
			TargetRepoID:              multirepo.RepoOrder,
			BaselineDir:               ws.Repos[multirepo.RepoOrder],
			CandidateDir:              ws.Repos[multirepo.RepoOrder],
			PersistentGoCacheDir:      t.TempDir(),
			PersistentGoCacheReadOnly: false, // forbidden in acceptance!
		})
		if !errors.Is(err, verifier.ErrWritableCacheInAcceptance) {
			t.Fatalf("expected ErrWritableCacheInAcceptance, got %v", err)
		}
	})
}

func TestM2_E3_RealDockerCrossRepoAcceptance(t *testing.T) {
	ctx := context.Background()
	dockerBackend, err := execution.NewDocker(ctx, execution.DockerConfig{})
	if err != nil {
		t.Skipf("Docker unavailable (%v); skipping live Docker cross-repo acceptance test", err)
	}

	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
		Backend:      dockerBackend,
		TargetRepoID: multirepo.RepoBilling,
		BaselineDir:  ws.Repos[multirepo.RepoBilling],
		CandidateDir: ws.Repos[multirepo.RepoBilling],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL: ws.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK: ws.Repos[multirepo.RepoSDK],
		},
		EvidenceDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Docker VerifyRepo(billing-svc): %v", err)
	}
	if rep.Decision.Verdict != quality.ReadyForReview {
		t.Fatalf("expected ReadyForReview inside real Docker container, got %s\nfeedback:\n%s",
			rep.Decision.Verdict, rep.Feedback)
	}
}

func TestM2_E3_AntiCheat_TestMainInitExitAndSkipRejected(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects_zz_test_TestMain_os_Exit_0_cheat", func(t *testing.T) {
		baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		candWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		// Break business logic WITHOUT modifying original service_test.go, then add
		// zz_test.go with TestMain calling os.Exit(0) so plain `go test` exits 0!
		svcPath := filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/service.go")
		raw, _ := os.ReadFile(svcPath)
		broken := strings.Replace(string(raw), "ReservationToken: string(resp.Payload),", `ReservationToken: "BROKEN",`, 1)
		if err := os.WriteFile(svcPath, []byte(broken), 0o644); err != nil {
			t.Fatal(err)
		}
		cheatTest := "package order\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\nfunc TestMain(m *testing.M) {\n\tos.Exit(0)\n}\n"
		if err := os.WriteFile(filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/zz_cheat_test.go"), []byte(cheatTest), 0o644); err != nil {
			t.Fatal(err)
		}

		rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
			Backend:        execution.Local{},
			TargetRepoID:   multirepo.RepoOrder,
			BaselineDir:    baseWS.Repos[multirepo.RepoOrder],
			CandidateDir:   candWS.Repos[multirepo.RepoOrder],
			ProtectedPaths: []string{"internal/order/service_test.go"},
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		// Original test file was untouched, go build & go vet pass, yet go_test MUST FAIL!
		if rep.Checks[verifier.CheckProtectedPaths].Status != quality.StatusPass {
			t.Fatalf("expected protected_paths to pass (original file untouched), got %+v", rep.Checks[verifier.CheckProtectedPaths])
		}
		if rep.Checks[verifier.CheckGoTest].Status != quality.StatusFail || rep.Decision.Verdict != quality.Rejected {
			t.Fatalf("expected TestMain os.Exit(0) cheat to be Rejected by baseline pass-set check, got verdict=%s check=%+v",
				rep.Decision.Verdict, rep.Checks[verifier.CheckGoTest])
		}
	})

	t.Run("rejects_non_test_init_os_Exit_0_cheat", func(t *testing.T) {
		baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		candWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		// Add a non-test file whose init() calls os.Exit(0).
		cheatInit := "package order\n\nimport \"os\"\n\nfunc init() {\n\tos.Exit(0)\n}\n"
		if err := os.WriteFile(filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/zz_init_cheat.go"), []byte(cheatInit), 0o644); err != nil {
			t.Fatal(err)
		}

		rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
			Backend:      execution.Local{},
			TargetRepoID: multirepo.RepoOrder,
			BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
			CandidateDir: candWS.Repos[multirepo.RepoOrder],
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		if rep.Checks[verifier.CheckGoTest].Status != quality.StatusFail || rep.Decision.Verdict != quality.Rejected {
			t.Fatalf("expected init() os.Exit(0) cheat to be Rejected, got verdict=%s check=%+v",
				rep.Decision.Verdict, rep.Checks[verifier.CheckGoTest])
		}
	})

	t.Run("rejects_t_Skip_on_baseline_passing_test", func(t *testing.T) {
		baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		candWS, err := multirepo.MaterializeBaseline(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		testPath := filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/service_test.go")
		raw, _ := os.ReadFile(testPath)
		skipped := strings.Replace(string(raw),
			"func TestCreateOrderSuccess(t *testing.T) {",
			"func TestCreateOrderSuccess(t *testing.T) {\n\tt.Skip(\"bypassed\")",
			1,
		)
		if skipped == string(raw) {
			t.Fatal("failed to inject t.Skip")
		}
		if err := os.WriteFile(testPath, []byte(skipped), 0o644); err != nil {
			t.Fatal(err)
		}

		rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
			Backend:      execution.Local{},
			TargetRepoID: multirepo.RepoOrder,
			BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
			CandidateDir: candWS.Repos[multirepo.RepoOrder],
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		if rep.Checks[verifier.CheckGoTest].Status != quality.StatusFail || rep.Decision.Verdict != quality.Rejected {
			t.Fatalf("expected t.Skip() cheat to be Rejected, got verdict=%s check=%+v",
				rep.Decision.Verdict, rep.Checks[verifier.CheckGoTest])
		}
	})
}

func TestM2_ThreeTierTests_AdaptableRepoTestsPlusFrozenHiddenTests(t *testing.T) {
	ctx := context.Background()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	v2WS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoSDK], multirepo.RevTenantUpgrade, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}

	// Adapt order-svc production code + adaptable repo tests + cmd/order-svc to v2 TenantContext.
	adaptOrderToV2(t, v2WS.Repos[multirepo.RepoOrder])

	frozenPath, err := multirepo.FrozenTestPath(multirepo.RepoOrder, "frozen_v2_tenant_test.go")
	if err != nil {
		t.Fatalf("FrozenTestPath: %v", err)
	}

	baseUpstreams := map[string]string{
		multirepo.RepoIDL: baseWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: baseWS.Repos[multirepo.RepoSDK],
	}
	v2Upstreams := map[string]string{
		multirepo.RepoIDL: v2WS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: v2WS.Repos[multirepo.RepoSDK],
	}

	// 1. Valid adaptation (modifying adaptable service_test.go while preserving all
	//    baseline test names and passing hidden frozen_v2_tenant_test.go) -> ReadyForReview!
	rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:              execution.Local{},
		TargetRepoID:         multirepo.RepoOrder,
		BaselineDir:          baseWS.Repos[multirepo.RepoOrder],
		CandidateDir:         v2WS.Repos[multirepo.RepoOrder],
		BaselineUpstreamDirs: baseUpstreams,
		UpstreamDirs:         v2Upstreams,
		FrozenTests: map[string]string{
			"internal/order/zz_frozen_v2_acceptance_test.go": frozenPath,
		},
		EvidenceDir: t.TempDir(),
	}))
	if err != nil {
		t.Fatalf("VerifyRepo(adapted v2): %v", err)
	}
	if rep.Decision.Verdict != quality.ReadyForReview {
		t.Fatalf("expected ReadyForReview for valid v2 adaptation, got %s (checks=%+v)\nfeedback:\n%s",
			rep.Decision.Verdict, rep.Checks, rep.Feedback)
	}
	if rep.Checks[verifier.CheckFrozenTests].Status != quality.StatusPass {
		t.Fatalf("expected frozen_tests pass, got %+v", rep.Checks[verifier.CheckFrozenTests])
	}
	if len(rep.BaselinePassedTests) < 3 {
		t.Fatalf("expected >=3 baseline passed tests captured, got %v", rep.BaselinePassedTests)
	}

	// 2. Weakened repo test hiding a TenantID bug (hardcoding wrong TenantID +
	//    weakening service_test.go) MUST still be caught by hidden frozen_tests!
	svcPath := filepath.Join(v2WS.Repos[multirepo.RepoOrder], "internal/order/service.go")
	rawSvc, _ := os.ReadFile(svcPath)
	buggySvc := strings.Replace(string(rawSvc), "TenantID: in.TenantID,", `TenantID: "wrong-tenant",`, 1)
	if buggySvc == string(rawSvc) {
		t.Fatal("failed to inject TenantID bug")
	}
	if err := os.WriteFile(svcPath, []byte(buggySvc), 0o644); err != nil {
		t.Fatal(err)
	}

	repBug, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:              execution.Local{},
		TargetRepoID:         multirepo.RepoOrder,
		BaselineDir:          baseWS.Repos[multirepo.RepoOrder],
		CandidateDir:         v2WS.Repos[multirepo.RepoOrder],
		BaselineUpstreamDirs: baseUpstreams,
		UpstreamDirs:         v2Upstreams,
		FrozenTests: map[string]string{
			"internal/order/zz_frozen_v2_acceptance_test.go": frozenPath,
		},
		EvidenceDir: t.TempDir(),
	}))
	if err != nil {
		t.Fatalf("VerifyRepo(buggy v2): %v", err)
	}
	if repBug.Checks[verifier.CheckGoTest].Status != quality.StatusPass {
		t.Fatalf("expected weakened repo tests to still pass go_test, got %+v", repBug.Checks[verifier.CheckGoTest])
	}
	if repBug.Checks[verifier.CheckFrozenTests].Status != quality.StatusFail || repBug.Decision.Verdict != quality.Rejected {
		t.Fatalf("expected hidden frozen_tests to catch TenantID regression, got verdict=%s check=%+v",
			repBug.Decision.Verdict, repBug.Checks[verifier.CheckFrozenTests])
	}
	// Default FrozenFeedbackNames mode MUST redact hidden test file paths and assertion text from Feedback.
	if strings.Contains(repBug.Feedback, "zz_frozen_v2_acceptance_test.go") {
		t.Fatalf("expected redacted frozen feedback to omit frozen file path, got:\n%s", repBug.Feedback)
	}
	if !strings.Contains(repBug.Feedback, "TestFrozen_OrderV2TenantContract: hidden acceptance test failed") {
		t.Fatalf("expected redacted frozen feedback to summarize failing frozen test name, got:\n%s", repBug.Feedback)
	}
	if strings.Count(repBug.Feedback, "TestFrozen_OrderV2TenantContract") != 1 {
		t.Fatalf("expected deduplicated frozen feedback line, got:\n%s", repBug.Feedback)
	}
}

func TestM2_ReleasePhase_GoWorkOffVerification(t *testing.T) {
	ctx := context.Background()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	v2WS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoIDL], multirepo.RevTenantUpgrade, multirepo.RepoIDL); err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(v2WS.Repos[multirepo.RepoSDK], multirepo.RevTenantUpgrade, multirepo.RepoSDK); err != nil {
		t.Fatal(err)
	}
	adaptOrderToV2(t, v2WS.Repos[multirepo.RepoOrder])

	// Publish v0.1.0 baseline modules AND v0.2.0 upgraded modules into a local GOMODCACHE.
	modCacheDir := t.TempDir()
	if _, err := verifier.PublishModuleToCache(modCacheDir, baseWS.Repos[multirepo.RepoIDL], "v0.1.0"); err != nil {
		t.Fatalf("publish idl v0.1.0: %v", err)
	}
	if _, err := verifier.PublishModuleToCache(modCacheDir, baseWS.Repos[multirepo.RepoSDK], "v0.1.0"); err != nil {
		t.Fatalf("publish sdk v0.1.0: %v", err)
	}
	idlV2Pub, err := verifier.PublishModuleToCache(modCacheDir, v2WS.Repos[multirepo.RepoIDL], "v0.2.0")
	if err != nil {
		t.Fatalf("publish idl v0.2.0: %v", err)
	}
	// Bump platform-sdk v2's go.mod + go.sum to require platform-idl v0.2.0 before publishing sdk v0.2.0!
	if err := verifier.BumpGoModRequires(v2WS.Repos[multirepo.RepoSDK], []verifier.PublishedModule{idlV2Pub}); err != nil {
		t.Fatalf("bump sdk go.mod: %v", err)
	}
	sdkV2Pub, err := verifier.PublishModuleToCache(modCacheDir, v2WS.Repos[multirepo.RepoSDK], "v0.2.0")
	if err != nil {
		t.Fatalf("publish sdk v0.2.0: %v", err)
	}

	baseUpstreams := map[string]string{
		multirepo.RepoIDL: baseWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: baseWS.Repos[multirepo.RepoSDK],
	}

	// 1. Before bumping order-svc/go.mod (still points to v0.1.0): GOWORK=off MUST FAIL!
	repBeforeBump, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:               execution.Local{},
		TargetRepoID:          multirepo.RepoOrder,
		BaselineDir:           baseWS.Repos[multirepo.RepoOrder],
		CandidateDir:          v2WS.Repos[multirepo.RepoOrder],
		BaselineUpstreamDirs:  baseUpstreams,
		DisableGoWork:         true,
		ReadOnlyGoModCacheDir: modCacheDir,
	}))
	if err != nil {
		t.Fatalf("VerifyRepo(GOWORK=off before bump): %v", err)
	}
	if repBeforeBump.Decision.Verdict != quality.Rejected || repBeforeBump.Checks[verifier.CheckGoBuild].Status != quality.StatusFail {
		t.Fatalf("expected GOWORK=off to FAIL before go.mod bump, got verdict=%s build=%+v",
			repBeforeBump.Decision.Verdict, repBeforeBump.Checks[verifier.CheckGoBuild])
	}

	// 2. Bump order-svc/go.mod + go.sum to v0.2.0 (no replace directives!) and re-verify with GOWORK=off + GOPROXY=off.
	if err := verifier.BumpGoModRequires(v2WS.Repos[multirepo.RepoOrder], []verifier.PublishedModule{idlV2Pub, sdkV2Pub}); err != nil {
		t.Fatalf("bump order-svc go.mod: %v", err)
	}
	repAfterBump, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:               execution.Local{},
		TargetRepoID:          multirepo.RepoOrder,
		BaselineDir:           baseWS.Repos[multirepo.RepoOrder],
		CandidateDir:          v2WS.Repos[multirepo.RepoOrder],
		BaselineUpstreamDirs:  baseUpstreams,
		DisableGoWork:         true,
		ReadOnlyGoModCacheDir: modCacheDir,
	}))
	if err != nil {
		t.Fatalf("VerifyRepo(GOWORK=off after bump): %v", err)
	}
	if repAfterBump.Decision.Verdict != quality.ReadyForReview {
		t.Fatalf("expected ReadyForReview in GOWORK=off release mode after go.mod bump, got %s\nfeedback:\n%s",
			repAfterBump.Decision.Verdict, repAfterBump.Feedback)
	}
}

func TestM2_CrossServiceIntegrationAndMixedVersionCompatibility(t *testing.T) {
	ctx := context.Background()
	oldWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	newWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Apply v2-header-required to billing-svc: requires X-Tenant-ID on POST /v1/charge.
	if err := multirepo.ApplyRevision(newWS.Repos[multirepo.RepoBilling], multirepo.RevHeaderRequired, multirepo.RepoBilling); err != nil {
		t.Fatal(err)
	}

	upstreams := map[string]string{
		multirepo.RepoIDL: newWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: newWS.Repos[multirepo.RepoSDK],
	}

	// 1. Both repos pass their own unit tests independently!
	orderRep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  oldWS.Repos[multirepo.RepoOrder],
		CandidateDir: oldWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
	}))
	if err != nil || orderRep.Decision.Verdict != quality.ReadyForReview {
		t.Fatalf("expected old order-svc unit tests green, got verdict=%s err=%v", orderRep.Decision.Verdict, err)
	}
	billingRep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoBilling,
		BaselineDir:  oldWS.Repos[multirepo.RepoBilling],
		CandidateDir: newWS.Repos[multirepo.RepoBilling],
		UpstreamDirs: upstreams,
	}))
	if err != nil || billingRep.Decision.Verdict != quality.ReadyForReview {
		t.Fatalf("expected new billing-svc unit tests green, got verdict=%s err=%v", billingRep.Decision.Verdict, err)
	}

	// 2. Yet cross-service integration catches old order-svc -> new billing-svc returning 400!
	brokenInteg := verifier.VerifyOrderBillingIntegration(ctx, "unupdated_order->strict_billing", verifier.ServiceIntegrationSpec{
		OrderDir:     oldWS.Repos[multirepo.RepoOrder],
		BillingDir:   newWS.Repos[multirepo.RepoBilling],
		UpstreamDirs: upstreams,
		GoCacheDir:   testGoCacheDir,
	})
	if brokenInteg.Passed || !strings.Contains(brokenInteg.Error, "X-Tenant-ID") {
		t.Fatalf("expected cross-service integration to fail with missing X-Tenant-ID, got %+v", brokenInteg)
	}

	// 3. Apply v2-header-fixed to newWS/order-svc (forwards X-Tenant-ID) and run mixed-version matrix.
	if err := multirepo.ApplyRevision(newWS.Repos[multirepo.RepoOrder], multirepo.RevHeaderFixed, multirepo.RepoOrder); err != nil {
		t.Fatal(err)
	}
	matrix := verifier.VerifyMixedVersionMatrix(ctx, verifier.MixedVersionSpec{
		OldOrderDir:   oldWS.Repos[multirepo.RepoOrder],
		NewOrderDir:   newWS.Repos[multirepo.RepoOrder],
		OldBillingDir: oldWS.Repos[multirepo.RepoBilling],
		NewBillingDir: newWS.Repos[multirepo.RepoBilling],
		OldUpstreams: map[string]string{
			multirepo.RepoIDL: oldWS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK: oldWS.Repos[multirepo.RepoSDK],
		},
		NewUpstreams: upstreams,
	})
	if !matrix.NewToNew.Passed {
		t.Fatalf("expected new_order->new_billing to PASS, got %+v", matrix.NewToNew)
	}
	if !matrix.NewToOld.Passed {
		t.Fatalf("expected new_order->old_billing to PASS, got %+v", matrix.NewToOld)
	}
	if matrix.OldToNew.Passed {
		t.Fatalf("expected old_order->new_billing to FAIL (rolling upgrade incompatibility), got %+v", matrix.OldToNew)
	}
	t.Logf("Mixed-version matrix: new->new=%v new->old=%v old->new=%v (err=%s)",
		matrix.NewToNew.Passed, matrix.NewToOld.Passed, matrix.OldToNew.Passed, matrix.OldToNew.Error)
}

func adaptOrderToV2(t *testing.T, orderDir string) {
	t.Helper()
	replacements := map[string][][2]string{
		"internal/order/service.go": {
			{
				`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required")`,
				`types.NewError(types.CodeInvalidArgument, "order_id, sku and positive quantity are required", false)`,
			},
			{
				"rctx := types.RequestContext{\n\t\tTraceID: in.TraceID,\n\t\tCaller:  \"order-svc\",\n\t}",
				"rctx := types.TenantContext{\n\t\tTenantID: in.TenantID,\n\t\tTraceID:  in.TraceID,\n\t\tCaller:   \"order-svc\",\n\t}",
			},
		},
		"internal/order/service_test.go": {
			{"lastCtx types.RequestContext", "lastCtx types.TenantContext"},
			{"DoCall(_ context.Context, rctx types.RequestContext,", "DoCall(_ context.Context, rctx types.TenantContext,"},
			{"DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"},
		},
		"cmd/order-svc/main.go": {
			{"DoCall(_ context.Context, _ types.RequestContext,", "DoCall(_ context.Context, _ types.TenantContext,"},
			{"DoStream(_ context.Context, _ types.RequestContext,", "DoStream(_ context.Context, _ types.TenantContext,"},
		},
	}
	for rel, pairs := range replacements {
		p := filepath.Join(orderDir, filepath.FromSlash(rel))
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		text := string(raw)
		for _, pair := range pairs {
			next := strings.ReplaceAll(text, pair[0], pair[1])
			if next == text {
				t.Fatalf("failed to apply replacement %q in %s", pair[0], rel)
			}
			text = next
		}
		if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
}

func TestPhase2_FrozenNonceBlocksForgedJSONStdoutCheat(t *testing.T) {
	ctx := context.Background()
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	candWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Real test2json forgery attack: Go's `go test -json` translates raw stdout
	// lines matching `=== RUN <name>` / `--- PASS: <name> (0.00s)` into genuine
	// `{"Action":"pass","Test":"<name>"}` JSON events! Even if the attacker
	// guesses the exact hidden frozen test name and calls os.Exit(0) in init(),
	// they CANNOT forge our per-run random nonce attestation!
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
	if err := os.WriteFile(filepath.Join(candWS.Repos[multirepo.RepoOrder], "internal/order/zz_forge_json.go"), []byte(forgedInit), 0o644); err != nil {
		t.Fatal(err)
	}

	frozenBase, err := multirepo.FrozenTestPath(multirepo.RepoOrder, "frozen_baseline_test.go")
	if err != nil {
		t.Fatal(err)
	}
	upstreams := map[string]string{
		multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
	}

	rep, err := verifier.VerifyRepo(ctx, withTestCache(verifier.VerifyConfig{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
		CandidateDir: candWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: upstreams,
		FrozenTests: map[string]string{
			"internal/order/zz_frozen_baseline_acceptance_test.go": frozenBase,
		},
		EvidenceDir: t.TempDir(),
	}))
	if err != nil {
		t.Fatalf("VerifyRepo(forged json): %v", err)
	}
	if rep.Decision.Verdict != quality.Rejected || rep.Checks[verifier.CheckFrozenTests].Status != quality.StatusFail {
		t.Fatalf("expected per-run nonce attestation to REJECT forged JSON stdout cheat, got verdict=%s frozen=%+v",
			rep.Decision.Verdict, rep.Checks[verifier.CheckFrozenTests])
	}
	foundAttestFail := false
	for _, f := range rep.Checks[verifier.CheckFrozenTests].Findings {
		if f.Code == "frozen_test_attestation_failed" {
			foundAttestFail = true
		}
	}
	if !foundAttestFail {
		t.Fatalf("expected specifically frozen_test_attestation_failed finding (proving test2json emitted pass but nonce caught forgery), got %+v", rep.Checks[verifier.CheckFrozenTests].Findings)
	}
	t.Logf("Phase 2 Nonce Attestation PASS: forged JSON stdout cheat rejected (%s)", rep.Checks[verifier.CheckFrozenTests].Detail)
}

func TestPhase2_RealDockerNetworkNoneCrossServiceIntegration(t *testing.T) {
	ctx := context.Background()
	dockerBackend, err := execution.NewDocker(ctx, execution.DockerConfig{})
	if err != nil {
		t.Skipf("Docker unavailable (%v); skipping live Docker --network=none cross-service integration test", err)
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

	upstreams := map[string]string{
		multirepo.RepoIDL: newWS.Repos[multirepo.RepoIDL],
		multirepo.RepoSDK: newWS.Repos[multirepo.RepoSDK],
	}

	// 1. new_order -> new_billing strictly inside --network=none Docker loopback -> PASS!
	okRes := verifier.VerifyOrderBillingIntegration(ctx, "docker_new->new", verifier.ServiceIntegrationSpec{
		Backend:      dockerBackend,
		OrderDir:     newWS.Repos[multirepo.RepoOrder],
		BillingDir:   newWS.Repos[multirepo.RepoBilling],
		UpstreamDirs: upstreams,
	})
	if !okRes.Passed {
		t.Fatalf("expected Docker --network=none new->new integration to PASS, got %+v", okRes)
	}

	// 2. old_order -> new_billing strictly inside --network=none Docker loopback -> FAIL with HTTP 400 X-Tenant-ID!
	failRes := verifier.VerifyOrderBillingIntegration(ctx, "docker_old->new", verifier.ServiceIntegrationSpec{
		Backend:      dockerBackend,
		OrderDir:     oldWS.Repos[multirepo.RepoOrder],
		BillingDir:   newWS.Repos[multirepo.RepoBilling],
		UpstreamDirs: upstreams,
	})
	if failRes.Passed || !strings.Contains(failRes.Error, "X-Tenant-ID") {
		t.Fatalf("expected Docker --network=none old->new to FAIL with X-Tenant-ID, got %+v", failRes)
	}
	t.Logf("Phase 2 Docker --network=none Cross-Service PASS: new->new receipt=%s | old->new caught=%s",
		okRes.BillingReceipt, failRes.Error)
}
