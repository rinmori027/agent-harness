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
			rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
				Backend:      execution.Local{},
				TargetRepoID: repoID,
				BaselineDir:  ws.Repos[repoID],
				CandidateDir: ws.Repos[repoID],
				UpstreamDirs: upstreams,
				EvidenceDir:  t.TempDir(),
			})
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

	rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
		CandidateDir: baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL: v2WS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK: v2WS.Repos[multirepo.RepoSDK],
		},
		EvidenceDir: t.TempDir(),
	})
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

	rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
		CandidateDir: candWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
		},
		EvidenceDir: t.TempDir(),
	})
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
		rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:      execution.Local{},
			TargetRepoID: multirepo.RepoOrder,
			BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
			CandidateDir: candWS.Repos[multirepo.RepoOrder],
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		})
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
		rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:      execution.Local{},
			TargetRepoID: multirepo.RepoOrder,
			BaselineDir:  baseWS.Repos[multirepo.RepoOrder],
			CandidateDir: candWS.Repos[multirepo.RepoOrder],
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		})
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

		rep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:        execution.Local{},
			TargetRepoID:   multirepo.RepoOrder,
			BaselineDir:    baseWS.Repos[multirepo.RepoOrder],
			CandidateDir:   candWS.Repos[multirepo.RepoOrder],
			ProtectedPaths: []string{"internal/order/service_test.go"},
			UpstreamDirs: map[string]string{
				multirepo.RepoIDL: candWS.Repos[multirepo.RepoIDL],
				multirepo.RepoSDK: candWS.Repos[multirepo.RepoSDK],
			},
		})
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
