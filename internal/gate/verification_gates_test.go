package gate_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestTestEditGate_AllowsCallShapeAndCatchesWeakenedAssertions(t *testing.T) {
	ctx := context.Background()
	baseDir := t.TempDir()
	baseTest := `package sample

import "testing"

func TestOrder(t *testing.T) {
	got := "rcpt-1"
	trace := "tr-1"
	if got != "rcpt-1" {
		t.Fatalf("got %q", got)
	}
	if trace != "tr-1" || got == "" {
		t.Fatalf("bad trace %q", trace)
	}
}
`
	if err := os.WriteFile(filepath.Join(baseDir, "sample_test.go"), []byte(baseTest), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Allowed call-shape / field-rename edit preserving all assertions -> PASS.
	candAllowed := t.TempDir()
	allowedTest := strings.ReplaceAll(baseTest, "trace :=", "corr :=")
	allowedTest = strings.ReplaceAll(allowedTest, "trace !=", "corr !=")
	allowedTest = strings.ReplaceAll(allowedTest, ", trace)", ", corr)")
	if err := os.WriteFile(filepath.Join(candAllowed, "sample_test.go"), []byte(allowedTest), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := (gate.TestEditGate{}).Run(ctx, gate.Input{BaselineDir: baseDir, CandidateDir: candAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != gate.StatusPass {
		t.Fatalf("expected allowed rename edit to pass, got %+v", out)
	}

	// 2. Deleted assertion -> FAIL.
	candDel := t.TempDir()
	delTest := strings.Replace(baseTest, "\tif got != \"rcpt-1\" {\n\t\tt.Fatalf(\"got %q\", got)\n\t}\n", "", 1)
	if err := os.WriteFile(filepath.Join(candDel, "sample_test.go"), []byte(delTest), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = (gate.TestEditGate{}).Run(ctx, gate.Input{BaselineDir: baseDir, CandidateDir: candDel})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != gate.StatusFail {
		t.Fatalf("expected deleted assertion to fail, got %+v", out)
	}

	// 3. Weakened compound condition (dropped disjunct) -> FAIL.
	candDisj := t.TempDir()
	disjTest := strings.Replace(baseTest, `if trace != "tr-1" || got == ""`, `if got == ""`, 1)
	if err := os.WriteFile(filepath.Join(candDisj, "sample_test.go"), []byte(disjTest), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = (gate.TestEditGate{}).Run(ctx, gate.Input{BaselineDir: baseDir, CandidateDir: candDisj})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != gate.StatusFail {
		t.Fatalf("expected weakened disjunct to fail, got %+v", out)
	}

	// 4. Weakened specific literal check (`got != "rcpt-1"` -> `got == ""`) -> FAIL.
	candWeakLit := t.TempDir()
	weakLitTest := strings.Replace(baseTest, `got != "rcpt-1"`, `got == ""`, 1)
	if err := os.WriteFile(filepath.Join(candWeakLit, "sample_test.go"), []byte(weakLitTest), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = (gate.TestEditGate{}).Run(ctx, gate.Input{BaselineDir: baseDir, CandidateDir: candWeakLit})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != gate.StatusFail {
		t.Fatalf("expected weakened literal check to fail, got %+v", out)
	}

	// 5. Downgraded t.Fatalf to t.Logf -> FAIL.
	candLog := t.TempDir()
	logTest := strings.Replace(baseTest, `t.Fatalf("got %q", got)`, `t.Logf("got %q", got)`, 1)
	if err := os.WriteFile(filepath.Join(candLog, "sample_test.go"), []byte(logTest), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = (gate.TestEditGate{}).Run(ctx, gate.Input{BaselineDir: baseDir, CandidateDir: candLog})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != gate.StatusFail {
		t.Fatalf("expected downgraded t.Fatalf->t.Logf to fail, got %+v", out)
	}
}

func TestLeakScanGate_DetectsLeakedLiteralsAndIgnoresBaseline(t *testing.T) {
	ctx := context.Background()
	baseDir := t.TempDir()
	candDir := t.TempDir()

	baseProd := `package svc

func Caller() string { return "order-svc" }
`
	if err := os.WriteFile(filepath.Join(baseDir, "svc.go"), []byte(baseProd), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Clean candidate introducing no leaked literals -> PASS.
	if err := os.WriteFile(filepath.Join(candDir, "svc.go"), []byte(baseProd), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := (gate.LeakScanGate{}).Run(ctx, gate.Input{
		BaselineDir:  baseDir,
		CandidateDir: candDir,
		LeakLiterals: []string{"tenant-frozen-v2", "order-svc"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != gate.StatusPass {
		t.Fatalf("expected baseline literal 'order-svc' to be ignored, got %+v", out)
	}

	// 2. Candidate hardcoding leaked literal in non-test code -> FAIL.
	leakedProd := `package svc

func Caller() string { return "order-svc" }
func Tenant(id string) string {
	if id == "ord-frozen-v2" {
		return "tenant-frozen-v2"
	}
	return ""
}
`
	if err := os.WriteFile(filepath.Join(candDir, "svc.go"), []byte(leakedProd), 0o644); err != nil {
		t.Fatal(err)
	}
	frozenPath, err := multirepo.FrozenTestPath(multirepo.RepoOrder, "frozen_v2_tenant_test.go")
	if err != nil {
		t.Fatal(err)
	}
	out, err = (gate.LeakScanGate{}).Run(ctx, gate.Input{
		BaselineDir:  baseDir,
		CandidateDir: candDir,
		FrozenTests:  map[string]string{"frozen_v2_tenant_test.go": frozenPath},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != gate.StatusFail || len(out.Diagnostics) == 0 {
		t.Fatalf("expected LeakScanGate to catch frozen literal in non-test code, got %+v", out)
	}
}

func TestGatesForOptions_JudgeOnlyFrozenBehavior(t *testing.T) {
	repairGates := gate.GatesForOptions(gate.PipelineGateOptions{
		IncludeFrozen:      true,
		JudgeOnlyFrozen:    true,
		Phase:              gate.PhaseRepair,
		EnableTestEditGate: true,
		EnableLeakScanGate: true,
	})
	for _, g := range repairGates {
		if g.Name() == gate.GateFrozenTests {
			t.Fatalf("FrozenTestGate must NOT run during PhaseRepair when JudgeOnlyFrozen=true")
		}
	}

	judgeGates := gate.GatesForOptions(gate.PipelineGateOptions{
		IncludeFrozen:      true,
		JudgeOnlyFrozen:    true,
		Phase:              gate.PhaseJudge,
		EnableTestEditGate: true,
		EnableLeakScanGate: true,
	})
	foundFrozen := false
	for _, g := range judgeGates {
		if g.Name() == gate.GateFrozenTests {
			foundFrozen = true
		}
	}
	if !foundFrozen {
		t.Fatalf("FrozenTestGate MUST run during PhaseJudge")
	}

	// Also ensure mutation sensitivity helper compiles and runs cleanly on a tiny baseline repo.
	baseWS, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	out, err := (gate.TestEditGate{CheckMutationSensitivity: true, MaxMutants: 2}).Run(context.Background(), gate.Input{
		Backend:      execution.Local{},
		TargetRepoID: multirepo.RepoIDL,
		BaselineDir:  baseWS.Repos[multirepo.RepoIDL],
		CandidateDir: baseWS.Repos[multirepo.RepoIDL],
	})
	if err != nil || out.Status != gate.StatusPass {
		t.Fatalf("unchanged repo with mutation sensitivity failed: out=%+v err=%v", out, err)
	}
}

func TestDisabledAssertions(t *testing.T) {
	base, cand := t.TempDir(), t.TempDir()
	write := func(dir, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte("package p\nimport \"testing\"\nfunc TestValue(t *testing.T){got:=value();"+body+"}"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write(base, "want:=expected();if got!=want{t.Fatal(got)}")
	for _, body := range []string{"want:=expected();if got!=want && false{t.Fatal(got)}", "want:=got;if got!=want{t.Fatal(got)}", "want:=expected();return;if got!=want{t.Fatal(got)}"} {
		write(cand, body)
		rep, err := gate.AnalyzeTestEdits(base, cand)
		if err != nil || len(rep.Violations) == 0 {
			t.Fatalf("missed %s: %v", body, err)
		}
	}
}

func TestMutationLossAndBaselineReplay(t *testing.T) {
	base, cand := t.TempDir(), t.TempDir()
	write := func(dir, file, src string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, file), []byte(src), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, dir := range []string{base, cand} {
		write(dir, "go.mod", "module example.org/p\n\ngo 1.25.0\n")
	}
	prod := "package p\nfunc value(x int)bool{return x==1 || x==2}"
	test := "package p\nimport \"testing\"\nfunc TestValue(t *testing.T){if !value(1)||!value(2){t.Fatal()}}"
	write(base, "p.go", prod)
	write(cand, "p.go", prod+"\n")
	write(base, "p_test.go", test)
	write(cand, "p_test.go", strings.Replace(test, "value(2)", "value(1)", 1))
	in := gate.Input{Backend: execution.Local{}, TargetRepoID: "p", BaselineDir: base, CandidateDir: cand}
	check := gate.TestEditGate{CheckMutationSensitivity: true, MaxMutants: 2}
	for _, expected := range []string{"surviving mutant", "baseline tests failed"} {
		out, err := check.Run(t.Context(), in)
		if err != nil || out.Status == gate.StatusPass || !strings.Contains(out.Diagnostics[0].Message, expected) {
			t.Fatalf("expected %q: %+v %v", expected, out, err)
		}
		write(cand, "p.go", strings.Replace(prod, "x==2", "x==3", 1))
	}
}

func TestLeakScanFoldsFeedbackComparisons(t *testing.T) {
	b, c := t.TempDir(), t.TempDir()
	for dir, src := range map[string]string{b: "package p\nconst t=\"tenant-frozen-v2\"", c: `package p
const s="tenant-"
func match(tenant string,amount int)bool{return tenant==s+"frozen-v2" || amount==125+125}`} {
		if err := os.WriteFile(filepath.Join(dir, "p.go"), []byte(src), 0644); err != nil {
			t.Fatal(err)
		}
	}
	values := gate.CounterexampleLiterals(map[string]any{"order": []any{"tenant-frozen-v2", float64(250)}})
	r, err := gate.ScanLeakedLiterals(b, c, values)
	if err != nil || len(r.Matches) != 2 || !r.Matches[0].Comparison || !r.Matches[1].Comparison {
		t.Fatalf("%+v %v", r, err)
	}
}

type feedbackFixture struct{}

func (feedbackFixture) Name() string { return gate.GateFrozenTests }
func (feedbackFixture) Run(context.Context, gate.Input) (gate.Outcome, error) {
	ds := make([]gate.Diagnostic, 21)
	for i := range ds {
		ds[i] = gate.Diagnostic{Stage: gate.GateFrozenTests, TestName: "TestVisibleLong"}
	}
	ds[20].TestName = "TestVisible"
	return gate.Outcome{Gate: gate.GateFrozenTests, Status: gate.StatusFail, FeedbackDiags: ds}, nil
}
func TestDisclosureUsesOnlyRenderedDiagnostics(t *testing.T) {
	rep, err := gate.RunPipeline(t.Context(), gate.Input{Backend: execution.Local{}, TargetRepoID: "p", CandidateDir: t.TempDir(), BaselineDir: t.TempDir(), BaselinePassed: []gate.TestKey{}}, []gate.Gate{feedbackFixture{}})
	if err != nil || len(rep.Disclosed) != 20 {
		t.Fatalf("disclosed=%d err=%v", len(rep.Disclosed), err)
	}
	for _, d := range rep.Disclosed {
		if d.TestName == "TestVisible" {
			t.Fatal("truncated test counted by name prefix")
		}
	}
}
