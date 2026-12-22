package gate

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	GateFrozenTests    = "frozen_tests"
	frozenAttestPrefix = "HARNESS_FROZEN_ATTEST:"
)

// FrozenTestGate injects hidden acceptance test files into an ephemeral copy of
// the candidate repository and executes them in a fresh isolated container
// seeded from the trusted read-only GoCacheSeedDir (never sharing a writable
// cache with candidate go_test).
//
// Threat model note: Per-run random nonce AST instrumentation detects LLM
// reward hacking (e.g. init()/TestMain printing fake `--- PASS:` JSON lines
// and calling os.Exit(0)) when candidate code does not actively inspect test
// source files on disk. Strong adversarial isolation against actively hostile
// code requires out-of-process black-box ContractGate probes against compiled
// service binaries.
type FrozenTestGate struct{}

func (FrozenTestGate) Name() string { return GateFrozenTests }

func (FrozenTestGate) Run(ctx context.Context, in Input) (Outcome, error) {
	if len(in.FrozenTests) == 0 {
		return Outcome{
			Gate:   GateFrozenTests,
			Status: StatusPass,
			Detail: "no frozen tests configured",
		}, nil
	}

	stageDir, err := os.MkdirTemp("", "harness-frozen-cand-*")
	if err != nil {
		return Outcome{}, err
	}
	defer func() { _ = os.RemoveAll(stageDir) }()

	if err := copyTree(in.CandidateDir, stageDir); err != nil {
		return Outcome{}, fmt.Errorf("stage candidate for frozen tests: %w", err)
	}

	nonce, err := generateRunNonce()
	if err != nil {
		return Outcome{}, fmt.Errorf("generate frozen test nonce: %w", err)
	}

	destKeys := make([]string, 0, len(in.FrozenTests))
	for k := range in.FrozenTests {
		destKeys = append(destKeys, k)
	}
	slices.Sort(destKeys)

	var expectedFrozen []string
	for _, rel := range destKeys {
		srcPath := in.FrozenTests[rel]
		cleanRel, err := sanitizeRelPath(rel)
		if err != nil {
			return Outcome{}, fmt.Errorf("invalid frozen test relative path %q: %w", rel, err)
		}
		raw, err := os.ReadFile(srcPath)
		if err != nil {
			return Outcome{}, fmt.Errorf("read frozen test %s: %w", srcPath, err)
		}
		instrumented, names, err := instrumentFrozenTestSource(srcPath, raw, nonce)
		if err != nil {
			return Outcome{}, fmt.Errorf("instrument frozen test %s: %w", srcPath, err)
		}
		expectedFrozen = append(expectedFrozen, names...)

		dstPath := filepath.Join(stageDir, cleanRel)
		if _, err := os.Stat(dstPath); err == nil {
			return Outcome{}, fmt.Errorf("frozen test path %q collides with existing candidate file", rel)
		}
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return Outcome{}, err
		}
		if err := os.WriteFile(dstPath, instrumented, 0o644); err != nil {
			return Outcome{}, err
		}
	}

	opts := OverlayOptions{
		AcceptanceMode:        true,
		DisableGoWork:         in.DisableGoWork,
		GoCacheSeedDir:        in.GoCacheSeedDir,
		PersistentGoCacheDir:  in.PersistentGoCacheDir,
		PersistentGoCacheRO:   in.PersistentGoCacheRO,
		ReadOnlyGoModCacheDir: in.ReadOnlyGoModCacheDir,
		MaxOutputBytes:        in.MaxOutputBytes,
	}
	req, cleanup, err := PrepareOverlayRequest(in.Backend, OverlaySpec{
		TargetRepoID: in.TargetRepoID,
		TargetDir:    stageDir,
		UpstreamDirs: in.UpstreamDirs,
	}, []string{"go", "test", "-v", "-json", "-count=1", "./..."}, opts)
	if err != nil {
		return Outcome{}, err
	}
	defer cleanup()

	res, err := in.Backend.Run(ctx, req)
	if err != nil {
		return Outcome{}, fmt.Errorf("frozen_tests execution failed: %w", err)
	}
	combined := combineOutput(res.Stdout, res.Stderr)
	evRef, err := storeEvidence(ctx, in.Blobs, combined)
	if err != nil {
		return Outcome{}, err
	}

	summary := ParseGoTestJSON(res.Stdout, res.Stderr)
	passedNames := make(map[string]bool, len(summary.Passed))
	attestedNames := make(map[string]bool, len(summary.Passed))
	for k := range summary.Passed {
		passedNames[k.Test] = true
		wantMarker := frozenAttestMarker(nonce, k.Test)
		for _, line := range summary.TestOutputs[k] {
			if strings.Contains(line, wantMarker) {
				attestedNames[k.Test] = true
				break
			}
		}
	}

	var missingFrozen, unattestedFrozen []string
	for _, fn := range expectedFrozen {
		if !passedNames[fn] {
			missingFrozen = append(missingFrozen, fn)
		} else if !attestedNames[fn] {
			unattestedFrozen = append(unattestedFrozen, fn)
		}
	}

	if res.ExitCode == 0 && len(missingFrozen) == 0 && len(unattestedFrozen) == 0 {
		return Outcome{
			Gate:        GateFrozenTests,
			Status:      StatusPass,
			FrozenNames: expectedFrozen,
			Detail:      fmt.Sprintf("frozen_tests passed (%d hidden acceptance test(s) attested)", len(expectedFrozen)),
			EvidenceRef: evRef,
		}, nil
	}

	mountPrefix := mountPrefixFor(in.Backend, in.TargetRepoID, stageDir)
	var diags []Diagnostic
	if res.ExitCode != 0 || len(summary.Failed) > 0 {
		diags = append(diags, ExtractTestJSONDiagnostics(GateFrozenTests, summary, mountPrefix)...)
	}
	for _, fn := range missingFrozen {
		diags = append(diags, Diagnostic{
			Stage:    GateFrozenTests,
			TestName: fn,
			Message:  fmt.Sprintf("hidden acceptance test %s did not pass", fn),
		})
	}
	for _, fn := range unattestedFrozen {
		diags = append(diags, Diagnostic{
			Stage:    GateFrozenTests,
			TestName: fn,
			Message:  fmt.Sprintf("hidden acceptance test %s emitted pass without per-run nonce attestation", fn),
		})
	}
	if len(diags) == 0 {
		diags = append(diags, Diagnostic{
			Stage:   GateFrozenTests,
			Message: fmt.Sprintf("frozen test run failed with exit %d", res.ExitCode),
		})
	}

	feedbackDiags := redactFrozenFeedback(diags, in.FrozenFeedback)
	return Outcome{
		Gate:          GateFrozenTests,
		Status:        StatusFail,
		Detail:        fmt.Sprintf("frozen_tests failed (exit %d, %d missing pass, %d unattested)", res.ExitCode, len(missingFrozen), len(unattestedFrozen)),
		Diagnostics:   diags,
		FrozenNames:   expectedFrozen,
		FeedbackDiags: feedbackDiags,
		EvidenceRef:   evRef,
	}, nil
}

func redactFrozenFeedback(diags []Diagnostic, mode FrozenFeedbackMode) []Diagnostic {
	if mode == "" {
		mode = FrozenFeedbackNames
	}
	if mode == FrozenFeedbackFull {
		return diags
	}
	var out []Diagnostic
	seen := make(map[string]bool)
	for _, d := range diags {
		switch mode {
		case FrozenFeedbackNone:
			if seen["*"] {
				continue
			}
			seen["*"] = true
			out = append(out, Diagnostic{Stage: GateFrozenTests, Message: "hidden acceptance check failed"})
		default: // FrozenFeedbackNames
			key := d.TestName
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, Diagnostic{
				Stage:    GateFrozenTests,
				TestName: d.TestName,
				Message:  "hidden acceptance test failed",
			})
		}
	}
	return out
}

func generateRunNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func frozenAttestToken(nonce, testName string) string {
	sum := sha256.Sum256([]byte(nonce + "|" + testName))
	return hex.EncodeToString(sum[:16])
}

func frozenAttestMarker(nonce, testName string) string {
	return frozenAttestPrefix + testName + ":" + frozenAttestToken(nonce, testName)
}

func instrumentFrozenTestSource(filename string, raw []byte, nonce string) ([]byte, []string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, raw, parser.ParseComments)
	if err != nil {
		return nil, nil, err
	}

	type injection struct {
		offset  int
		snippet string
		name    string
	}
	var injs []injection
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name == nil || fn.Body == nil {
			continue
		}
		name := fn.Name.Name
		if !strings.HasPrefix(name, "Test") || name == "TestMain" {
			continue
		}
		if fn.Type == nil || fn.Type.Params == nil || len(fn.Type.Params.List) == 0 {
			continue
		}
		param := fn.Type.Params.List[0]
		if len(param.Names) == 0 || param.Names[0].Name == "" || param.Names[0].Name == "_" {
			return nil, nil, fmt.Errorf("frozen test %s in %s must declare a named *testing.T parameter (unnamed '_' cannot be attested)", name, filename)
		}
		tVar := param.Names[0].Name
		lbraceOffset := fset.Position(fn.Body.Lbrace).Offset + 1
		marker := frozenAttestMarker(nonce, name)
		snippet := fmt.Sprintf("\n\t%s.Cleanup(func() { if !%s.Failed() && !%s.Skipped() { %s.Log(%q) } })\n",
			tVar, tVar, tVar, tVar, marker)
		injs = append(injs, injection{offset: lbraceOffset, snippet: snippet, name: name})
	}

	slices.SortFunc(injs, func(a, b injection) int { return b.offset - a.offset })
	out := string(raw)
	names := make([]string, 0, len(injs))
	for _, inj := range injs {
		if inj.offset < 0 || inj.offset > len(out) {
			return nil, nil, fmt.Errorf("invalid AST offset %d in %s", inj.offset, filename)
		}
		out = out[:inj.offset] + inj.snippet + out[inj.offset:]
		names = append(names, inj.name)
	}
	slices.Sort(names)
	return []byte(out), names, nil
}
