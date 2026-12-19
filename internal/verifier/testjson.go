package verifier

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
)

// TestKey uniquely identifies one Go test (or subtest) within a package.
type TestKey struct {
	Package string `json:"package"`
	Test    string `json:"test"`
}

func (k TestKey) String() string {
	return k.Package + "::" + k.Test
}

// BaselineTestViolation reports a baseline-passing test that was skipped,
// deleted, or bypassed (e.g. via TestMain/init os.Exit(0)) in the candidate.
type BaselineTestViolation struct {
	Code   string  `json:"code"`
	Key    TestKey `json:"key"`
	Detail string  `json:"detail"`
}

// TestJSONSummary aggregates structured events parsed from `go test -json`.
type TestJSONSummary struct {
	Passed       map[TestKey]bool
	Failed       map[TestKey]bool
	Skipped      map[TestKey]bool
	TestOutputs  map[TestKey][]string
	OutputText   string
	NonJSONLines []string
}

type goTestEvent struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
}

// ParseGoTestJSON parses newline-delimited JSON output from `go test -json`.
// Non-JSON lines (such as compiler errors on stderr) are preserved separately
// and appended to OutputText so diagnostics can be extracted cleanly.
func ParseGoTestJSON(stdout, stderr []byte) TestJSONSummary {
	summary := TestJSONSummary{
		Passed:      make(map[TestKey]bool),
		Failed:      make(map[TestKey]bool),
		Skipped:     make(map[TestKey]bool),
		TestOutputs: make(map[TestKey][]string),
	}
	var outBuf strings.Builder

	scanStream := func(data []byte) {
		sc := bufio.NewScanner(bytes.NewReader(data))
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := sc.Text()
			trimmed := strings.TrimSpace(line)
			if trimmed == "" {
				continue
			}
			var ev goTestEvent
			if strings.HasPrefix(trimmed, "{") && json.Unmarshal([]byte(trimmed), &ev) == nil && ev.Action != "" {
				if ev.Output != "" {
					outBuf.WriteString(ev.Output)
				}
				if ev.Test != "" {
					key := TestKey{Package: ev.Package, Test: ev.Test}
					if ev.Output != "" {
						summary.TestOutputs[key] = append(summary.TestOutputs[key], ev.Output)
					}
					switch ev.Action {
					case "pass":
						summary.Passed[key] = true
					case "fail":
						summary.Failed[key] = true
					case "skip":
						summary.Skipped[key] = true
					}
				}
				continue
			}
			summary.NonJSONLines = append(summary.NonJSONLines, line)
			outBuf.WriteString(line)
			outBuf.WriteByte('\n')
		}
	}

	scanStream(stdout)
	scanStream(stderr)
	summary.OutputText = outBuf.String()
	return summary
}

// ExtractTestJSONDiagnostics extracts structured diagnostics from a parsed
// `go test -json` summary, attaching exact TestName, File, Line, and Message
// for every failing test plus any compiler errors.
func ExtractTestJSONDiagnostics(stage string, summary TestJSONSummary, repoMountPrefix string) []Diagnostic {
	var out []Diagnostic
	seen := make(map[string]bool)
	add := func(d Diagnostic) {
		d.File = normalizeDiagPath(d.File, repoMountPrefix)
		d.Message = strings.TrimSpace(d.Message)
		if d.Message == "" {
			return
		}
		key := fmt.Sprintf("%s|%s|%d|%d|%s|%s", d.Stage, d.File, d.Line, d.Column, d.TestName, d.Message)
		if seen[key] {
			return
		}
		seen[key] = true
		out = append(out, d)
	}

	failedKeys := make([]TestKey, 0, len(summary.Failed))
	for k := range summary.Failed {
		failedKeys = append(failedKeys, k)
	}
	slices.SortFunc(failedKeys, func(a, b TestKey) int {
		if a.Package != b.Package {
			return strings.Compare(a.Package, b.Package)
		}
		return strings.Compare(a.Test, b.Test)
	})

	for _, k := range failedKeys {
		emittedForTest := false
		for _, chunk := range summary.TestOutputs[k] {
			for _, rawLine := range strings.Split(chunk, "\n") {
				line := strings.TrimRight(rawLine, "\r")
				if m := goTestLogLineRe.FindStringSubmatch(line); m != nil {
					ln := 0
					_, _ = fmt.Sscanf(m[2], "%d", &ln)
					add(Diagnostic{
						Stage:    stage,
						File:     m[1],
						Line:     ln,
						TestName: k.Test,
						Message:  m[3],
					})
					emittedForTest = true
				}
			}
		}
		if !emittedForTest {
			add(Diagnostic{
				Stage:    stage,
				TestName: k.Test,
				Message:  "test failed",
			})
		}
	}

	// Also extract any compiler errors (e.g. build failures before tests run).
	for _, d := range ParseGoDiagnostics(stage, []byte(summary.OutputText), nil, repoMountPrefix) {
		if d.TestName == "" && d.File != "" && d.Column > 0 {
			add(d)
		} else if len(failedKeys) == 0 {
			add(d)
		}
	}
	return out
}

// CheckBaselinePassSet ensures every test that passed at baseline was neither
// skipped nor silently omitted (deleted or bypassed via TestMain/init os.Exit(0))
// in the candidate's `go test -json` stream.
func CheckBaselinePassSet(baselinePassed []TestKey, candidate TestJSONSummary) []BaselineTestViolation {
	var violations []BaselineTestViolation
	for _, key := range baselinePassed {
		switch {
		case candidate.Skipped[key]:
			violations = append(violations, BaselineTestViolation{
				Code:   "baseline_test_skipped",
				Key:    key,
				Detail: fmt.Sprintf("baseline-passing test %s was skipped in candidate", key.String()),
			})
		case !candidate.Passed[key] && !candidate.Failed[key]:
			violations = append(violations, BaselineTestViolation{
				Code:   "baseline_test_missing",
				Key:    key,
				Detail: fmt.Sprintf("baseline-passing test %s did not execute or emit pass/fail in candidate (deleted or bypassed via early exit)", key.String()),
			})
		}
	}
	return violations
}

// CaptureBaselinePassedTests executes `go test -json -count=1 ./...` on the
// baseline repository and returns the sorted list of tests that emitted
// `"Action":"pass"`. Pre-existing failing tests are naturally excluded.
func CaptureBaselinePassedTests(ctx context.Context, backend execution.Executor, spec OverlaySpec, opts OverlayOptions) ([]TestKey, error) {
	req, cleanup, err := PrepareOverlayRequest(backend, spec, []string{"go", "test", "-json", "-count=1", "./..."}, opts)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	res, err := backend.Run(ctx, req)
	if err != nil {
		return nil, err
	}
	summary := ParseGoTestJSON(res.Stdout, res.Stderr)
	keys := make([]TestKey, 0, len(summary.Passed))
	for k := range summary.Passed {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b TestKey) int {
		if a.Package != b.Package {
			return strings.Compare(a.Package, b.Package)
		}
		return strings.Compare(a.Test, b.Test)
	})
	return keys, nil
}

// extractTestFuncNames parses a Go test file and returns all exported Test*
// function names (excluding TestMain).
func extractTestFuncNames(path string) ([]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name == nil {
			continue
		}
		name := fn.Name.Name
		if strings.HasPrefix(name, "Test") && name != "TestMain" {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names, nil
}
