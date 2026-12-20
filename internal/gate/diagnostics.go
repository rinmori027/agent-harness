package gate

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Diagnostic is one structured compiler, vet, test, purity, or contract failure.
type Diagnostic struct {
	Stage    string `json:"stage"`
	File     string `json:"file,omitempty"`
	Line     int    `json:"line,omitempty"`
	Column   int    `json:"column,omitempty"`
	TestName string `json:"test_name,omitempty"`
	Message  string `json:"message"`
}

// TestKey uniquely identifies one Go test or subtest within a package.
type TestKey struct {
	Package string `json:"package"`
	Test    string `json:"test"`
}

func (k TestKey) String() string { return k.Package + "::" + k.Test }

// ParseTestKey splits "pkg::TestName" back into a TestKey.
func ParseTestKey(s string) (TestKey, bool) {
	pkg, test, ok := strings.Cut(s, "::")
	if !ok || pkg == "" || test == "" {
		return TestKey{}, false
	}
	return TestKey{Package: pkg, Test: test}, true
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

var (
	goCompilerLineRe = regexp.MustCompile(`^(\.?/?[^\s:]+\.go):(\d+)(?::(\d+))?:\s*(.+)$`)
	goTestFailRe     = regexp.MustCompile(`^\s*--- FAIL:\s+(\S+)\s+\([^)]*\)\s*$`)
	goTestLogLineRe  = regexp.MustCompile(`^\s+([^\s:]+\.go):(\d+):\s*(.+)$`)
)

// ParseGoDiagnostics extracts structured diagnostics from Go build, vet, or test output.
func ParseGoDiagnostics(stage string, stdout, stderr []byte, repoMountPrefix string) []Diagnostic {
	combined := strings.TrimSpace(string(stdout) + "\n" + string(stderr))
	if combined == "" {
		return nil
	}
	lines := strings.Split(combined, "\n")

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

	curTest := ""
	for _, rawLine := range lines {
		line := strings.TrimRight(rawLine, "\r")
		if m := goTestFailRe.FindStringSubmatch(line); m != nil {
			curTest = m[1]
			continue
		}
		if curTest != "" {
			if m := goTestLogLineRe.FindStringSubmatch(line); m != nil {
				ln, _ := strconv.Atoi(m[2])
				add(Diagnostic{
					Stage:    stage,
					File:     m[1],
					Line:     ln,
					TestName: curTest,
					Message:  m[3],
				})
				continue
			}
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "=== RUN") || strings.HasPrefix(trimmed, "FAIL\t") || strings.HasPrefix(trimmed, "PASS") {
				curTest = ""
			}
		}
		if m := goCompilerLineRe.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			ln, _ := strconv.Atoi(m[2])
			col := 0
			if m[3] != "" {
				col, _ = strconv.Atoi(m[3])
			}
			add(Diagnostic{
				Stage:   stage,
				File:    m[1],
				Line:    ln,
				Column:  col,
				Message: m[4],
			})
		}
	}

	if len(out) == 0 && stage == "go_test" {
		for _, rawLine := range lines {
			if m := goTestFailRe.FindStringSubmatch(strings.TrimRight(rawLine, "\r")); m != nil {
				add(Diagnostic{Stage: stage, TestName: m[1], Message: "test failed"})
			}
		}
	}
	return out
}

// ParseGoTestJSON parses newline-delimited JSON output from `go test -json`.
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
// `go test -json` summary (including compiler/vet diagnostics before test run).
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
			add(Diagnostic{Stage: stage, TestName: k.Test, Message: "test failed"})
		}
	}

	for _, d := range ParseGoDiagnostics(stage, []byte(summary.OutputText), nil, repoMountPrefix) {
		if d.TestName == "" && d.File != "" && d.Column > 0 {
			add(d)
		} else if len(failedKeys) == 0 {
			add(d)
		}
	}
	return out
}

// FormatFeedback renders structured diagnostics into a bounded repair prompt block.
func FormatFeedback(diags []Diagnostic, maxItems int) string {
	if len(diags) == 0 {
		return ""
	}
	if maxItems <= 0 {
		maxItems = 20
	}
	var b strings.Builder
	b.WriteString("Verification Diagnostics:\n")
	limit := len(diags)
	if limit > maxItems {
		limit = maxItems
	}
	for i := 0; i < limit; i++ {
		d := diags[i]
		loc := d.File
		if loc != "" && d.Line > 0 {
			if d.Column > 0 {
				loc = fmt.Sprintf("%s:%d:%d", loc, d.Line, d.Column)
			} else {
				loc = fmt.Sprintf("%s:%d", loc, d.Line)
			}
		}
		switch {
		case d.TestName != "" && loc != "":
			fmt.Fprintf(&b, "- [%s] %s (%s): %s\n", d.Stage, d.TestName, loc, d.Message)
		case d.TestName != "":
			fmt.Fprintf(&b, "- [%s] %s: %s\n", d.Stage, d.TestName, d.Message)
		case loc != "":
			fmt.Fprintf(&b, "- [%s] %s: %s\n", d.Stage, loc, d.Message)
		default:
			fmt.Fprintf(&b, "- [%s] %s\n", d.Stage, d.Message)
		}
	}
	if len(diags) > limit {
		fmt.Fprintf(&b, "... (%d more diagnostics omitted)\n", len(diags)-limit)
	}
	return b.String()
}

func normalizeDiagPath(p, mountPrefix string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if mountPrefix != "" {
		p = strings.TrimPrefix(p, mountPrefix)
	}
	p = strings.TrimPrefix(p, "./")
	return p
}
