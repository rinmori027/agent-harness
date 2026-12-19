package verifier

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Diagnostic is one structured build, vet, or test failure extracted from raw
// Go toolchain output for high-signal Agent self-repair feedback.
type Diagnostic struct {
	Stage    string `json:"stage"` // "go_build" | "go_vet" | "go_test"
	File     string `json:"file,omitempty"`
	Line     int    `json:"line,omitempty"`
	Column   int    `json:"column,omitempty"`
	TestName string `json:"test_name,omitempty"`
	Message  string `json:"message"`
}

var (
	// Matches compiler/vet lines like:
	//   internal/order/service.go:47:10: undefined: types.RequestContext
	//   ./internal/order/service.go:47: ...
	goCompilerLineRe = regexp.MustCompile(`^(\.?/?[^\s:]+\.go):(\d+)(?::(\d+))?:\s*(.+)$`)
	// Matches go test failure header: --- FAIL: TestCreateOrderSuccess (0.00s)
	goTestFailRe = regexp.MustCompile(`^\s*--- FAIL:\s+(\S+)\s+\([^)]*\)\s*$`)
	// Matches indented testing.T log lines: service_test.go:42: unexpected token: x
	goTestLogLineRe = regexp.MustCompile(`^\s+([^\s:]+\.go):(\d+):\s*(.+)$`)
)

// ParseGoDiagnostics extracts structured diagnostics from Go build, vet, or test output.
// repoMountPrefix (e.g. "/workspace/order-svc/") is stripped when present so file
// paths stay relative to the repository root.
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
			// Reset active failing test on next test boundary or package summary.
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

	// Fallback: if a test failed with "--- FAIL: TestX" but emitted no file:line log,
	// still record the failing test name so the caller never gets empty diagnostics.
	if len(out) == 0 && stage == "go_test" {
		for _, rawLine := range lines {
			if m := goTestFailRe.FindStringSubmatch(strings.TrimRight(rawLine, "\r")); m != nil {
				add(Diagnostic{
					Stage:    stage,
					TestName: m[1],
					Message:  "test failed",
				})
			}
		}
	}
	return out
}

// FormatFeedback renders structured diagnostics into a compact repair prompt block.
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
