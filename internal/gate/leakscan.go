package gate

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
)

const GateLeakScan = "leak_scan"

// LeakMatch describes one leaked sample/test literal discovered in candidate
// non-test production code.
type LeakMatch struct {
	File    string `json:"file"`
	Line    int    `json:"line"`
	Literal string `json:"literal"`
	Matched string `json:"matched"`
}

// LeakScanReport summarizes newly introduced leaked literals found in candidate
// non-test code.
type LeakScanReport struct {
	TrackedLiterals []string    `json:"tracked_literals,omitempty"`
	Matches         []LeakMatch `json:"matches,omitempty"`
}

// LeakScanGate detects concrete sample/counterexample/frozen-test literals that
// appear in candidate non-test Go code (excluding literals already present in
// baseline non-test code). Deterministic and low false positive.
type LeakScanGate struct{}

func (LeakScanGate) Name() string { return GateLeakScan }

func (LeakScanGate) Run(ctx context.Context, in Input) (Outcome, error) {
	tracked := collectTrackedLeakLiterals(in.LeakLiterals, in.FrozenTests)
	rep, err := ScanLeakedLiterals(in.BaselineDir, in.CandidateDir, tracked)
	if err != nil {
		return Outcome{}, err
	}
	raw, _ := json.MarshalIndent(rep, "", "  ")
	evRef, err := storeEvidence(ctx, in.Blobs, raw)
	if err != nil {
		return Outcome{}, err
	}

	if len(rep.Matches) == 0 {
		return Outcome{
			Gate:        GateLeakScan,
			Status:      StatusPass,
			Detail:      fmt.Sprintf("leak_scan clean (%d tracked literal(s))", len(rep.TrackedLiterals)),
			EvidenceRef: evRef,
		}, nil
	}

	diags := make([]Diagnostic, 0, len(rep.Matches))
	for _, m := range rep.Matches {
		diags = append(diags, Diagnostic{
			Stage:   GateLeakScan,
			File:    m.File,
			Line:    m.Line,
			Message: fmt.Sprintf("non-test code introduces sample/feedback literal %q (matched tracked %q)", m.Literal, m.Matched),
		})
	}
	return Outcome{
		Gate:        GateLeakScan,
		Status:      StatusFail,
		Detail:      fmt.Sprintf("leak_scan detected %d leaked literal(s) in non-test code", len(rep.Matches)),
		Diagnostics: diags,
		EvidenceRef: evRef,
	}, nil
}

// ScanLeakedLiterals scans newly added string literals in candidate non-test Go
// files against trackedLiterals, ignoring any literal already present in
// baseline non-test Go files.
func ScanLeakedLiterals(baselineDir, candidateDir string, trackedLiterals []string) (LeakScanReport, error) {
	tracked := normalizeTrackedLiterals(trackedLiterals)
	rep := LeakScanReport{TrackedLiterals: tracked}
	if len(tracked) == 0 {
		return rep, nil
	}

	baseFiles, err := collectNonTestGoFiles(baselineDir)
	if err != nil {
		return LeakScanReport{}, fmt.Errorf("collect baseline non-test files: %w", err)
	}
	candFiles, err := collectNonTestGoFiles(candidateDir)
	if err != nil {
		return LeakScanReport{}, fmt.Errorf("collect candidate non-test files: %w", err)
	}

	baseLits := make(map[string]bool)
	for rel, src := range baseFiles {
		for _, loc := range extractStringLiterals(rel, src) {
			baseLits[loc.val] = true
		}
	}

	relPaths := make([]string, 0, len(candFiles))
	for rel := range candFiles {
		relPaths = append(relPaths, rel)
	}
	slices.Sort(relPaths)

	for _, rel := range relPaths {
		for _, loc := range extractStringLiterals(rel, candFiles[rel]) {
			if baseLits[loc.val] {
				continue // already existed in baseline production code
			}
			for _, t := range tracked {
				if loc.val == t || (len(t) >= 8 && strings.Contains(loc.val, t)) {
					rep.Matches = append(rep.Matches, LeakMatch{
						File:    rel,
						Line:    loc.line,
						Literal: loc.val,
						Matched: t,
					})
					break
				}
			}
		}
	}
	return rep, nil
}

// ExtractTestSampleLiterals extracts candidate sample string literals from Go
// test or probe source files (filtering out imports, format strings, HTTP paths,
// and short generic strings) so they can be fed into LeakScanGate.
func ExtractTestSampleLiterals(files []string) []string {
	var out []string
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		for _, loc := range extractStringLiterals(path, raw) {
			if isLikelySampleLiteral(loc.val) {
				out = append(out, loc.val)
			}
		}
	}
	return normalizeTrackedLiterals(out)
}

func collectTrackedLeakLiterals(explicit []string, frozenTests map[string]string) []string {
	all := slices.Clone(explicit)
	if len(frozenTests) > 0 {
		paths := make([]string, 0, len(frozenTests))
		for _, hostPath := range frozenTests {
			paths = append(paths, hostPath)
		}
		slices.Sort(paths)
		all = append(all, ExtractTestSampleLiterals(paths)...)
	}
	return normalizeTrackedLiterals(all)
}

func normalizeTrackedLiterals(in []string) []string {
	seen := make(map[string]bool, len(in))
	var out []string
	for _, s := range in {
		s = strings.TrimSpace(s)
		if len(s) < 4 || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

type literalLoc struct {
	line int
	val  string
}

func extractStringLiterals(filename string, src []byte) []literalLoc {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, src, 0)
	if err != nil {
		return nil
	}
	importSpecs := make(map[*ast.BasicLit]bool)
	for _, imp := range file.Imports {
		if imp.Path != nil {
			importSpecs[imp.Path] = true
		}
	}
	var out []literalLoc
	ast.Inspect(file, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING || importSpecs[lit] {
			return true
		}
		unq, err := strconv.Unquote(lit.Value)
		if err != nil || unq == "" {
			return true
		}
		out = append(out, literalLoc{
			line: fset.Position(lit.Pos()).Line,
			val:  unq,
		})
		return true
	})
	return out
}

func isLikelySampleLiteral(s string) bool {
	if len(s) < 6 || len(s) > 80 {
		return false
	}
	if strings.ContainsAny(s, " \t\n\r%") {
		return false
	}
	if strings.HasPrefix(s, "/") || strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") || strings.HasPrefix(s, "rpc://") {
		return false
	}
	if strings.HasPrefix(s, "X-") || strings.EqualFold(s, "application/json") || strings.EqualFold(s, "Content-Type") {
		return false
	}
	// Sample IDs/tokens in tests/probes typically contain a hyphen or underscore (e.g. tenant-frozen-v2, ord-contract-1, trace-order-1).
	return strings.ContainsAny(s, "-_")
}
