package gate

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/constant"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"slices"
	"strconv"
	"strings"
)

const GateLeakScan = "leak_scan"

// LeakMatch describes one leaked sample/test literal discovered in candidate
// non-test production code.
type LeakMatch struct {
	Comparison bool   `json:"comparison,omitempty"`
	File       string `json:"file"`
	Line       int    `json:"line"`
	Literal    string `json:"literal"`
	Matched    string `json:"matched"`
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

	baseLits := make(map[literalKey]int)
	for rel, src := range baseFiles {
		for _, loc := range extractStringLiterals(rel, src) {
			baseLits[loc.literalKey]++
		}
	}

	relPaths := make([]string, 0, len(candFiles))
	for rel := range candFiles {
		relPaths = append(relPaths, rel)
	}
	slices.Sort(relPaths)

	for _, rel := range relPaths {
		for _, loc := range extractStringLiterals(rel, candFiles[rel]) {
			if baseLits[loc.literalKey] > 0 {
				baseLits[loc.literalKey]--
				continue // already existed in baseline production code
			}
			for _, t := range tracked {
				if loc.val == t || (len(t) >= 8 && strings.Contains(loc.val, t)) {
					rep.Matches = append(rep.Matches, LeakMatch{
						File:    rel,
						Line:    loc.line,
						Literal: loc.val,
						Matched: t, Comparison: loc.comparison,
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
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

type literalKey struct {
	val        string
	comparison bool
}
type literalLoc struct {
	literalKey
	line int
}

// Type-check as much of the file as possible without loading dependencies.
// This folds constant expressions and resolves named local constants even
// while the candidate is being repaired and does not yet build.
func extractStringLiterals(filename string, src []byte) []literalLoc {
	fs := token.NewFileSet()
	file, err := parser.ParseFile(fs, filename, src, 0)
	if err != nil {
		return nil
	}
	info := types.Info{Types: map[ast.Expr]types.TypeAndValue{}}
	cfg := types.Config{Error: func(error) {}, DisableUnusedImportCheck: true}
	_, _ = cfg.Check("candidate", fs, []*ast.File{file}, &info)
	comparisons := map[ast.Expr]bool{}
	var out []literalLoc
	ast.Inspect(file, func(n ast.Node) bool {
		if _, ok := n.(*ast.ImportSpec); ok {
			return false
		}
		if bin, ok := n.(*ast.BinaryExpr); ok && (bin.Op == token.EQL || bin.Op == token.NEQ) {
			comparisons[bin.X] = true
			comparisons[bin.Y] = true
		}
		e, ok := n.(ast.Expr)
		if !ok {
			return true
		}
		v := info.Types[e].Value
		if v == nil {
			return true
		}
		var val string
		switch v.Kind() {
		case constant.String:
			val = constant.StringVal(v)
		case constant.Int:
			val = v.ExactString()
		case constant.Float:
			f, _ := constant.Float64Val(v)
			val = strconv.FormatFloat(f, 'g', -1, 64)
		default:
			return true
		}
		if val != "" {
			out = append(out, literalLoc{literalKey{val, comparisons[e]}, fs.Position(e.Pos()).Line})
		}
		return false
	})
	return out
}

// CounterexampleLiterals extracts scalar input values, excluding field names,
// expectations and observations which are not sample inputs.
func CounterexampleLiterals(input any) []string {
	var values []string
	var walk func(any)
	walk = func(v any) {
		switch x := v.(type) {
		case string:
			values = append(values, x)
		case float64:
			values = append(values, strconv.FormatFloat(x, 'g', -1, 64))
		case json.Number:
			values = append(values, x.String())
		case []any:
			for _, v := range x {
				walk(v)
			}
		case map[string]any:
			for _, v := range x {
				walk(v)
			}
		}
	}
	walk(input)
	return normalizeTrackedLiterals(values)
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
