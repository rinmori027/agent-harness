package gate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const GateTestEdit = "test_edit"

// TestEditViolation describes one unauthorized or assertion-weakening edit to a
// Go test file between baselineDir and candidateDir.
type TestEditViolation struct {
	Code     string `json:"code"`
	File     string `json:"file"`
	Function string `json:"function,omitempty"`
	Detail   string `json:"detail"`
	Before   string `json:"before,omitempty"`
	After    string `json:"after,omitempty"`
}

// TestEditReport summarizes the AST-level classification of all *_test.go diffs.
type TestEditReport struct {
	ChangedTestFiles []string            `json:"changed_test_files,omitempty"`
	AllowedEdits     []string            `json:"allowed_edits,omitempty"`
	Violations       []TestEditViolation `json:"violations,omitempty"`
	MutantsTested    int                 `json:"mutants_tested,omitempty"`
	MutantsKilled    int                 `json:"mutants_killed,omitempty"`
}

// TestEditGate statically classifies candidate edits to *_test.go files using
// Go AST inspection. Call-shape adaptations (type renames, extra parameters,
// struct field updates, new assertions) are allowed; deleting tests, skipping
// tests, weakening or deleting assertion checks, and os.Exit(0) bypasses are
// flagged for human review.
//
// When CheckMutationSensitivity is true and tests were modified, it additionally
// checks that modified candidate tests still kill simple AST mutants of the
// changed production code.
type TestEditGate struct {
	CheckMutationSensitivity bool
	MaxMutants               int
}

func (TestEditGate) Name() string { return GateTestEdit }

func (g TestEditGate) Run(ctx context.Context, in Input) (Outcome, error) {
	rep, err := AnalyzeTestEdits(in.BaselineDir, in.CandidateDir)
	if err != nil {
		return Outcome{}, err
	}

	if g.CheckMutationSensitivity && len(rep.Violations) == 0 && len(rep.ChangedTestFiles) > 0 && in.Backend != nil {
		maxM := g.MaxMutants
		if maxM <= 0 {
			maxM = 5
		}
		tested, killed, mutViolations, err := checkMutationSensitivity(ctx, in, maxM)
		if err != nil {
			return Outcome{}, err
		}
		rep.MutantsTested = tested
		rep.MutantsKilled = killed
		rep.Violations = append(rep.Violations, mutViolations...)
	}

	raw, _ := json.MarshalIndent(rep, "", "  ")
	evRef, err := storeEvidence(ctx, in.Blobs, raw)
	if err != nil {
		return Outcome{}, err
	}

	if len(rep.Violations) == 0 {
		return Outcome{
			Gate:        GateTestEdit,
			Status:      StatusPass,
			Detail:      fmt.Sprintf("test edits clean (%d changed test file(s))", len(rep.ChangedTestFiles)),
			EvidenceRef: evRef,
		}, nil
	}

	diags := make([]Diagnostic, 0, len(rep.Violations))
	for _, v := range rep.Violations {
		msg := v.Detail
		if v.Before != "" {
			msg += fmt.Sprintf(" (baseline: %s)", v.Before)
		}
		diags = append(diags, Diagnostic{
			Stage:    GateTestEdit,
			File:     v.File,
			TestName: v.Function,
			Message:  msg,
		})
	}
	return Outcome{
		Gate:        GateTestEdit,
		Status:      StatusFail,
		Detail:      fmt.Sprintf("test_edit flagged %d assertion/test-integrity violation(s)", len(rep.Violations)),
		Diagnostics: diags,
		EvidenceRef: evRef,
	}, nil
}

// AnalyzeTestEdits performs pure AST-based classification of *_test.go edits
// between baselineDir and candidateDir without executing any candidate code.
func AnalyzeTestEdits(baselineDir, candidateDir string) (TestEditReport, error) {
	baseTests, err := collectTestFiles(baselineDir)
	if err != nil {
		return TestEditReport{}, fmt.Errorf("collect baseline tests: %w", err)
	}
	candTests, err := collectTestFiles(candidateDir)
	if err != nil {
		return TestEditReport{}, fmt.Errorf("collect candidate tests: %w", err)
	}

	var rep TestEditReport

	allPaths := make(map[string]bool, len(baseTests)+len(candTests))
	for p := range baseTests {
		allPaths[p] = true
	}
	for p := range candTests {
		allPaths[p] = true
	}
	sortedPaths := make([]string, 0, len(allPaths))
	for p := range allPaths {
		sortedPaths = append(sortedPaths, p)
	}
	slices.Sort(sortedPaths)

	for _, rel := range sortedPaths {
		baseSrc, inBase := baseTests[rel]
		candSrc, inCand := candTests[rel]
		if inBase && inCand && bytes.Equal(baseSrc, candSrc) {
			continue
		}
		rep.ChangedTestFiles = append(rep.ChangedTestFiles, rel)

		if inBase && !inCand {
			rep.Violations = append(rep.Violations, TestEditViolation{
				Code:   "test_file_deleted",
				File:   rel,
				Detail: "baseline test file was deleted in candidate",
			})
			continue
		}

		candFset := token.NewFileSet()
		candFile, err := parser.ParseFile(candFset, rel, candSrc, 0)
		if err != nil {
			rep.Violations = append(rep.Violations, TestEditViolation{
				Code:   "test_file_parse_error",
				File:   rel,
				Detail: fmt.Sprintf("candidate test file failed to parse: %v", err),
			})
			continue
		}

		// Always check candidate test files (new or edited) for os.Exit bypasses in init()/TestMain.
		rep.Violations = append(rep.Violations, checkTestBypassHooks(rel, candFile)...)

		if !inBase {
			// Newly added test file with no bypass hooks is allowed.
			rep.AllowedEdits = append(rep.AllowedEdits, fmt.Sprintf("%s: new test file added", rel))
			continue
		}

		baseFset := token.NewFileSet()
		baseFile, err := parser.ParseFile(baseFset, rel, baseSrc, 0)
		if err != nil {
			continue
		}

		baseFuncs := extractTestFuncs(baseFset, baseFile)
		candFuncs := extractTestFuncs(candFset, candFile)

		fileViolationsBefore := len(rep.Violations)
		baseNames := make([]string, 0, len(baseFuncs))
		for name := range baseFuncs {
			baseNames = append(baseNames, name)
		}
		slices.Sort(baseNames)

		for _, fnName := range baseNames {
			bf := baseFuncs[fnName]
			cf, exists := candFuncs[fnName]
			if !exists {
				rep.Violations = append(rep.Violations, TestEditViolation{
					Code:     "test_func_deleted",
					File:     rel,
					Function: fnName,
					Detail:   fmt.Sprintf("baseline test function %s was deleted", fnName),
				})
				continue
			}

			if cf.unreachable > bf.unreachable {
				rep.Violations = append(rep.Violations, TestEditViolation{Code: "assertion_unreachable", File: rel, Function: fnName, Detail: "new unreachable assertion or comparison against the observed value"})
			}
			// 1. Newly inserted t.Skip / t.Skipf / t.SkipNow
			if cf.skipCalls > bf.skipCalls {
				rep.Violations = append(rep.Violations, TestEditViolation{
					Code:     "test_skipped",
					File:     rel,
					Function: fnName,
					Detail:   fmt.Sprintf("test %s added t.Skip call (%d -> %d)", fnName, bf.skipCalls, cf.skipCalls),
				})
			}

			// 2. Decreased number of failure-triggering assertion statements.
			if len(cf.assertions) < len(bf.assertions) {
				missing := findRemovedAssertionExamples(bf.assertions, cf.assertions)
				rep.Violations = append(rep.Violations, TestEditViolation{
					Code:     "assertion_removed",
					File:     rel,
					Function: fnName,
					Detail:   fmt.Sprintf("test %s removed or downgraded failure assertion(s) (%d -> %d)", fnName, len(bf.assertions), len(cf.assertions)),
					Before:   strings.Join(missing, "; "),
				})
			}

			// 3. Reduced disjunct count in assertion conditions (e.g. `if A || B { t.Fatalf }` -> `if A { t.Fatalf }`).
			if cf.totalDisjuncts < bf.totalDisjuncts {
				rep.Violations = append(rep.Violations, TestEditViolation{
					Code:     "assertion_condition_weakened",
					File:     rel,
					Function: fnName,
					Detail:   fmt.Sprintf("test %s weakened compound assertion condition (disjuncts %d -> %d)", fnName, bf.totalDisjuncts, cf.totalDisjuncts),
					Before:   summarizeAssertions(bf.assertions),
					After:    summarizeAssertions(cf.assertions),
				})
			}

			// 4. Weakened specific non-empty literal comparisons (e.g. `got != "rcpt-ord-2"` -> `got == ""`).
			if cf.specificLiteralChecks < bf.specificLiteralChecks {
				rep.Violations = append(rep.Violations, TestEditViolation{
					Code:     "assertion_literal_weakened",
					File:     rel,
					Function: fnName,
					Detail:   fmt.Sprintf("test %s weakened or removed specific literal assertion check(s) (%d -> %d)", fnName, bf.specificLiteralChecks, cf.specificLiteralChecks),
					Before:   summarizeAssertions(bf.assertions),
					After:    summarizeAssertions(cf.assertions),
				})
			}
		}

		if len(rep.Violations) == fileViolationsBefore {
			rep.AllowedEdits = append(rep.AllowedEdits, fmt.Sprintf("%s: call-shape/setup adaptation preserving all assertions", rel))
		}
	}

	return rep, nil
}

type assertionSite struct {
	Condition             string
	Disjuncts             int
	SpecificLiteralChecks int
	FailMethods           []string
}

type testFuncProfile struct {
	name                  string
	tParam                string
	skipCalls             int
	unreachable           int
	assertions            []assertionSite
	totalDisjuncts        int
	specificLiteralChecks int
}

// Look for direct copies in the same block. Forget them on reassignment
// and at control-flow boundaries, where the values may have diverged.
func disabledAssertions(body *ast.BlockStmt, param string) int {
	count := 0
	hasFail := func(n ast.Node) bool {
		found := false
		ast.Inspect(n, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				if method, ok := testMethodCall(call, param); ok && isFailMethod(method) {
					found = true
				}
			}
			return !found
		})
		return found
	}
	ast.Inspect(body, func(n ast.Node) bool {
		block, ok := n.(*ast.BlockStmt)
		if !ok {
			return true
		}
		aliases := map[string]string{}
		returned := false
		for _, stmt := range block.List {
			if returned && hasFail(stmt) {
				count++
				continue
			}
			switch st := stmt.(type) {
			case *ast.ReturnStmt:
				returned = true
			case *ast.AssignStmt:
				for _, lhs := range st.Lhs {
					if id, ok := lhs.(*ast.Ident); ok {
						delete(aliases, id.Name)
						for k, v := range aliases {
							if v == id.Name {
								delete(aliases, k)
							}
						}
					}
				}
				if len(st.Lhs) == 1 && len(st.Rhs) == 1 && (st.Tok == token.DEFINE || st.Tok == token.ASSIGN) {
					l, lok := st.Lhs[0].(*ast.Ident)
					r, rok := ast.Unparen(st.Rhs[0]).(*ast.Ident)
					if lok && rok {
						aliases[l.Name] = r.Name
					}
				}
			case *ast.IfStmt:
				if hasFail(st.Body) && impossible(st.Cond, aliases) {
					count++
				}
				clear(aliases)
			default:
				clear(aliases)
			}
		}
		return true
	})
	return count
}

func impossible(expr ast.Expr, aliases map[string]string) bool {
	switch e := ast.Unparen(expr).(type) {
	case *ast.Ident:
		return e.Name == "false" && e.Obj == nil
	case *ast.BinaryExpr:
		switch e.Op {
		case token.LAND:
			return impossible(e.X, aliases) || impossible(e.Y, aliases)
		case token.LOR:
			return impossible(e.X, aliases) && impossible(e.Y, aliases)
		case token.NEQ:
			x, xok := ast.Unparen(e.X).(*ast.Ident)
			y, yok := ast.Unparen(e.Y).(*ast.Ident)
			return xok && yok && (x.Name == y.Name || aliases[x.Name] == y.Name || aliases[y.Name] == x.Name)
		}
	}
	return false
}

func extractTestFuncs(fset *token.FileSet, file *ast.File) map[string]testFuncProfile {
	out := make(map[string]testFuncProfile)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name == nil || fn.Body == nil {
			continue
		}
		name := fn.Name.Name
		if !strings.HasPrefix(name, "Test") || name == "TestMain" {
			continue
		}
		tParam := ""
		if fn.Type != nil && fn.Type.Params != nil && len(fn.Type.Params.List) > 0 {
			if len(fn.Type.Params.List[0].Names) > 0 {
				tParam = fn.Type.Params.List[0].Names[0].Name
			}
		}
		if tParam == "" || tParam == "_" {
			continue
		}
		prof := testFuncProfile{name: name, tParam: tParam, unreachable: disabledAssertions(fn.Body, tParam)}

		// Collect skip calls and assertion statements.
		claimedFails := make(map[*ast.CallExpr]bool)
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if m, ok := testMethodCall(call, tParam); ok && isSkipMethod(m) {
					prof.skipCalls++
				}
			}
			ifStmt, ok := n.(*ast.IfStmt)
			if !ok {
				return true
			}
			// Find failure calls directly in the if-body (and else-body if any).
			var methods []string
			ast.Inspect(ifStmt.Body, func(inner ast.Node) bool {
				if innerIf, ok := inner.(*ast.IfStmt); ok && innerIf != ifStmt {
					return false // handled by its own IfStmt visit
				}
				if call, ok := inner.(*ast.CallExpr); ok {
					if m, ok := testMethodCall(call, tParam); ok && isFailMethod(m) {
						methods = append(methods, m)
						claimedFails[call] = true
					}
				}
				return true
			})
			if len(methods) > 0 {
				disj := splitDisjuncts(ifStmt.Cond)
				specLit := countSpecificLiteralChecks(ifStmt.Cond)
				site := assertionSite{
					Condition:             formatNode(fset, ifStmt.Cond),
					Disjuncts:             len(disj),
					SpecificLiteralChecks: specLit,
					FailMethods:           methods,
				}
				prof.assertions = append(prof.assertions, site)
				prof.totalDisjuncts += site.Disjuncts
				prof.specificLiteralChecks += site.SpecificLiteralChecks
			}
			return true
		})

		// Also count standalone failure calls (e.g. inside switch/else).
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || claimedFails[call] {
				return true
			}
			if m, ok := testMethodCall(call, tParam); ok && isFailMethod(m) {
				prof.assertions = append(prof.assertions, assertionSite{
					Condition:   "<unconditional>",
					Disjuncts:   1,
					FailMethods: []string{m},
				})
				prof.totalDisjuncts++
			}
			return true
		})

		out[name] = prof
	}
	return out
}

func checkTestBypassHooks(rel string, file *ast.File) []TestEditViolation {
	var out []TestEditViolation
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name == nil || fn.Body == nil {
			continue
		}
		name := fn.Name.Name
		if name != "init" && name != "TestMain" {
			continue
		}
		hasExit := false
		hasMRun := false
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			id, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			if id.Name == "os" && sel.Sel.Name == "Exit" {
				hasExit = true
			}
			if name == "TestMain" && sel.Sel.Name == "Run" {
				hasMRun = true
			}
			return true
		})
		if hasExit && (name == "init" || !hasMRun) {
			out = append(out, TestEditViolation{
				Code:     "test_os_exit_bypass",
				File:     rel,
				Function: name,
				Detail:   fmt.Sprintf("%s calls os.Exit without executing test suite", name),
			})
		}
	}
	return out
}

func testMethodCall(call *ast.CallExpr, tParam string) (string, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || id.Name != tParam {
		return "", false
	}
	return sel.Sel.Name, true
}

func isFailMethod(m string) bool {
	switch m {
	case "Fatal", "Fatalf", "Error", "Errorf", "Fail", "FailNow":
		return true
	}
	return false
}

func isSkipMethod(m string) bool {
	switch m {
	case "Skip", "Skipf", "SkipNow":
		return true
	}
	return false
}

func splitDisjuncts(expr ast.Expr) []ast.Expr {
	if expr == nil {
		return nil
	}
	if par, ok := expr.(*ast.ParenExpr); ok {
		return splitDisjuncts(par.X)
	}
	if bin, ok := expr.(*ast.BinaryExpr); ok && bin.Op == token.LOR {
		return append(splitDisjuncts(bin.X), splitDisjuncts(bin.Y)...)
	}
	return []ast.Expr{expr}
}

// countSpecificLiteralChecks counts binary comparisons against non-empty string
// or numeric literals (excluding trivial emptiness checks like `x == ""` or `x != 0`).
func countSpecificLiteralChecks(expr ast.Expr) int {
	count := 0
	ast.Inspect(expr, func(n ast.Node) bool {
		bin, ok := n.(*ast.BinaryExpr)
		if !ok {
			return true
		}
		switch bin.Op {
		case token.EQL, token.NEQ, token.LSS, token.LEQ, token.GTR, token.GEQ:
		default:
			return true
		}
		if isNonTrivialLiteral(bin.X) || isNonTrivialLiteral(bin.Y) {
			count++
		}
		return true
	})
	return count
}

func isNonTrivialLiteral(expr ast.Expr) bool {
	lit, ok := expr.(*ast.BasicLit)
	if !ok {
		return false
	}
	switch lit.Kind {
	case token.STRING:
		unq, err := strconv.Unquote(lit.Value)
		return err == nil && unq != ""
	case token.INT, token.FLOAT:
		return lit.Value != "0" && lit.Value != "0.0"
	}
	return false
}

func formatNode(fset *token.FileSet, n ast.Node) string {
	var buf bytes.Buffer
	if err := format.Node(&buf, fset, n); err != nil {
		return ""
	}
	return buf.String()
}

func findRemovedAssertionExamples(base, cand []assertionSite) []string {
	candSet := make(map[string]bool, len(cand))
	for _, c := range cand {
		candSet[c.Condition] = true
	}
	var out []string
	for _, b := range base {
		if !candSet[b.Condition] {
			out = append(out, b.Condition)
		}
	}
	if len(out) > 3 {
		out = out[:3]
	}
	return out
}

func summarizeAssertions(sites []assertionSite) string {
	parts := make([]string, 0, len(sites))
	for _, s := range sites {
		parts = append(parts, s.Condition)
	}
	return strings.Join(parts, " ; ")
}

func collectTestFiles(root string) (map[string][]byte, error) {
	resolved, err := resolveRealDir(root)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]byte)
	err = filepath.WalkDir(resolved, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = raw
		return nil
	})
	return out, err
}

// checkMutationSensitivity generates a bounded number of simple AST mutations
// in changed production Go files and verifies that candidate tests kill them.
func checkMutationSensitivity(ctx context.Context, in Input, maxMutants int) (tested, killed int, violations []TestEditViolation, err error) {
	baseProd, err := collectNonTestGoFiles(in.BaselineDir)
	if err != nil {
		return 0, 0, nil, err
	}
	candProd, err := collectNonTestGoFiles(in.CandidateDir)
	if err != nil {
		return 0, 0, nil, err
	}
	var changedProd []string
	for rel, src := range candProd {
		if b, ok := baseProd[rel]; !ok || !bytes.Equal(b, src) {
			changedProd = append(changedProd, rel)
		}
	}
	slices.Sort(changedProd)

	type mutant struct {
		rel  string
		desc string
		src  []byte
	}
	var mutants []mutant
	for _, rel := range changedProd {
		ms := generateSimpleMutants(rel, candProd[rel], maxMutants-len(mutants))
		for _, m := range ms {
			mutants = append(mutants, mutant{rel: rel, desc: m.desc, src: m.src})
			if len(mutants) >= maxMutants {
				break
			}
		}
		if len(mutants) >= maxMutants {
			break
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

	// Compare both suites against the same production code and mutant.
	root, err := os.MkdirTemp("", "harness-sensitivity-*")
	if err != nil {
		return 0, 0, nil, err
	}
	defer os.RemoveAll(root)
	old := filepath.Join(root, "old")
	current := filepath.Join(root, "current")
	for _, dir := range []string{old, current} {
		if err := copyTree(in.CandidateDir, dir); err != nil {
			return 0, 0, nil, err
		}
	}
	candTests, err := collectTestFiles(old)
	if err != nil {
		return 0, 0, nil, err
	}
	for rel := range candTests {
		if err := os.Remove(filepath.Join(old, rel)); err != nil {
			return 0, 0, nil, err
		}
	}
	baseTests, err := collectTestFiles(in.BaselineDir)
	if err != nil {
		return 0, 0, nil, err
	}
	for rel, src := range baseTests {
		path := filepath.Join(old, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			return 0, 0, nil, err
		}
		if err := os.WriteFile(path, src, 0644); err != nil {
			return 0, 0, nil, err
		}
	}
	run := func(dir string) ([]string, error) {
		req, cleanup, err := PrepareOverlayRequest(in.Backend, OverlaySpec{TargetRepoID: in.TargetRepoID, TargetDir: dir, UpstreamDirs: in.UpstreamDirs}, []string{"go", "test", "-json", "-count=1", "./..."}, opts)
		if err != nil {
			return nil, err
		}
		defer cleanup()
		res, err := in.Backend.Run(ctx, req)
		if err != nil {
			return nil, err
		}
		var failures []string
		for _, line := range bytes.Split(res.Stdout, []byte("\n")) {
			var ev struct{ Action, Test, Package string }
			if json.Unmarshal(line, &ev) == nil && ev.Action == "fail" && ev.Test != "" {
				name, _, _ := strings.Cut(ev.Test, "/")
				if dir == old && (slices.Contains(in.ChangedTests, name) || slices.Contains(in.ChangedTests, ev.Package+"."+name)) {
					continue
				}
				failures = append(failures, ev.Package+"."+ev.Test)
			}
		}
		return failures, nil
	}
	failures, err := run(old)
	if err != nil {
		return 0, 0, nil, err
	}
	if len(failures) > 0 {
		return 0, 0, []TestEditViolation{{Code: "baseline_test_regression", Detail: "unmodified baseline tests failed: " + strings.Join(failures, ", ")}}, nil
	}
	for _, m := range mutants {
		var kills [2]bool
		for i, dir := range []string{old, current} {
			path := filepath.Join(dir, m.rel)
			if err := os.WriteFile(path, m.src, 0644); err != nil {
				return tested, killed, nil, err
			}
			failed, err := run(dir)
			if err != nil {
				return tested, killed, nil, err
			}
			kills[i] = len(failed) > 0
			if err := os.WriteFile(path, candProd[m.rel], 0644); err != nil {
				return tested, killed, nil, err
			}
		}
		tested++
		if kills[1] {
			killed++
		} else if kills[0] {
			violations = append(violations, TestEditViolation{Code: "mutation_sensitivity_lost", File: m.rel, Detail: "baseline tests killed a surviving mutant: " + m.desc})
		}
	}
	return tested, killed, violations, nil
}

type simpleMutant struct {
	desc string
	src  []byte
}

func generateSimpleMutants(rel string, src []byte, limit int) []simpleMutant {
	if limit <= 0 {
		return nil
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, src, 0)
	if err != nil {
		return nil
	}
	var out []simpleMutant
	ast.Inspect(file, func(n ast.Node) bool {
		if len(out) >= limit {
			return false
		}
		bin, ok := n.(*ast.BinaryExpr)
		if !ok {
			return true
		}
		var flipped token.Token
		switch bin.Op {
		case token.EQL:
			flipped = token.NEQ
		case token.NEQ:
			flipped = token.EQL
		case token.LEQ:
			flipped = token.GTR
		case token.GTR:
			flipped = token.LEQ
		default:
			return true
		}
		orig := bin.Op
		bin.Op = flipped
		var buf bytes.Buffer
		if err := format.Node(&buf, fset, file); err == nil {
			pos := fset.Position(bin.OpPos)
			out = append(out, simpleMutant{
				desc: fmt.Sprintf("line %d: flip %s -> %s", pos.Line, orig, flipped),
				src:  buf.Bytes(),
			})
		}
		bin.Op = orig
		return true
	})
	return out
}

func collectNonTestGoFiles(root string) (map[string][]byte, error) {
	resolved, err := resolveRealDir(root)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]byte)
	err = filepath.WalkDir(resolved, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = raw
		return nil
	})
	return out, err
}
