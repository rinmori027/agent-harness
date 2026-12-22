package eval

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// RevisionTransformKind classifies how an automated upstream revision was constructed.
type RevisionTransformKind string

const (
	// TransformSemanticPreserving guarantees by construction that observable
	// downstream behavior is unchanged (false-positive denominator).
	TransformSemanticPreserving RevisionTransformKind = "semantic_preserving"
	// TransformMutation applies an automated AST mutation operator whose
	// affectedness is determined strictly by the independent differential oracle.
	TransformMutation RevisionTransformKind = "mutation"
)

// RevisionCase describes one automatically generated upstream revision.
type RevisionCase struct {
	ID            string                `json:"id"`
	UpstreamRepo  string                `json:"upstream_repo"`
	ExternalRepos []string              `json:"external_repos"`
	Downstreams   []string              `json:"downstreams"`
	TransformKind RevisionTransformKind `json:"transform_kind"`
	Operator      string                `json:"operator"`
	TargetSymbol  string                `json:"target_symbol"`
	Description   string                `json:"description"`
	RelFile       string                `json:"rel_file"`
	Apply         func(repoDir string) error `json:"-"`
}

// GenerateRevisionCorpus programmatically constructs semantic-preserving
// transformations and AST mutation revisions for both platform-idl (testing
// direct and pass-through propagation through platform-sdk) and platform-sdk
// (testing direct library-to-service revisions). No ground truth is manually
// labeled here: semantic-preserving transforms are unaffected by construction,
// and mutation affectedness is measured by the differential oracle.
func GenerateRevisionCorpus() ([]RevisionCase, error) {
	idlBase, err := multirepo.BaselineRepoDir(multirepo.RepoIDL)
	if err != nil {
		return nil, err
	}
	sdkBase, err := multirepo.BaselineRepoDir(multirepo.RepoSDK)
	if err != nil {
		return nil, err
	}

	var cases []RevisionCase

	idlCases, err := generateRepoRevisions(
		multirepo.RepoIDL,
		"types/context.go",
		filepath.Join(idlBase, "types/context.go"),
		[]string{multirepo.RepoIDL},
		[]string{multirepo.RepoSDK, multirepo.RepoBilling, multirepo.RepoOrder},
	)
	if err != nil {
		return nil, fmt.Errorf("generate idl revisions: %w", err)
	}
	cases = append(cases, idlCases...)

	sdkCases, err := generateRepoRevisions(
		multirepo.RepoSDK,
		"client/client.go",
		filepath.Join(sdkBase, "client/client.go"),
		[]string{multirepo.RepoIDL, multirepo.RepoSDK},
		[]string{multirepo.RepoBilling, multirepo.RepoOrder},
	)
	if err != nil {
		return nil, fmt.Errorf("generate sdk revisions: %w", err)
	}
	cases = append(cases, sdkCases...)

	return cases, nil
}

func generateRepoRevisions(upstreamRepo, relFile, absPath string, externals, downstreams []string) ([]RevisionCase, error) {
	srcBytes, err := os.ReadFile(absPath)
	if err != nil {
		return nil, err
	}
	src := string(srcBytes)
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, absPath, src, parser.ParseComments)
	if err != nil {
		return nil, err
	}

	prefix := "idl"
	if upstreamRepo == multirepo.RepoSDK {
		prefix = "sdk"
	}

	var out []RevisionCase
	seq := 0
	addCase := func(kind RevisionTransformKind, op, sym, desc string, transform func(string) (string, error)) {
		seq++
		id := fmt.Sprintf("R%s-%02d_%s_%s", strings.ToUpper(prefix), seq, op, sanitizeSymID(sym))
		out = append(out, RevisionCase{
			ID:            id,
			UpstreamRepo:  upstreamRepo,
			ExternalRepos: append([]string(nil), externals...),
			Downstreams:   append([]string(nil), downstreams...),
			TransformKind: kind,
			Operator:      op,
			TargetSymbol:  sym,
			Description:   desc,
			RelFile:       relFile,
			Apply: func(repoDir string) error {
				p := filepath.Join(repoDir, filepath.FromSlash(relFile))
				orig, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				next, err := transform(string(orig))
				if err != nil {
					return fmt.Errorf("%s transform %s: %w", id, relFile, err)
				}
				if next == string(orig) {
					return fmt.Errorf("%s transform produced no change", id)
				}
				return os.WriteFile(p, []byte(next), 0o644)
			},
		})
	}

	// --- 1. Semantic-preserving transformations ---

	// 1a. Whitespace / blank-line layout change.
	addCase(TransformSemanticPreserving, "format_whitespace", file.Name.Name,
		"insert blank lines at file top (AST unchanged)",
		func(s string) (string, error) {
			return "// Package comment for layout invariance check.\n\n" + s, nil
		},
	)

	// Collect functions, constants, and struct types in deterministic source order.
	type fnInfo struct {
		name      string
		sigName   string
		firstParam string
		guardIdxs []int
		strLits   []string
		hasReturn bool
		retArity  int
	}
	var funcs []fnInfo
	var constNames []string
	var structNames []string

	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Body == nil {
				continue
			}
			sigName := d.Name.Name
			if d.Recv != nil && len(d.Recv.List) > 0 {
				sigName = recvTypeName(d.Recv.List[0].Type) + "." + d.Name.Name
			}
			fi := fnInfo{name: d.Name.Name, sigName: sigName}
			// Pick first named parameter (or receiver) suitable for alpha-renaming.
			if d.Type.Params != nil {
				for _, fld := range d.Type.Params.List {
					for _, nm := range fld.Names {
						if nm.Name != "_" && nm.Name != "" {
							fi.firstParam = nm.Name
							break
						}
					}
					if fi.firstParam != "" {
						break
					}
				}
			}
			if fi.firstParam == "" && d.Recv != nil {
				for _, fld := range d.Recv.List {
					for _, nm := range fld.Names {
						if nm.Name != "_" && nm.Name != "" {
							fi.firstParam = nm.Name
							break
						}
					}
				}
			}
			// Identify guard if-statements with binary == / != condition returning early.
			for i, st := range d.Body.List {
				if ifs, ok := st.(*ast.IfStmt); ok {
					if be, ok := ifs.Cond.(*ast.BinaryExpr); ok && (be.Op == token.EQL || be.Op == token.NEQ) {
						fi.guardIdxs = append(fi.guardIdxs, i)
					}
				}
			}
			// Identify string literals inside body.
			seenLit := map[string]bool{}
			ast.Inspect(d.Body, func(n ast.Node) bool {
				bl, ok := n.(*ast.BasicLit)
				if ok && bl.Kind == token.STRING && !seenLit[bl.Value] {
					seenLit[bl.Value] = true
					fi.strLits = append(fi.strLits, bl.Value)
				}
				return true
			})
			// Check trailing return statement.
			if len(d.Body.List) > 0 {
				if ret, ok := d.Body.List[len(d.Body.List)-1].(*ast.ReturnStmt); ok && len(ret.Results) > 0 {
					fi.hasReturn = true
					fi.retArity = countResultArity(d.Type.Results)
				}
			}
			funcs = append(funcs, fi)

		case *ast.GenDecl:
			for _, sp := range d.Specs {
				switch s := sp.(type) {
				case *ast.ValueSpec:
					if d.Tok == token.CONST {
						for i, nm := range s.Names {
							if i < len(s.Values) {
								if bl, ok := s.Values[i].(*ast.BasicLit); ok && bl.Kind == token.STRING {
									constNames = append(constNames, nm.Name)
								}
							}
						}
					}
				case *ast.TypeSpec:
					if _, ok := s.Type.(*ast.StructType); ok && ast.IsExported(s.Name.Name) {
						structNames = append(structNames, s.Name.Name)
					}
				}
			}
		}
	}

	// 1b. Doc comments on functions.
	for _, fn := range funcs {
		fn := fn
		addCase(TransformSemanticPreserving, "comment_doc", fn.sigName,
			fmt.Sprintf("add/update doc comment on %s", fn.sigName),
			func(s string) (string, error) {
				return insertFuncDocComment(s, fn.sigName, "// "+fn.name+" doc comment updated for revision invariance check.")
			},
		)
	}

	// 1c. Inline comments inside function bodies.
	for _, fn := range funcs {
		fn := fn
		addCase(TransformSemanticPreserving, "comment_inline", fn.sigName,
			fmt.Sprintf("insert inline comment inside %s body", fn.sigName),
			func(s string) (string, error) {
				return insertInlineCommentInFunc(s, fn.sigName)
			},
		)
	}

	// 1d. Alpha-rename local parameter/receiver (semantics identical, definition hash changes).
	for _, fn := range funcs {
		if fn.firstParam == "" {
			continue
		}
		fn := fn
		addCase(TransformSemanticPreserving, "rename_local", fn.sigName,
			fmt.Sprintf("alpha-rename %s parameter %q -> %q", fn.sigName, fn.firstParam, fn.firstParam+"Arg"),
			func(s string) (string, error) {
				return alphaRenameFuncParam(s, fn.sigName, fn.firstParam, fn.firstParam+"Arg")
			},
		)
	}

	// 1e. Extract return expression into fresh local variable (semantics identical, definition hash changes).
	for _, fn := range funcs {
		if !fn.hasReturn || fn.retArity <= 0 {
			continue
		}
		fn := fn
		addCase(TransformSemanticPreserving, "extract_local", fn.sigName,
			fmt.Sprintf("extract return expression into local variable in %s", fn.sigName),
			func(s string) (string, error) {
				return extractReturnLocal(s, fn.sigName, fn.retArity)
			},
		)
	}

	// --- 2. Automated mutation operators ---

	// 2a. Mutate every string constant value.
	for _, cname := range constNames {
		cname := cname
		addCase(TransformMutation, "const_string_mutate", cname,
			fmt.Sprintf("mutate string constant %s value", cname),
			func(s string) (string, error) {
				return mutateStringConst(s, cname)
			},
		)
	}

	// 2b. Mutate string literals inside function bodies.
	for _, fn := range funcs {
		for idx, lit := range fn.strLits {
			fn := fn
			idx := idx
			lit := lit
			addCase(TransformMutation, "string_literal_mutate", fmt.Sprintf("%s_lit%d", fn.sigName, idx+1),
				fmt.Sprintf("mutate string literal %s in %s", lit, fn.sigName),
				func(s string) (string, error) {
					return mutateFuncStringLiteral(s, fn.sigName, lit)
				},
			)
		}
	}

	// 2c. Negate == / != in every guard if-statement.
	for _, fn := range funcs {
		for gi, stmtIdx := range fn.guardIdxs {
			fn := fn
			gi := gi
			stmtIdx := stmtIdx
			addCase(TransformMutation, "cond_negate", fmt.Sprintf("%s_if%d", fn.sigName, gi+1),
				fmt.Sprintf("negate guard condition #%d in %s", gi+1, fn.sigName),
				func(s string) (string, error) {
					return negateFuncGuard(s, fn.sigName, stmtIdx)
				},
			)
		}
	}

	// 2d. Delete each guard if-statement.
	for _, fn := range funcs {
		for gi, stmtIdx := range fn.guardIdxs {
			fn := fn
			gi := gi
			stmtIdx := stmtIdx
			addCase(TransformMutation, "stmt_delete_guard", fmt.Sprintf("%s_if%d", fn.sigName, gi+1),
				fmt.Sprintf("delete guard statement #%d in %s", gi+1, fn.sigName),
				func(s string) (string, error) {
					return deleteFuncStmt(s, fn.sigName, stmtIdx)
				},
			)
		}
	}

	// 2e. Return-value mutation for each function.
	for _, fn := range funcs {
		if !fn.hasReturn {
			continue
		}
		fn := fn
		addCase(TransformMutation, "return_mutate", fn.sigName,
			fmt.Sprintf("mutate return value of %s", fn.sigName),
			func(s string) (string, error) {
				return mutateFuncReturn(s, fn.sigName, fn.retArity)
			},
		)
	}

	// 2f. Add exported field to every exported struct type (tests GradeAPI).
	for _, sname := range structNames {
		sname := sname
		addCase(TransformMutation, "type_add_field", sname,
			fmt.Sprintf("add exported field ExtraMeta string to struct %s", sname),
			func(s string) (string, error) {
				return addStructField(s, sname, "ExtraMeta", "string")
			},
		)
	}

	// 2g. Add required parameter to exported functions (tests compile-breaking signatures & unreachable signature changes).
	for _, fn := range funcs {
		if !ast.IsExported(fn.name) || fn.name == "Error" {
			// Skip Error() so RPCError still implements error interface cleanly.
			continue
		}
		fn := fn
		addCase(TransformMutation, "sig_add_param", fn.sigName,
			fmt.Sprintf("add required parameter revTag int to %s", fn.sigName),
			func(s string) (string, error) {
				return addFuncParam(s, fn.sigName, "revTag", "int")
			},
		)
	}

	// 2h. Package init() mutations: (1) benign no-op init, (2) init mutating package state.
	addCase(TransformMutation, "init_noop", file.Name.Name+"_init_noop",
		"add package init() setting an unused package variable",
		func(s string) (string, error) {
			return s + "\nvar revInitUnused int\n\nfunc init() {\n\trevInitUnused = 1\n}\n", nil
		},
	)
	if upstreamRepo == multirepo.RepoIDL {
		addCase(TransformMutation, "init_behavior", "RPCError.Error_init",
			"add package init() altering error prefix variable used by RPCError.Error",
			func(s string) (string, error) {
				out := strings.Replace(s, `return fmt.Sprintf("[%s] %s", e.Code, e.Message)`,
					`return fmt.Sprintf("%s[%s] %s", revErrPrefix, e.Code, e.Message)`, 1)
				if out == s {
					return "", fmt.Errorf("target fmt.Sprintf not found")
				}
				return out + "\nvar revErrPrefix string\n\nfunc init() {\n\trevErrPrefix = \"ERR:\"\n}\n", nil
			},
		)
	} else if upstreamRepo == multirepo.RepoSDK {
		addCase(TransformMutation, "init_behavior", "Client.Call_init",
			"add package init() mutating default method prefix prepended in Client.Call",
			func(s string) (string, error) {
				out := strings.Replace(s, `return c.transport.DoCall(ctx, rctx, req)`,
					`req.Method = revMethodPrefix + req.Method`+"\n\t"+`return c.transport.DoCall(ctx, rctx, req)`, 1)
				if out == s {
					return "", fmt.Errorf("target DoCall not found")
				}
				return out + "\nvar revMethodPrefix string\n\nfunc init() {\n\trevMethodPrefix = \"v2.\"\n}\n", nil
			},
		)
	}

	return out, nil
}

func sanitizeSymID(s string) string {
	r := strings.NewReplacer(".", "_", "*", "", " ", "_")
	return r.Replace(s)
}

func recvTypeName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return recvTypeName(t.X)
	case *ast.Ident:
		return t.Name
	default:
		return ""
	}
}

func countResultArity(fl *ast.FieldList) int {
	if fl == nil {
		return 0
	}
	n := 0
	for _, f := range fl.List {
		if len(f.Names) == 0 {
			n++
		} else {
			n += len(f.Names)
		}
	}
	return n
}

func findFuncDecl(file *ast.File, sigName string) *ast.FuncDecl {
	for _, decl := range file.Decls {
		d, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		name := d.Name.Name
		if d.Recv != nil && len(d.Recv.List) > 0 {
			name = recvTypeName(d.Recv.List[0].Type) + "." + d.Name.Name
		}
		if name == sigName {
			return d
		}
	}
	return nil
}

func parseAndFormat(src string, mutate func(fset *token.FileSet, file *ast.File) error) (string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "rev.go", src, parser.ParseComments)
	if err != nil {
		return "", err
	}
	if err := mutate(fset, file); err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := format.Node(&buf, fset, file); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func insertFuncDocComment(src, sigName, commentLine string) (string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "rev.go", src, parser.ParseComments)
	if err != nil {
		return "", err
	}
	fn := findFuncDecl(file, sigName)
	if fn == nil {
		return "", fmt.Errorf("func %s not found", sigName)
	}
	pos := fset.Position(fn.Pos()).Offset
	return src[:pos] + commentLine + "\n" + src[pos:], nil
}

func insertInlineCommentInFunc(src, sigName string) (string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "rev.go", src, parser.ParseComments)
	if err != nil {
		return "", err
	}
	fn := findFuncDecl(file, sigName)
	if fn == nil || fn.Body == nil {
		return "", fmt.Errorf("func %s not found", sigName)
	}
	pos := fset.Position(fn.Body.Lbrace).Offset + 1
	return src[:pos] + "\n\t// inline comment preserving semantics" + src[pos:], nil
}

func alphaRenameFuncParam(src, sigName, oldName, newName string) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		fn := findFuncDecl(file, sigName)
		if fn == nil || fn.Body == nil {
			return fmt.Errorf("func %s not found", sigName)
		}
		renameFieldList := func(fl *ast.FieldList) {
			if fl == nil {
				return
			}
			for _, f := range fl.List {
				for _, nm := range f.Names {
					if nm.Name == oldName {
						nm.Name = newName
					}
				}
			}
		}
		renameFieldList(fn.Recv)
		renameFieldList(fn.Type.Params)
		// Walk body avoiding SelectorExpr.Sel and KeyValueExpr.Key.
		var walk func(n ast.Node)
		walk = func(n ast.Node) {
			if n == nil {
				return
			}
			switch x := n.(type) {
			case *ast.Ident:
				if x.Name == oldName {
					x.Name = newName
				}
			case *ast.SelectorExpr:
				walk(x.X)
			case *ast.KeyValueExpr:
				walk(x.Value)
			default:
				ast.Inspect(n, func(child ast.Node) bool {
					if child == n || child == nil {
						return true
					}
					switch child.(type) {
					case *ast.Ident, *ast.SelectorExpr, *ast.KeyValueExpr:
						walk(child)
						return false
					}
					return true
				})
			}
		}
		walk(fn.Body)
		return nil
	})
}

func extractReturnLocal(src, sigName string, arity int) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		fn := findFuncDecl(file, sigName)
		if fn == nil || fn.Body == nil || len(fn.Body.List) == 0 {
			return fmt.Errorf("func %s not found", sigName)
		}
		lastIdx := len(fn.Body.List) - 1
		ret, ok := fn.Body.List[lastIdx].(*ast.ReturnStmt)
		if !ok || len(ret.Results) == 0 {
			return fmt.Errorf("func %s has no trailing return", sigName)
		}
		lhs := make([]ast.Expr, arity)
		retExprs := make([]ast.Expr, arity)
		for i := 0; i < arity; i++ {
			id := fmt.Sprintf("extractedRes%d", i)
			lhs[i] = ast.NewIdent(id)
			retExprs[i] = ast.NewIdent(id)
		}
		assign := &ast.AssignStmt{
			Lhs: lhs,
			Tok: token.DEFINE,
			Rhs: ret.Results,
		}
		newRet := &ast.ReturnStmt{Results: retExprs}
		fn.Body.List = append(fn.Body.List[:lastIdx], assign, newRet)
		return nil
	})
}

func mutateStringConst(src, constName string) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		found := false
		for _, decl := range file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.CONST {
				continue
			}
			for _, sp := range gd.Specs {
				vs, ok := sp.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, nm := range vs.Names {
					if nm.Name == constName && i < len(vs.Values) {
						bl, ok := vs.Values[i].(*ast.BasicLit)
						if !ok || bl.Kind != token.STRING {
							return fmt.Errorf("const %s is not string literal", constName)
						}
						unq, err := strconv.Unquote(bl.Value)
						if err != nil {
							return err
						}
						bl.Value = strconv.Quote(unq + "_MUT")
						found = true
					}
				}
			}
		}
		if !found {
			return fmt.Errorf("const %s not found", constName)
		}
		return nil
	})
}

func mutateFuncStringLiteral(src, sigName, litVal string) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		fn := findFuncDecl(file, sigName)
		if fn == nil || fn.Body == nil {
			return fmt.Errorf("func %s not found", sigName)
		}
		mutated := false
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if mutated {
				return false
			}
			bl, ok := n.(*ast.BasicLit)
			if ok && bl.Kind == token.STRING && bl.Value == litVal {
				unq, err := strconv.Unquote(bl.Value)
				if err == nil {
					bl.Value = strconv.Quote(unq + " [mutated]")
					mutated = true
				}
			}
			return !mutated
		})
		if !mutated {
			return fmt.Errorf("literal %s not found in %s", litVal, sigName)
		}
		return nil
	})
}

func negateFuncGuard(src, sigName string, stmtIdx int) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		fn := findFuncDecl(file, sigName)
		if fn == nil || fn.Body == nil || stmtIdx >= len(fn.Body.List) {
			return fmt.Errorf("stmt %d in %s not found", stmtIdx, sigName)
		}
		ifs, ok := fn.Body.List[stmtIdx].(*ast.IfStmt)
		if !ok {
			return fmt.Errorf("stmt %d in %s is not if", stmtIdx, sigName)
		}
		be, ok := ifs.Cond.(*ast.BinaryExpr)
		if !ok {
			return fmt.Errorf("if cond in %s is not binary", sigName)
		}
		switch be.Op {
		case token.EQL:
			be.Op = token.NEQ
		case token.NEQ:
			be.Op = token.EQL
		default:
			return fmt.Errorf("unsupported op %v", be.Op)
		}
		return nil
	})
}

func deleteFuncStmt(src, sigName string, stmtIdx int) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		fn := findFuncDecl(file, sigName)
		if fn == nil || fn.Body == nil || stmtIdx >= len(fn.Body.List) {
			return fmt.Errorf("stmt %d in %s not found", stmtIdx, sigName)
		}
		fn.Body.List = append(fn.Body.List[:stmtIdx], fn.Body.List[stmtIdx+1:]...)
		// Keep imports used if strings was only used in deleted guards.
		return ensureImportsUsed(file)
	})
}

func ensureImportsUsed(file *ast.File) error {
	// If "strings" is imported but no longer referenced, add a blank reference `var _ = strings.TrimSpace`.
	hasStringsImport := false
	for _, imp := range file.Imports {
		if imp.Path.Value == `"strings"` {
			hasStringsImport = true
		}
	}
	if !hasStringsImport {
		return nil
	}
	used := false
	ast.Inspect(file, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok && id.Name == "strings" {
				used = true
			}
		}
		return !used
	})
	if !used {
		file.Decls = append(file.Decls, &ast.GenDecl{
			Tok: token.VAR,
			Specs: []ast.Spec{
				&ast.ValueSpec{
					Names: []*ast.Ident{ast.NewIdent("_")},
					Values: []ast.Expr{
						&ast.SelectorExpr{X: ast.NewIdent("strings"), Sel: ast.NewIdent("TrimSpace")},
					},
				},
			},
		})
	}
	return nil
}

func mutateFuncReturn(src, sigName string, arity int) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		fn := findFuncDecl(file, sigName)
		if fn == nil || fn.Body == nil || len(fn.Body.List) == 0 {
			return fmt.Errorf("func %s not found", sigName)
		}
		lastIdx := len(fn.Body.List) - 1
		switch sigName {
		case "RPCError.Error":
			fn.Body.List[lastIdx] = &ast.ReturnStmt{
				Results: []ast.Expr{&ast.SelectorExpr{X: ast.NewIdent("e"), Sel: ast.NewIdent("Message")}},
			}
			// Keep fmt import used.
			file.Decls = append(file.Decls, &ast.GenDecl{
				Tok: token.VAR,
				Specs: []ast.Spec{
					&ast.ValueSpec{
						Names:  []*ast.Ident{ast.NewIdent("_")},
						Values: []ast.Expr{&ast.SelectorExpr{X: ast.NewIdent("fmt"), Sel: ast.NewIdent("Sprintf")}},
					},
				},
			})
		case "NewError":
			fn.Body.List[lastIdx] = &ast.ReturnStmt{
				Results: []ast.Expr{
					&ast.UnaryExpr{
						Op: token.AND,
						X: &ast.CompositeLit{
							Type: ast.NewIdent("RPCError"),
							Elts: []ast.Expr{
								&ast.KeyValueExpr{Key: ast.NewIdent("Code"), Value: ast.NewIdent("CodeInternal")},
								&ast.KeyValueExpr{Key: ast.NewIdent("Message"), Value: ast.NewIdent("msg")},
							},
						},
					},
				},
			}
		case "NewClient":
			fn.Body.List[lastIdx] = &ast.ReturnStmt{
				Results: []ast.Expr{
					&ast.UnaryExpr{
						Op: token.AND,
						X: &ast.CompositeLit{
							Type: ast.NewIdent("Client"),
							Elts: []ast.Expr{
								&ast.KeyValueExpr{Key: ast.NewIdent("endpoint"), Value: &ast.BasicLit{Kind: token.STRING, Value: `"mutated-endpoint"`}},
								&ast.KeyValueExpr{Key: ast.NewIdent("transport"), Value: ast.NewIdent("transport")},
							},
						},
					},
				},
			}
		case "Client.Endpoint":
			fn.Body.List[lastIdx] = &ast.ReturnStmt{
				Results: []ast.Expr{&ast.BasicLit{Kind: token.STRING, Value: `""`}},
			}
		case "Client.Call":
			fn.Body.List[lastIdx] = &ast.ReturnStmt{
				Results: []ast.Expr{
					&ast.CompositeLit{Type: ast.NewIdent("CallResponse")},
					ast.NewIdent("nil"),
				},
			}
		case "Client.Stream":
			fn.Body.List[lastIdx] = &ast.ReturnStmt{
				Results: []ast.Expr{ast.NewIdent("nil")},
			}
		default:
			if arity == 1 {
				fn.Body.List[lastIdx] = &ast.ReturnStmt{Results: []ast.Expr{ast.NewIdent("nil")}}
			} else {
				return fmt.Errorf("no return mutation rule for %s", sigName)
			}
		}
		return nil
	})
}

func addStructField(src, structName, fieldName, fieldType string) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		found := false
		for _, decl := range file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.TYPE {
				continue
			}
			for _, sp := range gd.Specs {
				ts, ok := sp.(*ast.TypeSpec)
				if !ok || ts.Name.Name != structName {
					continue
				}
				st, ok := ts.Type.(*ast.StructType)
				if !ok {
					continue
				}
				st.Fields.List = append(st.Fields.List, &ast.Field{
					Names: []*ast.Ident{ast.NewIdent(fieldName)},
					Type:  ast.NewIdent(fieldType),
				})
				found = true
			}
		}
		if !found {
			return fmt.Errorf("struct %s not found", structName)
		}
		return nil
	})
}

func addFuncParam(src, sigName, paramName, paramType string) (string, error) {
	return parseAndFormat(src, func(_ *token.FileSet, file *ast.File) error {
		fn := findFuncDecl(file, sigName)
		if fn == nil {
			return fmt.Errorf("func %s not found", sigName)
		}
		if fn.Type.Params == nil {
			fn.Type.Params = &ast.FieldList{}
		}
		fn.Type.Params.List = append(fn.Type.Params.List, &ast.Field{
			Names: []*ast.Ident{ast.NewIdent(paramName)},
			Type:  ast.NewIdent(paramType),
		})
		return nil
	})
}
