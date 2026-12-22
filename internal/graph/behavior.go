package graph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
	"golang.org/x/tools/go/ssa"
	"golang.org/x/tools/go/ssa/ssautil"
)

// Behavior-change analysis.
//
// The exported-API diff (api.go) only sees SIGNATURES. A downstream whose
// tests pass against a new upstream may still be affected by a changed
// function BODY, a changed constant/variable value, an unexported helper the
// upstream's exported API calls, or a pass-through repo in between. This file
// builds a symbol-level reference graph over every workspace module and hashes
// each symbol's definition, so the runtime can answer:
//
//   - which symbols of an upstream changed DEFINITION between two artifacts
//     (ChangedSymbols), and
//   - which of those a downstream's non-test code can REACH, through any chain
//     of references across repos (Reach), with an explaining path.
//
// Soundness model (conservative where cheap, documented where not):
//   - concrete calls use the selected method. Types converted to interfaces
//     retain conservative method edges, including promoted methods;
//   - every symbol of a package depends on the package's init functions and on
//     its non-Go files (embedded assets);
//   - blind spots: reflection, unsafe/linkname, and behavior of non-workspace
//     dependencies (stdlib / module cache) are not modeled.

// BehaviorSymbol is one package-level declaration (func, method, var, const,
// type) or synthetic package node with its definition hash.
type BehaviorSymbol struct {
	Key    string `json:"key"`
	Kind   string `json:"kind"` // func | method | var | const | type | init | assets
	Hash   string `json:"hash"`
	Module string `json:"module"`
	// Pkg is the import path of the declaring package.
	Pkg string `json:"pkg"`
	// File is the coverage-profile style file name (import path + "/" + base).
	File       string      `json:"file,omitempty"`
	Statements []Statement `json:"-"`
	StartLine  int         `json:"start_line,omitempty"`
	EndLine    int         `json:"end_line,omitempty"`
}

// IsFunc reports whether the symbol has executable statements of its own.
func (s *BehaviorSymbol) IsFunc() bool {
	return s != nil && (s.Kind == "func" || s.Kind == "method" || s.Kind == "init")
}

// BehaviorGraph is the symbol reference graph of a set of workspace modules.
type BehaviorGraph struct {
	Symbols map[string]*BehaviorSymbol `json:"symbols"`
	Refs    map[string][]string        `json:"refs"`
}

// BuildBehaviorGraph type-checks target (non-test code, with every dependency
// loaded from source through a temporary go.work over workspace) and builds
// the behavior graph of every package that belongs to a workspace module.
// When onlyTarget is true only the target module's packages are included.
func BuildBehaviorGraph(ctx context.Context, target RepoSpec, workspace []RepoSpec, onlyTarget bool) (*BehaviorGraph, error) {
	targetDir, err := resolveDir(target.Dir)
	if err != nil {
		return nil, fmt.Errorf("resolve %s: %w", target.ID, err)
	}
	targetMod, _, err := parseGoMod(filepath.Join(targetDir, "go.mod"))
	if err != nil {
		return nil, fmt.Errorf("parse go.mod of %s: %w", target.ID, err)
	}
	modules := map[string]bool{targetMod: true}
	if !onlyTarget {
		for _, sp := range workspace {
			if d, err := resolveDir(sp.Dir); err == nil {
				if mp, _, err := parseGoMod(filepath.Join(d, "go.mod")); err == nil {
					modules[mp] = true
				}
			}
		}
	}
	workFile, cleanup, err := writeTempGoWork(targetDir, workspace)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	roots, err := loadPackages(ctx, targetDir, workFile, false)
	if err != nil {
		return nil, fmt.Errorf("load packages for %s: %w", target.ID, err)
	}

	g := &BehaviorGraph{Symbols: map[string]*BehaviorSymbol{}, Refs: map[string][]string{}}
	pkgModule := map[string]string{}
	var pkgs []*packages.Package
	packages.Visit(roots, nil, func(p *packages.Package) {
		if p.Module == nil || !modules[p.Module.Path] {
			return
		}
		pkgModule[p.PkgPath] = p.Module.Path
		pkgs = append(pkgs, p)
	})
	slices.SortFunc(pkgs, func(a, b *packages.Package) int { return strings.Compare(a.PkgPath, b.PkgPath) })
	methods := map[string][]string{}
	for _, p := range pkgs {
		for _, obj := range p.TypesInfo.Defs {
			fn, ok := obj.(*types.Func)
			if !ok || fn.Signature().Recv() == nil || types.IsInterface(fn.Signature().Recv().Type()) {
				continue
			}
			if k := objectKey(fn, pkgModule); k != "" {
				methods[fn.Name()] = append(methods[fn.Name()], k)
			}
		}
	}
	for _, p := range pkgs {
		g.addPackage(p, pkgModule, methods)
	}
	g.addDispatch(pkgs, pkgModule)
	for k, refs := range g.Refs {
		slices.Sort(refs)
		g.Refs[k] = slices.Compact(refs)
	}
	return g, nil
}

func hashString(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// objectKey maps a referenced object to its behavior-graph key ("" when it is
// local, a field, or outside the workspace modules).
func objectKey(obj types.Object, pkgModule map[string]string) string {
	if obj == nil || obj.Pkg() == nil {
		return ""
	}
	if _, ok := pkgModule[obj.Pkg().Path()]; !ok {
		return ""
	}
	pkgPath := obj.Pkg().Path()
	switch o := obj.(type) {
	case *types.Func:
		o = o.Origin()
		if sig, ok := o.Type().(*types.Signature); ok && sig.Recv() != nil {
			named := unwrapNamed(sig.Recv().Type())
			if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
				return ""
			}
			if _, isIface := named.Underlying().(*types.Interface); isIface {
				return pkgSymbolKey(named.Obj().Pkg().Path(), named.Obj().Name())
			}
			return memberSymbolKey(named.Obj().Pkg().Path(), named.Obj().Name(), o.Name())
		}
		if o.Parent() == o.Pkg().Scope() {
			return pkgSymbolKey(pkgPath, o.Name())
		}
	case *types.Var:
		if !o.IsField() && o.Parent() == o.Pkg().Scope() {
			return pkgSymbolKey(pkgPath, o.Name())
		}
	case *types.Const, *types.TypeName:
		if obj.Parent() == obj.Pkg().Scope() {
			return pkgSymbolKey(pkgPath, obj.Name())
		}
	}
	return ""
}

func (g *BehaviorGraph) addPackage(p *packages.Package, pkgModule map[string]string, methods map[string][]string) {
	if p.TypesInfo == nil || p.Fset == nil {
		return
	}
	mod := pkgModule[p.PkgPath]
	info := p.TypesInfo
	refsIn := func(n ast.Node) []string {
		var out []string
		if n == nil {
			return nil
		}
		ast.Inspect(n, func(x ast.Node) bool {
			// Interface selections (including generic constraints) can dispatch
			// to any matching implementation, even without a local conversion.
			if sel, ok := x.(*ast.SelectorExpr); ok {
				if s := info.Selections[sel]; s != nil && types.IsInterface(s.Recv()) {
					out = append(out, methods[sel.Sel.Name]...)
				}
			}
			id, ok := x.(*ast.Ident)
			if !ok {
				return true
			}
			if k := objectKey(info.Uses[id], pkgModule); k != "" {
				out = append(out, k)
			}
			return true
		})
		return out
	}
	add := func(sym *BehaviorSymbol, refs []string) {
		sym.Module, sym.Pkg = mod, p.PkgPath
		if prev, ok := g.Symbols[sym.Key]; ok {
			// Same key declared twice (e.g. several init funcs): combine.
			sym.Hash = hashString(prev.Hash, sym.Hash)
		}
		g.Symbols[sym.Key] = sym
		g.Refs[sym.Key] = append(g.Refs[sym.Key], refs...)
	}
	pos := func(n ast.Node) (string, int, int) {
		start, end := p.Fset.Position(n.Pos()), p.Fset.Position(n.End())
		return p.PkgPath + "/" + filepath.Base(start.Filename), start.Line, end.Line
	}

	initKey := pkgSymbolKey(p.PkgPath, "<init>")
	assetsKey := pkgSymbolKey(p.PkgPath, "<assets>")
	hasInit := false
	var pkgSymbols []string

	for _, f := range p.Syntax {
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				text := definition(info, d)
				file, sl, el := pos(d)
				if d.Recv == nil && d.Name.Name == "init" {
					hasInit = true
					add(&BehaviorSymbol{Key: initKey, Kind: "init", Hash: hashString(text), File: file, StartLine: sl, EndLine: el}, refsIn(d))
					continue
				}
				key, kind := pkgSymbolKey(p.PkgPath, d.Name.Name), "func"
				if d.Recv != nil && len(d.Recv.List) > 0 {
					obj, _ := info.Defs[d.Name].(*types.Func)
					if obj == nil {
						continue
					}
					named := unwrapNamed(obj.Type().(*types.Signature).Recv().Type())
					if named == nil {
						continue
					}
					key, kind = memberSymbolKey(p.PkgPath, named.Obj().Name(), d.Name.Name), "method"
				}
				add(&BehaviorSymbol{Key: key, Kind: kind, Statements: statements(p.Fset, info, d), Hash: hashString(text), File: file, StartLine: sl, EndLine: el}, refsIn(d))
				pkgSymbols = append(pkgSymbols, key)
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						key := pkgSymbolKey(p.PkgPath, s.Name.Name)
						add(&BehaviorSymbol{Key: key, Kind: "type", Hash: hashString(definition(info, s))}, refsIn(s.Type))
						pkgSymbols = append(pkgSymbols, key)
					case *ast.ValueSpec:
						text := definition(info, s)
						for _, name := range s.Names {
							if name.Name == "_" {
								continue
							}
							kind, val := "var", ""
							if c, ok := info.Defs[name].(*types.Const); ok {
								kind, val = "const", c.Val().ExactString()+" "+canonicalTypeString(c.Type())
							}
							key := pkgSymbolKey(p.PkgPath, name.Name)
							refs := refsIn(s)
							add(&BehaviorSymbol{Key: key, Kind: kind, Hash: hashString(text, val)}, refs)
							pkgSymbols = append(pkgSymbols, key)
						}
					}
				}
			}
		}
	}
	// Package-wide dependencies: init functions and non-Go files.
	var pkgDeps []string
	if hasInit {
		pkgDeps = append(pkgDeps, initKey)
	}
	if h := packageAssetsHash(p); h != "" {
		g.Symbols[assetsKey] = &BehaviorSymbol{Key: assetsKey, Kind: "assets", Hash: h, Module: mod, Pkg: p.PkgPath}
		pkgDeps = append(pkgDeps, assetsKey)
	}
	if len(pkgDeps) > 0 {
		for _, k := range pkgSymbols {
			g.Refs[k] = append(g.Refs[k], pkgDeps...)
		}
	}
}

// packageAssetsHash hashes the non-Go regular files of a package directory
// (embedded data, templates); go.mod/go.sum and Markdown are ignored.
func packageAssetsHash(p *packages.Package) string {
	if len(p.GoFiles) == 0 {
		return ""
	}
	dir := filepath.Dir(p.GoFiles[0])
	entries, err := os.ReadDir(dir)
	if err != nil {
		return ""
	}
	var parts []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || strings.HasSuffix(name, ".go") || name == "go.mod" || name == "go.sum" || strings.HasSuffix(strings.ToLower(name), ".md") || strings.HasPrefix(name, ".") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		sum := sha256.Sum256(raw)
		parts = append(parts, name+":"+hex.EncodeToString(sum[:]))
	}
	if len(parts) == 0 {
		return ""
	}
	slices.Sort(parts)
	return hashString(parts...)
}

// ChangedSymbols returns the keys of module whose definition differs between
// before and after. Removed symbols must be checked in the previous graph.
func ChangedSymbols(before, after *BehaviorGraph, module string) []string {
	var out []string
	for k, s := range before.Symbols {
		if s.Module == module && after.Symbols[k] == nil {
			out = append(out, k)
		}
	}
	for k, s := range after.Symbols {
		if s.Module != module {
			continue
		}
		if b, ok := before.Symbols[k]; !ok || b.Hash != s.Hash {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// BehaviorReach is one changed symbol reachable from a downstream.
type BehaviorReach struct {
	Changed string   `json:"changed"`
	Path    []string `json:"path"` // root ... Changed
	// Target is the nearest function on Path (walking back from Changed) whose
	// execution a test must cover to exercise the change.
	Target string `json:"target"`
	// Alternatives are the functions whose execution exercises Changed: the
	// symbol itself for a function, else every reachable function that uses it
	// through non-function symbols only (any one of them is evidence).
	Alternatives []string `json:"alternatives,omitempty"`
}

// Reach walks the graph from every symbol of rootModule and returns the
// changed symbols it can reach, each with a shortest explaining path.
func (g *BehaviorGraph) Reach(rootModule string, changed []string) []BehaviorReach {
	want := map[string]bool{}
	for _, k := range changed {
		want[k] = true
	}
	var queue []string
	parent := map[string]string{}
	seen := map[string]bool{}
	var roots []string
	for k, s := range g.Symbols {
		if s.Module == rootModule {
			roots = append(roots, k)
		}
	}
	slices.Sort(roots)
	for _, k := range roots {
		seen[k] = true
		queue = append(queue, k)
	}
	var out []BehaviorReach
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if want[cur] && g.Symbols[cur] != nil && g.Symbols[cur].Module != rootModule {
			path := []string{cur}
			for p, ok := parent[cur]; ok; p, ok = parent[p] {
				path = append([]string{p}, path...)
			}
			target := ""
			for i := len(path) - 1; i >= 0; i-- {
				if g.Symbols[path[i]].IsFunc() {
					target = path[i]
					break
				}
			}
			out = append(out, BehaviorReach{Changed: cur, Path: path, Target: target})
		}
		for _, nx := range g.Refs[cur] {
			if !seen[nx] && g.Symbols[nx] != nil {
				seen[nx] = true
				parent[nx] = cur
				queue = append(queue, nx)
			}
		}
	}
	slices.SortFunc(out, func(a, b BehaviorReach) int { return strings.Compare(a.Changed, b.Changed) })
	var rev map[string][]string
	for i := range out {
		if g.Symbols[out[i].Changed].IsFunc() {
			out[i].Alternatives = []string{out[i].Changed}
			continue
		}
		if rev == nil {
			rev = map[string][]string{}
			for from, tos := range g.Refs {
				for _, to := range tos {
					rev[to] = append(rev[to], from)
				}
			}
		}
		out[i].Alternatives = g.funcFrontier(out[i].Changed, rev, seen)
	}
	return out
}

// funcFrontier walks reverse references from key through non-function
// symbols and returns the reachable (in seen) functions where it stops.
func (g *BehaviorGraph) funcFrontier(key string, rev map[string][]string, seen map[string]bool) []string {
	visited := map[string]bool{key: true}
	queue := []string{key}
	var funcs []string
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, from := range rev[cur] {
			if visited[from] || !seen[from] {
				continue
			}
			visited[from] = true
			if g.Symbols[from].IsFunc() {
				funcs = append(funcs, from)
				continue
			}
			queue = append(queue, from)
		}
	}
	slices.Sort(funcs)
	return funcs
}

// ModulePath returns the module path declared by dir/go.mod.
func ModulePath(dir string) (string, error) {
	d, err := resolveDir(dir)
	if err != nil {
		return "", err
	}
	mp, _, err := parseGoMod(filepath.Join(d, "go.mod"))
	return mp, err
}

// SSA accounts for implicit interface conversions in arguments, returns,
// literals, channel sends and assignments. Keep the full method set for
// escaping types, even when the interface is empty or later re-asserted.
func (g *BehaviorGraph) addDispatch(pkgs []*packages.Package, modules map[string]string) {
	prog, _ := ssautil.Packages(pkgs, ssa.InstantiateGenerics|ssa.BuildSerially)
	prog.Build()
	for _, t := range prog.RuntimeTypes() {
		named := unwrapNamed(t)
		if named == nil || types.IsInterface(t) {
			continue
		}
		key := objectKey(named.Obj(), modules)
		if key == "" {
			continue
		}
		ms := prog.MethodSets.MethodSet(t)
		for i := 0; i < ms.Len(); i++ {
			if m := objectKey(ms.At(i).Obj(), modules); m != "" {
				g.Refs[key] = append(g.Refs[key], m)
			}
		}
	}
}
