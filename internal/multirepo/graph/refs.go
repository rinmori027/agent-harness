package graph

import (
	"context"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"slices"
	"strings"
)

// CallSite records one concrete downstream reference to an upstream exported symbol.
type CallSite struct {
	DownstreamRepo string     `json:"downstream_repo"`
	UpstreamRepo   string     `json:"upstream_repo"`
	File           string     `json:"file"` // relative to downstream repo root
	Line           int        `json:"line"`
	Column         int        `json:"column"`
	SymbolKey      string     `json:"symbol_key"`
	Kind           SymbolKind `json:"kind"`
}

// RepoReferences summarizes all upstream symbols referenced by one downstream repo.
type RepoReferences struct {
	RepoID       string                      `json:"repo_id"`
	UsedByRepo   map[string]map[string]bool  `json:"used_by_repo"` // upstreamRepoID -> symbolKey -> true
	CallSites    []CallSite                  `json:"call_sites"`
}

// ImpactRisk summarizes static symbol overlap between an upstream API diff and a
// downstream repository's referenced symbols.
//
// Under the re-run-first protocol, static overlap does NOT by itself invoke the
// LLM: the orchestrator ALWAYS re-runs independent verification first (0 LLM),
// and uses ImpactRisk + CallSites to (1) supply exact repair context if
// re-verification fails, or (2) flag semantic risk (NeedsAttention) if
// re-verification passes despite referenced signature/constant changes.
type ImpactRisk string

const (
	RiskNone          ImpactRisk = "no_symbol_overlap"
	RiskSymbolOverlap ImpactRisk = "symbol_overlap"
)

// ReverifyDecision is the deterministic orchestrator action after re-running
// independent acceptance against a new upstream revision.
type ReverifyDecision string

const (
	// DecisionUpdateBinding means re-verification passed AND static symbol overlap
	// is empty: update bound upstream snapshot directly (0 LLM).
	DecisionUpdateBinding ReverifyDecision = "update_binding"
	// DecisionNeedsAttention means re-verification passed BUT at least one
	// referenced upstream symbol changed signature or constant value (e.g.
	// variadic parameter added or exported constant changed 1000->10 without test
	// coverage): flag for human review (0 LLM).
	DecisionNeedsAttention ReverifyDecision = "needs_attention"
	// DecisionStaleRepair means re-verification failed: mark node stale and run
	// incremental LLM repair seeded with ImpactedSymbols + CallSites + diagnostics.
	DecisionStaleRepair ReverifyDecision = "stale_repair"
)

// DownstreamImpact captures the computed static impact & call sites for one downstream repo.
type DownstreamImpact struct {
	RepoID          string       `json:"repo_id"`
	Risk            ImpactRisk   `json:"risk"`
	ImpactedSymbols []string     `json:"impacted_symbols,omitempty"`
	CallSites       []CallSite   `json:"call_sites,omitempty"`
}

// EvaluateReverifyOutcome combines the authoritative re-verification result with
// static symbol overlap under the re-run-first protocol.
func EvaluateReverifyOutcome(impact DownstreamImpact, reverifyPassed bool) ReverifyDecision {
	if !reverifyPassed {
		return DecisionStaleRepair
	}
	if impact.Risk == RiskSymbolOverlap {
		return DecisionNeedsAttention
	}
	return DecisionUpdateBinding
}

// ImpactReport summarizes blast radius across all transitive dependents of an upstream repo.
type ImpactReport struct {
	UpstreamRepo string             `json:"upstream_repo"`
	APIDiff      APIDiff            `json:"api_diff"`
	Downstreams  []DownstreamImpact `json:"downstreams"`
}

// AnalyzeReferences type-checks downstreamRepo (including test files) against
// the current workspaceRepos via an offline go.work and extracts every reference
// to exported symbols declared in any other workspace repository.
func AnalyzeReferences(ctx context.Context, dag *DAG, downstreamRepoID string, includeTests bool) (*RepoReferences, error) {
	node, ok := dag.Node(downstreamRepoID)
	if !ok {
		return nil, fmt.Errorf("unknown downstream repo %q", downstreamRepoID)
	}

	workspaceSpecs := make([]RepoSpec, 0, len(dag.Nodes))
	for _, n := range dag.Nodes {
		workspaceSpecs = append(workspaceSpecs, RepoSpec{ID: n.ID, Dir: n.Dir, Mode: n.Mode})
	}
	workFile, cleanup, err := writeTempGoWork(node.Dir, workspaceSpecs)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	pkgs, err := loadPackages(ctx, node.Dir, workFile, includeTests)
	if err != nil {
		return nil, fmt.Errorf("load downstream packages for %s: %w", downstreamRepoID, err)
	}

	// Build modulePath -> repoID sorted longest-prefix-first for matching pkgPath -> upstreamRepoID.
	type modEntry struct {
		modPath string
		repoID  string
	}
	var mods []modEntry
	for id, n := range dag.Nodes {
		if id == downstreamRepoID {
			continue
		}
		mods = append(mods, modEntry{modPath: n.ModulePath, repoID: id})
	}
	slices.SortFunc(mods, func(a, b modEntry) int {
		if len(b.modPath) != len(a.modPath) {
			return len(b.modPath) - len(a.modPath)
		}
		return strings.Compare(a.modPath, b.modPath)
	})
	matchUpstream := func(pkgPath string) (string, bool) {
		for _, m := range mods {
			if pkgPath == m.modPath || strings.HasPrefix(pkgPath, m.modPath+"/") {
				return m.repoID, true
			}
		}
		return "", false
	}

	refs := &RepoReferences{
		RepoID:     downstreamRepoID,
		UsedByRepo: make(map[string]map[string]bool),
	}
	seenSite := make(map[string]bool)

	record := func(fset *token.FileSet, pos token.Pos, upRepo, symKey string, kind SymbolKind) {
		if !pos.IsValid() || upRepo == "" || symKey == "" {
			return
		}
		p := fset.Position(pos)
		if p.Filename == "" {
			return
		}
		rel, err := filepath.Rel(node.Dir, p.Filename)
		if err != nil || strings.HasPrefix(rel, "..") {
			return
		}
		rel = filepath.ToSlash(rel)
		if refs.UsedByRepo[upRepo] == nil {
			refs.UsedByRepo[upRepo] = make(map[string]bool)
		}
		refs.UsedByRepo[upRepo][symKey] = true

		dedup := fmt.Sprintf("%s:%d:%d:%s:%s", rel, p.Line, p.Column, symKey, kind)
		if seenSite[dedup] {
			return
		}
		seenSite[dedup] = true
		refs.CallSites = append(refs.CallSites, CallSite{
			DownstreamRepo: downstreamRepoID,
			UpstreamRepo:   upRepo,
			File:           rel,
			Line:           p.Line,
			Column:         p.Column,
			SymbolKey:      symKey,
			Kind:           kind,
		})
	}

	for _, pkg := range pkgs {
		if pkg.TypesInfo == nil || pkg.Fset == nil {
			continue
		}
		info := pkg.TypesInfo

		// 1. Direct selector expressions (methods & struct fields).
		for selExpr, sel := range info.Selections {
			if sel == nil || sel.Obj() == nil || !sel.Obj().Exported() {
				continue
			}
			named := unwrapNamed(sel.Recv())
			if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
				continue
			}
			upPkg := named.Obj().Pkg().Path()
			upRepo, ok := matchUpstream(upPkg)
			if !ok {
				continue
			}
			var kind SymbolKind
			switch sel.Kind() {
			case types.MethodVal, types.MethodExpr:
				kind = KindMethod
			case types.FieldVal:
				kind = KindField
			default:
				continue
			}
			key := memberSymbolKey(upPkg, named.Obj().Name(), sel.Obj().Name())
			record(pkg.Fset, selExpr.Sel.Pos(), upRepo, key, kind)
		}

		// 2. Direct package-level identifier uses (funcs, types, consts, vars).
		for ident, obj := range info.Uses {
			if obj == nil || !obj.Exported() || obj.Pkg() == nil {
				continue
			}
			upPkg := obj.Pkg().Path()
			upRepo, ok := matchUpstream(upPkg)
			if !ok {
				continue
			}
			switch o := obj.(type) {
			case *types.Func:
				// Skip methods here (handled via Selections with receiver type name).
				if sig, ok := o.Type().(*types.Signature); ok && sig.Recv() != nil {
					continue
				}
				record(pkg.Fset, ident.Pos(), upRepo, pkgSymbolKey(upPkg, o.Name()), KindFunc)
			case *types.TypeName:
				record(pkg.Fset, ident.Pos(), upRepo, pkgSymbolKey(upPkg, o.Name()), KindType)
			case *types.Const:
				record(pkg.Fset, ident.Pos(), upRepo, pkgSymbolKey(upPkg, o.Name()), KindConst)
			case *types.Var:
				if o.IsField() {
					// Composite literal keyed fields are handled in pass 3 with their owning struct type.
					continue
				}
				record(pkg.Fset, ident.Pos(), upRepo, pkgSymbolKey(upPkg, o.Name()), KindVar)
			}
		}

		// 3. AST inspection for composite literal fields & implicit upstream interface satisfaction.
		for _, file := range pkg.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.CompositeLit:
					named := unwrapNamed(info.TypeOf(x))
					if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
						return true
					}
					upPkg := named.Obj().Pkg().Path()
					upRepo, ok := matchUpstream(upPkg)
					if !ok {
						return true
					}
					for _, elt := range x.Elts {
						kv, ok := elt.(*ast.KeyValueExpr)
						if !ok {
							continue
						}
						keyIdent, ok := kv.Key.(*ast.Ident)
						if !ok || !keyIdent.IsExported() {
							continue
						}
						symKey := memberSymbolKey(upPkg, named.Obj().Name(), keyIdent.Name)
						record(pkg.Fset, keyIdent.Pos(), upRepo, symKey, KindField)
					}
				case *ast.CallExpr:
					// Detect arguments implicitly satisfying an upstream interface parameter (e.g. client.Transport).
					sig, ok := info.TypeOf(x.Fun).(*types.Signature)
					if !ok || sig == nil {
						return true
					}
					params := sig.Params()
					for i, arg := range x.Args {
						if i >= params.Len() {
							break
						}
						pType := params.At(i).Type()
						named := unwrapNamed(pType)
						if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
							continue
						}
						if _, isIface := named.Underlying().(*types.Interface); !isIface {
							continue
						}
						upPkg := named.Obj().Pkg().Path()
						upRepo, ok := matchUpstream(upPkg)
						if !ok {
							continue
						}
						record(pkg.Fset, arg.Pos(), upRepo, pkgSymbolKey(upPkg, named.Obj().Name()), KindType)
					}
				}
				return true
			})
		}
	}

	slices.SortFunc(refs.CallSites, func(a, b CallSite) int {
		if a.File != b.File {
			return strings.Compare(a.File, b.File)
		}
		if a.Line != b.Line {
			return a.Line - b.Line
		}
		if a.Column != b.Column {
			return a.Column - b.Column
		}
		return strings.Compare(a.SymbolKey, b.SymbolKey)
	})
	return refs, nil
}

// ComputeImpact intersects upstream's breaking/modified exported symbols
// (including exact constant value changes) with each transitive downstream
// repo's referenced symbol set. Callers always re-run verification first and
// pass the outcome to EvaluateReverifyOutcome.
func ComputeImpact(dag *DAG, upstreamRepoID string, diff APIDiff, refsByRepo map[string]*RepoReferences) ImpactReport {
	breaking := diff.BreakingKeys()
	dependents := dag.TransitiveDependents(upstreamRepoID)

	report := ImpactReport{
		UpstreamRepo: upstreamRepoID,
		APIDiff:      diff,
		Downstreams:  make([]DownstreamImpact, 0, len(dependents)),
	}
	for _, depID := range dependents {
		di := DownstreamImpact{
			RepoID: depID,
			Risk:   RiskNone,
		}
		r := refsByRepo[depID]
		if r != nil && len(breaking) > 0 {
			used := r.UsedByRepo[upstreamRepoID]
			impactedSet := make(map[string]bool)
			for sym := range breaking {
				if used[sym] {
					impactedSet[sym] = true
				}
			}
			if len(impactedSet) > 0 {
				di.Risk = RiskSymbolOverlap
				for sym := range impactedSet {
					di.ImpactedSymbols = append(di.ImpactedSymbols, sym)
				}
				slices.Sort(di.ImpactedSymbols)
				for _, cs := range r.CallSites {
					if cs.UpstreamRepo == upstreamRepoID && impactedSet[cs.SymbolKey] {
						di.CallSites = append(di.CallSites, cs)
					}
				}
			}
		}
		report.Downstreams = append(report.Downstreams, di)
	}
	return report
}

func unwrapNamed(t types.Type) *types.Named {
	if t == nil {
		return nil
	}
	t = types.Unalias(t)
	if ptr, ok := t.(*types.Pointer); ok {
		t = types.Unalias(ptr.Elem())
	}
	named, _ := t.(*types.Named)
	return named
}
