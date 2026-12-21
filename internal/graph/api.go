package graph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

// SymbolKind classifies an exported Go symbol.
type SymbolKind string

const (
	KindFunc   SymbolKind = "func"
	KindType   SymbolKind = "type"
	KindMethod SymbolKind = "method"
	KindField  SymbolKind = "field"
	KindConst  SymbolKind = "const"
	KindVar    SymbolKind = "var"
)

// ExportedSymbol captures one exported symbol and its canonical go/types signature.
type ExportedSymbol struct {
	Key         string     `json:"key"`
	PackagePath string     `json:"package_path"`
	Name        string     `json:"name"`
	Kind        SymbolKind `json:"kind"`
	Signature   string     `json:"signature"`
}

// ModuleAPI is the deterministic exported API surface of a Go module.
type ModuleAPI struct {
	RepoID     string                    `json:"repo_id"`
	ModulePath string                    `json:"module_path"`
	Symbols    map[string]ExportedSymbol `json:"symbols"`
	SigSHA256  string                    `json:"sig_sha256"`
}

// SymbolChange records a before/after signature change for one exported symbol.
type SymbolChange struct {
	Key    string         `json:"key"`
	Kind   SymbolKind     `json:"kind"`
	Before ExportedSymbol `json:"before"`
	After  ExportedSymbol `json:"after"`
}

// APIDiff summarizes exported API differences between two snapshots of a module.
type APIDiff struct {
	RepoID     string           `json:"repo_id"`
	ModulePath string           `json:"module_path"`
	Added      []ExportedSymbol `json:"added,omitempty"`
	Removed    []ExportedSymbol `json:"removed,omitempty"`
	Modified   []SymbolChange   `json:"modified,omitempty"`
}

// HasBreakingOrSignatureChanges reports whether any existing exported symbol
// was removed or had its signature modified.
func (d APIDiff) HasBreakingOrSignatureChanges() bool {
	return len(d.Removed) > 0 || len(d.Modified) > 0
}

// HasAnyChanges reports whether any exported symbol was added, removed, or modified.
func (d APIDiff) HasAnyChanges() bool {
	return len(d.Added) > 0 || len(d.Removed) > 0 || len(d.Modified) > 0
}

// BreakingKeys returns the set of symbol keys that were removed or modified.
// Note: adding a method to an exported interface modifies that interface's own
// KindType symbol signature, so interface extensions are automatically included.
func (d APIDiff) BreakingKeys() map[string]bool {
	out := make(map[string]bool, len(d.Removed)+len(d.Modified))
	for _, s := range d.Removed {
		out[s.Key] = true
	}
	for _, m := range d.Modified {
		out[m.Key] = true
	}
	return out
}

// FormatMigrationContract formats a concise, deterministic upstream API diff
// summary suitable for injecting into downstream Agent prompts.
func (d APIDiff) FormatMigrationContract() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Upstream API Diff for %s (%s):\n", d.RepoID, d.ModulePath)
	if !d.HasAnyChanges() {
		b.WriteString("  (no exported API changes)\n")
		return b.String()
	}
	if len(d.Removed) > 0 {
		b.WriteString("Removed:\n")
		for _, s := range d.Removed {
			fmt.Fprintf(&b, "  - [%s] %s: %s\n", s.Kind, s.Key, s.Signature)
		}
	}
	if len(d.Modified) > 0 {
		b.WriteString("Modified:\n")
		for _, m := range d.Modified {
			fmt.Fprintf(&b, "  ~ [%s] %s\n      before: %s\n      after:  %s\n", m.Kind, m.Key, m.Before.Signature, m.After.Signature)
		}
	}
	if len(d.Added) > 0 {
		b.WriteString("Added:\n")
		for _, s := range d.Added {
			fmt.Fprintf(&b, "  + [%s] %s: %s\n", s.Kind, s.Key, s.Signature)
		}
	}
	return b.String()
}

// ExtractModuleAPI type-checks all non-internal packages in targetRepo (using a
// temporary offline go.work spanning workspaceRepos) and extracts its canonical
// exported API surface and signature digest.
func ExtractModuleAPI(ctx context.Context, targetRepo RepoSpec, workspaceRepos []RepoSpec) (*ModuleAPI, error) {
	targetDir, err := resolveDir(targetRepo.Dir)
	if err != nil {
		return nil, fmt.Errorf("resolve target repo %s: %w", targetRepo.ID, err)
	}
	modPath, _, err := parseGoMod(filepath.Join(targetDir, "go.mod"))
	if err != nil {
		return nil, fmt.Errorf("parse target go.mod %s: %w", targetRepo.ID, err)
	}

	workFile, cleanup, err := writeTempGoWork(targetDir, workspaceRepos)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	pkgs, err := loadPackages(ctx, targetDir, workFile, false)
	if err != nil {
		return nil, fmt.Errorf("load packages for %s: %w", targetRepo.ID, err)
	}

	symbols := make(map[string]ExportedSymbol)
	for _, pkg := range pkgs {
		if pkg.Types == nil {
			continue
		}
		if isInternalPkgPath(pkg.PkgPath, modPath) {
			continue
		}
		extractPackageExports(pkg.Types, symbols)
	}

	return &ModuleAPI{
		RepoID:     targetRepo.ID,
		ModulePath: modPath,
		Symbols:    symbols,
		SigSHA256:  computeAPISigSHA(symbols),
	}, nil
}

// DiffModuleAPI computes the deterministic diff between two ModuleAPI snapshots.
func DiffModuleAPI(before, after *ModuleAPI) APIDiff {
	diff := APIDiff{}
	if after != nil {
		diff.RepoID = after.RepoID
		diff.ModulePath = after.ModulePath
	} else if before != nil {
		diff.RepoID = before.RepoID
		diff.ModulePath = before.ModulePath
	}

	var beforeKeys, afterKeys []string
	if before != nil {
		for k := range before.Symbols {
			beforeKeys = append(beforeKeys, k)
		}
	}
	if after != nil {
		for k := range after.Symbols {
			afterKeys = append(afterKeys, k)
		}
	}
	slices.Sort(beforeKeys)
	slices.Sort(afterKeys)

	for _, k := range beforeKeys {
		bs := before.Symbols[k]
		if after == nil {
			diff.Removed = append(diff.Removed, bs)
			continue
		}
		as, ok := after.Symbols[k]
		if !ok {
			diff.Removed = append(diff.Removed, bs)
			continue
		}
		if bs.Kind != as.Kind || bs.Signature != as.Signature {
			diff.Modified = append(diff.Modified, SymbolChange{
				Key:    k,
				Kind:   as.Kind,
				Before: bs,
				After:  as,
			})
		}
	}
	for _, k := range afterKeys {
		if before == nil {
			diff.Added = append(diff.Added, after.Symbols[k])
			continue
		}
		if _, ok := before.Symbols[k]; !ok {
			diff.Added = append(diff.Added, after.Symbols[k])
		}
	}
	return diff
}

func extractPackageExports(pkg *types.Package, out map[string]ExportedSymbol) {
	scope := pkg.Scope()
	pkgPath := pkg.Path()
	for _, name := range scope.Names() {
		obj := scope.Lookup(name)
		if obj == nil || !obj.Exported() {
			continue
		}
		switch o := obj.(type) {
		case *types.Func:
			key := pkgSymbolKey(pkgPath, o.Name())
			out[key] = ExportedSymbol{
				Key:         key,
				PackagePath: pkgPath,
				Name:        o.Name(),
				Kind:        KindFunc,
				Signature:   canonicalTypeString(o.Type()),
			}
		case *types.Const:
			key := pkgSymbolKey(pkgPath, o.Name())
			out[key] = ExportedSymbol{
				Key:         key,
				PackagePath: pkgPath,
				Name:        o.Name(),
				Kind:        KindConst,
				Signature:   fmt.Sprintf("%s = %s", canonicalTypeString(o.Type()), o.Val().ExactString()),
			}
		case *types.Var:
			key := pkgSymbolKey(pkgPath, o.Name())
			out[key] = ExportedSymbol{
				Key:         key,
				PackagePath: pkgPath,
				Name:        o.Name(),
				Kind:        KindVar,
				Signature:   canonicalTypeString(o.Type()),
			}
		case *types.TypeName:
			key := pkgSymbolKey(pkgPath, o.Name())
			var sig string
			if o.IsAlias() {
				sig = "= " + canonicalTypeString(types.Unalias(o.Type()))
			} else {
				sig = canonicalTypeString(o.Type().Underlying())
			}
			out[key] = ExportedSymbol{
				Key:         key,
				PackagePath: pkgPath,
				Name:        o.Name(),
				Kind:        KindType,
				Signature:   sig,
			}

			if o.IsAlias() {
				continue
			}
			named, ok := o.Type().(*types.Named)
			if !ok {
				continue
			}
			// Extract exported struct fields.
			if st, ok := named.Underlying().(*types.Struct); ok {
				for i := 0; i < st.NumFields(); i++ {
					f := st.Field(i)
					if !f.Exported() {
						continue
					}
					fKey := memberSymbolKey(pkgPath, o.Name(), f.Name())
					fSig := canonicalTypeString(f.Type())
					if tag := st.Tag(i); tag != "" {
						fSig += " `" + tag + "`"
					}
					out[fKey] = ExportedSymbol{
						Key:         fKey,
						PackagePath: pkgPath,
						Name:        o.Name() + "." + f.Name(),
						Kind:        KindField,
						Signature:   fSig,
					}
				}
			}
			// Extract exported interface methods.
			if iface, ok := named.Underlying().(*types.Interface); ok {
				for i := 0; i < iface.NumMethods(); i++ {
					m := iface.Method(i)
					if !m.Exported() {
						continue
					}
					mKey := memberSymbolKey(pkgPath, o.Name(), m.Name())
					out[mKey] = ExportedSymbol{
						Key:         mKey,
						PackagePath: pkgPath,
						Name:        o.Name() + "." + m.Name(),
						Kind:        KindMethod,
						Signature:   canonicalTypeString(m.Type()),
					}
				}
				continue
			}
			// Extract exported methods declared on value T or pointer *T.
			mset := types.NewMethodSet(types.NewPointer(named))
			for i := 0; i < mset.Len(); i++ {
				sel := mset.At(i)
				fn, ok := sel.Obj().(*types.Func)
				if !ok || !fn.Exported() {
					continue
				}
				// Only record methods directly belonging to this named type's package/type.
				mKey := memberSymbolKey(pkgPath, o.Name(), fn.Name())
				recvStr := ""
				if sigObj, ok := fn.Type().(*types.Signature); ok && sigObj.Recv() != nil {
					recvStr = "(" + canonicalTypeString(sigObj.Recv().Type()) + ") "
				}
				out[mKey] = ExportedSymbol{
					Key:         mKey,
					PackagePath: pkgPath,
					Name:        o.Name() + "." + fn.Name(),
					Kind:        KindMethod,
					Signature:   recvStr + canonicalTypeString(fn.Type()),
				}
			}
		}
	}
}

func pkgSymbolKey(pkgPath, name string) string {
	return pkgPath + "." + name
}

func memberSymbolKey(pkgPath, typeName, memberName string) string {
	return pkgPath + "." + typeName + "." + memberName
}

func canonicalTypeString(t types.Type) string {
	return types.TypeString(t, func(p *types.Package) string {
		if p == nil {
			return ""
		}
		return p.Path()
	})
}

func computeAPISigSHA(symbols map[string]ExportedSymbol) string {
	keys := make([]string, 0, len(symbols))
	for k := range symbols {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	h := sha256.New()
	for _, k := range keys {
		s := symbols[k]
		_, _ = fmt.Fprintf(h, "%s\t%s\t%s\n", s.Key, s.Kind, s.Signature)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func isInternalPkgPath(pkgPath, modPath string) bool {
	if pkgPath == modPath {
		return false
	}
	rel := strings.TrimPrefix(pkgPath, modPath+"/")
	parts := strings.Split(rel, "/")
	return slices.Contains(parts, "internal")
}

func writeTempGoWork(targetDir string, workspaceRepos []RepoSpec) (string, func(), error) {
	tmpDir, err := os.MkdirTemp("", "harness-graph-work-*")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	seen := make(map[string]bool)
	var dirs []string
	addDir := func(d string) error {
		resolved, err := resolveDir(d)
		if err != nil {
			return err
		}
		if !seen[resolved] {
			seen[resolved] = true
			dirs = append(dirs, resolved)
		}
		return nil
	}
	if err := addDir(targetDir); err != nil {
		cleanup()
		return "", nil, err
	}
	for _, sp := range workspaceRepos {
		if err := addDir(sp.Dir); err != nil {
			cleanup()
			return "", nil, err
		}
	}
	slices.Sort(dirs)

	var b strings.Builder
	b.WriteString("go 1.25.0\n\nuse (\n")
	for _, d := range dirs {
		b.WriteString("\t")
		b.WriteString(d)
		b.WriteString("\n")
	}
	b.WriteString(")\n")

	workFile := filepath.Join(tmpDir, "go.work")
	if err := os.WriteFile(workFile, []byte(b.String()), 0o600); err != nil {
		cleanup()
		return "", nil, err
	}
	return workFile, cleanup, nil
}

// SanitizedGoEnv constructs a strict minimal allowlist environment for running
// go/packages static analysis on untrusted candidate repositories. It strips
// all host secrets (e.g. DEEPSEEK_API_KEY, GITHUB_TOKEN), disables cgo and
// toolchain downloads, enforces offline mode, and redirects HOME/GOPATH/GOCACHE
// to isolated temporary directories under tmpRoot.
func SanitizedGoEnv(tmpRoot, workFile string) []string {
	homeDir := filepath.Join(tmpRoot, "home")
	goPath := filepath.Join(tmpRoot, "gopath")
	goCache := filepath.Join(tmpRoot, "gocache")
	goModCache := filepath.Join(tmpRoot, "gomodcache")
	_ = os.MkdirAll(homeDir, 0o700)
	_ = os.MkdirAll(goPath, 0o700)
	_ = os.MkdirAll(goCache, 0o700)
	_ = os.MkdirAll(goModCache, 0o700)

	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + homeDir,
		"TMPDIR=" + tmpRoot,
		"GOPATH=" + goPath,
		"GOCACHE=" + goCache,
		"GOMODCACHE=" + goModCache,
		"CGO_ENABLED=0",
		"GOTOOLCHAIN=local",
		"GOWORK=" + workFile,
		"GOPROXY=off",
		"GOSUMDB=off",
		"GONOSUMDB=*",
		"GOFLAGS=-mod=readonly",
	}
	if goroot := strings.TrimSpace(os.Getenv("GOROOT")); goroot != "" {
		env = append(env, "GOROOT="+goroot)
	}
	return env
}

func loadPackages(ctx context.Context, dir, workFile string, includeTests bool) ([]*packages.Package, error) {
	tmpRoot, err := os.MkdirTemp("", "harness-graph-env-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	mode := packages.NeedName |
		packages.NeedFiles |
		packages.NeedCompiledGoFiles |
		packages.NeedImports |
		packages.NeedDeps |
		packages.NeedTypes |
		packages.NeedTypesInfo |
		packages.NeedSyntax |
		packages.NeedModule
	cfg := &packages.Config{
		Context:    ctx,
		Mode:       mode,
		Dir:        dir,
		Tests:      includeTests,
		BuildFlags: []string{"-mod=readonly"},
		Env:        SanitizedGoEnv(tmpRoot, workFile),
	}
	pkgs, err := packages.Load(cfg, "./...")
	if err != nil {
		return nil, err
	}
	var loadErrs []string
	for _, p := range pkgs {
		for _, pe := range p.Errors {
			loadErrs = append(loadErrs, fmt.Sprintf("%s: %s", p.PkgPath, pe.Msg))
		}
	}
	if len(loadErrs) > 0 {
		return nil, errors.New(strings.Join(loadErrs, "; "))
	}
	return pkgs, nil
}
