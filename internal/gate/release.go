package gate

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
	"golang.org/x/mod/sumdb/dirhash"
	modzip "golang.org/x/mod/zip"
)

// ParseGoModRequires reads repoDir/go.mod and returns the module's own path
// plus a map of required modulePath -> version.
func ParseGoModRequires(repoDir string) (modulePath string, requires map[string]string, err error) {
	raw, err := os.ReadFile(filepath.Join(repoDir, "go.mod"))
	if err != nil {
		return "", nil, err
	}
	mf, err := modfile.Parse("go.mod", raw, nil)
	if err != nil || mf.Module == nil {
		return "", nil, fmt.Errorf("parse go.mod in %s: %v", repoDir, err)
	}
	requires = make(map[string]string, len(mf.Require))
	for _, r := range mf.Require {
		if r != nil && r.Mod.Path != "" && r.Mod.Version != "" {
			requires[r.Mod.Path] = r.Mod.Version
		}
	}
	return mf.Module.Mod.Path, requires, nil
}

// ValidateModuleVersionBump verifies that newVer is a valid SemVer, obeys
// Go's major-version path suffix rule (v2+ requires /vN suffix), never
// downgrades from currentVer, and strictly increments (> currentVer) whenever
// modified is true.
func ValidateModuleVersionBump(modulePath, currentVer, newVer string, modified bool) error {
	if !semver.IsValid(newVer) {
		return fmt.Errorf("invalid semantic version %q for %s", newVer, modulePath)
	}
	if err := module.Check(modulePath, newVer); err != nil {
		return fmt.Errorf("module/version compatibility check for %s@%s: %w", modulePath, newVer, err)
	}
	if currentVer != "" && semver.IsValid(currentVer) {
		cmp := semver.Compare(newVer, currentVer)
		if cmp < 0 {
			return fmt.Errorf("version downgrade forbidden for %s: %s -> %s", modulePath, currentVer, newVer)
		}
		if modified && cmp == 0 {
			return fmt.Errorf("modified module %s must strictly bump version above %s (got %s)", modulePath, currentVer, newVer)
		}
	}
	return nil
}

// StripSyntheticGoSumEntries removes go.sum entries for locally synthesized
// predictive modules so delivered PR branches never commit fabricated local
// zip hashes that will diverge once real upstream tags are cut.
func StripSyntheticGoSumEntries(repoDir string, syntheticModules []PublishedModule) error {
	sumPath := filepath.Join(repoDir, "go.sum")
	raw, err := os.ReadFile(sumPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	strip := make(map[string]bool, len(syntheticModules)*2)
	for _, m := range syntheticModules {
		strip[m.Path+" "+m.Version] = true
		strip[m.Path+" "+m.Version+"/go.mod"] = true
	}
	var kept []string
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) >= 2 && strip[fields[0]+" "+fields[1]] {
			continue
		}
		kept = append(kept, line)
	}
	if len(kept) == 0 {
		_ = os.Remove(sumPath)
		return nil
	}
	return os.WriteFile(sumPath, []byte(strings.Join(kept, "\n")+"\n"), 0o644)
}

// PublishedModule describes a module published into a local GOMODCACHE together
// with the exact h1: checksums needed for go.sum under -mod=readonly and GOWORK=off.
type PublishedModule struct {
	Path      string
	Version   string
	ZipHash   string
	GoModHash string
}

// PublishModuleToCache packages repoDir at the given semantic version (e.g.
// "v0.2.0") into a local GOMODCACHE directory (including .ziphash and unpacked
// sources) so downstream repositories can verify with GOWORK=off, GOPROXY=off,
// and -mod=readonly.
func PublishModuleToCache(goModCacheDir, repoDir, version string) (PublishedModule, error) {
	resolvedRepo, err := resolveRealDir(repoDir)
	if err != nil {
		return PublishedModule{}, fmt.Errorf("resolve repo dir: %w", err)
	}
	rawGoMod, err := os.ReadFile(filepath.Join(resolvedRepo, "go.mod"))
	if err != nil {
		return PublishedModule{}, fmt.Errorf("read go.mod: %w", err)
	}
	mf, err := modfile.Parse("go.mod", rawGoMod, nil)
	if err != nil || mf.Module == nil {
		return PublishedModule{}, fmt.Errorf("parse go.mod: %v", err)
	}
	modPath := mf.Module.Mod.Path
	mv := module.Version{Path: modPath, Version: version}
	if err := module.Check(mv.Path, mv.Version); err != nil {
		return PublishedModule{}, fmt.Errorf("invalid module version %v: %w", mv, err)
	}

	escPath, err := module.EscapePath(modPath)
	if err != nil {
		return PublishedModule{}, err
	}
	escVer, err := module.EscapeVersion(version)
	if err != nil {
		return PublishedModule{}, err
	}

	dlDir := filepath.Join(goModCacheDir, "cache", "download", filepath.FromSlash(escPath), "@v")
	if err := os.MkdirAll(dlDir, 0o755); err != nil {
		return PublishedModule{}, err
	}
	zipPath := filepath.Join(dlDir, escVer+".zip")
	zipFile, err := os.Create(zipPath)
	if err != nil {
		return PublishedModule{}, err
	}
	if err := modzip.CreateFromDir(zipFile, mv, resolvedRepo); err != nil {
		_ = zipFile.Close()
		return PublishedModule{}, fmt.Errorf("create module zip: %w", err)
	}
	if err := zipFile.Close(); err != nil {
		return PublishedModule{}, err
	}

	zipHash, err := dirhash.HashZip(zipPath, dirhash.Hash1)
	if err != nil {
		return PublishedModule{}, fmt.Errorf("hash module zip: %w", err)
	}
	goModHash, err := dirhash.Hash1([]string{"go.mod"}, func(string) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(string(rawGoMod))), nil
	})
	if err != nil {
		return PublishedModule{}, fmt.Errorf("hash go.mod: %w", err)
	}

	infoJSON := fmt.Sprintf(`{"Version":%q,"Time":"2026-01-01T00:00:00Z"}`, version)
	if err := os.WriteFile(filepath.Join(dlDir, escVer+".info"), []byte(infoJSON), 0o644); err != nil {
		return PublishedModule{}, err
	}
	if err := os.WriteFile(filepath.Join(dlDir, escVer+".mod"), rawGoMod, 0o644); err != nil {
		return PublishedModule{}, err
	}
	if err := os.WriteFile(filepath.Join(dlDir, escVer+".ziphash"), []byte(zipHash+"\n"), 0o644); err != nil {
		return PublishedModule{}, err
	}

	unpackedDir := filepath.Join(goModCacheDir, filepath.FromSlash(escPath)+"@"+escVer)
	if err := os.RemoveAll(unpackedDir); err != nil {
		return PublishedModule{}, err
	}
	if err := os.MkdirAll(filepath.Dir(unpackedDir), 0o755); err != nil {
		return PublishedModule{}, err
	}
	if err := modzip.Unzip(unpackedDir, mv, zipPath); err != nil {
		return PublishedModule{}, fmt.Errorf("unzip into gomodcache: %w", err)
	}
	return PublishedModule{
		Path:      modPath,
		Version:   version,
		ZipHash:   zipHash,
		GoModHash: goModHash,
	}, nil
}

// BumpGoModRequires updates required module versions in repoDir/go.mod and
// writes matching h1: checksums into repoDir/go.sum (no replace directives).
func BumpGoModRequires(repoDir string, modules []PublishedModule) error {
	goModPath := filepath.Join(repoDir, "go.mod")
	raw, err := os.ReadFile(goModPath)
	if err != nil {
		return err
	}
	mf, err := modfile.Parse("go.mod", raw, nil)
	if err != nil {
		return err
	}
	for _, m := range modules {
		if err := mf.AddRequire(m.Path, m.Version); err != nil {
			return fmt.Errorf("bump require %s@%s: %w", m.Path, m.Version, err)
		}
	}
	mf.Cleanup()
	formatted, err := mf.Format()
	if err != nil {
		return err
	}
	if err := os.WriteFile(goModPath, formatted, 0o644); err != nil {
		return err
	}

	sumPath := filepath.Join(repoDir, "go.sum")
	entries := make(map[string]string)
	if existing, err := os.ReadFile(sumPath); err == nil {
		for _, line := range strings.Split(string(existing), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 3 {
				entries[fields[0]+" "+fields[1]] = fields[2]
			}
		}
	}
	for _, m := range modules {
		if m.ZipHash != "" {
			entries[m.Path+" "+m.Version] = m.ZipHash
		}
		if m.GoModHash != "" {
			entries[m.Path+" "+m.Version+"/go.mod"] = m.GoModHash
		}
	}
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s %s\n", k, entries[k])
	}
	return os.WriteFile(sumPath, []byte(b.String()), 0o644)
}

func copyTree(src, dst string) error {
	resolved, err := resolveRealDir(src)
	if err != nil {
		return err
	}
	return filepath.WalkDir(resolved, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dst, 0o755)
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("non-regular file in tree: %s", rel)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		mode := info.Mode().Perm()
		if mode == 0 {
			mode = 0o644
		}
		return os.WriteFile(target, data, mode)
	})
}

func sanitizeRelPath(rel string) (string, error) {
	cleaned := filepath.Clean(filepath.FromSlash(strings.TrimSpace(rel)))
	if cleaned == "" || cleaned == "." || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("invalid relative path %q", rel)
	}
	return cleaned, nil
}
