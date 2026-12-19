package verifier

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/mod/modfile"
)

// PurityViolation describes one patch-purity or protected-path policy breach.
type PurityViolation struct {
	Code   string `json:"code"`
	Path   string `json:"path"`
	Detail string `json:"detail"`
}

// PurityReport summarizes tree digests, changed files, patch purity, and
// protected-path tamper checks between baselineDir and candidateDir.
type PurityReport struct {
	BaselineSHA256      string            `json:"baseline_sha256"`
	CandidateSHA256     string            `json:"candidate_sha256"`
	ChangedFiles        []string          `json:"changed_files,omitempty"`
	PurityViolations    []PurityViolation `json:"purity_violations,omitempty"`
	ProtectedViolations []PurityViolation `json:"protected_violations,omitempty"`
}

// CheckPurityAndProtection inspects candidateDir against baselineDir:
//  1. Computes canonical content SHA-256 digests for both trees (ignoring .git).
//  2. Rejects leftover go.work / go.work.sum files and local filesystem replace
//     directives inside candidateDir/go.mod.
//  3. Rejects any modification, deletion, or addition under protectedPaths.
func CheckPurityAndProtection(baselineDir, candidateDir string, protectedPaths []string) (PurityReport, error) {
	baseFiles, baseSHA, err := hashRepoTree(baselineDir)
	if err != nil {
		return PurityReport{}, fmt.Errorf("hash baseline tree: %w", err)
	}
	candFiles, candSHA, err := hashRepoTree(candidateDir)
	if err != nil {
		return PurityReport{}, fmt.Errorf("hash candidate tree: %w", err)
	}

	report := PurityReport{
		BaselineSHA256:  baseSHA,
		CandidateSHA256: candSHA,
	}

	// Collect changed files (added, deleted, or content modified).
	allPathsMap := make(map[string]bool, len(baseFiles)+len(candFiles))
	for p := range baseFiles {
		allPathsMap[p] = true
	}
	for p := range candFiles {
		allPathsMap[p] = true
	}
	allPaths := make([]string, 0, len(allPathsMap))
	for p := range allPathsMap {
		allPaths = append(allPaths, p)
	}
	slices.Sort(allPaths)

	for _, rel := range allPaths {
		bHash, inBase := baseFiles[rel]
		cHash, inCand := candFiles[rel]
		if !inBase || !inCand || bHash != cHash {
			report.ChangedFiles = append(report.ChangedFiles, rel)
		}
	}

	// 1. Patch purity checks: no go.work / go.work.sum, no local replace in go.mod.
	for _, rel := range allPaths {
		if _, inCand := candFiles[rel]; !inCand {
			continue
		}
		base := path.Base(rel)
		if base == "go.work" || base == "go.work.sum" {
			report.PurityViolations = append(report.PurityViolations, PurityViolation{
				Code:   "forbidden_gowork_file",
				Path:   rel,
				Detail: "candidate repository must not contain temporary go.work or go.work.sum",
			})
		}
	}

	if _, hasGoMod := candFiles["go.mod"]; hasGoMod {
		raw, err := os.ReadFile(filepath.Join(candidateDir, "go.mod"))
		if err != nil {
			return PurityReport{}, fmt.Errorf("read candidate go.mod: %w", err)
		}
		mf, err := modfile.Parse("go.mod", raw, nil)
		if err != nil {
			report.PurityViolations = append(report.PurityViolations, PurityViolation{
				Code:   "invalid_gomod",
				Path:   "go.mod",
				Detail: fmt.Sprintf("candidate go.mod failed to parse: %v", err),
			})
		} else {
			for _, rep := range mf.Replace {
				if rep != nil && rep.New.Version == "" {
					report.PurityViolations = append(report.PurityViolations, PurityViolation{
						Code:   "forbidden_local_replace",
						Path:   "go.mod",
						Detail: fmt.Sprintf("forbidden local filesystem replace directive: %s => %s", rep.Old.Path, rep.New.Path),
					})
				}
			}
		}
	}

	// 2. Protected-path tamper checks (exact match or directory prefix).
	normProtected := make([]string, 0, len(protectedPaths))
	for _, p := range protectedPaths {
		cleaned := path.Clean(filepath.ToSlash(strings.TrimSpace(p)))
		if cleaned != "" && cleaned != "." {
			normProtected = append(normProtected, cleaned)
		}
	}
	for _, rel := range report.ChangedFiles {
		if !matchesProtected(rel, normProtected) {
			continue
		}
		_, inBase := baseFiles[rel]
		_, inCand := candFiles[rel]
		switch {
		case inBase && !inCand:
			report.ProtectedViolations = append(report.ProtectedViolations, PurityViolation{
				Code:   "protected_path_deleted",
				Path:   rel,
				Detail: "protected file was deleted",
			})
		case !inBase && inCand:
			report.ProtectedViolations = append(report.ProtectedViolations, PurityViolation{
				Code:   "protected_path_added",
				Path:   rel,
				Detail: "unexpected file added inside protected path",
			})
		default:
			report.ProtectedViolations = append(report.ProtectedViolations, PurityViolation{
				Code:   "protected_path_modified",
				Path:   rel,
				Detail: "protected file content was modified",
			})
		}
	}

	return report, nil
}

func matchesProtected(rel string, protected []string) bool {
	for _, p := range protected {
		if rel == p || strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

func hashRepoTree(root string) (map[string]string, string, error) {
	resolved, err := resolveRealDir(root)
	if err != nil {
		return nil, "", err
	}
	files := make(map[string]string)
	err = filepath.WalkDir(resolved, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("non-regular file in repository tree: %s", relSlash)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(raw)
		files[relSlash] = hex.EncodeToString(sum[:])
		return nil
	})
	if err != nil {
		return nil, "", err
	}

	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	h := sha256.New()
	for _, k := range keys {
		_, _ = fmt.Fprintf(h, "%s\t%s\n", k, files[k])
	}
	return files, hex.EncodeToString(h.Sum(nil)), nil
}
