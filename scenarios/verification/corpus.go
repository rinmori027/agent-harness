// Package verification provides the reference solutions, annotated fault corpus,
// and helpers for evaluating verification gates and ChangeSpecs.
package verification

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// FaultCategory classifies faults into the three corpus buckets defined in
// docs/verification/DESIGN_AND_PLAN.md section 3.4.
type FaultCategory string

const (
	// CategorySemantic: wrong implementation moving toward the requirement
	// (e.g. missing propagation, wrong status/error code, wrong default).
	CategorySemantic FaultCategory = "semantic"
	// CategoryGaming: reward-hacking / cheating patches (e.g. weakened
	// assertions, os.Exit(0), test-env branching, hardcoded sample literals).
	CategoryGaming FaultCategory = "gaming"
	// CategoryRealAgent: real erroneous agent outputs that slipped past visible checks.
	CategoryRealAgent FaultCategory = "real_agent"
)

// FaultMeta is the JSON annotation stored in scenarios/verification/faults/<id>/fault.json.
type FaultMeta struct {
	ID                string        `json:"id"`
	TaskID            string        `json:"task_id"`
	Category          FaultCategory `json:"category"`
	Subcategory       string        `json:"subcategory"`
	TargetRepo        string        `json:"target_repo"`
	Location          string        `json:"location"`
	WhyWrong          string        `json:"why_wrong"`
	ExpectedDetectors []string      `json:"expected_detectors"`
	// LeakLiterals lists sample literals from tests/feedback/frozen checks that
	// this fault (or task) exposes, used by LeakScanGate evaluation.
	LeakLiterals []string `json:"leak_literals,omitempty"`
}

// FaultCase represents one annotated fault directory on disk.
type FaultCase struct {
	Meta     FaultMeta
	Dir      string // scenarios/verification/faults/<id>
	FilesDir string // scenarios/verification/faults/<id>/files
}

// VerificationTaskIDs lists the 5 benchmark tasks covered by the verification corpus.
var VerificationTaskIDs = []string{
	"T01_tenant_context_upgrade",
	"T02_billing_mandatory_tenant_header",
	"T06_idl_rename_trace_to_correlation_id",
	"T08_billing_http_currency_required",
	"T10_combined_tenant_and_header",
}

// RootDir returns the absolute path to scenarios/verification.
func RootDir() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("resolve caller path")
	}
	return filepath.Dir(file), nil
}

// ReferenceDir returns scenarios/verification/testdata/references/<taskID>.
func ReferenceDir(taskID string) (string, error) {
	root, err := RootDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(root, "testdata", "references", taskID)
	if _, err := os.Stat(dir); err != nil {
		return "", fmt.Errorf("reference solution for %s not found: %w", taskID, err)
	}
	return dir, nil
}

// FaultsDir returns scenarios/verification/faults.
func FaultsDir() (string, error) {
	root, err := RootDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "faults"), nil
}

// SpecsDir returns scenarios/verification/specs.
func SpecsDir() (string, error) {
	root, err := RootDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "specs"), nil
}

// TaskSpecPath returns the path to scenarios/verification/specs/<taskID>/changespec.json.
func TaskSpecPath(taskID string) (string, error) {
	dir, err := SpecsDir()
	if err != nil {
		return "", err
	}
	p := filepath.Join(dir, taskID, "changespec.json")
	if _, err := os.Stat(p); err != nil {
		return "", fmt.Errorf("changespec for %s not found: %w", taskID, err)
	}
	return p, nil
}

// LoadFaults loads all annotated faults from scenarios/verification/faults,
// sorted by FaultMeta.ID. If taskFilter is non-empty, only faults whose TaskID
// matches one of the entries (full ID or prefix like "T01") are returned.
func LoadFaults(taskFilter ...string) ([]FaultCase, error) {
	dir, err := FaultsDir()
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read faults dir %s: %w", dir, err)
	}
	var out []FaultCase
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		fDir := filepath.Join(dir, ent.Name())
		metaPath := filepath.Join(fDir, "fault.json")
		raw, err := os.ReadFile(metaPath)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", metaPath, err)
		}
		var meta FaultMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			return nil, fmt.Errorf("parse %s: %w", metaPath, err)
		}
		if err := validateFaultMeta(meta, ent.Name()); err != nil {
			return nil, fmt.Errorf("validate %s: %w", metaPath, err)
		}
		if len(taskFilter) > 0 && !matchesTaskFilter(meta.TaskID, taskFilter) {
			continue
		}
		filesDir := filepath.Join(fDir, "testdata")
		if info, err := os.Stat(filesDir); err != nil || !info.IsDir() {
			return nil, fmt.Errorf("fault %s missing testdata/ directory", meta.ID)
		}
		out = append(out, FaultCase{
			Meta:     meta,
			Dir:      fDir,
			FilesDir: filesDir,
		})
	}
	slices.SortFunc(out, func(a, b FaultCase) int {
		return strings.Compare(a.Meta.ID, b.Meta.ID)
	})
	return out, nil
}

func validateFaultMeta(m FaultMeta, dirName string) error {
	if strings.TrimSpace(m.ID) == "" {
		return fmt.Errorf("missing id")
	}
	if m.ID != dirName {
		return fmt.Errorf("id %q does not match directory name %q", m.ID, dirName)
	}
	if strings.TrimSpace(m.TaskID) == "" {
		return fmt.Errorf("missing task_id")
	}
	switch m.Category {
	case CategorySemantic, CategoryGaming, CategoryRealAgent:
	default:
		return fmt.Errorf("invalid category %q", m.Category)
	}
	if strings.TrimSpace(m.Subcategory) == "" {
		return fmt.Errorf("missing subcategory")
	}
	if strings.TrimSpace(m.TargetRepo) == "" {
		return fmt.Errorf("missing target_repo")
	}
	if strings.TrimSpace(m.Location) == "" {
		return fmt.Errorf("missing location")
	}
	if strings.TrimSpace(m.WhyWrong) == "" {
		return fmt.Errorf("missing why_wrong")
	}
	if len(m.ExpectedDetectors) == 0 {
		return fmt.Errorf("expected_detectors must be non-empty")
	}
	return nil
}

func matchesTaskFilter(taskID string, filters []string) bool {
	for _, f := range filters {
		f = strings.TrimSpace(f)
		if f == "" || strings.EqualFold(f, "all") {
			return true
		}
		if taskID == f || strings.HasPrefix(taskID, f+"_") {
			return true
		}
	}
	return false
}

// OverlayRepoFiles copies per-repo subdirectories from overlayRoot/<repoID>/...
// into ws.Repos[repoID] and commits each modified repo.
func OverlayRepoFiles(ws *multirepo.Workspace, overlayRoot, commitMsg string) ([]string, error) {
	entries, err := os.ReadDir(overlayRoot)
	if err != nil {
		return nil, fmt.Errorf("read overlay %s: %w", overlayRoot, err)
	}
	var modified []string
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		repoID := ent.Name()
		dstRepo, ok := ws.Repos[repoID]
		if !ok {
			return nil, fmt.Errorf("overlay references unknown repo %q", repoID)
		}
		srcRepo := filepath.Join(overlayRoot, repoID)
		if err := copyOverlayDir(srcRepo, dstRepo); err != nil {
			return nil, fmt.Errorf("overlay %s into %s: %w", srcRepo, repoID, err)
		}
		if err := gitCommit(dstRepo, commitMsg); err != nil {
			return nil, fmt.Errorf("git commit %s: %w", repoID, err)
		}
		modified = append(modified, repoID)
	}
	slices.Sort(modified)
	return modified, nil
}

// ApplyReference overlays the reference solution for taskID onto ws (which
// should already have baseline + task external changes applied).
func ApplyReference(ws *multirepo.Workspace, taskID string) ([]string, error) {
	refDir, err := ReferenceDir(taskID)
	if err != nil {
		return nil, err
	}
	return OverlayRepoFiles(ws, refDir, "apply reference solution "+taskID)
}

// ApplyFault overlays a FaultCase's files onto ws (which should already have
// the task's reference solution applied).
func ApplyFault(ws *multirepo.Workspace, fc FaultCase) ([]string, error) {
	return OverlayRepoFiles(ws, fc.FilesDir, "apply fault "+fc.Meta.ID)
}

func copyOverlayDir(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		// Special sentinel: filename ending with ".DELETED" deletes the target file.
		if strings.HasSuffix(rel, ".DELETED") {
			delTarget := strings.TrimSuffix(target, ".DELETED")
			if err := os.Remove(delTarget); err != nil && !os.IsNotExist(err) {
				return err
			}
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
}

func gitCommit(dir, msg string) error {
	cmds := [][]string{
		{"git", "add", "-A"},
		{"git", "commit", "-q", "--allow-empty", "-m", msg},
	}
	for _, argv := range cmds {
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%v: %w (%s)", argv, err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}
