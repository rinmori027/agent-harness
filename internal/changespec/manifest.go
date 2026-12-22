// Package changespec defines the ChangeSpec manifest format, boundary
// validation, loopback recording proxy, differential replay with noise
// filtering, and self-check primitives for scalable verification.
package changespec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// ClauseKind categorizes an observable-boundary verification clause.
type ClauseKind string

const (
	// KindPreserve checks that behavior on a boundary matches baseline (minus exceptions).
	KindPreserve ClauseKind = "preserve"
	// KindDelta checks new or changed behavior using generated inputs.
	KindDelta ClauseKind = "delta"
	// KindInvariant checks an end-to-end cross-repo property (e.g. tenant propagation).
	KindInvariant ClauseKind = "invariant"
	// KindExample represents a non-resampleable fixed example (holdout-only, tracked by I10).
	KindExample ClauseKind = "example"
)

// Clause declares one verifiable contract item on an observable boundary.
type Clause struct {
	// ChangedTests lists baseline tests whose behavior this approved delta replaces.
	ChangedTests []string   `json:"changed_tests,omitempty"`
	Level        string     `json:"level,omitempty"`
	ID           string     `json:"id"`
	Kind         ClauseKind `json:"kind"`
	Boundary     string     `json:"boundary"`               // service endpoint or exported API; MUST NOT reference internal/
	Summary      string     `json:"summary"`                // business-language description for human review
	Generator    string     `json:"generator,omitempty"`    // generator reference inside the Go spec module
	Check        string     `json:"check"`                  // check function reference inside the Go spec module
	Scope        []string   `json:"scope"`                  // repository IDs covered by this clause
	Samples      int        `json:"samples,omitempty"`      // default sample count per run
	Resampleable *bool      `json:"resampleable,omitempty"` // explicit override; false -> treated as fixed example
	ExampleView  string     `json:"example_view,omitempty"` // optional concrete example rendered for human review
}

const (
	LevelNode      = "node"
	LevelChangeSet = "changeset"
)

// ExecutionLevel defaults multi-repository clauses to the release barrier.
func (c Clause) ExecutionLevel() string {
	if c.Level != "" {
		return c.Level
	}
	if len(c.Scope) > 1 {
		return LevelChangeSet
	}
	return LevelNode
}

// IsFixedExample reports whether c cannot be resampled independently and must
// therefore be treated as a holdout fixed example governed by invariant I10.
func (c Clause) IsFixedExample() bool {
	if c.Kind == KindExample {
		return true
	}
	if c.Resampleable != nil && !*c.Resampleable {
		return true
	}
	if strings.TrimSpace(c.Generator) == "" {
		return true
	}
	return false
}

// Manifest is the JSON schema of changespec.json (declarative part of a ChangeSpec).
type Manifest struct {
	Version      int      `json:"version"`
	ID           string   `json:"id"`
	TaskID       string   `json:"task_id,omitempty"`
	Summary      string   `json:"summary"`
	ModuleDigest string   `json:"module_digest,omitempty"`
	ModuleDir    string   `json:"module_dir,omitempty"` // relative directory of the executable Go spec module (default ".")
	Clauses      []Clause `json:"clauses"`
	Approved     bool     `json:"approved,omitempty"`
	ApprovedBy   string   `json:"approved_by,omitempty"`
	// LoadedDir is populated by LoadManifest (not serialized) to resolve ModuleDir.
	LoadedDir string `json:"-"`
}

// Counterexample captures one concrete failing sample produced by a property clause.
type Counterexample struct {
	Input              any    `json:"input"`
	Expected           string `json:"expected"`
	Actual             string `json:"actual"`
	ObservedDownstream any    `json:"observed_downstream,omitempty"`
}

// ClauseResult records the outcome of running one ChangeSpec clause.
type ClauseResult struct {
	Exchanges       []RecordedHTTPExchange `json:"exchanges,omitempty"`
	ResponsibleRepo string                 `json:"responsible_repo,omitempty"`
	ClauseID        string                 `json:"clause_id"`
	Kind            ClauseKind             `json:"kind"`
	Passed          bool                   `json:"passed"`
	SamplesRun      int                    `json:"samples_run"`
	SamplesPassed   int                    `json:"samples_passed"`
	Seed            int64                  `json:"seed"`
	Counterexample  *Counterexample        `json:"counterexample,omitempty"`
	Detail          string                 `json:"detail,omitempty"`
	NoiseFields     []string               `json:"noise_fields,omitempty"`
	CoveredFuncs    []string               `json:"covered_funcs,omitempty"`
}

// SpecRunResult is the structured JSON emitted by an executable Go spec module.
type SpecRunResult struct {
	SpecID        string         `json:"spec_id"`
	Seed          int64          `json:"seed"`
	Mode          string         `json:"mode"` // "repair" | "judge" | "selfcheck"
	Passed        bool           `json:"passed"`
	Clauses       []ClauseResult `json:"clauses"`
	SamplesRun    int            `json:"samples_run"`
	SamplesPassed int            `json:"samples_passed"`
}

// PassRate returns the aggregate sample pass rate in [0, 1].
func (r SpecRunResult) PassRate() float64 {
	if r.SamplesRun <= 0 {
		return 0
	}
	return float64(r.SamplesPassed) / float64(r.SamplesRun)
}

// LoadManifest reads, parses, and validates a changespec.json file.
func LoadManifest(path string) (Manifest, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return Manifest{}, err
	}
	raw, err := os.ReadFile(abs)
	if err != nil {
		return Manifest{}, fmt.Errorf("read changespec %s: %w", abs, err)
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Manifest{}, fmt.Errorf("parse changespec %s: %w", abs, err)
	}
	m.LoadedDir = filepath.Dir(abs)
	if err := m.Validate(); err != nil {
		return Manifest{}, fmt.Errorf("validate changespec %s: %w", abs, err)
	}
	return m, nil
}

// SaveManifest validates and writes a changespec.json file cleanly.
func SaveManifest(path string, m Manifest) error {
	if m.Version == 0 {
		m.Version = 1
	}
	if err := m.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}

// ResolvedModuleDir returns the absolute path to the executable Go spec module.
func (m Manifest) ResolvedModuleDir() string {
	dir := strings.TrimSpace(m.ModuleDir)
	if dir == "" {
		dir = "."
	}
	if filepath.IsAbs(dir) {
		return dir
	}
	if m.LoadedDir == "" {
		return dir
	}
	return filepath.Clean(filepath.Join(m.LoadedDir, dir))
}

// Validate enforces structural and observable-boundary invariants on m.
func (m Manifest) Validate() error {
	if m.Version <= 0 {
		return errors.New("changespec version must be >= 1")
	}
	if strings.TrimSpace(m.ID) == "" {
		return errors.New("changespec id is required")
	}
	if len(m.Clauses) == 0 {
		return errors.New("changespec must declare at least one clause")
	}
	seen := make(map[string]bool, len(m.Clauses))
	for i, c := range m.Clauses {
		if strings.TrimSpace(c.ID) == "" {
			return fmt.Errorf("clause[%d]: id is required", i)
		}
		if seen[c.ID] {
			return fmt.Errorf("duplicate clause id %q", c.ID)
		}
		seen[c.ID] = true
		if c.ExecutionLevel() != LevelChangeSet && (c.ExecutionLevel() != LevelNode || len(c.Scope) != 1) {
			return fmt.Errorf("invalid execution level or scope for clause %s", c.ID)
		}
		if len(c.ChangedTests) > 0 && c.Kind != KindDelta {
			return fmt.Errorf("only delta clauses can replace baseline tests: %s", c.ID)
		}
		switch c.Kind {
		case KindPreserve, KindDelta, KindInvariant, KindExample:
		default:
			return fmt.Errorf("clause %s: invalid kind %q", c.ID, c.Kind)
		}
		if strings.TrimSpace(c.Boundary) == "" {
			return fmt.Errorf("clause %s: boundary is required", c.ID)
		}
		if violatesObservableBoundary(c.Boundary) {
			return fmt.Errorf("clause %s: boundary %q must reference only observable service/exported API boundaries, not internal implementation", c.ID, c.Boundary)
		}
		if strings.TrimSpace(c.Summary) == "" {
			return fmt.Errorf("clause %s: summary is required", c.ID)
		}
		if strings.TrimSpace(c.Check) == "" {
			return fmt.Errorf("clause %s: check reference is required", c.ID)
		}
		if len(c.Scope) == 0 {
			return fmt.Errorf("clause %s: scope must include at least one repo", c.ID)
		}
	}
	return nil
}

func violatesObservableBoundary(boundary string) bool {
	low := strings.ToLower(boundary)
	return strings.Contains(low, "/internal/") ||
		strings.HasPrefix(low, "internal/") ||
		strings.Contains(low, "internal.")
}

// Digest returns a deterministic SHA-256 fingerprint of the manifest content.
func (m Manifest) Digest() string {
	cp := m
	cp.LoadedDir = ""
	raw, _ := json.Marshal(cp)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ScopedRepos returns the sorted union of all repository IDs referenced across clauses.
func (m Manifest) ScopedRepos() []string {
	set := make(map[string]bool)
	for _, c := range m.Clauses {
		for _, r := range c.Scope {
			if r != "" {
				set[r] = true
			}
		}
	}
	out := make([]string, 0, len(set))
	for r := range set {
		out = append(out, r)
	}
	slices.Sort(out)
	return out
}

// ClausesForRepo returns all clauses whose scope includes repoID.
func (m Manifest) ClausesForRepo(repoID string) []Clause {
	var out []Clause
	for _, c := range m.Clauses {
		if slices.Contains(c.Scope, repoID) {
			out = append(out, c)
		}
	}
	return out
}

// ChangedScopeBetween compares two revisions of a ChangeSpec and returns the
// sorted set of repositories affected by added, removed, or modified clauses.
// Used for graded invalidation when a ChangeSpec upstream node is revised!
func ChangedScopeBetween(oldM, newM Manifest) []string {
	oldByID := make(map[string]Clause, len(oldM.Clauses))
	for _, c := range oldM.Clauses {
		oldByID[c.ID] = c
	}
	newByID := make(map[string]Clause, len(newM.Clauses))
	for _, c := range newM.Clauses {
		newByID[c.ID] = c
	}

	affected := make(map[string]bool)
	mark := func(scope []string) {
		for _, r := range scope {
			affected[r] = true
		}
	}
	if newM.ModuleDigest != oldM.ModuleDigest || newM.ModuleDir != oldM.ModuleDir {
		mark(oldM.ScopedRepos())
		mark(newM.ScopedRepos())
	}
	for id, oc := range oldByID {
		nc, ok := newByID[id]
		if !ok {
			mark(oc.Scope)
			continue
		}
		ob, _ := json.Marshal(oc)
		nb, _ := json.Marshal(nc)
		if string(ob) != string(nb) {
			mark(oc.Scope)
			mark(nc.Scope)
		}
	}
	for id, nc := range newByID {
		if _, ok := oldByID[id]; !ok {
			mark(nc.Scope)
		}
	}
	out := make([]string, 0, len(affected))
	for r := range affected {
		out = append(out, r)
	}
	slices.Sort(out)
	return out
}

// RenderMarkdown formats a ChangeSpec manifest for cheap human review, showing
// each clause in business language with concrete examples and scope.
func (m Manifest) RenderMarkdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# ChangeSpec: `%s`\n\n", m.ID)
	if m.TaskID != "" {
		fmt.Fprintf(&b, "- Task: `%s`\n", m.TaskID)
	}
	fmt.Fprintf(&b, "- Approved: `%v`", m.Approved)
	if m.ApprovedBy != "" {
		fmt.Fprintf(&b, " (by `%s`)", m.ApprovedBy)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "- Digest: `%s`\n", m.Digest()[:16])
	fmt.Fprintf(&b, "- Summary: %s\n\n", m.Summary)

	b.WriteString("## Clauses\n\n")
	b.WriteString("| ID | Kind | Level | Boundary | Scope | Resampleable | Summary |\n")
	b.WriteString("|---|---|---|---|---|---|---|\n")
	for _, c := range m.Clauses {
		resamp := "yes"
		if c.IsFixedExample() {
			resamp = "no (fixed example)"
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | `%s` | %s | %s |\n",
			c.ID, c.Kind, c.ExecutionLevel(), c.Boundary, strings.Join(c.Scope, ", "), resamp, c.Summary)
	}
	b.WriteString("\n## Concrete Examples (Human Review View)\n\n")
	for _, c := range m.Clauses {
		fmt.Fprintf(&b, "### `%s` (`%s` on `%s`)\n", c.ID, c.Kind, c.Boundary)
		fmt.Fprintf(&b, "- **Requirement**: %s\n", c.Summary)
		if len(c.ChangedTests) > 0 {
			fmt.Fprintf(&b, "- Replaced baseline tests: %s\n", strings.Join(c.ChangedTests, ", "))
		}
		if c.ExampleView != "" {
			fmt.Fprintf(&b, "- **Example**: %s\n", c.ExampleView)
		}
		fmt.Fprintf(&b, "- **Generator / Check**: `%s` -> `%s`\n\n", c.Generator, c.Check)
	}
	return b.String()
}
