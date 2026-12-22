// Package runtime implements the single-writer, event-sourced Multi-Repo Go
// ChangeSet Coordinator, Continuation-based NodeRunner, and ChangeSet spec loader.
package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/workflow"
)

// RepoSource locates one repository participating in a ChangeSet.
// Either Dir (local directory) or GitURL (cloned at Ref) must be provided.
type RepoSource struct {
	ID                 string            `json:"id"`
	Kind               workflow.NodeKind `json:"kind,omitempty"` // "external" | "agent_managed" (default)
	Dir                string            `json:"dir,omitempty"`
	GitURL             string            `json:"git_url,omitempty"`
	Ref                string            `json:"ref,omitempty"`
	TargetDir          string            `json:"target_dir,omitempty"`     // optional new revision dir for external nodes
	TargetRef          string            `json:"target_ref,omitempty"`     // optional new revision git ref for external nodes
	TargetVersion      string            `json:"target_version,omitempty"` // per-module predictive/target SemVer (e.g. "v0.2.0")
	PublishedTag       string            `json:"published_tag,omitempty"`  // real upstream tag once published externally
	MigrationGuide     string            `json:"migration_guide,omitempty"`
	MigrationGuideFile string            `json:"migration_guide_file,omitempty"`
	ProtectedPaths     []string          `json:"protected_paths,omitempty"`
	FrozenTests        map[string]string `json:"frozen_tests,omitempty"` // destRelPath -> host file path
}

// ForgeSpec configures the external Forge adapter used by CLI commands.
// Supports "github" (real GitHub REST + GraphQL Forge) and "local_bare" (local bare git remotes).
type ForgeSpec struct {
	Type       string                               `json:"type"` // "github" | "local_bare"
	APIBaseURL string                               `json:"api_base_url,omitempty"`
	GraphQLURL string                               `json:"graphql_url,omitempty"`
	TokenEnv   string                               `json:"token_env,omitempty"` // env var name (default GITHUB_TOKEN)
	Repos      map[string]delivery.GitHubRepoConfig `json:"repos,omitempty"`     // for type="github"
	Remotes    map[string]string                    `json:"remotes,omitempty"`   // for type="local_bare"
}

// BuildForge instantiates a production delivery.Forge from ForgeSpec backed by casStore.
func (f *ForgeSpec) BuildForge(casStore *cas.LocalFSStore) (delivery.Forge, error) {
	if f == nil {
		return nil, nil
	}
	switch strings.ToLower(strings.TrimSpace(f.Type)) {
	case "github":
		if len(f.Repos) == 0 {
			return nil, errors.New("github forge requires at least one repo mapping in forge.repos")
		}
		tokEnv := strings.TrimSpace(f.TokenEnv)
		if tokEnv == "" {
			tokEnv = "GITHUB_TOKEN"
		}
		token := strings.TrimSpace(os.Getenv(tokEnv))
		if token == "" {
			return nil, fmt.Errorf("github forge requires token in environment variable %s", tokEnv)
		}
		return &delivery.GitHubForge{
			APIBaseURL: f.APIBaseURL,
			GraphQLURL: f.GraphQLURL,
			Token:      token,
			Repos:      f.Repos,
			CAS:        casStore,
		}, nil
	case "", "local_bare":
		if len(f.Remotes) == 0 {
			return nil, errors.New("local_bare forge requires at least one repo mapping in forge.remotes")
		}
		return &delivery.LocalBareForge{
			Remotes: f.Remotes,
			CAS:     casStore,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported forge.type %q (want github or local_bare)", f.Type)
	}
}

// BudgetSpec optionally enforces upper-bound token and call budgets using internal/budget.
type BudgetSpec struct {
	CampaignLimits budget.Limits            `json:"campaign_limits"`
	NodeLimits     map[string]budget.Limits `json:"node_limits,omitempty"`
	DefaultNode    budget.Limits            `json:"default_node,omitempty"`
	Deadline       string                   `json:"deadline,omitempty"` // Go duration string (default "4h")
}

// VerificationConfig opts a ChangeSet into scalable-verification features
// (docs/verification/DESIGN_AND_PLAN.md). When nil, legacy default behavior is
// strictly preserved.
type VerificationConfig struct {
	EnableTestEditGate       bool     `json:"enable_test_edit_gate,omitempty"`
	CheckMutationSensitivity bool     `json:"check_mutation_sensitivity,omitempty"`
	EnableLeakScanGate       bool     `json:"enable_leak_scan_gate,omitempty"`
	JudgeOnlyFrozenTests     bool     `json:"judge_only_frozen_tests,omitempty"`
	TrackFeedbackExposure    bool     `json:"track_feedback_exposure,omitempty"`
	LeakLiterals             []string `json:"leak_literals,omitempty"`
	ChangeSpecPath           string   `json:"changespec_path,omitempty"`
	EnableBreakerAgent       bool     `json:"enable_breaker_agent,omitempty"`
	EnableRiskTriage         bool     `json:"enable_risk_triage,omitempty"`
	AuditSampleRate          float64  `json:"audit_sample_rate,omitempty"`
}

// ChangeSetSpec is the declarative configuration for a multi-repo ChangeSet run.
type ChangeSetSpec struct {
	OnlineMerge           bool                                 `json:"online_merge,omitempty"`
	ID                    string                               `json:"id"`
	StateDir              string                               `json:"state_dir"`
	ReleaseVersion        string                               `json:"release_version,omitempty"` // default target version when RepoSource.TargetVersion is omitted
	Concurrency           int                                  `json:"concurrency,omitempty"`
	MaxRoundsPerNode      int                                  `json:"max_rounds_per_node,omitempty"`
	MaxModelCallsPerRound int                                  `json:"max_model_calls_per_round,omitempty"`
	MaxToolCallsPerRound  int                                  `json:"max_tool_calls_per_round,omitempty"`
	MaxTotalModelCalls    int                                  `json:"max_total_model_calls,omitempty"`
	MinNodeModelCalls     int                                  `json:"min_node_model_calls,omitempty"`
	ContextWindowTokens   int                                  `json:"context_window_tokens,omitempty"`
	FrozenFeedback        gate.FrozenFeedbackMode              `json:"frozen_feedback,omitempty"`
	Repos                 []RepoSource                         `json:"repos"`
	Services              map[string]gate.ServiceRuntimeConfig `json:"services,omitempty"`
	ContractEdges         []gate.ContractEdgeConfig            `json:"contract_edges,omitempty"`
	Forge                 *ForgeSpec                           `json:"forge,omitempty"`
	Budget                *BudgetSpec                          `json:"budget,omitempty"`
	AutoRelease           bool                                 `json:"auto_release,omitempty"`
	// Granularity selects how agent-managed repos are split into agent sessions:
	// "per_module" (default), "single" or "adaptive". See units.go.
	Granularity string `json:"granularity,omitempty"`
	// MaxUnitRepos caps adaptive work-unit size (default 3).
	MaxUnitRepos      int `json:"max_unit_repos,omitempty"`
	UnitContextTokens int `json:"unit_context_tokens,omitempty"`
	// Speculation selects how downstream work units are scheduled relative to
	// their agent-managed upstreams: "off" (default: start when every upstream
	// is verified) or "interface_first" (upstreams publish a compiling
	// interface early; downstreams start speculatively against it). See
	// speculation.go.
	Speculation          string `json:"speculation,omitempty"`
	InterfacePublication string `json:"interface_publication,omitempty"`
	// Invalidation selects how an upstream revision invalidates verified (or
	// speculative) downstreams: "conservative" (default: every downstream is
	// re-verified; exported-API overlap needs review) or "graded" (symbol-level
	// behavior reachability grades each downstream none/api/behavior/unknown;
	// none is cut off without gates, behavior needs coverage evidence). See
	// graded.go.
	Invalidation string `json:"invalidation,omitempty"`
	EvidenceMode string `json:"evidence_mode,omitempty"`
	// Verification optionally enables scalable-verification gates, leakage
	// accounting (I10), ChangeSpec execution, breaker agent, and risk triage.
	Verification *VerificationConfig `json:"verification,omitempty"`
}

// LoadChangeSetSpec loads and validates a JSON ChangeSetSpec file, resolving
// relative paths against the spec file's parent directory.
func LoadChangeSetSpec(path string) (ChangeSetSpec, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return ChangeSetSpec{}, err
	}
	raw, err := os.ReadFile(absPath)
	if err != nil {
		return ChangeSetSpec{}, fmt.Errorf("read spec %s: %w", absPath, err)
	}
	var spec ChangeSetSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return ChangeSetSpec{}, fmt.Errorf("parse spec %s: %w", absPath, err)
	}
	baseDir := filepath.Dir(absPath)
	resolveRel := func(p string) string {
		if strings.TrimSpace(p) == "" || filepath.IsAbs(p) {
			return p
		}
		return filepath.Clean(filepath.Join(baseDir, p))
	}
	spec.StateDir = resolveRel(spec.StateDir)
	for i := range spec.Repos {
		r := &spec.Repos[i]
		r.Dir = resolveRel(r.Dir)
		r.TargetDir = resolveRel(r.TargetDir)
		r.MigrationGuideFile = resolveRel(r.MigrationGuideFile)
		if len(r.FrozenTests) > 0 {
			resolved := make(map[string]string, len(r.FrozenTests))
			for dst, src := range r.FrozenTests {
				resolved[dst] = resolveRel(src)
			}
			r.FrozenTests = resolved
		}
	}
	for i := range spec.ContractEdges {
		spec.ContractEdges[i].ProbeDir = resolveRel(spec.ContractEdges[i].ProbeDir)
	}
	if spec.Forge != nil && len(spec.Forge.Remotes) > 0 {
		resolvedRemotes := make(map[string]string, len(spec.Forge.Remotes))
		for k, v := range spec.Forge.Remotes {
			resolvedRemotes[k] = resolveRel(v)
		}
		spec.Forge.Remotes = resolvedRemotes
	}
	if spec.Verification != nil {
		spec.Verification.ChangeSpecPath = resolveRel(spec.Verification.ChangeSpecPath)
	}
	if err := spec.Validate(); err != nil {
		return ChangeSetSpec{}, err
	}
	return spec, nil
}

// Validate checks structural invariants and fills defaults on spec.
func (s *ChangeSetSpec) Validate() error {
	if strings.TrimSpace(s.ID) == "" {
		return errors.New("spec.id is required")
	}
	if strings.TrimSpace(s.StateDir) == "" {
		return errors.New("spec.state_dir is required")
	}
	if len(s.Repos) == 0 {
		return errors.New("spec.repos must contain at least one repository")
	}
	if s.Concurrency <= 0 {
		s.Concurrency = 2
	}
	if s.MaxRoundsPerNode <= 0 {
		s.MaxRoundsPerNode = 3
	}
	if s.MaxModelCallsPerRound <= 0 {
		s.MaxModelCallsPerRound = 10
	}
	if s.MaxToolCallsPerRound <= 0 {
		s.MaxToolCallsPerRound = 32
	}
	if s.ReleaseVersion == "" {
		s.ReleaseVersion = "v0.2.0"
	}
	if s.FrozenFeedback == "" {
		s.FrozenFeedback = gate.FrozenFeedbackNames
	}
	switch s.Granularity {
	case "", GranularityPerModule, GranularitySingle, GranularityAdaptive:
	default:
		return fmt.Errorf("spec.granularity %q must be %s, %s or %s", s.Granularity, GranularityPerModule, GranularitySingle, GranularityAdaptive)
	}
	if s.UnitContextTokens < 0 || (s.ContextWindowTokens > 0 && s.UnitContextTokens > s.ContextWindowTokens) {
		return errors.New("unit_context_tokens must fit the context window")
	}
	if s.MaxUnitRepos < 0 {
		return errors.New("spec.max_unit_repos must be >= 0")
	}
	if s.OnlineMerge && s.Speculation == "" {
		s.Speculation = SpeculationInterfaceFirst
	}
	if s.OnlineMerge && s.Speculation == SpeculationInterfaceFirst && s.InterfacePublication == "" {
		s.InterfacePublication = PublicationStaged
	}
	switch s.InterfacePublication {
	case "", "manual":
	case PublicationStaged:
		if s.Speculation != SpeculationInterfaceFirst {
			return fmt.Errorf("staged publication requires interface_first speculation")
		}
	default:
		return fmt.Errorf("invalid interface_publication %q", s.InterfacePublication)
	}
	switch s.Speculation {
	case "", SpeculationOff, SpeculationInterfaceFirst:
	default:
		return fmt.Errorf("spec.speculation %q must be %s or %s", s.Speculation, SpeculationOff, SpeculationInterfaceFirst)
	}
	switch s.EvidenceMode {
	case "", EvidenceFunction, EvidenceStatement, EvidenceDifferential:
	default:
		return fmt.Errorf("invalid evidence_mode %q", s.EvidenceMode)
	}
	switch s.Invalidation {
	case "", InvalidationConservative, InvalidationGraded:
	default:
		return fmt.Errorf("spec.invalidation %q must be %s or %s", s.Invalidation, InvalidationConservative, InvalidationGraded)
	}
	seen := make(map[string]bool, len(s.Repos))
	for i := range s.Repos {
		r := &s.Repos[i]
		if strings.TrimSpace(r.ID) == "" {
			return errors.New("repo.id is required")
		}
		if seen[r.ID] {
			return fmt.Errorf("duplicate repo.id %q", r.ID)
		}
		seen[r.ID] = true
		if r.Kind == "" {
			r.Kind = workflow.KindAgentManaged
		}
		if r.Dir == "" && r.GitURL == "" {
			return fmt.Errorf("repo %s requires either dir or git_url", r.ID)
		}
		if r.MigrationGuide == "" && r.MigrationGuideFile != "" {
			data, err := os.ReadFile(r.MigrationGuideFile)
			if err != nil {
				return fmt.Errorf("read migration guide for %s: %w", r.ID, err)
			}
			r.MigrationGuide = strings.TrimSpace(string(data))
		}
	}
	for _, e := range s.ContractEdges {
		if !seen[e.From] || !seen[e.To] {
			return fmt.Errorf("contract edge %s->%s references unknown repo", e.From, e.To)
		}
		if strings.TrimSpace(e.ProbeDir) == "" {
			return fmt.Errorf("contract edge %s->%s requires non-empty probe_dir (fail-closed)", e.From, e.To)
		}
	}
	return nil
}

// Digest returns a stable SHA-256 fingerprint of the ChangeSetSpec.
func (s ChangeSetSpec) Digest() string {
	raw, _ := json.Marshal(s)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type materializedRepo struct {
	ID          string
	BaselineDir string
	TargetDir   string // for external nodes with a pre-configured upgrade revision
	BaseCommit  string
	Source      RepoSource
}

// materializeRepos resolves each repo's baseline (and optional target) source
// directory. With allowFetch=false it never clones or creates directories and
// fails if a git source has not been materialized yet.
func materializeRepos(stateDir string, repos []RepoSource, allowFetch bool) (map[string]materializedRepo, error) {
	srcRoot := filepath.Join(stateDir, "sources")
	if allowFetch {
		if err := os.MkdirAll(srcRoot, 0o755); err != nil {
			return nil, err
		}
	}
	out := make(map[string]materializedRepo, len(repos))
	for _, r := range repos {
		var baseDir string
		if r.Dir != "" {
			abs, err := resolveRealDir(r.Dir)
			if err != nil {
				return nil, fmt.Errorf("resolve repo %s dir: %w", r.ID, err)
			}
			baseDir = abs
		} else {
			dst := filepath.Join(srcRoot, r.ID, "base")
			if _, err := os.Stat(dst); errors.Is(err, os.ErrNotExist) {
				if !allowFetch {
					return nil, fmt.Errorf("repo %s source not materialized at %s (control commands never clone)", r.ID, dst)
				}
				if err := gitCloneAtRef(r.GitURL, r.Ref, dst); err != nil {
					return nil, fmt.Errorf("clone repo %s (%s@%s): %w", r.ID, r.GitURL, r.Ref, err)
				}
			}
			abs, err := resolveRealDir(dst)
			if err != nil {
				return nil, err
			}
			baseDir = abs
		}

		targetDir := ""
		if r.TargetDir != "" {
			abs, err := resolveRealDir(r.TargetDir)
			if err != nil {
				return nil, fmt.Errorf("resolve repo %s target_dir: %w", r.ID, err)
			}
			targetDir = abs
		} else if r.TargetRef != "" && r.GitURL != "" {
			dst := filepath.Join(srcRoot, r.ID, "target")
			if _, err := os.Stat(dst); errors.Is(err, os.ErrNotExist) {
				if !allowFetch {
					return nil, fmt.Errorf("repo %s target not materialized at %s (control commands never clone)", r.ID, dst)
				}
				if err := gitCloneAtRef(r.GitURL, r.TargetRef, dst); err != nil {
					return nil, fmt.Errorf("clone repo %s target (%s@%s): %w", r.ID, r.GitURL, r.TargetRef, err)
				}
			}
			abs, err := resolveRealDir(dst)
			if err != nil {
				return nil, err
			}
			targetDir = abs
		}

		commit := gitHeadCommit(baseDir)
		out[r.ID] = materializedRepo{
			ID:          r.ID,
			BaselineDir: baseDir,
			TargetDir:   targetDir,
			BaseCommit:  commit,
			Source:      r,
		}
	}
	return out, nil
}

func gitCloneAtRef(url, ref, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	cmd := exec.Command("git", "clone", "-q", url, dst)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("git clone: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	if strings.TrimSpace(ref) != "" {
		chk := exec.Command("git", "checkout", "-q", ref)
		chk.Dir = dst
		if out, err := chk.CombinedOutput(); err != nil {
			return fmt.Errorf("git checkout %s: %w (%s)", ref, err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

func gitHeadCommit(dir string) string {
	cmd := exec.Command("git", "rev-parse", "HEAD")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func resolveRealDir(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%q is not a directory", resolved)
	}
	return resolved, nil
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
