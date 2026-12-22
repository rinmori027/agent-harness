package changespec

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
)

// ServiceConfig mirrors gate.ServiceRuntimeConfig without creating a circular import.
type ServiceConfig struct {
	MainPkg   string            `json:"main"`
	Args      []string          `json:"args,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Port      int               `json:"port,omitempty"`
	ReadyHTTP string            `json:"ready_http,omitempty"`
}

// RunConfig is serialized to JSON and passed to an executable Go spec module
// via the SPEC_CONFIG_PATH environment variable.
type RunConfig struct {
	ProposalKind   string                   `json:"proposal_kind,omitempty"`
	ProposalInput  json.RawMessage          `json:"proposal_input,omitempty"`
	SpecID         string                   `json:"spec_id"`
	TaskID         string                   `json:"task_id,omitempty"`
	Mode           string                   `json:"mode"` // "repair" | "judge" | "selfcheck"
	Seed           int64                    `json:"seed"`
	Samples        int                      `json:"samples"`
	Clauses        []Clause                 `json:"clauses"`
	BaselineRepos  map[string]string        `json:"baseline_repos"`
	CandidateRepos map[string]string        `json:"candidate_repos"`
	Services       map[string]ServiceConfig `json:"services,omitempty"`
	GoCacheDir     string                   `json:"go_cache_dir,omitempty"`
}

// RunRequest configures one execution of a ChangeSpec's executable Go module.
type RunRequest struct {
	ProposalKind   string
	ProposalInput  json.RawMessage
	Backend        execution.Executor // optional; defaults to execution.Local{}
	Manifest       Manifest
	Mode           string // "repair" | "judge" | "selfcheck"
	Seed           int64  // 0 => deterministic repair seed or crypto-random judge seed
	Samples        int    // <=0 => default 10
	ClauseIDs      []string
	RepoScope      string // optional: filter clauses whose Scope contains RepoScope
	BaselineRepos  map[string]string
	CandidateRepos map[string]string
	Services       map[string]ServiceConfig
	GoCacheSeedDir string
}

// FreshRandomSeed returns a cryptographically random positive int64 seed.
func FreshRandomSeed() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	v := int64(binary.LittleEndian.Uint64(b[:]) & ((1 << 62) - 1))
	if v == 0 {
		v = 1
	}
	return v, nil
}

// SelectClauses filters manifest clauses according to mode, explicit clauseIDs,
// and optional repoScope. In "repair" mode, non-resampleable fixed examples
// are excluded so they are never queried inside the repair loop.
func SelectClauses(m Manifest, mode string, clauseIDs []string, repoScope string) []Clause {
	idFilter := make(map[string]bool, len(clauseIDs))
	for _, id := range clauseIDs {
		if id != "" {
			idFilter[id] = true
		}
	}
	var out []Clause
	for _, c := range m.Clauses {
		if len(idFilter) > 0 && !idFilter[c.ID] {
			continue
		}
		if repoScope != "" && (c.ExecutionLevel() != LevelNode || !slices.Contains(c.Scope, repoScope)) {
			continue
		}
		if mode == "repair" && c.IsFixedExample() {
			continue
		}
		out = append(out, c)
	}
	return out
}

// RunSpecModule builds and executes the ChangeSpec's Go module against
// BaselineRepos and CandidateRepos, returning the parsed SpecRunResult and raw
// combined output for CAS evidence storage.
func RunSpecModule(ctx context.Context, req RunRequest) (SpecRunResult, []byte, error) {
	if err := req.Manifest.Validate(); err != nil {
		return SpecRunResult{}, nil, fmt.Errorf("invalid changespec manifest: %w", err)
	}
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = "judge"
	}
	seed := req.Seed
	if seed == 0 {
		if mode == "repair" {
			seed = 1001
		} else {
			var err error
			seed, err = FreshRandomSeed()
			if err != nil {
				return SpecRunResult{}, nil, fmt.Errorf("generate fresh spec seed: %w", err)
			}
		}
	}
	samples := req.Samples
	if samples <= 0 {
		samples = 10
	}

	clauses := SelectClauses(req.Manifest, mode, req.ClauseIDs, req.RepoScope)
	if len(clauses) == 0 {
		return SpecRunResult{
			SpecID: req.Manifest.ID,
			Seed:   seed,
			Mode:   mode,
			Passed: true,
		}, nil, nil
	}

	modDir := req.Manifest.ResolvedModuleDir()
	absModDir, err := filepath.Abs(modDir)
	if err != nil {
		return SpecRunResult{}, nil, err
	}
	if _, err := os.Stat(filepath.Join(absModDir, "go.mod")); err != nil {
		return SpecRunResult{}, nil, fmt.Errorf("spec module %s missing go.mod: %w", absModDir, err)
	}

	tmpDir, err := os.MkdirTemp("", "harness-spec-run-*")
	if err != nil {
		return SpecRunResult{}, nil, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	// Resolve real paths for baseline and candidate repos.
	resolveMap := func(in map[string]string) (map[string]string, error) {
		out := make(map[string]string, len(in))
		for k, v := range in {
			abs, err := filepath.Abs(v)
			if err != nil {
				return nil, err
			}
			if realPath, err := filepath.EvalSymlinks(abs); err == nil {
				abs = realPath
			}
			out[k] = abs
		}
		return out, nil
	}
	baseRepos, err := resolveMap(req.BaselineRepos)
	if err != nil {
		return SpecRunResult{}, nil, err
	}
	candRepos, err := resolveMap(req.CandidateRepos)
	if err != nil {
		return SpecRunResult{}, nil, err
	}

	cacheDir := req.GoCacheSeedDir
	if cacheDir == "" {
		cacheDir = filepath.Join(tmpDir, "gocache")
		_ = os.MkdirAll(cacheDir, 0o755)
	}

	runCfg := RunConfig{
		ProposalKind: req.ProposalKind, ProposalInput: req.ProposalInput,
		SpecID:         req.Manifest.ID,
		TaskID:         req.Manifest.TaskID,
		Mode:           mode,
		Seed:           seed,
		Samples:        samples,
		Clauses:        clauses,
		BaselineRepos:  baseRepos,
		CandidateRepos: candRepos,
		Services:       req.Services,
		GoCacheDir:     cacheDir,
	}
	if req.Backend != nil && req.Backend.Info().Kind == execution.KindDocker {
		return runDockerSpec(ctx, req, runCfg, absModDir, tmpDir)
	}
	cfgPath := filepath.Join(tmpDir, "spec_config.json")
	cfgBytes, err := json.MarshalIndent(runCfg, "", "  ")
	if err != nil {
		return SpecRunResult{}, nil, err
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		return SpecRunResult{}, nil, err
	}

	// Build the standalone spec runner binary once into tmpDir (GOWORK=off).
	binPath := filepath.Join(tmpDir, "specrunner")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, ".")
	buildCmd.Dir = absModDir
	buildCmd.Env = sanitizedSpecEnv(cacheDir)
	if buildOut, err := buildCmd.CombinedOutput(); err != nil {
		return SpecRunResult{}, buildOut, fmt.Errorf("build spec module %s: %w (%s)", absModDir, err, strings.TrimSpace(string(buildOut)))
	}

	// Execute the compiled spec binary passing SPEC_CONFIG_PATH.
	runCmd := exec.CommandContext(ctx, binPath)
	runCmd.Dir = tmpDir
	runCmd.Env = append(sanitizedSpecEnv(cacheDir), "SPEC_CONFIG_PATH="+cfgPath)
	var stdout, stderr bytes.Buffer
	runCmd.Stdout = &stdout
	runCmd.Stderr = &stderr
	runErr := runCmd.Run()

	return parseSpecResult(runCfg, stdout.Bytes(), stderr.Bytes(), runErr)
}

// Keep the module, inputs and trusted seed read-only. The spec runner builds
// and executes candidate code, so it must use the same sandbox as other gates.
func runDockerSpec(ctx context.Context, req RunRequest, cfg RunConfig, module, tmp string) (SpecRunResult, []byte, error) {
	cfgDir := filepath.Join(tmp, "config")
	if err := os.Mkdir(cfgDir, 0755); err != nil {
		return SpecRunResult{}, nil, err
	}
	mounts := []execution.ReadOnlyMount{{Name: "spec", HostDir: module}, {Name: "config", HostDir: cfgDir}}
	// Mount only the two local dependencies used by the reviewed fixture modules.
	mod, _ := os.ReadFile(filepath.Join(module, "go.mod"))
	for _, name := range []string{"specrunner", "orderchecks"} {
		if bytes.Contains(mod, []byte("=> ../"+name+"\n")) {
			dir := filepath.Join(filepath.Dir(module), name)
			info, err := os.Lstat(dir)
			if err != nil || !info.IsDir() {
				return SpecRunResult{}, nil, fmt.Errorf("invalid specification library %s", name)
			}
			mounts = append(mounts, execution.ReadOnlyMount{Name: name, HostDir: dir})
		}
	}
	for _, repos := range []map[string]string{cfg.BaselineRepos, cfg.CandidateRepos} {
		for id, dir := range repos {
			name := fmt.Sprintf("repo-%d", len(mounts))
			mounts = append(mounts, execution.ReadOnlyMount{Name: name, HostDir: dir})
			repos[id] = "/workspace/" + name
		}
	}
	cfg.GoCacheDir = "/tmp/go-cache"
	raw, err := json.Marshal(cfg)
	if err != nil {
		return SpecRunResult{}, nil, err
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "spec.json"), raw, 0644); err != nil {
		return SpecRunResult{}, nil, err
	}
	result, err := req.Backend.Run(ctx, execution.Request{
		Args:      []string{"env", "SPEC_CONFIG_PATH=/workspace/config/spec.json", "go", "run", "."},
		Directory: module, ReadOnlyMounts: mounts, GoCacheSeedDir: req.GoCacheSeedDir,
	})
	if err != nil {
		return SpecRunResult{}, result.Stderr, err
	}
	if result.ExitCode != 0 {
		err = fmt.Errorf("spec container exit %d", result.ExitCode)
	}
	return parseSpecResult(cfg, result.Stdout, result.Stderr, err)
}

func parseSpecResult(cfg RunConfig, stdout, stderr []byte, runErr error) (SpecRunResult, []byte, error) {
	combined := append([]byte(nil), stdout...)
	if len(stderr) > 0 {
		if len(combined) > 0 && combined[len(combined)-1] != '\n' {
			combined = append(combined, '\n')
		}
		combined = append(combined, stderr...)
	}

	var result SpecRunResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout), &result); err != nil {
		if runErr != nil {
			return SpecRunResult{}, combined, fmt.Errorf("spec runner failed (%v): %s", runErr, strings.TrimSpace(string(combined)))
		}
		return SpecRunResult{}, combined, fmt.Errorf("parse spec runner JSON output: %w (%s)", err, strings.TrimSpace(string(combined)))
	}
	if result.SpecID == "" {
		result.SpecID = cfg.SpecID
	}
	if result.Seed == 0 {
		result.Seed = cfg.Seed
	}
	if result.Mode == "" {
		result.Mode = cfg.Mode
	}
	// A missing clause, a fabricated kind, or a zero-sample pass is never evidence.
	expected := map[string]ClauseKind{}
	for _, cl := range cfg.Clauses {
		expected[cl.ID] = cl.Kind
	}
	if result.SpecID != cfg.SpecID || result.Seed != cfg.Seed || result.Mode != cfg.Mode {
		return SpecRunResult{}, combined, fmt.Errorf("spec result does not match request")
	}
	result.SamplesRun, result.SamplesPassed = 0, 0
	for _, cr := range result.Clauses {
		kind, ok := expected[cr.ClauseID]
		if !ok || cr.Kind != kind || cr.SamplesRun <= 0 || cr.SamplesPassed < 0 || cr.SamplesPassed > cr.SamplesRun || cr.Passed != (cr.SamplesPassed == cr.SamplesRun) {
			return SpecRunResult{}, combined, fmt.Errorf("invalid result for clause %q", cr.ClauseID)
		}
		delete(expected, cr.ClauseID)
		result.SamplesRun += cr.SamplesRun
		result.SamplesPassed += cr.SamplesPassed
		result.Passed = result.Passed && cr.Passed
	}
	if len(expected) > 0 {
		return SpecRunResult{}, combined, fmt.Errorf("spec omitted %d clauses", len(expected))
	}
	if runErr != nil {
		result.Passed = false
	}
	return result, combined, nil
}

func sanitizedSpecEnv(cacheDir string) []string {
	var env []string
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		switch k {
		case "PATH", "HOME", "GOROOT", "GOPATH", "GOMODCACHE", "TMPDIR", "USER":
			env = append(env, kv)
		}
	}
	env = append(env,
		"GOWORK=off",
		"CGO_ENABLED=0",
		"GOTOOLCHAIN=local",
		"GOPROXY=off",
		"GOCACHE="+cacheDir,
	)
	return env
}

var ErrNoSpecModule = errors.New("changespec has no executable module")
