// Package multirepo provides the 4-repository Go microservice fixture used to
// validate cross-repo dependency analysis, overlay sandboxing, incremental
// invalidation, and coordinated delivery.
package multirepo

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	RepoIDL     = "platform-idl"
	RepoSDK     = "platform-sdk"
	RepoOrder   = "order-svc"
	RepoBilling = "billing-svc"

	RevTenantUpgrade  = "v2-tenant-upgrade"
	RevInternalOnly   = "v2-rev2a-internal"
	RevStreamSig      = "v2-rev2b-stream-sig"
	RevHeaderRequired = "v2-header-required"
	RevHeaderFixed    = "v2-header-fixed"
)

// ServiceManifest describes how to build and launch a runnable service for
// black-box cross-service contract verification.
type ServiceManifest struct {
	MainPkg   string            `json:"main"`
	Args      []string          `json:"args,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Port      int               `json:"port,omitempty"`
	ReadyHTTP string            `json:"ready_http,omitempty"`
}

// ServiceEdgeManifest describes one runtime service-to-service dependency declared
// in fixtures/topology.json.
type ServiceEdgeManifest struct {
	From     string `json:"from"`
	To       string `json:"to"`
	Protocol string `json:"protocol"`
	Contract string `json:"contract"`
	ProbeDir string `json:"probe_dir,omitempty"`
}

// TopologyManifest is the JSON schema of fixtures/topology.json.
type TopologyManifest struct {
	Services     map[string]ServiceManifest `json:"services,omitempty"`
	ServiceEdges []ServiceEdgeManifest      `json:"service_edges"`
}

// AllRepos lists the 4 repositories in the multi-repo microservice fixture.
var AllRepos = []string{RepoIDL, RepoSDK, RepoOrder, RepoBilling}

// FixtureDir returns the absolute path to scenarios/multirepo/fixtures.
func FixtureDir() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("resolve caller path")
	}
	return filepath.Join(filepath.Dir(file), "fixtures"), nil
}

// BaselineRepoDir returns the source directory of one repo in fixtures/baseline.
func BaselineRepoDir(repoID string) (string, error) {
	base, err := FixtureDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "baseline", repoID), nil
}

// RevisionRepoDir returns the source directory of one repo in fixtures/revisions/<rev>.
func RevisionRepoDir(rev, repoID string) (string, error) {
	base, err := FixtureDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "revisions", rev, repoID), nil
}

// TopologyPath returns the path to fixtures/topology.json.
func TopologyPath() (string, error) {
	base, err := FixtureDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "topology.json"), nil
}

// LoadTopology parses fixtures/topology.json.
func LoadTopology() (TopologyManifest, error) {
	p, err := TopologyPath()
	if err != nil {
		return TopologyManifest{}, err
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return TopologyManifest{}, err
	}
	var m TopologyManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return TopologyManifest{}, err
	}
	baseDir := filepath.Dir(p)
	for i := range m.ServiceEdges {
		if m.ServiceEdges[i].ProbeDir != "" && !filepath.IsAbs(m.ServiceEdges[i].ProbeDir) {
			m.ServiceEdges[i].ProbeDir = filepath.Clean(filepath.Join(baseDir, m.ServiceEdges[i].ProbeDir))
		}
	}
	return m, nil
}

// FrozenTestPath returns the host path to a hidden frozen acceptance test file
// stored outside repository workspaces under acceptance/testdata/<repoID>/<file>.
func FrozenTestPath(repoID, fileName string) (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("resolve caller path")
	}
	p := filepath.Join(filepath.Dir(file), "acceptance", "testdata", repoID, fileName)
	if _, err := os.Stat(p); err != nil {
		return "", err
	}
	return p, nil
}

// Workspace holds materialized Git repository paths for all 4 fixture repos.
type Workspace struct {
	Root  string
	Repos map[string]string
}

// MaterializeBaseline copies all 4 baseline repositories into targetRoot and
// initializes each one as an independent Git repository with an initial commit.
func MaterializeBaseline(targetRoot string) (*Workspace, error) {
	baseDir, err := FixtureDir()
	if err != nil {
		return nil, err
	}
	ws := &Workspace{
		Root:  targetRoot,
		Repos: make(map[string]string, len(AllRepos)),
	}
	for _, id := range AllRepos {
		src := filepath.Join(baseDir, "baseline", id)
		dst := filepath.Join(targetRoot, id)
		if err := copyDir(src, dst); err != nil {
			return nil, fmt.Errorf("copy baseline %s: %w", id, err)
		}
		if err := initGitRepo(dst, "baseline v1"); err != nil {
			return nil, fmt.Errorf("git init %s: %w", id, err)
		}
		ws.Repos[id] = dst
	}
	return ws, nil
}

// ApplyRevision replaces files in an existing materialized repo with the named
// revision snapshot and commits the change on the current branch.
func ApplyRevision(repoDir, rev, repoID string) error {
	src, err := RevisionRepoDir(rev, repoID)
	if err != nil {
		return err
	}
	if _, err := os.Stat(src); err != nil {
		return fmt.Errorf("revision %s/%s not found: %w", rev, repoID, err)
	}
	if err := copyDir(src, repoDir); err != nil {
		return fmt.Errorf("overlay revision %s/%s: %w", rev, repoID, err)
	}
	return gitCommitAll(repoDir, "apply revision "+rev)
}

// WriteGoWork writes a go.work file referencing the given repo directories and
// returns its path.
func WriteGoWork(workFilePath string, repoDirs []string) error {
	var b strings.Builder
	b.WriteString("go 1.25.0\n\nuse (\n")
	for _, d := range repoDirs {
		abs, err := filepath.Abs(d)
		if err != nil {
			return err
		}
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			abs = resolved
		}
		b.WriteString("\t")
		b.WriteString(abs)
		b.WriteString("\n")
	}
	b.WriteString(")\n")
	if err := os.MkdirAll(filepath.Dir(workFilePath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(workFilePath, []byte(b.String()), 0o600)
}

func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
}

func initGitRepo(dir, msg string) error {
	cmds := [][]string{
		{"git", "init", "-q", "-b", "main"},
		{"git", "config", "user.name", "harness-fixture"},
		{"git", "config", "user.email", "fixture@acme.local"},
		{"git", "add", "."},
		{"git", "commit", "-q", "-m", msg},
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

func gitCommitAll(dir, msg string) error {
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
