// Package delivery provides the narrow Forge abstraction for pushing verified
// repository snapshots to deterministic branches using storage-enforced
// lease-on-ref (`--force-with-lease=<branch>:<expectedOldSHA>`) and managing
// idempotent Pull Requests.
package delivery

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/secacy/agent-harness/internal/cas"
)

// ErrRefConflict is returned when the remote branch tip does not match
// expectedOldSHA (e.g. an external actor or concurrent writer updated the ref).
var ErrRefConflict = errors.New("remote branch ref conflict (lease-on-ref rejected)")

// PRRef identifies a Pull Request managed by a Forge implementation.
type PRRef struct {
	ID     string `json:"id"`
	URL    string `json:"url,omitempty"`
	Branch string `json:"branch"`
	Draft  bool   `json:"draft"`
	Closed bool   `json:"closed,omitempty"`
}

// RemoteBranchState captures the live ground-truth state of a deterministic
// branch and its open Pull Request directly from the remote Forge.
type RemoteBranchState struct {
	BranchExists bool   `json:"branch_exists"`
	HeadSHA      string `json:"head_sha,omitempty"`
	OpenPR       *PRRef `json:"open_pr,omitempty"`
}

// PRBackend is an optional PR API adapter used by LocalBareForge or real forges.
type PRBackend interface {
	FindOpenPR(ctx context.Context, repo, branch string) (*PRRef, error)
	EnsurePR(ctx context.Context, repo, branch, idempotencyKey string, draft bool, title, body string) (PRRef, error)
	ClosePR(ctx context.Context, repo string, pr PRRef) error
}

// Forge is the narrow external delivery interface. Callers inspect live remote
// ground truth via InspectRemote before pushing or cleaning up, and external
// side-effect safety is enforced at the remote ref via expectedOldSHA.
type Forge interface {
	InspectRemote(ctx context.Context, repo, branch string) (RemoteBranchState, error)
	PushBranch(ctx context.Context, repo, branch, expectedOldSHA, baseCommit, snapshotSHA, commitMsg string) (newSHA string, err error)
	DeleteBranch(ctx context.Context, repo, branch string) error
	EnsurePR(ctx context.Context, repo, branch, idempotencyKey string, draft bool, title, body string) (PRRef, error)
	ClosePR(ctx context.Context, repo string, pr PRRef) error
}

// DeterministicBranch returns the canonical harness branch name for (changesetID, repoID).
func DeterministicBranch(changeSetID, repoID string) string {
	return fmt.Sprintf("harness/%s/%s", changeSetID, repoID)
}

// LocalBareForge implements Forge against real local bare Git repositories and
// an optional pluggable PRBackend (e.g. deliverytest.MockPRClient).
type LocalBareForge struct {
	CAS     *cas.LocalFSStore
	Remotes map[string]string // repoID -> bare git repo path
	PRs     PRBackend
}

var _ Forge = (*LocalBareForge)(nil)

// InspectRemote queries the bare Git remote via git ls-remote and the optional
// PRBackend for the live ground-truth state of branch.
func (f *LocalBareForge) InspectRemote(ctx context.Context, repo, branch string) (RemoteBranchState, error) {
	bareRemote := f.Remotes[repo]
	if bareRemote == "" {
		return RemoteBranchState{}, fmt.Errorf("no bare remote configured for repo %q", repo)
	}
	var st RemoteBranchState
	if out, err := runGitOutput(ctx, bareRemote, "ls-remote", "--heads", bareRemote, "refs/heads/"+branch); err != nil {
		return RemoteBranchState{}, fmt.Errorf("ls-remote %s: %w", repo, err)
	} else if fields := strings.Fields(strings.TrimSpace(out)); len(fields) >= 1 {
		st.BranchExists = true
		st.HeadSHA = fields[0]
	}
	if f.PRs != nil {
		pr, err := f.PRs.FindOpenPR(ctx, repo, branch)
		if err != nil {
			return RemoteBranchState{}, err
		}
		st.OpenPR = pr
	}
	return st, nil
}

// PushBranch materializes snapshotSHA on top of baseCommit (falling back to
// HEAD only if baseCommit is empty), commits it to branch, and pushes with
// storage-side lease-on-ref (`--force-with-lease=<branch>:<expectedOldSHA>`).
// If expectedOldSHA is empty, the remote branch MUST not exist yet.
func (f *LocalBareForge) PushBranch(ctx context.Context, repo, branch, expectedOldSHA, baseCommit, snapshotSHA, commitMsg string) (string, error) {
	if f.CAS == nil {
		return "", errors.New("LocalBareForge requires CAS")
	}
	bareRemote := f.Remotes[repo]
	if bareRemote == "" {
		return "", fmt.Errorf("no bare remote configured for repo %q", repo)
	}
	if branch == "" || snapshotSHA == "" {
		return "", errors.New("branch and snapshotSHA are required")
	}

	tmpRoot, err := os.MkdirTemp("", "harness-forge-git-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpRoot)

	cloneDir := filepath.Join(tmpRoot, "repo")
	if err := runGit(ctx, tmpRoot, "clone", "-q", bareRemote, cloneDir); err != nil {
		return "", err
	}
	if err := runGit(ctx, cloneDir, "config", "user.name", "agent-harness"); err != nil {
		return "", err
	}
	if err := runGit(ctx, cloneDir, "config", "user.email", "harness@local"); err != nil {
		return "", err
	}

	// Create branch rooted strictly at baseCommit when provided (never drifting to an arbitrary HEAD).
	if strings.TrimSpace(baseCommit) != "" {
		if err := runGit(ctx, cloneDir, "checkout", "-q", "-B", branch, baseCommit); err != nil {
			return "", fmt.Errorf("checkout base_commit %s: %w", baseCommit, err)
		}
	} else {
		if err := runGit(ctx, cloneDir, "checkout", "-q", "-B", branch); err != nil {
			return "", err
		}
	}

	// Replace working tree (preserving .git) with verified CAS snapshot.
	entries, err := os.ReadDir(cloneDir)
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		if e.Name() == ".git" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(cloneDir, e.Name())); err != nil {
			return "", err
		}
	}
	snapDir := filepath.Join(tmpRoot, "snap")
	if err := f.CAS.RestoreToNewDir(ctx, snapshotSHA, snapDir); err != nil {
		return "", err
	}
	if err := copyDirContents(snapDir, cloneDir); err != nil {
		return "", err
	}
	if err := runGit(ctx, cloneDir, "add", "-A"); err != nil {
		return "", err
	}
	if strings.TrimSpace(commitMsg) == "" {
		commitMsg = fmt.Sprintf("harness: update %s", repo)
	}
	if err := runGit(ctx, cloneDir, "commit", "-q", "--allow-empty", "-m", commitMsg); err != nil {
		return "", err
	}
	shaOut, err := runGitOutput(ctx, cloneDir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	newSHA := strings.TrimSpace(shaOut)
	newTreeOut, err := runGitOutput(ctx, cloneDir, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return "", err
	}
	newTree := strings.TrimSpace(newTreeOut)

	// Idempotency check: if a prior crash occurred after PushBranch succeeded
	// but before the caller persisted the new ref SHA, the remote branch already
	// points to a commit with the exact target tree (and baseCommit parent).
	// Treat that exact match as already delivered instead of failing with a
	// stale expectedOldSHA lease conflict.
	if remoteSHAOut, err := runGitOutput(ctx, bareRemote, "rev-parse", "--verify", "refs/heads/"+branch); err == nil {
		remoteSHA := strings.TrimSpace(remoteSHAOut)
		if remoteTreeOut, treeErr := runGitOutput(ctx, bareRemote, "rev-parse", remoteSHA+"^{tree}"); treeErr == nil && strings.TrimSpace(remoteTreeOut) == newTree {
			parentMatches := strings.TrimSpace(baseCommit) == ""
			if !parentMatches {
				if parentOut, pErr := runGitOutput(ctx, bareRemote, "rev-parse", remoteSHA+"^"); pErr == nil && strings.TrimSpace(parentOut) == strings.TrimSpace(baseCommit) {
					parentMatches = true
				}
			}
			if parentMatches {
				return remoteSHA, nil
			}
		}
	}

	// Storage-enforced CAS on remote ref: empty expectedOldSHA asserts ref does not exist!
	leaseArg := fmt.Sprintf("--force-with-lease=refs/heads/%s:%s", branch, expectedOldSHA)
	if out, err := runGitOutput(ctx, cloneDir, "push", leaseArg, "origin", "HEAD:refs/heads/"+branch); err != nil {
		lower := strings.ToLower(out + " " + err.Error())
		if strings.Contains(lower, "stale info") || strings.Contains(lower, "rejected") || strings.Contains(lower, "non-fast-forward") {
			return "", fmt.Errorf("%w: %s", ErrRefConflict, strings.TrimSpace(out))
		}
		return "", err
	}
	return newSHA, nil
}

// DeleteBranch removes refs/heads/<branch> on the bare remote idempotently.
func (f *LocalBareForge) DeleteBranch(ctx context.Context, repo, branch string) error {
	bareRemote := f.Remotes[repo]
	if bareRemote == "" || branch == "" {
		return nil
	}
	_ = runGit(ctx, bareRemote, "update-ref", "-d", "refs/heads/"+branch)
	return nil
}

// EnsurePR delegates to PRs when configured; otherwise returns a deterministic local ref.
func (f *LocalBareForge) EnsurePR(ctx context.Context, repo, branch, idempotencyKey string, draft bool, title, body string) (PRRef, error) {
	if f.PRs == nil {
		return PRRef{ID: "local:" + repo + ":" + branch, Branch: branch, Draft: draft}, nil
	}
	return f.PRs.EnsurePR(ctx, repo, branch, idempotencyKey, draft, title, body)
}

// ClosePR delegates to PRs when configured.
func (f *LocalBareForge) ClosePR(ctx context.Context, repo string, pr PRRef) error {
	if f.PRs == nil {
		return nil
	}
	return f.PRs.ClosePR(ctx, repo, pr)
}

// InitBareRemoteFromRepo clones srcRepoDir into a bare Git repository and returns its HEAD SHA.
func InitBareRemoteFromRepo(ctx context.Context, srcRepoDir, bareRemoteDir string) (string, error) {
	if err := os.MkdirAll(filepath.Dir(bareRemoteDir), 0o755); err != nil {
		return "", err
	}
	if err := runGit(ctx, filepath.Dir(bareRemoteDir), "clone", "-q", "--bare", srcRepoDir, bareRemoteDir); err != nil {
		return "", err
	}
	sha, err := runGitOutput(ctx, bareRemoteDir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(sha), nil
}

// ListBareRemoteBranches returns short branch names currently present on bareRemoteDir.
func ListBareRemoteBranches(ctx context.Context, bareRemoteDir string) ([]string, error) {
	out, err := runGitOutput(ctx, bareRemoteDir, "for-each-ref", "--format=%(refname:short)", "refs/heads/")
	if err != nil {
		return nil, err
	}
	var branches []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if s := strings.TrimSpace(line); s != "" {
			branches = append(branches, s)
		}
	}
	return branches, nil
}

// LatestCommitMessageOnBranch returns the HEAD commit subject on branch.
func LatestCommitMessageOnBranch(ctx context.Context, bareRemoteDir, branch string) (string, error) {
	out, err := runGitOutput(ctx, bareRemoteDir, "log", "-1", "--format=%s", "refs/heads/"+branch)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

func runGit(ctx context.Context, dir string, args ...string) error {
	_, err := runGitOutput(ctx, dir, args...)
	return err
}

func runGitOutput(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("git %v: %w (%s)", args, err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func copyDirContents(src, dst string) error {
	return filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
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
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
}
