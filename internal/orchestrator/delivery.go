package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

// DeliveryProxyConfig configures the host-side DeliveryProxy that holds Git
// write credentials and enforces MySQL epoch fencing on every push & PR write.
// Workers themselves hold ZERO Git write credentials (SPEC D5 / I4).
type DeliveryProxyConfig struct {
	Store    *store.Store
	CAS      *cas.LocalFSStore
	PRClient *verify.MockPRClient
	// Remotes maps repoID -> bare Git remote repository directory path.
	Remotes map[string]string
}

// DeliveryRequest is sent by a Worker/Orchestrator to DeliveryProxy to push a
// verified CAS artifact to a deterministic branch and create/update its PR.
type DeliveryRequest struct {
	ChangeSetID  string
	RepoID       string
	Epoch        int64
	ArtifactID   string
	SnapshotSHA  string
	BaseCommit   string
	Title        string
	TargetStatus string // "drafted" (default) or "ready"
}

// DeliveryResult summarizes the fenced Git push and idempotent PR outcome.
type DeliveryResult struct {
	Branch      string
	CommitSHA   string
	PRID        string
	PushedEpoch int64
	Status      string
}

// DeliveryProxy serializes per-(changeset_id, repo_id) Git pushes and PR calls
// behind a MySQL epoch fencing transaction.
type DeliveryProxy struct {
	cfg DeliveryProxyConfig

	mu      sync.Mutex
	keyLock map[string]*sync.Mutex
}

// NewDeliveryProxy constructs a DeliveryProxy.
func NewDeliveryProxy(cfg DeliveryProxyConfig) (*DeliveryProxy, error) {
	if cfg.Store == nil {
		return nil, errors.New("DeliveryProxy requires MySQL store for epoch fencing")
	}
	if cfg.CAS == nil {
		return nil, errors.New("DeliveryProxy requires CAS store")
	}
	return &DeliveryProxy{
		cfg:     cfg,
		keyLock: make(map[string]*sync.Mutex),
	}, nil
}

// DeterministicBranch returns the canonical branch name for (changeset_id, repo_id).
func DeterministicBranch(csID, repoID string) string {
	return fmt.Sprintf("harness/%s/%s", csID, repoID)
}

func (p *DeliveryProxy) lockFor(csID, repoID string) func() {
	key := csID + "|" + repoID
	p.mu.Lock()
	m, ok := p.keyLock[key]
	if !ok {
		m = &sync.Mutex{}
		p.keyLock[key] = m
	}
	p.mu.Unlock()
	m.Lock()
	return m.Unlock
}

// PushAndSyncPR enforces MySQL epoch fencing BEFORE pushing to Git or calling
// the PR API, completely eliminating the zombie-push race even when the new
// Worker has not pushed yet.
func (p *DeliveryProxy) PushAndSyncPR(ctx context.Context, req DeliveryRequest) (DeliveryResult, error) {
	if req.ChangeSetID == "" || req.RepoID == "" || req.ArtifactID == "" || req.SnapshotSHA == "" {
		return DeliveryResult{}, errors.New("changeset_id, repo_id, artifact_id, and snapshot_sha are required")
	}
	targetStatus := req.TargetStatus
	if targetStatus == "" {
		targetStatus = "drafted"
	}
	branch := DeterministicBranch(req.ChangeSetID, req.RepoID)

	unlock := p.lockFor(req.ChangeSetID, req.RepoID)
	defer unlock()

	// 1. Authoritative MySQL epoch & base_commit fence BEFORE any external side effect!
	intent, err := p.cfg.Store.AuthorizeDeliveryPush(
		ctx, req.ChangeSetID, req.RepoID, req.Epoch, req.ArtifactID, req.BaseCommit, branch,
	)
	if err != nil {
		return DeliveryResult{}, err
	}

	// 2. Push verified CAS snapshot onto the real bare Git remote (if configured).
	var commitSHA string
	if remoteDir := p.cfg.Remotes[req.RepoID]; remoteDir != "" {
		sha, err := p.pushSnapshotToBareRemote(ctx, remoteDir, branch, req)
		if err != nil {
			return DeliveryResult{}, fmt.Errorf("git push %s (%s): %w", req.RepoID, branch, err)
		}
		commitSHA = sha
	}

	// 3. Idempotently create/reconcile PR (surviving drop-after-process & crash-before-process).
	prID := intent.PRID
	if p.cfg.PRClient != nil && prID == "" {
		id, err := p.ensurePRIdempotent(ctx, req, branch)
		if err != nil {
			return DeliveryResult{}, fmt.Errorf("create PR %s: %w", req.RepoID, err)
		}
		prID = id
	}

	// 4. Finalize delivery_intents fenced by pushed_epoch.
	if err := p.cfg.Store.FinalizeDeliveryIntent(ctx, req.ChangeSetID, req.RepoID, req.Epoch, prID, targetStatus); err != nil {
		return DeliveryResult{}, err
	}

	return DeliveryResult{
		Branch:      branch,
		CommitSHA:   commitSHA,
		PRID:        prID,
		PushedEpoch: req.Epoch,
		Status:      targetStatus,
	}, nil
}

// CancelAndCleanup idempotently closes all delivery intents for csID, deletes
// pushed harness branches from bare remotes, and runs CAS GC.
func (p *DeliveryProxy) CancelAndCleanup(ctx context.Context, csID string, liveSnapshots, liveBlobs map[string]bool) (cas.GCStats, error) {
	intents, err := p.cfg.Store.ListDeliveryIntents(ctx, csID)
	if err != nil {
		return cas.GCStats{}, err
	}
	for _, it := range intents {
		if remoteDir := p.cfg.Remotes[it.RepoID]; remoteDir != "" && it.Branch != "" {
			// Delete remote branch ref directly on the bare remote (idempotent if already absent).
			_ = runGit(ctx, remoteDir, "update-ref", "-d", "refs/heads/"+it.Branch)
		}
	}
	if err := p.cfg.Store.CloseAllDeliveryIntents(ctx, csID); err != nil {
		return cas.GCStats{}, err
	}
	return p.cfg.CAS.GC(liveSnapshots, liveBlobs)
}

func (p *DeliveryProxy) ensurePRIdempotent(ctx context.Context, req DeliveryRequest, branch string) (string, error) {
	idempKey := req.ChangeSetID + ":" + req.RepoID
	title := req.Title
	if title == "" {
		title = fmt.Sprintf("[%s] migrate %s", req.ChangeSetID, req.RepoID)
	}
	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		resp, err := p.cfg.PRClient.CreatePR(ctx, verify.PRCreateRequest{
			Branch:            branch,
			TaskID:            req.ChangeSetID + "/" + req.RepoID,
			Seq:               1,
			Epoch:             req.Epoch,
			IntentID:          idempKey,
			Title:             title,
			IdempotencyKey:    idempKey,
			CreateIfNotExists: true,
		})
		if err == nil && resp.PR.ID != "" {
			return resp.PR.ID, nil
		}
		lastErr = err
		// Reconcile via deterministic branch query in case of drop-after-process.
		if prs, qErr := p.cfg.PRClient.QueryByBranch(ctx, branch); qErr == nil && len(prs) > 0 {
			return prs[0].ID, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(30 * time.Millisecond):
		}
	}
	return "", fmt.Errorf("idempotent PR creation failed after retries: %w", lastErr)
}

func (p *DeliveryProxy) pushSnapshotToBareRemote(ctx context.Context, bareRemote, branch string, req DeliveryRequest) (string, error) {
	tmpRoot, err := os.MkdirTemp("", "harness-delivery-git-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpRoot)

	cloneDir := filepath.Join(tmpRoot, "repo")
	if err := runGit(ctx, tmpRoot, "clone", "-q", bareRemote, cloneDir); err != nil {
		return "", err
	}
	if err := runGit(ctx, cloneDir, "config", "user.name", "harness-delivery-proxy"); err != nil {
		return "", err
	}
	if err := runGit(ctx, cloneDir, "config", "user.email", "delivery-proxy@acme.local"); err != nil {
		return "", err
	}
	if err := runGit(ctx, cloneDir, "checkout", "-q", "-B", branch); err != nil {
		return "", err
	}

	// Clean working tree (preserving .git), then overlay verified CAS snapshot.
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
	if err := p.cfg.CAS.RestoreToNewDir(ctx, req.SnapshotSHA, snapDir); err != nil {
		return "", err
	}
	if err := copyDirContents(snapDir, cloneDir); err != nil {
		return "", err
	}

	if err := runGit(ctx, cloneDir, "add", "-A"); err != nil {
		return "", err
	}
	commitMsg := fmt.Sprintf("harness(%s): %s [epoch=%d artifact=%s]", req.ChangeSetID, req.RepoID, req.Epoch, req.ArtifactID)
	if err := runGit(ctx, cloneDir, "commit", "-q", "--allow-empty", "-m", commitMsg); err != nil {
		return "", err
	}
	shaOut, err := runGitOutput(ctx, cloneDir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	// Force-update the deterministic branch: safe because DeliveryProxy already
	// serialized and fenced on MySQL repo_nodes.epoch.
	if err := runGit(ctx, cloneDir, "push", "-q", "--force", "origin", "HEAD:refs/heads/"+branch); err != nil {
		return "", err
	}
	return strings.TrimSpace(shaOut), nil
}

// InitBareRemoteFromRepo creates a real local bare Git repository seeded with
// srcRepoDir's main branch and returns its HEAD commit SHA.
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

// ListBareRemoteBranches returns the branch names currently present on bareRemoteDir.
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

// LatestCommitMessageOnBranch reads the HEAD commit subject on branch in bareRemoteDir.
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
		return "", fmt.Errorf("git %v: %w (%s)", args, err, strings.TrimSpace(string(out)))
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
