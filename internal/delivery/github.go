package delivery

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/cas"
)

const DefaultGitHubAPIBaseURL = "https://api.github.com"

// GitHubRepoConfig identifies one GitHub repository target.
type GitHubRepoConfig struct {
	Owner      string `json:"owner"`
	Repo       string `json:"repo"`
	CloneURL   string `json:"clone_url,omitempty"`   // defaults to https://github.com/{owner}/{repo}.git
	BaseBranch string `json:"base_branch,omitempty"` // defaults to "main"
}

// GitHubForge implements Forge against the GitHub REST + GraphQL APIs and real
// Git remotes using only the Go standard library and git CLI.
//
// Security notes:
//   - Token is passed via git -c http.extraHeader (never written into .git/config
//     or embedded in URLs) and stripped from any returned error messages.
//   - PushBranch enforces --force-with-lease=refs/heads/<branch>:<expectedOldSHA>
//     with idempotent tree-match recovery if a prior push succeeded before commit.
type GitHubForge struct {
	APIBaseURL string
	GraphQLURL string
	Token      string
	Repos      map[string]GitHubRepoConfig
	CAS        *cas.LocalFSStore
	HTTPClient *http.Client
}

var _ Forge = (*GitHubForge)(nil)

func (g *GitHubForge) apiBase() string {
	b := strings.TrimRight(strings.TrimSpace(g.APIBaseURL), "/")
	if b == "" {
		return DefaultGitHubAPIBaseURL
	}
	return b
}

func (g *GitHubForge) graphqlURL() string {
	if u := strings.TrimSpace(g.GraphQLURL); u != "" {
		return u
	}
	return g.apiBase() + "/graphql"
}

func (g *GitHubForge) client() *http.Client {
	if g.HTTPClient != nil {
		return g.HTTPClient
	}
	return &http.Client{Timeout: 30 * time.Second}
}

func (g *GitHubForge) repoCfg(repoID string) (GitHubRepoConfig, error) {
	cfg, ok := g.Repos[repoID]
	if !ok {
		return GitHubRepoConfig{}, fmt.Errorf("no GitHub repository configured for %q", repoID)
	}
	if strings.TrimSpace(cfg.Owner) == "" || strings.TrimSpace(cfg.Repo) == "" {
		return GitHubRepoConfig{}, fmt.Errorf("github repo %q requires non-empty owner and repo", repoID)
	}
	if strings.TrimSpace(cfg.BaseBranch) == "" {
		cfg.BaseBranch = "main"
	}
	if strings.TrimSpace(cfg.CloneURL) == "" {
		cfg.CloneURL = fmt.Sprintf("https://github.com/%s/%s.git", cfg.Owner, cfg.Repo)
	}
	return cfg, nil
}

// InspectRemote queries live remote ground truth: checks refs/heads/<branch>
// via git ls-remote and queries GitHub REST for any open PR matching branch.
func (g *GitHubForge) InspectRemote(ctx context.Context, repo, branch string) (RemoteBranchState, error) {
	cfg, err := g.repoCfg(repo)
	if err != nil {
		return RemoteBranchState{}, err
	}
	var st RemoteBranchState
	tmpDir, err := os.MkdirTemp("", "harness-gh-ls-*")
	if err != nil {
		return RemoteBranchState{}, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	if out, err := g.runGit(ctx, tmpDir, "ls-remote", "--heads", cfg.CloneURL, "refs/heads/"+branch); err != nil {
		return RemoteBranchState{}, fmt.Errorf("git ls-remote %s: %w", repo, err)
	} else if fields := strings.Fields(strings.TrimSpace(out)); len(fields) >= 1 {
		st.BranchExists = true
		st.HeadSHA = fields[0]
	}

	existing, err := g.listOpenPRs(ctx, cfg, branch)
	if err != nil {
		return RemoteBranchState{}, err
	}
	if len(existing) > 0 {
		pr := existing[0]
		st.OpenPR = &PRRef{
			ID:     strconv.Itoa(pr.Number),
			URL:    pr.HTMLURL,
			Branch: branch,
			Draft:  pr.Draft,
			Closed: pr.State == "closed",
		}
	}
	return st, nil
}

// PushBranch commits CAS snapshotSHA rooted at baseCommit and pushes to
// refs/heads/<branch> with --force-with-lease=<ref>:<expectedOldSHA>.
// If the remote branch already matches the exact target tree (and baseCommit),
// PushBranch returns the existing remote commit SHA idempotently.
func (g *GitHubForge) PushBranch(ctx context.Context, repo, branch, expectedOldSHA, baseCommit, snapshotSHA, commitMsg string) (string, error) {
	if g.CAS == nil {
		return "", errors.New("GitHubForge requires CAS store")
	}
	cfg, err := g.repoCfg(repo)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(branch) == "" || strings.TrimSpace(snapshotSHA) == "" {
		return "", errors.New("branch and snapshotSHA are required")
	}

	tmpRoot, err := os.MkdirTemp("", "harness-gh-git-*")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	cloneDir := filepath.Join(tmpRoot, "repo")
	// Prefer blobless partial clone (--filter=blob:none --no-checkout) to avoid
	// downloading full repository history/blobs; fall back to --no-checkout if
	// the remote server does not advertise partial-clone filtering.
	if _, err := g.runGit(ctx, tmpRoot, "clone", "--filter=blob:none", "--no-checkout", "-q", cfg.CloneURL, cloneDir); err != nil {
		_ = os.RemoveAll(cloneDir)
		if _, err2 := g.runGit(ctx, tmpRoot, "clone", "--no-checkout", "-q", cfg.CloneURL, cloneDir); err2 != nil {
			return "", fmt.Errorf("git clone %s: %w", repo, err2)
		}
	}
	if _, err := g.runGit(ctx, cloneDir, "config", "user.name", "agent-harness"); err != nil {
		return "", err
	}
	if _, err := g.runGit(ctx, cloneDir, "config", "user.email", "harness@users.noreply.github.com"); err != nil {
		return "", err
	}

	if strings.TrimSpace(baseCommit) != "" {
		if _, err := g.runGit(ctx, cloneDir, "checkout", "-q", "-B", branch, baseCommit); err != nil {
			return "", fmt.Errorf("checkout base_commit %s: %w", baseCommit, err)
		}
	} else {
		if _, err := g.runGit(ctx, cloneDir, "checkout", "-q", "-B", branch); err != nil {
			return "", err
		}
	}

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
	if err := g.CAS.RestoreToNewDir(ctx, snapshotSHA, snapDir); err != nil {
		return "", err
	}
	if err := copyDirContents(snapDir, cloneDir); err != nil {
		return "", err
	}
	if _, err := g.runGit(ctx, cloneDir, "add", "-A"); err != nil {
		return "", err
	}
	if strings.TrimSpace(commitMsg) == "" {
		commitMsg = fmt.Sprintf("harness: update %s", repo)
	}
	if _, err := g.runGit(ctx, cloneDir, "commit", "-q", "--allow-empty", "-m", commitMsg); err != nil {
		return "", err
	}
	newSHA, err := g.runGit(ctx, cloneDir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	newSHA = strings.TrimSpace(newSHA)
	newTree, err := g.runGit(ctx, cloneDir, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return "", err
	}
	newTree = strings.TrimSpace(newTree)

	// Idempotent check: fetch existing remote branch if present and compare tree + parent.
	if lsOut, err := g.runGit(ctx, cloneDir, "ls-remote", "--heads", "origin", branch); err == nil && strings.TrimSpace(lsOut) != "" {
		fields := strings.Fields(strings.TrimSpace(lsOut))
		if len(fields) >= 1 {
			remoteSHA := fields[0]
			if _, fErr := g.runGit(ctx, cloneDir, "fetch", "-q", "origin", "refs/heads/"+branch); fErr == nil {
				if remoteTree, tErr := g.runGit(ctx, cloneDir, "rev-parse", remoteSHA+"^{tree}"); tErr == nil && strings.TrimSpace(remoteTree) == newTree {
					parentMatches := strings.TrimSpace(baseCommit) == ""
					if !parentMatches {
						if pOut, pErr := g.runGit(ctx, cloneDir, "rev-parse", remoteSHA+"^"); pErr == nil && strings.TrimSpace(pOut) == strings.TrimSpace(baseCommit) {
							parentMatches = true
						}
					}
					if parentMatches {
						return remoteSHA, nil
					}
				}
			}
		}
	}

	leaseArg := fmt.Sprintf("--force-with-lease=refs/heads/%s:%s", branch, expectedOldSHA)
	if out, err := g.runGit(ctx, cloneDir, "push", leaseArg, "origin", "HEAD:refs/heads/"+branch); err != nil {
		lower := strings.ToLower(out + " " + err.Error())
		if strings.Contains(lower, "stale info") || strings.Contains(lower, "rejected") || strings.Contains(lower, "non-fast-forward") {
			return "", fmt.Errorf("%w: %s", ErrRefConflict, strings.TrimSpace(out))
		}
		return "", err
	}
	return newSHA, nil
}

// DeleteBranch deletes refs/heads/<branch> via the GitHub Git Refs API (idempotent on 404/422).
func (g *GitHubForge) DeleteBranch(ctx context.Context, repo, branch string) error {
	cfg, err := g.repoCfg(repo)
	if err != nil {
		return err
	}
	if strings.TrimSpace(branch) == "" {
		return nil
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/git/refs/heads/%s",
		g.apiBase(), url.PathEscape(cfg.Owner), url.PathEscape(cfg.Repo), escapeRefPath(branch))
	status, body, err := g.doJSON(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return err
	}
	if status == http.StatusNoContent || status == http.StatusOK || status == http.StatusNotFound || status == http.StatusUnprocessableEntity {
		return nil
	}
	return fmt.Errorf("github delete ref %s/%s@%s: HTTP %d: %s", cfg.Owner, cfg.Repo, branch, status, truncateBody(body))
}

type ghPullRequest struct {
	Number  int    `json:"number"`
	NodeID  string `json:"node_id"`
	HTMLURL string `json:"html_url"`
	Draft   bool   `json:"draft"`
	State   string `json:"state"`
}

func (g *GitHubForge) listOpenPRs(ctx context.Context, cfg GitHubRepoConfig, branch string) ([]ghPullRequest, error) {
	listURL := fmt.Sprintf("%s/repos/%s/%s/pulls?head=%s&state=open",
		g.apiBase(), url.PathEscape(cfg.Owner), url.PathEscape(cfg.Repo),
		url.QueryEscape(cfg.Owner+":"+branch))
	status, raw, err := g.doJSON(ctx, http.MethodGet, listURL, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("github list PRs: HTTP %d: %s", status, truncateBody(raw))
	}
	var existing []ghPullRequest
	if err := json.Unmarshal(raw, &existing); err != nil {
		return nil, fmt.Errorf("decode github PR list: %w", err)
	}
	return existing, nil
}

// EnsurePR creates or updates the open Pull Request for branch and synchronizes
// its draft/ready status (using GitHub GraphQL mutations when toggling draft↔ready,
// with graceful fallback to a [DRAFT]-prefixed PR if a private repo plan rejects draft=true with HTTP 422).
func (g *GitHubForge) EnsurePR(ctx context.Context, repo, branch, _ string, draft bool, title, body string) (PRRef, error) {
	cfg, err := g.repoCfg(repo)
	if err != nil {
		return PRRef{}, err
	}
	existing, err := g.listOpenPRs(ctx, cfg, branch)
	if err != nil {
		return PRRef{}, err
	}

	var pr ghPullRequest
	if len(existing) == 0 {
		createURL := fmt.Sprintf("%s/repos/%s/%s/pulls", g.apiBase(), url.PathEscape(cfg.Owner), url.PathEscape(cfg.Repo))
		payload := map[string]any{
			"title": title,
			"head":  branch,
			"base":  cfg.BaseBranch,
			"body":  body,
			"draft": draft,
		}
		st, respBody, err := g.doJSON(ctx, http.MethodPost, createURL, payload)
		if err != nil {
			return PRRef{}, err
		}
		// Private repos on restricted GitHub plans may return HTTP 422 when draft=true.
		if st == http.StatusUnprocessableEntity && draft && strings.Contains(strings.ToLower(string(respBody)), "draft") {
			fallbackTitle := title
			if !strings.HasPrefix(strings.ToUpper(fallbackTitle), "[DRAFT]") {
				fallbackTitle = "[DRAFT] " + fallbackTitle
			}
			payload["draft"] = false
			payload["title"] = fallbackTitle
			st, respBody, err = g.doJSON(ctx, http.MethodPost, createURL, payload)
			if err != nil {
				return PRRef{}, err
			}
		}
		if st != http.StatusCreated && st != http.StatusOK {
			return PRRef{}, fmt.Errorf("github create PR: HTTP %d: %s", st, truncateBody(respBody))
		}
		if err := json.Unmarshal(respBody, &pr); err != nil {
			return PRRef{}, fmt.Errorf("decode created PR: %w", err)
		}
	} else {
		pr = existing[0]
		patchURL := fmt.Sprintf("%s/repos/%s/%s/pulls/%d",
			g.apiBase(), url.PathEscape(cfg.Owner), url.PathEscape(cfg.Repo), pr.Number)
		st, respBody, err := g.doJSON(ctx, http.MethodPatch, patchURL, map[string]any{
			"title": title,
			"body":  body,
		})
		if err != nil {
			return PRRef{}, err
		}
		if st != http.StatusOK {
			return PRRef{}, fmt.Errorf("github update PR #%d: HTTP %d: %s", pr.Number, st, truncateBody(respBody))
		}
		_ = json.Unmarshal(respBody, &pr)

		// Toggle draft <-> ready via GitHub GraphQL mutation if state differs!
		if pr.Draft != draft {
			if err := g.setPRDraftState(ctx, pr.NodeID, draft); err != nil {
				return PRRef{}, fmt.Errorf("github toggle PR #%d draft=%v: %w", pr.Number, draft, err)
			}
			pr.Draft = draft
		}
	}

	return PRRef{
		ID:     strconv.Itoa(pr.Number),
		URL:    pr.HTMLURL,
		Branch: branch,
		Draft:  pr.Draft,
		Closed: pr.State == "closed",
	}, nil
}

// ClosePR closes an open GitHub Pull Request idempotently.
func (g *GitHubForge) ClosePR(ctx context.Context, repo string, pr PRRef) error {
	cfg, err := g.repoCfg(repo)
	if err != nil {
		return err
	}
	if strings.TrimSpace(pr.ID) == "" {
		return nil
	}
	patchURL := fmt.Sprintf("%s/repos/%s/%s/pulls/%s",
		g.apiBase(), url.PathEscape(cfg.Owner), url.PathEscape(cfg.Repo), url.PathEscape(pr.ID))
	status, raw, err := g.doJSON(ctx, http.MethodPatch, patchURL, map[string]any{"state": "closed"})
	if err != nil {
		return err
	}
	if status == http.StatusOK || status == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("github close PR #%s: HTTP %d: %s", pr.ID, status, truncateBody(raw))
}

func (g *GitHubForge) setPRDraftState(ctx context.Context, nodeID string, draft bool) error {
	if strings.TrimSpace(nodeID) == "" {
		return errors.New("PR node_id is required to toggle draft state")
	}
	mutation := `mutation($id: ID!) { markPullRequestReadyForReview(input: {pullRequestId: $id}) { pullRequest { isDraft } } }`
	if draft {
		mutation = `mutation($id: ID!) { convertPullRequestToDraft(input: {pullRequestId: $id}) { pullRequest { isDraft } } }`
	}
	status, raw, err := g.doJSON(ctx, http.MethodPost, g.graphqlURL(), map[string]any{
		"query":     mutation,
		"variables": map[string]any{"id": nodeID},
	})
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("graphql HTTP %d: %s", status, truncateBody(raw))
	}
	var resp struct {
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if json.Unmarshal(raw, &resp) == nil && len(resp.Errors) > 0 {
		return fmt.Errorf("graphql error: %s", resp.Errors[0].Message)
	}
	return nil
}

func (g *GitHubForge) doJSON(ctx context.Context, method, endpoint string, body any) (int, []byte, error) {
	var rawBody []byte
	if body != nil {
		var err error
		rawBody, err = json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
	}
	for attempt := 0; attempt < 2; attempt++ {
		var r io.Reader
		if rawBody != nil {
			r = bytes.NewReader(rawBody)
		}
		req, err := http.NewRequestWithContext(ctx, method, endpoint, r)
		if err != nil {
			return 0, nil, err
		}
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
		if rawBody != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if tok := strings.TrimSpace(g.Token); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := g.client().Do(req)
		if err != nil {
			return 0, nil, err
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		retryAfter := resp.Header.Get("Retry-After")
		_ = resp.Body.Close()
		if readErr != nil {
			return resp.StatusCode, nil, readErr
		}
		// Respect GitHub HTTP 429 / secondary rate-limit Retry-After (bounded wait).
		if attempt == 0 && (resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode == http.StatusForbidden && retryAfter != "")) {
			wait := 2 * time.Second
			if secs, pErr := strconv.Atoi(strings.TrimSpace(retryAfter)); pErr == nil && secs > 0 {
				wait = min(15*time.Second, time.Duration(secs)*time.Second)
			}
			select {
			case <-ctx.Done():
				return resp.StatusCode, data, ctx.Err()
			case <-time.After(wait):
				continue
			}
		}
		return resp.StatusCode, data, nil
	}
	return 0, nil, errors.New("unreachable")
}

func (g *GitHubForge) runGit(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	tok := strings.TrimSpace(g.Token)
	basicAuth := ""
	if tok != "" {
		// Pass Git-over-HTTPS Basic auth (x-access-token:<tok>) strictly via
		// GIT_CONFIG_* environment variables — NEVER via command-line args
		// (which are visible to other local processes via ps / /proc/cmdline).
		basicAuth = base64.StdEncoding.EncodeToString([]byte("x-access-token:" + tok))
		env = append(env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http.extraHeader",
			"GIT_CONFIG_VALUE_0=Authorization: Basic "+basicAuth,
		)
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	text := string(out)
	if tok != "" {
		text = strings.ReplaceAll(text, tok, "[REDACTED]")
		text = strings.ReplaceAll(text, basicAuth, "[REDACTED]")
	}
	if err != nil {
		return text, fmt.Errorf("git %v: %w (%s)", args, err, strings.TrimSpace(text))
	}
	return text, nil
}

func escapeRefPath(branch string) string {
	parts := strings.Split(branch, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

func truncateBody(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 300 {
		return s[:300] + "..."
	}
	return s
}
