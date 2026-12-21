package delivery_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestGitHubForge_EndToEndRESTGraphQLAndIdempotentPush(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	casStore, err := cas.NewLocalFSStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	bareRemote := filepath.Join(t.TempDir(), "order-svc.git")
	baseSHA, err := delivery.InitBareRemoteFromRepo(ctx, ws.Repos[multirepo.RepoOrder], bareRemote)
	if err != nil {
		t.Fatal(err)
	}

	// Simulated GitHub REST + GraphQL API server verifying auth header, create, update,
	// GraphQL draft<->ready toggle, close, and ref delete.
	type prState struct {
		Number  int    `json:"number"`
		NodeID  string `json:"node_id"`
		HTMLURL string `json:"html_url"`
		Title   string `json:"title"`
		Body    string `json:"body"`
		Head    string `json:"-"`
		Draft   bool   `json:"draft"`
		State   string `json:"state"`
	}
	var (
		mu             sync.Mutex
		prs            = map[int]*prState{}
		nextNum        = 1
		deletedRefs    []string
		graphqlActions []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ghp_test_secret_token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/order-svc/pulls":
			head := r.URL.Query().Get("head")
			var out []prState
			for _, p := range prs {
				if p.State == "open" && "acme:"+p.Head == head {
					out = append(out, *p)
				}
			}
			_ = json.NewEncoder(w).Encode(out)

		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/order-svc/pulls":
			var req struct {
				Title string `json:"title"`
				Head  string `json:"head"`
				Base  string `json:"base"`
				Body  string `json:"body"`
				Draft bool   `json:"draft"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			p := &prState{
				Number:  nextNum,
				NodeID:  "PR_node_1",
				HTMLURL: "https://github.com/acme/order-svc/pull/1",
				Title:   req.Title,
				Body:    req.Body,
				Head:    req.Head,
				Draft:   req.Draft,
				State:   "open",
			}
			prs[nextNum] = p
			nextNum++
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(p)

		case r.Method == http.MethodPatch && r.URL.Path == "/repos/acme/order-svc/pulls/1":
			var req struct {
				Title string `json:"title"`
				Body  string `json:"body"`
				State string `json:"state"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			p := prs[1]
			if req.Title != "" {
				p.Title = req.Title
			}
			if req.Body != "" {
				p.Body = req.Body
			}
			if req.State != "" {
				p.State = req.State
			}
			_ = json.NewEncoder(w).Encode(p)

		case r.Method == http.MethodPost && r.URL.Path == "/graphql":
			var req struct {
				Query string `json:"query"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			p := prs[1]
			if strings.Contains(req.Query, "markPullRequestReadyForReview") {
				p.Draft = false
				graphqlActions = append(graphqlActions, "markReady")
			} else if strings.Contains(req.Query, "convertPullRequestToDraft") {
				p.Draft = true
				graphqlActions = append(graphqlActions, "convertToDraft")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{}})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/repos/acme/order-svc/git/refs/heads/"):
			deletedRefs = append(deletedRefs, strings.TrimPrefix(r.URL.Path, "/repos/acme/order-svc/git/refs/heads/"))
			w.WriteHeader(http.StatusNoContent)

		default:
			http.Error(w, "not found: "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	forge := &delivery.GitHubForge{
		APIBaseURL: srv.URL,
		Token:      "ghp_test_secret_token",
		CAS:        casStore,
		Repos: map[string]delivery.GitHubRepoConfig{
			multirepo.RepoOrder: {
				Owner:      "acme",
				Repo:       "order-svc",
				CloneURL:   bareRemote,
				BaseBranch: "main",
			},
		},
	}

	snap1, err := casStore.PutWorkspace(ctx, ws.Repos[multirepo.RepoOrder])
	if err != nil {
		t.Fatal(err)
	}
	branch := delivery.DeterministicBranch("cs-gh", multirepo.RepoOrder)

	// 0. InspectRemote before push -> BranchExists=false, OpenPR=nil.
	rem0, err := forge.InspectRemote(ctx, multirepo.RepoOrder, branch)
	if err != nil || rem0.BranchExists || rem0.OpenPR != nil {
		t.Fatalf("InspectRemote before push: %+v err=%v", rem0, err)
	}

	// 1. Initial push + idempotent retry with stale expectedOldSHA=""!
	sha1, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, "", baseSHA, snap1, "draft 1")
	if err != nil || sha1 == "" {
		t.Fatalf("PushBranch 1: sha=%q err=%v", sha1, err)
	}
	rem1, err := forge.InspectRemote(ctx, multirepo.RepoOrder, branch)
	if err != nil || !rem1.BranchExists || rem1.HeadSHA != sha1 || rem1.OpenPR != nil {
		t.Fatalf("InspectRemote after push: %+v err=%v", rem1, err)
	}
	idemSHA, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, "", baseSHA, snap1, "draft 1 retry")
	if err != nil || idemSHA != sha1 {
		t.Fatalf("idempotent PushBranch: got %q want %q err=%v", idemSHA, sha1, err)
	}

	// 2. Different tree with stale expectedOldSHA="" MUST fail with ErrRefConflict!
	_ = os.WriteFile(filepath.Join(ws.Repos[multirepo.RepoOrder], "CHANGE.txt"), []byte("v2\n"), 0o644)
	snap2, err := casStore.PutWorkspace(ctx, ws.Repos[multirepo.RepoOrder])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, "", baseSHA, snap2, "conflict"); !errors.Is(err, delivery.ErrRefConflict) {
		t.Fatalf("expected ErrRefConflict on conflicting tree, got %v", err)
	}

	// 3. Create Draft PR -> Promote to Ready (GraphQL markReady) -> Demote to Draft (GraphQL convertToDraft) -> Close + DeleteBranch!
	pr, err := forge.EnsurePR(ctx, multirepo.RepoOrder, branch, "k1", true, "Draft title", "Draft body")
	if err != nil || !pr.Draft || pr.ID != "1" || pr.URL == "" {
		t.Fatalf("EnsurePR(draft): %+v err=%v", pr, err)
	}
	prReady, err := forge.EnsurePR(ctx, multirepo.RepoOrder, branch, "k2", false, "Ready title", "Ready body")
	if err != nil || prReady.Draft {
		t.Fatalf("EnsurePR(ready): %+v err=%v", prReady, err)
	}
	prDemoted, err := forge.EnsurePR(ctx, multirepo.RepoOrder, branch, "k3", true, "Demoted title", "Demoted body")
	if err != nil || !prDemoted.Draft {
		t.Fatalf("EnsurePR(demote): %+v err=%v", prDemoted, err)
	}
	if err := forge.ClosePR(ctx, multirepo.RepoOrder, prDemoted); err != nil {
		t.Fatalf("ClosePR: %v", err)
	}
	if err := forge.DeleteBranch(ctx, multirepo.RepoOrder, branch); err != nil {
		t.Fatalf("DeleteBranch: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if prs[1].State != "closed" {
		t.Fatalf("expected PR closed, got %+v", prs[1])
	}
	if len(graphqlActions) != 2 || graphqlActions[0] != "markReady" || graphqlActions[1] != "convertToDraft" {
		t.Fatalf("unexpected GraphQL draft toggle sequence: %v", graphqlActions)
	}
	if len(deletedRefs) != 1 || deletedRefs[0] != branch {
		t.Fatalf("expected deleted ref %q, got %v", branch, deletedRefs)
	}
}
