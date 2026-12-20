package delivery_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/delivery"
	"github.com/secacy/agent-harness/internal/delivery/deliverytest"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

func TestLocalBareForge_LeaseOnRefConflictAndIdempotentPR(t *testing.T) {
	ctx := context.Background()
	ws, err := multirepo.MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	casStore, err := cas.NewLocalFSStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	remote := filepath.Join(t.TempDir(), "order-svc.git")
	baseSHA, err := delivery.InitBareRemoteFromRepo(ctx, ws.Repos[multirepo.RepoOrder], remote)
	if err != nil {
		t.Fatal(err)
	}

	prSrv := deliverytest.NewMockPRServer(func(attempt int64, _, _ string) deliverytest.PRFaultMode {
		if attempt == 1 {
			return deliverytest.PRFaultDropAfterProcess
		}
		return deliverytest.PRFaultNone
	})
	defer prSrv.Close()

	forge := &delivery.LocalBareForge{
		CAS:     casStore,
		Remotes: map[string]string{multirepo.RepoOrder: remote},
		PRs:     &deliverytest.MockPRClient{BaseURL: prSrv.URL()},
	}

	snap1, err := casStore.PutWorkspace(ctx, ws.Repos[multirepo.RepoOrder])
	if err != nil {
		t.Fatal(err)
	}
	branch := delivery.DeterministicBranch("cs-1", multirepo.RepoOrder)

	// 1. Initial push with expectedOldSHA="" succeeds (branch did not exist yet).
	sha1, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, "", baseSHA, snap1, "draft 1")
	if err != nil || sha1 == "" {
		t.Fatalf("initial PushBranch failed: sha=%q err=%v", sha1, err)
	}

	// 2. Idempotent retry of the EXACT SAME snapshot with stale expectedOldSHA=""
	// (simulating crash after PushBranch before EventDeliveryRecorded) succeeds cleanly!
	idemSHA, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, "", baseSHA, snap1, "draft 1 retry")
	if err != nil || idemSHA != sha1 {
		t.Fatalf("expected idempotent retry to return %s, got sha=%q err=%v", sha1, idemSHA, err)
	}

	// 3. Prepare a DIFFERENT snapshot; pushing it with stale expectedOldSHA="" or wrong SHA MUST fail with ErrRefConflict!
	readme := filepath.Join(ws.Repos[multirepo.RepoOrder], "NOTES.txt")
	if err := os.WriteFile(readme, []byte("updated\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	snap2, err := casStore.PutWorkspace(ctx, ws.Repos[multirepo.RepoOrder])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, "", baseSHA, snap2, "stale push"); !errors.Is(err, delivery.ErrRefConflict) {
		t.Fatalf("expected ErrRefConflict on stale empty lease for different tree, got %v", err)
	}
	if _, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, strings.Repeat("0", 40), baseSHA, snap2, "wrong sha"); !errors.Is(err, delivery.ErrRefConflict) {
		t.Fatalf("expected ErrRefConflict on mismatched expectedOldSHA, got %v", err)
	}

	// 4. Push with matching expectedOldSHA == sha1 succeeds cleanly!
	sha2, err := forge.PushBranch(ctx, multirepo.RepoOrder, branch, sha1, baseSHA, snap2, "release 2")
	if err != nil || sha2 == "" || sha2 == sha1 {
		t.Fatalf("second PushBranch with matching lease failed: sha2=%q err=%v", sha2, err)
	}

	// 4. EnsurePR survives PRFaultDropAfterProcess on attempt 1 with exactly 1 PR!
	pr, err := forge.EnsurePR(ctx, multirepo.RepoOrder, branch, "cs-1:order-svc", true, "draft PR", "body")
	if err != nil || pr.ID == "" {
		t.Fatalf("EnsurePR failed: %+v err=%v", pr, err)
	}
	if len(prSrv.PRs()) != 1 {
		t.Fatalf("expected exactly 1 PR after drop-after-process retry, got %d", len(prSrv.PRs()))
	}

	// 5. ClosePR + DeleteBranch cleans up cleanly.
	if err := forge.ClosePR(ctx, multirepo.RepoOrder, pr); err != nil {
		t.Fatal(err)
	}
	if err := forge.DeleteBranch(ctx, multirepo.RepoOrder, branch); err != nil {
		t.Fatal(err)
	}
	branches, err := delivery.ListBareRemoteBranches(ctx, remote)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range branches {
		if b == branch {
			t.Fatalf("expected branch %q to be deleted", branch)
		}
	}
}
