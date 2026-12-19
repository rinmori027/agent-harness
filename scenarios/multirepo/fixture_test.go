package multirepo

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestBaselineFixtureBuildsAndPassesOffline(t *testing.T) {
	ws, err := MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatalf("MaterializeBaseline: %v", err)
	}
	workFile := filepath.Join(t.TempDir(), "go.work")
	dirs := make([]string, 0, len(AllRepos))
	for _, id := range AllRepos {
		dirs = append(dirs, ws.Repos[id])
	}
	if err := WriteGoWork(workFile, dirs); err != nil {
		t.Fatalf("WriteGoWork: %v", err)
	}

	for _, id := range AllRepos {
		cmd := exec.Command("go", "test", "-count=1", "./...")
		cmd.Dir = ws.Repos[id]
		cmd.Env = append(os.Environ(),
			"GOWORK="+workFile,
			"GOPROXY=off",
			"GOSUMDB=off",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("baseline repo %s failed offline go test: %v\n%s", id, err, string(out))
		}
	}
}

func TestV2UpstreamRevisionBuildsAndPassesOffline(t *testing.T) {
	ws, err := MaterializeBaseline(t.TempDir())
	if err != nil {
		t.Fatalf("MaterializeBaseline: %v", err)
	}
	if err := ApplyRevision(ws.Repos[RepoIDL], RevTenantUpgrade, RepoIDL); err != nil {
		t.Fatalf("ApplyRevision idl: %v", err)
	}
	if err := ApplyRevision(ws.Repos[RepoSDK], RevTenantUpgrade, RepoSDK); err != nil {
		t.Fatalf("ApplyRevision sdk: %v", err)
	}

	workFile := filepath.Join(t.TempDir(), "go.work")
	if err := WriteGoWork(workFile, []string{ws.Repos[RepoIDL], ws.Repos[RepoSDK]}); err != nil {
		t.Fatalf("WriteGoWork: %v", err)
	}
	for _, id := range []string{RepoIDL, RepoSDK} {
		cmd := exec.Command("go", "test", "-count=1", "./...")
		cmd.Dir = ws.Repos[id]
		cmd.Env = append(os.Environ(),
			"GOWORK="+workFile,
			"GOPROXY=off",
			"GOSUMDB=off",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("v2 upstream repo %s failed offline go test: %v\n%s", id, err, string(out))
		}
	}
}
