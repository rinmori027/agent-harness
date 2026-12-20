package gate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
)

// ErrWritableCacheInAcceptance is returned when an acceptance verification
// attempts to mount a writable GOCACHE directly.
var ErrWritableCacheInAcceptance = errors.New("writable persistent GOCACHE is forbidden in independent acceptance mode")

// OverlaySpec describes the target repository and its read-only upstream
// dependency snapshots to overlay via a host-generated go.work.
type OverlaySpec struct {
	TargetRepoID string
	TargetDir    string
	UpstreamDirs map[string]string // upstreamRepoID -> host directory
}

// OverlayOptions controls sandbox cache mounts and isolation.
type OverlayOptions struct {
	AcceptanceMode        bool
	DisableGoWork         bool
	GoCacheSeedDir        string
	PersistentGoCacheDir  string
	PersistentGoCacheRO   bool
	PersistentGoCacheMax  int64
	ReadOnlyGoModCacheDir string
	MaxOutputBytes        int
}

// PrepareOverlayRequest constructs an execution.Request with a host-generated
// read-only go.work overlaying TargetDir and UpstreamDirs without mutating any
// repository's go.mod. Caller must invoke cleanup after backend.Run returns.
func PrepareOverlayRequest(backend execution.Executor, spec OverlaySpec, args []string, opts OverlayOptions) (execution.Request, func(), error) {
	if backend == nil {
		return execution.Request{}, nil, errors.New("execution backend is required")
	}
	if strings.TrimSpace(spec.TargetRepoID) == "" || strings.TrimSpace(spec.TargetDir) == "" {
		return execution.Request{}, nil, errors.New("target repo ID and directory are required")
	}
	if len(args) == 0 {
		return execution.Request{}, nil, errors.New("command args are required")
	}
	if opts.AcceptanceMode && opts.PersistentGoCacheDir != "" && !opts.PersistentGoCacheRO {
		return execution.Request{}, nil, ErrWritableCacheInAcceptance
	}

	targetAbs, err := resolveRealDir(spec.TargetDir)
	if err != nil {
		return execution.Request{}, nil, fmt.Errorf("resolve target dir %s: %w", spec.TargetRepoID, err)
	}

	mounts, goWorkPath, tmpDir, err := prepareOverlayMounts(backend, spec.TargetRepoID, targetAbs, spec.UpstreamDirs, opts.DisableGoWork)
	if err != nil {
		return execution.Request{}, nil, err
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	req := execution.Request{
		Args:                      args,
		Directory:                 targetAbs,
		ReadOnlyMounts:            mounts,
		GoWorkFile:                goWorkPath,
		ReadOnlyGoModCacheDir:     opts.ReadOnlyGoModCacheDir,
		GoCacheSeedDir:            opts.GoCacheSeedDir,
		PersistentGoCacheDir:      opts.PersistentGoCacheDir,
		PersistentGoCacheReadOnly: opts.PersistentGoCacheRO,
		PersistentGoCacheMaxBytes: opts.PersistentGoCacheMax,
		MaxBytes:                  opts.MaxOutputBytes,
	}
	if backend.Info().Kind != execution.KindDocker {
		if opts.GoCacheSeedDir != "" {
			req.CacheDir = opts.GoCacheSeedDir
		} else {
			req.CacheDir = filepath.Join(tmpDir, "local-cache")
		}
	}
	return req, cleanup, nil
}

// PrepareOverlaySessionSpec constructs an execution.SessionSpec for a
// long-lived sandbox session over an overlay workspace.
func PrepareOverlaySessionSpec(backend execution.Executor, spec OverlaySpec, opts OverlayOptions) (execution.SessionSpec, func(), error) {
	if backend == nil {
		return execution.SessionSpec{}, nil, errors.New("execution backend is required")
	}
	targetAbs, err := resolveRealDir(spec.TargetDir)
	if err != nil {
		return execution.SessionSpec{}, nil, fmt.Errorf("resolve target dir %s: %w", spec.TargetRepoID, err)
	}
	mounts, goWorkPath, tmpDir, err := prepareOverlayMounts(backend, spec.TargetRepoID, targetAbs, spec.UpstreamDirs, opts.DisableGoWork)
	if err != nil {
		return execution.SessionSpec{}, nil, err
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }
	ss := execution.SessionSpec{
		Directory:             targetAbs,
		ReadOnlyMounts:        mounts,
		GoWorkFile:            goWorkPath,
		ReadOnlyGoModCacheDir: opts.ReadOnlyGoModCacheDir,
		GoCacheSeedDir:        opts.GoCacheSeedDir,
	}
	if backend.Info().Kind != execution.KindDocker {
		if opts.GoCacheSeedDir != "" {
			ss.CacheDir = opts.GoCacheSeedDir
		} else {
			ss.CacheDir = filepath.Join(tmpDir, "local-cache")
		}
	}
	return ss, cleanup, nil
}

// WarmBaselineGoCache populates seedDir with a trusted compilation of the
// baseline repository and its upstreams so subsequent isolated containers get
// warm stdlib + dependency compilation without ever writing back to seedDir.
func WarmBaselineGoCache(ctx context.Context, backend execution.Executor, spec OverlaySpec, seedDir, readOnlyGoModCacheDir string) error {
	if backend == nil {
		return errors.New("execution backend is required")
	}
	if err := os.MkdirAll(seedDir, 0o777); err != nil {
		return fmt.Errorf("create seed cache dir: %w", err)
	}
	// Run `go test -vet=all -run=^$ ./...` to compile stdlib, vet, and test
	// harness packages without relying on test assertions passing.
	req, cleanup, err := PrepareOverlayRequest(backend, spec, []string{"go", "test", "-vet=all", "-run=^$", "./..."}, OverlayOptions{
		AcceptanceMode:        false,
		PersistentGoCacheDir:  seedDir,
		PersistentGoCacheRO:   false,
		ReadOnlyGoModCacheDir: readOnlyGoModCacheDir,
	})
	if err != nil {
		return err
	}
	defer cleanup()
	if backend.Info().Kind != execution.KindDocker {
		req.CacheDir = seedDir
	}
	res, err := backend.Run(ctx, req)
	if err != nil {
		return fmt.Errorf("warm baseline gocache: %w", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("warm baseline gocache exited %d: %s", res.ExitCode, strings.TrimSpace(string(combineOutput(res.Stdout, res.Stderr))))
	}
	return nil
}

func prepareOverlayMounts(backend execution.Executor, targetRepoID, targetAbs string, upstreamDirs map[string]string, disableGoWork bool) ([]execution.ReadOnlyMount, string, string, error) {
	mounts := make([]execution.ReadOnlyMount, 0, 1+len(upstreamDirs))
	mounts = append(mounts, execution.ReadOnlyMount{Name: targetRepoID, HostDir: targetAbs})
	if !disableGoWork {
		upIDs := make([]string, 0, len(upstreamDirs))
		for id := range upstreamDirs {
			if id == "" || id == targetRepoID {
				return nil, "", "", fmt.Errorf("invalid upstream repo ID %q", id)
			}
			upIDs = append(upIDs, id)
		}
		slices.Sort(upIDs)
		for _, id := range upIDs {
			upAbs, err := resolveRealDir(upstreamDirs[id])
			if err != nil {
				return nil, "", "", fmt.Errorf("resolve upstream dir %s: %w", id, err)
			}
			mounts = append(mounts, execution.ReadOnlyMount{Name: id, HostDir: upAbs})
		}
	}

	tmpDir, err := os.MkdirTemp("", "harness-overlay-*")
	if err != nil {
		return nil, "", "", err
	}

	isDocker := backend.Info().Kind == execution.KindDocker
	goWorkPath := ""
	if !disableGoWork {
		var workDirs []string
		for _, m := range mounts {
			if isDocker {
				workDirs = append(workDirs, "/workspace/"+m.Name)
			} else {
				workDirs = append(workDirs, m.HostDir)
			}
		}
		goWorkPath = filepath.Join(tmpDir, "go.work")
		if err := writeOverlayGoWork(goWorkPath, workDirs); err != nil {
			_ = os.RemoveAll(tmpDir)
			return nil, "", "", err
		}
	}
	return mounts, goWorkPath, tmpDir, nil
}

func writeOverlayGoWork(path string, moduleDirs []string) error {
	var b strings.Builder
	b.WriteString("go 1.25.0\n\nuse (\n")
	for _, d := range moduleDirs {
		b.WriteString("\t")
		b.WriteString(d)
		b.WriteString("\n")
	}
	b.WriteString(")\n")
	return os.WriteFile(path, []byte(b.String()), 0o444)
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

func mountPrefixFor(backend execution.Executor, targetRepoID, targetDir string) string {
	if backend.Info().Kind == execution.KindDocker {
		return "/workspace/" + targetRepoID + "/"
	}
	if resolved, err := resolveRealDir(targetDir); err == nil {
		return resolved + string(filepath.Separator)
	}
	return ""
}
