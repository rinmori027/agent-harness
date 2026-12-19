// Package verifier implements independent multi-repo verification:
// read-only upstream overlay with host-generated go.work, patch purity and
// protected-path tamper checks, structured Go build/vet/test diagnostic
// extraction, and evidence-bound quality verdicts.
package verifier

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
)

// ErrWritableCacheInAcceptance is returned when an acceptance verification
// attempts to mount a writable GOCACHE (preventing generation->acceptance cache
// poisoning).
var ErrWritableCacheInAcceptance = errors.New("writable persistent GOCACHE is forbidden in independent acceptance mode")

// OverlaySpec describes the target repository and its read-only upstream
// dependency snapshots to overlay via go.work.
type OverlaySpec struct {
	TargetRepoID string
	TargetDir    string
	UpstreamDirs map[string]string // upstreamRepoID -> host directory
}

// OverlayOptions controls sandbox cache mounts and phase isolation.
type OverlayOptions struct {
	// AcceptanceMode enforces strict isolation: any PersistentGoCacheDir MUST have
	// PersistentGoCacheReadOnly=true (otherwise ErrWritableCacheInAcceptance).
	AcceptanceMode bool
	// DisableGoWork forces GOWORK=off and skips mounting UpstreamDirs, verifying
	// that the target repository builds and passes tests strictly from its own
	// go.mod + ReadOnlyGoModCacheDir (release/CI verification mode).
	DisableGoWork             bool
	PersistentGoCacheDir      string
	PersistentGoCacheReadOnly bool
	PersistentGoCacheMaxBytes int64
	ReadOnlyGoModCacheDir     string
	MaxOutputBytes            int
	Owner                     *execution.ResourceOwner
}

// PrepareOverlayRequest constructs an execution.Request with a host-generated
// temporary go.work overlaying TargetDir and all UpstreamDirs without modifying
// any repository's go.mod. Caller must invoke cleanup after backend.Run returns.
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
	if opts.AcceptanceMode && opts.PersistentGoCacheDir != "" && !opts.PersistentGoCacheReadOnly {
		return execution.Request{}, nil, ErrWritableCacheInAcceptance
	}

	targetAbs, err := resolveRealDir(spec.TargetDir)
	if err != nil {
		return execution.Request{}, nil, fmt.Errorf("resolve target dir %s: %w", spec.TargetRepoID, err)
	}

	mounts := make([]execution.ReadOnlyMount, 0, 1+len(spec.UpstreamDirs))
	mounts = append(mounts, execution.ReadOnlyMount{Name: spec.TargetRepoID, HostDir: targetAbs})
	if !opts.DisableGoWork {
		upIDs := make([]string, 0, len(spec.UpstreamDirs))
		for id := range spec.UpstreamDirs {
			if id == "" || id == spec.TargetRepoID {
				return execution.Request{}, nil, fmt.Errorf("invalid upstream repo ID %q", id)
			}
			upIDs = append(upIDs, id)
		}
		slices.Sort(upIDs)
		for _, id := range upIDs {
			upAbs, err := resolveRealDir(spec.UpstreamDirs[id])
			if err != nil {
				return execution.Request{}, nil, fmt.Errorf("resolve upstream dir %s: %w", id, err)
			}
			mounts = append(mounts, execution.ReadOnlyMount{Name: id, HostDir: upAbs})
		}
	}

	tmpDir, err := os.MkdirTemp("", "harness-overlay-*")
	if err != nil {
		return execution.Request{}, nil, err
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	isDocker := backend.Info().Kind == execution.KindDocker
	goWorkPath := ""
	if !opts.DisableGoWork {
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
			cleanup()
			return execution.Request{}, nil, err
		}
	}

	req := execution.Request{
		Args:                      args,
		Directory:                 targetAbs,
		ReadOnlyMounts:            mounts,
		GoWorkFile:                goWorkPath,
		ReadOnlyGoModCacheDir:     opts.ReadOnlyGoModCacheDir,
		PersistentGoCacheDir:      opts.PersistentGoCacheDir,
		PersistentGoCacheReadOnly: opts.PersistentGoCacheReadOnly,
		PersistentGoCacheMaxBytes: opts.PersistentGoCacheMaxBytes,
		MaxBytes:                  opts.MaxOutputBytes,
		Owner:                     opts.Owner,
	}
	if !isDocker {
		req.CacheDir = filepath.Join(tmpDir, "local-cache")
	}
	return req, cleanup, nil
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
