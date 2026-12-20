package execution

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Session represents a long-lived sandbox container (or local execution scope)
// that reuses one warm /tmp/go-cache across multiple Exec calls while keeping
// the workspace mounted read-only and network disabled.
type Session interface {
	Exec(ctx context.Context, args []string, maxBytes int) (Result, error)
	Close(ctx context.Context) error
	Info() Info
}

// SessionSpec configures a long-lived sandbox Session.
type SessionSpec struct {
	Directory             string
	ReadOnlyDirs          []string
	ReadOnlyMounts        []ReadOnlyMount
	GoWorkFile            string
	ReadOnlyGoModCacheDir string
	GoCacheSeedDir        string
	CacheDir              string // local backend only
}

// OpenSession creates a persistent Session for the given Executor.
// For *Docker, this starts one hardened long-lived container (`sleep infinity`)
// with optional read-only GoCacheSeedDir copied once into container tmpfs
// `/tmp/go-cache`, then executes subsequent commands via `docker exec`.
// For Local, each Exec delegates to Local.Run reusing CacheDir.
func OpenSession(ctx context.Context, backend Executor, spec SessionSpec) (Session, error) {
	if backend == nil {
		return nil, errors.New("execution backend is required")
	}
	if d, ok := backend.(*Docker); ok {
		return d.openSession(ctx, spec)
	}
	return &localSession{backend: backend, spec: spec}, nil
}

type localSession struct {
	backend Executor
	spec    SessionSpec
}

func (s *localSession) Exec(ctx context.Context, args []string, maxBytes int) (Result, error) {
	return s.backend.Run(ctx, Request{
		Args:                  args,
		Directory:             s.spec.Directory,
		ReadOnlyDirs:          s.spec.ReadOnlyDirs,
		ReadOnlyMounts:        s.spec.ReadOnlyMounts,
		GoWorkFile:            s.spec.GoWorkFile,
		ReadOnlyGoModCacheDir: s.spec.ReadOnlyGoModCacheDir,
		CacheDir:              s.spec.CacheDir,
		MaxBytes:              maxBytes,
	})
}

func (s *localSession) Close(context.Context) error { return nil }
func (s *localSession) Info() Info                  { return s.backend.Info() }

type dockerSession struct {
	docker      *Docker
	name        string
	containerID string
	envArgs     []string
	workdir     string
	mu          sync.Mutex
	closed      bool
}

func (d *Docker) openSession(ctx context.Context, spec SessionSpec) (Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Reuse createArgs validation & mount construction by building a template
	// request whose entrypoint runs sleep infinity. Note we do NOT pass
	// GoCacheSeedDir to createArgs here because openSession copies the seed
	// synchronously via Exec after start (avoiding any race between container
	// startup and the first Exec).
	tmplReq := Request{
		Args:                  []string{"/bin/sh", "-c", "sleep infinity"},
		Directory:             spec.Directory,
		ReadOnlyDirs:          spec.ReadOnlyDirs,
		ReadOnlyMounts:        spec.ReadOnlyMounts,
		GoWorkFile:            spec.GoWorkFile,
		ReadOnlyGoModCacheDir: spec.ReadOnlyGoModCacheDir,
	}
	createArgs, err := d.createArgs(tmplReq)
	if err != nil {
		return nil, err
	}
	if spec.GoCacheSeedDir != "" {
		allMounted := append([]string(nil), spec.ReadOnlyDirs...)
		for _, m := range spec.ReadOnlyMounts {
			allMounted = append(allMounted, m.HostDir)
		}
		seedSource, err := prepareReadOnlyDirMount(spec.GoCacheSeedDir, allMounted, spec.Directory)
		if err != nil {
			return nil, fmt.Errorf("go cache seed dir: %w", err)
		}
		// Prepend the read-only seed mount right before the rest of createArgs.
		createArgs = append([]string{"--mount", "type=bind,source=" + seedSource + ",target=" + GoCacheSeedMountTarget + ",readonly"}, createArgs...)
	}

	// Extract --workdir and env vars from createArgs for docker exec.
	workdir := ""
	goWorkEnv := "GOWORK=off"
	goModCacheEnv := "GOMODCACHE=/tmp/modules"
	for i := 0; i < len(createArgs)-1; i++ {
		if createArgs[i] == "--workdir" {
			workdir = createArgs[i+1]
		}
		if strings.HasPrefix(createArgs[i], "GOWORK=") {
			goWorkEnv = createArgs[i]
		}
		if strings.HasPrefix(createArgs[i], "GOMODCACHE=") {
			goModCacheEnv = createArgs[i]
		}
	}

	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, err
	}
	name := "harness-sess-" + hex.EncodeToString(random[:])

	create := append([]string{"create", "--name", name, "--label", "agent-harness.execution=true", "--label", "agent-harness.session=true"}, createArgs...)
	data, err := d.control(ctx, create...)
	if err != nil {
		return nil, fmt.Errorf("create sandbox session container: %w", err)
	}
	cid := strings.TrimSpace(string(data))

	if _, err := d.control(ctx, "start", name); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_, _ = d.control(cleanupCtx, "rm", "--force", "--volumes", name)
		return nil, fmt.Errorf("start sandbox session container: %w", err)
	}

	envArgs := []string{
		"PATH=/usr/local/go/bin:/usr/bin:/bin",
		"HOME=/tmp",
		"TMPDIR=/tmp",
		"GOCACHE=/tmp/go-cache",
		goModCacheEnv,
		"GOPATH=/tmp/gopath",
		"GOPROXY=off",
		"GOSUMDB=off",
		goWorkEnv,
		"GOENV=off",
		"GOTOOLCHAIN=local",
		"GOFLAGS=-mod=readonly",
		"GOTELEMETRY=off",
		"CGO_ENABLED=0",
		"GOMAXPROCS=" + strconv.Itoa(d.info.CPUs),
	}

	sess := &dockerSession{
		docker:      d,
		name:        name,
		containerID: cid,
		envArgs:     envArgs,
		workdir:     workdir,
	}

	// If GoCacheSeedDir was provided, synchronize until the seed copy finishes
	// (we actually do it synchronously right here via exec if needed, or even
	// cleaner: check inside a quick exec before returning so first Exec sees full seed).
	if spec.GoCacheSeedDir != "" {
		res, execErr := sess.Exec(ctx, []string{"/bin/sh", "-c", "mkdir -p /tmp/go-cache && cp -r " + GoCacheSeedMountTarget + "/. /tmp/go-cache/ 2>/dev/null || true"}, 1<<20)
		if execErr != nil || res.ExitCode != 0 {
			_ = sess.Close(context.Background())
			return nil, fmt.Errorf("seed sandbox session gocache: exit=%d err=%v", res.ExitCode, execErr)
		}
	}

	return sess, nil
}

func (s *dockerSession) Info() Info { return s.docker.Info() }

func (s *dockerSession) Exec(ctx context.Context, args []string, maxBytes int) (Result, error) {
	result := Result{ExitCode: -1, ContainerID: s.containerID}
	if len(args) == 0 {
		return result, errors.New("command args are required")
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return result, errors.New("sandbox session is closed")
	}

	execArgs := make([]string, 0, len(args)+len(s.envArgs)+10)
	if s.docker.context != "" {
		execArgs = append(execArgs, "--context", s.docker.context)
	}
	execArgs = append(execArgs, "exec", "--user", "65534:65534")
	if s.workdir != "" {
		execArgs = append(execArgs, "--workdir", s.workdir)
	}
	execArgs = append(execArgs, s.name, "/usr/bin/env", "-i")
	execArgs = append(execArgs, s.envArgs...)
	execArgs = append(execArgs, args...)

	cmdCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stdout, stderr := outputs(maxBytes, cancel)
	cmd := exec.CommandContext(cmdCtx, s.docker.binary, execArgs...)
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = stdout, stderr, time.Second
	if err := configureDockerProcess(cmd); err != nil {
		return result, err
	}
	runErr := cmd.Run()
	procErr := terminateProcessGroup(cmd)
	result.Stdout, result.Stderr = stdout.bytes(), stderr.bytes()
	result.OutputLimit = stdout.exceeded() || stderr.exceeded()
	if ctx.Err() != nil || result.OutputLimit {
		var err error
		if result.OutputLimit {
			err = ErrOutputLimit
		}
		return result, errors.Join(err, ctx.Err(), procErr)
	}
	if runErr == nil {
		result.ExitCode = 0
		return result, procErr
	}
	var exitErr *exec.ExitError
	if errors.As(runErr, &exitErr) {
		result.ExitCode = exitErr.ExitCode()
		if result.ExitCode == 126 || result.ExitCode == 127 {
			return result, fmt.Errorf("container command unavailable: exit %d", result.ExitCode)
		}
		return result, procErr
	}
	return result, errors.Join(runErr, procErr)
}

func (s *dockerSession) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, err := s.docker.control(cleanupCtx, "rm", "--force", "--volumes", s.name)
	if err != nil && !missingContainer(err) {
		return fmt.Errorf("remove session container %s: %w", s.name, err)
	}
	return nil
}
