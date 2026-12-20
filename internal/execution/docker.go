package execution

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// DefaultImage 固定工具链版本与镜像内容；任务运行时禁止隐式拉取。
const DefaultImage = "golang:1.26.5-bookworm@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd"

type DockerConfig struct {
	Image       string
	CPUs        int
	MemoryBytes int64
	Pids        int
}

type Docker struct {
	binary  string
	info    Info
	context string
}

func NewDocker(ctx context.Context, config DockerConfig) (*Docker, error) {
	if config.Image == "" {
		config.Image = DefaultImage
	}
	if config.CPUs == 0 {
		config.CPUs = 2
	}
	if config.MemoryBytes == 0 {
		config.MemoryBytes = 2 * 1024 * 1024 * 1024
	}
	if config.Pids == 0 {
		config.Pids = 128
	}
	if config.CPUs < 1 || config.MemoryBytes < 32*1024*1024 || config.Pids < 8 || strings.HasPrefix(config.Image, "-") {
		return nil, errors.New("invalid Docker image or resource limits")
	}
	binary, err := exec.LookPath("docker")
	if err != nil {
		return nil, err
	}
	d := &Docker{binary: binary}
	data, err := d.control(ctx, "image", "inspect", config.Image)
	if err != nil {
		return nil, fmt.Errorf("inspect local Docker image (pull it before running): %w", err)
	}
	var images []struct {
		ID     string
		OS     string `json:"Os"`
		Config struct{ Volumes map[string]any }
	}
	if err := json.Unmarshal(data, &images); err != nil {
		return nil, err
	}
	if len(images) != 1 || !strings.HasPrefix(images[0].ID, "sha256:") || images[0].OS != "linux" || len(images[0].Config.Volumes) != 0 {
		return nil, errors.New("expected one local Linux image without declared volumes")
	}
	d.info = Info{Kind: KindDocker, Image: images[0].ID, CPUs: config.CPUs, MemoryBytes: config.MemoryBytes, Pids: config.Pids}
	return d, nil
}

func (d *Docker) Info() Info { return d.info }

func (d *Docker) Run(ctx context.Context, req Request) (result Result, err error) {
	result.ExitCode = -1
	if err := ctx.Err(); err != nil {
		return result, err
	}
	args, err := d.createArgs(req)
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return result, err
	}
	name := "harness-" + hex.EncodeToString(random[:])
	var intent *ResourceIntent
	if req.Owner != nil {
		owned, prepared, prepareErr := d.prepareResource(ctx, req, args, hex.EncodeToString(random[:]))
		if prepareErr != nil {
			return result, prepareErr
		}
		d, intent, name = owned, &prepared, prepared.Name
	}
	// 即使 create 请求被取消，也使用预先生成的名称回收可能已创建的容器。
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if intent != nil {
			if cleanupErr := d.finishResource(cleanupCtx, *intent); cleanupErr != nil {
				err = errors.Join(err, ErrResourcesUnknown, fmt.Errorf("reconcile owned container: %w", cleanupErr))
			}
			return
		}
		_, removeErr := d.control(cleanupCtx, "rm", "--force", "--volumes", name)
		if removeErr != nil && !missingContainer(removeErr) {
			err = errors.Join(err, fmt.Errorf("remove container %s: %w", name, removeErr))
		}
	}()
	create := []string{"create", "--name", name, "--label", "agent-harness.execution=true"}
	if intent != nil {
		if err := publishResource(filepath.Join(intent.Owner.Root, "resources", intent.CommandID, "dispatch.json"), ResourceDispatch{1, ResourceDigest(*intent)}); err != nil {
			return result, err
		}
		for _, key := range []string{"agent-harness.intent", "agent-harness.owner", "agent-harness.command", "agent-harness.registry"} {
			create = append(create, "--label", key+"="+intentLabels(*intent)[key])
		}
	}
	data, err := d.control(ctx, append(create, args...)...)
	if err != nil {
		return result, err
	}
	result.ContainerID = strings.TrimSpace(string(data))
	if intent != nil {
		if !containerID.MatchString(result.ContainerID) {
			return result, errors.New("Docker create did not return a full container ID")
		}
		if err := publishResource(filepath.Join(intent.Owner.Root, "resources", intent.CommandID, "created.json"), ResourceCreated{1, ResourceDigest(*intent), result.ContainerID}); err != nil {
			return result, err
		}
		// 启动前也认证服务返回的资源，不以随机名称代替归属验证。
		if c, found, err := d.inspectResource(ctx, *intent); err != nil || !found || c.ID != result.ContainerID {
			return result, errors.Join(errors.New("created container failed ownership verification"), err)
		}
	}
	commandCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stdout, stderr := outputs(req.MaxBytes, cancel)
	command := exec.CommandContext(commandCtx, d.binary, "start", "--attach", name)
	if d.context != "" {
		command = exec.CommandContext(commandCtx, d.binary, "--context", d.context, "start", "--attach", name)
	}
	command.Stdout, command.Stderr, command.WaitDelay = stdout, stderr, time.Second
	if err := configureDockerProcess(command); err != nil {
		return result, err
	}
	startErr := command.Run()
	processErr := terminateProcessGroup(command)
	startErr = errors.Join(startErr, processErr)
	result.Stdout, result.Stderr = stdout.bytes(), stderr.bytes()
	result.OutputLimit = stdout.exceeded() || stderr.exceeded()
	if ctx.Err() != nil || result.OutputLimit {
		if result.OutputLimit {
			err = ErrOutputLimit
		}
		return result, errors.Join(err, ctx.Err(), processErr)
	}
	stateData, err := d.control(ctx, "inspect", "--format", "{{json .State}}", name)
	if err != nil {
		return result, err
	}
	var state struct {
		Status             string
		Running, OOMKilled bool
		ExitCode           int
		Error              string
	}
	if err := json.Unmarshal(stateData, &state); err != nil {
		return result, err
	}
	result.ExitCode, result.OOMKilled = state.ExitCode, state.OOMKilled
	if state.OOMKilled {
		return result, ErrOOM
	}
	if state.ExitCode == 126 || state.ExitCode == 127 {
		return result, fmt.Errorf("container command unavailable: exit %d", state.ExitCode)
	}
	if state.Status != "exited" || state.Running || state.Error != "" || (startErr != nil && state.ExitCode == 0) {
		return result, fmt.Errorf("container did not complete normally: %s; attach error: %v", state.Error, startErr)
	}
	return result, nil
}

var validMountName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func (d *Docker) createArgs(req Request) ([]string, error) {
	if len(req.Args) == 0 || req.Directory == "" || (len(req.ReadOnlyDirs) == 0 && len(req.ReadOnlyMounts) == 0) {
		return nil, errors.New("command, directory and explicit read-only mounts are required")
	}
	absoluteDir, err := filepath.Abs(req.Directory)
	if err != nil {
		return nil, err
	}
	workingDir, err := filepath.EvalSymlinks(absoluteDir)
	if err != nil {
		return nil, err
	}
	args := []string{
		"--pull=never", "--network=none", "--read-only", "--cap-drop=ALL",
		"--security-opt=no-new-privileges", "--user=65534:65534", "--init",
		"--pids-limit=" + strconv.Itoa(d.info.Pids), "--cpus=" + strconv.Itoa(d.info.CPUs),
		"--memory=" + strconv.FormatInt(d.info.MemoryBytes, 10), "--memory-swap=" + strconv.FormatInt(d.info.MemoryBytes, 10),
		"--tmpfs=/tmp:rw,exec,nosuid,nodev,size=1073741824,mode=1777",
		"--log-driver=none", "--no-healthcheck", "--entrypoint=/usr/bin/env",
	}
	names := map[string]bool{}
	var allMountedDirs []string
	work := ""
	addReadOnlyMount := func(name, source string) error {
		abs, err := filepath.Abs(source)
		if err != nil {
			return err
		}
		resolved, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return err
		}
		if name == "" {
			name = filepath.Base(resolved)
		}
		if names[name] || name == "." || name == ".." || !validMountName.MatchString(name) || strings.ContainsAny(resolved, ",\n\r") {
			return errors.New("mount names must be distinct safe names and paths must not contain commas or newlines")
		}
		names[name] = true
		if err := regularTree(resolved); err != nil {
			return err
		}
		target := "/workspace/" + name
		args = append(args, "--mount", "type=bind,source="+resolved+",target="+target+",readonly")
		allMountedDirs = append(allMountedDirs, resolved)
		if workingDir == resolved {
			work = target
		}
		return nil
	}
	for _, source := range req.ReadOnlyDirs {
		if err := addReadOnlyMount("", source); err != nil {
			return nil, err
		}
	}
	for _, m := range req.ReadOnlyMounts {
		if strings.TrimSpace(m.Name) == "" || strings.TrimSpace(m.HostDir) == "" {
			return nil, errors.New("named read-only mount requires non-empty name and host dir")
		}
		if err := addReadOnlyMount(m.Name, m.HostDir); err != nil {
			return nil, err
		}
	}
	if work == "" {
		return nil, errors.New("working directory must be an explicit mounted root")
	}

	goCacheEnv := "GOCACHE=/tmp/go-cache"
	var cacheSource string
	if req.PersistentGoCacheDir != "" && req.GoCacheSeedDir != "" {
		return nil, errors.New("PersistentGoCacheDir and GoCacheSeedDir are mutually exclusive")
	}
	if req.PersistentGoCacheDir != "" {
		cacheSource, err = preparePersistentGoCache(req.PersistentGoCacheDir, req.PersistentGoCacheMaxBytes, req.PersistentGoCacheReadOnly, allMountedDirs, workingDir)
		if err != nil {
			return nil, err
		}
		mountSpec := "type=bind,source=" + cacheSource + ",target=" + PersistentGoCacheMountTarget
		if req.PersistentGoCacheReadOnly {
			mountSpec += ",readonly"
		}
		args = append(args, "--mount", mountSpec)
		goCacheEnv = "GOCACHE=" + PersistentGoCacheMountTarget
	}
	hasSeedCache := false
	if req.GoCacheSeedDir != "" {
		seedSource, err := prepareReadOnlyDirMount(req.GoCacheSeedDir, allMountedDirs, workingDir)
		if err != nil {
			return nil, fmt.Errorf("go cache seed dir: %w", err)
		}
		args = append(args, "--mount", "type=bind,source="+seedSource+",target="+GoCacheSeedMountTarget+",readonly")
		cacheSource = seedSource
		hasSeedCache = true
	}

	goModCacheEnv := "GOMODCACHE=/tmp/modules"
	if req.ReadOnlyGoModCacheDir != "" {
		modCacheSource, err := prepareReadOnlyDirMount(req.ReadOnlyGoModCacheDir, append(allMountedDirs, cacheSource), workingDir)
		if err != nil {
			return nil, fmt.Errorf("read-only gomodcache: %w", err)
		}
		args = append(args, "--mount", "type=bind,source="+modCacheSource+",target="+ReadOnlyGoModCacheMountTarget+",readonly")
		goModCacheEnv = "GOMODCACHE=" + ReadOnlyGoModCacheMountTarget
	}

	goWorkEnv := "GOWORK=off"
	if req.GoWorkFile != "" {
		goWorkSource, err := prepareReadOnlyFileMount(req.GoWorkFile, append(allMountedDirs, cacheSource), workingDir)
		if err != nil {
			return nil, fmt.Errorf("go.work mount: %w", err)
		}
		args = append(args, "--mount", "type=bind,source="+goWorkSource+",target="+GoWorkMountTarget+",readonly")
		goWorkEnv = "GOWORK=" + GoWorkMountTarget
	}

	args = append(args, "--workdir", work, d.info.Image, "-i",
		"PATH=/usr/local/go/bin:/usr/bin:/bin", "HOME=/tmp", "TMPDIR=/tmp", goCacheEnv,
		goModCacheEnv, "GOPATH=/tmp/gopath", "GOPROXY=off", "GOSUMDB=off", goWorkEnv,
		"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=-mod=readonly", "GOTELEMETRY=off", "CGO_ENABLED=0",
		"GOMAXPROCS="+strconv.Itoa(d.info.CPUs))
	if hasSeedCache {
		// Copy the trusted read-only seed cache into the container's private tmpfs
		// /tmp/go-cache before exec'ing the requested command so candidate builds
		// get warm stdlib compilation while never being able to poison the host seed.
		args = append(args, "/bin/sh", "-c",
			`mkdir -p /tmp/go-cache && cp -r `+GoCacheSeedMountTarget+`/. /tmp/go-cache/ 2>/dev/null || true; exec "$@"`,
			"--")
	}
	return append(args, req.Args...), nil
}

const (
	PersistentGoCacheMountTarget     = "/var/cache/go-build"
	GoCacheSeedMountTarget           = "/var/cache/go-seed"
	ReadOnlyGoModCacheMountTarget    = "/var/cache/go-mod"
	GoWorkMountTarget                = "/var/run/harness/go.work"
	DefaultPersistentGoCacheMaxBytes = 512 << 20 // 512 MiB
)

// preparePersistentGoCache validates that dir is an existing, non-symlink
// directory disjoint from all read-only mounts and working directory.
// For writable caches (generation phase), it enforces the byte quota BEFORE
// container creation (never mid-build) and ensures 0777 permissions for the
// container's 65534:65534 user. For read-only caches (acceptance phase with a
// trusted pre-warmed cache), it verifies regularTree without mutating dir.
func preparePersistentGoCache(dir string, maxBytes int64, readOnly bool, readOnlyDirs []string, workingDir string) (string, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultPersistentGoCacheMaxBytes
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", fmt.Errorf("persistent go cache dir: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("persistent go cache dir must be an existing real directory")
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(resolved, ",\n\r") {
		return "", errors.New("persistent go cache dir must not contain commas or newlines")
	}
	checkOverlap := func(other string) error {
		otherAbs, err := filepath.Abs(other)
		if err != nil {
			return err
		}
		otherRes, err := filepath.EvalSymlinks(otherAbs)
		if err != nil {
			return err
		}
		if resolved == otherRes ||
			strings.HasPrefix(resolved, otherRes+string(filepath.Separator)) ||
			strings.HasPrefix(otherRes, resolved+string(filepath.Separator)) {
			return errors.New("persistent go cache dir must not overlap workspace or read-only mounts")
		}
		return nil
	}
	if err := checkOverlap(workingDir); err != nil {
		return "", err
	}
	for _, ro := range readOnlyDirs {
		if err := checkOverlap(ro); err != nil {
			return "", err
		}
	}
	if readOnly {
		if err := regularTree(resolved); err != nil {
			return "", err
		}
		return resolved, nil
	}
	if err := enforceGoCacheQuota(resolved, maxBytes); err != nil {
		return "", err
	}
	if err := os.Chmod(resolved, 0o777); err != nil {
		return "", err
	}
	return resolved, nil
}

func prepareReadOnlyDirMount(dir string, forbidden []string, workingDir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("mount must be an existing non-symlink directory")
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(resolved, ",\n\r") {
		return "", errors.New("mount path must not contain commas or newlines")
	}
	if err := checkDisjointPaths(resolved, append(forbidden, workingDir)); err != nil {
		return "", err
	}
	if err := regularTree(resolved); err != nil {
		return "", err
	}
	return resolved, nil
}

func prepareReadOnlyFileMount(filePath string, forbidden []string, workingDir string) (string, error) {
	abs, err := filepath.Abs(filePath)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("mount must be an existing non-symlink regular file")
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(resolved, ",\n\r") {
		return "", errors.New("mount path must not contain commas or newlines")
	}
	if err := checkDisjointPaths(resolved, append(forbidden, workingDir)); err != nil {
		return "", err
	}
	return resolved, nil
}

func checkDisjointPaths(target string, others []string) error {
	for _, other := range others {
		if other == "" {
			continue
		}
		otherAbs, err := filepath.Abs(other)
		if err != nil {
			return err
		}
		otherRes, err := filepath.EvalSymlinks(otherAbs)
		if err != nil {
			return err
		}
		if target == otherRes ||
			strings.HasPrefix(target, otherRes+string(filepath.Separator)) ||
			strings.HasPrefix(otherRes, target+string(filepath.Separator)) {
			return errors.New("mount path must not overlap workspace or other mounts")
		}
	}
	return nil
}

func enforceGoCacheQuota(dir string, maxBytes int64) error {
	var total int64
	resetNeeded := false
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			resetNeeded = true
			return nil
		}
		if p == dir {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			resetNeeded = true
			return nil
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			resetNeeded = true
			return fs.SkipAll
		}
		if !info.IsDir() {
			total += info.Size()
			if total > maxBytes {
				resetNeeded = true
				return fs.SkipAll
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !resetNeeded {
		return nil
	}
	// Remove and recreate dir so it gets a fresh inode, avoiding stale VirtioFS
	// dentry caches on macOS container runtimes (e.g. OrbStack).
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return os.Mkdir(dir, 0o777)
}

func regularTree(root string) error {
	info, err := os.Stat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("mount must be a directory: %s", root)
	}
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("non-regular mounted file: %s", path)
		}
		return nil
	})
}

func (d *Docker) control(parent context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	stdout, stderr := outputs(1024*1024, cancel)
	commandArgs := args
	if d.context != "" {
		commandArgs = append([]string{"--context", d.context}, args...)
	}
	command := exec.CommandContext(ctx, d.binary, commandArgs...)
	command.Stdout, command.Stderr, command.WaitDelay = stdout, stderr, time.Second
	if err := configureDockerProcess(command); err != nil {
		return nil, err
	}
	err := command.Run()
	processErr := terminateProcessGroup(command)
	err = errors.Join(err, processErr)
	if stdout.exceeded() || stderr.exceeded() {
		return stdout.bytes(), errors.Join(ErrOutputLimit, ctx.Err(), processErr)
	}
	if err != nil {
		return stdout.bytes(), fmt.Errorf("docker %s: %w: %s", args[0], errors.Join(err, ctx.Err()), stderr.bytes())
	}
	return stdout.bytes(), nil
}

func missingContainer(err error) bool {
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "no such container") || strings.Contains(text, "no such object")
}
