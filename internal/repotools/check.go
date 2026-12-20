package repotools

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
)

var validBuildID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// BuildConfiguration is a host-fixed build configuration (tags cannot be overridden by the model).
type BuildConfiguration struct {
	ID   string   `json:"id"`
	Tags []string `json:"tags"`
}

func (c BuildConfiguration) Arguments(args []string) []string {
	out := append([]string{}, args...)
	if len(c.Tags) == 0 {
		return out
	}
	return append([]string{out[0], out[1], "-tags=" + strings.Join(c.Tags, ",")}, out[2:]...)
}

func validateBuildConfigurations(configs []BuildConfiguration) error {
	seen := map[string]bool{}
	for _, c := range configs {
		if !validBuildID.MatchString(c.ID) || seen[c.ID] {
			return errors.New("build configuration IDs must be valid and unique")
		}
		seen[c.ID] = true
		tags := map[string]bool{}
		for _, tag := range c.Tags {
			if !validBuildID.MatchString(tag) || tags[tag] {
				return errors.New("build tags must be valid and unique")
			}
			tags[tag] = true
		}
	}
	return nil
}

// GoCheckConfig 显式启用 Go 检查，后端由宿主选择。
type GoCheckConfig struct {
	// 为空时检查默认配置，非空时检查宿主给定的完整集合。
	BuildConfigurations []BuildConfiguration
	Backend             execution.Executor
	// Session optionally executes go_check commands inside a long-lived sandbox
	// container (reusing warm /tmp/go-cache across tool calls).
	Session      execution.Session
	ReadOnlyDirs []string
	// ReadOnlyMounts 与 GoWorkFile 用于多仓只读叠加构建（不改动下游 go.mod）。
	ReadOnlyMounts        []execution.ReadOnlyMount
	GoWorkFile            string
	ReadOnlyGoModCacheDir string
	GoCacheSeedDir        string
	PersistentGoCacheDir  string
	// 缓存目录必须已存在，且不能与任何可见目录重叠。
	CacheDir string
	// 为零时一次工具检查最多运行两分钟，所有配置共用此期限。
	Timeout time.Duration
}

type goChecker struct {
	workspace             string
	goBinary              string
	backend               execution.Executor
	session               execution.Session
	mounts                []string
	namedMounts           []execution.ReadOnlyMount
	goWorkFile            string
	readOnlyGoModCacheDir string
	goCacheSeedDir        string
	persistentGoCacheDir  string
	cache                 string
	timeout               time.Duration
	maxOutput             int
	builds                []BuildConfiguration
}

func (e *Executor) checkKind(raw string) (string, error) {
	if e.goCheck == nil {
		return "", errors.New("Go checks are disabled")
	}
	var args struct {
		Kind string `json:"kind"`
	}
	if err := decode(raw, &args, "kind"); err != nil {
		return "", err
	}
	if args.Kind != checkBuild && args.Kind != checkTest {
		return "", errors.New("kind must be build or test")
	}
	return args.Kind, nil
}

func newGoChecker(roots map[string]string, config GoCheckConfig, limit int) (*goChecker, error) {
	if err := validateBuildConfigurations(config.BuildConfigurations); err != nil {
		return nil, err
	}
	var cache string
	var err error
	if config.CacheDir != "" || config.Session == nil {
		cache, err = canonicalDir(config.CacheDir)
		if err != nil {
			return nil, fmt.Errorf("Go cache: %w", err)
		}
		for name, root := range roots {
			if overlaps(cache, root) {
				return nil, fmt.Errorf("Go cache overlaps root %s", name)
			}
		}
	}
	timeout := config.Timeout
	if timeout == 0 {
		timeout = 2 * time.Minute
	}
	if timeout < 0 {
		return nil, errors.New("Go timeout must be positive")
	}
	backend := config.Backend
	if backend == nil {
		backend = execution.Local{}
	}
	goBinary := "go"
	isLocal := backend.Info().Kind == execution.KindLocal
	if config.Session != nil {
		isLocal = config.Session.Info().Kind == execution.KindLocal
	}
	if isLocal {
		goBinary, err = exec.LookPath("go")
		if err != nil {
			return nil, err
		}
	}
	mounts := []string{roots[workspaceRoot]}
	for _, path := range config.ReadOnlyDirs {
		root, err := canonicalDir(path)
		if err != nil {
			return nil, err
		}
		visible := false
		for name, value := range roots {
			if name != workspaceRoot && value == root {
				visible = true
			}
		}
		if !visible {
			return nil, errors.New("Go mount must be an advertised read-only root")
		}
		mounts = append(mounts, root)
	}

	builds := make([]BuildConfiguration, len(config.BuildConfigurations))
	for i, c := range config.BuildConfigurations {
		builds[i] = BuildConfiguration{ID: c.ID, Tags: append([]string{}, c.Tags...)}
	}
	if len(builds) == 0 {
		builds = []BuildConfiguration{{ID: "default"}}
	}
	var namedMounts []execution.ReadOnlyMount
	if len(config.ReadOnlyMounts) > 0 {
		namedMounts = append(namedMounts, config.ReadOnlyMounts...)
		mounts = nil
	}
	return &goChecker{
		builds:                builds,
		workspace:             roots[workspaceRoot],
		goBinary:              goBinary,
		backend:               backend,
		session:               config.Session,
		mounts:                mounts,
		namedMounts:           namedMounts,
		goWorkFile:            config.GoWorkFile,
		readOnlyGoModCacheDir: config.ReadOnlyGoModCacheDir,
		goCacheSeedDir:        config.GoCacheSeedDir,
		persistentGoCacheDir:  config.PersistentGoCacheDir,
		cache:                 cache,
		timeout:               timeout,
		maxOutput:             limit,
	}, nil
}

func (c *goChecker) run(parent context.Context, kind string) (agent.ToolResult, error) {
	ctx, cancel := context.WithTimeout(parent, c.timeout)
	defer cancel()
	args := []string{checkBuild, "-o", "/dev/null", "./..."}
	if kind == checkTest {
		args = []string{checkTest, "-count=1", "-timeout=" + c.timeout.String(), "./..."}
	}

	output := newOutput(c.maxOutput)
	failed := false
	exitCode := 0
	for _, config := range c.builds {
		requestArgs := config.Arguments(append([]string{c.goBinary}, args...))
		var (
			result execution.Result
			err    error
		)
		if c.session != nil {
			result, err = c.session.Exec(ctx, requestArgs, c.maxOutput)
		} else {
			result, err = c.backend.Run(ctx, execution.Request{
				Args:                  requestArgs,
				Directory:             c.workspace,
				ReadOnlyDirs:          c.mounts,
				ReadOnlyMounts:        c.namedMounts,
				GoWorkFile:            c.goWorkFile,
				ReadOnlyGoModCacheDir: c.readOnlyGoModCacheDir,
				GoCacheSeedDir:        c.goCacheSeedDir,
				PersistentGoCacheDir:  c.persistentGoCacheDir,
				CacheDir:              c.cache,
			})
		}
		if len(c.builds) > 1 {
			fmt.Fprintf(output, "configuration %s\n", config.ID)
		}
		output.Write(result.Stdout)
		output.Write(result.Stderr)
		if err != nil {
			return agent.ToolResult{Content: output.String()}, fmt.Errorf("run Go check (%s): %w", config.ID, err)
		}
		if ctx.Err() != nil {
			return agent.ToolResult{Content: output.String()}, ctx.Err()
		}
		if result.ExitCode != 0 {
			failed = true
			exitCode = result.ExitCode
			if len(c.builds) > 1 {
				fmt.Fprintf(output, "go %s exited with code %d\n", kind, result.ExitCode)
			}
		}
	}
	status := fmt.Sprintf("go %s passed\n", kind)
	if failed {
		status = fmt.Sprintf("go %s failed in required configuration\n", kind)
		if len(c.builds) == 1 {
			status = fmt.Sprintf("go %s exited with code %d\n", kind, exitCode)
		}
	}
	return agent.ToolResult{Content: output.stringWithPrefix(status), IsError: failed}, nil
}
