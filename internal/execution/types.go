// Package execution 在可信宿主或受限容器中执行宿主配置的命令。
package execution

import (
	"context"
	"errors"
)

var (
	ErrOutputLimit = errors.New("command output limit exceeded")
	ErrOOM         = errors.New("container memory limit exceeded")
)

const (
	KindLocal  = "trusted_local"
	KindDocker = "docker"
)

// ReadOnlyMount 将宿主机目录以只读方式挂载到容器内 /workspace/<Name>。
type ReadOnlyMount struct {
	Name    string
	HostDir string
}

type Request struct {
	Args         []string
	Directory    string
	ReadOnlyDirs []string
	// ReadOnlyMounts 允许为多仓只读挂载指定显式容器目录名，避免多个目录 basename 同名冲突。
	ReadOnlyMounts []ReadOnlyMount
	// GoWorkFile 为宿主在容器外生成的只读 go.work 文件；非空时以只读挂载并注入 GOWORK，
	// 支持在不改动下游 go.mod 的前提下完成跨仓编译与单测。
	GoWorkFile string
	// ReadOnlyGoModCacheDir 为宿主管理的只读共享 GOMODCACHE 目录；非空时只读挂载并注入 GOMODCACHE。
	ReadOnlyGoModCacheDir string
	CacheDir              string // 仅本地后端使用；容器默认缓存随命令销毁。
	// PersistentGoCacheDir 为单个目标提供独占持久化 GOCACHE 挂载（容器内 /var/cache/go-build）。
	// 严禁跨目标共享，且严禁在验收阶段复用生成阶段的可写缓存；为空时保持原有 tmpfs 临时缓存。
	PersistentGoCacheDir string
	// PersistentGoCacheReadOnly 为 true 时以只读方式挂载由可信构建预热的 GOCACHE（适用于验收阶段）。
	PersistentGoCacheReadOnly bool
	// GoCacheSeedDir 为只读预热缓存目录：挂载到容器只读路径并在执行命令前复制到容器私有 tmpfs /tmp/go-cache，
	// 既保留不可污染的只读语义，又允许 Go 在容器内编译新候选包。
	GoCacheSeedDir string
	// PersistentGoCacheMaxBytes 限制可写持久化 GOCACHE 目录容量，仅在容器创建前检查并在超限时清空重建；默认 512 MiB。
	PersistentGoCacheMaxBytes int64
	MaxBytes                  int            // stdout 和 stderr 各自的上限，默认 4 MiB。
	Owner                     *ResourceOwner // 由宿主绑定的执行器覆盖，Agent 不能设置归属。
}

type Result struct {
	Stdout      []byte
	Stderr      []byte
	ExitCode    int
	OOMKilled   bool
	OutputLimit bool
	ContainerID string
}

type Info struct {
	Kind        string `json:"kind"`
	Image       string `json:"image,omitempty"`
	CPUs        int    `json:"cpus,omitempty"`
	MemoryBytes int64  `json:"memory_bytes,omitempty"`
	Pids        int    `json:"pids,omitempty"`
}

// Executor 同步等待命令退出并完成回收；普通非零退出保存在 Result 中。
type Executor interface {
	Run(context.Context, Request) (Result, error)
	Info() Info
}
