package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/stepresume"
)

type stepRequest struct {
	SchemaVersion    int                    `json:"schema_version"`
	RootDirectory    string                 `json:"root_directory"`
	Workspace        string                 `json:"workspace"`
	Initial          []agent.Message        `json:"initial"`
	Limits           stepLimits             `json:"limits"`
	CompletionPolicy agent.CompletionPolicy `json:"completion_policy,omitempty"`
	Budget           budget.Limits          `json:"budget"`
	Deadline         time.Time              `json:"deadline"`
	Model            stepModel              `json:"model"`
	ReadOnlyRoots    map[string]string      `json:"read_only_roots,omitempty"`
	ProtectedPaths   []string               `json:"protected_paths,omitempty"`
	Execution        stepExecution          `json:"execution"`
}

type stepLimits struct {
	MaxModelCalls int `json:"max_model_calls"`
	MaxToolCalls  int `json:"max_tool_calls"`
}

func (l stepLimits) agentLimits() agent.Limits {
	return agent.Limits{MaxModelCalls: l.MaxModelCalls, MaxToolCalls: l.MaxToolCalls}
}

type stepModel struct {
	Name      string `json:"name"`
	Endpoint  string `json:"endpoint,omitempty"`
	MaxTokens int    `json:"max_tokens"`
}

type stepExecution struct {
	GoCheck   bool   `json:"go_check"`
	Image     string `json:"image,omitempty"`
	CPUs      int    `json:"cpus,omitempty"`
	MemoryMiB int64  `json:"memory_mib,omitempty"`
	Pids      int    `json:"pids,omitempty"`
}

type stepHost struct {
	Version          int                         `json:"version"`
	Request          stepRequest                 `json:"request"`
	BinarySHA256     string                      `json:"binary_sha256"`
	SourceVersion    string                      `json:"source_version"`
	InitialWorkspace string                      `json:"initial_workspace_sha256"`
	ReadOnlySHA256   map[string]string           `json:"read_only_sha256"`
	Capabilities     deepseek.Capabilities       `json:"capabilities"`
	Backend          execution.Info              `json:"backend"`
	Resources        *execution.ResourceRegistry `json:"resources,omitempty"`
}

func stepDigest(v any) string {
	b, _ := json.Marshal(v)
	return stepBytesDigest(b)
}

func stepBytesDigest(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func stepReadFile(path string, limit int64) ([]byte, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() > limit {
		return nil, errors.New("step material must be a bounded regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	b, readErr := io.ReadAll(io.LimitReader(f, limit+1))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, errors.New("step material exceeds size limit")
	}
	return b, nil
}

func stepDecode(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if err := d.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("exactly one step JSON object is required")
	}
	return nil
}

func stepReadJSON(path string, v any) error {
	b, err := stepReadFile(path, 8<<20)
	if err != nil {
		return err
	}
	if err := stepDecode(b, v); err != nil {
		return err
	}
	canonical, err := json.MarshalIndent(v, "", "  ")
	if err != nil || !bytes.Equal(b, append(canonical, '\n')) {
		return errors.New("step material is not its canonical published JSON")
	}
	return nil
}

func loadStepRequest(path string) (stepRequest, error) {
	var c stepRequest
	b, err := stepReadFile(path, 2<<20)
	if err != nil {
		return c, err
	}
	if err := stepDecode(b, &c); err != nil {
		return c, err
	}
	if c.SchemaVersion != 1 || c.RootDirectory == "" || c.Workspace == "" || c.Deadline.IsZero() || c.Limits.MaxModelCalls < 1 || c.Limits.MaxToolCalls < 1 || c.Budget.MaxCalls < 1 || c.Budget.MaxTokens < 1 || c.Model.MaxTokens < 1 {
		return c, errors.New("step schema version 1, directories, initial messages, positive budgets and an absolute deadline are required")
	}
	if c.CompletionPolicy == "" {
		c.CompletionPolicy = agent.FinalResponseV1
	}
	if c.Model.Endpoint == "" {
		c.Model.Endpoint = "https://api.deepseek.com/chat/completions"
	}
	if _, err := deepseek.New(deepseek.Config{APIKey: "configuration-check", Model: c.Model.Name, Endpoint: c.Model.Endpoint, MaxTokens: c.Model.MaxTokens}); err != nil {
		return c, err
	}
	if _, err := deepseek.ModelsEndpoint(c.Model.Endpoint); err != nil {
		return c, err
	}
	base, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return c, err
	}
	resolve := func(p string, existing bool) (string, error) {
		if !filepath.IsAbs(p) {
			p = filepath.Join(base, p)
		}
		p, err := filepath.Abs(p)
		if err != nil {
			return "", err
		}
		parent, err := filepath.EvalSymlinks(filepath.Dir(p))
		if err != nil {
			return "", err
		}
		p = filepath.Join(parent, filepath.Base(p))
		st, err := os.Lstat(p)
		if !existing && errors.Is(err, os.ErrNotExist) {
			return p, nil
		}
		if err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return "", errors.Join(errors.New("step directories must be real directories with existing parents"), err)
		}
		return p, nil
	}
	c.RootDirectory, err = resolve(c.RootDirectory, false)
	if err != nil {
		return c, err
	}
	c.Workspace, err = resolve(c.Workspace, true)
	if err != nil {
		return c, err
	}
	if stepOverlap(c.RootDirectory, c.Workspace) {
		return c, errors.New("step control root and workspace must not overlap")
	}
	for name, root := range c.ReadOnlyRoots {
		root, err = resolve(root, true)
		if err != nil {
			return c, fmt.Errorf("read-only root %s: %w", name, err)
		}
		if stepOverlap(root, c.RootDirectory) || stepOverlap(root, c.Workspace) {
			return c, errors.New("read-only roots must not expose the control root or workspace")
		}
		c.ReadOnlyRoots[name] = root
	}
	e := &c.Execution
	if e.Image == "" {
		e.Image = execution.DefaultImage
	}
	if e.CPUs == 0 {
		e.CPUs = 2
	}
	if e.MemoryMiB == 0 {
		e.MemoryMiB = 2048
	}
	if e.Pids == 0 {
		e.Pids = 128
	}
	if e.CPUs < 1 || e.MemoryMiB < 32 || e.MemoryMiB > 1<<20 || e.Pids < 8 || strings.HasPrefix(e.Image, "-") {
		return c, errors.New("invalid step Docker resource limits")
	}
	if e.GoCheck {
		basenames := map[string]bool{filepath.Base(c.Workspace): true}
		for _, root := range c.ReadOnlyRoots {
			name := filepath.Base(root)
			if basenames[name] {
				return c, errors.New("Docker mount roots require distinct basenames")
			}
			basenames[name] = true
		}
	}
	tools, err := repotools.New(repotools.Config{Workspace: c.Workspace, ReadOnlyRoots: c.ReadOnlyRoots, ProtectedPaths: c.ProtectedPaths})
	if err != nil {
		return c, err
	}
	state := agent.Continuation{Version: 1, Tools: tools.Specs(), ModelName: c.Model.Name, Limits: c.Limits.agentLimits(), CompletionPolicy: c.CompletionPolicy, Initial: c.Initial, Result: agent.Result{Messages: c.Initial}, Phase: agent.PhaseModelReady}
	if err := agent.ValidateContinuation(state); err != nil {
		return c, err
	}
	c.Deadline = c.Deadline.UTC()
	return c, nil
}

func stepOverlap(a, b string) bool {
	inside := func(child, parent string) bool {
		rel, err := filepath.Rel(parent, child)
		return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
	}
	return inside(a, b) || inside(b, a)
}

func stepRealDirectory(root, relative string) error {
	current := root
	for _, component := range strings.Split(filepath.ToSlash(relative), "/") {
		current = filepath.Join(current, component)
		st, err := os.Lstat(current)
		if err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return errors.Join(fmt.Errorf("step control directory must retain its real directory identity: %s", relative), err)
		}
	}
	return nil
}

func stepInputHashes(ctx context.Context, c stepRequest) (map[string]string, error) {
	out := map[string]string{}
	for name, root := range c.ReadOnlyRoots {
		tree, err := stepresume.Capture(ctx, root)
		if err != nil {
			return nil, err
		}
		out[name] = tree.Digest()
	}
	return out, nil
}

func stepBinaryIdentity() (string, string, error) {
	name, err := os.Executable()
	if err != nil {
		return "", "", err
	}
	f, err := os.Open(name)
	if err != nil {
		return "", "", err
	}
	h := sha256.New()
	_, readErr := io.Copy(h, f)
	if err := errors.Join(readErr, f.Close()); err != nil {
		return "", "", err
	}
	version := "unavailable"
	if info, ok := debug.ReadBuildInfo(); ok {
		version = info.Main.Path + "@" + info.Main.Version
		for _, setting := range info.Settings {
			if strings.HasPrefix(setting.Key, "vcs") {
				version += ";" + setting.Key + "=" + setting.Value
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil)), version, nil
}

func stepMkdir(p string) error {
	if err := os.Mkdir(p, 0700); err != nil {
		return err
	}
	return syncBatchDirectory(filepath.Dir(p))
}

func stepWriteJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeBatchFile(path, append(b, '\n'))
}
