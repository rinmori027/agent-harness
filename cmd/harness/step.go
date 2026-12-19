package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/runlimit"
	"github.com/secacy/agent-harness/internal/stepresume"
	"github.com/secacy/agent-harness/internal/writer"
)

func runStep(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	f := flag.NewFlagSet("harness step", flag.ContinueOnError)
	f.SetOutput(stderr)
	path := f.String("config", "", "step session request JSON")
	resume := f.Bool("resume", false, "resume the original session with cumulative budgets and deadline")
	retryModel := f.Bool("retry-model-error", false, "explicitly retry a recorded model transport failure as a newly budgeted attempt; requires resume")
	check := f.Bool("check", false, "validate local inputs without credentials, network, execution or writing")
	cleanup := f.Bool("cleanup-resources", false, "allow exact owned Docker cleanup under both original writer locks during resume")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *path == "" || f.NArg() != 0 || *check && *resume || *cleanup && (!*resume || *check) || *retryModel && (!*resume || *check) {
		fmt.Fprintln(stderr, "a config file and no positional arguments are required; check/resume are exclusive and cleanup/model retry require resume")
		return 2
	}
	c, err := loadStepRequest(*path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if !*check {
		var cancel context.CancelFunc
		ctx, cancel = stepExecutionContext(ctx, c, *resume)
		defer cancel()
	}
	if _, err := stepresume.Capture(ctx, c.Workspace); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if _, err := stepInputHashes(ctx, c); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if *cleanup && !c.Execution.GoCheck {
		fmt.Fprintln(stderr, "resource cleanup requires Docker Go checks")
		return 2
	}
	if *check {
		fmt.Fprintln(stdout, "Step configuration and local inputs valid; model capabilities and live execution resources were not queried.")
		return 0
	}
	result, err := executeStep(ctx, c, *resume, *cleanup, *retryModel)
	if result.Reason != "" {
		fmt.Fprintf(stdout, "Session: %s\nAgent result: %s; cumulative model attempts=%d tool attempts=%d\n", filepath.Join(c.RootDirectory, "session"), result.Reason, result.ModelCalls, result.ToolCalls)
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		if errors.Is(err, context.Canceled) {
			return 130
		}
		return 1
	}
	if result.Reason != agent.ExitCompleted {
		return 1
	}
	return 0
}

func executeStep(ctx context.Context, c stepRequest, resume, cleanup, retryModel bool) (agent.Result, error) {
	var empty agent.Result
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if (!resume || retryModel) && !c.Deadline.After(time.Now()) {
		return empty, context.DeadlineExceeded
	}
	ctx, cancel := stepExecutionContext(ctx, c, resume)
	defer cancel()
	var lease *writer.Lease
	var err error
	if resume {
		lease, err = writer.Open(c.RootDirectory)
	} else {
		if err = stepMkdir(c.RootDirectory); err != nil {
			return empty, err
		}
		lease, err = writer.Create(c.RootDirectory)
	}
	if err != nil {
		return empty, err
	}
	defer lease.Close()
	binary, version, err := stepBinaryIdentity()
	if err != nil {
		return empty, err
	}
	inputs, err := stepInputHashes(ctx, c)
	if err != nil {
		return empty, err
	}
	var host stepHost
	if resume {
		if err := stepReadJSON(filepath.Join(c.RootDirectory, "host.json"), &host); err != nil {
			return empty, err
		}
		if host.Version != 1 || stepDigest(c) != stepDigest(host.Request) || host.BinarySHA256 != binary || host.SourceVersion != version || stepDigest(host.ReadOnlySHA256) != stepDigest(inputs) {
			return empty, errors.Join(stepresume.ErrUnsafeResume, errors.New("host request, source binary or read-only inputs changed"))
		}
		for _, relative := range []string{"revalidations", "resource-checks"} {
			if err := stepRealDirectory(c.RootDirectory, relative); err != nil {
				return empty, err
			}
		}
		if c.Execution.GoCheck {
			for _, relative := range []string{stepResourceRun, "cache/agent", "resources"} {
				if err := stepRealDirectory(c.RootDirectory, relative); err != nil {
					return empty, err
				}
			}
		}
		var original stepRequest
		if err := stepReadJSON(filepath.Join(c.RootDirectory, "request.json"), &original); err != nil || stepDigest(original) != stepDigest(c) {
			return empty, errors.Join(stepresume.ErrUnsafeResume, errors.New("original request material differs"), err)
		}
		modelData, err := stepReadFile(filepath.Join(c.RootDirectory, "models.json"), 4<<20)
		if err != nil || stepBytesDigest(modelData) != host.Capabilities.Profile.SourceSHA256 {
			return empty, errors.Join(stepresume.ErrUnsafeResume, errors.New("original model source material differs"), err)
		}
	} else {
		workspace, err := stepresume.Capture(ctx, c.Workspace)
		if err != nil {
			return empty, err
		}
		host = stepHost{Version: 1, Request: c, BinarySHA256: binary, SourceVersion: version, InitialWorkspace: workspace.Digest(), ReadOnlySHA256: inputs, Backend: execution.Info{Kind: "none"}}
		if err := stepWriteJSON(filepath.Join(c.RootDirectory, "request.json"), c); err != nil {
			return empty, err
		}
	}
	// Discovery sends only a same-origin GET. Generation starts exclusively via
	// stepresume's budget.Model after all immutable host evidence is published.
	clientConfig := deepseek.Config{APIKey: os.Getenv("DEEPSEEK_API_KEY"), Model: c.Model.Name, Endpoint: c.Model.Endpoint, MaxTokens: c.Model.MaxTokens}
	probe, err := deepseek.New(clientConfig)
	if err != nil {
		return empty, err
	}
	capabilities, err := probe.Discover(ctx)
	if err != nil {
		return empty, err
	}
	if resume {
		if err := stepSaveRevalidation(c.RootDirectory, capabilities); err != nil {
			return empty, err
		}
		check := capabilities.Profile
		check.VerifiedAt = host.Capabilities.Profile.VerifiedAt
		if stepDigest(check) != stepDigest(host.Capabilities.Profile) || capabilities.URL != host.Capabilities.URL || capabilities.ModelOutputLimit != host.Capabilities.ModelOutputLimit {
			return empty, errors.Join(stepresume.ErrUnsafeResume, errors.New("model metadata changed; whole-response identity is required"))
		}
		// Each revalidation is a new immutable observation, even for a terminal
		// session. It never replaces the original Profile or verification time.
	} else {
		host.Capabilities = capabilities
		if c.Budget.MaxTokens < capabilities.Profile.ContextTokens+capabilities.Profile.MaxOutputTokens {
			return empty, errors.New("step token budget cannot reserve one model request")
		}
		if err := writeBatchFile(filepath.Join(c.RootDirectory, "models.json"), capabilities.Response); err != nil {
			return empty, err
		}
	}
	var docker *execution.Docker
	if c.Execution.GoCheck {
		e := c.Execution
		docker, err = execution.NewDocker(ctx, execution.DockerConfig{Image: e.Image, CPUs: e.CPUs, MemoryBytes: e.MemoryMiB << 20, Pids: e.Pids})
		if err != nil {
			return empty, err
		}
		policy, err := docker.ResourcePolicy(ctx)
		if err != nil {
			return empty, err
		}
		if resume {
			if host.Resources == nil || host.Resources.Policy != policy || host.Backend != docker.Info() || host.Resources.PlanSHA256 != stepHostPlan(host) || host.Resources.CampaignID != "step-"+stepHostPlan(host)[:32] {
				return empty, errors.Join(stepresume.ErrUnsafeResume, errors.New("Docker backend or resource policy changed"))
			}
		} else {
			host.Backend = docker.Info()
			plan := stepHostPlan(host)
			host.Resources = &execution.ResourceRegistry{SchemaVersion: 1, CampaignID: "step-" + plan[:32], PlanSHA256: plan, Policy: policy}
		}
	} else if host.Resources != nil || host.Backend != (execution.Info{Kind: "none"}) {
		return empty, errors.Join(stepresume.ErrUnsafeResume, errors.New("unexpected execution backend in file-only session"))
	}
	if !resume {
		if err := stepWriteJSON(filepath.Join(c.RootDirectory, "host.json"), host); err != nil {
			return empty, err
		}
		if err := stepMkdir(filepath.Join(c.RootDirectory, "revalidations")); err != nil {
			return empty, err
		}
		if err := stepMkdir(filepath.Join(c.RootDirectory, "resource-checks")); err != nil {
			return empty, err
		}
		if docker != nil {
			for _, relative := range []string{"targets", "targets/session", "targets/session/runs", "targets/session/runs/session-tools", "cache", "cache/agent"} {
				if err := stepMkdir(filepath.Join(c.RootDirectory, relative)); err != nil {
					return empty, err
				}
			}
			if err := execution.CreateResourceRegistry(c.RootDirectory, *host.Resources); err != nil {
				return empty, err
			}
		}
	}
	clientConfig.BudgetProfile = &host.Capabilities.Profile
	model, err := deepseek.New(clientConfig)
	if err != nil {
		return empty, err
	}
	toolConfig := repotools.Config{Workspace: c.Workspace, ReadOnlyRoots: c.ReadOnlyRoots, ProtectedPaths: c.ProtectedPaths}
	if docker != nil {
		owner := stepOwner(host)
		backend, err := execution.WithResourceOwner(execution.NewResourceGuard(docker), owner)
		if err != nil {
			return empty, err
		}
		mounts := []string{}
		for _, path := range c.ReadOnlyRoots {
			mounts = append(mounts, path)
		}
		toolConfig.GoCheck = &repotools.GoCheckConfig{Backend: backend, ReadOnlyDirs: mounts, CacheDir: filepath.Join(c.RootDirectory, "cache/agent")}
	}
	tools, err := repotools.New(toolConfig)
	if err != nil {
		return empty, err
	}
	// Static records must also be checked for a terminal read-only reentry;
	// stepresume correctly skips activation/resource callbacks in that case.
	if docker != nil {
		entries, err := execution.ReadResources(c.RootDirectory, *host.Resources)
		if err != nil {
			return empty, err
		}
		if err := stepValidateResources(host, entries); err != nil {
			return empty, err
		}
	} else if _, err := os.Lstat(filepath.Join(c.RootDirectory, "resources")); !errors.Is(err, os.ErrNotExist) {
		return empty, errors.Join(errors.New("file-only session has unexpected execution resource records"), err)
	}
	effects := map[string]stepresume.Effect{"list_files": stepresume.ReadOnly, "read_file": stepresume.ReadOnly, "search": stepresume.ReadOnly, "replace_text": stepresume.WorkspaceWrite}
	if docker != nil {
		effects["go_check"] = stepresume.ReadOnly
	}
	binding := stepDigest(host)
	config := stepresume.Config{Directory: filepath.Join(c.RootDirectory, "session"), Workspace: c.Workspace, BindingSHA256: binding,
		ResourceScope: "step-host-" + binding, Effects: effects, Profile: host.Capabilities.Profile, BudgetLimits: c.Budget, Deadline: c.Deadline,
		Loop: agent.Loop{ModelName: c.Model.Name, Model: model, Executor: tools, Tools: tools.Specs(), Limits: c.Limits.agentLimits(), CompletionPolicy: c.CompletionPolicy}}
	config.CheckResources = stepResources(host, docker, lease, cleanup, config.ResourceScope)
	if retryModel {
		return stepresume.RetryModelFailure(ctx, config)
	}
	if resume {
		return stepresume.Resume(ctx, config)
	}
	return stepresume.Start(ctx, config, c.Initial)
}

func stepHostPlan(h stepHost) string {
	h.Resources = nil
	return stepDigest(h)
}

func stepSaveRevalidation(root string, c deepseek.Capabilities) error {
	// MkdirTemp is exclusive; never reuse an observation identity after failure.
	dir, err := os.MkdirTemp(filepath.Join(root, "revalidations"), "check-")
	if err != nil {
		return err
	}
	if err := syncBatchDirectory(filepath.Dir(dir)); err != nil {
		return err
	}
	if err := writeBatchFile(filepath.Join(dir, "models.json"), c.Response); err != nil {
		return err
	}
	return stepWriteJSON(filepath.Join(dir, "capabilities.json"), c)
}

// New work includes local input capture, discovery and backend initialization.
// Historical reentry after expiry has a separate bounded inspection/cleanup
// window, and stepresume still refuses new activation after the original cutoff.
func stepExecutionContext(parent context.Context, c stepRequest, resume bool) (context.Context, context.CancelFunc) {
	deadline := c.Deadline
	if resume && !deadline.After(time.Now()) {
		deadline = time.Now().Add(30 * time.Second)
	}
	return runlimit.WithDeadline(parent, deadline)
}

func writeBatchFile(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	err = errors.Join(writeErr, file.Sync(), file.Close())
	if err != nil {
		return err
	}
	return syncBatchDirectory(filepath.Dir(path))
}

func syncBatchDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
