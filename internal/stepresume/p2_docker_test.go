package stepresume

// Docker faults are deliberately external to the worker. Recovery alone owns
// cleanup, under the worker's original host and session writer locks.
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/task"
)

const p2DockerRun = "targets/session/runs/session-tools"

func p2DockerRegistry(job p2Job) execution.ResourceRegistry {
	sha := digest(job)
	return execution.ResourceRegistry{SchemaVersion: 1, CampaignID: "p2-" + sha[:32], PlanSHA256: sha, Policy: job.Policy}
}

func p2DockerOwner(job p2Job) execution.ResourceOwner {
	return execution.ResourceOwner{Root: job.Root, Registry: p2DockerRegistry(job), TargetID: "session", RunID: "session-tools", RunDirectory: p2DockerRun}
}

func p2ActualDocker(ctx context.Context, job p2Job) (*execution.Docker, error) {
	if job.Docker.Kind != execution.KindDocker || job.Policy.Validate() != nil {
		return nil, errors.New("P2 requires the frozen Docker backend and resource policy")
	}
	d, err := execution.NewDocker(ctx, execution.DockerConfig{Image: job.Docker.Image, CPUs: job.Docker.CPUs, MemoryBytes: job.Docker.MemoryBytes, Pids: job.Docker.Pids})
	if err != nil {
		return nil, err
	}
	if d.Info() != job.Docker {
		return nil, errors.New("actual Docker image or limits differ from the frozen job")
	}
	policy, err := d.ResourcePolicy(ctx)
	if err != nil || policy != job.Policy {
		return nil, errors.Join(errors.New("actual Docker context or engine differs from the frozen job"), err)
	}
	return d, nil
}

// The parent holds the host writer lock before preparing this inventory.
func p2PrepareDocker(ctx context.Context, job p2Job) error {
	if _, err := p2ActualDocker(ctx, job); err != nil {
		return err
	}
	for _, path := range []string{p2DockerRun, "cache", "resource-checks", "docker-faults"} {
		if err := os.MkdirAll(filepath.Join(job.Root, filepath.FromSlash(path)), 0700); err != nil {
			return err
		}
	}
	for _, name := range []string{"go.mod", "value_test.go", "value.txt"} {
		st, err := os.Lstat(filepath.Join(job.Root, "workspace", name))
		if err != nil || !st.Mode().IsRegular() {
			return errors.Join(fmt.Errorf("P2 Docker workspace requires a regular %s", name), err)
		}
	}
	return execution.CreateResourceRegistry(job.Root, p2DockerRegistry(job))
}

func p2DockerValidate(job p2Job, entries []execution.ResourceEntry) error {
	workspace, err := filepath.EvalSymlinks(filepath.Join(job.Root, "workspace"))
	if err != nil {
		return err
	}
	registry := p2DockerRegistry(job)
	for _, entry := range entries {
		if err := execution.ValidateResourceEntry(entry, registry); err != nil {
			return err
		}
		i, owner := entry.Intent, entry.Intent.Owner
		// Root is intentionally omitted from persisted ResourceOwner JSON.
		if owner.Registry != registry || owner.TargetID != "session" || owner.RunID != "session-tools" || owner.RunDirectory != p2DockerRun || i.Image != job.Docker.Image {
			return errors.New("P2 resource owner or image differs from the frozen job")
		}
		if len(i.Mounts) != 1 || i.Mounts[0] != (execution.ResourceMount{Source: workspace, Destination: "/workspace/" + filepath.Base(workspace), ReadOnly: true}) {
			return errors.New("P2 resource must mount only the read-only workspace")
		}
	}
	return nil
}

// Every observation gets its own directory; later checks never replace earlier
// evidence, including unsuccessful read-only reconciliations.
func p2DockerSave(root, directory string, value any) error {
	dir, err := os.MkdirTemp(filepath.Join(root, directory), "observation-")
	if err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(dir)); err != nil {
		return err
	}
	return publish(filepath.Join(dir, "report.json"), value, false, nil)
}

func p2DockerReport(job p2Job, action string, report execution.ResourceReport, observed error) error {
	message := ""
	if observed != nil {
		message = observed.Error()
	}
	return p2DockerSave(job.Root, "resource-checks", struct {
		Action string                   `json:"action"`
		At     time.Time                `json:"at"`
		Report execution.ResourceReport `json:"report"`
		Error  string                   `json:"error,omitempty"`
	}{action, time.Now().UTC(), report, message})
}

func p2DockerConfig(t *testing.T, job p2Job, c Config, active bool, round int) (Config, error) {
	t.Helper()
	docker, err := p2ActualDocker(context.Background(), job)
	if err != nil {
		return c, err
	}
	if _, err := execution.ReadResources(job.Root, p2DockerRegistry(job)); err != nil {
		return c, err
	}
	backend, err := execution.WithResourceOwner(execution.NewResourceGuard(&p2DockerBackend{Executor: docker, job: job, active: active, round: round}), p2DockerOwner(job))
	if err != nil {
		return c, err
	}
	builds := []task.BuildConfiguration{{ID: "default"}}
	if job.Case.ID == "D4" {
		builds = append(builds, task.BuildConfiguration{ID: "second", Tags: []string{"p2second"}})
	}
	protected := []string{}
	for _, f := range job.Initial {
		if !f.Directory && f.Path != "value.txt" {
			protected = append(protected, f.Path)
		}
	}
	tools, err := repotools.New(repotools.Config{Workspace: c.Workspace, ProtectedPaths: protected, GoCheck: &repotools.GoCheckConfig{Backend: backend, CacheDir: filepath.Join(job.Root, "cache"), BuildConfigurations: builds}})
	if err != nil {
		return c, err
	}
	c.Loop.Executor = p2Tools{ToolExecutor: tools, job: job, active: active, round: round}
	c.Loop.Tools = tools.Specs()
	c.Loop.Model = p2DockerModel{p2Model{job: job, active: active, round: round}}
	c.Effects["go_check"] = ReadOnly
	// Start/Resume/restart call this while holding the original session lock;
	// the worker also holds the host lock throughout. The final caller must
	// reacquire its session lock before invoking this callback.
	c.CheckResources = func(ctx context.Context) (ResourceEvidence, error) {
		evidence := ResourceEvidence{Scope: c.ResourceScope}
		entries, err := execution.ReadResources(job.Root, p2DockerRegistry(job))
		if err != nil {
			return evidence, err
		}
		if err := p2DockerValidate(job, entries); err != nil {
			return evidence, err
		}
		report, err := docker.ReconcileResources(ctx, job.Root, p2DockerRegistry(job), false)
		if saveErr := p2DockerReport(job, "read_only", report, err); saveErr != nil {
			return evidence, errors.Join(err, saveErr)
		}
		if err != nil || !report.Stopped {
			// This is the frozen experiment recovery policy. Reconcile verifies
			// exact IDs, image, labels and mounts; it never sweeps other jobs.
			cleaned, cleanErr := docker.ReconcileResources(ctx, job.Root, p2DockerRegistry(job), true)
			if saveErr := p2DockerReport(job, "cleanup", cleaned, cleanErr); saveErr != nil {
				return evidence, errors.Join(cleanErr, saveErr)
			}
			if cleanErr != nil {
				return evidence, cleanErr
			}
			report, err = docker.ReconcileResources(ctx, job.Root, p2DockerRegistry(job), false)
			if saveErr := p2DockerReport(job, "after_cleanup", report, err); saveErr != nil {
				return evidence, errors.Join(err, saveErr)
			}
		}
		if err != nil || !report.Stopped {
			return evidence, errors.Join(execution.ErrResourcesUnknown, err)
		}
		evidence.Quiescent, evidence.CheckedAt = true, time.Now().UTC()
		return evidence, nil
	}
	return c, nil
}

type p2DockerModel struct{ p2Model }

func (m p2DockerModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	r, err := m.p2Model.Complete(ctx, messages, tools)
	if err != nil || len(tools) == 0 {
		return r, err
	}
	for _, call := range r.ToolCalls {
		if call.ID == "edit-two" {
			r.ToolCalls = append(r.ToolCalls, agent.ToolCall{ID: "check-final", Name: "go_check", Arguments: `{"kind":"test"}`})
			return r, nil
		}
	}
	if r.Finish == agent.FinishStop {
		for _, msg := range messages {
			if msg.Role == agent.RoleTool && msg.ToolCallID == "check-final" && !msg.IsError && strings.HasPrefix(msg.Content, "go test passed\n") {
				return r, nil
			}
		}
		return agent.Reply{}, errors.New("P2 final response requires a successful real Docker go_check")
	}
	return r, nil
}

type p2DockerBackend struct {
	execution.Executor
	job      p2Job
	active   bool
	round    int
	commands int
}

func (b *p2DockerBackend) Run(ctx context.Context, req execution.Request) (execution.Result, error) {
	b.commands++
	target := 1
	if b.job.Case.ID == "D4" {
		target = 2
	}
	fault := b.active && b.commands == target
	if fault {
		req.Args = append([]string{"sh", "-c", `sleep 60; exec "$@"`, "p2-wait"}, req.Args...)
	}
	r, err := b.Executor.Run(ctx, req)
	if fault {
		p2Block(b.job, b.round, "docker_return_before_tool_result")
	}
	return r, err
}

type p2DockerContainer struct {
	ID     string `json:"Id"`
	Name   string
	Image  string
	Config struct{ Labels map[string]string }
	State  struct {
		Running  bool
		Status   string
		ExitCode int
	}
	Mounts []struct {
		Type, Source, Destination string
		RW                        bool
	}
}

func p2DockerCommand(ctx context.Context, job p2Job, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, "docker", append([]string{"--context", job.Policy.Context}, args...)...)
	out, err := command.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("P2 external docker %s: %w: %s", args[0], err, out)
	}
	return out, nil
}

func p2InspectFaultContainer(ctx context.Context, job p2Job, entry execution.ResourceEntry) (p2DockerContainer, error) {
	var c p2DockerContainer
	if entry.Created == nil || !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(entry.Created.ContainerID) {
		return c, errors.New("external Docker fault requires a recorded full container ID")
	}
	data, err := p2DockerCommand(ctx, job, "inspect", entry.Created.ContainerID)
	if err != nil {
		return c, err
	}
	var all []p2DockerContainer
	if err := json.Unmarshal(data, &all); err != nil {
		return c, err
	}
	if len(all) != 1 {
		return c, errors.New("external fault did not inspect exactly one container")
	}
	c = all[0]
	i := entry.Intent
	if c.ID != entry.Created.ContainerID || c.Name != "/"+i.Name || c.Image != i.Image {
		return c, errors.New("external fault container identity or image differs")
	}
	labels := map[string]string{"agent-harness.execution": "true", "agent-harness.intent": execution.ResourceDigest(i), "agent-harness.owner": i.Owner.String(), "agent-harness.command": i.CommandID, "agent-harness.registry": execution.ResourceDigest(i.Owner.Registry)}
	for k, v := range labels {
		if c.Config.Labels[k] != v {
			return c, errors.New("external fault container ownership labels differ")
		}
	}
	binds := 0
	tmpfs := false
	for _, mount := range c.Mounts {
		if mount.Type == "tmpfs" && mount.Destination == "/tmp" && mount.Source == "" && mount.RW && !tmpfs {
			tmpfs = true
			continue
		}
		if mount.Type != "bind" || mount.Source != i.Mounts[0].Source || mount.Destination != i.Mounts[0].Destination || mount.RW {
			return c, errors.New("external fault container mounts differ")
		}
		binds++
	}
	if binds != 1 {
		return c, errors.New("external fault container workspace mount is missing or duplicated")
	}
	return c, nil
}

func p2InjectDocker(ctx context.Context, job p2Job) (any, error) {
	if _, err := p2ActualDocker(ctx, job); err != nil {
		return nil, err
	}
	if !p2IsDocker(job) {
		return nil, errors.New("external Docker fault requires a Docker case")
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		entries, err := execution.ReadResources(job.Root, p2DockerRegistry(job))
		if err != nil {
			return nil, err
		}
		if err := p2DockerValidate(job, entries); err != nil {
			return nil, err
		}
		var current *execution.ResourceEntry
		removed := 0
		for n := range entries {
			entry := &entries[n]
			if entry.Removed != nil {
				removed++
				continue
			}
			if entry.Created != nil {
				if current != nil {
					return nil, errors.New("multiple live candidates prevent a precise Docker fault")
				}
				current = entry
			}
		}
		ready := current != nil
		if job.Case.ID == "D4" {
			ready = ready && len(entries) == 2 && removed == 1
		} else {
			ready = ready && len(entries) == 1 && removed == 0
		}
		if ready {
			container, err := p2InspectFaultContainer(ctx, job, *current)
			if err != nil {
				return nil, err
			}
			if container.State.Running {
				// No harness cleanup is called here. These exact-ID operations
				// are the predeclared external fault while the worker owns locks.
				action := "worker_kill_live_container"
				var output []byte
				switch job.Case.ID {
				case "D1", "D4":
					action = "docker_kill"
					output, err = p2DockerCommand(ctx, job, "kill", container.ID)
				case "D3":
					action = "docker_rm_force"
					output, err = p2DockerCommand(ctx, job, "rm", "--force", container.ID)
				case "D2":
				default:
					return nil, errors.New("unregistered external Docker fault")
				}
				message := ""
				if err != nil {
					message = err.Error()
				}
				observation := struct {
					Action    string                  `json:"action"`
					At        time.Time               `json:"at"`
					Entry     execution.ResourceEntry `json:"entry"`
					Container p2DockerContainer       `json:"container_before_fault"`
					Output    string                  `json:"output,omitempty"`
					Error     string                  `json:"error,omitempty"`
				}{action, time.Now().UTC(), *current, container, string(output), message}
				return observation, errors.Join(err, p2DockerSave(job.Root, "docker-faults", observation))
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}
