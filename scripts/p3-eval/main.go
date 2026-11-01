// p3-eval is an experiment host, not a new runtime/profile or migration gate.
// It reuses the frozen runtime's public input, snapshot and Docker primitives.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/stepresume"
	"github.com/secacy/agent-harness/internal/task"
	"github.com/secacy/agent-harness/internal/writer"
	"github.com/secacy/agent-harness/scenarios/rpcx/runner"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: p3-eval snapshot DIR | admission TARGET OUTPUT | check --config JSON --output DIR | discover --model NAME --output DIR")
	}
	switch args[0] {
	case "audit-check":
		if len(args) != 2 {
			return errors.New("audit-check requires one completed reference check root")
		}
		return auditCheck(ctx, args[1], out)
	case "audit-session":
		if len(args) != 2 {
			return errors.New("audit-session requires one stopped step host root")
		}
		return auditSession(ctx, args[1], out)
	case "resources":
		if len(args) != 2 {
			return errors.New("resources requires exactly one stopped step host root")
		}
		root, err := filepath.Abs(args[1])
		if err != nil {
			return err
		}
		lease, err := writer.Open(root)
		if err != nil {
			return err
		}
		defer lease.Close()
		if _, err := os.Stat(filepath.Join(root, "session")); err == nil {
			inner, err := writer.Open(filepath.Join(root, "session"))
			if err != nil {
				return err
			}
			defer inner.Close()
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		// Read just the published backend/registry; no session resume or model.
		data, err := os.ReadFile(filepath.Join(root, "host.json"))
		if err != nil {
			return err
		}
		var host struct {
			Backend   execution.Info              `json:"backend"`
			Resources *execution.ResourceRegistry `json:"resources"`
		}
		if err := json.Unmarshal(data, &host); err != nil {
			return err
		}
		if host.Resources == nil || host.Backend.Kind != execution.KindDocker {
			return errors.New("expected the frozen Docker step resource registry")
		}
		backend, err := execution.NewDocker(ctx, execution.DockerConfig{Image: host.Backend.Image, CPUs: host.Backend.CPUs, MemoryBytes: host.Backend.MemoryBytes, Pids: host.Backend.Pids})
		if err != nil {
			return err
		}
		if backend.Info() != host.Backend {
			return errors.New("step Docker backend identity differs")
		}
		report, err := backend.ReconcileResources(ctx, root, *host.Resources, false)
		if encodeErr := json.NewEncoder(out).Encode(report); encodeErr != nil {
			return encodeErr
		}
		return err
	case "audit-budget":
		if len(args) != 2 {
			return errors.New("audit-budget requires one ledger file")
		}
		var snapshot budget.Snapshot
		if err := readJSON(args[1], &snapshot); err != nil {
			return err
		}
		if err := budget.ValidateSnapshot(snapshot); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(snapshot)
	case "snapshot":
		if len(args) != 2 {
			return errors.New("snapshot requires exactly one directory")
		}
		tree, err := stepresume.Capture(ctx, args[1])
		if err != nil {
			return err
		}
		files := map[string]string{}
		var size int64
		for _, f := range tree {
			if !f.Directory {
				h := sha256.Sum256(f.Data)
				files[f.Path] = hex.EncodeToString(h[:])
				size += int64(len(f.Data))
			}
		}
		return json.NewEncoder(out).Encode(map[string]any{"tree_sha256": tree.Digest(), "entries": len(tree), "content_bytes": size, "files": files})
	case "admission":
		if len(args) != 3 {
			return errors.New("admission requires a Target JSON and a proposed output directory")
		}
		var target task.Target
		if err := readJSON(args[1], &target); err != nil {
			return err
		}
		// Distinguish malformed descriptions from an actual supported-profile refusal.
		if err := target.Validate(); err != nil {
			return err
		}
		err := runner.ValidateTarget(target, args[2])
		message := ""
		if err != nil {
			message = err.Error()
		}
		return json.NewEncoder(out).Encode(map[string]any{"target": target, "supported": err == nil, "error": message, "checked_at": time.Now().UTC()})
	case "check":
		f := flag.NewFlagSet("check", flag.ContinueOnError)
		config := f.String("config", "", "bounded Go verification request")
		output := f.String("output", "", "new evidence directory")
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if *config == "" || *output == "" || f.NArg() != 0 {
			return errors.New("check requires --config and --output, without positional arguments")
		}
		var c checkConfig
		if err := readJSON(*config, &c); err != nil {
			return err
		}
		return check(ctx, c, *output, out)
	case "discover":
		f := flag.NewFlagSet("discover", flag.ContinueOnError)
		model := f.String("model", "", "exact model identity")
		output := f.String("output", "", "new evidence directory")
		maxTokens := f.Int("max-output-tokens", 2048, "bounded requested output")
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if *model == "" || *output == "" || f.NArg() != 0 {
			return errors.New("discover requires --model and --output")
		}
		client, err := deepseek.New(deepseek.Config{APIKey: os.Getenv("DEEPSEEK_API_KEY"), Model: *model, MaxTokens: *maxTokens})
		if err != nil {
			return err
		}
		// GET metadata only. No Complete or other paid request exists in this host.
		caps, err := client.Discover(ctx)
		if err != nil {
			return err
		}
		if err := os.Mkdir(*output, 0700); err != nil {
			return err
		}
		if err := writeFile(filepath.Join(*output, "models.json"), caps.Response); err != nil {
			return err
		}
		if err := writeJSON(filepath.Join(*output, "capabilities.json"), caps); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(caps.Profile)
	default:
		return errors.New("unknown p3-eval operation")
	}
}

func readJSON(path string, v any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	d := json.NewDecoder(io.LimitReader(f, 8<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if err := d.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("exactly one JSON value is required")
	}
	return nil
}

func writeFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	err = errors.Join(err, f.Sync(), f.Close())
	if err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(path, append(b, '\n'))
}

type checkConfig struct {
	Workspace    string   `json:"workspace"`
	ReadOnlyDirs []string `json:"read_only_dirs"`
	Kind         string   `json:"kind"`
	TimeoutSecs  int      `json:"timeout_seconds"`
}

type checkReport struct {
	Version     int                      `json:"version"`
	Config      checkConfig              `json:"config"`
	StartedAt   time.Time                `json:"started_at"`
	FinishedAt  time.Time                `json:"finished_at"`
	WallMS      int64                    `json:"wall_ms"`
	InputSHA256 string                   `json:"input_tree_sha256"`
	AfterSHA256 string                   `json:"after_tree_sha256"`
	Backend     execution.Info           `json:"backend"`
	Result      execution.Result         `json:"result"`
	Resources   execution.ResourceReport `json:"resources"`
	Error       string                   `json:"error,omitempty"`
	Passed      bool                     `json:"passed"`
}

func check(parent context.Context, c checkConfig, output string, out io.Writer) error {
	if c.Kind != "build" && c.Kind != "test" || c.TimeoutSecs < 1 || c.TimeoutSecs > 300 {
		return errors.New("check kind must be build/test with timeout_seconds in [1,300]")
	}
	if !filepath.IsAbs(c.Workspace) || !filepath.IsAbs(output) {
		return errors.New("check workspace and evidence output must be absolute")
	}
	// Include backend discovery and input capture, not just container execution.
	// Individual Docker control operations also have their own 30-second bound.
	ctx, cancel := context.WithTimeout(parent, time.Duration(c.TimeoutSecs)*time.Second)
	defer cancel()
	before, err := stepresume.Capture(ctx, c.Workspace)
	if err != nil {
		return err
	}
	for _, root := range c.ReadOnlyDirs {
		if _, err := stepresume.Capture(ctx, root); err != nil {
			return err
		}
	}
	if err := os.Mkdir(output, 0700); err != nil {
		return err
	}
	lease, err := writer.Create(output)
	if err != nil {
		return err
	}
	defer lease.Close()
	report := checkReport{Version: 1, Config: c, StartedAt: time.Now().UTC(), InputSHA256: before.Digest()}
	// Publish the fixed request before any container can be created.
	if err := writeJSON(filepath.Join(output, "request.json"), c); err != nil {
		return err
	}
	backend, err := execution.NewDocker(ctx, execution.DockerConfig{})
	if err != nil {
		return err
	}
	report.Backend = backend.Info()
	policy, err := backend.ResourcePolicy(ctx)
	if err != nil {
		return err
	}
	plan := execution.ResourceDigest(c)
	registry := execution.ResourceRegistry{SchemaVersion: 1, CampaignID: "p3-" + plan[:32], PlanSHA256: plan, Policy: policy}
	if err := execution.CreateResourceRegistry(output, registry); err != nil {
		return err
	}
	runDir := "targets/reference/runs/check"
	if err := os.MkdirAll(filepath.Join(output, runDir), 0700); err != nil {
		return err
	}
	owned, err := execution.WithResourceOwner(execution.NewResourceGuard(backend), execution.ResourceOwner{Root: output, Registry: registry, TargetID: "reference", RunID: "check", RunDirectory: runDir})
	if err != nil {
		return err
	}
	args := []string{"go", "build", "-o", "/dev/null", "./..."}
	if c.Kind == "test" {
		args = []string{"go", "test", "-json", "-count=1", fmt.Sprintf("-timeout=%ds", c.TimeoutSecs), "./..."}
	}
	request := execution.Request{Args: args, Directory: c.Workspace, ReadOnlyDirs: append([]string{c.Workspace}, c.ReadOnlyDirs...), MaxBytes: 8 << 20}
	report.Result, err = owned.Run(ctx, request)
	if ctx.Err() != nil {
		err = errors.Join(err, ctx.Err())
	}
	// Reconcile now under the same writer lock, even after deadline/cancellation.
	audit, cancelAudit := context.WithTimeout(context.WithoutCancel(parent), 20*time.Second)
	defer cancelAudit()
	var auditErr error
	report.Resources, auditErr = backend.ReconcileResources(audit, output, registry, false)
	err = errors.Join(err, auditErr)
	after, captureErr := stepresume.Capture(audit, c.Workspace)
	err = errors.Join(err, captureErr)
	if captureErr == nil {
		report.AfterSHA256 = after.Digest()
		if report.AfterSHA256 != report.InputSHA256 {
			err = errors.Join(err, errors.New("reference workspace changed during read-only execution"))
		}
	}
	report.FinishedAt = time.Now().UTC()
	report.WallMS = report.FinishedAt.Sub(report.StartedAt).Milliseconds()
	report.Passed = err == nil && report.Result.ExitCode == 0 && report.Resources.Stopped
	if err != nil {
		report.Error = err.Error()
	}
	// Raw output is separate; JSON []byte result fields preserve exact bytes too.
	if e := errors.Join(writeFile(filepath.Join(output, "stdout.log"), report.Result.Stdout), writeFile(filepath.Join(output, "stderr.log"), report.Result.Stderr)); e != nil {
		return e
	}
	if e := writeJSON(filepath.Join(output, "report.json"), report); e != nil {
		return e
	}
	if e := json.NewEncoder(out).Encode(map[string]any{"passed": report.Passed, "exit_code": report.Result.ExitCode, "resources_stopped": report.Resources.Stopped, "error": report.Error, "output": output}); e != nil {
		return e
	}
	return err // A normal failed test remains a recorded result, not a host failure.
}
