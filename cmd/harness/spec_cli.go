package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/eval"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

const defaultQwenEndpoint = "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions"

// buildProviderModelFactory constructs a model factory for "deepseek" (default)
// or "qwen" (DashScope OpenAI-compatible API).
func buildProviderModelFactory(provider string) (func() (agent.Model, error), error) {
	loadDotEnv(".env")
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "", "deepseek":
		return buildDeepSeekFactory()
	case "qwen", "dashscope":
		apiKey := strings.TrimSpace(os.Getenv("QWEN_API_KEY"))
		if apiKey == "" {
			apiKey = strings.TrimSpace(os.Getenv("DASHSCOPE_API_KEY"))
		}
		if apiKey == "" {
			return nil, errors.New("QWEN_API_KEY or DASHSCOPE_API_KEY environment variable (or .env entry) is required for provider=qwen")
		}
		modelName := strings.TrimSpace(os.Getenv("QWEN_MODEL"))
		if modelName == "" {
			modelName = strings.TrimSpace(os.Getenv("DASHSCOPE_MODEL"))
		}
		if modelName == "" {
			modelName = "qwen-plus"
		}
		baseURL := strings.TrimSpace(os.Getenv("QWEN_BASE_URL"))
		if baseURL == "" {
			baseURL = strings.TrimSpace(os.Getenv("DASHSCOPE_BASE_URL"))
		}
		if baseURL == "" {
			baseURL = defaultQwenEndpoint
		}
		return func() (agent.Model, error) {
			return deepseek.New(deepseek.Config{
				APIKey:       apiKey,
				Model:        modelName,
				Endpoint:     baseURL,
				OmitThinking: true,
			})
		}, nil
	default:
		return nil, fmt.Errorf("unsupported provider %q (want deepseek or qwen)", provider)
	}
}

func cmdSpec(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		printSpecUsage()
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "draft":
		return cmdSpecDraft(ctx, rest)
	case "check":
		return cmdSpecCheck(ctx, rest)
	case "render":
		return cmdSpecRender(rest)
	case "approve":
		return cmdSpecApprove(ctx, rest)
	default:
		printSpecUsage()
		return fmt.Errorf("unknown spec subcommand %q", sub)
	}
}

func printSpecUsage() {
	fmt.Print(`harness spec — Draft, self-check, render, and approve ChangeSpecs

Usage:
  harness spec draft   --spec <changeset.json> --goal <text> --out <dir> [--id <spec_id>] [--provider deepseek|qwen]
  harness spec check   --changespec <changespec.json> [--task <T01> | --baseline <base.json> --reference <ref.json>] [--unsafe-local]
  harness spec render  --changespec <changespec.json>
  harness spec approve --changespec <changespec.json> --by <reviewer> [--baseline <base.json> --reference <ref.json>] [--unsafe-local]
`)
}

func cmdSpecDraft(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("spec draft", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec (baseline repos)")
	goal := fs.String("goal", "", "requirement description")
	outDir := fs.String("out", "", "output directory for changespec.json and review markdown")
	specID := fs.String("id", "", "optional ChangeSpec ID")
	provider := fs.String("provider", "deepseek", "model provider (deepseek|qwen)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*specPath) == "" || strings.TrimSpace(*goal) == "" || strings.TrimSpace(*outDir) == "" {
		return errors.New("--spec, --goal, and --out are required")
	}
	csSpec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	factory, err := buildProviderModelFactory(*provider)
	if err != nil {
		return err
	}
	model, err := factory()
	if err != nil {
		return err
	}

	baseRepos := make(map[string]string, len(csSpec.Repos))
	for _, r := range csSpec.Repos {
		if r.Dir == "" {
			return fmt.Errorf("repo %s requires local dir for spec drafting", r.ID)
		}
		baseRepos[r.ID] = r.Dir
	}
	id := strings.TrimSpace(*specID)
	if id == "" {
		id = "spec-" + csSpec.ID
	}

	res, err := runtime.RunSpecAgent(ctx, runtime.SpecAgentConfig{
		Model:         model,
		SpecID:        id,
		Requirement:   *goal,
		BaselineRepos: baseRepos,
	})
	if err != nil {
		return err
	}
	jsonPath, mdPath, err := runtime.WriteDraftSpec(*outDir, res)
	if err != nil {
		return err
	}
	fmt.Printf("Drafted ChangeSpec %s (%d clauses, %d LLM calls, isolated baseline roots: %v)\n  JSON:   %s\n  Review: %s\n",
		res.Manifest.ID, len(res.Manifest.Clauses), res.LLMCalls, res.IsolatedRoots, jsonPath, mdPath)
	return nil
}

func cmdSpecCheck(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("spec check", flag.ContinueOnError)
	basePath := fs.String("baseline", "", "baseline ChangeSet JSON with local repository directories")
	refPath := fs.String("reference", "", "reference ChangeSet JSON with local repository directories")
	local := fs.Bool("unsafe-local", false, "run trusted specifications and fixtures directly on host")
	csPath := fs.String("changespec", "", "path to changespec.json")
	taskFlag := fs.String("task", "", "optional benchmark task ID (e.g. T01) for baseline + reference + fault strength self-check")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*csPath) == "" {
		return errors.New("--changespec is required")
	}
	manifest, err := changespec.LoadManifest(*csPath)
	if err != nil {
		return err
	}
	fmt.Printf("Schema & observable-boundary check PASSED: %s (%d clauses, digest=%s)\n",
		manifest.ID, len(manifest.Clauses), manifest.Digest()[:16])

	return checkSpecFixtures(ctx, manifest, *taskFlag, *basePath, *refPath, *local)
}

func checkSpecFixtures(ctx context.Context, manifest changespec.Manifest, taskFlag, basePath, refPath string, local bool) error {
	var backend execution.Executor = execution.Local{}
	if !local {
		d, err := execution.NewDocker(ctx, execution.DockerConfig{})
		if err != nil {
			return err
		}
		backend = d
	}
	if basePath != "" || refPath != "" {
		load := func(path string) (map[string]string, error) {
			cs, err := runtime.LoadChangeSetSpec(path)
			if err != nil {
				return nil, err
			}
			dirs := map[string]string{}
			for _, r := range cs.Repos {
				if r.Dir == "" {
					return nil, fmt.Errorf("missing directory for %s", r.ID)
				}
				dirs[r.ID] = r.Dir
			}
			if len(dirs) == 0 {
				return nil, errors.New("empty fixture")
			}
			return dirs, nil
		}
		base, err := load(basePath)
		if err != nil {
			return err
		}
		ref, err := load(refPath)
		if err != nil {
			return err
		}
		for _, cl := range manifest.Clauses {
			for _, id := range cl.Scope {
				if base[id] == "" || ref[id] == "" {
					return fmt.Errorf("missing baseline/reference repo %s", id)
				}
			}
		}
		return checkSpecPair(ctx, manifest, backend, base, ref, nil)
	}
	taskID := strings.TrimSpace(taskFlag)
	if taskID == "" {
		taskID = manifest.TaskID
	}
	if taskID == "" {
		return errors.New("self-check requires a task or both --baseline and --reference")
	}
	task, ok := eval.FindTask(taskID)
	if !ok {
		return fmt.Errorf("unknown benchmark task %q", taskID)
	}
	topo, err := multirepo.LoadTopology()
	if err != nil {
		return err
	}
	svcs := make(map[string]changespec.ServiceConfig, len(topo.Services))
	for k, s := range topo.Services {
		svcs[k] = changespec.ServiceConfig{MainPkg: s.MainPkg, Args: s.Args, Env: s.Env, Port: s.Port, ReadyHTTP: s.ReadyHTTP}
	}

	tmpDir, err := os.MkdirTemp("", "harness-speccheck-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	rawBase, err := multirepo.MaterializeBaseline(filepath.Join(tmpDir, "base"))
	if err != nil {
		return err
	}
	refWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpDir, "ref"))
	if err != nil {
		return err
	}
	if task.ApplyExternalChanges != nil {
		if err := task.ApplyExternalChanges(refWS); err != nil {
			return err
		}
	}
	if _, err := verification.ApplyReference(refWS, task.ID); err != nil {
		return err
	}
	return checkSpecPair(ctx, manifest, backend, rawBase.Repos, refWS.Repos, svcs)
}
func checkSpecPair(ctx context.Context, manifest changespec.Manifest, backend execution.Executor, base, ref map[string]string, svcs map[string]changespec.ServiceConfig) error {
	baseRes, err := changespec.RunBaselineSelfCheck(ctx, changespec.RunRequest{Backend: backend,
		Manifest:      manifest,
		Samples:       4,
		BaselineRepos: base,
		Services:      svcs,
	})
	if err != nil {
		return err
	}
	fmt.Printf("Baseline self-check: passed=%v (delta_failed=%d/%d, preserve_passed=%d/%d)\n",
		baseRes.Passed, baseRes.DeltaFailed, baseRes.DeltaChecked, baseRes.PreservePass, baseRes.PreserveCount)
	for _, v := range baseRes.Violations {
		fmt.Printf("  VIOLATION: %s\n", v)
	}

	ocRes, err := changespec.RunOverConstraintCheck(ctx, changespec.RunRequest{Backend: backend,
		Manifest:       manifest,
		Samples:        6,
		BaselineRepos:  base,
		CandidateRepos: ref,
		Services:       svcs,
	})
	if err != nil {
		return err
	}
	fmt.Printf("Reference over-constraint check: passed=%v (%d/%d clauses passed)\n",
		ocRes.Passed, ocRes.ClausesPassed, ocRes.ClausesTotal)
	for _, v := range ocRes.OverConstrained {
		fmt.Printf("  OVER-CONSTRAINED: %s\n", v)
	}
	if !baseRes.Passed || !ocRes.Passed {
		return errors.New("changespec self-check failed")
	}
	return nil
}

func cmdSpecRender(args []string) error {
	fs := flag.NewFlagSet("spec render", flag.ContinueOnError)
	csPath := fs.String("changespec", "", "path to changespec.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*csPath) == "" {
		return errors.New("--changespec is required")
	}
	m, err := changespec.LoadManifest(*csPath)
	if err != nil {
		return err
	}
	fmt.Print(m.RenderMarkdown())
	return nil
}

func cmdSpecApprove(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("spec approve", flag.ContinueOnError)
	basePath := fs.String("baseline", "", "baseline ChangeSet JSON with local repository directories")
	refPath := fs.String("reference", "", "reference ChangeSet JSON with local repository directories")
	local := fs.Bool("unsafe-local", false, "run trusted specifications and fixtures directly on host")
	csPath := fs.String("changespec", "", "path to changespec.json")
	by := fs.String("by", "operator", "approver identity")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*csPath) == "" {
		return errors.New("--changespec is required")
	}
	m, err := changespec.LoadManifest(*csPath)
	if err != nil {
		return err
	}
	m.ModuleDigest = ""
	if err := m.PinModule(); err != nil {
		return err
	}
	if err := checkSpecFixtures(ctx, m, "", *basePath, *refPath, *local); err != nil {
		return err
	}
	m.Approved = true
	m.ApprovedBy = strings.TrimSpace(*by)
	if err := changespec.SaveManifest(*csPath, m); err != nil {
		return err
	}
	fmt.Printf("Approved ChangeSpec %s by %s (digest=%s)\n", m.ID, m.ApprovedBy, m.Digest())
	return nil
}
