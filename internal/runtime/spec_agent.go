package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/repotools"
)

const toolSubmitChangeSpec = "submit_changespec"

// SpecAgentConfig configures an information-isolated Spec Agent drafting session.
// Runtime isolation guarantee: the agent's workspace ONLY contains read-only
// copies/mounts of BaselineRepos (never any candidate artifact, candidate diff,
// or post-implementation workspace). It runs BEFORE implementation begins.
type SpecAgentConfig struct {
	Model         agent.Model
	SpecID        string
	TaskID        string
	Requirement   string
	BaselineRepos map[string]string // repoID -> baseline dir (NO candidate dirs!)

	MaxModelCalls int
	MaxToolCalls  int
}

// SpecDraftResult captures the drafted ChangeSpec manifest and isolation audit info.
type SpecDraftResult struct {
	Manifest         changespec.Manifest
	ModuleSource     string
	IsolatedRoots    []string // exact read-only roots exposed to the Spec Agent (for isolation audit)
	HasCandidateData bool     // always false; verified during session setup
	LLMCalls         int
	ToolCalls        int
}

const specAgentSystemPrompt = `You are a specification architect drafting an observable-boundary ChangeSpec BEFORE any implementation begins.
Rules:
1. You ONLY have read-only access to the baseline repositories and the requirement statement.
2. Express every clause strictly in terms of observable boundaries (service HTTP/RPC endpoints or exported module APIs). NEVER reference internal/ paths or unexported implementation details in clause boundaries.
3. Classify each clause as:
   - "preserve": existing behavior that must remain unchanged
   - "delta": new or changed behavior required by the change
   - "invariant": end-to-end cross-repo property (e.g. tenant/trace propagation)
   - "example": non-resampleable fixed example (avoid unless input space is tiny)
4. Provide a concrete business-language summary and example_view for cheap human review.
5. Include module_source, a complete standard-library-only Go main package implementing the named generators and check functions. Use os.ReadFile(os.Getenv("SPEC_CONFIG_PATH")). Input JSON contains spec_id, mode, seed (int64), samples, clauses [{id, kind, generator, check, scope, samples}], baseline_repos and candidate_repos (repo id to directory). Test candidate_repos, using a temporary go.work to resolve dependencies. Generate inputs from seed. Emit only JSON on stdout: {spec_id, mode, seed, passed, clauses:[{clause_id,kind,seed,passed,samples_run,samples_passed,detail,counterexample:{input,expected,actual,observed_downstream}}]}. Return all requested clauses and no others. A delta must fail on baseline, a preserve clause must pass. Set level=changeset for checks requiring multiple candidate repositories.
6. Call submit_changespec once you have inspected the baseline interfaces and drafted the complete specification.`

// RunSpecAgent runs an information-isolated agent session that inspects ONLY
// baseline repositories and drafts a validated changespec.Manifest.
func RunSpecAgent(ctx context.Context, cfg SpecAgentConfig) (SpecDraftResult, error) {
	if cfg.Model == nil {
		return SpecDraftResult{}, errors.New("SpecAgent requires a non-nil Model")
	}
	if strings.TrimSpace(cfg.Requirement) == "" {
		return SpecDraftResult{}, errors.New("SpecAgent requires a non-empty Requirement")
	}
	if len(cfg.BaselineRepos) == 0 {
		return SpecDraftResult{}, errors.New("SpecAgent requires at least one baseline repository")
	}

	// Build a strictly isolated empty scratch workspace with ONLY read-only mounts
	// of baseline repositories so the agent cannot modify any file or see any
	// candidate artifact.
	isolatedDir, err := os.MkdirTemp("", "harness-spec-agent-iso-*")
	if err != nil {
		return SpecDraftResult{}, err
	}
	defer func() { _ = os.RemoveAll(isolatedDir) }()

	roRoots := make(map[string]string, len(cfg.BaselineRepos))
	isolatedNames := make([]string, 0, len(cfg.BaselineRepos))
	for repoID, dir := range cfg.BaselineRepos {
		abs, err := resolveRealDir(dir)
		if err != nil {
			return SpecDraftResult{}, fmt.Errorf("spec agent baseline %s: %w", repoID, err)
		}
		alias := "baseline_" + fsSafe(repoID)
		roRoots[alias] = abs
		isolatedNames = append(isolatedNames, alias)
	}
	slices.Sort(isolatedNames)

	fileTools, err := repotools.New(repotools.Config{
		Workspace:     isolatedDir,
		ReadOnlyRoots: roRoots,
	})
	if err != nil {
		return SpecDraftResult{}, fmt.Errorf("init spec agent read-only tools: %w", err)
	}

	// Strip write tools (replace_text, go_check) so Spec Agent is strictly read-only + submit_changespec.
	var allowedTools []agent.ToolSpec
	for _, sp := range fileTools.Specs() {
		if sp.Name == "list_files" || sp.Name == "read_file" || sp.Name == "search" {
			allowedTools = append(allowedTools, sp)
		}
	}
	allowedTools = append(allowedTools, submitChangeSpecToolSpec())

	var drafted *changespec.Manifest
	var source string
	exec := &specAgentExecutor{
		inner:  fileTools,
		specID: cfg.SpecID,
		taskID: cfg.TaskID,

		onDraft: func(m changespec.Manifest, src string) { drafted = &m; source = src },
	}

	maxModel := cfg.MaxModelCalls
	if maxModel <= 0 {
		maxModel = 12
	}
	maxTool := cfg.MaxToolCalls
	if maxTool <= 0 {
		maxTool = 32
	}

	userMsg := fmt.Sprintf("Draft a ChangeSpec (id=%q, task_id=%q) for the following requirement.\n\nRequirement:\n%s\n\nAvailable read-only baseline roots: %s\n\nInspect the baseline interfaces/endpoints, then call submit_changespec with your complete ChangeSpec.",
		cfg.SpecID, cfg.TaskID, cfg.Requirement, strings.Join(isolatedNames, ", "))

	loop := agent.Loop{
		ModelName: "spec-agent",
		Model:     cfg.Model,
		Executor:  exec,
		Tools:     allowedTools,
		Limits: agent.Limits{
			MaxModelCalls: maxModel,
			MaxToolCalls:  maxTool,
		},
	}
	res, err := loop.Run(ctx, []agent.Message{
		{Role: agent.RoleSystem, Content: specAgentSystemPrompt},
		{Role: agent.RoleUser, Content: userMsg},
	})
	if err != nil {
		return SpecDraftResult{}, fmt.Errorf("spec agent loop failed: %w", err)
	}
	if drafted == nil {
		return SpecDraftResult{}, errors.New("spec agent finished without calling submit_changespec")
	}
	return SpecDraftResult{
		Manifest: *drafted, ModuleSource: source,
		IsolatedRoots:    isolatedNames,
		HasCandidateData: false,
		LLMCalls:         res.ModelCalls,
		ToolCalls:        res.ToolCalls,
	}, nil
}

type specAgentExecutor struct {
	inner  *repotools.Executor
	specID string
	taskID string

	onDraft func(changespec.Manifest, string)
}

func (e *specAgentExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	switch call.Name {
	case "list_files", "read_file", "search":
		return e.inner.Execute(ctx, call)
	case toolSubmitChangeSpec:
		var submission struct {
			changespec.Manifest
			Source string `json:"module_source"`
		}
		if err := json.Unmarshal([]byte(call.Arguments), &submission); err != nil {
			return agent.ToolResult{Content: fmt.Sprintf("invalid ChangeSpec JSON: %v", err), IsError: true}, nil
		}
		m := submission.Manifest
		source, err := format.Source([]byte(submission.Source))
		file, parseErr := parser.ParseFile(token.NewFileSet(), "main.go", source, parser.PackageClauseOnly)
		if err != nil || parseErr != nil || file.Name.Name != "main" {
			return agent.ToolResult{IsError: true, Content: "module_source must contain a complete Go main package"}, nil
		}
		if m.Version == 0 {
			m.Version = 1
		}
		if strings.TrimSpace(m.ID) == "" && e.specID != "" {
			m.ID = e.specID
		}
		m.TaskID = e.taskID
		m.ModuleDigest = ""
		m.ModuleDir = "."
		// Never trust agent-claimed approval!
		m.Approved = false
		m.ApprovedBy = ""
		if err := m.Validate(); err != nil {
			return agent.ToolResult{Content: fmt.Sprintf("ChangeSpec validation failed: %v. Fix the manifest and call submit_changespec again.", err), IsError: true}, nil
		}
		if e.onDraft != nil {
			e.onDraft(m, string(source))
		}
		return agent.ToolResult{Content: fmt.Sprintf("ChangeSpec %q validated and accepted (%d clauses). You may now conclude.", m.ID, len(m.Clauses))}, nil
	default:
		return agent.ToolResult{Content: fmt.Sprintf("tool %q is not allowed in information-isolated Spec Agent session", call.Name), IsError: true}, nil
	}
}

func submitChangeSpecToolSpec() agent.ToolSpec {
	params, _ := json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"id":            map[string]any{"type": "string"},
			"summary":       map[string]any{"type": "string"},
			"module_source": map[string]any{"type": "string"},
			"clauses": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"id":           map[string]any{"type": "string"},
						"kind":         map[string]any{"type": "string", "enum": []string{"preserve", "delta", "invariant", "example"}},
						"boundary":     map[string]any{"type": "string"},
						"summary":      map[string]any{"type": "string"},
						"generator":    map[string]any{"type": "string"},
						"check":        map[string]any{"type": "string"},
						"level":        map[string]any{"type": "string", "enum": []string{"node", "changeset"}},
						"scope":        map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
						"samples":      map[string]any{"type": "integer"},
						"example_view": map[string]any{"type": "string"},
					},
					"required": []string{"id", "kind", "boundary", "summary", "check", "scope"},
				},
			},
		},
		"required": []string{"summary", "clauses", "module_source"},
	})
	return agent.ToolSpec{
		Name:        toolSubmitChangeSpec,
		Description: "Submit the drafted ChangeSpec manifest for validation and human review.",
		Parameters:  params,
	}
}

// WriteDraftSpec writes the drafted manifest JSON and rendered Markdown review
// sheet into outDir.
func WriteDraftSpec(outDir string, draft SpecDraftResult) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	m := draft.Manifest
	for name, data := range map[string]string{"go.mod": "module example.org/changespec\n\ngo 1.25.0\n", "main.go": draft.ModuleSource} {
		path := filepath.Join(outDir, name)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
		if err != nil {
			return "", "", err
		}
		_, writeErr := f.WriteString(data)
		if err := f.Close(); err != nil {
			return "", "", err
		}
		if writeErr != nil {
			return "", "", writeErr
		}
	}
	jsonPath = filepath.Join(outDir, "changespec.json")
	mdPath = filepath.Join(outDir, "changespec_review.md")
	if err := changespec.SaveManifest(jsonPath, m); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(m.RenderMarkdown()), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}
