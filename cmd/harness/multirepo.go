package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/eval"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/multirepo/graph"
)

type topologyFile struct {
	ServiceEdges []graph.ServiceEdge `json:"service_edges"`
}

func runMultiRepo(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printMultiRepoUsage(stderr)
		return 2
	}
	switch args[0] {
	case "analyze":
		return runMultiRepoAnalyze(ctx, args[1:], stdout, stderr)
	case "eval":
		return runMultiRepoEval(ctx, args[1:], stdout, stderr)
	default:
		printMultiRepoUsage(stderr)
		return 2
	}
}

func printMultiRepoUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  harness multirepo analyze --repo id=dir [--repo id=dir ...] [--topology topology.json]")
	fmt.Fprintln(w, "  harness multirepo eval [--tasks T01,T02,...] [--repeats 1] [--arms baseline_single_agent,multirepo_runtime] [--backend local|docker] [--env-file .env] [--out report.json]")
}

func runMultiRepoAnalyze(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("multirepo analyze", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var repoFlags multiFlag
	fs.Var(&repoFlags, "repo", "repository entry in id=dir format (repeatable)")
	topoPath := fs.String("topology", "", "optional topology.json declaring runtime service_edges")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if len(repoFlags) == 0 {
		fmt.Fprintln(stderr, "error: at least one --repo id=dir is required")
		return 2
	}

	specs := make([]graph.RepoSpec, 0, len(repoFlags))
	for _, entry := range repoFlags {
		id, dir, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(id) == "" || strings.TrimSpace(dir) == "" {
			fmt.Fprintf(stderr, "error: invalid --repo %q (expected id=dir)\n", entry)
			return 2
		}
		specs = append(specs, graph.RepoSpec{ID: strings.TrimSpace(id), Dir: strings.TrimSpace(dir)})
	}

	var edges []graph.ServiceEdge
	if *topoPath != "" {
		raw, err := os.ReadFile(*topoPath)
		if err != nil {
			fmt.Fprintf(stderr, "error reading topology %s: %v\n", *topoPath, err)
			return 1
		}
		var tf topologyFile
		if err := json.Unmarshal(raw, &tf); err != nil {
			fmt.Fprintf(stderr, "error parsing topology %s: %v\n", *topoPath, err)
			return 1
		}
		edges = tf.ServiceEdges
	}

	dag, err := graph.BuildDAGWithTopology(specs, edges)
	if err != nil {
		fmt.Fprintf(stderr, "error building DAG: %v\n", err)
		return 1
	}

	refs := make(map[string]*graph.RepoReferences)
	for _, id := range dag.TopoOrder {
		if len(dag.Nodes[id].CompileDeps) == 0 {
			continue
		}
		r, err := graph.AnalyzeReferences(ctx, dag, id, true)
		if err != nil {
			fmt.Fprintf(stderr, "error analyzing references for %s: %v\n", id, err)
			return 1
		}
		refs[id] = r
	}

	summary := struct {
		TopoOrder    []string                         `json:"topo_order"`
		Layers       [][]string                       `json:"layers"`
		ServiceEdges []graph.ServiceEdge              `json:"service_edges,omitempty"`
		References   map[string]*graph.RepoReferences `json:"references,omitempty"`
	}{
		TopoOrder:    dag.TopoOrder,
		Layers:       dag.Layers,
		ServiceEdges: dag.ServiceEdges,
		References:   refs,
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(summary); err != nil {
		fmt.Fprintf(stderr, "error encoding output: %v\n", err)
		return 1
	}
	return 0
}

func runMultiRepoEval(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("multirepo eval", flag.ContinueOnError)
	fs.SetOutput(stderr)
	tasksFlag := fs.String("tasks", "", "comma-separated task IDs or prefixes (default: all 10 tasks)")
	armsFlag := fs.String("arms", eval.ArmBaseline+","+eval.ArmRuntime, "comma-separated arms")
	repeats := fs.Int("repeats", 1, "repeats per task")
	backendKind := fs.String("backend", "local", "execution backend: local or docker")
	envFile := fs.String("env-file", ".env", "optional .env file containing DEEPSEEK_API_KEY and DEEPSEEK_MODEL")
	modelName := fs.String("model", "", "override DeepSeek model name")
	outPath := fs.String("out", "", "optional JSON report output path")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	envMap := loadDotEnv(*envFile)
	apiKey := os.Getenv("DEEPSEEK_API_KEY")
	if apiKey == "" {
		apiKey = envMap["DEEPSEEK_API_KEY"]
	}
	model := *modelName
	if model == "" {
		model = os.Getenv("DEEPSEEK_MODEL")
	}
	if model == "" {
		model = envMap["DEEPSEEK_MODEL"]
	}
	if model == "" {
		model = "deepseek-chat"
	}
	if strings.TrimSpace(apiKey) == "" {
		fmt.Fprintln(stderr, "error: DEEPSEEK_API_KEY is required (set in environment or --env-file)")
		return 2
	}

	var tasks []eval.TaskSpec
	if strings.TrimSpace(*tasksFlag) == "" {
		tasks = eval.AllTasks()
	} else {
		for _, tok := range strings.Split(*tasksFlag, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				continue
			}
			ts, ok := eval.FindTask(tok)
			if !ok {
				fmt.Fprintf(stderr, "error: unknown task %q\n", tok)
				return 2
			}
			tasks = append(tasks, ts)
		}
	}

	var arms []string
	for _, a := range strings.Split(*armsFlag, ",") {
		if a = strings.TrimSpace(a); a != "" {
			arms = append(arms, a)
		}
	}

	var backend execution.Executor = execution.Local{}
	if *backendKind == "docker" {
		d, err := execution.NewDocker(ctx, execution.DockerConfig{})
		if err != nil {
			fmt.Fprintf(stderr, "error initializing Docker backend: %v\n", err)
			return 1
		}
		backend = d
	}

	var sharedCache string
	if backend.Info().Kind == execution.KindLocal {
		if dir, err := os.MkdirTemp("", "harness-eval-gocache-*"); err == nil {
			sharedCache = dir
			defer os.RemoveAll(dir)
		}
	}

	client, err := deepseek.New(deepseek.Config{
		APIKey: apiKey,
		Model:  model,
	})
	if err != nil {
		fmt.Fprintf(stderr, "error initializing DeepSeek client: %v\n", err)
		return 1
	}

	fmt.Fprintf(stderr, "Running multirepo eval: model=%s backend=%s tasks=%d repeats=%d arms=%v\n",
		model, backend.Info().Kind, len(tasks), *repeats, arms)

	report, err := eval.RunBenchmark(ctx, eval.RunConfig{
		Backend:          backend,
		Tasks:            tasks,
		Arms:             arms,
		Repeats:          *repeats,
		SharedGoCacheDir: sharedCache,
		OnTrialDone: func(tr eval.TrialResult) {
			fmt.Fprintf(stderr, "  done [%s | %s | r%d] all=%v gowork=%v gowork_off=%v integ=%v calls=%d in=%d cache_hit=%.1f%% (%dms)\n",
				tr.TaskID, tr.Arm, tr.Repeat, tr.AllPassed, tr.GoWorkPassed, tr.GoWorkOffPassed, tr.IntegrationPassed,
				tr.Usage.ModelCalls, tr.Usage.InputTokens, tr.Usage.CacheHitRate*100, tr.ElapsedMS)
		},
		ModelFactory: func(_, _, _ string) (agent.Model, error) {
			return client, nil
		},
	})
	if err != nil {
		fmt.Fprintf(stderr, "eval failed: %v\n", err)
		return 1
	}

	if *outPath != "" {
		raw, _ := json.MarshalIndent(report, "", "  ")
		if err := os.WriteFile(*outPath, raw, 0o644); err != nil {
			fmt.Fprintf(stderr, "error writing report %s: %v\n", *outPath, err)
			return 1
		}
	}

	fmt.Fprintln(stdout, "| Arm | Trials | GOWORK Pass | GOWORK=off Pass | Integration Pass | Overall Pass | Avg Input Tok | Avg Cache Hit | Avg Calls | Avg Time(ms) |")
	fmt.Fprintln(stdout, "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
	for _, arm := range arms {
		agg, ok := report.Summary[arm]
		if !ok {
			continue
		}
		fmt.Fprintf(stdout, "| %s | %d | %.0f%% | %.0f%% | %.0f%% | %.0f%% | %.0f | %.1f%% | %.1f | %.0f |\n",
			agg.Arm, agg.Trials,
			agg.GoWorkPassRate*100, agg.GoWorkOffPassRate*100, agg.IntegrationRate*100, agg.OverallPassRate*100,
			agg.AvgInputTokens, agg.AvgCacheHitRate*100, agg.AvgModelCalls, agg.AvgElapsedMS)
	}
	fmt.Fprintln(stdout)
	for _, tr := range report.Trials {
		fmt.Fprintf(stdout, "- [%s | %s | r%d] gowork=%v gowork_off=%v frozen=%v integ=%v all=%v | calls=%d in=%d out=%d cache_hit=%.1f%% (%dms)",
			tr.TaskID, tr.Arm, tr.Repeat, tr.GoWorkPassed, tr.GoWorkOffPassed, tr.FrozenPassed, tr.IntegrationPassed, tr.AllPassed,
			tr.Usage.ModelCalls, tr.Usage.InputTokens, tr.Usage.OutputTokens, tr.Usage.CacheHitRate*100, tr.ElapsedMS)
		if tr.FailureReason != "" {
			reason := tr.FailureReason
			if len(reason) > 220 {
				reason = reason[:220] + "..."
			}
			fmt.Fprintf(stdout, " | err=%s", strings.ReplaceAll(reason, "\n", " "))
		}
		fmt.Fprintln(stdout)
	}
	return 0
}

func loadDotEnv(path string) map[string]string {
	out := make(map[string]string)
	if path == "" {
		return out
	}
	f, err := os.Open(path)
	if err != nil {
		return out
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		out[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"'`)
	}
	return out
}

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}
