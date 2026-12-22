package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/eval"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

func runCLI(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printUsage()
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "run", "resume":
		return cmdRun(ctx, sub == "resume", rest)
	case "status":
		return cmdStatus(ctx, rest)
	case "review":
		return cmdReview(ctx, rest)
	case "release":
		return cmdRelease(ctx, rest)
	case "export":
		return cmdExport(ctx, rest)
	case "publish":
		return cmdPublish(ctx, rest)
	case "cancel":
		return cmdCancel(ctx, rest)
	case "analyze":
		return cmdAnalyze(rest)
	case "spec":
		return cmdSpec(ctx, rest)
	case "audit":
		return cmdAudit(ctx, rest)
	case "eval":
		return cmdEval(ctx, rest)
	default:
		printUsage()
		return fmt.Errorf("unknown subcommand %q", sub)
	}
}

func printUsage() {
	fmt.Print(`agent-harness — Multi-Repo Go Microservice Change Runtime

Usage:
  harness run     --spec <changeset.json> [--unsafe-local] [--auto-release]
  harness resume  --spec <changeset.json> [--unsafe-local] [--auto-release]
  harness status  --state <state_dir> [--json]
  harness review  --spec <changeset.json> --repo <id> (--show-evidence | --approve | --reject --feedback <msg> | --resolve-gap) [--reviewer <name>] [--note <msg>]
  harness release --spec <changeset.json> [--unsafe-local] [--strict-baseline-tags] [--override-rolling-edges <from->to,...> --approved-by <name> --override-reason <msg>]
  harness export  --spec <changeset.json> --out <dir>
  harness publish --spec <changeset.json>
  harness cancel  --spec <changeset.json> [--reason <msg>]
  harness analyze --spec <changeset.json>
  harness spec    (draft | check | render | approve) ...
  harness audit   (list | record) --spec <changeset.json> ...
  harness eval    [--tasks all|T01,T02] [--arms baseline,runtime,single,adaptive,spec,adaptive_spec,spec_graded] [--repeats 1] [--budget 24] [--rounds 3] [--out <dir>] [--unsafe-local]
  harness eval    --coupling [--tasks early,thread,revisions] [--arms runtime,spec,spec_graded] [--online-merge] [--evidence-mode statement|differential]
  harness eval    --scaling [--sizes 4,8,12] [--arms baseline,runtime,single,adaptive,spec,adaptive_spec,spec_graded] [--concurrency 3] [--out <dir>] [--unsafe-local]
  harness eval    --revisions [--modes conservative,graded] [--timing-repeats 3] [--concurrency 2] [--out <dir>] [--unsafe-local]
  harness eval    --spec-sim [--out <dir>] [--unsafe-local]
  harness eval    --cascading [--tasks all|C01,C02] [--arms runtime,single,adaptive,spec,adaptive_spec,spec_graded] [--repeats 5] [--budget 44] [--concurrency 3] [--out <dir>] [--unsafe-local]
  harness eval    --faults [--tasks all|T01,T02,T06,T08,T10] [--checks purity,go_test,frozen_tests,contract,test_edit,leak_scan,spec] [--concurrency 4] [--out <dir>] [--unsafe-local]
  harness eval    --triage [--trials <report,...>] [--audit-state <dir,...>] [--out <dir>]

Environment (.env supported automatically):
  DEEPSEEK_API_KEY   DeepSeek API key (required for provider=deepseek)
  DEEPSEEK_MODEL     Model name (default: deepseek-chat)
  DEEPSEEK_BASE_URL  Optional custom endpoint
  QWEN_API_KEY       Qwen / DashScope API key (for provider=qwen; DASHSCOPE_API_KEY also accepted)
  QWEN_MODEL         Qwen model name (default: qwen-plus)
  QWEN_BASE_URL      Optional custom endpoint (default: DashScope compatible-mode)
`)
}

func cmdRun(ctx context.Context, isResume bool, args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	unsafeLocal := fs.Bool("unsafe-local", false, "run commands on host instead of Docker sandbox (UNSAFE for untrusted code)")
	autoRelease := fs.Bool("auto-release", false, "automatically run GOWORK=off release + contract matrix after all nodes verify")
	providerFlag := fs.String("provider", "deepseek", "model provider (deepseek|qwen)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*specPath) == "" {
		return errors.New("--spec is required")
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	if *autoRelease {
		spec.AutoRelease = true
	}
	if isResume {
		if _, err := os.Stat(filepath.Join(spec.StateDir, "events.journal")); err != nil {
			return fmt.Errorf("cannot resume: no existing events.journal in %s", spec.StateDir)
		}
	}

	backend, err := resolveBackend(ctx, *unsafeLocal)
	if err != nil {
		return err
	}
	modelFactory, err := buildProviderModelFactory(*providerFlag)
	if err != nil {
		return err
	}
	compModel, _ := modelFactory()

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend: backend,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return modelFactory()
		},
		CompactionModel: compModel,
	})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	printStateTable(st)
	return err
}

func cmdStatus(_ context.Context, args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	stateDir := fs.String("state", "", "ChangeSet state directory containing events.journal")
	asJSON := fs.Bool("json", false, "output folded state as JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*stateDir) == "" {
		return errors.New("--state is required")
	}
	// Read-only, lock-free snapshot: status must work while a coordinator holds
	// the writer lock, and must never create or repair state.
	events, err := workflow.ReadJournalSnapshot(*stateDir)
	if err != nil {
		return err
	}
	if len(events) == 0 {
		fmt.Println("No workflow events recorded yet.")
		return nil
	}
	st, err := workflow.Fold(events)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(st)
	}
	printStateTable(st)
	return nil
}

func cmdReview(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("review", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	repoID := fs.String("repo", "", "target repository ID")
	showEvidence := fs.Bool("show-evidence", false, "display structured verification evidence bundle for --repo")
	approve := fs.Bool("approve", false, "approve a needs_attention node")
	reject := fs.Bool("reject", false, "reject a node back to stale")
	resolveGap := fs.Bool("resolve-gap", false, "mark an upstream gap resolved on a blocked node")
	reviewer := fs.String("reviewer", "operator", "reviewer identity")
	feedback := fs.String("feedback", "", "rejection feedback")
	note := fs.String("note", "", "optional approval/resolution note")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *specPath == "" || *repoID == "" {
		return errors.New("--spec and --repo are required")
	}
	actions := 0
	if *showEvidence {
		actions++
	}
	if *approve {
		actions++
	}
	if *reject {
		actions++
	}
	if *resolveGap {
		actions++
	}
	if actions != 1 {
		return errors.New("specify exactly one of --show-evidence, --approve, --reject, or --resolve-gap")
	}

	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	coord, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	if *showEvidence {
		st := coord.State()
		n := st.Nodes[*repoID]
		if n == nil {
			return fmt.Errorf("unknown repo %q", *repoID)
		}
		if n.EvidenceBundleRef == "" {
			fmt.Printf("Repo %s (status=%s, risk_tier=%q): no structured evidence bundle stored.\n", *repoID, n.Status, n.RiskTier)
			if n.AttentionReason != "" {
				fmt.Printf("Attention reason: %s\n", n.AttentionReason)
			}
			return nil
		}
		bundle, err := runtime.LoadEvidenceBundle(ctx, coord.CAS(), n.EvidenceBundleRef)
		if err != nil {
			return fmt.Errorf("load evidence bundle %s: %w", n.EvidenceBundleRef, err)
		}
		fmt.Print(runtime.FormatEvidenceBundleMarkdown(bundle))
		return nil
	}

	switch {
	case *approve:
		err = coord.Approve(ctx, *repoID, *reviewer, *note)
	case *reject:
		if strings.TrimSpace(*feedback) == "" {
			return errors.New("--feedback is required with --reject")
		}
		err = coord.Reject(ctx, *repoID, *reviewer, *feedback)
	case *resolveGap:
		err = coord.ResolveGap(ctx, *repoID, *note)
	}
	if err != nil {
		return err
	}
	printStateTable(coord.State())
	return nil
}

func cmdRelease(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("release", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	unsafeLocal := fs.Bool("unsafe-local", false, "run release checks on host instead of Docker")
	strictTags := fs.Bool("strict-baseline-tags", false, "require real git tags for all baseline go.mod dependency versions")
	overrideEdges := fs.String("override-rolling-edges", "", "comma-separated from->to edges explicitly approved for rolling incompatibility")
	approvedBy := fs.String("approved-by", "", "operator identity authorizing rolling-incompatibility override")
	overrideReason := fs.String("override-reason", "", "audit reason for rolling-incompatibility override")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *specPath == "" {
		return errors.New("--spec is required")
	}
	var override *runtime.RollingOverrideApproval
	if strings.TrimSpace(*overrideEdges) != "" {
		if strings.TrimSpace(*approvedBy) == "" || strings.TrimSpace(*overrideReason) == "" {
			return errors.New("--approved-by and --override-reason are required when using --override-rolling-edges")
		}
		var edges []string
		for _, tok := range strings.Split(*overrideEdges, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				edges = append(edges, t)
			}
		}
		override = &runtime.RollingOverrideApproval{
			ApprovedBy:   strings.TrimSpace(*approvedBy),
			Reason:       strings.TrimSpace(*overrideReason),
			AllowedEdges: edges,
		}
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	backend, err := resolveBackend(ctx, *unsafeLocal)
	if err != nil {
		return err
	}
	coord, err := runtime.Open(ctx, spec, runtime.Options{Backend: backend})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	if err := coord.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{
		StrictBaselineTags: *strictTags,
		RollingOverride:    override,
	}); err != nil {
		printStateTable(coord.State())
		return err
	}
	printStateTable(coord.State())
	return nil
}

func cmdExport(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	outDir := fs.String("out", "", "output directory for patches, snapshots, and MANIFEST.md")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*specPath) == "" || strings.TrimSpace(*outDir) == "" {
		return errors.New("--spec and --out are required")
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	coord, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	man, err := coord.Export(ctx, *outDir)
	if err != nil {
		return err
	}
	fmt.Printf("Exported ChangeSet %s (%s) to %s\n  Manifest JSON: %s\n  Manifest MD:   %s\n",
		man.ChangeSetID, man.ChangeSetStatus, *outDir, man.ManifestPath, man.MarkdownPath)
	return nil
}

func cmdPublish(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("publish", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*specPath) == "" {
		return errors.New("--spec is required")
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	coord, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	results, err := coord.Publish(ctx)
	for _, r := range results {
		fmt.Printf("%-18s %-20s branch=%s pr=%s %s\n", r.RepoID, r.Action, r.Branch, r.PRID, r.PRURL)
	}
	return err
}

func cmdCancel(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("cancel", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	reason := fs.String("reason", "canceled by operator", "cancellation reason")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *specPath == "" {
		return errors.New("--spec is required")
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	coord, err := runtime.Open(ctx, spec, runtime.Options{ControlOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()

	if err := coord.Cancel(ctx, *reason); err != nil {
		return err
	}
	printStateTable(coord.State())
	return nil
}

func cmdAnalyze(args []string) error {
	fs := flag.NewFlagSet("analyze", flag.ContinueOnError)
	specPath := fs.String("spec", "", "path to ChangeSet JSON spec")
	granularity := fs.String("granularity", "", "override spec.granularity for this analysis (per_module|single|adaptive)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *specPath == "" {
		return errors.New("--spec is required")
	}
	spec, err := runtime.LoadChangeSetSpec(*specPath)
	if err != nil {
		return err
	}
	if *granularity != "" {
		spec.Granularity = *granularity
	}
	plan, dag, err := runtime.PlanWorkUnits(context.Background(), spec)
	if err != nil {
		return err
	}
	fmt.Printf("ChangeSet %s — Topological Order: %s\n", spec.ID, strings.Join(dag.TopoOrder, " -> "))
	for _, id := range dag.TopoOrder {
		n := dag.Nodes[id]
		fmt.Printf("  %-18s mode=%-13s compile_deps=%v runtime_deps=%v\n", id, n.Mode, n.CompileDeps, n.RuntimeDeps)
	}
	fmt.Printf("Work units (granularity=%s):\n", plan.Granularity)
	for _, id := range dag.TopoOrder {
		if e, ok := plan.Estimates[id]; ok {
			fmt.Printf("  %s: %d files, ~%d tokens (source %d, contract %d, call sites %d)\n", id, e.Files, e.Tokens(), e.Source, e.Contract, e.CallSites)
		}
	}
	if len(plan.Units) == 0 {
		fmt.Println("  every agent-managed repo is its own unit")
	}
	for _, uid := range sortedStringKeys(plan.Units) {
		fmt.Printf("  %-24s %s\n", uid, strings.Join(plan.Units[uid], " + "))
	}
	for _, e := range plan.Edges {
		mark := "split"
		if e.Merged {
			mark = "merge"
		}
		fmt.Printf("  [%s] %s -> %s: %s\n", mark, e.From, e.To, e.Reason)
	}
	return nil
}

func sortedStringKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func cmdEval(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("eval", flag.ContinueOnError)
	faultsMode := fs.Bool("faults", false, "run deterministic verification fault-corpus detection matrix")
	trialReports := fs.String("trials", "", "comma-separated eval_report.json paths for triage")
	auditStates := fs.String("audit-state", "", "comma-separated ChangeSet state directories for triage")
	triageMode := fs.Bool("triage", false, "run deterministic residual-risk triage calibration & tradeoff curve")
	verifySpecMode := fs.Bool("verify-spec", false, "run real-model information-isolated Spec Agent eval (V-H3/V-H4)")
	verifyBreakerMode := fs.Bool("verify-breaker", false, "run real-model Breaker Agent eval on references & escaped faults (V-H6)")
	providerFlag := fs.String("provider", "deepseek", "model provider for LLM evals (deepseek|qwen)")
	modelOverride := fs.String("model", "", "optional model name override (e.g. qwen-plus, qwen3.8-flash)")
	checksFlag := fs.String("checks", "", "comma-separated checks for --faults (default: purity,go_test,frozen_tests,contract; also supports test_edit,leak_scan,spec)")
	couplingMode := fs.Bool("coupling", false, "run staged interface, parameter propagation and live revision trials")
	online := fs.Bool("online-merge", false, "merge coupled units in coupling trials")
	evidence := fs.String("evidence-mode", "statement", "graded coupling evidence: function, statement or differential")
	unitContext := fs.Int("unit-context", 0, "context budget for scaling trials and adaptive merges")
	scalingMode := fs.Bool("scaling", false, "run cascading heterogeneous N-repository scaling experiment")
	overflowMode := fs.Bool("overflow", false, "run large-repo context-window overflow experiment")
	revisionsMode := fs.Bool("revisions", false, "run deterministic upstream revision invalidation benchmark (Experiment A)")
	specSimMode := fs.Bool("spec-sim", false, "run deterministic interface-first speculation mechanism simulation (Experiment C1)")
	cascadingMode := fs.Bool("cascading", false, "run 4-layer 9-task cascading granularity & speculation benchmark (Experiments B & C2)")
	modesFlag := fs.String("modes", "conservative,graded", "comma-separated invalidation modes for --revisions")
	timingRepeats := fs.Int("timing-repeats", 3, "timing repeats (median) per revision mode for --revisions")
	sizesFlag := fs.String("sizes", "4,8,12", "comma-separated repo counts for --scaling (e.g. 4,8,12)")
	contextLimit := fs.Int("context-limit", 32000, "symmetric context window token limit for --overflow")
	tasksFlag := fs.String("tasks", "all", "comma-separated task IDs/prefixes (e.g. T01,T02) or 'all'")
	armsFlag := fs.String("arms", "baseline,runtime", "comma-separated arms: baseline,runtime (per_module),single,adaptive,spec (per_module + interface-first speculation),adaptive_spec,spec_graded (spec + graded invalidation)")
	repeats := fs.Int("repeats", 1, "repeats per (task, arm)")
	budgetCalls := fs.Int("budget", 24, "equal total model call budget per trial for both arms")
	maxRounds := fs.Int("rounds", 3, "equal max verification-repair rounds for both arms")
	concurrency := fs.Int("concurrency", 2, "runtime DAG concurrency")
	outDir := fs.String("out", filepath.Join("runs", "eval-"+time.Now().Format("20060102-150405")), "output directory for report files")
	unsafeLocal := fs.Bool("unsafe-local", false, "run on host instead of Docker sandbox")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *triageMode {
		cal, err := eval.RunTriageCalibration(ctx, *trialReports, *auditStates)
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteCalibrationReport(*outDir, cal)
		if err != nil {
			return err
		}
		fmt.Print(runtime.FormatCalibrationMarkdown(cal))
		fmt.Fprintf(os.Stderr, "\nSaved risk triage calibration reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}
	var arms []string
	for _, tok := range strings.Split(*armsFlag, ",") {
		switch strings.ToLower(strings.TrimSpace(tok)) {
		case "baseline", eval.ArmBaseline:
			arms = append(arms, eval.ArmBaseline)
		case "runtime", "per_module", eval.ArmRuntime:
			arms = append(arms, eval.ArmRuntime)
		case "single", eval.ArmRuntimeSingle:
			arms = append(arms, eval.ArmRuntimeSingle)
		case "adaptive", eval.ArmRuntimeAdaptive:
			arms = append(arms, eval.ArmRuntimeAdaptive)
		case "spec", "per_module_spec", eval.ArmRuntimeSpec:
			arms = append(arms, eval.ArmRuntimeSpec)
		case "adaptive_spec", eval.ArmRuntimeAdaptiveSpec:
			arms = append(arms, eval.ArmRuntimeAdaptiveSpec)
		case "spec_graded", eval.ArmRuntimeSpecGraded:
			arms = append(arms, eval.ArmRuntimeSpecGraded)
		case eval.ArmVerifyLegacyFeedback:
			arms = append(arms, eval.ArmVerifyLegacyFeedback)
		case eval.ArmVerifyJudgeOnlyFrozen:
			arms = append(arms, eval.ArmVerifyJudgeOnlyFrozen)
		case eval.ArmVerifySpecFreshSeed:
			arms = append(arms, eval.ArmVerifySpecFreshSeed)
		case "":
		default:
			return fmt.Errorf("unknown arm %q (want baseline, runtime|per_module, single, adaptive, spec, adaptive_spec, spec_graded, or verify_*)", tok)
		}
	}

	backend, err := resolveBackend(ctx, *unsafeLocal)
	if err != nil {
		return err
	}

	if *revisionsMode {
		var modes []string
		for _, tok := range strings.Split(*modesFlag, ",") {
			m := strings.ToLower(strings.TrimSpace(tok))
			switch m {
			case runtime.InvalidationConservative, runtime.InvalidationGraded:
				modes = append(modes, m)
			case "":
			default:
				return fmt.Errorf("unknown invalidation mode %q (want conservative or graded)", tok)
			}
		}
		rep, err := eval.RunRevisionBenchmark(ctx, eval.RevisionBenchConfig{
			Backend:       backend,
			Modes:         modes,
			TimingRepeats: max(1, *timingRepeats),
			Concurrency:   max(1, *concurrency),
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteRevisionReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatRevisionMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved revision benchmark reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	if *specSimMode {
		rep, err := eval.RunSpeculationSimulation(ctx, eval.SpecSimConfig{
			Backend: backend,
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteSpecSimReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatSpecSimMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved speculation simulation reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	if *faultsMode {
		var taskFilter []string
		if !strings.EqualFold(strings.TrimSpace(*tasksFlag), "all") {
			for _, tok := range strings.Split(*tasksFlag, ",") {
				if t := strings.TrimSpace(tok); t != "" {
					taskFilter = append(taskFilter, t)
				}
			}
		}
		var checks []string
		for _, tok := range strings.Split(*checksFlag, ",") {
			if c := strings.TrimSpace(tok); c != "" {
				checks = append(checks, c)
			}
		}
		rep, err := eval.RunFaultEvaluation(ctx, eval.FaultEvalConfig{
			Backend:     backend,
			TaskFilter:  taskFilter,
			Checks:      checks,
			Concurrency: max(1, *concurrency),
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteFaultMatrixReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatFaultMatrixMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved fault detection matrix reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	if strings.TrimSpace(*modelOverride) != "" {
		if strings.EqualFold(strings.TrimSpace(*providerFlag), "qwen") || strings.EqualFold(strings.TrimSpace(*providerFlag), "dashscope") {
			_ = os.Setenv("QWEN_MODEL", strings.TrimSpace(*modelOverride))
		} else {
			_ = os.Setenv("DEEPSEEK_MODEL", strings.TrimSpace(*modelOverride))
		}
	}
	modelFactory, err := buildProviderModelFactory(*providerFlag)
	if err != nil {
		return err
	}
	effectiveModelName := strings.TrimSpace(*modelOverride)
	if effectiveModelName == "" {
		if strings.EqualFold(strings.TrimSpace(*providerFlag), "qwen") || strings.EqualFold(strings.TrimSpace(*providerFlag), "dashscope") {
			effectiveModelName = strings.TrimSpace(os.Getenv("QWEN_MODEL"))
			if effectiveModelName == "" {
				effectiveModelName = strings.TrimSpace(os.Getenv("DASHSCOPE_MODEL"))
			}
			if effectiveModelName == "" {
				effectiveModelName = "qwen-plus"
			}
		} else {
			effectiveModelName = strings.TrimSpace(os.Getenv("DEEPSEEK_MODEL"))
			if effectiveModelName == "" {
				effectiveModelName = "deepseek-chat"
			}
		}
	}

	if *verifySpecMode {
		var taskIDs []string
		if !strings.EqualFold(strings.TrimSpace(*tasksFlag), "all") {
			for _, tok := range strings.Split(*tasksFlag, ",") {
				if t := strings.TrimSpace(tok); t != "" {
					taskIDs = append(taskIDs, t)
				}
			}
		}
		rep, err := eval.RunSpecAgentEval(ctx, eval.SpecEvalConfig{
			Backend:      backend,
			ModelFactory: modelFactory,
			ModelName:    *providerFlag + "/" + effectiveModelName,
			Tasks:        taskIDs,
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteSpecEvalReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatSpecEvalMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved Spec Agent eval reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	if *verifyBreakerMode {
		rep, err := eval.RunBreakerAgentEval(ctx, eval.BreakerEvalConfig{
			ModelFactory: modelFactory,
			ModelName:    *providerFlag + "/" + effectiveModelName,
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteBreakerEvalReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatBreakerEvalMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved Breaker Agent eval reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	if *couplingMode {
		if *armsFlag == "baseline,runtime" {
			arms = []string{eval.ArmRuntime, eval.ArmRuntimeSpec}
		}
		return eval.RunCoupling(ctx, eval.CouplingConfig{Backend: backend, Factory: modelFactory, Tasks: strings.Split(*tasksFlag, ","), Arms: arms, Repeats: max(1, *repeats), Budget: *budgetCalls, Concurrency: max(2, *concurrency), Online: *online, Evidence: *evidence, OutDir: *outDir, Progress: func(name string) { fmt.Fprintln(os.Stderr, name) }})
	}
	if *cascadingMode {
		var cTasks []eval.CascadingTaskSpec
		if strings.EqualFold(strings.TrimSpace(*tasksFlag), "all") {
			cTasks = eval.AllCascadingTasks()
		} else {
			for _, tok := range strings.Split(*tasksFlag, ",") {
				tok = strings.TrimSpace(tok)
				if tok == "" {
					continue
				}
				t, ok := eval.FindCascadingTask(tok)
				if !ok {
					return fmt.Errorf("unknown cascading task %q", tok)
				}
				cTasks = append(cTasks, t)
			}
		}
		cascBudget := *budgetCalls
		if cascBudget == 24 {
			cascBudget = 44 // default 11 calls * 4 managed repos
		}
		rep, err := eval.RunCascadingBenchmark(ctx, eval.CascadingRunConfig{
			Backend:              backend,
			ModelFactory:         modelFactory,
			Tasks:                cTasks,
			Arms:                 arms,
			Repeats:              max(1, *repeats),
			TotalModelCallBudget: cascBudget,
			MaxRounds:            *maxRounds,
			Concurrency:          max(1, *concurrency),
			OutDir:               *outDir,
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteCascadingReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatCascadingMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved cascading reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	if *overflowMode {
		overflowBudget := *budgetCalls
		if overflowBudget == 24 {
			overflowBudget = 140 // default 20 calls * 7 managed repos when --budget wasn't overridden
		}
		rep, err := eval.RunOverflowBenchmark(ctx, eval.OverflowConfig{
			Backend:             backend,
			ModelFactory:        modelFactory,
			Arms:                arms,
			Repeats:             max(1, *repeats),
			CallBudget:          overflowBudget,
			ContextWindowTokens: *contextLimit,
			Concurrency:         max(2, *concurrency),
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteOverflowReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatOverflowMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved overflow reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	if *scalingMode {
		var sizes []int
		for _, tok := range strings.Split(*sizesFlag, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				continue
			}
			v, err := strconv.Atoi(tok)
			if err != nil || v < 2 {
				return fmt.Errorf("invalid scaling size %q", tok)
			}
			sizes = append(sizes, v)
		}
		rep, err := eval.RunScalingBenchmark(ctx, eval.ScalingConfig{
			UnitContext:  *unitContext,
			Backend:      backend,
			ModelFactory: modelFactory,
			RepoCounts:   sizes,
			Arms:         arms,
			Repeats:      max(1, *repeats),
			Concurrency:  max(2, *concurrency),
			OutDir:       *outDir,
			Progress: func(msg string) {
				fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
			},
		})
		if err != nil {
			return err
		}
		jsonPath, mdPath, err := eval.WriteScalingReport(*outDir, rep)
		if err != nil {
			return err
		}
		fmt.Print(eval.FormatScalingMarkdown(rep))
		fmt.Fprintf(os.Stderr, "\nSaved scaling reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
		return nil
	}

	var tasks []eval.TaskSpec
	if strings.EqualFold(strings.TrimSpace(*tasksFlag), "all") {
		tasks = eval.AllTasks()
	} else {
		for _, tok := range strings.Split(*tasksFlag, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				continue
			}
			t, ok := eval.FindTask(tok)
			if !ok {
				return fmt.Errorf("unknown eval task %q", tok)
			}
			tasks = append(tasks, t)
		}
	}

	rep, err := eval.RunBenchmark(ctx, eval.RunConfig{
		Backend:              backend,
		ModelFactory:         modelFactory,
		Tasks:                tasks,
		Arms:                 arms,
		Repeats:              *repeats,
		TotalModelCallBudget: *budgetCalls,
		MaxRounds:            *maxRounds,
		Concurrency:          *concurrency,
		Progress: func(msg string) {
			fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg)
		},
	})
	if err != nil {
		return err
	}
	jsonPath, mdPath, err := eval.WriteReport(*outDir, rep)
	if err != nil {
		return err
	}
	fmt.Print(eval.FormatMarkdownReport(rep))
	fmt.Fprintf(os.Stderr, "\nSaved evaluation reports:\n  JSON: %s\n  MD:   %s\n", jsonPath, mdPath)
	return nil
}

func resolveBackend(ctx context.Context, unsafeLocal bool) (execution.Executor, error) {
	if unsafeLocal {
		fmt.Fprintln(os.Stderr, "WARNING: --unsafe-local enabled; untrusted code will execute directly on host.")
		return execution.Local{}, nil
	}
	return execution.NewDocker(ctx, execution.DockerConfig{})
}

func buildDeepSeekFactory() (func() (agent.Model, error), error) {
	loadDotEnv(".env")
	apiKey := strings.TrimSpace(os.Getenv("DEEPSEEK_API_KEY"))
	if apiKey == "" {
		return nil, errors.New("DEEPSEEK_API_KEY environment variable (or .env entry) is required")
	}
	modelName := strings.TrimSpace(os.Getenv("DEEPSEEK_MODEL"))
	if modelName == "" {
		modelName = "deepseek-chat"
	}
	baseURL := strings.TrimSpace(os.Getenv("DEEPSEEK_BASE_URL"))
	return func() (agent.Model, error) {
		return deepseek.New(deepseek.Config{
			APIKey:   apiKey,
			Model:    modelName,
			Endpoint: baseURL,
		})
	}, nil
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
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
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"'`)
		if k != "" && os.Getenv(k) == "" {
			_ = os.Setenv(k, v)
		}
	}
}

func printStateTable(st workflow.State) {
	fmt.Printf("ChangeSet %s | status=%s | seq=%d\n", st.ChangeSetID, st.Status, st.LastSeq)
	fmt.Printf("%-18s %-14s %-18s %-8s %s\n", "REPO", "KIND", "STATUS", "ATTEMPT", "NOTE")
	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		note := ""
		switch {
		case n.FailReason != "":
			note = firstLine(n.FailReason)
		case n.AttentionReason != "":
			note = firstLine(n.AttentionReason)
		case n.GapReason != "":
			note = firstLine(n.GapReason)
		case n.Status == workflow.StatusProvisional:
			note = fmt.Sprintf("provisional on speculative %s (awaiting final upstreams)", strings.Join(sortedStringKeys(n.SpecBasis), ","))
		case n.Status == workflow.StatusRunning && n.Interface != nil:
			note = fmt.Sprintf("interface published (rev %d)", n.Interface.Revision)
		case len(n.SpecMisses) > 0:
			note = fmt.Sprintf("speculation miss on %s: confirming", strings.Join(sortedStringKeys(n.SpecMisses), ","))
		case n.CutoffPending:
			note = "graded none: waiting for upstreams (cutoff, no gates)"
		case n.Status == workflow.StatusReverifyRequired && n.PendingImpact != nil && n.PendingImpact.Grade != "":
			note = fmt.Sprintf("graded %s from %s", n.PendingImpact.Grade, n.PendingImpact.UpstreamRepoID)
			if k := len(n.PendingImpact.EvidenceTargets); k > 0 {
				note += fmt.Sprintf(" (%d evidence target(s))", k)
			}
		case n.Status == workflow.StatusVerified && len(n.Cutoffs) > 0:
			last := n.Cutoffs[len(n.Cutoffs)-1]
			note = fmt.Sprintf("early cutoff x%d (last: %s)", len(n.Cutoffs), last.Upstream)
		case n.ActiveArtifactID != "":
			art := n.ActiveArtifactID
			if len(art) > 12 {
				art = art[:12]
			}
			note = "cas:" + art
		}
		fmt.Printf("%-18s %-14s %-18s %-8d %s\n", id, n.Kind, n.Status, n.Attempt, note)
	}
	if sp := st.Speculation; sp != nil {
		fmt.Printf("speculation: interfaces=%d speculative_starts=%d provisional=%d confirmed=%d mismatched=%d\n",
			sp.InterfacesPublished, sp.SpeculativeStarts, sp.Provisional, sp.Confirmed, sp.Mismatched)
	}
	if iv := st.Invalidation; iv != nil {
		fmt.Printf("invalidation: none=%d api=%d behavior=%d unknown=%d early_cutoffs=%d evidence_covered=%d evidence_missing=%d\n",
			iv.GradeNone, iv.GradeAPI, iv.GradeBehavior, iv.GradeUnknown, iv.EarlyCutoffs, iv.EvidenceCovered, iv.EvidenceMissing)
	}
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}
