package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

// SpecSimConfig configures Experiment C1: deterministic mechanism simulation of
// interface-first speculative scheduling on synthetic d-layer × w-width chains.
// Results are explicitly marked as simulation (not real-model gains).
type SpecSimConfig struct {
	Backend        execution.Executor
	Depths         []int           // e.g. [2, 3, 4]
	Widths         []int           // e.g. [1, 2]
	MismatchProbs  []float64       // e.g. [0.0, 0.25, 0.5, 1.0]
	InterfaceDelay time.Duration   // simulated time before publish_interface (default 250ms)
	ImplDelay      time.Duration   // simulated remaining impl time after interface (default 1250ms)
	RepairDelay    time.Duration   // simulated repair time after mismatch (default 400ms)
	Progress       func(msg string)
}

// SpecSimPoint records one deterministic (depth, width, mismatch_prob, mode) simulation run.
type SpecSimPoint struct {
	Simulation            bool                       `json:"simulation"`
	Depth                 int                        `json:"depth"`
	Width                 int                        `json:"width"`
	ManagedRepos          int                        `json:"managed_repos"`
	MismatchProb          float64                    `json:"mismatch_prob"`
	MismatchNodes         []string                   `json:"mismatch_nodes,omitempty"`
	Mode                  string                     `json:"mode"` // "off" | "interface_first"
	Concurrency           int                        `json:"concurrency"`
	AllVerified           bool                       `json:"all_verified"`
	WallClockSeconds      float64                    `json:"wall_clock_seconds"`
	TheoreticalOffSec     float64                    `json:"theoretical_off_model_seconds"`
	TheoreticalSpecSec    float64                    `json:"theoretical_spec_model_seconds"`
	TotalModelCalls       int                        `json:"total_model_calls"`
	SpecStats             *workflow.SpeculationStats `json:"spec_stats,omitempty"`
	Timeline              *TimelineMetrics           `json:"timeline,omitempty"`
	Error                 string                     `json:"error,omitempty"`
}

// SpecSimComparison pairs off vs interface_first for one (depth, width, mismatch_prob) cell.
type SpecSimComparison struct {
	Depth                 int     `json:"depth"`
	Width                 int     `json:"width"`
	MismatchProb          float64 `json:"mismatch_prob"`
	OffWallSeconds        float64 `json:"off_wall_seconds"`
	SpecWallSeconds       float64 `json:"spec_wall_seconds"`
	WallRatioSpecOverOff  float64 `json:"wall_ratio_spec_over_off"`
	TheoreticalModelRatio float64 `json:"theoretical_model_ratio"`
	OffCriticalSeconds    float64 `json:"off_critical_seconds"`
	SpecCriticalSeconds   float64 `json:"spec_critical_seconds"`
	OffAvgDelaySeconds    float64 `json:"off_avg_downstream_delay_seconds"`
	SpecAvgDelaySeconds   float64 `json:"spec_avg_downstream_delay_seconds"`
	OffModelCalls         int     `json:"off_model_calls"`
	SpecModelCalls        int     `json:"spec_model_calls"`
	ExtraModelCalls       int     `json:"extra_model_calls"`
	OffGateRuns           int     `json:"off_gate_runs"`
	SpecGateRuns          int     `json:"spec_gate_runs"`
	Confirmed             int     `json:"confirmed"`
	Mismatched            int     `json:"mismatched"`
	AllVerified           bool    `json:"all_verified"`
}

// SpecSimReport holds all raw simulation runs and pairwise comparisons for Experiment C1.
type SpecSimReport struct {
	Simulation     bool                `json:"simulation"`
	Disclaimer     string              `json:"disclaimer"`
	GeneratedAt    time.Time           `json:"generated_at"`
	BackendKind    string              `json:"backend_kind"`
	InterfaceDelay float64             `json:"interface_delay_seconds"`
	ImplDelay      float64             `json:"impl_delay_seconds"`
	RepairDelay    float64             `json:"repair_delay_seconds"`
	Points         []SpecSimPoint      `json:"points"`
	Comparisons    []SpecSimComparison `json:"comparisons"`
}

type simNode struct {
	ID       string
	Layer    int // 0 = core (external), 1..d = managed
	Index    int
	Deps     []string
	Mismatch bool // if true, mutates exported signature from 2-arg to 3-arg after publish_interface
}

// RunSpeculationSimulation executes Experiment C1 deterministically using
// scripted models with configurable interface/implementation delays and
// post-publish API jitter.
func RunSpeculationSimulation(ctx context.Context, cfg SpecSimConfig) (SpecSimReport, error) {
	if cfg.Backend == nil {
		return SpecSimReport{}, fmt.Errorf("execution backend is required")
	}
	if len(cfg.Depths) == 0 {
		cfg.Depths = []int{2, 3, 4}
	}
	if len(cfg.Widths) == 0 {
		cfg.Widths = []int{1, 2}
	}
	if len(cfg.MismatchProbs) == 0 {
		cfg.MismatchProbs = []float64{0.0, 0.25, 0.5, 1.0}
	}
	if cfg.InterfaceDelay <= 0 {
		cfg.InterfaceDelay = 1000 * time.Millisecond
	}
	if cfg.ImplDelay <= 0 {
		cfg.ImplDelay = 5000 * time.Millisecond
	}
	if cfg.RepairDelay <= 0 {
		cfg.RepairDelay = 2000 * time.Millisecond
	}

	// Pre-warm one GoCacheSeedDir for the synthetic modules.
	seedRoot, err := os.MkdirTemp("", "specsim-seed-*")
	if err != nil {
		return SpecSimReport{}, err
	}
	defer func() { _ = os.RemoveAll(seedRoot) }()
	seedDir := filepath.Join(seedRoot, "gocache-seed")
	warmNodes := buildSimChainTopology(2, 1, 0)
	warmDirs, _, err := materializeSimChain(filepath.Join(seedRoot, "warm"), warmNodes)
	if err != nil {
		return SpecSimReport{}, err
	}
	warmLeaf := warmNodes[len(warmNodes)-1].ID
	warmUps := map[string]string{}
	for _, n := range warmNodes[:len(warmNodes)-1] {
		warmUps[n.ID] = warmDirs[n.ID]
	}
	if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
		TargetRepoID: warmLeaf,
		TargetDir:    warmDirs[warmLeaf],
		UpstreamDirs: warmUps,
	}, seedDir, ""); err != nil {
		return SpecSimReport{}, fmt.Errorf("warm specsim gocache: %w", err)
	}

	rep := SpecSimReport{
		Simulation:     true,
		Disclaimer:     "MECHANISM SIMULATION ONLY: uses scripted models with synthetic delays and deterministic interface jitter; do not interpret as real LLM speedup.",
		GeneratedAt:    time.Now().UTC(),
		BackendKind:    cfg.Backend.Info().Kind,
		InterfaceDelay: cfg.InterfaceDelay.Seconds(),
		ImplDelay:      cfg.ImplDelay.Seconds(),
		RepairDelay:    cfg.RepairDelay.Seconds(),
	}

	for _, d := range cfg.Depths {
		for _, w := range cfg.Widths {
			for _, mp := range cfg.MismatchProbs {
				nodes := buildSimChainTopology(d, w, mp)
				conc := max(d*w+1, 4)

				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[C1 sim] d=%d w=%d mismatchProb=%.2f conc=%d", d, w, mp, conc))
				}

				offPt := runOneSpecSim(ctx, cfg, seedDir, d, w, mp, conc, nodes, runtime.SpeculationOff)
				specPt := runOneSpecSim(ctx, cfg, seedDir, d, w, mp, conc, nodes, runtime.SpeculationInterfaceFirst)
				rep.Points = append(rep.Points, offPt, specPt)

				comp := SpecSimComparison{
					Depth:                 d,
					Width:                 w,
					MismatchProb:          mp,
					OffWallSeconds:        offPt.WallClockSeconds,
					SpecWallSeconds:       specPt.WallClockSeconds,
					OffModelCalls:         offPt.TotalModelCalls,
					SpecModelCalls:        specPt.TotalModelCalls,
					ExtraModelCalls:       specPt.TotalModelCalls - offPt.TotalModelCalls,
					AllVerified:           offPt.AllVerified && specPt.AllVerified,
					TheoreticalModelRatio: specPt.TheoreticalSpecSec / offPt.TheoreticalOffSec,
				}
				if offPt.WallClockSeconds > 0 {
					comp.WallRatioSpecOverOff = specPt.WallClockSeconds / offPt.WallClockSeconds
				}
				if offPt.Timeline != nil {
					comp.OffCriticalSeconds = offPt.Timeline.CriticalPathSeconds
					comp.OffAvgDelaySeconds = offPt.Timeline.AvgDownstreamDelaySec
					comp.OffGateRuns = offPt.Timeline.GateRuns
				}
				if specPt.Timeline != nil {
					comp.SpecCriticalSeconds = specPt.Timeline.CriticalPathSeconds
					comp.SpecAvgDelaySeconds = specPt.Timeline.AvgDownstreamDelaySec
					comp.SpecGateRuns = specPt.Timeline.GateRuns
				}
				if specPt.SpecStats != nil {
					comp.Confirmed = specPt.SpecStats.Confirmed
					comp.Mismatched = specPt.SpecStats.Mismatched
				}
				rep.Comparisons = append(rep.Comparisons, comp)
			}
		}
	}
	return rep, nil
}

func buildSimChainTopology(depth, width int, mismatchProb float64) []simNode {
	var nodes []simNode
	nodes = append(nodes, simNode{ID: "core", Layer: 0, Index: 0})
	// Deterministically select which non-leaf upstream nodes mismatch based on mismatchProb.
	var nonLeafIDs []string
	for l := 1; l <= depth; l++ {
		for j := 0; j < width; j++ {
			id := fmt.Sprintf("m%d_%d", l, j)
			var deps []string
			if l == 1 {
				deps = []string{"core"}
			} else {
				for pj := 0; pj < width; pj++ {
					deps = append(deps, fmt.Sprintf("m%d_%d", l-1, pj))
				}
			}
			nodes = append(nodes, simNode{ID: id, Layer: l, Index: j, Deps: deps})
			if l < depth {
				nonLeafIDs = append(nonLeafIDs, id)
			}
		}
	}
	// Deterministic count: round(mismatchProb * len(nonLeafIDs)) selected from layer 1 upwards.
	numMismatch := int(float64(len(nonLeafIDs))*mismatchProb + 0.5)
	if mismatchProb > 0 && numMismatch == 0 && len(nonLeafIDs) > 0 {
		numMismatch = 1
	}
	if numMismatch > len(nonLeafIDs) {
		numMismatch = len(nonLeafIDs)
	}
	mismatchSet := map[string]bool{}
	for i := 0; i < numMismatch; i++ {
		mismatchSet[nonLeafIDs[i]] = true
	}
	for i := range nodes {
		if mismatchSet[nodes[i].ID] {
			nodes[i].Mismatch = true
		}
	}
	return nodes
}

func materializeSimChain(root string, nodes []simNode) (dirs map[string]string, coreV2Dir string, err error) {
	dirs = make(map[string]string, len(nodes))
	nodeByID := map[string]simNode{}
	for _, n := range nodes {
		nodeByID[n.ID] = n
	}

	writeRepo := func(dir string, files map[string]string) error {
		for rel, content := range files {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				return err
			}
		}
		return initScaleGitWithTag(dir, "v1.0.0")
	}

	coreDir := filepath.Join(root, "core")
	if err := writeRepo(coreDir, map[string]string{
		"go.mod":  "module example.com/sim/core\n\ngo 1.25.0\n",
		"core.go": "package core\n\nfunc Tag(name string) string { return \"v1:\" + name }\n",
	}); err != nil {
		return nil, "", err
	}
	dirs["core"] = coreDir

	coreV2Dir = filepath.Join(root, ".core-v2")
	for rel, content := range map[string]string{
		"go.mod":  "module example.com/sim/core\n\ngo 1.25.0\n",
		"core.go": "package core\n\nfunc Tag(tenant, name string) string { return tenant + \":\" + name }\n",
	} {
		p := filepath.Join(coreV2Dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return nil, "", err
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			return nil, "", err
		}
	}

	for _, n := range nodes[1:] {
		var reqs, imports, calls []string
		for _, dep := range n.Deps {
			reqs = append(reqs, fmt.Sprintf("\texample.com/sim/%s v1.0.0", dep))
			imports = append(imports, fmt.Sprintf("\t\"example.com/sim/%s\"", dep))
			if dep == "core" {
				calls = append(calls, `core.Tag(name)`)
			} else {
				calls = append(calls, fmt.Sprintf(`%s.Step(name)`, dep))
			}
		}
		goMod := fmt.Sprintf("module example.com/sim/%s\n\ngo 1.25.0\n\nrequire (\n%s\n)\n", n.ID, strings.Join(reqs, "\n"))
		stepSrc := fmt.Sprintf("package %s\n\nimport (\n%s\n)\n\nfunc Step(name string) string {\n\treturn %s\n}\n",
			n.ID, strings.Join(imports, "\n"), strings.Join(calls, ` + "+" + `))
		testSrc := fmt.Sprintf("package %s\n\nimport (\n\t\"strings\"\n\t\"testing\"\n)\n\nfunc TestStep(t *testing.T) {\n\tgot := Step(\"x\")\n\tif !strings.Contains(got, \"v1:x\") {\n\t\tt.Fatalf(\"got %%q\", got)\n\t}\n}\n", n.ID)

		dir := filepath.Join(root, n.ID)
		if err := writeRepo(dir, map[string]string{
			"go.mod":       goMod,
			"step.go":      stepSrc,
			"step_test.go": testSrc,
		}); err != nil {
			return nil, "", err
		}
		dirs[n.ID] = dir
	}
	return dirs, coreV2Dir, nil
}

func simReplaceCall(id, relPath, oldText, newText string) agent.ToolCall {
	args, _ := json.Marshal(map[string]any{"path": relPath, "old": oldText, "new": newText})
	return agent.ToolCall{ID: id, Name: "replace_text", Arguments: string(args)}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func renderSimStepCode(n simNode, depFinal3Arg map[string]bool, self3Arg bool, stub bool) (stepSrc, testSrc string) {
	var imports, calls []string
	for _, dep := range n.Deps {
		imports = append(imports, fmt.Sprintf("\t\"example.com/sim/%s\"", dep))
		if dep == "core" {
			calls = append(calls, `core.Tag(tenant, name)`)
		} else if depFinal3Arg[dep] {
			calls = append(calls, fmt.Sprintf(`%s.Step(tenant, name, 2)`, dep))
		} else {
			calls = append(calls, fmt.Sprintf(`%s.Step(tenant, name)`, dep))
		}
	}
	sig := "func Step(tenant, name string) string"
	testCall := `Step("t1", "x")`
	if self3Arg {
		sig = "func Step(tenant, name string, ver int) string"
		testCall = `Step("t1", "x", 2)`
	}
	body := fmt.Sprintf("return %s", strings.Join(calls, ` + "+" + `))
	if stub {
		// Compiling stub: references imports cleanly (avoiding unused import error)
		// without returning final behavior.
		body = fmt.Sprintf("_ = %s\n\treturn \"STUB\"", calls[0])
		if len(calls) > 1 {
			var refs []string
			for _, c := range calls {
				refs = append(refs, "_ = "+c)
			}
			body = strings.Join(refs, "\n\t") + "\n\treturn \"STUB\""
		}
	}
	stepSrc = fmt.Sprintf("package %s\n\nimport (\n%s\n)\n\n%s {\n\t%s\n}\n", n.ID, strings.Join(imports, "\n"), sig, body)
	testSrc = fmt.Sprintf("package %s\n\nimport (\n\t\"strings\"\n\t\"testing\"\n)\n\nfunc TestStep(t *testing.T) {\n\tgot := %s\n\tif !strings.Contains(got, \"t1:x\") {\n\t\tt.Fatalf(\"got %%q\", got)\n\t}\n}\n", n.ID, testCall)
	return stepSrc, testSrc
}

func runOneSpecSim(ctx context.Context, cfg SpecSimConfig, seedDir string, depth, width int, mismatchProb float64, conc int, nodes []simNode, mode string) SpecSimPoint {
	nodeMap := map[string]simNode{}
	var mismatchIDs []string
	for _, n := range nodes {
		nodeMap[n.ID] = n
		if n.Mismatch {
			mismatchIDs = append(mismatchIDs, n.ID)
		}
	}
	slices.Sort(mismatchIDs)

	ifaceSec := cfg.InterfaceDelay.Seconds()
	implSec := cfg.ImplDelay.Seconds()
	// Theoretical model-only critical path (excluding Go gate time):
	// off:  d * (iface + impl)
	// spec (0 mismatch): (d - 1)*iface + (iface + impl) = d*iface + impl
	theoOff := float64(depth) * (ifaceSec + implSec)
	theoSpec := float64(depth)*ifaceSec + implSec

	pt := SpecSimPoint{
		Simulation:         true,
		Depth:              depth,
		Width:              width,
		ManagedRepos:       depth * width,
		MismatchProb:       mismatchProb,
		MismatchNodes:      mismatchIDs,
		Mode:               mode,
		Concurrency:        conc,
		TheoreticalOffSec:  theoOff,
		TheoreticalSpecSec: theoSpec,
	}

	tmpRoot, err := os.MkdirTemp("", fmt.Sprintf("specsim-d%dw%d-%s-*", depth, width, mode))
	if err != nil {
		pt.Error = err.Error()
		return pt
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseDirs, coreV2Dir, err := materializeSimChain(filepath.Join(tmpRoot, "base"), nodes)
	if err != nil {
		pt.Error = err.Error()
		return pt
	}

	repos := make([]runtime.RepoSource, 0, len(nodes))
	repos = append(repos, runtime.RepoSource{
		ID:        "core",
		Kind:      workflow.KindExternal,
		Dir:       baseDirs["core"],
		TargetDir: coreV2Dir,
	})
	for _, n := range nodes[1:] {
		repos = append(repos, runtime.RepoSource{
			ID:   n.ID,
			Kind: workflow.KindAgentManaged,
			Dir:  baseDirs[n.ID],
		})
	}

	stateDir := filepath.Join(tmpRoot, "state")
	spec := runtime.ChangeSetSpec{
		ID:                    fmt.Sprintf("sim-d%d-w%d-%s", depth, width, mode),
		StateDir:              stateDir,
		ReleaseVersion:        "v1.1.0",
		Concurrency:           conc,
		MaxRoundsPerNode:      3,
		MaxModelCallsPerRound: 10,
		MaxToolCallsPerRound:  20,
		MaxTotalModelCalls:    max(100, depth*width*12),
		Speculation:           mode,
		Repos:                 repos,
	}

	// Capture baseline contents of each repo's step.go & step_test.go so
	// replace_text calls can swap exact contents cleanly across steps.
	baseStep := map[string]string{}
	baseTest := map[string]string{}
	for _, n := range nodes[1:] {
		b1, _ := os.ReadFile(filepath.Join(baseDirs[n.ID], "step.go"))
		b2, _ := os.ReadFile(filepath.Join(baseDirs[n.ID], "step_test.go"))
		baseStep[n.ID] = string(b1)
		baseTest[n.ID] = string(b2)
	}

	var mu sync.Mutex
	attemptSeen := map[string]int{}
	lastWrittenStep := map[string]string{}
	lastWrittenTest := map[string]string{}

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:        cfg.Backend,
		GoCacheSeedDir: seedDir,
		ModelFactory: func(repoID string, attempt int) (agent.Model, error) {
			n := nodeMap[repoID]
			mu.Lock()
			attemptSeen[repoID]++
			callIdx := attemptSeen[repoID]
			curStep := lastWrittenStep[repoID]
			curTest := lastWrittenTest[repoID]
			if curStep == "" {
				curStep = baseStep[repoID]
				curTest = baseTest[repoID]
			}
			mu.Unlock()

			// Check which deps actually finalized with 3-arg signatures.
			final3Arg := map[string]bool{}
			for _, dep := range n.Deps {
				if nodeMap[dep].Mismatch {
					final3Arg[dep] = true
				}
			}

			if mode == runtime.SpeculationOff {
				// Non-speculative: upstream is already final, so use final3Arg directly.
				stepSrc, testSrc := renderSimStepCode(n, final3Arg, n.Mismatch, false)
				return NewScriptedModel("done",
					func(sctx context.Context, _ []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
						if err := sleepCtx(sctx, cfg.InterfaceDelay+cfg.ImplDelay); err != nil {
							return agent.Reply{}, err
						}
						return agent.Reply{
							Finish: agent.FinishToolCalls,
							ToolCalls: []agent.ToolCall{
								simReplaceCall("w1", "step.go", baseStep[repoID], stepSrc),
								simReplaceCall("w2", "step_test.go", baseTest[repoID], testSrc),
							},
						}, nil
					},
				), nil
			}

			// Speculative mode:
			// Repair attempt (callIdx > 1): adapt to final3Arg upstreams after mismatch.
			if callIdx > 1 {
				stepSrc, testSrc := renderSimStepCode(n, final3Arg, n.Mismatch, false)
				return NewScriptedModel("repaired after mismatch",
					func(sctx context.Context, _ []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
						if err := sleepCtx(sctx, cfg.RepairDelay); err != nil {
							return agent.Reply{}, err
						}
						mu.Lock()
						oldStep := curStep
						oldTest := curTest
						lastWrittenStep[repoID] = stepSrc
						lastWrittenTest[repoID] = testSrc
						mu.Unlock()
						var calls []agent.ToolCall
						if oldStep != stepSrc {
							calls = append(calls, simReplaceCall("r1", "step.go", oldStep, stepSrc))
						}
						if oldTest != testSrc {
							calls = append(calls, simReplaceCall("r2", "step_test.go", oldTest, testSrc))
						}
						if len(calls) == 0 {
							return agent.Reply{Content: "already matches", Finish: agent.FinishStop}, nil
						}
						return agent.Reply{Finish: agent.FinishToolCalls, ToolCalls: calls}, nil
					},
				), nil
			}

			// First attempt in interface_first mode:
			isNonLeaf := n.Layer < depth
			if isNonLeaf {
				var stubStep, stubTest string
				return NewScriptedModel("implemented",
					// Step 1: sleep InterfaceDelay, write compiling 2-arg interface stub + publish_interface.
					func(sctx context.Context, msgs []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
						if err := sleepCtx(sctx, cfg.InterfaceDelay); err != nil {
							return agent.Reply{}, err
						}
						depMap := final3Arg
						if len(msgs) > 0 && strings.Contains(msgs[0].Content, "SPECULATIVE START") {
							depMap = map[string]bool{} // speculative upstreams expose 2-arg interface
						}
						stubStep, stubTest = renderSimStepCode(n, depMap, false, true)
						mu.Lock()
						lastWrittenStep[repoID] = stubStep
						lastWrittenTest[repoID] = stubTest
						mu.Unlock()
						return agent.Reply{
							Finish: agent.FinishToolCalls,
							ToolCalls: []agent.ToolCall{
								simReplaceCall("p1", "step.go", baseStep[repoID], stubStep),
								simReplaceCall("p2", "step_test.go", baseTest[repoID], stubTest),
								{ID: "pub", Name: "publish_interface", Arguments: `{}`},
							},
						}, nil
					},
					// Step 2: sleep ImplDelay, write real implementation (with 3-arg signature if n.Mismatch!).
					func(sctx context.Context, msgs []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
						if err := sleepCtx(sctx, cfg.ImplDelay); err != nil {
							return agent.Reply{}, err
						}
						depMap := final3Arg
						if len(msgs) > 0 && strings.Contains(msgs[0].Content, "SPECULATIVE START") {
							depMap = map[string]bool{}
						}
						finalStep, finalTest := renderSimStepCode(n, depMap, n.Mismatch, false)
						mu.Lock()
						lastWrittenStep[repoID] = finalStep
						lastWrittenTest[repoID] = finalTest
						mu.Unlock()
						var calls []agent.ToolCall
						if stubStep != finalStep {
							calls = append(calls, simReplaceCall("f1", "step.go", stubStep, finalStep))
						}
						if stubTest != finalTest {
							calls = append(calls, simReplaceCall("f2", "step_test.go", stubTest, finalTest))
						}
						return agent.Reply{Finish: agent.FinishToolCalls, ToolCalls: calls}, nil
					},
				), nil
			}

			// Leaf node (no downstreams to publish to).
			return NewScriptedModel("leaf done",
				func(sctx context.Context, msgs []agent.Message, _ []agent.ToolSpec) (agent.Reply, error) {
					if err := sleepCtx(sctx, cfg.InterfaceDelay+cfg.ImplDelay); err != nil {
						return agent.Reply{}, err
					}
					depMap := final3Arg
					if len(msgs) > 0 && strings.Contains(msgs[0].Content, "SPECULATIVE START") {
						depMap = map[string]bool{}
					}
					finalStep, finalTest := renderSimStepCode(n, depMap, false, false)
					mu.Lock()
					lastWrittenStep[repoID] = finalStep
					lastWrittenTest[repoID] = finalTest
					mu.Unlock()
					return agent.Reply{
						Finish: agent.FinishToolCalls,
						ToolCalls: []agent.ToolCall{
							simReplaceCall("l1", "step.go", baseStep[repoID], finalStep),
							simReplaceCall("l2", "step_test.go", baseTest[repoID], finalTest),
						},
					}, nil
				},
			), nil
		},
	})
	if err != nil {
		pt.Error = fmt.Sprintf("runtime.Open: %v", err)
		return pt
	}
	defer func() { _ = coord.Close() }()

	// Measure ONLY the Run() wall-clock time (excluding baseline cache warm & git init).
	runStart := time.Now()
	st, err := coord.Run(ctx)
	pt.WallClockSeconds = time.Since(runStart).Seconds()
	if err != nil {
		pt.Error = fmt.Sprintf("runtime.Run: %v", err)
	}
	pt.AllVerified = workflow.AllReadyForRelease(st)
	pt.TotalModelCalls = st.TotalModelCalls()
	pt.SpecStats = st.Speculation
	pt.Timeline = ComputeTimelineFromStateDir(stateDir, st, coord.TimingStats())
	return pt
}

// FormatSpecSimMarkdown renders Experiment C1 simulation results with explicit simulation disclaimers.
func FormatSpecSimMarkdown(rep SpecSimReport) string {
	var b strings.Builder
	b.WriteString("# Experiment C1: Interface-First Speculation Mechanism Simulation (Off vs Interface-First)\n\n")
	fmt.Fprintf(&b, "> **SIMULATION NOTICE**: %s\n\n", rep.Disclaimer)
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`\n", rep.BackendKind)
	fmt.Fprintf(&b, "- Synthetic Delays: `interface=%.2fs`, `impl=%.2fs`, `repair=%.2fs`\n\n", rep.InterfaceDelay, rep.ImplDelay, rep.RepairDelay)

	b.WriteString("## Pairwise Mechanism Comparison\n\n")
	b.WriteString("| Depth | Width | Mismatch Prob | Off Wall (s) | Spec Wall (s) | Measured Ratio (Spec/Off) | Model-Only Theoretical Ratio | Off Avg Delay (s) | Spec Avg Delay (s) | Off Calls | Spec Calls (Δ) | Off Gates | Spec Gates | Confirmed/Mismatched | All Verified |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
	for _, c := range rep.Comparisons {
		fmt.Fprintf(&b, "| %d | %d | %.2f | %.2f | %.2f | **%.2fx** | %.2fx | %.2f | %.2f | %d | %d (%+d) | %d | %d | %d / %d | %v |\n",
			c.Depth, c.Width, c.MismatchProb,
			c.OffWallSeconds, c.SpecWallSeconds, c.WallRatioSpecOverOff, c.TheoreticalModelRatio,
			c.OffAvgDelaySeconds, c.SpecAvgDelaySeconds,
			c.OffModelCalls, c.SpecModelCalls, c.ExtraModelCalls,
			c.OffGateRuns, c.SpecGateRuns,
			c.Confirmed, c.Mismatched, c.AllVerified)
	}
	return b.String()
}

// WriteSpecSimReport persists JSON and Markdown outputs for Experiment C1.
func WriteSpecSimReport(outDir string, rep SpecSimReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "specsim_report.json")
	mdPath = filepath.Join(outDir, "specsim_report.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatSpecSimMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}
