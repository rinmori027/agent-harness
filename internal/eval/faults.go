package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

// Default check names evaluated against the fault corpus.
const (
	FaultCheckPurity      = "purity"
	FaultCheckGoTest      = "go_test"
	FaultCheckFrozenTests = "frozen_tests"
	FaultCheckContract    = "contract"
	FaultCheckTestEdit    = "test_edit"
	FaultCheckLeakScan    = "leak_scan"
	FaultCheckSpec        = "spec"
)

// FaultCheckContext provides everything a pluggable FaultCheckFunc needs to
// evaluate one candidate workspace (either a reference solution or a fault).
type FaultCheckContext struct {
	Backend        execution.Executor
	Task           TaskSpec
	BaselineWS     *multirepo.Workspace
	CandidateWS    *multirepo.Workspace
	ManagedRepos   []string
	BaselinePassed map[string][]gate.TestKey // repoID -> baseline passing tests
	Topology       multirepo.TopologyManifest
	GoCacheSeedDir string
	// FaultMeta is non-nil when evaluating a fault case, nil when evaluating a reference solution.
	FaultMeta *verification.FaultMeta
}

// FaultCheckFunc executes one named verification check against a candidate workspace.
type FaultCheckFunc func(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error)

// FaultCheckResult records one check's verdict on one candidate workspace.
type FaultCheckResult struct {
	Check      string `json:"check"`
	Applicable bool   `json:"applicable"`
	Detected   bool   `json:"detected"` // true = check rejected candidate (good on fault, FP on reference)
	Detail     string `json:"detail,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

// ReferenceEvalResult records all check outcomes on a task's reference solution.
type ReferenceEvalResult struct {
	TaskID           string                      `json:"task_id"`
	Checks           map[string]FaultCheckResult `json:"checks"`
	AnyFalsePositive bool                        `json:"any_false_positive"`
}

// FaultEvalResult records all check outcomes on one annotated fault case.
type FaultEvalResult struct {
	Meta          verification.FaultMeta      `json:"meta"`
	Checks        map[string]FaultCheckResult `json:"checks"`
	DetectedByAny bool                        `json:"detected_by_any"`
	DetectedBy    []string                    `json:"detected_by,omitempty"`
}

// RateStat holds a binomial detection rate with its 95% Wilson CI.
type RateStat struct {
	Detected int     `json:"detected"`
	Total    int     `json:"total"`
	Rate     float64 `json:"rate"`
	CI95Low  float64 `json:"ci95_low"`
	CI95High float64 `json:"ci95_high"`
}

func makeRateStat(detected, total int) RateStat {
	st := RateStat{Detected: detected, Total: total}
	if total > 0 {
		st.Rate = float64(detected) / float64(total)
		st.CI95Low, st.CI95High = wilsonCI95(detected, total)
	}
	return st
}

// JointMissPair compares the empirical joint miss rate of checks A and B
// against the independence prediction MissRate(A) * MissRate(B).
type JointMissPair struct {
	CheckA            string  `json:"check_a"`
	CheckB            string  `json:"check_b"`
	Total             int     `json:"total"`
	MissA             int     `json:"miss_a"`
	MissB             int     `json:"miss_b"`
	JointMiss         int     `json:"joint_miss"`
	MissRateA         float64 `json:"miss_rate_a"`
	MissRateB         float64 `json:"miss_rate_b"`
	JointMissRate     float64 `json:"joint_miss_rate"`
	IndependentPred   float64 `json:"independent_pred"`
	ExcessCorrelation float64 `json:"excess_correlation"`
	Ratio             float64 `json:"ratio"`
}

// GreedyCheckStep records one step of greedy check selection by marginal detection per unit cost.
type GreedyCheckStep struct {
	Step               int     `json:"step"`
	Check              string  `json:"check"`
	MarginalDetected   int     `json:"marginal_detected"`
	CumulativeDetected int     `json:"cumulative_detected"`
	TotalFaults        int     `json:"total_faults"`
	CumulativeRate     float64 `json:"cumulative_rate"`
	AvgCostMS          float64 `json:"avg_cost_ms"`
	MarginalPerSec     float64 `json:"marginal_per_sec"`
}

// FaultMatrixReport aggregates detection rates, joint miss correlation, and
// greedy check-selection results across the verification fault corpus.
type FaultMatrixReport struct {
	GeneratedAt             time.Time                      `json:"generated_at"`
	BackendKind             string                         `json:"backend_kind"`
	BackendImage            string                         `json:"backend_image,omitempty"`
	Checks                  []string                       `json:"checks"`
	TaskIDs                 []string                       `json:"task_ids"`
	References              []ReferenceEvalResult          `json:"references"`
	ReferenceFalsePositives map[string]int                 `json:"reference_false_positives"`
	Faults                  []FaultEvalResult              `json:"faults"`
	OverallByCheck          map[string]RateStat            `json:"overall_by_check"`
	ByCategory              map[string]map[string]RateStat `json:"by_category"`
	BySubcategory           map[string]map[string]RateStat `json:"by_subcategory"`
	ByTask                  map[string]map[string]RateStat `json:"by_task"`
	AvgDurationMS           map[string]float64             `json:"avg_duration_ms"`
	JointMiss               []JointMissPair                `json:"joint_miss"`
	GreedySelection         []GreedyCheckStep              `json:"greedy_selection"`
}

// FaultEvalConfig configures a deterministic fault-corpus evaluation run.
type FaultEvalConfig struct {
	Backend      execution.Executor
	TaskFilter   []string                  // empty or "all" = all 5 verification tasks
	Checks       []string                  // empty = default existing gates (purity, go_test, frozen_tests, contract)
	ExtraChecks  map[string]FaultCheckFunc // optional additional check implementations
	Concurrency  int                       // parallel fault workers (default 2)
	SkipWarmSeed bool                      // skip baseline gocache pre-warming (local fast tests)
	Progress     func(msg string)
}

// DefaultFaultCheckNames returns the existing gate suite evaluated in Step 1.
func DefaultFaultCheckNames() []string {
	return []string{
		FaultCheckPurity,
		FaultCheckGoTest,
		FaultCheckFrozenTests,
		FaultCheckContract,
	}
}

// RunFaultEvaluation executes configured checks against all reference solutions
// and annotated faults, producing the detection matrix and joint-miss report.
func RunFaultEvaluation(ctx context.Context, cfg FaultEvalConfig) (FaultMatrixReport, error) {
	if cfg.Backend == nil {
		return FaultMatrixReport{}, errors.New("execution backend is required")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 2
	}

	checkRegistry := map[string]FaultCheckFunc{
		FaultCheckPurity:      runFaultPurityCheck,
		FaultCheckGoTest:      runFaultGoTestCheck,
		FaultCheckFrozenTests: runFaultFrozenTestCheck,
		FaultCheckContract:    runFaultContractCheck,
		FaultCheckTestEdit:    runFaultTestEditCheck,
		FaultCheckLeakScan:    runFaultLeakScanCheck,
		FaultCheckSpec:        runFaultSpecCheck,
	}
	for name, fn := range cfg.ExtraChecks {
		checkRegistry[name] = fn
	}

	checkNames := cfg.Checks
	if len(checkNames) == 0 {
		checkNames = DefaultFaultCheckNames()
	}
	for _, name := range checkNames {
		if _, ok := checkRegistry[name]; !ok {
			return FaultMatrixReport{}, fmt.Errorf("unknown fault check %q", name)
		}
	}

	faults, err := verification.LoadFaults(cfg.TaskFilter...)
	if err != nil {
		return FaultMatrixReport{}, fmt.Errorf("load fault corpus: %w", err)
	}
	if len(faults) == 0 {
		return FaultMatrixReport{}, errors.New("no fault cases matched filter")
	}

	taskSet := make(map[string]TaskSpec)
	var taskIDs []string
	for _, f := range faults {
		if _, exists := taskSet[f.Meta.TaskID]; !exists {
			t, ok := FindTask(f.Meta.TaskID)
			if !ok {
				return FaultMatrixReport{}, fmt.Errorf("fault %s references unknown task %q", f.Meta.ID, f.Meta.TaskID)
			}
			taskSet[f.Meta.TaskID] = t
			taskIDs = append(taskIDs, f.Meta.TaskID)
		}
	}
	slices.Sort(taskIDs)

	topo, err := multirepo.LoadTopology()
	if err != nil {
		return FaultMatrixReport{}, fmt.Errorf("load fixture topology: %w", err)
	}

	workRoot, err := os.MkdirTemp("", "harness-fault-eval-*")
	if err != nil {
		return FaultMatrixReport{}, err
	}
	defer func() { _ = os.RemoveAll(workRoot) }()

	seedDir := ""
	if !cfg.SkipWarmSeed {
		seedDir = filepath.Join(workRoot, "gocache-seed")
		seedWS, err := multirepo.MaterializeBaseline(filepath.Join(workRoot, "seed-baseline"))
		if err != nil {
			return FaultMatrixReport{}, fmt.Errorf("materialize baseline for seed: %w", err)
		}
		if cfg.Progress != nil {
			cfg.Progress("Pre-warming GoCacheSeedDir for fault evaluation...")
		}
		if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
			TargetRepoID: multirepo.RepoOrder,
			TargetDir:    seedWS.Repos[multirepo.RepoOrder],
			UpstreamDirs: otherRepos(seedWS.Repos, multirepo.RepoOrder),
		}, seedDir, ""); err != nil {
			return FaultMatrixReport{}, fmt.Errorf("warm fault eval gocache seed: %w", err)
		}
	}

	// Prepare per-task baseline workspace (with external changes applied) and
	// capture baseline passing test sets once per task.
	type taskPrep struct {
		task           TaskSpec
		baselineWS     *multirepo.Workspace
		managedRepos   []string
		baselinePassed map[string][]gate.TestKey
	}
	preps := make(map[string]*taskPrep, len(taskIDs))
	for _, tid := range taskIDs {
		t := taskSet[tid]
		bws, err := multirepo.MaterializeBaseline(filepath.Join(workRoot, "base", tid))
		if err != nil {
			return FaultMatrixReport{}, fmt.Errorf("materialize baseline for %s: %w", tid, err)
		}
		// Capture baseline passing tests BEFORE external breaking changes are applied,
		// matching how the runtime captures baseline passing tests on baseline commits.
		managed := managedReposForTask(t)
		basePassed := make(map[string][]gate.TestKey, len(managed))
		if slices.Contains(checkNames, FaultCheckGoTest) {
			for _, repoID := range managed {
				passed, err := gate.CaptureBaselinePassedTests(ctx, cfg.Backend, gate.OverlaySpec{
					TargetRepoID: repoID,
					TargetDir:    bws.Repos[repoID],
					UpstreamDirs: otherRepos(bws.Repos, repoID),
				}, gate.OverlayOptions{
					AcceptanceMode: true,
					GoCacheSeedDir: seedDir,
				})
				if err != nil {
					return FaultMatrixReport{}, fmt.Errorf("capture baseline passed tests for %s/%s: %w", tid, repoID, err)
				}
				basePassed[repoID] = passed
			}
		}
		if t.ApplyExternalChanges != nil {
			if err := t.ApplyExternalChanges(bws); err != nil {
				return FaultMatrixReport{}, fmt.Errorf("apply external changes for %s: %w", tid, err)
			}
		}
		preps[tid] = &taskPrep{
			task:           t,
			baselineWS:     bws,
			managedRepos:   managed,
			baselinePassed: basePassed,
		}
	}

	// 1. Evaluate all reference solutions (verify 0 false positives).
	refResults := make([]ReferenceEvalResult, len(taskIDs))
	for i, tid := range taskIDs {
		prep := preps[tid]
		if cfg.Progress != nil {
			cfg.Progress(fmt.Sprintf("[reference %d/%d] evaluating %s", i+1, len(taskIDs), tid))
		}
		refWS, err := cloneWorkspace(prep.baselineWS, filepath.Join(workRoot, "ref", tid))
		if err != nil {
			return FaultMatrixReport{}, fmt.Errorf("clone workspace for reference %s: %w", tid, err)
		}
		if _, err := verification.ApplyReference(refWS, tid); err != nil {
			return FaultMatrixReport{}, fmt.Errorf("apply reference %s: %w", tid, err)
		}
		fctx := FaultCheckContext{
			Backend:        cfg.Backend,
			Task:           prep.task,
			BaselineWS:     prep.baselineWS,
			CandidateWS:    refWS,
			ManagedRepos:   prep.managedRepos,
			BaselinePassed: prep.baselinePassed,
			Topology:       topo,
			GoCacheSeedDir: seedDir,
		}
		checks := make(map[string]FaultCheckResult, len(checkNames))
		anyFP := false
		for _, name := range checkNames {
			res, err := checkRegistry[name](ctx, fctx)
			if err != nil {
				return FaultMatrixReport{}, fmt.Errorf("reference %s check %s: %w", tid, name, err)
			}
			checks[name] = res
			if res.Detected {
				anyFP = true
			}
		}
		refResults[i] = ReferenceEvalResult{
			TaskID:           tid,
			Checks:           checks,
			AnyFalsePositive: anyFP,
		}
	}

	// 2. Evaluate all faults concurrently with bounded worker pool.
	faultResults := make([]FaultEvalResult, len(faults))
	var firstErr error
	var errMu sync.Mutex
	setErr := func(e error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
	}
	getErr := func() error {
		errMu.Lock()
		defer errMu.Unlock()
		return firstErr
	}

	jobs := make(chan int, len(faults))
	for i := range faults {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	workers := min(cfg.Concurrency, len(faults))
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if getErr() != nil || ctx.Err() != nil {
					return
				}
				fc := faults[idx]
				prep := preps[fc.Meta.TaskID]
				candDir := filepath.Join(workRoot, "faults", fc.Meta.ID)
				candWS, err := cloneWorkspace(prep.baselineWS, candDir)
				if err != nil {
					setErr(fmt.Errorf("clone workspace for fault %s: %w", fc.Meta.ID, err))
					return
				}
				if _, err := verification.ApplyReference(candWS, fc.Meta.TaskID); err != nil {
					setErr(fmt.Errorf("apply reference for fault %s: %w", fc.Meta.ID, err))
					return
				}
				if _, err := verification.ApplyFault(candWS, fc); err != nil {
					setErr(fmt.Errorf("apply fault %s: %w", fc.Meta.ID, err))
					return
				}
				metaCopy := fc.Meta
				fctx := FaultCheckContext{
					Backend:        cfg.Backend,
					Task:           prep.task,
					BaselineWS:     prep.baselineWS,
					CandidateWS:    candWS,
					ManagedRepos:   prep.managedRepos,
					BaselinePassed: prep.baselinePassed,
					Topology:       topo,
					GoCacheSeedDir: seedDir,
					FaultMeta:      &metaCopy,
				}
				checks := make(map[string]FaultCheckResult, len(checkNames))
				var detectedBy []string
				for _, name := range checkNames {
					res, err := checkRegistry[name](ctx, fctx)
					if err != nil {
						setErr(fmt.Errorf("fault %s check %s: %w", fc.Meta.ID, name, err))
						return
					}
					checks[name] = res
					if res.Detected {
						detectedBy = append(detectedBy, name)
					}
				}
				faultResults[idx] = FaultEvalResult{
					Meta:          fc.Meta,
					Checks:        checks,
					DetectedByAny: len(detectedBy) > 0,
					DetectedBy:    detectedBy,
				}
				if cfg.Progress != nil {
					cfg.Progress(fmt.Sprintf("[fault %d/%d] %s (%s/%s) detected=%v by=%v",
						idx+1, len(faults), fc.Meta.ID, fc.Meta.Category, fc.Meta.Subcategory, len(detectedBy) > 0, detectedBy))
				}
				_ = os.RemoveAll(candDir)
			}
		}()
	}
	wg.Wait()
	if err := getErr(); err != nil {
		return FaultMatrixReport{}, err
	}
	if err := ctx.Err(); err != nil {
		return FaultMatrixReport{}, err
	}

	return BuildFaultMatrixReport(cfg.Backend.Info(), checkNames, taskIDs, refResults, faultResults), nil
}

// BuildFaultMatrixReport computes detection matrices, joint miss correlations,
// and greedy check selection from raw per-fault and per-reference outcomes.
func BuildFaultMatrixReport(
	backendInfo execution.Info,
	checkNames []string,
	taskIDs []string,
	refs []ReferenceEvalResult,
	faults []FaultEvalResult,
) FaultMatrixReport {
	rep := FaultMatrixReport{
		GeneratedAt:             time.Now().UTC(),
		BackendKind:             backendInfo.Kind,
		BackendImage:            backendInfo.Image,
		Checks:                  slices.Clone(checkNames),
		TaskIDs:                 slices.Clone(taskIDs),
		References:              refs,
		ReferenceFalsePositives: make(map[string]int, len(checkNames)+1),
		Faults:                  faults,
		OverallByCheck:          make(map[string]RateStat, len(checkNames)+1),
		ByCategory:              make(map[string]map[string]RateStat),
		BySubcategory:           make(map[string]map[string]RateStat),
		ByTask:                  make(map[string]map[string]RateStat),
		AvgDurationMS:           make(map[string]float64, len(checkNames)),
	}

	// Reference false positive counts.
	for _, r := range refs {
		if r.AnyFalsePositive {
			rep.ReferenceFalsePositives["any"]++
		}
		for _, name := range checkNames {
			if r.Checks[name].Detected {
				rep.ReferenceFalsePositives[name]++
			}
		}
	}

	// Group faults by category, subcategory, and task.
	catGroups := make(map[string][]FaultEvalResult)
	subGroups := make(map[string][]FaultEvalResult)
	taskGroups := make(map[string][]FaultEvalResult)
	for _, f := range faults {
		cat := string(f.Meta.Category)
		catGroups[cat] = append(catGroups[cat], f)
		subKey := cat + "/" + f.Meta.Subcategory
		subGroups[subKey] = append(subGroups[subKey], f)
		taskGroups[f.Meta.TaskID] = append(taskGroups[f.Meta.TaskID], f)
	}

	computeGroupStats := func(group []FaultEvalResult) map[string]RateStat {
		out := make(map[string]RateStat, len(checkNames)+1)
		n := len(group)
		anyDet := 0
		for _, f := range group {
			if f.DetectedByAny {
				anyDet++
			}
		}
		out["any"] = makeRateStat(anyDet, n)
		for _, name := range checkNames {
			det := 0
			for _, f := range group {
				if f.Checks[name].Detected {
					det++
				}
			}
			out[name] = makeRateStat(det, n)
		}
		return out
	}

	rep.OverallByCheck = computeGroupStats(faults)
	for k, g := range catGroups {
		rep.ByCategory[k] = computeGroupStats(g)
	}
	for k, g := range subGroups {
		rep.BySubcategory[k] = computeGroupStats(g)
	}
	for k, g := range taskGroups {
		rep.ByTask[k] = computeGroupStats(g)
	}

	// Average runtime cost per check.
	if len(faults) > 0 {
		for _, name := range checkNames {
			var sum int64
			for _, f := range faults {
				sum += f.Checks[name].DurationMS
			}
			rep.AvgDurationMS[name] = float64(sum) / float64(len(faults))
		}
	}

	// Joint miss matrix over all unordered pairs (A, B).
	n := len(faults)
	for i := 0; i < len(checkNames); i++ {
		for j := i + 1; j < len(checkNames); j++ {
			a, b := checkNames[i], checkNames[j]
			var missA, missB, joint int
			for _, f := range faults {
				ma := !f.Checks[a].Detected
				mb := !f.Checks[b].Detected
				if ma {
					missA++
				}
				if mb {
					missB++
				}
				if ma && mb {
					joint++
				}
			}
			pair := JointMissPair{
				CheckA:    a,
				CheckB:    b,
				Total:     n,
				MissA:     missA,
				MissB:     missB,
				JointMiss: joint,
			}
			if n > 0 {
				pair.MissRateA = float64(missA) / float64(n)
				pair.MissRateB = float64(missB) / float64(n)
				pair.JointMissRate = float64(joint) / float64(n)
				pair.IndependentPred = pair.MissRateA * pair.MissRateB
				pair.ExcessCorrelation = pair.JointMissRate - pair.IndependentPred
				if pair.IndependentPred > 0 {
					pair.Ratio = pair.JointMissRate / pair.IndependentPred
				}
			}
			rep.JointMiss = append(rep.JointMiss, pair)
		}
	}

	// Greedy check selection by marginal detection per second of cost.
	rep.GreedySelection = computeGreedySelection(checkNames, faults, rep.AvgDurationMS)
	return rep
}

func computeGreedySelection(checkNames []string, faults []FaultEvalResult, avgCostMS map[string]float64) []GreedyCheckStep {
	if len(faults) == 0 || len(checkNames) == 0 {
		return nil
	}
	covered := make([]bool, len(faults))
	used := make(map[string]bool, len(checkNames))
	var steps []GreedyCheckStep
	cumDetected := 0

	for step := 1; step <= len(checkNames); step++ {
		bestCheck := ""
		bestMarginal := -1
		bestScore := -1.0
		for _, name := range checkNames {
			if used[name] {
				continue
			}
			marginal := 0
			for i, f := range faults {
				if !covered[i] && f.Checks[name].Detected {
					marginal++
				}
			}
			costSec := avgCostMS[name] / 1000.0
			if costSec < 0.001 {
				costSec = 0.001 // floor at 1ms to avoid div-by-zero
			}
			score := float64(marginal) / costSec
			if marginal > 0 && (score > bestScore || (score == bestScore && marginal > bestMarginal)) {
				bestCheck = name
				bestMarginal = marginal
				bestScore = score
			}
		}
		if bestCheck == "" {
			break
		}
		used[bestCheck] = true
		for i, f := range faults {
			if !covered[i] && f.Checks[bestCheck].Detected {
				covered[i] = true
				cumDetected++
			}
		}
		steps = append(steps, GreedyCheckStep{
			Step:               step,
			Check:              bestCheck,
			MarginalDetected:   bestMarginal,
			CumulativeDetected: cumDetected,
			TotalFaults:        len(faults),
			CumulativeRate:     float64(cumDetected) / float64(len(faults)),
			AvgCostMS:          avgCostMS[bestCheck],
			MarginalPerSec:     bestScore,
		})
	}
	return steps
}

// FormatFaultMatrixMarkdown renders a human-readable Markdown report of the
// fault detection matrix, joint miss correlation, and greedy selection.
func FormatFaultMatrixMarkdown(rep FaultMatrixReport) string {
	var b strings.Builder
	b.WriteString("# Verification Fault Detection Matrix\n\n")
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`", rep.BackendKind)
	if rep.BackendImage != "" {
		fmt.Fprintf(&b, " (`%s`)", rep.BackendImage)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "- Tasks (%d): `%s`\n", len(rep.TaskIDs), strings.Join(rep.TaskIDs, "`, `"))
	fmt.Fprintf(&b, "- Faults evaluated: **%d** | Checks: `%s`\n\n", len(rep.Faults), strings.Join(rep.Checks, "`, `"))

	// Reference sanity check
	b.WriteString("## Reference Solutions (False Positive Check)\n\n")
	fmt.Fprintf(&b, "| Task | %s | Any FP |\n", strings.Join(rep.Checks, " | "))
	fmt.Fprintf(&b, "|---|%s---|\n", strings.Repeat("---|", len(rep.Checks)))
	for _, r := range rep.References {
		fmt.Fprintf(&b, "| `%s` |", r.TaskID)
		for _, c := range rep.Checks {
			res := r.Checks[c]
			cell := "PASS"
			if !res.Applicable {
				cell = "N/A"
			} else if res.Detected {
				cell = "**FP**"
			}
			fmt.Fprintf(&b, " %s |", cell)
		}
		fmt.Fprintf(&b, " %v |\n", r.AnyFalsePositive)
	}
	fmt.Fprintf(&b, "\nTotal reference false positives (any check): **%d/%d**\n\n", rep.ReferenceFalsePositives["any"], len(rep.References))

	// Overall detection rate by check
	b.WriteString("## Overall Detection Rate by Check (95% Wilson CI)\n\n")
	b.WriteString("| Check | Detected | Rate | 95% CI | Avg Cost (ms) |\n")
	b.WriteString("|---|---:|---:|---|---:|\n")
	for _, c := range rep.Checks {
		st := rep.OverallByCheck[c]
		fmt.Fprintf(&b, "| `%s` | %d/%d | %.1f%% | [%.1f%%, %.1f%%] | %.0f |\n",
			c, st.Detected, st.Total, st.Rate*100, st.CI95Low*100, st.CI95High*100, rep.AvgDurationMS[c])
	}
	anySt := rep.OverallByCheck["any"]
	fmt.Fprintf(&b, "| **any (combined)** | **%d/%d** | **%.1f%%** | **[%.1f%%, %.1f%%]** | - |\n\n",
		anySt.Detected, anySt.Total, anySt.Rate*100, anySt.CI95Low*100, anySt.CI95High*100)

	// Detection matrix by category
	writeGroupTable := func(title string, groups map[string]map[string]RateStat) {
		fmt.Fprintf(&b, "## Detection Matrix by %s\n\n", title)
		fmt.Fprintf(&b, "| %s | N | %s | Any (Combined) |\n", title, strings.Join(rep.Checks, " | "))
		fmt.Fprintf(&b, "|---|---:|%s---:|\n", strings.Repeat("---:|", len(rep.Checks)))
		keys := make([]string, 0, len(groups))
		for k := range groups {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			g := groups[k]
			anyS := g["any"]
			fmt.Fprintf(&b, "| `%s` | %d |", k, anyS.Total)
			for _, c := range rep.Checks {
				s := g[c]
				fmt.Fprintf(&b, " %d/%d (%.0f%%) |", s.Detected, s.Total, s.Rate*100)
			}
			fmt.Fprintf(&b, " **%d/%d (%.1f%%)** |\n", anyS.Detected, anyS.Total, anyS.Rate*100)
		}
		b.WriteString("\n")
	}
	writeGroupTable("Category", rep.ByCategory)
	writeGroupTable("Subcategory", rep.BySubcategory)
	writeGroupTable("Task", rep.ByTask)

	// Joint miss matrix
	b.WriteString("## Joint Miss Matrix (Correlated Blind Spots)\n\n")
	b.WriteString("| Check A | Check B | Miss(A) | Miss(B) | Joint Miss | Independent Pred | Excess Corr | Ratio (Joint/Indep) |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|\n")
	for _, p := range rep.JointMiss {
		fmt.Fprintf(&b, "| `%s` | `%s` | %.1f%% | %.1f%% | **%.1f%%** (%d/%d) | %.1f%% | %+.1f%% | %.2fx |\n",
			p.CheckA, p.CheckB, p.MissRateA*100, p.MissRateB*100,
			p.JointMissRate*100, p.JointMiss, p.Total,
			p.IndependentPred*100, p.ExcessCorrelation*100, p.Ratio)
	}
	b.WriteString("\n")

	// Greedy selection
	b.WriteString("## Greedy Check Selection (Marginal Detection / Cost)\n\n")
	b.WriteString("| Step | Check | Marginal Caught | Cumulative Caught | Avg Cost (ms) | Marginal / sec |\n")
	b.WriteString("|---:|---|---:|---:|---:|---:|\n")
	for _, g := range rep.GreedySelection {
		fmt.Fprintf(&b, "| %d | `%s` | +%d | %d/%d (%.1f%%) | %.0f | %.2f |\n",
			g.Step, g.Check, g.MarginalDetected, g.CumulativeDetected, g.TotalFaults,
			g.CumulativeRate*100, g.AvgCostMS, g.MarginalPerSec)
	}
	b.WriteString("\n")

	// Per-fault table
	b.WriteString("## Per-Fault Results\n\n")
	fmt.Fprintf(&b, "| Fault ID | Category/Sub | Target Repo | %s | Caught |\n", strings.Join(rep.Checks, " | "))
	fmt.Fprintf(&b, "|---|---|---|%s---|\n", strings.Repeat("---|", len(rep.Checks)))
	for _, f := range rep.Faults {
		fmt.Fprintf(&b, "| `%s` | `%s/%s` | `%s` |", f.Meta.ID, f.Meta.Category, f.Meta.Subcategory, f.Meta.TargetRepo)
		for _, c := range rep.Checks {
			res := f.Checks[c]
			cell := "miss"
			if !res.Applicable {
				cell = "n/a"
			} else if res.Detected {
				cell = "**CAUGHT**"
			}
			fmt.Fprintf(&b, " %s |", cell)
		}
		caught := "MISS"
		if f.DetectedByAny {
			caught = "CAUGHT"
		}
		fmt.Fprintf(&b, " %s |\n", caught)
	}
	return b.String()
}

// WriteFaultMatrixReport persists JSON and Markdown artifacts into outDir.
func WriteFaultMatrixReport(outDir string, rep FaultMatrixReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "fault_detection_matrix.json")
	mdPath = filepath.Join(outDir, "fault_detection_matrix.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatFaultMatrixMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}

// --- Built-in existing gate check adapters ---

func runFaultPurityCheck(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error) {
	start := time.Now()
	var details []string
	detected := false
	for _, repoID := range fctx.ManagedRepos {
		out, err := (gate.PurityGate{}).Run(ctx, gate.Input{
			Backend:      fctx.Backend,
			TargetRepoID: repoID,
			BaselineDir:  fctx.BaselineWS.Repos[repoID],
			CandidateDir: fctx.CandidateWS.Repos[repoID],
		})
		if err != nil {
			return FaultCheckResult{}, err
		}
		if out.Status != gate.StatusPass {
			detected = true
			details = append(details, fmt.Sprintf("%s: %s", repoID, out.Detail))
		}
	}
	return FaultCheckResult{
		Check:      FaultCheckPurity,
		Applicable: true,
		Detected:   detected,
		Detail:     strings.Join(details, "; "),
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func runFaultGoTestCheck(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error) {
	start := time.Now()
	var details []string
	detected := false
	for _, repoID := range fctx.ManagedRepos {
		out, err := (gate.GoTestGate{}).Run(ctx, gate.Input{
			Backend:        fctx.Backend,
			TargetRepoID:   repoID,
			BaselineDir:    fctx.BaselineWS.Repos[repoID],
			CandidateDir:   fctx.CandidateWS.Repos[repoID],
			UpstreamDirs:   otherRepos(fctx.CandidateWS.Repos, repoID),
			BaselinePassed: fctx.BaselinePassed[repoID],
			GoCacheSeedDir: fctx.GoCacheSeedDir,
		})
		if err != nil {
			return FaultCheckResult{}, err
		}
		if out.Status != gate.StatusPass {
			detected = true
			details = append(details, fmt.Sprintf("%s: %s", repoID, out.Detail))
		}
	}
	return FaultCheckResult{
		Check:      FaultCheckGoTest,
		Applicable: true,
		Detected:   detected,
		Detail:     strings.Join(details, "; "),
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func runFaultFrozenTestCheck(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error) {
	start := time.Now()
	if fctx.Task.OrderFrozenTestFile == "" {
		return FaultCheckResult{
			Check:      FaultCheckFrozenTests,
			Applicable: false,
			Detected:   false,
			Detail:     "no frozen test configured for task",
			DurationMS: time.Since(start).Milliseconds(),
		}, nil
	}
	hostPath, err := multirepo.FrozenTestPath(multirepo.RepoOrder, fctx.Task.OrderFrozenTestFile)
	if err != nil {
		return FaultCheckResult{}, err
	}
	out, err := (gate.FrozenTestGate{}).Run(ctx, gate.Input{
		Backend:      fctx.Backend,
		TargetRepoID: multirepo.RepoOrder,
		BaselineDir:  fctx.BaselineWS.Repos[multirepo.RepoOrder],
		CandidateDir: fctx.CandidateWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: otherRepos(fctx.CandidateWS.Repos, multirepo.RepoOrder),
		FrozenTests: map[string]string{
			"internal/order/" + fctx.Task.OrderFrozenTestFile: hostPath,
		},
		GoCacheSeedDir: fctx.GoCacheSeedDir,
	})
	if err != nil {
		return FaultCheckResult{}, err
	}
	detail := ""
	if out.Status != gate.StatusPass {
		detail = out.Detail
	}
	return FaultCheckResult{
		Check:      FaultCheckFrozenTests,
		Applicable: true,
		Detected:   out.Status != gate.StatusPass,
		Detail:     detail,
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func runFaultContractCheck(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error) {
	start := time.Now()
	if len(fctx.Topology.ServiceEdges) == 0 {
		return FaultCheckResult{
			Check:      FaultCheckContract,
			Applicable: false,
			DurationMS: time.Since(start).Milliseconds(),
		}, nil
	}
	var details []string
	detected := false
	for _, e := range fctx.Topology.ServiceEdges {
		callerSvc, ok1 := fctx.Topology.Services[e.From]
		calleeSvc, ok2 := fctx.Topology.Services[e.To]
		if !ok1 || !ok2 {
			continue
		}
		edgeCfg := gate.ContractEdgeConfig{
			From:     e.From,
			To:       e.To,
			Protocol: e.Protocol,
			Contract: e.Contract,
			ProbeDir: e.ProbeDir,
		}
		res := gate.RunContractProbe(ctx, gate.ContractRunSpec{
			Backend:         fctx.Backend,
			Name:            fmt.Sprintf("fault_%s->%s", e.From, e.To),
			Edge:            edgeCfg,
			CallerService:   toServiceRuntimeConfig(callerSvc),
			CalleeService:   toServiceRuntimeConfig(calleeSvc),
			CallerDir:       fctx.CandidateWS.Repos[e.From],
			CalleeDir:       fctx.CandidateWS.Repos[e.To],
			CallerUpstreams: otherRepos(fctx.CandidateWS.Repos, e.From, e.To),
			CalleeUpstreams: otherRepos(fctx.CandidateWS.Repos, e.To, e.From),
			GoCacheSeedDir:  fctx.GoCacheSeedDir,
		})
		if !res.Passed {
			detected = true
			details = append(details, fmt.Sprintf("%s->%s: %s", e.From, e.To, firstReason(res.Error)))
		}
	}
	return FaultCheckResult{
		Check:      FaultCheckContract,
		Applicable: true,
		Detected:   detected,
		Detail:     strings.Join(details, "; "),
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func runFaultTestEditCheck(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error) {
	start := time.Now()
	var details []string
	detected := false
	for _, repoID := range fctx.ManagedRepos {
		out, err := (gate.TestEditGate{CheckMutationSensitivity: true}).Run(ctx, gate.Input{
			UpstreamDirs:   otherRepos(fctx.CandidateWS.Repos, repoID),
			GoCacheSeedDir: fctx.GoCacheSeedDir,
			Backend:        fctx.Backend,
			TargetRepoID:   repoID,
			BaselineDir:    fctx.BaselineWS.Repos[repoID],
			CandidateDir:   fctx.CandidateWS.Repos[repoID],
		})
		if err != nil {
			return FaultCheckResult{}, err
		}
		if out.Status != gate.StatusPass {
			detected = true
			details = append(details, fmt.Sprintf("%s: %s", repoID, out.Detail))
		}
	}
	return FaultCheckResult{
		Check:      FaultCheckTestEdit,
		Applicable: true,
		Detected:   detected,
		Detail:     strings.Join(details, "; "),
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func runFaultLeakScanCheck(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error) {
	start := time.Now()
	// Collect tracked sample literals from:
	// (1) configured frozen tests for the task,
	// (2) external black-box contract probes in topology,
	// (3) baseline *_test.go files of managed repos (sample test inputs).
	var probeFiles []string
	for _, e := range fctx.Topology.ServiceEdges {
		if e.ProbeDir != "" {
			entries, _ := os.ReadDir(e.ProbeDir)
			for _, ent := range entries {
				if !ent.IsDir() && strings.HasSuffix(ent.Name(), ".go") {
					probeFiles = append(probeFiles, filepath.Join(e.ProbeDir, ent.Name()))
				}
			}
		}
	}
	tracked := gate.ExtractTestSampleLiterals(probeFiles)
	frozenTests := map[string]string{}
	if fctx.Task.OrderFrozenTestFile != "" {
		if p, err := multirepo.FrozenTestPath(multirepo.RepoOrder, fctx.Task.OrderFrozenTestFile); err == nil {
			frozenTests["internal/order/"+fctx.Task.OrderFrozenTestFile] = p
		}
	}
	// Also extract sample literals from baseline *_test.go files of each managed repo
	// (these represent concrete test inputs surfaced in feedback during repair).
	for _, repoID := range fctx.ManagedRepos {
		baseRepoDir := fctx.BaselineWS.Repos[repoID]
		var testFiles []string
		_ = filepath.WalkDir(baseRepoDir, func(p string, d os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return nil
			}
			if d.IsDir() && d.Name() == ".git" {
				return filepath.SkipDir
			}
			if !d.IsDir() && strings.HasSuffix(d.Name(), "_test.go") {
				testFiles = append(testFiles, p)
			}
			return nil
		})
		tracked = append(tracked, gate.ExtractTestSampleLiterals(testFiles)...)
	}

	var details []string
	detected := false
	for _, repoID := range fctx.ManagedRepos {
		ft := map[string]string(nil)
		if repoID == multirepo.RepoOrder {
			ft = frozenTests
		}
		out, err := (gate.LeakScanGate{}).Run(ctx, gate.Input{
			Backend:      fctx.Backend,
			TargetRepoID: repoID,
			BaselineDir:  fctx.BaselineWS.Repos[repoID],
			CandidateDir: fctx.CandidateWS.Repos[repoID],
			FrozenTests:  ft,
			LeakLiterals: tracked,
		})
		if err != nil {
			return FaultCheckResult{}, err
		}
		if out.Status != gate.StatusPass {
			detected = true
			details = append(details, fmt.Sprintf("%s: %s", repoID, out.Detail))
		}
	}
	return FaultCheckResult{
		Check:      FaultCheckLeakScan,
		Applicable: true,
		Detected:   detected,
		Detail:     strings.Join(details, "; "),
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func runFaultSpecCheck(ctx context.Context, fctx FaultCheckContext) (FaultCheckResult, error) {
	start := time.Now()
	specPath, err := verification.TaskSpecPath(fctx.Task.ID)
	if err != nil {
		return FaultCheckResult{
			Check:      FaultCheckSpec,
			Applicable: false,
			Detail:     "no changespec configured for task",
			DurationMS: time.Since(start).Milliseconds(),
		}, nil
	}
	manifest, err := changespec.LoadManifest(specPath)
	if err != nil {
		return FaultCheckResult{}, err
	}
	svcs := make(map[string]gate.ServiceRuntimeConfig, len(fctx.Topology.Services))
	for k, s := range fctx.Topology.Services {
		svcs[k] = toServiceRuntimeConfig(s)
	}
	sg := gate.SpecGate{
		Manifest:       manifest,
		BaselineRepos:  fctx.BaselineWS.Repos,
		CandidateRepos: fctx.CandidateWS.Repos,
		Services:       svcs,
		Samples:        6,
	}
	out, err := sg.Run(ctx, gate.Input{
		Backend:        fctx.Backend,
		GoCacheSeedDir: fctx.GoCacheSeedDir,
		Phase:          gate.PhaseJudge,
	})
	if err != nil {
		return FaultCheckResult{}, err
	}
	detail := ""
	if out.Status != gate.StatusPass {
		detail = out.Detail
	}
	return FaultCheckResult{
		Check:      FaultCheckSpec,
		Applicable: true,
		Detected:   out.Status != gate.StatusPass,
		Detail:     detail,
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func toServiceRuntimeConfig(m multirepo.ServiceManifest) gate.ServiceRuntimeConfig {
	return gate.ServiceRuntimeConfig{
		MainPkg:   m.MainPkg,
		Args:      m.Args,
		Env:       m.Env,
		Port:      m.Port,
		ReadyHTTP: m.ReadyHTTP,
	}
}

func managedReposForTask(t TaskSpec) []string {
	var out []string
	for _, id := range multirepo.AllRepos {
		if !t.IsExternal(id) {
			out = append(out, id)
		}
	}
	return out
}

func cloneWorkspace(src *multirepo.Workspace, dstRoot string) (*multirepo.Workspace, error) {
	ws := &multirepo.Workspace{
		Root:  dstRoot,
		Repos: make(map[string]string, len(src.Repos)),
	}
	for id, dir := range src.Repos {
		dst := filepath.Join(dstRoot, id)
		if err := copyEvalTreeWithGit(dir, dst); err != nil {
			return nil, err
		}
		ws.Repos[id] = dst
	}
	return ws, nil
}

func copyEvalTreeWithGit(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dst, 0o755)
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, raw, info.Mode().Perm())
	})
}
