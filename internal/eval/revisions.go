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
	"sync/atomic"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

// RevisionBenchConfig configures Experiment A (upstream revision invalidation
// benchmark comparing conservative vs graded invalidation).
type RevisionBenchConfig struct {
	Backend       execution.Executor
	Modes         []string // defaults to ["conservative", "graded"]
	Cases         []RevisionCase
	TimingRepeats int // repeats for median timing (defaults to 3)
	Concurrency   int // defaults to 2
	Progress      func(msg string)
}

// RevisionModeOutcome captures one mode's outcome for a single (revision, downstream) pair.
type RevisionModeOutcome struct {
	Mode                   string               `json:"mode"`
	FinalStatus            workflow.NodeStatus  `json:"final_status"`
	Grade                  workflow.ImpactGrade `json:"grade,omitempty"`
	EarlyCutoff            bool                 `json:"early_cutoff"`
	CutoffPending          bool                 `json:"cutoff_pending,omitempty"`
	ReverifyGateRuns       int                  `json:"reverify_gate_runs"`
	ReverifyGatePassed     bool                 `json:"reverify_gate_passed"`
	ReverifyGateFailed     bool                 `json:"reverify_gate_failed"`
	BlockedByUpstream      bool                 `json:"blocked_by_upstream,omitempty"`
	NeedsAttention         bool                 `json:"needs_attention"`
	AttentionReason        string               `json:"attention_reason,omitempty"`
	EvidenceCovered        bool                 `json:"evidence_covered"`
	EvidenceMissing        bool                 `json:"evidence_missing"`
	Paths                  []string             `json:"paths,omitempty"`
	MedianGateSeconds      float64              `json:"median_gate_seconds"`
	MedianImpactSeconds    float64              `json:"median_impact_seconds"`
	MedianEvidenceSeconds  float64              `json:"median_evidence_seconds"`
	// ProtocolMiss: true when oracle confirmed affected, yet downstream was
	// accepted without a failing gate, without coverage evidence, and without
	// human review (e.g. silent green accept under conservative, or false cutoff).
	ProtocolMiss           bool `json:"protocol_miss"`
	// WeakEvidenceAccept: true when oracle confirmed affected, tests stayed
	// green, and graded accepted via evidence_covered (tests executed the
	// changed function without asserting on the mutated output).
	WeakEvidenceAccept     bool `json:"weak_evidence_accept"`
	// FalsePositive: true when TransformKind == semantic_preserving yet mode
	// routed downstream to needs_attention or failed.
	FalsePositive          bool `json:"false_positive"`
}

// RevisionPairResult records the differential oracle measurement and per-mode
// outcomes for one (revision, downstream) evaluation unit.
type RevisionPairResult struct {
	RevisionID      string                         `json:"revision_id"`
	UpstreamRepo    string                         `json:"upstream_repo"`
	DownstreamRepo  string                         `json:"downstream_repo"`
	TransformKind   RevisionTransformKind          `json:"transform_kind"`
	Operator        string                         `json:"operator"`
	TargetSymbol    string                         `json:"target_symbol"`
	Description     string                         `json:"description"`
	Oracle          OracleOutcome                  `json:"oracle"`
	DownstreamGreen bool                           `json:"downstream_own_tests_green"`
	MeasuredBucket  string                         `json:"measured_bucket"` // preserved_unaffected | affected_test_failed | affected_test_green | indeterminate | mutation_unreachable_unaffected
	Modes           map[string]RevisionModeOutcome `json:"modes"`
}

// RevisionModeSummary aggregates Experiment A metrics for one invalidation mode.
type RevisionModeSummary struct {
	Mode                         string  `json:"mode"`
	TotalPairs                   int     `json:"total_pairs"`
	TotalReverifyGateRuns        int     `json:"total_reverify_gate_runs"`
	TotalEarlyCutoffs            int     `json:"total_early_cutoffs"`
	TotalNeedsAttention          int     `json:"total_needs_attention"`
	TotalEvidenceCovered         int     `json:"total_evidence_covered"`
	TotalEvidenceMissing         int     `json:"total_evidence_missing"`
	SumMedianGateSeconds         float64 `json:"sum_median_gate_seconds"`
	MedianSingleGateSeconds      float64 `json:"median_single_gate_seconds"`
	MedianImpactAnalysisSeconds  float64 `json:"median_impact_analysis_seconds"`
	MaxImpactAnalysisSeconds     float64 `json:"max_impact_analysis_seconds"`
	MedianEvidenceCheckSeconds   float64 `json:"median_evidence_check_seconds"`

	// Separate denominators per methodological protocol:
	// 1. Miss rate over OracleAffected == true samples.
	OracleAffectedPairs          int     `json:"oracle_affected_pairs"`
	ProtocolMisses               int     `json:"protocol_misses"`
	ProtocolMissRate             float64 `json:"protocol_miss_rate"`
	WeakEvidenceAccepts          int     `json:"weak_evidence_accepts"`
	// Key H2 slice: OracleAffected && downstream tests green.
	AffectedGreenPairs             int     `json:"affected_green_pairs"`
	AffectedGreenSilentAccepts     int     `json:"affected_green_silent_accepts"`
	AffectedGreenNeedsAttention    int     `json:"affected_green_needs_attention"`
	AffectedGreenEvidenceCovered   int     `json:"affected_green_evidence_covered"`
	AffectedGreenBlockedByUpstream int     `json:"affected_green_blocked_by_upstream"`
	// 2. False-positive rate over TransformSemanticPreserving samples.
	SemanticPreservingPairs      int     `json:"semantic_preserving_pairs"`
	FalsePositives               int     `json:"false_positives"`
	FalsePositiveRate            float64 `json:"false_positive_rate"`
	// Breakdown of FPs on comment/whitespace vs refactoring transforms.
	CommentFormatPairs           int     `json:"comment_format_pairs"`
	CommentFormatFPs             int     `json:"comment_format_fps"`
	RefactorPairs                int     `json:"refactor_pairs"`
	RefactorFPs                  int     `json:"refactor_fps"`
	// 3. Indeterminate rate over mutation samples where analyzer says reachable
	//    but oracle observed no behavioral diff.
	MutationPairs                int     `json:"mutation_pairs"`
	IndeterminatePairs           int     `json:"indeterminate_pairs"`
	IndeterminateRate            float64 `json:"indeterminate_rate"`
}

// RevisionBenchmarkReport holds all raw pair results and mode aggregates for Experiment A.
type RevisionBenchmarkReport struct {
	GeneratedAt   time.Time                      `json:"generated_at"`
	BackendKind   string                         `json:"backend_kind"`
	BackendImage  string                         `json:"backend_image,omitempty"`
	TimingRepeats int                            `json:"timing_repeats"`
	RevisionCount int                            `json:"revision_count"`
	PairCount     int                            `json:"pair_count"`
	Pairs         []RevisionPairResult           `json:"pairs"`
	Summary       map[string]RevisionModeSummary `json:"summary"`
	BucketCounts  map[string]int                 `json:"bucket_counts"`
}

var errStopBeforeRepair = errors.New("revision benchmark stops at reverify gate failure without entering repair")

// RunRevisionBenchmark executes Experiment A deterministically across all
// generated upstream revisions and invalidation modes.
func RunRevisionBenchmark(ctx context.Context, cfg RevisionBenchConfig) (RevisionBenchmarkReport, error) {
	if cfg.Backend == nil {
		return RevisionBenchmarkReport{}, errors.New("execution backend is required")
	}
	modes := cfg.Modes
	if len(modes) == 0 {
		modes = []string{runtime.InvalidationConservative, runtime.InvalidationGraded}
	}
	cases := cfg.Cases
	if len(cases) == 0 {
		var err error
		cases, err = GenerateRevisionCorpus()
		if err != nil {
			return RevisionBenchmarkReport{}, err
		}
	}
	timingRepeats := cfg.TimingRepeats
	if timingRepeats <= 0 {
		timingRepeats = 3
	}
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 2
	}

	tmpRoot, err := os.MkdirTemp("", "harness-eval-revisions-*")
	if err != nil {
		return RevisionBenchmarkReport{}, err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	baseWS, err := multirepo.MaterializeBaseline(filepath.Join(tmpRoot, "baseline"))
	if err != nil {
		return RevisionBenchmarkReport{}, fmt.Errorf("materialize baseline: %w", err)
	}
	seedDir := filepath.Join(tmpRoot, "gocache-seed")
	if cfg.Progress != nil {
		cfg.Progress("Pre-warming GoCacheSeedDir for revision benchmark...")
	}
	if err := gate.WarmBaselineGoCache(ctx, cfg.Backend, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    baseWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL:     baseWS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK:     baseWS.Repos[multirepo.RepoSDK],
			multirepo.RepoBilling: baseWS.Repos[multirepo.RepoBilling],
		},
	}, seedDir, ""); err != nil {
		return RevisionBenchmarkReport{}, fmt.Errorf("warm gocache seed: %w", err)
	}

	// Capture baseline passing test sets once for direct own-test checks when a
	// downstream is blocked behind an upstream failure/needs_attention.
	basePassedByRepo := make(map[string][]gate.TestKey, len(multirepo.AllRepos))
	for _, id := range []string{multirepo.RepoSDK, multirepo.RepoBilling, multirepo.RepoOrder} {
		keys, err := gate.CaptureBaselinePassedTests(ctx, cfg.Backend, gate.OverlaySpec{
			TargetRepoID: id,
			TargetDir:    baseWS.Repos[id],
			UpstreamDirs: otherRepos(baseWS.Repos, id),
		}, gate.OverlayOptions{AcceptanceMode: true, GoCacheSeedDir: seedDir})
		if err != nil {
			return RevisionBenchmarkReport{}, fmt.Errorf("capture baseline tests %s: %w", id, err)
		}
		basePassedByRepo[id] = keys
	}

	topo, err := multirepo.LoadTopology()
	if err != nil {
		return RevisionBenchmarkReport{}, err
	}

	oracle := NewDifferentialOracle(cfg.Backend, seedDir, topo, baseWS.Repos)
	if cfg.Progress != nil {
		cfg.Progress("Warming differential oracle on baseline...")
	}
	if err := oracle.WarmBaseline(ctx); err != nil {
		return RevisionBenchmarkReport{}, err
	}

	// Pre-build one verified initial state per (upstreamTarget, mode) template
	// by copying the verified state directory before each revision! That avoids
	// repeating identical baseline capture & initial verification 71*3 times
	// while keeping every revision run 100% isolated.
	type templateKey struct {
		upstream string
		mode     string
	}
	templates := make(map[templateKey]string)
	for _, up := range []string{multirepo.RepoIDL, multirepo.RepoSDK} {
		exts := []string{multirepo.RepoIDL}
		if up == multirepo.RepoSDK {
			exts = []string{multirepo.RepoIDL, multirepo.RepoSDK}
		}
		for _, mode := range modes {
			tplDir := filepath.Join(tmpRoot, "tpl-"+up+"-"+mode)
			if cfg.Progress != nil {
				cfg.Progress(fmt.Sprintf("Preparing verified base state template upstream=%s mode=%s...", up, mode))
			}
			if err := buildVerifiedBaseState(ctx, cfg.Backend, seedDir, baseWS.Repos, exts, mode, concurrency, tplDir); err != nil {
				return RevisionBenchmarkReport{}, fmt.Errorf("build template %s/%s: %w", up, mode, err)
			}
			templates[templateKey{upstream: up, mode: mode}] = tplDir
		}
	}

	rep := RevisionBenchmarkReport{
		GeneratedAt:   time.Now().UTC(),
		BackendKind:   cfg.Backend.Info().Kind,
		BackendImage:  cfg.Backend.Info().Image,
		TimingRepeats: timingRepeats,
		RevisionCount: len(cases),
		Summary:       make(map[string]RevisionModeSummary, len(modes)),
		BucketCounts:  make(map[string]int),
	}

	// Track per-revision impact analysis times across modes for accurate per-revision median reporting.
	impactDursByMode := make(map[string][]float64)
	singleGateDursByMode := make(map[string][]float64)
	evidenceDursByMode := make(map[string][]float64)

	for idx, rc := range cases {
		if cfg.Progress != nil {
			cfg.Progress(fmt.Sprintf("[%d/%d] %s (%s/%s on %s)", idx+1, len(cases), rc.ID, rc.TransformKind, rc.Operator, rc.TargetSymbol))
		}
		// Materialize revised upstream snapshot once for this revision.
		revUpstreamDir := filepath.Join(tmpRoot, "rev-"+rc.ID, rc.UpstreamRepo)
		if err := copyEvalTree(baseWS.Repos[rc.UpstreamRepo], revUpstreamDir); err != nil {
			return RevisionBenchmarkReport{}, err
		}
		if err := rc.Apply(revUpstreamDir); err != nil {
			return RevisionBenchmarkReport{}, fmt.Errorf("apply %s: %w", rc.ID, err)
		}

		// 1. Run differential oracle (strictly independent of reachability & downstream tests).
		revRepos := make(map[string]string, len(baseWS.Repos))
		for k, v := range baseWS.Repos {
			revRepos[k] = v
		}
		revRepos[rc.UpstreamRepo] = revUpstreamDir
		oracleMap, err := oracle.Evaluate(ctx, rc.Downstreams, revRepos)
		if err != nil {
			return RevisionBenchmarkReport{}, fmt.Errorf("oracle %s: %w", rc.ID, err)
		}

		// 2. Run each invalidation mode timingRepeats times and take median timings.
		perDownstreamModes := make(map[string]map[string]RevisionModeOutcome, len(rc.Downstreams))
		for _, d := range rc.Downstreams {
			perDownstreamModes[d] = make(map[string]RevisionModeOutcome, len(modes))
		}

		for _, mode := range modes {
			tplDir := templates[templateKey{upstream: rc.UpstreamRepo, mode: mode}]
			var impactSamples []float64
			var evidenceSamples []float64
			gateSamplesByDown := make(map[string][]float64, len(rc.Downstreams))
			var lastRun map[string]RevisionModeOutcome

			for r := 1; r <= timingRepeats; r++ {
				runDir := filepath.Join(tmpRoot, fmt.Sprintf("run-%s-%s-r%d", rc.ID, mode, r))
				outcomes, impactSec, evidenceSec, gateDurs, err := executeOneRevisionMode(
					ctx, cfg.Backend, seedDir, baseWS.Repos, rc, mode, concurrency, tplDir, runDir, revUpstreamDir,
				)
				_ = os.RemoveAll(runDir)
				if err != nil {
					return RevisionBenchmarkReport{}, fmt.Errorf("run %s mode=%s rep=%d: %w", rc.ID, mode, r, err)
				}
				impactSamples = append(impactSamples, impactSec)
				if evidenceSec > 0 {
					evidenceSamples = append(evidenceSamples, evidenceSec)
				}
				for d, gd := range gateDurs {
					gateSamplesByDown[d] = append(gateSamplesByDown[d], gd)
				}
				lastRun = outcomes
			}

			medImpact := MedianFloat64(impactSamples)
			impactDursByMode[mode] = append(impactDursByMode[mode], medImpact)
			medEvidence := MedianFloat64(evidenceSamples)
			if len(evidenceSamples) > 0 {
				evidenceDursByMode[mode] = append(evidenceDursByMode[mode], medEvidence)
			}

			for _, d := range rc.Downstreams {
				mo := lastRun[d]
				mo.MedianImpactSeconds = medImpact
				mo.MedianEvidenceSeconds = medEvidence
				if len(gateSamplesByDown[d]) > 0 {
					mo.MedianGateSeconds = MedianFloat64(gateSamplesByDown[d])
					if mo.ReverifyGateRuns > 0 {
						singleGateDursByMode[mode] = append(singleGateDursByMode[mode], mo.MedianGateSeconds/float64(mo.ReverifyGateRuns))
					}
				}
				// Evaluate miss / false-positive flags against separate denominators.
				oc := oracleMap[d]
				if rc.TransformKind == TransformSemanticPreserving {
					if mo.NeedsAttention || mo.ReverifyGateFailed || mo.FinalStatus == workflow.StatusFailed {
						mo.FalsePositive = true
					}
				}
				if oc.Affected {
					acceptedVerified := mo.FinalStatus == workflow.StatusVerified && !mo.ReverifyGateFailed && !mo.NeedsAttention
					if acceptedVerified {
						if mo.EvidenceCovered {
							mo.WeakEvidenceAccept = true
						} else {
							mo.ProtocolMiss = true
						}
					}
				}
				perDownstreamModes[d][mode] = mo
			}
		}

		// 3. Assemble pair results and derive measured bucket.
		for _, d := range rc.Downstreams {
			oc := oracleMap[d]
			cons := perDownstreamModes[d][runtime.InvalidationConservative]
			grad := perDownstreamModes[d][runtime.InvalidationGraded]

			// Measure whether downstream's own tests pass against the revised
			// upstream (using conservative/graded gate result when available, or
			// a direct gate check if both modes blocked this downstream behind
			// an intermediate upstream).
			ownGreen := true
			switch {
			case cons.ReverifyGateFailed || grad.ReverifyGateFailed:
				ownGreen = false
			case cons.ReverifyGatePassed || grad.ReverifyGatePassed:
				ownGreen = true
			case oc.Affected:
				if oc.CompileError {
					ownGreen = false
				} else {
					directRep, directErr := gate.RunPipeline(ctx, gate.Input{
						Backend:        cfg.Backend,
						TargetRepoID:   d,
						BaselineDir:    baseWS.Repos[d],
						CandidateDir:   baseWS.Repos[d],
						UpstreamDirs:   otherRepos(revRepos, d),
						BaselinePassed: basePassedByRepo[d],
						GoCacheSeedDir: seedDir,
					}, nil)
					ownGreen = directErr == nil && directRep.Passed
				}
			}

			bucket := classifyMeasuredBucket(rc.TransformKind, oc, ownGreen, grad)
			rep.BucketCounts[bucket]++
			rep.Pairs = append(rep.Pairs, RevisionPairResult{
				RevisionID:      rc.ID,
				UpstreamRepo:    rc.UpstreamRepo,
				DownstreamRepo:  d,
				TransformKind:   rc.TransformKind,
				Operator:        rc.Operator,
				TargetSymbol:    rc.TargetSymbol,
				Description:     rc.Description,
				Oracle:          oc,
				DownstreamGreen: ownGreen,
				MeasuredBucket:  bucket,
				Modes:           perDownstreamModes[d],
			})
		}
	}

	rep.PairCount = len(rep.Pairs)
	for _, mode := range modes {
		rep.Summary[mode] = summarizeRevisionMode(mode, rep.Pairs, impactDursByMode[mode], singleGateDursByMode[mode], evidenceDursByMode[mode])
	}
	return rep, nil
}

func classifyMeasuredBucket(kind RevisionTransformKind, oc OracleOutcome, ownGreen bool, grad RevisionModeOutcome) string {
	if kind == TransformSemanticPreserving {
		return "preserved_unaffected"
	}
	if oc.Affected {
		if !ownGreen {
			return "affected_test_failed"
		}
		return "affected_test_green"
	}
	if grad.Grade != "" && grad.Grade != workflow.GradeNone {
		return "indeterminate"
	}
	return "mutation_unreachable_unaffected"
}

func buildVerifiedBaseState(ctx context.Context, backend execution.Executor, seedDir string, baseRepos map[string]string, externalRepos []string, mode string, concurrency int, stateDir string) error {
	spec := buildRevisionChangeSetSpec("rev-base-"+mode, stateDir, baseRepos, externalRepos, mode, concurrency)
	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:        backend,
		GoCacheSeedDir: seedDir,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return NewScriptedModel("baseline passes"), nil
		},
	})
	if err != nil {
		return err
	}
	defer func() { _ = coord.Close() }()
	st, err := coord.Run(ctx)
	if err != nil {
		return err
	}
	if !workflow.AllReadyForRelease(st) {
		return fmt.Errorf("initial baseline did not verify: %+v", st.Status)
	}
	return nil
}

func buildRevisionChangeSetSpec(id, stateDir string, baseRepos map[string]string, externalRepos []string, mode string, concurrency int) runtime.ChangeSetSpec {
	var repos []runtime.RepoSource
	for _, repoID := range multirepo.AllRepos {
		kind := workflow.KindAgentManaged
		if slices.Contains(externalRepos, repoID) {
			kind = workflow.KindExternal
		}
		repos = append(repos, runtime.RepoSource{
			ID:   repoID,
			Kind: kind,
			Dir:  baseRepos[repoID],
		})
	}
	return runtime.ChangeSetSpec{
		ID:                    id,
		StateDir:              stateDir,
		ReleaseVersion:        "v0.2.0",
		Concurrency:           concurrency,
		MaxRoundsPerNode:      1,
		MaxModelCallsPerRound: 1,
		MaxToolCallsPerRound:  1,
		Invalidation:          mode,
		Repos:                 repos,
	}
}

func executeOneRevisionMode(
	ctx context.Context,
	backend execution.Executor,
	seedDir string,
	baseRepos map[string]string,
	rc RevisionCase,
	mode string,
	concurrency int,
	templateDir string,
	runDir string,
	revUpstreamDir string,
) (map[string]RevisionModeOutcome, float64, float64, map[string]float64, error) {
	if err := copyEvalTree(templateDir, runDir); err != nil {
		return nil, 0, 0, nil, err
	}
	// Remove any stale flock file copied from template.
	_ = os.Remove(filepath.Join(runDir, "events.journal.lock"))

	spec := buildRevisionChangeSetSpec("rev-base-"+mode, runDir, baseRepos, rc.ExternalRepos, mode, concurrency)

	// Record event count before ingestion so we only count post-revision events.
	preEvents, err := workflow.ReadJournalSnapshot(runDir)
	if err != nil {
		return nil, 0, 0, nil, err
	}
	preSeq := uint64(0)
	if len(preEvents) > 0 {
		preSeq = preEvents[len(preEvents)-1].Seq
	}

	var repairBlocked atomic.Bool
	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend:        backend,
		GoCacheSeedDir: seedDir,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			repairBlocked.Store(true)
			return nil, errStopBeforeRepair
		},
	})
	if err != nil {
		return nil, 0, 0, nil, err
	}
	defer func() { _ = coord.Close() }()

	if err := coord.IngestUpstreamRevision(ctx, rc.UpstreamRepo, revUpstreamDir, ""); err != nil {
		return nil, 0, 0, nil, err
	}

	// Capture the graded/conservative impact assigned at ingestion time BEFORE
	// Run() clears PendingImpact upon verification.
	afterIngest := coord.State()
	ingestedImpacts := make(map[string]*workflow.ImpactSummary, len(rc.Downstreams))
	for _, d := range rc.Downstreams {
		if n := afterIngest.Nodes[d]; n != nil && n.PendingImpact != nil {
			cp := *n.PendingImpact
			cp.Paths = slices.Clone(n.PendingImpact.Paths)
			ingestedImpacts[d] = &cp
		}
	}

	// Run to quiescence (reverify-only paths execute with 0 model calls; any
	// node whose reverify gate fails transitions to stale and immediately stops
	// when repair starts, avoiding spurious extra gate runs).
	finalSt, runErr := coord.Run(ctx)
	if runErr != nil && !errors.Is(runErr, errStopBeforeRepair) {
		return nil, 0, 0, nil, runErr
	}
	_ = repairBlocked.Load()

	postEvents, err := workflow.ReadJournalSnapshot(runDir)
	if err != nil {
		return nil, 0, 0, nil, err
	}

	gateRuns := make(map[string]int, len(rc.Downstreams))
	gatePassed := make(map[string]bool, len(rc.Downstreams))
	gateFailed := make(map[string]bool, len(rc.Downstreams))
	gateDurSec := make(map[string]float64, len(rc.Downstreams))
	evCovered := make(map[string]bool, len(rc.Downstreams))
	evMissing := make(map[string]bool, len(rc.Downstreams))

	for _, ev := range postEvents {
		if ev.Seq <= preSeq {
			continue
		}
		switch ev.Type {
		case workflow.EventNodeGateReported:
			var p workflow.NodeGateReportedPayload
			if ev.DecodePayload(&p) == nil && p.Round == 0 {
				gateRuns[p.RepoID]++
				gateDurSec[p.RepoID] += float64(p.DurationMs) / 1000.0
				if p.Passed {
					gatePassed[p.RepoID] = true
				} else {
					gateFailed[p.RepoID] = true
				}
			}
		case workflow.EventNodeReverifyFailed:
			var p workflow.NodeReverifyFailedPayload
			if ev.DecodePayload(&p) == nil {
				gateFailed[p.RepoID] = true
			}
		case workflow.EventNodeVerified:
			var p workflow.NodeVerifiedPayload
			if ev.DecodePayload(&p) == nil && p.EvidenceCovered {
				evCovered[p.RepoID] = true
			}
		case workflow.EventNodeNeedsAttention:
			var p workflow.NodeNeedsAttentionPayload
			if ev.DecodePayload(&p) == nil && p.EvidenceMissing {
				evMissing[p.RepoID] = true
			}
		}
	}

	outcomes := make(map[string]RevisionModeOutcome, len(rc.Downstreams))
	for _, d := range rc.Downstreams {
		n := finalSt.Nodes[d]
		mo := RevisionModeOutcome{
			Mode:               mode,
			FinalStatus:        n.Status,
			ReverifyGateRuns:   gateRuns[d],
			ReverifyGatePassed: gatePassed[d],
			ReverifyGateFailed: gateFailed[d],
			BlockedByUpstream:  n.Status == workflow.StatusReverifyRequired && !n.CutoffPending && gateRuns[d] == 0,
			NeedsAttention:     n.Status == workflow.StatusNeedsAttention,
			AttentionReason:    n.AttentionReason,
			EvidenceCovered:    evCovered[d],
			EvidenceMissing:    evMissing[d],
			CutoffPending:      n.CutoffPending,
		}
		if len(n.Cutoffs) > 0 {
			mo.EarlyCutoff = true
			mo.Grade = workflow.GradeNone
		}
		if imp := ingestedImpacts[d]; imp != nil {
			if imp.Grade != "" {
				mo.Grade = imp.Grade
			}
			mo.Paths = imp.Paths
		} else if n.CutoffPending {
			mo.Grade = workflow.GradeNone
		}
		// If gate failed during reverify and node stopped on dummy repair attempt,
		// normalize status to StatusStale ("detected by gate").
		if mo.ReverifyGateFailed && mo.FinalStatus == workflow.StatusFailed {
			mo.FinalStatus = workflow.StatusStale
		}
		outcomes[d] = mo
	}

	timing := coord.TimingStats()
	return outcomes, timing.ImpactAnalysisDuration.Seconds(), timing.EvidenceCheckDuration.Seconds(), gateDurSec, nil
}

func summarizeRevisionMode(mode string, pairs []RevisionPairResult, impactDurs, singleGateDurs, evidenceDurs []float64) RevisionModeSummary {
	s := RevisionModeSummary{
		Mode:                        mode,
		MedianImpactAnalysisSeconds: MedianFloat64(impactDurs),
		MedianSingleGateSeconds:     MedianFloat64(singleGateDurs),
		MedianEvidenceCheckSeconds:  MedianFloat64(evidenceDurs),
	}
	for _, d := range impactDurs {
		if d > s.MaxImpactAnalysisSeconds {
			s.MaxImpactAnalysisSeconds = d
		}
	}
	for _, pr := range pairs {
		mo, ok := pr.Modes[mode]
		if !ok {
			continue
		}
		s.TotalPairs++
		s.TotalReverifyGateRuns += mo.ReverifyGateRuns
		s.SumMedianGateSeconds += mo.MedianGateSeconds
		if mo.EarlyCutoff || mo.CutoffPending {
			s.TotalEarlyCutoffs++
		}
		if mo.NeedsAttention {
			s.TotalNeedsAttention++
		}
		if mo.EvidenceCovered {
			s.TotalEvidenceCovered++
		}
		if mo.EvidenceMissing {
			s.TotalEvidenceMissing++
		}
		if pr.TransformKind == TransformSemanticPreserving {
			s.SemanticPreservingPairs++
			if mo.FalsePositive {
				s.FalsePositives++
			}
			if pr.Operator == "comment_doc" || pr.Operator == "comment_inline" || pr.Operator == "format_whitespace" {
				s.CommentFormatPairs++
				if mo.FalsePositive {
					s.CommentFormatFPs++
				}
			} else {
				s.RefactorPairs++
				if mo.FalsePositive {
					s.RefactorFPs++
				}
			}
		} else {
			s.MutationPairs++
			if pr.MeasuredBucket == "indeterminate" {
				s.IndeterminatePairs++
			}
		}
		if pr.Oracle.Affected {
			s.OracleAffectedPairs++
			if mo.ProtocolMiss {
				s.ProtocolMisses++
			}
			if mo.WeakEvidenceAccept {
				s.WeakEvidenceAccepts++
			}
			if pr.MeasuredBucket == "affected_test_green" {
				s.AffectedGreenPairs++
				if mo.ProtocolMiss {
					s.AffectedGreenSilentAccepts++
				}
				if mo.NeedsAttention {
					s.AffectedGreenNeedsAttention++
				}
				if mo.EvidenceCovered {
					s.AffectedGreenEvidenceCovered++
				}
				if mo.BlockedByUpstream {
					s.AffectedGreenBlockedByUpstream++
				}
			}
		}
	}
	if s.OracleAffectedPairs > 0 {
		s.ProtocolMissRate = float64(s.ProtocolMisses) / float64(s.OracleAffectedPairs)
	}
	if s.SemanticPreservingPairs > 0 {
		s.FalsePositiveRate = float64(s.FalsePositives) / float64(s.SemanticPreservingPairs)
	}
	if s.MutationPairs > 0 {
		s.IndeterminateRate = float64(s.IndeterminatePairs) / float64(s.MutationPairs)
	}
	return s
}

// FormatRevisionMarkdown renders Experiment A's summary, confusion matrix, and per-operator breakdown.
func FormatRevisionMarkdown(rep RevisionBenchmarkReport) string {
	var b strings.Builder
	b.WriteString("# Experiment A: Upstream Revision Invalidation Benchmark (Conservative vs Graded)\n\n")
	fmt.Fprintf(&b, "- Generated: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Backend: `%s`\n", rep.BackendKind)
	fmt.Fprintf(&b, "- Corpus: `%d` auto-generated AST revisions, `%d` (revision, downstream) pairs, `%d` timing repeats (median)\n",
		rep.RevisionCount, rep.PairCount, rep.TimingRepeats)
	b.WriteString("- Ground truth protocol: **Constructive + Differential Oracle** (semantic-preserving transforms guaranteed unaffected by construction; mutation affectedness measured strictly by fixed-seed exported API + black-box HTTP contract oracle).\n\n")

	b.WriteString("## Mode Comparison Summary\n\n")
	b.WriteString("| Mode | Gate Runs | Early Cutoffs | Sum Median Gate Time | Median Single Gate | Median Impact Analysis | Needs Attention | Misses / Oracle-Affected | Weak-Evidence Accepts | FPs / Semantic-Preserving (Comment+Fmt / Refactor) | Indeterminate / Mutations |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|\n")
	modes := make([]string, 0, len(rep.Summary))
	for k := range rep.Summary {
		modes = append(modes, k)
	}
	slices.Sort(modes)
	for _, m := range modes {
		s := rep.Summary[m]
		fmt.Fprintf(&b, "| `%s` | %d | %d | %.2fs | %.3fs | %.3fs (max %.3fs) | %d | **%d/%d (%.1f%%)** | %d | **%d/%d (%.1f%%)** (%d/%d, %d/%d) | %d/%d (%.1f%%) |\n",
			s.Mode, s.TotalReverifyGateRuns, s.TotalEarlyCutoffs, s.SumMedianGateSeconds,
			s.MedianSingleGateSeconds, s.MedianImpactAnalysisSeconds, s.MaxImpactAnalysisSeconds,
			s.TotalNeedsAttention,
			s.ProtocolMisses, s.OracleAffectedPairs, s.ProtocolMissRate*100,
			s.WeakEvidenceAccepts,
			s.FalsePositives, s.SemanticPreservingPairs, s.FalsePositiveRate*100,
			s.CommentFormatFPs, s.CommentFormatPairs, s.RefactorFPs, s.RefactorPairs,
			s.IndeterminatePairs, s.MutationPairs, s.IndeterminateRate*100)
	}

	b.WriteString("\n## Measured Empirical Buckets\n\n")
	b.WriteString("| Bucket | Pairs |\n|---|---:|\n")
	for _, bucket := range []string{"preserved_unaffected", "affected_test_failed", "affected_test_green", "indeterminate", "mutation_unreachable_unaffected"} {
		fmt.Fprintf(&b, "| `%s` | %d |\n", bucket, rep.BucketCounts[bucket])
	}

	b.WriteString("\n## Key H2 Slice: Oracle-Affected Yet Downstream Tests Green\n\n")
	b.WriteString("| Mode | Affected-Green Pairs | Silent Accepts (Missed) | Caught via Needs Attention | Halted Behind Upstream | Accepted via Coverage Evidence |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|\n")
	for _, m := range modes {
		s := rep.Summary[m]
		fmt.Fprintf(&b, "| `%s` | %d | **%d** | **%d** | %d | %d |\n",
			s.Mode, s.AffectedGreenPairs, s.AffectedGreenSilentAccepts, s.AffectedGreenNeedsAttention, s.AffectedGreenBlockedByUpstream, s.AffectedGreenEvidenceCovered)
	}

	b.WriteString("\n## Per-Operator Breakdown\n\n")
	type opKey struct {
		kind RevisionTransformKind
		op   string
	}
	var opOrder []opKey
	opSeen := map[opKey]bool{}
	for _, pr := range rep.Pairs {
		k := opKey{kind: pr.TransformKind, op: pr.Operator}
		if !opSeen[k] {
			opSeen[k] = true
			opOrder = append(opOrder, k)
		}
	}
	b.WriteString("| Kind | Operator | Pairs | Oracle Affected | Affected+Green | Cons Gate Runs | Graded Gate Runs | Graded Cutoffs | Cons Miss | Graded Miss | Graded WeakEv | Graded FP |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, k := range opOrder {
		var n, aff, affGreen, cGates, gGates, gCut, cMiss, gMiss, gWeak, gFP int
		for _, pr := range rep.Pairs {
			if pr.TransformKind != k.kind || pr.Operator != k.op {
				continue
			}
			n++
			if pr.Oracle.Affected {
				aff++
			}
			if pr.MeasuredBucket == "affected_test_green" {
				affGreen++
			}
			if c, ok := pr.Modes[runtime.InvalidationConservative]; ok {
				cGates += c.ReverifyGateRuns
				if c.ProtocolMiss {
					cMiss++
				}
			}
			if g, ok := pr.Modes[runtime.InvalidationGraded]; ok {
				gGates += g.ReverifyGateRuns
				if g.EarlyCutoff || g.CutoffPending {
					gCut++
				}
				if g.ProtocolMiss {
					gMiss++
				}
				if g.WeakEvidenceAccept {
					gWeak++
				}
				if g.FalsePositive {
					gFP++
				}
			}
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d |\n",
			k.kind, k.op, n, aff, affGreen, cGates, gGates, gCut, cMiss, gMiss, gWeak, gFP)
	}

	return b.String()
}

// WriteRevisionReport persists both JSON and Markdown artifacts for Experiment A.
func WriteRevisionReport(outDir string, rep RevisionBenchmarkReport) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", err
	}
	jsonPath = filepath.Join(outDir, "revisions_report.json")
	mdPath = filepath.Join(outDir, "revisions_report.md")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mdPath, []byte(FormatRevisionMarkdown(rep)), 0o644); err != nil {
		return "", "", err
	}
	return jsonPath, mdPath, nil
}
