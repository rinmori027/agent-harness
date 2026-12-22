package gate

import (
	"context"
	"fmt"
	"slices"

	"github.com/secacy/agent-harness/internal/graph"
)

// GeneratorCoverageSummary reports which changed candidate functions were
// actually executed during verification (reusing CoverageEvidence + graph.BehaviorGraph).
// Used both for generator coverage auditing (Section 3.3) and as a residual-risk
// signal in Step 7 (Section 3.4).
type GeneratorCoverageSummary struct {
	ChangedFunctions []string        `json:"changed_functions,omitempty"`
	Covered          map[string]bool `json:"covered,omitempty"`
	CoveredCount     int             `json:"covered_count"`
	TotalChanged     int             `json:"total_changed"`
	CoverageRatio    float64         `json:"coverage_ratio"`
	Uncovered        []string        `json:"uncovered,omitempty"`
	EvidenceRef      string          `json:"evidence_ref,omitempty"`
}

// MeasureChangedFunctionCoverage computes the changed executable functions
// between BaselineDir and CandidateDir via graph.BehaviorGraph and executes
// CoverageEvidence to measure which changed functions were hit.
func MeasureChangedFunctionCoverage(ctx context.Context, in Input) (GeneratorCoverageSummary, error) {
	baseTarget := graph.RepoSpec{ID: in.TargetRepoID, Dir: in.BaselineDir}
	baseWS := []graph.RepoSpec{baseTarget}
	for id, dir := range in.BaselineUpstreamDirs {
		baseWS = append(baseWS, graph.RepoSpec{ID: id, Dir: dir})
	}
	if len(in.BaselineUpstreamDirs) == 0 {
		for id, dir := range in.UpstreamDirs {
			baseWS = append(baseWS, graph.RepoSpec{ID: id, Dir: dir})
		}
	}
	baseGraph, err := graph.BuildBehaviorGraph(ctx, baseTarget, baseWS, true)
	if err != nil {
		return GeneratorCoverageSummary{}, fmt.Errorf("baseline behavior graph: %w", err)
	}

	candTarget := graph.RepoSpec{ID: in.TargetRepoID, Dir: in.CandidateDir}
	candWS := []graph.RepoSpec{candTarget}
	for id, dir := range in.UpstreamDirs {
		candWS = append(candWS, graph.RepoSpec{ID: id, Dir: dir})
	}
	candGraph, err := graph.BuildBehaviorGraph(ctx, candTarget, candWS, true)
	if err != nil {
		return GeneratorCoverageSummary{}, fmt.Errorf("candidate behavior graph: %w", err)
	}

	pkgSet := map[string]bool{}
	var targets []EvidenceTarget
	var changedKeys []string
	for key, sym := range candGraph.Symbols {
		if !sym.IsFunc() || sym.File == "" {
			continue
		}
		if prev, ok := baseGraph.Symbols[key]; ok && prev.Hash == sym.Hash {
			continue
		}
		pkgSet[sym.Pkg] = true
		changedKeys = append(changedKeys, key)
		targets = append(targets, EvidenceTarget{
			Key:       key,
			File:      sym.File,
			StartLine: sym.StartLine,
			EndLine:   sym.EndLine,
		})
	}
	slices.Sort(changedKeys)

	summary := GeneratorCoverageSummary{
		ChangedFunctions: changedKeys,
		TotalChanged:     len(changedKeys),
		Covered:          make(map[string]bool, len(changedKeys)),
	}
	if len(targets) == 0 {
		summary.CoverageRatio = 1.0
		return summary, nil
	}

	coverPkgs := make([]string, 0, len(pkgSet))
	for p := range pkgSet {
		coverPkgs = append(coverPkgs, p)
	}
	slices.Sort(coverPkgs)

	ev, err := CoverageEvidence(ctx, in, coverPkgs, targets)
	if err != nil {
		return GeneratorCoverageSummary{}, err
	}
	summary.Covered = ev.Covered
	summary.EvidenceRef = ev.EvidenceRef
	for _, k := range changedKeys {
		if ev.Covered[k] {
			summary.CoveredCount++
		} else {
			summary.Uncovered = append(summary.Uncovered, k)
		}
	}
	summary.CoverageRatio = float64(summary.CoveredCount) / float64(summary.TotalChanged)
	return summary, nil
}
