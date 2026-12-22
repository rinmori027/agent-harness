package runtime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/workflow"
)

// computeDownstreamImpacts runs static API/constant diffing and reference
// intersection for downstream dependents of upstreamID.
//
// Key correctness properties:
//  1. Uses each repo's ACTUAL active CAS artifact (not stale BaselineDir) when
//     building prevSpecs and newSpecs so multi-hop cascading upgrades type-check
//     accurately.
//  2. Fail-closed: if API extraction or reference analysis fails for any reason,
//     marks affected downstreams with HasSemanticRisk=true so green re-verifies
//     route to StatusNeedsAttention instead of silently passing.
func (c *Coordinator) computeDownstreamImpacts(ctx context.Context, upstreamID, newArtID, newDir string) map[string]*workflow.ImpactSummary {
	start := time.Now()
	defer func() { c.recordImpactAnalysisDuration(time.Since(start)) }()
	dn, ok := c.dag.Nodes[upstreamID]
	if !ok || len(dn.Dependents) == 0 {
		return nil
	}

	cur := c.State()
	// Collect all transitive AgentManaged downstreams that could be affected.
	affectedDownstreams := c.transitiveAgentDownstreams(upstreamID)
	if len(affectedDownstreams) == 0 {
		return nil
	}

	failClosed := func(reason string) map[string]*workflow.ImpactSummary {
		out := make(map[string]*workflow.ImpactSummary, len(affectedDownstreams))
		for _, depID := range affectedDownstreams {
			out[depID] = &workflow.ImpactSummary{
				UpstreamRepoID:     upstreamID,
				UpstreamArtifactID: newArtID,
				HasSemanticRisk:    true,
				Summary:            fmt.Sprintf("static impact analysis unavailable (fail-closed -> needs_attention): %s", reason),
			}
		}
		return out
	}

	tmpRoot, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "impact-*")
	if err != nil {
		return failClosed(err.Error())
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	// Materialize every node's ACTUAL active artifact (falling back to baseline
	// only when a node has no active artifact yet).
	activeDirs := make(map[string]string, len(c.dag.TopoOrder))
	for _, id := range c.dag.TopoOrder {
		n := cur.Nodes[id]
		if n != nil && n.ActiveArtifactID != "" {
			dst := filepath.Join(tmpRoot, "active", id)
			if err := c.cas.RestoreToNewDir(ctx, n.ActiveArtifactID, dst); err == nil {
				activeDirs[id] = dst
				continue
			}
		}
		activeDirs[id] = c.repos[id].BaselineDir
	}

	prevDir := activeDirs[upstreamID]
	prevSpecs := make([]graph.RepoSpec, 0, len(c.dag.TopoOrder))
	newSpecs := make([]graph.RepoSpec, 0, len(c.dag.TopoOrder))
	for _, id := range c.dag.TopoOrder {
		pDir := activeDirs[id]
		nDir := activeDirs[id]
		if id == upstreamID {
			nDir = newDir
		}
		prevSpecs = append(prevSpecs, graph.RepoSpec{ID: id, Dir: pDir})
		newSpecs = append(newSpecs, graph.RepoSpec{ID: id, Dir: nDir})
	}

	oldAPI, err1 := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: upstreamID, Dir: prevDir}, prevSpecs)
	newAPI, err2 := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: upstreamID, Dir: newDir}, newSpecs)
	if err1 != nil || err2 != nil {
		return failClosed(fmt.Sprintf("ExtractModuleAPI(%s): old=%v new=%v", upstreamID, err1, err2))
	}

	diff := graph.DiffModuleAPI(oldAPI, newAPI)
	breakingKeys := diff.BreakingKeys()
	changedSyms := make([]string, 0, len(breakingKeys))
	for k := range breakingKeys {
		changedSyms = append(changedSyms, k)
	}
	slices.Sort(changedSyms)

	impacts := make(map[string]*workflow.ImpactSummary, len(affectedDownstreams))
	if len(changedSyms) == 0 {
		for _, depID := range affectedDownstreams {
			impacts[depID] = &workflow.ImpactSummary{
				UpstreamRepoID:     upstreamID,
				UpstreamArtifactID: newArtID,
				HasSemanticRisk:    false,
				Summary:            "no exported API or constant changes",
			}
		}
		return impacts
	}

	refsByRepo := make(map[string]*graph.RepoReferences, len(affectedDownstreams))
	refErrs := make(map[string]error)
	prevDAG, dagErr := graph.BuildDAG(prevSpecs)
	if dagErr != nil {
		return failClosed(fmt.Sprintf("BuildDAG(prev): %v", dagErr))
	}
	for _, depID := range affectedDownstreams {
		refs, err := graph.AnalyzeReferences(ctx, prevDAG, depID, true)
		if err != nil || refs == nil {
			refErrs[depID] = fmt.Errorf("AnalyzeReferences(%s): %v", depID, err)
			continue
		}
		refsByRepo[depID] = refs
	}

	report := graph.ComputeImpact(c.dag, upstreamID, diff, refsByRepo)
	for _, di := range report.Downstreams {
		if !slices.Contains(affectedDownstreams, di.RepoID) {
			continue
		}
		if rErr, failed := refErrs[di.RepoID]; failed {
			impacts[di.RepoID] = &workflow.ImpactSummary{
				UpstreamRepoID:     upstreamID,
				UpstreamArtifactID: newArtID,
				ChangedSymbols:     changedSyms,
				HasSemanticRisk:    true,
				Summary:            fmt.Sprintf("reference analysis failed (fail-closed): %v", rErr),
			}
			continue
		}
		impacts[di.RepoID] = &workflow.ImpactSummary{
			UpstreamRepoID:     upstreamID,
			UpstreamArtifactID: newArtID,
			ChangedSymbols:     changedSyms,
			ReferencedSymbols:  slices.Clone(di.ImpactedSymbols),
			HasSemanticRisk:    di.Risk == graph.RiskSymbolOverlap,
			Summary:            fmt.Sprintf("%d changed symbol(s), %d referenced by %s", len(changedSyms), len(di.ImpactedSymbols), di.RepoID),
		}
	}
	return impacts
}

func (c *Coordinator) transitiveAgentDownstreams(upstreamID string) []string {
	cur := c.State()
	affected := map[string]bool{upstreamID: true}
	var out []string
	for _, id := range c.dag.TopoOrder {
		if id == upstreamID {
			continue
		}
		n := cur.Nodes[id]
		if n == nil {
			continue
		}
		for _, depID := range n.Deps {
			if affected[depID] {
				affected[id] = true
				if n.Kind == workflow.KindAgentManaged {
					out = append(out, id)
				}
				break
			}
		}
	}
	return out
}

func (c *Coordinator) hasVerifiedDownstreams(upstreamID string) bool {
	cur := c.State()
	for _, id := range c.transitiveAgentDownstreams(upstreamID) {
		n := cur.Nodes[id]
		if n != nil && (n.Status == workflow.StatusVerified || n.Status == workflow.StatusNeedsAttention || n.Status == workflow.StatusReadyToMerge) {
			return true
		}
	}
	return false
}
