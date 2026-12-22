package runtime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/workflow"
)

// Graded invalidation (spec.invalidation = "graded").
//
// Conservative invalidation answers "did the upstream change?" and re-verifies
// every downstream. That is wasteful (a body nobody reaches changed) and, more
// importantly, not sufficient: "the downstream's tests pass" does not mean "the
// downstream is unaffected" when the tests never execute what changed.
//
// Graded invalidation asks, per downstream D and upstream revision U_old->U_new:
//   - which symbols of U changed DEFINITION (function bodies, constant values,
//     types, init, embedded assets), and
//   - which of those D's code can REACH through any chain of references across
//     the workspace (including pass-through repos).
//
// and grades the impact:
//
//	none     -> nothing reachable changed: early cutoff (re-pin, no gates)
//	api      -> only reachable TYPE declarations changed: gates
//	behavior -> reachable executable behavior changed: gates + configured coverage or replay evidence
//	unknown  -> analysis failed: gates + human review (fail-closed)
//
// U_old is what D was built against: its pin (verified D) or the interface it
// speculated on (speculative D), so a stub-to-implementation change is graded
// like any other revision.
const (
	InvalidationConservative = "conservative"
	InvalidationGraded       = "graded"

	EvidenceDifferential = "differential"
	EvidenceFunction     = "function"
	EvidenceStatement    = "statement"
	maxImpactPaths       = 5
	// evidenceAltSep joins the alternative functions of one evidence target.
	evidenceAltSep = "|"
)

func (c *Coordinator) gradedEnabled() bool {
	return c.spec.Invalidation == InvalidationGraded
}

// gradedBasis returns the artifact of upstreamID downstream n was built
// against, or "" when no graded impact is needed for n (it will run its full
// pipeline from scratch anyway).
func gradedBasis(n *workflow.NodeState, upstreamID string) string {
	if n == nil || n.Kind != workflow.KindAgentManaged {
		return ""
	}
	switch n.Status {
	case workflow.StatusVerified, workflow.StatusReadyToMerge, workflow.StatusNeedsAttention,
		workflow.StatusReverifyRequired, workflow.StatusProvisional:
	default:
		return ""
	}
	if sp, ok := n.SpecBasis[upstreamID]; ok {
		return sp.ArtifactID
	}
	return n.PinnedUpstreams[upstreamID]
}

func (c *Coordinator) needsGradedImpacts(upstreamID string) bool {
	cur := c.State()
	for _, id := range c.transitiveAgentDownstreams(upstreamID) {
		if gradedBasis(cur.Nodes[id], upstreamID) != "" {
			return true
		}
	}
	return false
}

// computeGradedImpacts grades every downstream of upstreamID that was built
// against an earlier artifact of it (see the file comment).
func (c *Coordinator) computeGradedImpacts(ctx context.Context, upstreamID, newArtID, newDir string) map[string]*workflow.ImpactSummary {
	return c.gradeSnapshot(ctx, c.State(), upstreamID, newArtID, newDir, "")
}

// A publisher may finish while a speculative downstream is still editing.
// Grade that revision once the downstream has a concrete candidate in CAS.
func (c *Coordinator) confirmationImpacts(ctx context.Context, id, art string) []*workflow.ImpactSummary {
	if !c.gradedEnabled() {
		return nil
	}
	cur := c.State()
	n := cur.Nodes[id]
	if len(n.SpecBasis) == 0 {
		return nil
	}
	n.ActiveArtifactID, n.Status = art, workflow.StatusProvisional
	var out []*workflow.ImpactSummary
	for _, up := range sortedKeys(n.SpecBasis) {
		u := cur.Nodes[up]
		if u.Status != workflow.StatusVerified && u.Status != workflow.StatusReadyToMerge || n.SpecBasis[up].ArtifactID == u.ActiveArtifactID {
			continue
		}
		if imp := c.gradeSnapshot(ctx, cur, up, u.ActiveArtifactID, "", id)[id]; imp != nil {
			out = append(out, imp)
		}
	}
	return out
}

func (c *Coordinator) gradeSnapshot(ctx context.Context, cur workflow.State, upstreamID, newArtID, newDir, only string) map[string]*workflow.ImpactSummary {
	start := time.Now()
	defer func() { c.recordImpactAnalysisDuration(time.Since(start)) }()
	bases := map[string][]string{} // basis artifact -> downstreams
	for _, id := range c.transitiveAgentDownstreams(upstreamID) {
		if only != "" && id != only {
			continue
		}
		if b := gradedBasis(cur.Nodes[id], upstreamID); b != "" && b != newArtID {
			bases[b] = append(bases[b], id)
		}
	}
	if len(bases) == 0 {
		return nil
	}
	out := map[string]*workflow.ImpactSummary{}
	unknown := func(ids []string, reason string) {
		for _, id := range ids {
			out[id] = &workflow.ImpactSummary{
				UpstreamRepoID: upstreamID, UpstreamArtifactID: newArtID,
				Grade: workflow.GradeUnknown, HasSemanticRisk: true,
				Summary: "behavior analysis unavailable (fail-closed -> review): " + reason,
			}
		}
	}
	all := func() []string {
		var ids []string
		for _, g := range bases {
			ids = append(ids, g...)
		}
		return ids
	}

	tmpRoot, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "graded-*")
	if err != nil {
		unknown(all(), err.Error())
		return out
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()
	dirs := map[string]string{}
	for _, id := range c.dag.TopoOrder {
		dirs[id] = c.repos[id].BaselineDir
		if n := cur.Nodes[id]; n != nil && n.ActiveArtifactID != "" {
			dst := filepath.Join(tmpRoot, "active", id)
			if err := c.cas.RestoreToNewDir(ctx, n.ActiveArtifactID, dst); err != nil {
				unknown(all(), err.Error())
				return out
			}
			dirs[id] = dst
		}
	}
	specsWith := func(upDir string) []graph.RepoSpec {
		specs := make([]graph.RepoSpec, 0, len(c.dag.TopoOrder))
		for _, id := range c.dag.TopoOrder {
			d := dirs[id]
			if id == upstreamID {
				d = upDir
			}
			specs = append(specs, graph.RepoSpec{ID: id, Dir: d})
		}
		return specs
	}
	if only != "" {
		// Late confirmations use the final artifact restored from the snapshot.
		newDir = dirs[upstreamID]
	}
	newSpecs := specsWith(newDir)
	upModule, err := graph.ModulePath(newDir)
	if err != nil {
		unknown(all(), err.Error())
		return out
	}
	after, err := c.behaviorGraph(ctx, graph.RepoSpec{ID: upstreamID, Dir: newDir}, newSpecs, true)
	if err != nil {
		unknown(all(), fmt.Sprintf("behavior graph of %s (new): %v", upstreamID, err))
		return out
	}

	for _, basis := range sortedKeys(bases) {
		ids := bases[basis]
		basisDir := filepath.Join(tmpRoot, "basis", fsSafe(basis))
		if err := c.cas.RestoreToNewDir(ctx, basis, basisDir); err != nil {
			unknown(ids, fmt.Sprintf("restore %s basis %s: %v", upstreamID, basis, err))
			continue
		}
		before, err := c.behaviorGraph(ctx, graph.RepoSpec{ID: upstreamID, Dir: basisDir}, specsWith(basisDir), true)
		if err != nil {
			unknown(ids, fmt.Sprintf("behavior graph of %s (basis): %v", upstreamID, err))
			continue
		}
		changed := graph.ChangedSymbols(before, after, upModule)
		var removed []string
		for _, key := range changed {
			if after.Symbols[key] == nil {
				removed = append(removed, key)
			}
		}
		type result struct {
			g, old *graph.BehaviorGraph
			err    error
		}
		graphs := make([]result, len(ids))
		if len(changed) > 0 {
			var wg sync.WaitGroup
			slots := make(chan struct{}, 3)
			for i, id := range ids {
				slots <- struct{}{}
				wg.Go(func() {
					defer func() { <-slots }()
					target := graph.RepoSpec{ID: id, Dir: dirs[id]}
					graphs[i].g, graphs[i].err = c.behaviorGraph(ctx, target, newSpecs, false)
					if graphs[i].err == nil && len(removed) > 0 {
						graphs[i].old, graphs[i].err = c.behaviorGraph(ctx, target, specsWith(basisDir), false)
					}
				})
			}
			wg.Wait()
		}
		for i, id := range ids {
			imp := &workflow.ImpactSummary{UpstreamRepoID: upstreamID, UpstreamArtifactID: newArtID, ChangedSymbols: changed}
			out[id] = imp
			if len(changed) == 0 {
				imp.Grade, imp.Cutoff = workflow.GradeNone, true
				imp.Summary = fmt.Sprintf("no definition of %s changed", upstreamID)
				continue
			}
			dg := graphs[i].g
			if graphs[i].err != nil {
				unknown([]string{id}, fmt.Sprintf("behavior graph of %s: %v", id, graphs[i].err))
				continue
			}
			downModule, err := graph.ModulePath(dirs[id])
			if err != nil {
				unknown([]string{id}, err.Error())
				continue
			}
			reach := dg.Reach(downModule, changed)
			if old := graphs[i].old; old != nil {
				// A deleted definition has no executable coverage target.
				// Its previous callers still establish a replay obligation.
				for _, r := range old.Reach(downModule, removed) {
					r.Alternatives = nil
					reach = append(reach, r)
				}
			}
			// An HTTP dependency has no Go call edge across the service boundary.
			// A reachable service revision cannot be cut off using Go symbols alone.
			if c.spec.EvidenceMode == EvidenceDifferential && len(reach) == 0 && c.servicePath(id, upstreamID) {
				imp.Grade, imp.EvidenceKind = workflow.GradeBehavior, EvidenceDifferential
				imp.ReplayBases = map[string]string{upstreamID: basis}
				imp.Paths = []string{id + " → service dependency → " + upstreamID}
				imp.Summary = "service dependency requires differential replay"
				continue
			}
			imp.EvidenceKind = EvidenceFunction
			if c.spec.EvidenceMode == EvidenceStatement {
				imp.EvidenceKind = EvidenceStatement
				for i, r := range reach {
					reach[i].Alternatives = graph.ChangedStatements(before.Symbols[r.Changed], after.Symbols[r.Changed])
				}
			}
			if c.spec.EvidenceMode == EvidenceDifferential {
				imp.EvidenceKind = EvidenceDifferential
				for i, r := range reach {
					reach[i].Alternatives = []string{r.Changed}
				}
			}
			gradeReach(imp, dg, reach, id)
			if imp.Grade == workflow.GradeBehavior && imp.EvidenceKind == EvidenceDifferential {
				imp.ReplayBases = map[string]string{upstreamID: basis}
			}
		}
	}
	return out
}

// gradeReach fills imp from the reachable changed symbols.
func gradeReach(imp *workflow.ImpactSummary, g *graph.BehaviorGraph, reach []graph.BehaviorReach, downstream string) {
	if len(reach) == 0 {
		imp.Grade, imp.Cutoff = workflow.GradeNone, true
		imp.Summary = fmt.Sprintf("%d changed symbol(s) of %s, none reachable from %s", len(imp.ChangedSymbols), imp.UpstreamRepoID, downstream)
		return
	}
	imp.Grade = workflow.GradeAPI
	var noTarget []string
	for _, r := range reach {
		imp.BehaviorReached = append(imp.BehaviorReached, r.Changed)
		if len(imp.Paths) < maxImpactPaths {
			imp.Paths = append(imp.Paths, strings.Join(r.Path, " → "))
		}
		if s := g.Symbols[r.Changed]; s != nil && s.Kind == "type" {
			continue // a declaration: compile + tests are the check
		}
		imp.Grade = workflow.GradeBehavior
		if len(r.Alternatives) == 0 {
			noTarget = append(noTarget, r.Changed)
			continue
		}
		if imp.EvidenceKind == EvidenceStatement {
			imp.EvidenceTargets = append(imp.EvidenceTargets, r.Alternatives...)
		} else {
			imp.EvidenceTargets = append(imp.EvidenceTargets, strings.Join(r.Alternatives, evidenceAltSep))
		}
	}
	slices.Sort(imp.EvidenceTargets)
	imp.EvidenceTargets = slices.Compact(imp.EvidenceTargets)
	imp.Summary = fmt.Sprintf("%d changed symbol(s) of %s, %d reachable from %s (%s)", len(imp.ChangedSymbols), imp.UpstreamRepoID, len(reach), downstream, imp.Grade)
	if len(noTarget) > 0 {
		// Reachable behavior no test can be shown to execute (e.g. only a
		// package-level initializer uses it): fail-closed to review.
		imp.Grade, imp.HasSemanticRisk = workflow.GradeUnknown, true
		imp.Summary += "; no executable evidence target for " + strings.Join(noTarget, ", ")
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// evidenceCheck is the outcome of a coverage-evidence check of one member.
type evidenceCheck struct {
	Review      string
	Failed      bool
	Missing     []string // evidence targets (alternatives joined) no test executed
	EvidenceRef string
}

// checkEvidence runs the member's tests with coverage of every evidence target
// of its pending behavior impact (graded mode). An error means no evidence
// could be produced (treated as missing by the caller).
func (c *Coordinator) checkEvidence(ctx context.Context, m nodeRunRequest, candidateDir string, ups map[string]string) (evidenceCheck, error) {
	start := time.Now()
	defer func() { c.recordEvidenceCheckDuration(time.Since(start)) }()
	imp := m.PendingImpact
	if imp.EvidenceKind == EvidenceDifferential {
		return c.replayEvidence(ctx, m, candidateDir, ups)
	}
	specs := []graph.RepoSpec{{ID: m.RepoID, Dir: candidateDir}}
	for _, id := range sortedKeys(ups) {
		specs = append(specs, graph.RepoSpec{ID: id, Dir: ups[id]})
	}
	g, err := c.behaviorGraph(ctx, graph.RepoSpec{ID: m.RepoID, Dir: candidateDir}, specs, false)
	if err != nil {
		return evidenceCheck{}, fmt.Errorf("behavior graph of %s: %w", m.RepoID, err)
	}
	var targets []gate.EvidenceTarget
	pkgs := map[string]bool{}
	present := map[string]bool{}
	for _, group := range imp.EvidenceTargets {
		for _, key := range strings.Split(group, evidenceAltSep) {
			base, _, block := strings.Cut(key, "#")
			s := g.Symbols[base]
			if s == nil || !s.IsFunc() || s.File == "" || present[key] {
				continue
			}
			t := gate.EvidenceTarget{Key: key, File: s.File, StartLine: s.StartLine, EndLine: s.EndLine}
			if block {
				for i, stmt := range s.Statements {
					if s.StatementKey(i) == key {
						t.StartLine, t.EndLine, t.StartColumn = stmt.Line, stmt.Line, stmt.Column
						break
					}
				}
				if t.StartColumn == 0 {
					return evidenceCheck{}, fmt.Errorf("statement changed since grading: %s", key)
				}
			}
			present[key] = true
			pkgs[s.Pkg] = true
			targets = append(targets, t)
		}
	}
	if imp.EvidenceKind == EvidenceStatement && (len(targets) == 0 || len(targets) != len(imp.EvidenceTargets)) {
		return evidenceCheck{}, fmt.Errorf("missing changed statement targets")
	}
	if len(targets) == 0 {
		// Every target vanished in later revisions: nothing left to exercise.
		return evidenceCheck{}, nil
	}
	res, err := gate.CoverageEvidence(ctx, gate.Input{
		Backend:        c.backend,
		Blobs:          c.cas,
		TargetRepoID:   m.RepoID,
		CandidateDir:   candidateDir,
		UpstreamDirs:   ups,
		GoCacheSeedDir: c.goCacheSeedDir,
	}, sortedKeys(pkgs), targets)
	if err != nil {
		return evidenceCheck{}, err
	}
	if !res.TestsPassed {
		return evidenceCheck{EvidenceRef: res.EvidenceRef}, fmt.Errorf("tests failed under coverage instrumentation")
	}
	chk := evidenceCheck{EvidenceRef: res.EvidenceRef}
	for _, group := range imp.EvidenceTargets {
		alts, covered := 0, false
		for _, key := range strings.Split(group, evidenceAltSep) {
			if present[key] {
				alts++
				covered = covered || res.Covered[key]
			}
		}
		if alts > 0 && !covered {
			chk.Missing = append(chk.Missing, group)
		}
	}
	return chk, nil
}

// applyEvidence enforces graded-mode evidence obligations on a unit's verified
// outcomes: a member re-verified against a BEHAVIOR change stays verified only
// if its tests executed what changed; otherwise it is held for review with the
// uncovered targets and the reference paths that expose them. Members built on
// a held in-unit dependency are held as well.
func (c *Coordinator) applyEvidence(ctx context.Context, u unitRunRequest, out unitOutcome, dirs map[string]string, memberUp func(string) map[string]string) {
	if c.gradedEnabled() {
		for _, m := range u.Members {
			o := out.Members[m.RepoID]
			if o.Status != workflow.StatusVerified || m.Speculative || m.PendingImpact == nil || m.PendingImpact.Grade != workflow.GradeBehavior {
				continue
			}
			chk, err := c.checkEvidence(ctx, m, dirs[m.RepoID], memberUp(m.RepoID))
			o.EvidenceKind = m.PendingImpact.EvidenceKind
			o.BehaviorEvidenceRef = chk.EvidenceRef
			switch {
			case chk.Failed && m.ReverifyOnly:
				o.Status = workflow.StatusStale
				o.Feedback = "Downstream tests failed during differential replay. Recheck the new upstream."
			case chk.Review != "":
				o.Status = workflow.StatusNeedsAttention
				o.EvidenceMissing = true
				o.Reason = chk.Review
			case err != nil:
				o.Status = workflow.StatusNeedsAttention
				o.EvidenceMissing = true
				o.Reason = fmt.Sprintf("behavior change from %s needs test evidence, but none could be produced: %v", m.PendingImpact.UpstreamRepoID, err)
			case len(chk.Missing) > 0:
				o.Status = workflow.StatusNeedsAttention
				o.EvidenceMissing = true
				o.Reason = evidenceMissingReason(m.PendingImpact, chk.Missing)
			default:
				o.EvidenceCovered = true
			}
			if o.EvidenceMissing && chk.EvidenceRef != "" {
				o.EvidenceRef = chk.EvidenceRef // the coverage run is what the reviewer needs
			}
			out.Members[m.RepoID] = o
		}
	}
	holdOnHeldDeps(u, out, c.dag.TransitiveDeps)
}

func evidenceMissingReason(imp *workflow.ImpactSummary, missing []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "tests pass, but they never execute behavior that changed in %s (tests passing != unaffected):\n", imp.UpstreamRepoID)
	for _, g := range missing {
		fmt.Fprintf(&b, "  - not executed: %s\n", strings.ReplaceAll(g, evidenceAltSep, " or "))
	}
	if len(imp.Paths) > 0 {
		b.WriteString("reachable via:\n")
		for _, p := range imp.Paths {
			fmt.Fprintf(&b, "  - %s\n", p)
		}
	}
	b.WriteString("add a test that exercises it, or approve after review")
	return b.String()
}

// holdOnHeldDeps holds for review every verified member whose in-unit
// dependency is not verified.
func holdOnHeldDeps(u unitRunRequest, out unitOutcome, deps func(string) []string) {
	inUnit := map[string]bool{}
	for _, m := range u.Members {
		inUnit[m.RepoID] = true
	}
	for _, m := range u.Members {
		o := out.Members[m.RepoID]
		if o.Status != workflow.StatusVerified {
			continue
		}
		for _, dep := range deps(m.RepoID) {
			if d, ok := out.Members[dep]; ok && inUnit[dep] && d.Status != workflow.StatusVerified {
				o.Status = workflow.StatusNeedsAttention
				o.Reason = fmt.Sprintf("in-unit dependency %s awaits review", dep)
				out.Members[m.RepoID] = o
				break
			}
		}
	}
}

// servicePath reports whether a path to the upstream includes a runtime edge.
func (c *Coordinator) servicePath(down, up string) bool {
	for _, id := range append(c.dag.TransitiveDeps(down), down) {
		for _, dep := range c.dag.Nodes[id].RuntimeDeps {
			if dep == up || slices.Contains(c.dag.TransitiveDeps(dep), up) {
				return true
			}
		}
	}
	return false
}
