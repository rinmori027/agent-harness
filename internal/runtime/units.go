package runtime

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/workflow"
)

// Work-unit planning: how the agent-managed repos of a ChangeSet are split into
// agent sessions (the "spatial decomposition" of the change).
//
// The repo (Go module) is the minimal decomposition unit because it is the
// smallest unit that is independently verifiable (own go.mod, tests, gates) and
// input-closed (its inputs are pinned upstream artifacts). Coarser units trade
// parallelism and context size for less coordination: when an upstream repo's
// OWN exported API must change in response to the external change, its
// downstream cannot be finished until that new API exists, and splitting them
// across agents costs a hand-off (wait, re-read, re-adapt). Co-editing them in
// one session removes the hand-off.
const (
	GranularityPerModule = "per_module" // one agent session per repo (default)
	GranularitySingle    = "single"     // one agent session for all agent-managed repos
	GranularityAdaptive  = "adaptive"   // merge along predicted API-propagation edges
)

const defaultMaxUnitRepos = 3

// UnitPlanEdge explains the planner's decision for one agent->agent compile edge.
type UnitPlanEdge struct {
	From       string   `json:"from"` // upstream repo
	To         string   `json:"to"`   // downstream repo
	Propagates bool     `json:"propagates"`
	Symbols    []string `json:"symbols,omitempty"` // predicted-changing From symbols referenced by To
	Merged     bool     `json:"merged"`
	Reason     string   `json:"reason"`
}

// UnitPlan maps agent-managed repos to work units.
type UnitPlan struct {
	Estimates   map[string]ContextEstimate `json:"estimates,omitempty"`
	Granularity string                     `json:"granularity"`
	Units       map[string][]string        `json:"units,omitempty"` // multi-member units only: id -> members in topo order
	Edges       []UnitPlanEdge             `json:"edges,omitempty"`
	// PredictedChanges lists, per repo, the exported symbols predicted to change
	// shape (adaptive only).
	PredictedChanges map[string][]string `json:"predicted_changes,omitempty"`
}

// UnitOf returns the multi-member unit of repoID, or "" if it is its own unit.
func (p UnitPlan) UnitOf(repoID string) string {
	for id, members := range p.Units {
		if slices.Contains(members, repoID) {
			return id
		}
	}
	return ""
}

// planInput is everything the planner may look at: the baseline DAG, node kinds,
// and the already-known target revisions of external upstreams.
type planInput struct {
	Sources           []RepoSource
	UnitContextTokens int
	DAG               *graph.DAG
	Kinds             map[string]workflow.NodeKind
	TargetDirs        map[string]string
	Granularity       string
	MaxUnitRepos      int
}

func planWorkUnits(ctx context.Context, in planInput) (UnitPlan, error) {
	g := in.Granularity
	if g == "" {
		g = GranularityPerModule
	}
	plan := UnitPlan{Granularity: g, Units: map[string][]string{}}
	var agents []string
	for _, id := range in.DAG.TopoOrder {
		if in.Kinds[id] == workflow.KindAgentManaged {
			agents = append(agents, id)
		}
	}
	switch g {
	case GranularityPerModule:
		return plan, nil
	case GranularitySingle:
		if len(agents) >= 2 {
			plan.Units[unitIDFor(agents)] = agents
		}
		return plan, nil
	case GranularityAdaptive:
		if in.UnitContextTokens > 0 {
			estimates, err := estimateContexts(in, agents)
			if err != nil {
				return UnitPlan{}, err
			}
			plan.Estimates = estimates
			if unitTokens(estimates, agents) <= in.UnitContextTokens && (in.MaxUnitRepos == 0 || len(agents) <= in.MaxUnitRepos) {
				plan.Granularity = GranularitySingle
				if len(agents) > 1 {
					plan.Units[unitIDFor(agents)] = agents
				}
				return plan, nil
			}
		}
		return cachedAdaptive(ctx, in, agents, plan)
	default:
		return UnitPlan{}, fmt.Errorf("unknown granularity %q (want %s, %s or %s)", g, GranularityPerModule, GranularitySingle, GranularityAdaptive)
	}
}

func unitIDFor(members []string) string { return "unit:" + members[0] }

// planAdaptive predicts, in topological order, which repos will have to change
// their own exported API (API propagation) and merges each such repo with the
// downstream repos that reference the predicted-changing symbols.
//
// Predictor (type leakage): an external upstream's diff gives its changed
// symbols and changed types. An agent repo u that references a changed symbol
// is affected; if u's exported signatures mention a changed type, those u
// symbols are predicted to change too (and u's own types that embed them become
// changed types for u's downstreams). This is deliberately conservative and
// static: it catches "the changed type is part of my API" but not "I must
// thread a new parameter through my API"; such mispredictions are what
// interface-first speculation (speculation.go) is meant to absorb.
func planAdaptive(ctx context.Context, in planInput, agents []string, plan UnitPlan) (UnitPlan, error) {
	maxRepos := in.MaxUnitRepos
	if maxRepos <= 0 {
		maxRepos = defaultMaxUnitRepos
	}
	var baseSpecs []graph.RepoSpec
	for _, id := range in.DAG.TopoOrder {
		n := in.DAG.Nodes[id]
		baseSpecs = append(baseSpecs, graph.RepoSpec{ID: id, Dir: n.Dir, Mode: n.Mode})
	}

	changedSyms := map[string]map[string]bool{}  // repo -> changed (or predicted) symbol keys
	changedTypes := map[string]map[string]bool{} // repo -> changed type names "pkgPath.Type"

	// 1. Ground truth for externals with a known target revision.
	for _, id := range in.DAG.TopoOrder {
		target := in.TargetDirs[id]
		if in.Kinds[id] != workflow.KindExternal || target == "" {
			continue
		}
		oldAPI, err := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: id, Dir: in.DAG.Nodes[id].Dir}, baseSpecs)
		if err != nil {
			return UnitPlan{}, fmt.Errorf("adaptive plan: baseline API of %s: %w", id, err)
		}
		newSpecs := slices.Clone(baseSpecs)
		for i := range newSpecs {
			if newSpecs[i].ID == id {
				newSpecs[i].Dir = target
			}
		}
		newAPI, err := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: id, Dir: target}, newSpecs)
		if err != nil {
			return UnitPlan{}, fmt.Errorf("adaptive plan: target API of %s: %w", id, err)
		}
		diff := graph.DiffModuleAPI(oldAPI, newAPI)
		changedSyms[id] = diff.BreakingKeys()
		changedTypes[id] = map[string]bool{}
		for _, s := range diff.Removed {
			addOwningType(changedTypes[id], s)
		}
		for _, m := range diff.Modified {
			addOwningType(changedTypes[id], m.Before)
		}
	}

	// 2. Propagate predictions through agent repos in topological order.
	refs := map[string]*graph.RepoReferences{}
	plan.PredictedChanges = map[string][]string{}
	for _, u := range agents {
		r, err := graph.AnalyzeReferences(ctx, in.DAG, u, true)
		if err != nil {
			return UnitPlan{}, fmt.Errorf("adaptive plan: references of %s: %w", u, err)
		}
		refs[u] = r
		affected := false
		upTypes := map[string]bool{}
		for _, up := range in.DAG.TransitiveDeps(u) {
			for k := range r.UsedByRepo[up] {
				if changedSyms[up][k] {
					affected = true
				}
			}
			for t := range changedTypes[up] {
				upTypes[t] = true
			}
		}
		if !affected || len(upTypes) == 0 {
			continue
		}
		api, err := graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: u, Dir: in.DAG.Nodes[u].Dir}, baseSpecs)
		if err != nil {
			return UnitPlan{}, fmt.Errorf("adaptive plan: API of %s: %w", u, err)
		}
		for _, key := range sortedMapKeys(api.Symbols) {
			sym := api.Symbols[key]
			if !mentionsAnyType(sym.Signature, upTypes) {
				continue
			}
			if changedSyms[u] == nil {
				changedSyms[u], changedTypes[u] = map[string]bool{}, map[string]bool{}
			}
			changedSyms[u][key] = true
			addOwningType(changedTypes[u], sym)
			plan.PredictedChanges[u] = append(plan.PredictedChanges[u], key)
		}
	}

	// 3. Score agent->agent compile edges.
	isAgent := map[string]bool{}
	for _, a := range agents {
		isAgent[a] = true
	}
	for _, d := range agents {
		for _, u := range in.DAG.Nodes[d].CompileDeps {
			if !isAgent[u] {
				continue
			}
			e := UnitPlanEdge{From: u, To: d}
			for k := range refs[d].UsedByRepo[u] {
				if changedSyms[u][k] {
					e.Symbols = append(e.Symbols, k)
				}
			}
			slices.Sort(e.Symbols)
			e.Propagates = len(e.Symbols) > 0
			if !e.Propagates {
				e.Reason = fmt.Sprintf("%s's API is predicted stable for %s: keep separate (parallel after %s verifies)", u, d, u)
			}
			plan.Edges = append(plan.Edges, e)
		}
	}

	// 4. Greedy contraction: strongest propagation edges first, bounded unit
	// size, units must stay convex.
	order := make([]int, 0, len(plan.Edges))
	for i, e := range plan.Edges {
		if e.Propagates {
			order = append(order, i)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int { return len(plan.Edges[b].Symbols) - len(plan.Edges[a].Symbols) })
	group := map[string]string{} // repo -> group root
	members := map[string][]string{}
	for _, a := range agents {
		group[a] = a
		members[a] = []string{a}
	}
	for _, i := range order {
		e := &plan.Edges[i]
		gu, gd := group[e.From], group[e.To]
		if gu == gd {
			e.Merged = true
			e.Reason = "already in the same unit"
			continue
		}
		union := append(slices.Clone(members[gu]), members[gd]...)
		if in.UnitContextTokens > 0 && unitTokens(plan.Estimates, union) > in.UnitContextTokens {
			e.Reason = "combined source, migration contract and call sites exceed the context budget"
			continue
		}
		if len(union) > maxRepos {
			e.Reason = fmt.Sprintf("propagates %d symbol(s) but merging would exceed max_unit_repos=%d", len(e.Symbols), maxRepos)
			continue
		}
		if bad := convexityViolation(in.DAG, union, isAgent); bad != "" {
			e.Reason = fmt.Sprintf("propagates but merging is not convex (%s lies between)", bad)
			continue
		}
		for _, m := range members[gd] {
			group[m] = gu
		}
		members[gu] = union
		delete(members, gd)
		e.Merged = true
		e.Reason = fmt.Sprintf("%s's API is predicted to change in symbols %s used by %s: co-edit in one session", e.From, strings.Join(e.Symbols, ", "), e.To)
	}
	for _, ms := range members {
		if len(ms) < 2 {
			continue
		}
		var ordered []string
		for _, a := range agents {
			if slices.Contains(ms, a) {
				ordered = append(ordered, a)
			}
		}
		plan.Units[unitIDFor(ordered)] = ordered
	}
	return plan, nil
}

// convexityViolation returns an agent repo outside set that lies on a
// dependency path between two members, or "".
func convexityViolation(dag *graph.DAG, set []string, isAgent map[string]bool) string {
	in := map[string]bool{}
	for _, m := range set {
		in[m] = true
	}
	for _, m := range set {
		for _, x := range dag.TransitiveDeps(m) {
			if in[x] || !isAgent[x] {
				continue
			}
			for _, y := range dag.TransitiveDeps(x) {
				if in[y] {
					return x
				}
			}
		}
	}
	return ""
}

func addOwningType(set map[string]bool, s graph.ExportedSymbol) {
	switch s.Kind {
	case graph.KindType, graph.KindField, graph.KindMethod:
		name, _, _ := strings.Cut(s.Name, ".")
		set[s.PackagePath+"."+name] = true
	}
}

// mentionsAnyType reports whether a canonical go/types signature string refers
// to any of the fully qualified type names (respecting identifier boundaries).
func mentionsAnyType(sig string, types map[string]bool) bool {
	for t := range types {
		for i := 0; ; {
			j := strings.Index(sig[i:], t)
			if j < 0 {
				break
			}
			end := i + j + len(t)
			if end == len(sig) || !isIdentByte(sig[end]) {
				return true
			}
			i = end
		}
	}
	return false
}

func isIdentByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// PlanWorkUnits computes spec's work-unit plan read-only from the local repo
// directories (used by `harness analyze` to explain the decomposition).
func PlanWorkUnits(ctx context.Context, spec ChangeSetSpec) (UnitPlan, *graph.DAG, error) {
	if err := spec.Validate(); err != nil {
		return UnitPlan{}, nil, err
	}
	in := planInput{
		Kinds:        map[string]workflow.NodeKind{},
		TargetDirs:   map[string]string{},
		Granularity:  spec.Granularity,
		MaxUnitRepos: spec.MaxUnitRepos, Sources: spec.Repos, UnitContextTokens: spec.UnitContextTokens,
	}
	var repoSpecs []graph.RepoSpec
	for _, r := range spec.Repos {
		if r.Dir == "" {
			return UnitPlan{}, nil, fmt.Errorf("planning requires a local dir for repo %s", r.ID)
		}
		mode := graph.ModeAgentManaged
		if r.Kind == workflow.KindExternal {
			mode = graph.ModeExternal
		}
		repoSpecs = append(repoSpecs, graph.RepoSpec{ID: r.ID, Dir: r.Dir, Mode: mode})
		in.Kinds[r.ID] = r.Kind
		if r.TargetDir != "" {
			in.TargetDirs[r.ID] = r.TargetDir
		}
	}
	var edges []graph.ServiceEdge
	for _, e := range spec.ContractEdges {
		edges = append(edges, graph.ServiceEdge{FromRepo: e.From, ToRepo: e.To, Protocol: e.Protocol, Contract: e.Contract})
	}
	dag, err := graph.BuildDAGWithTopology(repoSpecs, edges)
	if err != nil {
		return UnitPlan{}, nil, err
	}
	in.DAG = dag
	plan, err := planWorkUnits(ctx, in)
	return plan, dag, err
}

// mergeCoupledUnits submits at most one merge before refreshing the ready set.
func (c *Coordinator) mergeCoupledUnits(ctx context.Context, st workflow.State) (bool, error) {
	for _, down := range st.TopoOrder {
		for _, up := range st.Nodes[down].Deps {
			reason := workflow.MergeSignal(st, up, down)
			if reason == "" {
				continue
			}
			a, b := workflow.UnitOf(st.Nodes[up]), workflow.UnitOf(st.Nodes[down])
			members := append(workflow.UnitMembers(st, a), workflow.UnitMembers(st, b)...)
			limit := c.spec.MaxUnitRepos
			if limit == 0 {
				limit = defaultMaxUnitRepos
			}
			if len(members) > limit {
				continue
			}
			if c.spec.UnitContextTokens > 0 {
				estimates, err := estimateContexts(c.planInput(), members)
				if err != nil {
					return false, err
				}
				if unitTokens(estimates, members) > c.spec.UnitContextTokens {
					continue
				}
			}
			p := workflow.UnitsMergedPayload{UnitID: fmt.Sprintf("merged:%d", st.LastSeq+1), Upstream: up, Downstream: down, PriorUp: a, PriorDown: b, Reason: reason}
			ev, err := workflow.NewEvent(workflow.EventUnitsMerged, p)
			if err != nil {
				return false, err
			}
			if _, _, err := workflow.Apply(st, ev); err != nil {
				continue
			}
			return true, c.appendEvent(ctx, ev.Type, p)
		}
	}
	return false, nil
}
