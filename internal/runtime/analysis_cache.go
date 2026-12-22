package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/graph"
)

// Keys contain content IDs and analysis inputs, never temporary mount paths.
// Only successful immutable results are shared. Eviction affects latency only.
type analysisCache[T any] struct {
	mu      sync.Mutex
	entries map[string]T
	order   []string
}

func (c *analysisCache[T]) load(ctx context.Context, key string, compute func() (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	c.mu.Lock()
	v, ok := c.entries[key]
	c.mu.Unlock()
	if ok {
		return v, nil
	}
	v, err := compute()
	if err != nil {
		return zero, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]T{}
	}
	if cached, ok := c.entries[key]; ok {
		return cached, nil
	}
	if len(c.order) >= 64 {
		delete(c.entries, c.order[0])
		c.order = c.order[1:]
	}
	c.entries[key] = v
	c.order = append(c.order, key)
	return v, nil
}

var behaviorCache analysisCache[*graph.BehaviorGraph]
var planCache analysisCache[[]byte]

func artifactKeys(ctx context.Context, specs []graph.RepoSpec) (map[string]string, error) {
	ids := make(map[string]string, len(specs))
	for _, sp := range specs {
		id, err := cas.WorkspaceSnapshotHash(ctx, sp.Dir)
		if err != nil {
			return nil, fmt.Errorf("snapshot %s: %w", sp.ID, err)
		}
		ids[sp.ID] = id
	}
	return ids, nil
}

func (c *Coordinator) behaviorGraph(ctx context.Context, target graph.RepoSpec, specs []graph.RepoSpec, onlyTarget bool) (*graph.BehaviorGraph, error) {
	deps := c.dag.TransitiveDeps(target.ID)
	var inputs []graph.RepoSpec
	for _, sp := range specs {
		if sp.ID == target.ID || slices.Contains(deps, sp.ID) {
			inputs = append(inputs, sp)
		}
	}
	ids, err := artifactKeys(ctx, inputs)
	if err != nil {
		return nil, err
	}
	key, err := json.Marshal([]any{target.ID, onlyTarget, ids})
	if err != nil {
		return nil, err
	}
	return behaviorCache.load(ctx, string(key), func() (*graph.BehaviorGraph, error) {
		return graph.BuildBehaviorGraph(ctx, target, inputs, onlyTarget)
	})
}

func cachedAdaptive(ctx context.Context, in planInput, agents []string, plan UnitPlan) (UnitPlan, error) {
	var base, target []graph.RepoSpec
	for _, id := range in.DAG.TopoOrder {
		base = append(base, graph.RepoSpec{ID: id, Dir: in.DAG.Nodes[id].Dir})
		if dir := in.TargetDirs[id]; dir != "" {
			target = append(target, graph.RepoSpec{ID: id, Dir: dir})
		}
	}
	old, err := artifactKeys(ctx, base)
	if err != nil {
		return UnitPlan{}, err
	}
	next, err := artifactKeys(ctx, target)
	if err != nil {
		return UnitPlan{}, err
	}
	key, err := json.Marshal([]any{old, next, in.Kinds, in.DAG.TopoOrder, in.DAG.ServiceEdges, in.MaxUnitRepos, in.UnitContextTokens, plan.Estimates})
	if err != nil {
		return UnitPlan{}, err
	}
	raw, err := planCache.load(ctx, string(key), func() ([]byte, error) {
		p, err := planAdaptive(ctx, in, agents, plan)
		if err != nil {
			return nil, err
		}
		return json.Marshal(p)
	})
	if err != nil {
		return UnitPlan{}, err
	}
	// Public plans are mutable. Do not expose cache-owned slices or maps.
	var out UnitPlan
	if err := json.Unmarshal(raw, &out); err != nil {
		return UnitPlan{}, err
	}
	if out.Units == nil {
		out.Units = map[string][]string{}
	}
	if out.PredictedChanges == nil {
		out.PredictedChanges = map[string][]string{}
	}
	return out, nil
}
