// Package graph provides deterministic cross-repository static analysis for Go
// multi-repo workspaces: go.mod compile dependency + explicit service runtime
// topology DAG construction, go/types exported API signature & constant-value
// diffing, and cross-repo symbol reference & semantic risk analysis.
package graph

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/mod/modfile"
)

// ErrCyclicDependency is returned when workspace compile and/or runtime edges form a cycle.
var ErrCyclicDependency = errors.New("cyclic repository dependency")

// RepoMode distinguishes externally maintained upstream repos (e.g. human Draft PR)
// from Agent-managed repos.
type RepoMode string

const (
	ModeExternal     RepoMode = "external"
	ModeAgentManaged RepoMode = "agent_managed"
)

// EdgeKind distinguishes go.mod compile dependencies from explicit runtime
// service-to-service call edges (HTTP/RPC/MQ).
type EdgeKind string

const (
	EdgeCompile EdgeKind = "compile"
	EdgeRuntime EdgeKind = "runtime"
)

// ServiceEdge declares a runtime contract dependency where FromRepo invokes
// ToRepo (so ToRepo is an upstream dependency of FromRepo).
type ServiceEdge struct {
	FromRepo string `json:"from"`
	ToRepo   string `json:"to"`
	Protocol string `json:"protocol"`
	Contract string `json:"contract"`
}

// RepoSpec identifies one repository participating in a multi-repo workspace.
type RepoSpec struct {
	ID   string
	Dir  string
	Mode RepoMode
}

// RepoNode is a parsed repository node inside a dependency DAG.
type RepoNode struct {
	ID                string
	Dir               string
	ModulePath        string
	Mode              RepoMode
	Requires          []string // all go.mod require module paths
	CompileDeps       []string // direct upstream repo IDs via go.mod (sorted)
	RuntimeDeps       []string // direct upstream repo IDs via explicit ServiceEdge (sorted)
	Deps              []string // union of CompileDeps and RuntimeDeps (sorted)
	CompileDependents []string // direct downstream repo IDs via go.mod (sorted)
	RuntimeDependents []string // direct downstream repo IDs via ServiceEdge (sorted)
	Dependents        []string // union of CompileDependents and RuntimeDependents (sorted)
}

// DAG represents the resolved acyclic dependency graph across workspace repos.
type DAG struct {
	Nodes        map[string]RepoNode
	ByModule     map[string]string // module path -> repo ID
	ServiceEdges []ServiceEdge     // explicit runtime service call edges
	TopoOrder    []string          // upstream-first deterministic topological order
	Layers       [][]string        // wavefront layers suitable for parallel execution
}

// BuildDAG parses go.mod in every RepoSpec, connects compile dependency edges,
// validates acyclicity, and computes deterministic topological order and layers.
func BuildDAG(specs []RepoSpec) (*DAG, error) {
	return BuildDAGWithTopology(specs, nil)
}

// BuildDAGWithTopology parses go.mod compile edges and merges explicit runtime
// ServiceEdges (e.g. order-svc -> billing-svc HTTP calls) into one acyclic DAG.
func BuildDAGWithTopology(specs []RepoSpec, serviceEdges []ServiceEdge) (*DAG, error) {
	if len(specs) == 0 {
		return nil, errors.New("at least one repository spec is required")
	}

	nodes := make(map[string]RepoNode, len(specs))
	byModule := make(map[string]string, len(specs))

	for _, sp := range specs {
		if strings.TrimSpace(sp.ID) == "" {
			return nil, errors.New("repo spec ID is required")
		}
		if _, dup := nodes[sp.ID]; dup {
			return nil, fmt.Errorf("duplicate repo ID %q", sp.ID)
		}
		absDir, err := resolveDir(sp.Dir)
		if err != nil {
			return nil, fmt.Errorf("resolve repo %s dir: %w", sp.ID, err)
		}
		modPath, requires, err := parseGoMod(filepath.Join(absDir, "go.mod"))
		if err != nil {
			return nil, fmt.Errorf("parse go.mod for %s: %w", sp.ID, err)
		}
		if prev, dup := byModule[modPath]; dup {
			return nil, fmt.Errorf("duplicate module path %q in repos %q and %q", modPath, prev, sp.ID)
		}
		mode := sp.Mode
		if mode == "" {
			mode = ModeAgentManaged
		}
		nodes[sp.ID] = RepoNode{
			ID:         sp.ID,
			Dir:        absDir,
			ModulePath: modPath,
			Mode:       mode,
			Requires:   requires,
		}
		byModule[modPath] = sp.ID
	}

	// 1. Wire go.mod compile dependency edges (downstream -> upstream).
	for id, node := range nodes {
		seenDep := make(map[string]bool)
		for _, reqMod := range node.Requires {
			upID, ok := byModule[reqMod]
			if !ok || upID == id || seenDep[upID] {
				continue
			}
			seenDep[upID] = true
			node.CompileDeps = append(node.CompileDeps, upID)
			up := nodes[upID]
			up.CompileDependents = append(up.CompileDependents, id)
			nodes[upID] = up
		}
		slices.Sort(node.CompileDeps)
		nodes[id] = node
	}

	// 2. Wire explicit runtime service-to-service call edges (caller -> callee).
	normalizedEdges := make([]ServiceEdge, 0, len(serviceEdges))
	seenRuntime := make(map[string]bool)
	for _, edge := range serviceEdges {
		from := strings.TrimSpace(edge.FromRepo)
		to := strings.TrimSpace(edge.ToRepo)
		if from == "" || to == "" {
			return nil, fmt.Errorf("service edge requires non-empty from and to repos: %+v", edge)
		}
		if _, ok := nodes[from]; !ok {
			return nil, fmt.Errorf("service edge references unknown caller repo %q", from)
		}
		if _, ok := nodes[to]; !ok {
			return nil, fmt.Errorf("service edge references unknown callee repo %q", to)
		}
		if from == to {
			return nil, fmt.Errorf("%w: self runtime edge on %s", ErrCyclicDependency, from)
		}
		normalizedEdges = append(normalizedEdges, ServiceEdge{
			FromRepo: from,
			ToRepo:   to,
			Protocol: strings.TrimSpace(edge.Protocol),
			Contract: strings.TrimSpace(edge.Contract),
		})
		pairKey := from + "->" + to
		if seenRuntime[pairKey] {
			continue
		}
		seenRuntime[pairKey] = true
		caller := nodes[from]
		caller.RuntimeDeps = append(caller.RuntimeDeps, to)
		nodes[from] = caller

		callee := nodes[to]
		callee.RuntimeDependents = append(callee.RuntimeDependents, from)
		nodes[to] = callee
	}

	// 3. Finalize sorted Compile/Runtime and combined Deps/Dependents slices.
	for id, node := range nodes {
		slices.Sort(node.CompileDeps)
		slices.Sort(node.RuntimeDeps)
		slices.Sort(node.CompileDependents)
		slices.Sort(node.RuntimeDependents)
		node.Deps = unionSorted(node.CompileDeps, node.RuntimeDeps)
		node.Dependents = unionSorted(node.CompileDependents, node.RuntimeDependents)
		nodes[id] = node
	}

	// 4. Wavefront Kahn's algorithm for deterministic topological order & layers.
	inDegree := make(map[string]int, len(nodes))
	var currentLayer []string
	for id, node := range nodes {
		inDegree[id] = len(node.Deps)
		if inDegree[id] == 0 {
			currentLayer = append(currentLayer, id)
		}
	}
	slices.Sort(currentLayer)

	var (
		topoOrder []string
		layers    [][]string
	)
	for len(currentLayer) > 0 {
		layers = append(layers, slices.Clone(currentLayer))
		var nextLayer []string
		for _, id := range currentLayer {
			topoOrder = append(topoOrder, id)
			for _, depID := range nodes[id].Dependents {
				inDegree[depID]--
				if inDegree[depID] == 0 {
					nextLayer = append(nextLayer, depID)
				}
			}
		}
		slices.Sort(nextLayer)
		currentLayer = nextLayer
	}

	if len(topoOrder) != len(nodes) {
		var stuck []string
		for id, deg := range inDegree {
			if deg > 0 {
				stuck = append(stuck, id)
			}
		}
		slices.Sort(stuck)
		return nil, fmt.Errorf("%w: involving repos %v", ErrCyclicDependency, stuck)
	}

	return &DAG{
		Nodes:        nodes,
		ByModule:     byModule,
		ServiceEdges: normalizedEdges,
		TopoOrder:    topoOrder,
		Layers:       layers,
	}, nil
}

// Node returns the RepoNode for repoID.
func (d *DAG) Node(repoID string) (RepoNode, bool) {
	n, ok := d.Nodes[repoID]
	return n, ok
}

// TransitiveDependents returns all direct and indirect downstream repo IDs
// depending on repoID (via either compile or runtime edges), in topological order.
func (d *DAG) TransitiveDependents(repoID string) []string {
	visited := make(map[string]bool)
	queue := append([]string(nil), d.Nodes[repoID].Dependents...)
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		queue = append(queue, d.Nodes[cur].Dependents...)
	}
	var out []string
	for _, id := range d.TopoOrder {
		if visited[id] {
			out = append(out, id)
		}
	}
	return out
}

// TransitiveDeps returns all direct and indirect upstream repo IDs that repoID
// depends on (via either compile or runtime edges), in topological order.
func (d *DAG) TransitiveDeps(repoID string) []string {
	visited := make(map[string]bool)
	queue := append([]string(nil), d.Nodes[repoID].Deps...)
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		queue = append(queue, d.Nodes[cur].Deps...)
	}
	var out []string
	for _, id := range d.TopoOrder {
		if visited[id] {
			out = append(out, id)
		}
	}
	return out
}

// TransitiveCompileDeps returns only go.mod compile-time upstream repo IDs for
// repoID (used to construct minimal GOWORK overlays without mounting unrelated
// runtime peer services).
func (d *DAG) TransitiveCompileDeps(repoID string) []string {
	visited := make(map[string]bool)
	queue := append([]string(nil), d.Nodes[repoID].CompileDeps...)
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		queue = append(queue, d.Nodes[cur].CompileDeps...)
	}
	var out []string
	for _, id := range d.TopoOrder {
		if visited[id] {
			out = append(out, id)
		}
	}
	return out
}

func unionSorted(a, b []string) []string {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make([]string, 0, len(a)+len(b))
	out = append(out, a...)
	out = append(out, b...)
	slices.Sort(out)
	return slices.Compact(out)
}

func parseGoMod(path string) (string, []string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", nil, err
	}
	f, err := modfile.Parse(path, raw, nil)
	if err != nil {
		return "", nil, err
	}
	if f.Module == nil || strings.TrimSpace(f.Module.Mod.Path) == "" {
		return "", nil, errors.New("missing module directive")
	}
	reqs := make([]string, 0, len(f.Require))
	for _, r := range f.Require {
		if r != nil && r.Mod.Path != "" {
			reqs = append(reqs, r.Mod.Path)
		}
	}
	slices.Sort(reqs)
	return f.Module.Mod.Path, slices.Compact(reqs), nil
}

func resolveDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", errors.New("empty directory")
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%q is not a directory", resolved)
	}
	return resolved, nil
}
