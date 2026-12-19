// Package graph provides deterministic cross-repository static analysis for Go
// multi-repo workspaces: go.mod dependency DAG construction, go/types exported
// API signature extraction and diffing, and cross-repo symbol reference impact
// analysis.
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

// ErrCyclicDependency is returned when workspace go.mod requires form a cycle.
var ErrCyclicDependency = errors.New("cyclic repository dependency")

// RepoMode distinguishes externally maintained upstream repos (e.g. human Draft PR)
// from Agent-managed repos.
type RepoMode string

const (
	ModeExternal     RepoMode = "external"
	ModeAgentManaged RepoMode = "agent_managed"
)

// RepoSpec identifies one repository participating in a multi-repo workspace.
type RepoSpec struct {
	ID   string
	Dir  string
	Mode RepoMode
}

// RepoNode is a parsed repository node inside a dependency DAG.
type RepoNode struct {
	ID         string
	Dir        string
	ModulePath string
	Mode       RepoMode
	Requires   []string // all go.mod require module paths
	Deps       []string // upstream repo IDs in this workspace (sorted)
	Dependents []string // downstream repo IDs in this workspace (sorted)
}

// DAG represents the resolved acyclic dependency graph across workspace repos.
type DAG struct {
	Nodes     map[string]RepoNode
	ByModule  map[string]string // module path -> repo ID
	TopoOrder []string          // upstream-first deterministic topological order
	Layers    [][]string        // wavefront layers suitable for parallel execution
}

// BuildDAG parses go.mod in every RepoSpec, connects internal workspace edges,
// validates acyclicity, and computes deterministic topological order and layers.
func BuildDAG(specs []RepoSpec) (*DAG, error) {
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

	// Wire internal workspace dependency edges (downstream -> upstream).
	for id, node := range nodes {
		seenDep := make(map[string]bool)
		for _, reqMod := range node.Requires {
			upID, ok := byModule[reqMod]
			if !ok || upID == id || seenDep[upID] {
				continue
			}
			seenDep[upID] = true
			node.Deps = append(node.Deps, upID)
			up := nodes[upID]
			up.Dependents = append(up.Dependents, id)
			nodes[upID] = up
		}
		slices.Sort(node.Deps)
		nodes[id] = node
	}
	for id, node := range nodes {
		slices.Sort(node.Dependents)
		nodes[id] = node
	}

	// Wavefront Kahn's algorithm for deterministic topological order & layers.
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
		Nodes:     nodes,
		ByModule:  byModule,
		TopoOrder: topoOrder,
		Layers:    layers,
	}, nil
}

// Node returns the RepoNode for repoID.
func (d *DAG) Node(repoID string) (RepoNode, bool) {
	n, ok := d.Nodes[repoID]
	return n, ok
}

// TransitiveDependents returns all direct and indirect downstream repo IDs
// depending on repoID, ordered in topological order.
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
// depends on, ordered in topological order.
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
