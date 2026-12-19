package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/secacy/agent-harness/internal/multirepo/graph"
)

type topologyFile struct {
	ServiceEdges []graph.ServiceEdge `json:"service_edges"`
}

func runMultiRepo(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "analyze" {
		fmt.Fprintln(stderr, "Usage: harness multirepo analyze --repo id=dir [--repo id=dir ...] [--topology topology.json]")
		return 2
	}

	fs := flag.NewFlagSet("multirepo analyze", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var repoFlags multiFlag
	fs.Var(&repoFlags, "repo", "repository entry in id=dir format (repeatable)")
	topoPath := fs.String("topology", "", "optional topology.json declaring runtime service_edges")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if len(repoFlags) == 0 {
		fmt.Fprintln(stderr, "error: at least one --repo id=dir is required")
		return 2
	}

	specs := make([]graph.RepoSpec, 0, len(repoFlags))
	for _, entry := range repoFlags {
		id, dir, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(id) == "" || strings.TrimSpace(dir) == "" {
			fmt.Fprintf(stderr, "error: invalid --repo %q (expected id=dir)\n", entry)
			return 2
		}
		specs = append(specs, graph.RepoSpec{ID: strings.TrimSpace(id), Dir: strings.TrimSpace(dir)})
	}

	var edges []graph.ServiceEdge
	if *topoPath != "" {
		raw, err := os.ReadFile(*topoPath)
		if err != nil {
			fmt.Fprintf(stderr, "error reading topology %s: %v\n", *topoPath, err)
			return 1
		}
		var tf topologyFile
		if err := json.Unmarshal(raw, &tf); err != nil {
			fmt.Fprintf(stderr, "error parsing topology %s: %v\n", *topoPath, err)
			return 1
		}
		edges = tf.ServiceEdges
	}

	dag, err := graph.BuildDAGWithTopology(specs, edges)
	if err != nil {
		fmt.Fprintf(stderr, "error building DAG: %v\n", err)
		return 1
	}

	refs := make(map[string]*graph.RepoReferences)
	for _, id := range dag.TopoOrder {
		if len(dag.Nodes[id].CompileDeps) == 0 {
			continue
		}
		r, err := graph.AnalyzeReferences(ctx, dag, id, true)
		if err != nil {
			fmt.Fprintf(stderr, "error analyzing references for %s: %v\n", id, err)
			return 1
		}
		refs[id] = r
	}

	summary := struct {
		TopoOrder    []string                         `json:"topo_order"`
		Layers       [][]string                       `json:"layers"`
		ServiceEdges []graph.ServiceEdge              `json:"service_edges,omitempty"`
		References   map[string]*graph.RepoReferences `json:"references,omitempty"`
	}{
		TopoOrder:    dag.TopoOrder,
		Layers:       dag.Layers,
		ServiceEdges: dag.ServiceEdges,
		References:   refs,
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(summary); err != nil {
		fmt.Fprintf(stderr, "error encoding output: %v\n", err)
		return 1
	}
	return 0
}

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}
