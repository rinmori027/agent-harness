package runtime

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// ContextEstimate is a planning heuristic, not a provider token count.
type ContextEstimate struct {
	Files     int `json:"files"`
	Source    int `json:"source_tokens"`
	Contract  int `json:"contract_tokens"`
	CallSites int `json:"call_site_tokens"`
}

func (e ContextEstimate) Tokens() int { return e.Source + e.Contract + e.CallSites }

func estimateContexts(in planInput, agents []string) (map[string]ContextEstimate, error) {
	estimates := map[string]ContextEstimate{}
	// Budget one token per three source bytes, plus path and message overhead.
	tokens := func(n int) int { return (n + 2) / 3 }
	scan := func(root string) (ContextEstimate, error) {
		var e ContextEstimate
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == ".git" || d.Name() == "vendor" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || d.Type()&os.ModeSymlink != 0 {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			e.Files++
			e.Source += tokens(len(data)+len(d.Name())) + 16
			// Reserve space for injected file, line and symbol per selector.
			file, parseErr := parser.ParseFile(token.NewFileSet(), path, data, parser.SkipObjectResolution)
			if parseErr != nil {
				// Incomplete migrations may still contain invalid syntax.
				e.CallSites += 24 * bytes.Count(data, []byte("."))
				return nil
			}
			ast.Inspect(file, func(node ast.Node) bool {
				if _, ok := node.(*ast.SelectorExpr); ok {
					e.CallSites += 24
				}
				return true
			})
			return nil
		})
		return e, err
	}
	contracts := map[string]int{}
	for _, r := range in.Sources {
		contracts[r.ID] = tokens(len(r.MigrationGuide))
		if r.TargetDir != "" {
			e, err := scan(r.TargetDir)
			if err != nil {
				return nil, err
			}
			contracts[r.ID] += e.Source
		}
	}
	for _, id := range agents {
		e, err := scan(in.DAG.Nodes[id].Dir)
		if err != nil {
			return nil, fmt.Errorf("estimate %s: %w", id, err)
		}
		for _, up := range in.DAG.TransitiveDeps(id) {
			e.Contract += contracts[up] + 64
		}
		estimates[id] = e
	}
	return estimates, nil
}

func unitTokens(costs map[string]ContextEstimate, ids []string) int {
	n := 0
	for _, id := range ids {
		n += costs[id].Tokens()
	}
	return n
}
