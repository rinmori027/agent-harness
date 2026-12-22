package graph

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"slices"
)

// Statement locates the entry point of an executable statement. Columns
// distinguish branches that share a line.
type Statement struct {
	Hash         string
	Line, Column int
}

func statements(fs *token.FileSet, info *types.Info, d *ast.FuncDecl) []Statement {
	if d.Body == nil {
		return nil
	}
	encode := encoder(info, d)
	var out []Statement
	ast.Inspect(d.Body, func(n ast.Node) bool {
		s, ok := n.(ast.Stmt)
		if !ok {
			return true
		}
		var header ast.Node = s
		switch x := s.(type) {
		case *ast.BlockStmt, *ast.EmptyStmt, *ast.LabeledStmt, *ast.CommClause, *ast.CaseClause, *ast.SelectStmt:
			return true
		case *ast.IfStmt:
			header = x.Cond
		case *ast.ForStmt:
			header = x.Cond
		case *ast.RangeStmt:
			y := *x
			y.Body = nil
			header = &y
		case *ast.SwitchStmt:
			header = x.Tag
		case *ast.TypeSwitchStmt:
			return true
		}
		if header != nil {
			pos := fs.PositionFor(s.Pos(), false)
			out = append(out, Statement{Hash: hashString(fmt.Sprintf("%T", s), encode(header)), Line: pos.Line, Column: pos.Column})
		}
		return true
	})
	return out
}

// ChangedStatements returns stable targets in the new definition. A deletion
// or an ambiguous alignment cannot establish execution of the old behavior.
func ChangedStatements(old, cur *BehaviorSymbol) []string {
	if !cur.IsFunc() || cur.Kind == "init" {
		return nil
	}
	var a []Statement
	if old != nil {
		a = old.Statements
	}
	b := cur.Statements
	if len(a) > len(b) {
		return nil
	}
	// Match unchanged statements between separate edits. Bound the table for
	// generated functions and defer to review if the alignment is ambiguous.
	const maxCells = 1 << 20
	width := len(b) + 1
	if len(a)+1 > maxCells/width {
		return nil
	}
	lcs := make([]int, (len(a)+1)*width)
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			k := i*width + j
			if a[i].Hash == b[j].Hash {
				lcs[k] = 1 + lcs[k+width+1]
			} else {
				lcs[k] = max(lcs[k+width], lcs[k+1])
			}
		}
	}
	var out []string
	i, j, oldStart, newStart := 0, 0, 0, 0
	for i < len(a) && j < len(b) {
		k := i*width + j
		if a[i].Hash == b[j].Hash {
			if lcs[k] == lcs[k+1] || lcs[k] == lcs[k+width] || i-oldStart > j-newStart {
				return nil
			}
			i++
			j++
			oldStart, newStart = i, j
		} else if lcs[k+width] >= lcs[k+1] {
			i++
		} else {
			out = append(out, cur.StatementKey(j))
			j++
		}
	}
	if len(a)-oldStart > len(b)-newStart {
		return nil
	}
	for ; j < len(b); j++ {
		out = append(out, cur.StatementKey(j))
	}
	slices.Sort(out)
	return out
}

func (s *BehaviorSymbol) StatementKey(i int) string { return fmt.Sprintf("%s#%s#%d", s.Key, s.Hash, i) }
