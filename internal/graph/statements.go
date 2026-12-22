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
	start := 0
	for start < len(a) && a[start].Hash == b[start].Hash {
		start++
	}
	end := len(b)
	for end > start+len(b)-len(a) && a[end-1-(len(b)-len(a))].Hash == b[end-1].Hash {
		end--
	}
	var out []string
	for i := start; i < end; i++ {
		if len(a) == len(b) && a[i].Hash == b[i].Hash {
			continue
		}
		out = append(out, cur.StatementKey(i))
	}
	slices.Sort(out)
	return out
}

func (s *BehaviorSymbol) StatementKey(i int) string { return fmt.Sprintf("%s#%s#%d", s.Key, s.Hash, i) }
