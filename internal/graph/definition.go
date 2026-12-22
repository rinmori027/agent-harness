package graph

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"reflect"
	"strings"
)

// definition encodes the AST shape, including nil fields and list boundaries.
// Only syntactically significant presence bits survive from token positions.
func definition(info *types.Info, n ast.Node) string {
	return encoder(info, n)(n)
}

func encoder(info *types.Info, n ast.Node) func(ast.Node) string {
	locals := map[types.Object]int{}
	ast.Inspect(n, func(x ast.Node) bool {
		if id, ok := x.(*ast.Ident); ok && id.Name != "_" {
			obj := info.Defs[id]
			if obj != nil && obj.Pkg() != nil && obj.Parent() != obj.Pkg().Scope() {
				switch v := obj.(type) {
				case *types.Var:
					if v.IsField() {
						return true
					}
				case *types.Const:
				default:
					return true
				}
				locals[obj] = len(locals) + 1
			}
		}
		return true
	})
	return func(n ast.Node) string {
		var b strings.Builder
		var encode func(reflect.Value)
		encode = func(v reflect.Value) {
			switch v.Kind() {
			case reflect.Interface, reflect.Pointer:
				if v.IsNil() {
					b.WriteString("nil;")
					return
				}
				if id, ok := v.Interface().(*ast.Ident); ok {
					obj := info.ObjectOf(id)
					if i := locals[obj]; i > 0 {
						fmt.Fprintf(&b, "local%d;", i)
						return
					}
					path := ""
					if obj != nil && obj.Pkg() != nil {
						path = obj.Pkg().Path()
					}
					if p, ok := obj.(*types.PkgName); ok {
						path = p.Imported().Path()
					}
					fmt.Fprintf(&b, "id%q.%q;", path, id.Name)
					return
				}
				encode(v.Elem())
			case reflect.Struct:
				t := v.Type()
				b.WriteString(t.Name() + "{")
				for i := 0; i < v.NumField(); i++ {
					f := t.Field(i)
					if f.Name == "Doc" || f.Name == "Comment" || f.Name == "Obj" {
						continue
					}
					if f.Type == reflect.TypeOf(token.NoPos) {
						if f.Name == "Ellipsis" || f.Name == "Assign" || f.Name == "Lparen" && t.Name() == "GenDecl" {
							fmt.Fprintf(&b, "%t;", v.Field(i).Int() != 0)
						}
						continue
					}
					encode(v.Field(i))
				}
				b.WriteByte('}')
			case reflect.Slice:
				b.WriteByte('[')
				for i := 0; i < v.Len(); i++ {
					encode(v.Index(i))
				}
				b.WriteByte(']')
			default:
				fmt.Fprintf(&b, "%#v;", v.Interface())
			}
		}
		encode(reflect.ValueOf(n))
		return b.String()
	}
}
