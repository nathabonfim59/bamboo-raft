package db_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// TestAIPlaceholderComparedInConstantTime: the store compares a placeholder's
// digest with crypto/subtle only. A timing difference cannot be measured in a
// test, so the source is read: every function of ai_placeholders.go that
// compares a digest calls subtle.ConstantTimeCompare, and no comparison there
// uses bytes.Equal, bytes.Compare, == or != on a hash or a sum.
func TestAIPlaceholderComparedInConstantTime(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "ai_placeholders.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	digest := func(e ast.Expr) bool {
		var found bool
		ast.Inspect(e, func(n ast.Node) bool {
			// The result of a function call (subtle.ConstantTimeCompare
			// among them) is not a digest; a conversion such as string(sum)
			// is.
			if call, ok := n.(*ast.CallExpr); ok {
				if _, ok := call.Fun.(*ast.SelectorExpr); ok {
					return false
				}
			}
			if id, ok := n.(*ast.Ident); ok {
				switch id.Name {
				case "sum", "stored", "hash":
					found = true
				}
			}
			return true
		})
		return found
	}
	constant := map[string]int{}
	ast.Inspect(file, func(n ast.Node) bool {
		fn, ok := n.(*ast.FuncDecl)
		if !ok {
			return true
		}
		ast.Inspect(fn, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				sel, ok := x.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg, _ := sel.X.(*ast.Ident)
				if pkg == nil {
					return true
				}
				switch name := pkg.Name + "." + sel.Sel.Name; name {
				case "subtle.ConstantTimeCompare":
					constant[fn.Name.Name]++
				case "bytes.Equal", "bytes.Compare", "slices.Equal", "reflect.DeepEqual":
					t.Errorf("%s: %s compares in %s", fset.Position(x.Pos()), name, fn.Name.Name)
				}
			case *ast.BinaryExpr:
				if (x.Op == token.EQL || x.Op == token.NEQ) && (digest(x.X) || digest(x.Y)) {
					t.Errorf("%s: %s on a digest in %s", fset.Position(x.Pos()), x.Op, fn.Name.Name)
				}
			}
			return true
		})
		return false
	})
	for _, fn := range []string{"AIPlaceholder", "proxyVariables"} {
		if constant[fn] == 0 {
			t.Errorf("%s compares no digest with subtle.ConstantTimeCompare", fn)
		}
	}
}
