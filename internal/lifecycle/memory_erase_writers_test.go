package lifecycle_test

// The erase rules this role runs (design §2.5: the 72 h expiry, the stale
// rows, the reconcile against ListVMs) each call the store's one erase,
// Store.EraseMemory, with their own selector and reason, and run from the
// loops that already run. This test reads the package's source (no
// database), as the store's TestEveryMemoryEraseRuleCallsErase does, and fails
// when a rule stops calling it or stops being called. What each rule erases
// is the matter of memory_erase_integration_test.go.

import (
	"cmp"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// memEraseLCFuncs maps every function and method of the package's non-test
// files to its declaration. BBRAFT_ERASE_SOURCE_DIR names a mutated copy
// (the lead's mutation controls).
func memEraseLCFuncs(t *testing.T) map[string]*ast.FuncDecl {
	t.Helper()
	dir := cmp.Or(os.Getenv("BBRAFT_ERASE_SOURCE_DIR"), ".")
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	out := map[string]*ast.FuncDecl{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
				out[fn.Name.Name] = fn
			}
		}
	}
	return out
}

// memEraseLCCalls lists the calls fn makes to a function or method named
// name.
func memEraseLCCalls(fn *ast.FuncDecl, name string) []*ast.CallExpr {
	var out []*ast.CallExpr
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch f := call.Fun.(type) {
		case *ast.Ident:
			if f.Name == name {
				out = append(out, call)
			}
		case *ast.SelectorExpr:
			if f.Sel.Name == name {
				out = append(out, call)
			}
		}
		return true
	})
	return out
}

// TestMemEraseLifecycleHooks: see the file comment.
func TestMemEraseLifecycleHooks(t *testing.T) {
	funcs := memEraseLCFuncs(t)
	// The rule → the selector it erases with and the reason.
	hooks := map[string][2]string{
		"reapMemoryExpiry": {"db.MemoryExpiredBefore", "db.MemoryRefusedExpired"},
		"reapStaleMemory":  {"db.MemoryStale", "db.MemoryRefusedInterrupted"},
		"reconcileMemory":  {"db.MemoryKeptByID", "reason"},
		// The memory step of a sandbox deletion (deletion_memory.go).
		"eraseMemoryOfDeleted": {"db.MemoryOfSandbox", "db.MemoryRefusedDeleted"},
	}
	var callers []string
	for name, fn := range funcs {
		for _, call := range memEraseLCCalls(fn, "EraseMemory") {
			callers = append(callers, name)
			want, ok := hooks[name]
			if !ok || len(call.Args) != 3 {
				continue
			}
			sel := ""
			if c, ok := call.Args[1].(*ast.CallExpr); ok {
				sel = types.ExprString(c.Fun)
			}
			if got := [2]string{sel, types.ExprString(call.Args[2])}; got != want {
				t.Errorf("%s erases with %v, want %v", name, got, want)
			}
		}
	}
	slices.Sort(callers)
	want := []string{"eraseMemoryOfDeleted", "reapMemoryExpiry", "reapStaleMemory", "reconcileMemory"}
	if !slices.Equal(callers, want) {
		t.Errorf("EraseMemory is called by %v, want exactly %v (one call each)", callers, want)
	}
	// And each rule runs from a loop that runs.
	for _, c := range []struct{ caller, callee string }{
		{"ReapOnce", "reapMemoryExpiry"},
		{"ReapOnce", "reapStaleMemory"},
		{"reconcileNodeVMs", "reconcileMemory"},
		{"reconcileNodeVMs", "KeptMemoryOnNode"},
	} {
		fn, ok := funcs[c.caller]
		if !ok || len(memEraseLCCalls(fn, c.callee)) == 0 {
			t.Errorf("%s does not call %s: the erase rule never runs", c.caller, c.callee)
		}
	}
}
