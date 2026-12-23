package db_test

// Every writer of the outcome of a stop (a sandbox archived, or failed to error)
// must hold the account's retention row first and end with the zero-data-
// retention check. This test reads the package's source (no database) and lists
// the functions that write sandboxes.state = 'archived', 'error' or a state
// parameter, so a new path cannot skip db.holdRetentionTx and
// db.acceptZDRDeletionIfOnTx: it fails until the path has both, or is added
// here.

import (
	"cmp"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// zdrArchiveWriters is the set of functions that write the archived state of a
// sandbox, today. A function missing here that writes it fails the test, and
// so does a function here that no longer does.
var zdrArchiveWriters = []string{
	"FailLostSandbox",
	"FinalizeSandboxResumeElsewhereFailure",
	"FinalizeSandboxResumeFailure",
	"FinalizeSandboxResumeMissingDisk",
	"FinalizeSandboxStop",
	"FinalizeSandboxStopMissingDisk",
	"TransitionSandbox",
	"TransitionSandboxJob",
	"detachLostTx",
}

// zdrDeferred are the unexported transaction helpers whose callers make the
// call instead (the helper does not hold the account's lock order itself).
var zdrDeferred = map[string]bool{"detachLostTx": true}

var (
	zdrUpdateSandboxes = regexp.MustCompile(`(?is)\bUPDATE\s+sandboxes\b`)
	zdrStateAssign     = regexp.MustCompile(`(?is)\bstate\s*=\s*('archived'|'error'|\$\d+)\s*,`)
)

// zdrFuncs maps every function and method of the db package's non-test files to
// its declaration.
func zdrFuncs(t *testing.T) map[string]*ast.FuncDecl {
	t.Helper()
	fset := token.NewFileSet()
	// BBRAFT_ZDR_SOURCE_DIR names a copy of the package's sources: the
	// mutation controls (~/.cache/bamboo-raft/p4-b/p19-mut) point it at a
	// mutated copy, since an overlay changes what is compiled, not what is read.
	dir := cmp.Or(os.Getenv("BBRAFT_ZDR_SOURCE_DIR"), ".")
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*ast.FuncDecl{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(fset, name, src, 0)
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

// zdrLiterals returns the string literals of a function body, joined.
func zdrLiterals(fn *ast.FuncDecl) string {
	var b strings.Builder
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			if s, err := strconv.Unquote(lit.Value); err == nil {
				b.WriteString(s)
				b.WriteByte('\n')
			}
		}
		return true
	})
	return b.String()
}

// zdrCalls reports whether fn calls a function or method named name.
func zdrCalls(fn *ast.FuncDecl, name string) bool {
	found := false
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch f := call.Fun.(type) {
		case *ast.Ident:
			found = found || f.Name == name
		case *ast.SelectorExpr:
			found = found || f.Sel.Name == name
		}
		return true
	})
	return found
}

// TestEveryStopWriterChecksZeroDataRetention: see the file comment. Where
// the helper must be added: as the last write of the transaction that sets the
// sandbox archived, `sbx, err = s.acceptZDRDeletionIfOnTx(ctx, tx, sbx)`.
func TestEveryStopWriterChecksZeroDataRetention(t *testing.T) {
	funcs := zdrFuncs(t)
	var found []string
	for name, fn := range funcs {
		lits := zdrLiterals(fn)
		if zdrUpdateSandboxes.MatchString(lits) && zdrStateAssign.MatchString(lits) {
			found = append(found, name)
		}
	}
	slices.Sort(found)
	if !slices.Equal(found, zdrArchiveWriters) {
		t.Fatalf("the functions that write sandboxes.state are %v, the list of this test is %v: a new writer of the archived "+
			"state must call acceptZDRDeletionIfOnTx as the last write of its transaction, then be listed here", found, zdrArchiveWriters)
	}
	for _, name := range found {
		if zdrDeferred[name] {
			var callers []string
			for caller, fn := range funcs {
				if caller != name && zdrCalls(fn, name) {
					callers = append(callers, caller)
				}
			}
			if len(callers) == 0 {
				t.Errorf("%s has no caller", name)
			}
			for _, caller := range callers {
				if !zdrCalls(funcs[caller], "acceptZDRDeletionIfOnTx") {
					t.Errorf("%s calls %s, which archives a sandbox, without acceptZDRDeletionIfOnTx", caller, name)
				}
			}
			continue
		}
		if !zdrCalls(funcs[name], "acceptZDRDeletionIfOnTx") {
			t.Errorf("%s ends a stop without acceptZDRDeletionIfOnTx", name)
		}
	}
	// The helper's own callers are exactly the writers (and the callers of the
	// deferred ones): nothing calls it for no reason.
	var users []string
	for name, fn := range funcs {
		if name != "acceptZDRDeletionIfOnTx" && zdrCalls(fn, "acceptZDRDeletionIfOnTx") {
			users = append(users, name)
		}
	}
	slices.Sort(users)
	want := slices.Sorted(maps.Keys(map[string]bool{
		"FailLostSandbox": true, "FinalizeSandboxResumeElsewhereFailure": true, "FinalizeSandboxResumeFailure": true,
		"FinalizeSandboxStop": true, "TransitionSandbox": true, "TransitionSandboxJob": true,
		"FinishLostStop": true, "EvictLostDisk": true,
		"FinalizeSandboxResumeMissingDisk": true, "FinalizeSandboxStopMissingDisk": true,
	}))
	if !slices.Equal(users, want) {
		t.Fatalf("acceptZDRDeletionIfOnTx is called by %v, want %v", users, want)
	}
}

// zdrFirstHold reports whether the first statement of the function literal that
// fn passes to runTx contains a call to holdRetentionTx.
func zdrFirstHold(fn *ast.FuncDecl) bool {
	ok := false
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, isCall := n.(*ast.CallExpr)
		if !isCall {
			return true
		}
		sel, isSel := call.Fun.(*ast.SelectorExpr)
		if !isSel || sel.Sel.Name != "runTx" {
			return true
		}
		for _, arg := range call.Args {
			lit, isLit := arg.(*ast.FuncLit)
			if !isLit || len(lit.Body.List) == 0 {
				continue
			}
			found := false
			ast.Inspect(lit.Body.List[0], func(m ast.Node) bool {
				if c, isC := m.(*ast.CallExpr); isC {
					if id, isID := c.Fun.(*ast.Ident); isID && id.Name == "holdRetentionTx" {
						found = true
					}
				}
				return true
			})
			ok = ok || found
		}
		return true
	})
	return ok
}

// TestStopWritersHoldTheRetentionRowFirst: the account's retention row is the
// FIRST lock of every transaction that holds it (see lockRetentionTx), which
// keeps it out of any lock cycle with a change waiting for it. For each writer
// of a stop's outcome the first statement of its transaction takes it; the
// callers of the unexported helpers do it for them.
func TestStopWritersHoldTheRetentionRowFirst(t *testing.T) {
	funcs := zdrFuncs(t)
	for name, fn := range funcs {
		if name == "acceptZDRDeletionIfOnTx" || !zdrCalls(fn, "acceptZDRDeletionIfOnTx") {
			continue
		}
		if !zdrFirstHold(fn) {
			t.Errorf("%s calls acceptZDRDeletionIfOnTx but its transaction does not begin with holdRetentionTx", name)
		}
	}
	// The memory snapshot decisions read the row too (B6F): the suspend
	// accept and both resume accepts take it first, so a ZDR change (whose
	// erase hook runs inside SetRetention's transaction) and an accept never
	// wait for each other in opposite order.
	for _, helper := range []string{"memoryAllowedTx", "resumeMemoryTx"} {
		callers := 0
		for name, fn := range funcs {
			if name == helper || !zdrCalls(fn, helper) {
				continue
			}
			callers++
			if !zdrFirstHold(fn) {
				t.Errorf("%s calls %s but its transaction does not begin with holdRetentionTx", name, helper)
			}
		}
		if callers == 0 {
			t.Errorf("no caller of %s found: the check above checked nothing", helper)
		}
	}
	// And nothing else locks the row after another lock: the only callers of
	// lockRetentionTx are holdRetentionTx and AcceptZDRDeletion (which takes it
	// before its sandbox).
	for name, fn := range funcs {
		if zdrCalls(fn, "lockRetentionTx") && name != "holdRetentionTx" && name != "AcceptZDRDeletion" {
			t.Errorf("%s locks the retention row: only holdRetentionTx and AcceptZDRDeletion may", name)
		}
	}
}
