package db_test

// Every erase of a memory snapshot goes through eraseMemoryTx (plan S4), and
// every rule of design §2.5 that the store owns calls it in the transaction
// of its event with its own selector and reason. This test reads the
// package's source (no database), as TestEveryStopWriterChecksZeroDataRetention
// does, lists every call of eraseMemoryTx with the function that makes it,
// the selector's constructor and the reason, and compares the list with the
// table below: a hook that stops calling it fails, and so does a new caller
// that is not in the table. Whether each hook erases the right rows is the
// matter of its Postgres test (memory_erase_pg_test.go); the lead's mutation
// controls point BBRAFT_ZDR_SOURCE_DIR at a copy with one hook removed.

import (
	"go/ast"
	"go/types"
	"slices"
	"strings"
	"testing"
)

// memEraseHook is one call of eraseMemoryTx: the function that makes it, the
// selector's constructor (empty for a selector built in place) and the
// reason expression.
type memEraseHook struct {
	fn, selector, reason string
}

// memEraseHooks is every call of eraseMemoryTx, by design §2.5 row.
var memEraseHooks = []memEraseHook{
	// Environment deleted: any version of it.
	{"DeleteEnvironmentAs", "MemoryOfEnvironment", "MemoryRefusedEnvironmentDeleted"},
	// Git credential deleted: the account's rows with git access.
	{"DeleteGitCredential", "MemoryOfOwnerWithGitAccess", "MemoryRefusedGitCredentialDeleted"},
	// upgrade of a stopped sandbox.
	{"moveStoppedTx", "MemoryOfSandbox", "MemoryRefusedEnvironment"},
	// Zero data retention turned on.
	{"SetRetention", "MemoryOfCreator", "MemoryRefusedNotAllowed"},
	// Data expiry and stopped retention.
	{"AcceptDataExpiry", "MemoryOfSandbox", "MemoryRefusedExpired"},
	{"AcceptStoppedRetentionDeletion", "MemoryOfSandbox", "MemoryRefusedExpired"},
	// Disk evicted: disk pressure and rebalance (one writer), a lost node.
	{"EvictSandboxDisk", "MemoryOfSandbox", "MemoryRefusedEvicted"},
	{"EvictLostDisk", "MemoryOfSandbox", "MemoryRefusedEvicted"},
	{"FinishLostStop", "MemoryOfSandbox", "MemoryRefusedEvicted"},
	// Moved to another node, node forgotten.
	{"MoveLostSandbox", "MemoryOfSandbox", "MemoryRefusedElsewhere"},
	{"ForgetNode", "MemoryOfNode", "MemoryRefusedNodeGone"},
	// The node's key changed (inventory writer).
	{"UpsertNodeInfo", "MemoryOfNodeOtherKey", "MemoryRefusedVersion"},
	// ... or the node reports the feature off and holds nothing (B13).
	{"UpsertNodeInfo", "MemoryOfNode", "MemoryRefusedNodeDisabled"},
	// The owner's erase through the API (B7).
	{"EraseSandboxMemory", "MemoryOfSandbox", "MemoryRefusedErased"},
	// Who may use the sandbox changed (Phase 7).
	{"ShareSandbox", "MemoryOfSandbox", "MemoryRefusedSharing"},
	{"UnshareSandbox", "MemoryOfSandbox", "MemoryRefusedSharing"},
	// A refusal of a suspend or a resume (B6): its caller's reason.
	{"refuseMemoryTx", "", "reason"},
	// The lifecycle role's rules (72 h expiry, stale rows, reconcile against
	// ListVMs) and their own selectors: their callers are listed in
	// internal/lifecycle (TestMemEraseLifecycleHooks).
	{"EraseMemory", "", "reason"},
}

// memEraseNotHooks are the writers of a row of design §2.5 that call no erase,
// and why. The test checks that they don't: a call there is a new rule and
// belongs in memEraseHooks.
var memEraseNotHooks = map[string]string{
	"AcceptRecover": "recover is a ResetVM of a ready-ish sandbox on its own node; it never boots elsewhere, " +
		"and a ready-ish sandbox holds no row (ConsumeMemory runs before FinalizeSandboxResume)",
	"FailLostSandbox": "a ready-ish sandbox (no row) archived with its disk kept on the lost node, where it resumes",
	"movePinTx":       "the upgrade of a ready-ish sandbox (no row); a stopped one goes through moveStoppedTx",
}

// memEraseCallee is the name a call expression calls, "" when it is not a
// plain or selector call.
func memEraseCallee(call *ast.CallExpr) string {
	switch f := call.Fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return f.Sel.Name
	}
	return ""
}

// TestEveryMemoryEraseRuleCallsErase: see the file comment.
func TestEveryMemoryEraseRuleCallsErase(t *testing.T) {
	funcs := zdrFuncs(t)
	var found []memEraseHook
	for name, fn := range funcs {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || memEraseCallee(call) != "eraseMemoryTx" {
				return true
			}
			if len(call.Args) != 4 {
				t.Errorf("%s calls eraseMemoryTx with %d arguments", name, len(call.Args))
				return true
			}
			h := memEraseHook{fn: name, reason: types.ExprString(call.Args[3])}
			if sel, ok := call.Args[2].(*ast.CallExpr); ok {
				h.selector = memEraseCallee(sel)
			}
			found = append(found, h)
			return true
		})
	}
	byFn := func(a, b memEraseHook) int {
		return strings.Compare(a.fn+"\x00"+a.selector+"\x00"+a.reason, b.fn+"\x00"+b.selector+"\x00"+b.reason)
	}
	slices.SortFunc(found, byFn)
	want := slices.Clone(memEraseHooks)
	slices.SortFunc(want, byFn)
	for _, h := range want {
		if !slices.Contains(found, h) {
			t.Errorf("%s no longer calls eraseMemoryTx(%s(...), %s): the rule of design §2.5 is gone", h.fn, h.selector, h.reason)
		}
	}
	for _, h := range found {
		if !slices.Contains(want, h) {
			t.Errorf("%s calls eraseMemoryTx(%s(...), %s), which this test does not list: add it to memEraseHooks "+
				"with its design §2.5 row, and a Postgres test", h.fn, h.selector, h.reason)
		}
	}
	for name, why := range memEraseNotHooks {
		fn, ok := funcs[name]
		if !ok {
			t.Errorf("%s is gone: update memEraseNotHooks (%s)", name, why)
			continue
		}
		for _, erase := range []string{"eraseMemoryTx", "refuseMemoryTx", "EraseMemory"} {
			if zdrCalls(fn, erase) {
				t.Errorf("%s calls %s, but is listed as not a hook because %s", name, erase, why)
			}
		}
	}
	// No second delete path: only the erase, the resume's consume (the
	// node erased the file at its StartVM) and the renewal of a suspend's
	// key (B12: the old row goes with a drop job of its own, and the suspend
	// goes on with a new row, so it is no refusal) delete key rows.
	var deleters []string
	for name, fn := range funcs {
		if strings.Contains(strings.ToUpper(zdrLiterals(fn)), "DELETE FROM MEMORY_SNAPSHOTS") {
			deleters = append(deleters, name)
		}
	}
	slices.Sort(deleters)
	if want := []string{"ConsumeMemory", "RenewMemoryKey", "eraseMemoryTx"}; !slices.Equal(deleters, want) {
		t.Errorf("memory_snapshots rows are deleted by %v, want only %v", deleters, want)
	}
}
