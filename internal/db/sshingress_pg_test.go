package db_test

// The SSH ingress in the list of due access: a running sandbox whose node shows
// its SSH ingress otherwise than its wallet says. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.

import (
	"slices"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestAccessDueSSHIngress: AccessDue lists a running sandbox of a suspended
// account whose VM is open and one of any other account whose VM is closed, and
// neither of the two that agree. A node without SetSSHIngress is never due for
// it.
func TestAccessDueSSHIngress(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 262144, DiskGiB: 2000})
	gone, kept := owner(t, s), owner(t, s)
	goneOpen := phase1CreateReady(t, s, gone, db.CreateSandboxParams{})
	goneClosed := phase1CreateReady(t, s, gone, db.CreateSandboxParams{})
	keptOpen := phase1CreateReady(t, s, kept, db.CreateSandboxParams{})
	keptClosed := phase1CreateReady(t, s, kept, db.CreateSandboxParams{})
	if _, err := s.SetSuspended(t.Context(), gone, true); err != nil {
		t.Fatal(err)
	}
	nodeID := *goneOpen.NodeID
	for _, sbx := range []db.Sandbox{goneClosed, keptOpen, keptClosed} {
		if sbx.NodeID == nil || *sbx.NodeID != nodeID {
			t.Fatalf("control: the sandboxes are on more than one node")
		}
	}
	closed := []string{goneClosed.ID, keptClosed.ID}

	ids := func(sshIngress bool, closed []string) []string {
		t.Helper()
		due, err := s.AccessDue(t.Context(), nodeID, false, sshIngress, closed)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, sbx := range due {
			out = append(out, sbx.ID)
		}
		slices.Sort(out)
		return out
	}
	want := []string{goneOpen.ID, keptClosed.ID}
	slices.Sort(want)
	if got := ids(true, closed); !slices.Equal(got, want) {
		t.Errorf("due %v, want the suspended account's open VM and the other's closed one %v", got, want)
	}
	if got := ids(false, closed); len(got) != 0 {
		t.Errorf("due %v on a node without SetSSHIngress, want none", got)
	}
	both := []string{goneOpen.ID, goneClosed.ID}
	slices.Sort(both)
	if got := ids(true, nil); !slices.Equal(got, both) {
		t.Errorf("due %v with no closed VM, want both of the suspended account %v", got, both)
	}
}
