package lifecycle_test

// The machine id and hostname the worker sends with every CreateVM of a
// sandbox row (migration 00036): the row's own id and "bx-..." on a first
// boot, a resume on another node and a node-loss move (the same on every
// boot); a new id for a copy; nothing for a row without one. PostgreSQL plus
// nodefakes reached through nodelink; skipped unless BBRAFT_TEST_DATABASE_URL
// is set (dbtest.Open). Helpers carry the machineID prefix.

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

var machineIDHexRE = regexp.MustCompile(`^[0-9a-f]{32}$`)

// machineIDCreatesOf returns the CreateVM requests the node got for the
// sandbox, oldest first.
func machineIDCreatesOf(n *rsmNode, sandboxID string) []*nodev1.CreateVMRequest {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []*nodev1.CreateVMRequest
	for _, req := range n.creates {
		if req.GetSandboxId() == sandboxID {
			out = append(out, req)
		}
	}
	return out
}

// machineIDWant is the identity a request for the row must carry.
func machineIDWant(t *testing.T, sbx db.Sandbox) (machineID, hostname string) {
	t.Helper()
	if !machineIDHexRE.MatchString(sbx.MachineID) {
		t.Fatalf("row %s has machine id %q", sbx.ID, sbx.MachineID)
	}
	return sbx.MachineID, strings.ReplaceAll(sbx.ID, "_", "-")
}

// machineIDCheck fails unless the request carries the row's identity.
func machineIDCheck(t *testing.T, req *nodev1.CreateVMRequest, sbx db.Sandbox) {
	t.Helper()
	machineID, hostname := machineIDWant(t, sbx)
	if req.GetMachineId() != machineID || req.GetHostname() != hostname {
		t.Fatalf("CreateVM of %s sent machine id %q hostname %q, want %q %q",
			sbx.ID, req.GetMachineId(), req.GetHostname(), machineID, hostname)
	}
}

// TestMachineIDFirstBootSendsTheRowsIdentity: the first boot sends the id the
// create stored and the hostname made from the sandbox id.
func TestMachineIDFirstBootSendsTheRowsIdentity(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	sbx := r.bootWithNote(t, "node-a", "x")
	calls := machineIDCreatesOf(r.nodes["node-a"], sbx.ID)
	if len(calls) != 1 {
		t.Fatalf("CreateVM calls = %d, want 1", len(calls))
	}
	machineIDCheck(t, calls[0], sbx)
	if !strings.HasPrefix(calls[0].GetHostname(), "bx-") || strings.Contains(calls[0].GetHostname(), "_") {
		t.Fatalf("hostname %q", calls[0].GetHostname())
	}
}

// TestMachineIDNullRowSendsNothing: a sandbox from before Phase 5 (NULL id)
// boots with an empty machine id and hostname and keeps its disk's own.
func TestMachineIDNullRowSendsNothing(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "old", NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	rsmExec(t, r, `UPDATE sandboxes SET machine_id = NULL WHERE id = $1`, res.Sandbox.ID)
	if !mustProcess(t, r.w) {
		t.Fatal("provision job not claimed")
	}
	calls := machineIDCreatesOf(r.nodes["node-a"], res.Sandbox.ID)
	if len(calls) != 1 {
		t.Fatalf("CreateVM calls = %d, want 1", len(calls))
	}
	if calls[0].GetMachineId() != "" || calls[0].GetHostname() != "" {
		t.Fatalf("sent machine id %q hostname %q, want both empty", calls[0].GetMachineId(), calls[0].GetHostname())
	}
	if got := r.sandbox(t, r.own, res.Sandbox.ID); got.State != db.StateReady || got.MachineID != "" {
		t.Fatalf("state %s machine id %q", got.State, got.MachineID)
	}
}

// TestMachineIDResumeElsewhereKeepsTheIdentity: a resume on another node sends
// the id and hostname the first boot sent.
func TestMachineIDResumeElsewhereKeepsTheIdentity(t *testing.T) {
	r := newRsmEnv(t, "node-a", "node-b")
	sbx := r.bootWithNote(t, "node-a", "x")
	r.stop(t, sbx.ID)
	r.fill(t, "node-a")
	r.resume(t, sbx.ID)
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); derefString(got.NodeID) != "node-b" || got.State != db.StateReady {
		t.Fatalf("after the resume: %s on %v", got.State, got.NodeID)
	}
	first := machineIDCreatesOf(r.nodes["node-a"], sbx.ID)
	moved := machineIDCreatesOf(r.nodes["node-b"], sbx.ID)
	if len(first) != 1 || len(moved) != 1 {
		t.Fatalf("CreateVM calls: node-a %d, node-b %d, want 1 each", len(first), len(moved))
	}
	machineIDCheck(t, first[0], sbx)
	machineIDCheck(t, moved[0], sbx)
}

// TestMachineIDNodeLossMoveKeepsTheIdentity: the move off a lost node sends
// the same id and hostname to the new node.
func TestMachineIDNodeLossMoveKeepsTheIdentity(t *testing.T) {
	r := newRsmEnv(t, "node-a", "node-b")
	w := nlWorker(t, r, nlGrace, nil)
	sbx := r.bootWithNote(t, "node-a", "x")
	nlGeneration(t, r, sbx)
	r.nodes["node-a"].disconnect(t)
	nlUp(t, r, "node-b")
	nlDown(t, r, "node-a", time.Hour)
	w.ReapOnce(t.Context())
	if !mustProcess(t, w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); derefString(got.NodeID) != "node-b" || got.State != db.StateReady {
		t.Fatalf("after the move: %s on %v", got.State, got.NodeID)
	}
	moved := machineIDCreatesOf(r.nodes["node-b"], sbx.ID)
	if len(moved) != 1 {
		t.Fatalf("node-b CreateVM calls = %d, want 1", len(moved))
	}
	machineIDCheck(t, moved[0], sbx)
}

// TestMachineIDRestoreCopyGetsANewIdentity: a sandbox created from a
// generation of another is a new machine: its own id and hostname, not the
// source's.
func TestMachineIDRestoreCopyGetsANewIdentity(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	src := r.bootWithNote(t, "node-a", "x")
	gen := nlGeneration(t, r, src)
	res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "copy", NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 3,
		FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("provision job not claimed")
	}
	copied := r.sandbox(t, r.own, res.Sandbox.ID)
	calls := machineIDCreatesOf(r.nodes["node-a"], copied.ID)
	if len(calls) != 1 {
		t.Fatalf("CreateVM calls = %d, want 1", len(calls))
	}
	machineIDCheck(t, calls[0], copied)
	if copied.MachineID == src.MachineID || calls[0].GetHostname() == strings.ReplaceAll(src.ID, "_", "-") {
		t.Fatalf("the copy carries the source's identity: %q", copied.MachineID)
	}
}
