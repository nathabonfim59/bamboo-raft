package db_test

// The erase rules of memory snapshots (design §2.5, Phase 5 B8) on real
// PostgreSQL: every event the server owns erases the snapshots it concerns
// in its own transaction, through the one erase (key row gone, one
// sandbox.memory_drop job naming the memory id and its node, the reason
// recorded during erase), and leaves the others. Every row is made through
// the real suspend path (AcceptSandboxSuspend, MarkMemoryKept, the stop's
// finalize). Gated by BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers
// carry the memErase prefix.

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// memEraseNode registers a node with the memory feature and the key id keyID
// (no key when keyID is empty), seen now.
func memEraseNode(t *testing.T, s *db.Store, nodeID, keyID string) {
	t.Helper()
	info := db.NodeInfo{
		ID: nodeID, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 65536}, DiskFreeGiB: 1000, SeenAt: time.Now(),
		Features: []string{db.FeatureMemorySnapshots},
	}
	if keyID != "" {
		info.MemoryKeyPublic, info.MemoryKeyID = make([]byte, 32), keyID
	}
	if err := s.UpsertNodeInfo(t.Context(), info); err != nil {
		t.Fatal(err)
	}
}

// memEraseStore is a store with node-a and node-b, both able to keep memory
// under key-1, and an account.
func memEraseStore(t *testing.T) (*db.Store, uuid.UUID) {
	t.Helper()
	s := dbtestOpen(t)
	memEraseNode(t, s, "node-a", "key-1")
	memEraseNode(t, s, "node-b", "key-1")
	return s, owner(t, s)
}

// memEraseReady creates a ready sandbox of own on nodeID.
func memEraseReady(t *testing.T, s *db.Store, own uuid.UUID, nodeID string) db.Sandbox {
	t.Helper()
	return phase1CreateReady(t, s, own, db.CreateSandboxParams{NodeID: nodeID})
}

// memErasePin pins the sandbox to the latest version of a new environment of
// own named name, with git access or without, and returns the environment.
func memErasePin(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, name string, git bool) db.Environment {
	t.Helper()
	env, err := s.CreateEnvironment(t.Context(), own, name)
	if err != nil {
		t.Fatalf("create environment %s: %v", name, err)
	}
	v, err := s.ChangeEnvironment(t.Context(), own, env.ID, func(c *environments.Config) error {
		c.PassGithub, c.SafeForThirdParties = git, false
		return nil
	})
	if err != nil {
		t.Fatalf("environment %s version: %v", name, err)
	}
	rsmExec(t, s, `UPDATE sandboxes SET environment_version_id = $2 WHERE id = $1`, sandboxID, v.ID)
	return env
}

// memEraseAccept accepts a suspend of a ready sandbox and returns its stop
// and the pending row's id.
func memEraseAccept(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) (db.StopOperation, db.Sandbox, string) {
	t.Helper()
	op, archiving, _, created, err := s.AcceptSandboxSuspend(t.Context(), own, sandboxID, false,
		db.MemorySettings{Enabled: true, Expiry: 72 * time.Hour})
	if err != nil || !created {
		t.Fatalf("accept suspend: created %v (%v)", created, err)
	}
	row, ok, err := s.MemoryOf(t.Context(), own, sandboxID)
	if err != nil || !ok {
		t.Fatalf("no row after the suspend (%v)", err)
	}
	return op, archiving, row.MemoryID
}

// memEraseKept suspends a ready sandbox through the real path: the accept,
// the node's confirmation (kept) and the stop's finalize. It returns the
// archived sandbox, its stop and the kept row's memory id.
func memEraseKept(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) (db.Sandbox, db.StopOperation, string) {
	t.Helper()
	op, archiving, mid := memEraseAccept(t, s, own, sandboxID)
	if err := s.MarkMemoryKept(t.Context(), mid, 4096, time.Now()); err != nil {
		t.Fatalf("mark kept: %v", err)
	}
	job := phase1ClaimKind(t, s, "stop-worker", db.JobStop)
	stopped, final, err := s.FinalizeSandboxStop(t.Context(), job.ID, "stop-worker", job.LeaseToken, db.FinalizeStopParams{
		Owner: own, SandboxID: sandboxID, StopID: op.ID, ExpectedVersion: archiving.Version,
	})
	if err != nil {
		t.Fatalf("finalize stop: %v", err)
	}
	if err := s.CompleteJob(t.Context(), job.ID, "stop-worker", job.LeaseToken); err != nil {
		t.Fatalf("complete stop job: %v", err)
	}
	if row, ok, _ := s.MemoryOf(t.Context(), own, sandboxID); !ok || row.State != db.MemoryKept {
		t.Fatalf("after the stop: row present %v state %s, want kept", ok, row.State)
	}
	return stopped, final, mid
}

// memEraseRefusal reads the sandbox's recorded refusal and its during.
func memEraseRefusal(t *testing.T, s *db.Store, sandboxID string) (string, string) {
	t.Helper()
	var refused, during string
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT COALESCE(memory_refused, ''), COALESCE(memory_refused_during, '') FROM sandboxes WHERE id = $1`,
		sandboxID).Scan(&refused, &during); err != nil {
		t.Fatal(err)
	}
	return refused, during
}

// memEraseGone asserts that the snapshot was erased by the rule: its row is
// gone, exactly one drop job names it and its node, and the sandbox records
// reason during erase.
func memEraseGone(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, memoryID, nodeID, reason string) {
	t.Helper()
	if _, ok, err := s.MemoryOf(t.Context(), own, sandboxID); err != nil || ok {
		t.Errorf("%s: row still present %v (%v)", sandboxID, ok, err)
	}
	if n := memSRDropJobsFor(t, s, memoryID); n != 1 {
		t.Errorf("%s: %d drop jobs for %s, want 1", sandboxID, n, memoryID)
	}
	if p, ok := memoryDropJobs(t, s)[memoryID]; !ok || p.NodeID != nodeID {
		t.Errorf("%s: drop job %+v (queued %v), want one for node %s", sandboxID, p, ok, nodeID)
	}
	if refused, during := memEraseRefusal(t, s, sandboxID); refused != reason || during != db.MemoryDuringErase {
		t.Errorf("%s: refusal %q during %q, want %q during erase", sandboxID, refused, during, reason)
	}
}

// memEraseKeeps asserts that the snapshot was left alone: row present, no
// drop job for it.
func memEraseKeeps(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, memoryID string) {
	t.Helper()
	row, ok, err := s.MemoryOf(t.Context(), own, sandboxID)
	if err != nil || !ok || row.MemoryID != memoryID {
		t.Errorf("%s: row %s present %v (%v), want %s kept", sandboxID, row.MemoryID, ok, err, memoryID)
	}
	if n := memSRDropJobsFor(t, s, memoryID); n != 0 {
		t.Errorf("%s: %d drop jobs for a snapshot that stays", sandboxID, n)
	}
}

// TestMemEraseEnvironmentDeleted: deleting an environment erases the
// snapshots of sandboxes pinned to any version of it, in the delete's
// transaction; a snapshot of another environment stays.
func TestMemEraseEnvironmentDeleted(t *testing.T) {
	s, own := memEraseStore(t)
	a := memEraseReady(t, s, own, "node-a")
	b := memEraseReady(t, s, own, "node-a")
	gone := memErasePin(t, s, own, a.ID, "gone", false)
	memErasePin(t, s, own, b.ID, "kept", false)
	// A later version of the environment: a is pinned to an older one.
	if _, err := s.ChangeEnvironment(t.Context(), own, gone.ID, func(c *environments.Config) error { return nil }); err != nil {
		t.Fatal(err)
	}
	_, _, midA := memEraseKept(t, s, own, a.ID)
	_, _, midB := memEraseKept(t, s, own, b.ID)
	if row, _, _ := s.MemoryOf(t.Context(), own, a.ID); row.EnvironmentID == nil || *row.EnvironmentID != gone.ID {
		t.Fatalf("row of a has environment %v, want %s", row.EnvironmentID, gone.ID)
	}
	if _, err := s.DeleteEnvironment(t.Context(), own, gone.ID); err != nil {
		t.Fatalf("delete environment: %v", err)
	}
	memEraseGone(t, s, own, a.ID, midA, "node-a", db.MemoryRefusedEnvironmentDeleted)
	memEraseKeeps(t, s, own, b.ID, midB)
}

// TestMemEraseGitCredentialDeleted: deleting a git credential erases the
// account's snapshots made with git access; one without git access, and one
// of another account with git access, stay.
func TestMemEraseGitCredentialDeleted(t *testing.T) {
	s, own := memEraseStore(t)
	other := owner(t, s)
	cred, err := s.PutGitCredential(t.Context(), own, "github.com", "user", "token-value")
	if err != nil {
		t.Fatalf("put credential: %v", err)
	}
	withGit := memEraseReady(t, s, own, "node-a")
	noGit := memEraseReady(t, s, own, "node-a")
	foreign := memEraseReady(t, s, other, "node-a")
	memErasePin(t, s, own, withGit.ID, "git", true)
	memErasePin(t, s, own, noGit.ID, "plain", false)
	memErasePin(t, s, other, foreign.ID, "git", true)
	_, _, midGit := memEraseKept(t, s, own, withGit.ID)
	_, _, midNoGit := memEraseKept(t, s, own, noGit.ID)
	_, _, midForeign := memEraseKept(t, s, other, foreign.ID)
	if row, _, _ := s.MemoryOf(t.Context(), own, withGit.ID); !row.GitAccess {
		t.Fatal("the row with git access was made without it")
	}
	if err := s.DeleteGitCredential(t.Context(), own, cred.ID); err != nil {
		t.Fatalf("delete credential: %v", err)
	}
	memEraseGone(t, s, own, withGit.ID, midGit, "node-a", db.MemoryRefusedGitCredentialDeleted)
	memEraseKeeps(t, s, own, noGit.ID, midNoGit)
	memEraseKeeps(t, s, other, foreign.ID, midForeign)
}

// TestMemEraseUpgradeStopped: an upgrade that moves a stopped sandbox's pin
// erases its snapshot (its RAM had the old version).
func TestMemEraseUpgradeStopped(t *testing.T) {
	s, own := memEraseStore(t)
	sbx := memEraseReady(t, s, own, "node-a")
	env := memErasePin(t, s, own, sbx.ID, "dev", false)
	_, _, mid := memEraseKept(t, s, own, sbx.ID)
	next, err := s.ChangeEnvironment(t.Context(), own, env.ID, func(c *environments.Config) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	moved, _, err := s.MoveStoppedPin(t.Context(), own, sbx.ID, next.ID)
	if err != nil || !moved {
		t.Fatalf("move stopped pin: moved %v (%v)", moved, err)
	}
	memEraseGone(t, s, own, sbx.ID, mid, "node-a", db.MemoryRefusedEnvironment)
}

// TestMemEraseZeroDataRetention: turning zero data retention on erases every
// snapshot of the account and none of another account; turning another
// setting on erases nothing.
func TestMemEraseZeroDataRetention(t *testing.T) {
	s, own := memEraseStore(t)
	other := owner(t, s)
	a := memEraseReady(t, s, own, "node-a")
	b := memEraseReady(t, s, own, "node-b")
	c := memEraseReady(t, s, other, "node-a")
	_, _, midA := memEraseKept(t, s, own, a.ID)
	_, _, midB := memEraseKept(t, s, own, b.ID)
	_, _, midC := memEraseKept(t, s, other, c.ID)
	if _, err := s.SetRetention(t.Context(), own, db.RetentionMonitoringOff, true); err != nil {
		t.Fatal(err)
	}
	memEraseKeeps(t, s, own, a.ID, midA)
	if _, err := s.SetRetention(t.Context(), own, db.RetentionZDR, true); err != nil {
		t.Fatal(err)
	}
	memEraseGone(t, s, own, a.ID, midA, "node-a", db.MemoryRefusedNotAllowed)
	memEraseGone(t, s, own, b.ID, midB, "node-b", db.MemoryRefusedNotAllowed)
	memEraseKeeps(t, s, other, c.ID, midC)
}

// TestMemEraseRetention: the data expiry of a stopped sandbox and its
// deletion for stopped retention erase its snapshot (reason expired).
func TestMemEraseRetention(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sweep func(s *db.Store, own uuid.UUID, id string) (bool, error)
	}{
		{"data expiry", func(s *db.Store, own uuid.UUID, id string) (bool, error) {
			_, ok, err := s.AcceptDataExpiry(t.Context(), own, id, time.Now().Add(time.Minute))
			return ok, err
		}},
		{"stopped retention", func(s *db.Store, own uuid.UUID, id string) (bool, error) {
			_, _, ok, err := s.AcceptStoppedRetentionDeletion(t.Context(), own, id, time.Now().Add(time.Minute), db.DeletionExplicit)
			return ok, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, own := memEraseStore(t)
			sbx := memEraseReady(t, s, own, "node-a")
			other := memEraseReady(t, s, own, "node-a")
			_, _, mid := memEraseKept(t, s, own, sbx.ID)
			_, _, midOther := memEraseKept(t, s, own, other.ID)
			if ok, err := tc.sweep(s, own, sbx.ID); err != nil || !ok {
				t.Fatalf("sweep: accepted %v (%v)", ok, err)
			}
			memEraseGone(t, s, own, sbx.ID, mid, "node-a", db.MemoryRefusedExpired)
			memEraseKeeps(t, s, own, other.ID, midOther)
		})
	}
}

// TestMemEraseDiskEviction: a stopped disk given up on its node for disk
// pressure or a rebalance takes its snapshot with it (reason evicted).
func TestMemEraseDiskEviction(t *testing.T) {
	for _, reason := range []string{db.DiskPressureReason, db.RebalanceReason} {
		t.Run(reason, func(t *testing.T) {
			s, own := memEraseStore(t)
			sbx := memEraseReady(t, s, own, "node-a")
			stopped, op, mid := memEraseKept(t, s, own, sbx.ID)
			genComplete(t, s, own, sbx.ID, op.RequestedAt.Add(time.Second))
			if _, err := s.EvictSandboxDisk(t.Context(), db.DiskPressureParams{
				Owner: own, SandboxID: sbx.ID, Node: "node-a", Version: stopped.Version, Reason: reason,
			}); err != nil {
				t.Fatalf("evict: %v", err)
			}
			memEraseGone(t, s, own, sbx.ID, mid, "node-a", db.MemoryRefusedEvicted)
		})
	}
}

// memEraseLost is the node loss fixture with node-a able to keep memory
// (before it is lost) and a completed generation of its sandbox.
func memEraseLost(t *testing.T) nlFixture {
	t.Helper()
	f := nlSetup(t)
	memEraseNode(t, f.s, "node-a", "key-1")
	nlDownFor(t, f.s, "node-a", time.Hour)
	f.nlGeneration(t, 10)
	return f
}

// TestMemEraseNodeLoss: on a lost node a stopped sandbox's disk evicted, or
// a suspend in flight finished from the store, erases with evicted; a
// sandbox moved to another node erases with elsewhere.
func TestMemEraseNodeLoss(t *testing.T) {
	t.Run("evict lost disk", func(t *testing.T) {
		f := memEraseLost(t)
		_, _, mid := memEraseKept(t, f.s, f.own, f.sbx.ID)
		if _, err := f.s.EvictLostDisk(t.Context(), f.params(t)); err != nil {
			t.Fatalf("evict lost disk: %v", err)
		}
		memEraseGone(t, f.s, f.own, f.sbx.ID, mid, "node-a", db.MemoryRefusedEvicted)
	})
	t.Run("finish lost stop", func(t *testing.T) {
		f := memEraseLost(t)
		_, _, mid := memEraseAccept(t, f.s, f.own, f.sbx.ID)
		if _, _, err := f.s.FinishLostStop(t.Context(), f.params(t)); err != nil {
			t.Fatalf("finish lost stop: %v", err)
		}
		memEraseGone(t, f.s, f.own, f.sbx.ID, mid, "node-a", db.MemoryRefusedEvicted)
	})
	t.Run("move lost sandbox", func(t *testing.T) {
		f := memEraseLost(t)
		_, _, mid := memEraseKept(t, f.s, f.own, f.sbx.ID)
		// A ready-ish sandbox holds no row in practice (a resume consumes
		// it before it is ready); one left over must still not survive a
		// move to another node.
		rsmExec(t, f.s, `UPDATE sandboxes SET state = 'running' WHERE id = $1`, f.sbx.ID)
		gen := f.nlGeneration(t, 10)
		if _, _, err := f.s.MoveLostSandbox(t.Context(), f.params(t), db.NodeLossMove{
			ToNode: "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey,
		}); err != nil {
			t.Fatalf("move lost sandbox: %v", err)
		}
		memEraseGone(t, f.s, f.own, f.sbx.ID, mid, "node-a", db.MemoryRefusedElsewhere)
	})
}

// TestMemEraseForgetNode: forgetting a node erases every snapshot on it (of
// any account) and none on another node; a refused forget erases nothing.
func TestMemEraseForgetNode(t *testing.T) {
	s, own := memEraseStore(t)
	other := owner(t, s)
	a := memEraseReady(t, s, own, "node-a")
	c := memEraseReady(t, s, other, "node-a")
	b := memEraseReady(t, s, own, "node-b")
	_, _, midA := memEraseKept(t, s, own, a.ID)
	_, _, midC := memEraseKept(t, s, other, c.ID)
	_, _, midB := memEraseKept(t, s, own, b.ID)
	// node-a is still fresh: the forget is refused and rolls back.
	if _, err := s.ForgetNode(t.Context(), "node-a", time.Minute, time.Minute); !errors.Is(err, db.ErrNodeLinked) {
		t.Fatalf("forget of a fresh node: %v, want ErrNodeLinked", err)
	}
	memEraseKeeps(t, s, own, a.ID, midA)
	rsmExec(t, s, `UPDATE nodes SET last_seen_at = now() - interval '1 hour',
		last_up_at = now() - interval '1 hour', linked_at = NULL WHERE id = 'node-a'`)
	if _, err := s.ForgetNode(t.Context(), "node-a", time.Minute, time.Minute); err != nil {
		t.Fatalf("forget: %v", err)
	}
	memEraseGone(t, s, own, a.ID, midA, "node-a", db.MemoryRefusedNodeGone)
	memEraseGone(t, s, other, c.ID, midC, "node-a", db.MemoryRefusedNodeGone)
	memEraseKeeps(t, s, own, b.ID, midB)
}

// TestMemEraseNodeKeyChanged: the inventory writer that stores a node's new
// key id erases that node's snapshots made for another key, in the same
// transaction; the same key erases nothing, other nodes keep theirs, and a
// node that reports no key any more loses all of its own.
func TestMemEraseNodeKeyChanged(t *testing.T) {
	for _, tc := range []struct {
		name, key string
		erases    bool
	}{
		{"same key", "key-1", false},
		{"new key", "key-2", true},
		{"no key", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, own := memEraseStore(t)
			a := memEraseReady(t, s, own, "node-a")
			b := memEraseReady(t, s, own, "node-b")
			_, _, midA := memEraseKept(t, s, own, a.ID)
			_, _, midB := memEraseKept(t, s, own, b.ID)
			memEraseNode(t, s, "node-a", tc.key)
			if n, err := s.Node(t.Context(), "node-a"); err != nil || n.MemoryKeyID != tc.key {
				t.Fatalf("node-a key %q (%v), want %q", n.MemoryKeyID, err, tc.key)
			}
			if tc.erases {
				memEraseGone(t, s, own, a.ID, midA, "node-a", db.MemoryRefusedVersion)
			} else {
				memEraseKeeps(t, s, own, a.ID, midA)
			}
			memEraseKeeps(t, s, own, b.ID, midB)
		})
	}
}

// TestMemEraseExpiryBoundary: the expiry selector the reaper uses erases a
// snapshot at its expires_at and after it, never one second before.
func TestMemEraseExpiryBoundary(t *testing.T) {
	s, own := memEraseStore(t)
	sbx := memEraseReady(t, s, own, "node-a")
	_, _, mid := memEraseKept(t, s, own, sbx.ID)
	row, _, err := s.MemoryOf(t.Context(), own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.EraseMemory(t.Context(), db.MemoryExpiredBefore(row.ExpiresAt.Add(-time.Second)), db.MemoryRefusedExpired); err != nil || n != 0 {
		t.Fatalf("one second before the expiry: erased %d (%v)", n, err)
	}
	memEraseKeeps(t, s, own, sbx.ID, mid)
	if n, err := s.EraseMemory(t.Context(), db.MemoryExpiredBefore(row.ExpiresAt.Add(time.Second)), db.MemoryRefusedExpired); err != nil || n != 1 {
		t.Fatalf("one second after the expiry: erased %d (%v)", n, err)
	}
	memEraseGone(t, s, own, sbx.ID, mid, "node-a", db.MemoryRefusedExpired)
}

// TestMemEraseStale: a pending row whose stop ended without the node's
// confirmation and a resuming row whose resume job ended are stale; a pending
// row with its stop job queued and a resuming row with its resume job queued
// are not.
func TestMemEraseStale(t *testing.T) {
	stale := func(t *testing.T, s *db.Store) int {
		t.Helper()
		n, err := s.EraseMemory(t.Context(), db.MemoryStale(), db.MemoryRefusedInterrupted)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	t.Run("pending", func(t *testing.T) {
		s, own := memEraseStore(t)
		sbx := memEraseReady(t, s, own, "node-a")
		op, archiving, mid := memEraseAccept(t, s, own, sbx.ID)
		if n := stale(t, s); n != 0 {
			t.Fatalf("a pending row with its stop job queued: erased %d", n)
		}
		job := phase1ClaimKind(t, s, "stop-worker", db.JobStop)
		if _, _, err := s.FinalizeSandboxStop(t.Context(), job.ID, "stop-worker", job.LeaseToken, db.FinalizeStopParams{
			Owner: own, SandboxID: sbx.ID, StopID: op.ID, ExpectedVersion: archiving.Version,
		}); err != nil {
			t.Fatalf("finalize stop: %v", err)
		}
		if err := s.CompleteJob(t.Context(), job.ID, "stop-worker", job.LeaseToken); err != nil {
			t.Fatal(err)
		}
		if n := stale(t, s); n != 1 {
			t.Fatalf("a pending row of a completed stop: erased %d, want 1", n)
		}
		memEraseGone(t, s, own, sbx.ID, mid, "node-a", db.MemoryRefusedInterrupted)
	})
	t.Run("resuming", func(t *testing.T) {
		s, own := memEraseStore(t)
		sbx, mid := memSRResumingRow(t, s, own)
		if n := stale(t, s); n != 0 {
			t.Fatalf("a resuming row with its resume job queued: erased %d", n)
		}
		rsmExec(t, s, `UPDATE jobs SET state = 'failed' WHERE sandbox_id = $1 AND kind = 'sandbox.resume'`, sbx)
		if n := stale(t, s); n != 1 {
			t.Fatalf("a resuming row whose resume failed: erased %d, want 1", n)
		}
		memEraseGone(t, s, own, sbx, mid, "node-a", db.MemoryRefusedInterrupted)
	})
}

// TestMemEraseBulkAndResume: a bulk erase (a git credential deleted) and
// resumes of sandboxes in it, run at once, all complete: the erase locks the
// sandboxes before their rows, as a resume does, so neither waits for the
// other in a cycle (a deadlock PostgreSQL would end with an error). Whichever
// goes first, no row is left: a resume that took its row (resuming) still has
// it erased by the credential rule, one that came second found none.
func TestMemEraseBulkAndResume(t *testing.T) {
	const sandboxes = 4
	for round := range 3 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			s, own := memEraseStore(t)
			cred, err := s.PutGitCredential(t.Context(), own, "github.com", "user", "token-value")
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for i := range sandboxes {
				sbx := memEraseReady(t, s, own, "node-a")
				memErasePin(t, s, own, sbx.ID, fmt.Sprint("git-", i), true)
				memEraseKept(t, s, own, sbx.ID)
				ids = append(ids, sbx.ID)
			}
			start := make(chan struct{})
			errs := make(chan error, sandboxes+1)
			var wg sync.WaitGroup
			wg.Go(func() {
				<-start
				errs <- s.DeleteGitCredential(t.Context(), own, cred.ID)
			})
			for _, id := range ids {
				wg.Go(func() {
					<-start
					_, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{
						Owner: own, SandboxID: id, MemorySnapshots: true,
					})
					errs <- err
				})
			}
			close(start)
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Errorf("round %d: %v", round, err)
				}
			}
			if left := memoryRowsLeft(t, s); len(left) != 0 {
				t.Fatalf("round %d: rows left %v", round, left)
			}
		})
	}
}
