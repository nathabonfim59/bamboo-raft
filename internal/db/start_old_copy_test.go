package db_test

// Copies made through a share code by a server of the build before migration
// 00026, after that migration ran. These tests need BBRAFT_TEST_DATABASE_URL and
// skip without it.

import (
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// oldCopies makes such copies of one shared generation of f.own.
type oldCopies struct {
	f        startFixture
	snapshot string
}

func newOldCopies(t *testing.T) oldCopies {
	t.Helper()
	f := startSetup(t)
	_, snap, _ := shareGenerationSnapshot(t, f.s, f.own)
	return oldCopies{f: f, snapshot: snap.Name}
}

// admit is a copy for own as the build before writes its row: it knows none of
// the columns of 00026. The copy's provision job is claimed.
func (c oldCopies) admit(t *testing.T, own uuid.UUID) (db.Sandbox, db.JobClaim, db.SnapshotShare) {
	t.Helper()
	s := c.f.s
	genExec(t, s, `UPDATE nodes SET reserved_vcpus = 0, reserved_memory_mib = 0, reserved_disk_gib = 0`)
	share, code, err := s.CreateSnapshotShare(t.Context(), c.f.own, c.snapshot)
	if err != nil {
		t.Fatal(err)
	}
	source, err := s.SnapshotShareSource(t.Context(), code)
	if err != nil {
		t.Fatal(err)
	}
	sbx, claim := c.f.provisioning(t, db.CreateSandboxParams{
		Owner: own, NodeID: "node-b", FromManifest: source.ManifestKey, SourceGenerationID: source.GenerationID,
		ShareID: source.ShareID, Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 100},
	})
	genExec(t, s, `UPDATE sandboxes SET environment_version_id = NULL, disk_env_versions = NULL, disk_foreign = false
		WHERE id = $1`, sbx.ID)
	return c.f.reload(t, sbx), claim, share
}

// TestStartOldCopyIsMarked: the first step of the first start marks a copy of
// another account's disk, and nothing else, for a scrub. Before that step such a
// copy already needs a node that can scrub.
func TestStartOldCopyIsMarked(t *testing.T) {
	c := newOldCopies(t)
	s, other := c.f.s, owner(t, c.f.s)
	for _, tc := range []struct {
		name string
		own  uuid.UUID
		// change is run on the row, and dropShare on the share's.
		change, dropShare string
		generation        int64
		scrub             bool
	}{
		{name: "another account's share", own: other, scrub: true},
		{name: "provisioned", own: other, change: `UPDATE sandboxes SET state = 'provisioned' WHERE id = $1`, scrub: true},
		{name: "cloning", own: other, change: `UPDATE sandboxes SET state = 'cloning' WHERE id = $1`, scrub: true},
		{name: "revoked share", own: other, dropShare: `UPDATE snapshot_shares SET status = 'revoked', revoked_at = now() WHERE id = $1`, scrub: true},
		{name: "share is gone", own: other, dropShare: `DELETE FROM snapshot_shares WHERE id = $1`, scrub: true},
		{name: "its own share", own: c.f.own},
		{name: "its own share, revoked", own: c.f.own, dropShare: `UPDATE snapshot_shares SET status = 'revoked', revoked_at = now() WHERE id = $1`},
		{name: "its own share, gone", own: c.f.own, dropShare: `DELETE FROM snapshot_shares WHERE id = $1`, scrub: true},
		{name: "ready once", own: other, change: `UPDATE sandboxes SET state = 'ready' WHERE id = $1`},
		{name: "a later start", own: other, change: `UPDATE sandboxes SET lifecycle_generation = 1 WHERE id = $1`, generation: 1},
		{name: "pinned", own: other, change: `UPDATE sandboxes SET environment_version_id =
			(SELECT v.id FROM environment_versions v JOIN environments e ON e.id = v.environment_id
			 WHERE e.owner_id = sandboxes.owner_id AND e.is_default ORDER BY v.number DESC LIMIT 1) WHERE id = $1`},
		{name: "noEnv, scrubbed", own: other, change: `UPDATE sandboxes SET no_env = true, disk_env_versions = '{}' WHERE id = $1`},
		{name: "no share", own: other, change: `UPDATE sandboxes SET from_share_id = NULL WHERE id = $1`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sbx, claim, share := c.admit(t, tc.own)
			if tc.change != "" {
				genExec(t, s, tc.change, sbx.ID)
			}
			if tc.dropShare != "" {
				genExec(t, s, tc.dropShare, share.ID)
			}
			needs := func(when string) {
				t.Helper()
				if got, err := s.SandboxNeedsEnvironment(t.Context(), tc.own, sbx.ID); err != nil || got != tc.scrub {
					t.Fatalf("needs the feature %s: %v (%v), want %v", when, got, err, tc.scrub)
				}
			}
			needs("before the first step")
			if c.f.reload(t, sbx).Disk.Foreign {
				t.Fatal("asking marked the row")
			}
			for range 2 { // a second attempt finds the mark
				plan, err := s.BeginEnvironment(t.Context(), claim, tc.own, sbx.ID, tc.generation)
				if err != nil {
					t.Fatal(err)
				}
				if plan.Scrub != tc.scrub {
					t.Fatalf("scrub = %v, want %v", plan.Scrub, tc.scrub)
				}
				if got := c.f.reload(t, sbx).Disk.Foreign; got != tc.scrub {
					t.Fatalf("stored as another account's disk: %v, want %v", got, tc.scrub)
				}
			}
			needs("afterwards")
		})
	}
	t.Run("the mark goes with the scrub", func(t *testing.T) {
		sbx, claim, _ := c.admit(t, other)
		if plan, out := c.f.apply(t, sbx, claim); !plan.Scrub || out.Disk.Foreign {
			t.Fatalf("scrub = %v, marked after it: %v", plan.Scrub, out.Disk.Foreign)
		}
	})
}

// TestStartUsedCopyKeepsItsDisk: a copy that was ready before the migration holds
// its owner's work. Its resume and its fork scrub nothing and may go to a node
// without the environment feature.
func TestStartUsedCopyKeepsItsDisk(t *testing.T) {
	c := newOldCopies(t)
	s, other := c.f.s, owner(t, c.f.s)
	used := func(t *testing.T) db.Sandbox {
		t.Helper()
		sbx, _, _ := c.admit(t, other)
		genExec(t, s, `UPDATE sandboxes SET state = 'ready', hydration_pending = false WHERE id = $1`, sbx.ID)
		return c.f.reload(t, sbx)
	}
	// anywhere fails when placement would ask for the feature.
	anywhere := func(t *testing.T, r db.StartRequest) {
		t.Helper()
		if needs, err := s.StartNeedsEnvironment(t.Context(), r); err != nil || needs {
			t.Fatalf("placement needs the feature: %v (%v)", needs, err)
		}
	}
	keeps := func(t *testing.T, sbx db.Sandbox, kind db.JobKind) {
		t.Helper()
		if needs, err := s.SandboxNeedsEnvironment(t.Context(), other, sbx.ID); err != nil || needs {
			t.Fatalf("its start needs the feature: %v (%v)", needs, err)
		}
		if plan, out := c.f.apply(t, sbx, startClaim(phase1ClaimKind(t, s, startWorker, kind))); plan.Scrub || out.Disk.Foreign {
			t.Fatalf("scrub = %v, marked = %v", plan.Scrub, out.Disk.Foreign)
		}
	}
	t.Run("archived and resumed", func(t *testing.T) {
		sbx := c.f.stopped(t, used(t))
		anywhere(t, db.StartRequest{Owner: other, SandboxID: sbx.ID})
		acc, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: other, SandboxID: sbx.ID})
		if err != nil {
			t.Fatal(err)
		}
		keeps(t, acc.Sandbox, db.JobResume)
	})
	t.Run("forked", func(t *testing.T) {
		sbx := used(t)
		gen := genComplete(t, s, other, sbx.ID, time.Now())
		anywhere(t, db.StartRequest{Owner: other, SandboxID: sbx.ID, GenerationID: &gen.ID})
		p := forkAdmitParams(other, sbx.ID)
		p.NodeID, p.Reserve = "node-b", db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 100}
		res, err := s.AdmitFork(t.Context(), p)
		if err != nil {
			t.Fatal(err)
		}
		job := phase1ClaimKind(t, s, "fork-worker", db.JobFork)
		if _, err := s.StartFork(t.Context(), job.ID, "fork-worker", job.LeaseToken, db.StartForkParams{
			ForkID: res.Sandbox.ID, Owner: other, SourceID: sbx.ID, NodeID: "node-b", GenerationID: gen.ID,
		}); err != nil {
			t.Fatal(err)
		}
		keeps(t, c.f.reload(t, res.Sandbox), db.JobProvision)
	})
}
