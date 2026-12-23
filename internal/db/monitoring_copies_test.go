package db_test

// PostgreSQL tests of the monitoring setting in the copies of a sandbox
// (migration 00027): a saved snapshot and a generation have the setting their
// sandbox had when they were accepted, and a sandbox the same account makes from
// them has it too. They skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"fmt"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// monitoringSet sets the flag as a later change of the sandbox would.
func monitoringSet(t *testing.T, s *db.Store, sandboxID string, on bool) {
	t.Helper()
	genExec(t, s, `UPDATE sandboxes SET monitoring = $2 WHERE id = $1`, sandboxID, on)
}

// monitoringCopies are the copies of one sandbox, each made while its setting was
// the same, and how a create names them.
type monitoringCopies struct {
	source db.Sandbox
	// local is a saved snapshot on a node, generation one in the object store,
	// saved a saved snapshot that points at a generation.
	local, saved db.SavedSnapshot
	generation   db.Generation
}

// monitoringCopy makes the copies of a new sandbox whose setting is on. The
// setting is the opposite right before and right after each acceptance, so a copy
// that reads it at another moment has the wrong one.
func monitoringCopy(t *testing.T, s *db.Store, own uuid.UUID, on bool) monitoringCopies {
	t.Helper()
	c := monitoringCopies{source: snapshotReadySource(t, s, own, "node-a")}
	id := c.source.ID
	name := func(kind string) string { return fmt.Sprintf("%s-%v", kind, on) }

	monitoringSet(t, s, id, on)
	c.local = snapshotAcceptSave(t, s, own, id, name("local"))
	monitoringSet(t, s, id, !on)
	c.local = snapshotCompleteSave(t, s, c.local, 4096)

	// The save is accepted under on; the generation it waits for is cut after the
	// change and has the opposite.
	monitoringSet(t, s, id, on)
	accepted, err := s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: own, SandboxID: id, Name: name("saved"), GenerationBacked: true,
	})
	if err != nil {
		t.Fatalf("accept the save of a generation: %v", err)
	}
	monitoringSet(t, s, id, !on)
	later := genComplete(t, s, own, id, time.Now().Add(-time.Minute))
	job := snapshotClaimSave(t, s, accepted)
	size := int64(later.DiskBytes)
	c.saved, _, err = s.CompleteSnapshotSave(t.Context(), db.CompleteSnapshotSaveParams{
		Owner: own, SnapshotID: accepted.ID, ArtifactID: accepted.ArtifactID, Generation: accepted.Generation,
		SizeBytes: &size, GenerationID: &later.ID, JobID: job.ID, Worker: "snap-worker", Token: job.LeaseToken,
	})
	if err != nil {
		t.Fatalf("complete the save of a generation: %v", err)
	}
	if err := s.CompleteJob(t.Context(), job.ID, "snap-worker", job.LeaseToken); err != nil {
		t.Fatal(err)
	}

	monitoringSet(t, s, id, on)
	begun := genBegin(t, s, own, id)
	monitoringSet(t, s, id, !on)
	cut := time.Now()
	if c.generation, err = s.CompleteGeneration(t.Context(), begun.ID, genResult(cut), cut.Add(time.Hour)); err != nil {
		t.Fatalf("complete generation: %v", err)
	}
	return c
}

// TestMonitoringInCopies: a sandbox made from a saved snapshot, a generation or
// the account's own share code has the setting the source had when the copy was
// accepted, whatever the source has now. One made through another account's share
// code is on, the default, whatever the source had. An explicit value wins
// everywhere.
func TestMonitoringInCopies(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 1024, MemoryMiB: 1 << 20, DiskGiB: 1 << 16})

	share := func(t *testing.T, name string) db.SnapshotSource {
		t.Helper()
		_, code, err := s.CreateSnapshotShare(t.Context(), own, name)
		if err != nil {
			t.Fatalf("share %s: %v", name, err)
		}
		source, err := s.SnapshotShareSource(t.Context(), code)
		if err != nil {
			t.Fatalf("resolve the code of %s: %v", name, err)
		}
		return source
	}
	byName := func(t *testing.T, name string) db.SnapshotSource {
		t.Helper()
		source, err := s.SnapshotRestoreSource(t.Context(), own, name)
		if err != nil {
			t.Fatalf("resolve %s: %v", name, err)
		}
		return source
	}
	// from is the create of a source, as the scheduler builds it.
	from := func(source db.SnapshotSource) db.CreateSandboxParams {
		if source.GenerationID == nil {
			return db.CreateSandboxParams{Restore: &source}
		}
		return db.CreateSandboxParams{
			FromManifest: source.ManifestKey, SourceGenerationID: source.GenerationID,
			SavedSnapshotID: &source.RowID, ShareID: source.ShareID,
		}
	}

	for _, on := range []bool{true, false} {
		c := monitoringCopy(t, s, own, on)
		for _, way := range []struct {
			name  string
			owner uuid.UUID
			p     db.CreateSandboxParams
			want  bool // of a create that names no setting
		}{
			{"saved on a node", own, from(byName(t, c.local.Name)), on},
			{"saved as a generation", own, from(byName(t, c.saved.Name)), on},
			{"a generation", own, db.CreateSandboxParams{
				FromManifest: c.generation.ManifestKey, SourceGenerationID: &c.generation.ID,
			}, on},
			{"own code, saved on a node", own, from(share(t, c.local.Name)), on},
			{"own code, saved as a generation", own, from(share(t, c.saved.Name)), on},
			{"another account's code, saved on a node", other, from(share(t, c.local.Name)), true},
			{"another account's code, saved as a generation", other, from(share(t, c.saved.Name)), true},
		} {
			for _, asked := range []*bool{nil, new(true), new(false)} {
				name, want := "nothing asked", way.want
				if asked != nil {
					name, want = fmt.Sprintf("%v asked", *asked), *asked
				}
				t.Run(fmt.Sprintf("source %v/%s/%s", on, way.name, name), func(t *testing.T) {
					p := way.p
					p.Owner, p.Monitoring = way.owner, asked
					p.Reserve = db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 51}
					got := create(t, s, p).Sandbox
					if got.Monitoring != want {
						t.Fatalf("monitoring %v, want %v", got.Monitoring, want)
					}
					if stored, err := s.SandboxMonitoring(t.Context(), way.owner, got.ID); err != nil || stored != want {
						t.Fatalf("stored monitoring %v (%v), want %v", stored, err, want)
					}
				})
			}
		}
	}
}

// TestMonitoringStaysWhenASandboxMoves: a resume on another node and the move
// after a lost node restore a generation into the sandbox's own row, which keeps
// its setting whatever the generation says.
func TestMonitoringStaysWhenASandboxMoves(t *testing.T) {
	for _, on := range []bool{true, false} {
		// moving is a ready sandbox with the setting and a generation with the
		// opposite.
		moving := func(t *testing.T) (startFixture, db.Sandbox, db.Generation) {
			f := startSetup(t)
			sbx, claim := f.provisioning(t, db.CreateSandboxParams{})
			_, sbx = f.apply(t, sbx, claim)
			monitoringSet(t, f.s, sbx.ID, on)
			gen := genComplete(t, f.s, f.own, sbx.ID, time.Now())
			genExec(t, f.s, `UPDATE snapshots SET monitoring = $2 WHERE id = $1`, gen.ID, !on)
			return f, f.reload(t, sbx), gen
		}
		t.Run(fmt.Sprintf("resume elsewhere, monitoring %v", on), func(t *testing.T) {
			f, sbx, gen := moving(t)
			f.stopped(t, sbx)
			got, err := f.s.AcceptSandboxResumeElsewhere(t.Context(), db.ResumeElsewhereParams{
				ResumeParams: db.ResumeParams{Owner: f.own, SandboxID: sbx.ID},
				ToNode:       "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey,
			})
			if err != nil {
				t.Fatal(err)
			}
			if got.Sandbox.Monitoring != on || f.reload(t, sbx).Monitoring != on {
				t.Fatalf("monitoring %v after the move, want %v", got.Sandbox.Monitoring, on)
			}
		})
		t.Run(fmt.Sprintf("a lost node, monitoring %v", on), func(t *testing.T) {
			f, sbx, gen := moving(t)
			nlDownFor(t, f.s, "node-a", time.Hour)
			moved, _, err := f.s.MoveLostSandbox(t.Context(), db.NodeLossParams{
				Owner: f.own, SandboxID: sbx.ID, LostNode: "node-a", LostBefore: time.Now().Add(-time.Minute), Version: sbx.Version,
			}, db.NodeLossMove{ToNode: "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey})
			if err != nil {
				t.Fatal(err)
			}
			if moved.Monitoring != on || f.reload(t, sbx).Monitoring != on {
				t.Fatalf("monitoring %v after the move, want %v", moved.Monitoring, on)
			}
		})
	}
}
