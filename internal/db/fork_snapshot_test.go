package db_test

// PostgreSQL tests of the fork from a named snapshot: the lookup by id, the
// admission pinning any generation of a source in any state, and the purge
// racing the admission. They skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// forkSnapSource creates a ready sandbox of own with three completed
// generations (oldest first, cut one hour apart).
func forkSnapSource(t *testing.T, s *db.Store, own uuid.UUID) (db.Sandbox, [3]db.Generation) {
	t.Helper()
	res := create(t, s, db.CreateSandboxParams{Owner: own, Name: "snap source"})
	genExec(t, s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, res.Sandbox.ID)
	source, err := s.Sandbox(t.Context(), own, res.Sandbox.ID)
	if err != nil {
		t.Fatalf("reload source: %v", err)
	}
	var gens [3]db.Generation
	now := time.Now().UTC()
	for i := range gens {
		gens[i] = genComplete(t, s, own, source.ID, now.Add(time.Duration(i-3)*time.Hour))
	}
	return source, gens
}

// forkSnapParams is a keyless admission pinned to gen.
func forkSnapParams(own uuid.UUID, sourceID string, gen db.Generation) db.ForkAdmitParams {
	p := forkAdmitParams(own, sourceID)
	p.IdempotencyKey = ""
	p.RequestSHA256 = nil
	p.SourceGenerationID = &gen.ID
	return p
}

// forkSnapPurge runs the collector's purge on gen's manifest as if it were old
// history; a queued or running job that pins it makes the collector decline.
func forkSnapPurge(t *testing.T, s *db.Store, gen db.Generation) (declined []string) {
	t.Helper()
	declined, err := s.GCPurgeGenerations(t.Context(), time.Now().Add(time.Hour), []string{gen.ManifestKey})
	if err != nil {
		t.Fatalf("purge generation: %v", err)
	}
	return declined
}

func forkSnapPurged(t *testing.T, s *db.Store, gen db.Generation) bool {
	t.Helper()
	var purged bool
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT purged_at IS NOT NULL FROM snapshots WHERE id = $1`, gen.ID).Scan(&purged); err != nil {
		t.Fatal(err)
	}
	return purged
}

// forkSnapRows counts the fork's sandbox and job rows.
func forkSnapRows(t *testing.T, s *db.Store, forkID string) (sandboxes, jobs int) {
	t.Helper()
	if err := s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM sandboxes WHERE id = $1`, forkID).Scan(&sandboxes); err != nil {
		t.Fatal(err)
	}
	if err := s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE sandbox_id = $1`, forkID).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	return sandboxes, jobs
}

// TestForkGenerationLookup: the lookup finds a generation of the owner in any
// status, purged or not, and nothing of another account.
func TestForkGenerationLookup(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	source, gens := forkSnapSource(t, s, own)

	// Another account's lookup first: it must be the owner check that refuses
	// it, whatever else the row holds.
	if _, err := s.ForkGeneration(t.Context(), owner(t, s), gens[0].ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("foreign account = %v, want ErrNotFound", err)
	}

	got, err := s.ForkGeneration(t.Context(), own, gens[0].ID)
	if err != nil || got.ID != gens[0].ID || got.SandboxID != source.ID || got.Status != db.GenerationCompleted ||
		got.ManifestKey != gens[0].ManifestKey || got.PurgedAt != nil {
		t.Fatalf("lookup = %+v (%v)", got, err)
	}

	genExec(t, s, `UPDATE snapshots SET purged_at = now() WHERE id = $1`, gens[1].ID)
	if got, err := s.ForkGeneration(t.Context(), own, gens[1].ID); err != nil || got.PurgedAt == nil {
		t.Fatalf("purged lookup = %+v (%v), want the row with purged_at", got, err)
	}
	// A failed attempt, made the way the store makes one.
	attempt := genBegin(t, s, own, source.ID)
	if _, err := s.FailGeneration(t.Context(), attempt.ID, "test", time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("fail generation: %v", err)
	}
	if got, err := s.ForkGeneration(t.Context(), own, attempt.ID); err != nil || got.Status != db.GenerationFailed {
		t.Fatalf("failed lookup = %+v (%v), want the row", got, err)
	}

	for name, args := range map[string][2]uuid.UUID{
		"unknown id": {own, uuid.NewV7()},
		"nil id":     {own, uuid.Nil()},
		"nil owner":  {uuid.Nil(), gens[0].ID},
	} {
		if _, err := s.ForkGeneration(t.Context(), args[0], args[1]); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("%s = %v, want ErrNotFound", name, err)
		}
	}
}

// TestForkAdmissionPinsAnyGenerationInAnyState: every completed generation of
// a source with three is admitted, whatever the source's state (including an
// error state with good_generation_id set); the job carries the named id.
func TestForkAdmissionPinsAnyGenerationInAnyState(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 640, MemoryMiB: 655360, DiskGiB: 10000})
	for _, tc := range []struct {
		name, state string
		good        bool // error state only: good_generation_id is set
	}{
		{"ready", "ready", false}, {"idle", "idle", false}, {"running", "running", false},
		{"archiving", "archiving", false}, {"archived", "archived", false},
		{"provisioning", "provisioning", false},
		{"error with a good generation", "error", true},
		{"error without a good generation", "error", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, gens := forkSnapSource(t, s, own)
			genExec(t, s, `UPDATE sandboxes SET state = $2 WHERE id = $1`, source.ID, tc.state)
			if tc.good {
				genExec(t, s, `UPDATE sandboxes SET good_generation_id = $2 WHERE id = $1`, source.ID, gens[2].ID)
			}
			for i, gen := range gens {
				out, err := s.AdmitFork(t.Context(), forkSnapParams(own, source.ID, gen))
				if err != nil {
					t.Fatalf("admit from generation %d: %v", i, err)
				}
				if out.Job.Kind != db.JobFork || out.Job.SourceGenerationID == nil || *out.Job.SourceGenerationID != gen.ID {
					t.Fatalf("job = %+v, want %s pinned", out.Job, gen.ID)
				}
				var restore *uuid.UUID
				if err := s.Pool().QueryRow(t.Context(),
					`SELECT restore_source_generation_id FROM sandboxes WHERE id = $1`, out.Sandbox.ID).Scan(&restore); err != nil {
					t.Fatal(err)
				}
				if restore == nil || *restore != gen.ID {
					t.Fatalf("restore source = %v, want %s", restore, gen.ID)
				}
			}
		})
	}
}

// TestForkAdmissionPurgeOrders: a purge that committed first refuses the
// admission with ErrSnapshotNotFound and leaves no fork behind; an admission
// that committed first makes the collector decline the generation.
func TestForkAdmissionPurgeOrders(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})

	t.Run("purge first", func(t *testing.T) {
		source, gens := forkSnapSource(t, s, own)
		before := nodeReserved(t, s, "node-a")
		if declined := forkSnapPurge(t, s, gens[0]); len(declined) != 0 || !forkSnapPurged(t, s, gens[0]) {
			t.Fatalf("fixture: purge declined %v, purged = %t", declined, forkSnapPurged(t, s, gens[0]))
		}
		p := forkSnapParams(own, source.ID, gens[0])
		if _, err := s.AdmitFork(t.Context(), p); !errors.Is(err, db.ErrSnapshotNotFound) {
			t.Fatalf("admit after the purge = %v, want ErrSnapshotNotFound", err)
		}
		if sandboxes, jobs := forkSnapRows(t, s, p.ID); sandboxes != 0 || jobs != 0 {
			t.Fatalf("a refused admission left %d sandbox and %d job rows", sandboxes, jobs)
		}
		if after := nodeReserved(t, s, "node-a"); after != before {
			t.Fatalf("node reservation = %+v, want %+v unchanged", after, before)
		}
	})

	t.Run("admission first", func(t *testing.T) {
		source, gens := forkSnapSource(t, s, own)
		if _, err := s.AdmitFork(t.Context(), forkSnapParams(own, source.ID, gens[0])); err != nil {
			t.Fatalf("admit: %v", err)
		}
		declined := forkSnapPurge(t, s, gens[0])
		if len(declined) != 1 || declined[0] != gens[0].ManifestKey || forkSnapPurged(t, s, gens[0]) {
			t.Fatalf("purge after the admission: declined %v, purged = %t; want it kept", declined, forkSnapPurged(t, s, gens[0]))
		}
	})
}

// TestForkAdmissionRacesThePurge runs the admission and the collector's purge
// of the same generation at once, many times: either the fork got its
// generation and the purge left it, or the admission answered
// ErrSnapshotNotFound and left nothing. Never a fork job whose generation is
// purged.
func TestForkAdmissionRacesThePurge(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 640, MemoryMiB: 655360, DiskGiB: 10000})
	var admitted, refused int
	for range 20 {
		source, gens := forkSnapSource(t, s, own)
		p := forkSnapParams(own, source.ID, gens[0])
		var (
			wg       sync.WaitGroup
			start    = make(chan struct{})
			admitErr error
			purgeErr error
		)
		wg.Go(func() {
			<-start
			_, admitErr = s.AdmitFork(t.Context(), p)
		})
		wg.Go(func() {
			<-start
			_, purgeErr = s.GCPurgeGenerations(t.Context(), time.Now().Add(time.Hour), []string{gens[0].ManifestKey})
		})
		close(start)
		wg.Wait()
		if purgeErr != nil {
			t.Fatalf("purge: %v", purgeErr)
		}
		sandboxes, jobs := forkSnapRows(t, s, p.ID)
		switch {
		case admitErr == nil:
			admitted++
			if sandboxes != 1 || jobs != 1 || forkSnapPurged(t, s, gens[0]) {
				t.Fatalf("admitted: %d sandbox, %d job rows, purged = %t; want the generation kept",
					sandboxes, jobs, forkSnapPurged(t, s, gens[0]))
			}
		case errors.Is(admitErr, db.ErrSnapshotNotFound):
			refused++
			if sandboxes != 0 || jobs != 0 || !forkSnapPurged(t, s, gens[0]) {
				t.Fatalf("refused: %d sandbox, %d job rows, purged = %t; want nothing left and the purge done",
					sandboxes, jobs, forkSnapPurged(t, s, gens[0]))
			}
		default:
			t.Fatalf("admission = %v, want success or ErrSnapshotNotFound", admitErr)
		}
	}
	t.Logf("admitted %d, refused %d", admitted, refused)
}

// TestForkReplayAfterPurge: the keyed retry of an accepted fork answers its
// first result after the generation was purged, through ReplayFork and through
// AdmitFork; another request under the key is a conflict.
func TestForkReplayAfterPurge(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	source, gens := forkSnapSource(t, s, own)

	hash := sha256.Sum256([]byte("snapshot:" + gens[0].ID.String() + "\n{}"))
	p := forkSnapParams(own, source.ID, gens[0])
	p.IdempotencyKey, p.RequestSHA256 = "snap-key", hash[:]
	first, err := s.AdmitFork(t.Context(), p)
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	// The collector keeps the generation while the fork's own sandbox row
	// names it as its restore source, so this test is about the replay and
	// marks it purged directly.
	genExec(t, s, `UPDATE snapshots SET purged_at = now() WHERE id = $1`, gens[0].ID)

	replay, found, err := s.ReplayFork(t.Context(), own, "snap-key", hash[:])
	if err != nil || !found || !replay.Replayed || replay.Sandbox.ID != first.Sandbox.ID {
		t.Fatalf("ReplayFork = %+v/%t (%v), want the first fork %s", replay.Sandbox.ID, found, err, first.Sandbox.ID)
	}
	again := p
	again.ID = "bx_77777777"
	got, err := s.AdmitFork(t.Context(), again)
	if err != nil || !got.Replayed || got.Sandbox.ID != first.Sandbox.ID {
		t.Fatalf("AdmitFork replay = %+v (%v), want the first fork %s", got.Sandbox.ID, err, first.Sandbox.ID)
	}
	other := sha256.Sum256([]byte("snapshot:" + gens[1].ID.String() + "\n{}"))
	if _, _, err := s.ReplayFork(t.Context(), own, "snap-key", other[:]); !errors.Is(err, db.ErrIdempotencyReused) {
		t.Fatalf("another snapshot under the key = %v, want ErrIdempotencyReused", err)
	}
}
