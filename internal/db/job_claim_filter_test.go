package db_test

// ClaimJobFiltered (job_claim_filter.go): kinds, the per-account cap and the
// fair order of the environment pool. They need BBRAFT_TEST_DATABASE_URL.

import (
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// claimFilterJob queues a sandbox.environment job of the account, for a sandbox of it.
func claimFilterJob(t *testing.T, s *db.Store, own uuid.UUID, kind db.JobKind) db.Job {
	t.Helper()
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	genExec(t, s, `UPDATE nodes SET reserved_vcpus = 0, reserved_memory_mib = 0, reserved_disk_gib = 0`)
	job, err := s.EnqueueJob(t.Context(), db.JobInput{Kind: kind, OwnerID: own, SandboxID: &sbx.ID, Payload: `{"NodeID":"node-a"}`})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// TestClaimJobFilteredKinds: Only takes those kinds, Except takes the others, an
// empty filter takes what ClaimJob does. The provision jobs of the creates are of
// another kind than the ones asked for.
func TestClaimJobFilteredKinds(t *testing.T) {
	s, own := genStore(t)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled'`) // the creates' provision jobs
	env := claimFilterJob(t, s, own, db.JobEnvironment)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled' WHERE kind <> $1`, db.JobEnvironment)
	other := claimFilterJob(t, s, own, db.JobEnvironment)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled' WHERE kind <> $1`, db.JobEnvironment) // its create's provision job
	genExec(t, s, `UPDATE jobs SET kind = $2 WHERE id = $1`, other.ID, db.JobProvision)
	ctx := t.Context()

	if _, err := s.ClaimJobFiltered(ctx, "w", time.Minute, db.ClaimFilter{Except: []db.JobKind{db.JobEnvironment, db.JobProvision}}); !errors.Is(err, db.ErrNoJobs) {
		t.Fatalf("Except of every kind: %v", err)
	}
	got, err := s.ClaimJobFiltered(ctx, "w", time.Minute, db.ClaimFilter{Except: []db.JobKind{db.JobEnvironment}})
	if err != nil || got.ID != other.ID {
		t.Fatalf("Except: %v %v", got.ID, err)
	}
	got, err = s.ClaimJobFiltered(ctx, "w", time.Minute, db.ClaimFilter{Only: []db.JobKind{db.JobEnvironment}})
	if err != nil || got.ID != env.ID {
		t.Fatalf("Only: %v %v", got.ID, err)
	}
	if _, err := s.ClaimJobFiltered(ctx, "w", time.Minute, db.ClaimFilter{}); !errors.Is(err, db.ErrNoJobs) {
		t.Fatalf("an empty filter after both: %v", err)
	}
}

// TestClaimJobFilteredAccountCap: one account has at most PerOwnerMax of the pool's
// jobs running, and another account's job is next however old the first's are.
func TestClaimJobFilteredAccountCap(t *testing.T) {
	s, a := genStore(t)
	b := owner(t, s)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled'`)
	var aJobs []db.Job
	for range 3 {
		aJobs = append(aJobs, claimFilterJob(t, s, a, db.JobEnvironment))
	}
	bJob := claimFilterJob(t, s, b, db.JobEnvironment)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled' WHERE kind <> $1`, db.JobEnvironment)
	f := db.ClaimFilter{Only: []db.JobKind{db.JobEnvironment}, PerOwnerMax: 2}
	ctx := t.Context()

	owners := func(j db.Job) uuid.UUID { return j.OwnerID }
	first, err := s.ClaimJobFiltered(ctx, "w", time.Minute, f)
	if err != nil || owners(first) != a {
		t.Fatalf("the oldest first: %v %v", first.OwnerID, err)
	}
	// With one of a's running, b's job comes before a's second.
	second, err := s.ClaimJobFiltered(ctx, "w", time.Minute, f)
	if err != nil || second.ID != bJob.ID {
		t.Fatalf("fair order: got %v (a's are %v %v %v), want b's", second.ID, aJobs[0].ID, aJobs[1].ID, aJobs[2].ID)
	}
	third, err := s.ClaimJobFiltered(ctx, "w", time.Minute, f)
	if err != nil || owners(third) != a {
		t.Fatalf("a's second: %v %v", third.OwnerID, err)
	}
	// a has two running: its third waits.
	if _, err := s.ClaimJobFiltered(ctx, "w", time.Minute, f); !errors.Is(err, db.ErrNoJobs) {
		t.Fatalf("a third of one account: %v", err)
	}
	// One of a's finishes and the third is free.
	if err := s.CompleteJob(ctx, first.ID, "w", first.LeaseToken); err != nil {
		t.Fatal(err)
	}
	last, err := s.ClaimJobFiltered(ctx, "w", time.Minute, f)
	if err != nil || owners(last) != a {
		t.Fatalf("after a finished: %v %v", last.OwnerID, err)
	}
}

// TestClaimJobFilteredNotOf: the kinds of NotOfKinds are not claimed for the
// accounts of NotOf, and nothing else changes: another kind of the same account,
// and the same kind of another account, are claimed. The skipped job is still
// queued with no attempt used.
func TestClaimJobFilteredNotOf(t *testing.T) {
	s, a := genStore(t)
	b := owner(t, s)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled'`)
	aStart := claimFilterJob(t, s, a, db.JobEnvironment)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled' WHERE kind <> $1`, db.JobEnvironment)
	genExec(t, s, `UPDATE jobs SET kind = $2 WHERE id = $1`, aStart.ID, db.JobResume)
	aStop := claimFilterJob(t, s, a, db.JobEnvironment)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled' WHERE kind NOT IN ($1, $2)`, db.JobEnvironment, db.JobResume)
	genExec(t, s, `UPDATE jobs SET kind = $2 WHERE id = $1`, aStop.ID, db.JobStop)
	bStart := claimFilterJob(t, s, b, db.JobEnvironment)
	genExec(t, s, `UPDATE jobs SET state = 'cancelled' WHERE kind NOT IN ($1, $2, $3)`, db.JobEnvironment, db.JobResume, db.JobStop)
	genExec(t, s, `UPDATE jobs SET kind = $2 WHERE id = $1`, bStart.ID, db.JobResume)
	f := db.ClaimFilter{NotOf: []uuid.UUID{a}, NotOfKinds: []db.JobKind{db.JobProvision, db.JobResume}}
	ctx := t.Context()

	claimed := map[uuid.UUID]bool{}
	for range 2 {
		got, err := s.ClaimJobFiltered(ctx, "w", time.Minute, f)
		if err != nil {
			t.Fatal(err)
		}
		claimed[got.ID] = true
	}
	if !claimed[aStop.ID] || !claimed[bStart.ID] {
		t.Fatalf("claimed %v, want a's stop %v and b's start %v", claimed, aStop.ID, bStart.ID)
	}
	if _, err := s.ClaimJobFiltered(ctx, "w", time.Minute, f); !errors.Is(err, db.ErrNoJobs) {
		t.Fatalf("a's start was claimed: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE id = $1 AND state = 'queued' AND attempts = 0`, aStart.ID); n != 1 {
		t.Fatal("a's start is no longer queued without an attempt")
	}
	got, err := s.ClaimJobFiltered(ctx, "w", time.Minute, db.ClaimFilter{NotOfKinds: f.NotOfKinds})
	if err != nil || got.ID != aStart.ID {
		t.Fatalf("without accounts the kinds are claimed: %v %v", got.ID, err)
	}
}
