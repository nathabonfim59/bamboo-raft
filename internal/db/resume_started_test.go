package db_test

import (
	"encoding/json/v2"
	"errors"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestMarkResumeStarted: only the live claim of a resume job sets Started, and
// nothing else in the payload changes. PostgreSQL only (dbtest.Open).
func TestMarkResumeStarted(t *testing.T) {
	s, own := genStore(t)
	sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	phase1Stopped(t, s, own, sbx)
	if _, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID}); err != nil {
		t.Fatal(err)
	}
	job := phase1ClaimKind(t, s, "mark-worker", db.JobResume)
	read := func() (p db.ResumePayload) {
		t.Helper()
		j, err := s.LatestSandboxJob(t.Context(), own, sbx.ID, db.JobResume)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(j.Payload), &p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	want := read()
	if want.Started {
		t.Fatal("a new resume is already started")
	}
	if err := s.MarkResumeStarted(t.Context(), job.ID, "mark-worker", uuid.NewV7()); !errors.Is(err, db.ErrJobNotLeased) {
		t.Fatalf("mark with another token = %v, want ErrJobNotLeased", err)
	}
	if read().Started {
		t.Fatal("a stale claim marked the job")
	}
	if err := s.MarkResumeStarted(t.Context(), job.ID, "mark-worker", job.LeaseToken); err != nil {
		t.Fatal(err)
	}
	want.Started = true
	if got := read(); got != want {
		t.Fatalf("payload = %+v, want %+v", got, want)
	}

	other := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	if _, _, _, _, err := s.AcceptSandboxStop(t.Context(), own, other.ID, false); err != nil {
		t.Fatal(err)
	}
	stop := phase1ClaimKind(t, s, "mark-worker", db.JobStop)
	if err := s.MarkResumeStarted(t.Context(), stop.ID, "mark-worker", stop.LeaseToken); !errors.Is(err, db.ErrJobNotLeased) {
		t.Fatalf("mark of a stop job = %v, want ErrJobNotLeased", err)
	}
}
