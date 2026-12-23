package db_test

// What placement asks before a start is admitted. Needs BBRAFT_TEST_DATABASE_URL.

import (
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// TestStartNeedsBeforeAdmission: the answer before the admission is the one the
// admitted sandbox gives, on every path and for every choice. "open" passes
// nothing, base and dev do.
func TestStartNeedsBeforeAdmission(t *testing.T) {
	f := startSetup(t)
	ctx := t.Context()
	open, noEnv := db.EnvironmentChoice{Name: "open"}, db.EnvironmentChoice{NoEnv: true}

	// generationOf is a completed generation of a sandbox that ran under c.
	generationOf := func(t *testing.T, own uuid.UUID, c db.EnvironmentChoice) (db.Sandbox, db.Generation) {
		t.Helper()
		sbx, claim := f.provisioning(t, db.CreateSandboxParams{Owner: own, Environment: c})
		_, sbx = f.apply(t, sbx, claim)
		return sbx, genComplete(t, f.s, own, sbx.ID, time.Now())
	}
	baseSbx, baseGen := generationOf(t, f.own, db.EnvironmentChoice{})
	openSbx, openGen := generationOf(t, f.own, open)
	// A copy of another account's disk, stopped before its scrub: only the mark in
	// its generation says so, since the generation is this account's.
	unscrubbed, _ := f.provisioning(t, db.CreateSandboxParams{Environment: open})
	genExec(t, f.s, `UPDATE sandboxes SET disk_foreign = true WHERE id = $1`, unscrubbed.ID)
	unscrubbedGen := genComplete(t, f.s, f.own, unscrubbed.ID, time.Now())

	check := func(t *testing.T, r db.StartRequest, want bool, admitted func() db.Sandbox) {
		t.Helper()
		r.Owner = f.own
		got, err := f.s.StartNeedsEnvironment(ctx, r)
		if err != nil || got != want {
			t.Fatalf("before: %v (%v), want %v", got, err, want)
		}
		sbx := admitted()
		if got, err := f.s.SandboxNeedsEnvironment(ctx, f.own, sbx.ID); err != nil || got != want {
			t.Fatalf("after: %v (%v), want %v", got, err, want)
		}
	}

	t.Run("create", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			choice db.EnvironmentChoice
			want   bool
		}{{"default", db.EnvironmentChoice{}, true}, {"passes nothing", open, false}, {"noEnv", noEnv, false}} {
			t.Run(tc.name, func(t *testing.T) {
				check(t, db.StartRequest{Environment: tc.choice}, tc.want, func() db.Sandbox {
					return create(t, f.s, db.CreateSandboxParams{Owner: f.own, Environment: tc.choice}).Sandbox
				})
			})
		}
	})
	t.Run("create from a generation", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			gen    db.Generation
			choice db.EnvironmentChoice
			want   bool
		}{
			{"same environment, passes nothing", openGen, open, false},
			{"another environment's disk", baseGen, open, true},
			{"noEnv on a clean disk of open", openGen, noEnv, true},
			{"default", openGen, db.EnvironmentChoice{}, true},
			{"a copy that was never scrubbed", unscrubbedGen, open, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				check(t, db.StartRequest{Environment: tc.choice, GenerationID: &tc.gen.ID}, tc.want, func() db.Sandbox {
					return create(t, f.s, db.CreateSandboxParams{
						Owner: f.own, Environment: tc.choice, FromManifest: tc.gen.ManifestKey, SourceGenerationID: &tc.gen.ID,
					}).Sandbox
				})
			})
		}
	})
	t.Run("another account's copy", func(t *testing.T) {
		_, foreign := generationOf(t, owner(t, f.s), noEnv)
		got, err := f.s.StartNeedsEnvironment(ctx, db.StartRequest{Owner: f.own, Environment: open, GenerationID: &foreign.ID})
		if err != nil || !got {
			t.Fatalf("needs %v (%v), want a scrub", got, err)
		}
	})
	t.Run("fork", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			source db.Sandbox
			gen    db.Generation
			choice db.EnvironmentChoice
			want   bool
		}{
			{"inherits what passes", baseSbx, baseGen, db.EnvironmentChoice{}, true},
			{"inherits what passes nothing", openSbx, openGen, db.EnvironmentChoice{}, false},
			{"into an environment", openSbx, openGen, db.EnvironmentChoice{Name: "dev"}, true},
			{"into noEnv", openSbx, openGen, noEnv, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fork := func() db.Sandbox {
					p := forkAdmitParams(f.own, tc.source.ID)
					p.IdempotencyKey, p.RequestSHA256, p.Environment = "", nil, tc.choice
					res, err := f.s.AdmitFork(ctx, p)
					if err != nil {
						t.Fatal(err)
					}
					job := phase1ClaimKind(t, f.s, "fork-worker", db.JobFork)
					if _, err := f.s.StartFork(ctx, job.ID, "fork-worker", job.LeaseToken, db.StartForkParams{
						ForkID: res.Sandbox.ID, Owner: f.own, SourceID: tc.source.ID, NodeID: "node-a", GenerationID: tc.gen.ID,
					}); err != nil {
						t.Fatal(err)
					}
					return res.Sandbox
				}
				// A live source's generation is cut later: its own disk answers.
				check(t, db.StartRequest{Environment: tc.choice, SandboxID: tc.source.ID}, tc.want, fork)
				check(t, db.StartRequest{Environment: tc.choice, SandboxID: tc.source.ID, GenerationID: &tc.gen.ID}, tc.want, fork)
			})
		}
	})
	t.Run("resume", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			from   db.EnvironmentChoice
			choice db.EnvironmentChoice
			want   bool
		}{
			{"keeps what passes", db.EnvironmentChoice{}, db.EnvironmentChoice{}, true},
			{"keeps what passes nothing", open, db.EnvironmentChoice{}, false},
			{"into an environment", open, db.EnvironmentChoice{Name: "dev"}, true},
			{"out of one that passed", db.EnvironmentChoice{}, open, true},
			{"noEnv stays", noEnv, db.EnvironmentChoice{Name: "dev"}, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sbx, claim := f.provisioning(t, db.CreateSandboxParams{Environment: tc.from})
				_, sbx = f.apply(t, sbx, claim)
				f.stopped(t, sbx)
				check(t, db.StartRequest{Environment: tc.choice, SandboxID: sbx.ID}, tc.want, func() db.Sandbox {
					acc, err := f.s.AcceptSandboxResume(ctx, db.ResumeParams{Owner: f.own, SandboxID: sbx.ID, Environment: tc.choice})
					if err != nil {
						t.Fatal(err)
					}
					return acc.Sandbox
				})
			})
		}
	})
	t.Run("refusals", func(t *testing.T) {
		missing := uuid.NewV7()
		gone, err := f.s.CreateEnvironment(ctx, f.own, "gone")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.s.DeleteEnvironment(ctx, f.own, gone.ID); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			r    db.StartRequest
			want error
		}{
			{"no owner", db.StartRequest{}, db.ErrNoOwner},
			{"unknown environment", db.StartRequest{Owner: f.own, Environment: db.EnvironmentChoice{Name: "nope"}}, db.ErrUnknownEnvironment},
			{"deleted environment", db.StartRequest{Owner: f.own, Environment: db.EnvironmentChoice{Name: "gone"}}, db.ErrUnknownEnvironment},
			{"unknown environment with noEnv", db.StartRequest{Owner: f.own, Environment: db.EnvironmentChoice{Name: "nope", NoEnv: true}}, db.ErrUnknownEnvironment},
			{"another account's sandbox", db.StartRequest{Owner: owner(t, f.s), SandboxID: baseSbx.ID}, db.ErrNotFound},
			{"no such generation", db.StartRequest{Owner: f.own, GenerationID: &missing}, db.ErrSnapshotNotFound},
			{"no such saved copy", db.StartRequest{Owner: f.own, SavedSnapshotID: &missing}, db.ErrSnapshotNotFound},
		} {
			if _, err := f.s.StartNeedsEnvironment(ctx, tc.r); !errors.Is(err, tc.want) {
				t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
			}
		}
	})
	t.Run("an account without a default environment gets one", func(t *testing.T) {
		own := owner(t, f.s)
		if got, err := f.s.StartNeedsEnvironment(ctx, db.StartRequest{Owner: own}); err != nil || got {
			t.Fatalf("needs %v (%v)", got, err)
		}
	})
}

// TestStartSandboxCounts: by version, only this environment's, only active
// sandboxes, only the account's.
func TestStartSandboxCounts(t *testing.T) {
	f := startSetup(t)
	ctx := t.Context()
	dev := db.EnvironmentChoice{Name: "dev"}
	states := []db.SandboxState{
		db.StateProvisioning, db.StateProvisioned, db.StateReady,
		db.StateArchiving, db.StateArchived, db.StateError,
	}
	for _, state := range states {
		sbx := create(t, f.s, db.CreateSandboxParams{ID: ids.Sandbox(), Owner: f.own, Environment: dev}).Sandbox
		genExec(t, f.s, `UPDATE sandboxes SET state = $2 WHERE id = $1`, sbx.ID, state)
	}
	create(t, f.s, db.CreateSandboxParams{Owner: f.own}) // base
	newer := startEnv(t, f.s, f.own, f.dev.EnvironmentID, "dev", false)
	create(t, f.s, db.CreateSandboxParams{Owner: f.own, Environment: dev})

	got, err := f.s.SandboxCounts(ctx, f.own, f.dev.EnvironmentID)
	if err != nil || len(got) != 2 || got[f.dev.ID] != 3 || got[newer.ID] != 1 {
		t.Fatalf("counts %v (%v), want 3 at the old version and 1 at the new one", got, err)
	}
	if got, err := f.s.SandboxCounts(ctx, owner(t, f.s), f.dev.EnvironmentID); err != nil || len(got) != 0 {
		t.Fatalf("another account's counts %v (%v)", got, err)
	}
}
