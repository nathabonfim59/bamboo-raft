package db_test

// Sharing in the store (share.go), whose SSH keys may be in a sandbox
// (ssh_keys.go), and the marks of a sandbox whose logins a start must wipe
// (start_environment.go): migration 00075. They need BBRAFT_TEST_DATABASE_URL and
// skip without it. Every helper carries the shareDB prefix.

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	shareDBMigration = 75
	shareDBBefore    = 74
)

// shareDBFinger is the fingerprint of a made-up key.
func shareDBFinger(name string) string {
	sum := sha256.Sum256([]byte(name))
	return "SHA256:" + base64.RawStdEncoding.EncodeToString(sum[:])
}

// shareDBReady makes a ready sandbox of person in the org's wallet.
func shareDBReady(t *testing.T, f accessDBOrg, person uuid.UUID, visibility db.SandboxVisibility, env map[string]string) db.Sandbox {
	t.Helper()
	return phase1CreateReady(t, f.s, f.org, db.CreateSandboxParams{CreatedBy: person, Visibility: visibility, Env: env})
}

// shareDBAddKey records a key of person whose call to the node has ended.
func shareDBAddKey(t *testing.T, f accessDBOrg, sandboxID string, person uuid.UUID, name string) {
	t.Helper()
	if _, err := f.s.BeginSSHKey(t.Context(), db.SSHKeyAdd{
		Owner: f.org, SandboxID: sandboxID, Person: person, Fingerprint: shareDBFinger(name),
	}); err != nil {
		t.Fatalf("begin the key %s: %v", name, err)
	}
	shareDBCallsEnded(t, f.s, sandboxID)
}

// shareDBCallsEnded lets the time pass in which an add could still arrive.
func shareDBCallsEnded(t *testing.T, s *db.Store, sandboxID string) {
	t.Helper()
	genExec(t, s, `UPDATE sandbox_ssh_keys SET add_deadline = now() - interval '1 second' WHERE sandbox_id = $1`, sandboxID)
}

func shareDBDue(t *testing.T, f accessDBOrg, sandboxID string) db.SSHKeyRemoval {
	t.Helper()
	due, err := f.s.DueSSHKeys(t.Context(), f.org, sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	return due
}

// shareDBAccessJobs is how many jobs that remove keys were queued for a sandbox.
func shareDBAccessJobs(t *testing.T, s *db.Store, sandboxID string) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2`, sandboxID, db.JobAccess)
}

func shareDBReload(t *testing.T, f accessDBOrg, sandboxID string) db.Sandbox {
	t.Helper()
	sbx, err := f.s.Sandbox(t.Context(), f.org, sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	return sbx
}

func shareDBShare(t *testing.T, f accessDBOrg, sandboxID string) db.ShareResult {
	t.Helper()
	return shareDBShareWith(t, f, sandboxID, false)
}

// shareDBShareWith is shareDBShare with the wipe option.
func shareDBShareWith(t *testing.T, f accessDBOrg, sandboxID string, wipe bool) db.ShareResult {
	t.Helper()
	out, err := f.s.ShareSandbox(t.Context(), f.org, sandboxID, wipe)
	if err != nil {
		t.Fatalf("share, wipe %v: %v", wipe, err)
	}
	return out
}

func shareDBUnshare(t *testing.T, f accessDBOrg, sandboxID string) db.Sandbox {
	t.Helper()
	out, err := f.s.UnshareSandbox(t.Context(), f.org, sandboxID)
	if err != nil {
		t.Fatalf("unshare: %v", err)
	}
	return out
}

// TestSSHKeysSchemaConstraints proves the checks of 00075, each on its own
// assertion: the SQLSTATE the statement must fail with.
func TestSSHKeysSchemaConstraints(t *testing.T) {
	f := accessDBSetup(t)
	sbx := shareDBReady(t, f, f.creator, db.VisibilityShared, nil).ID
	shareDBAddKey(t, f, sbx, f.mate, "mate")
	snapshot := insertSnapshot(t, f.s, f.org, sbx, "named", orgsDBArtifact(), 1)
	const key = `INSERT INTO sandbox_ssh_keys (sandbox_id, owner_id, added_by, fingerprint, add_deadline) VALUES ($1, $2, $3, $4, now())`
	const saved = `INSERT INTO saved_snapshot_ssh_keys (saved_snapshot_id, owner_id, added_by, fingerprint) VALUES ($1, $2, $3, $4)`
	for _, tc := range []struct {
		name string
		sql  string
		args []any
		code string
	}{
		{"a key that is no fingerprint", key, []any{sbx, f.org, f.mate, "ssh-ed25519 AAAA"}, "23514"},
		{"a key of no sandbox", key, []any{"bx_22222222", f.org, f.mate, shareDBFinger("a")}, "23503"},
		{"a key of no wallet", key, []any{sbx, uuid.NewV7(), f.mate, shareDBFinger("a")}, "23503"},
		{"a key of nobody", key, []any{sbx, f.org, uuid.NewV7(), shareDBFinger("a")}, "23503"},
		{"one person's key twice", key, []any{sbx, f.org, f.mate, shareDBFinger("mate")}, "23505"},
		{"a key without a deadline", `UPDATE sandbox_ssh_keys SET add_deadline = NULL WHERE sandbox_id = $1`, []any{sbx}, "23502"},
		{"a key removed while its call can arrive", `UPDATE sandbox_ssh_keys
			SET removed_at = now(), add_deadline = now() + interval '1 minute' WHERE sandbox_id = $1`, []any{sbx}, "23514"},
		{"a saved key that is no fingerprint", saved, []any{snapshot, f.org, f.mate, "SHA256:short"}, "23514"},
		{"a saved key of no snapshot", saved, []any{uuid.NewV7(), f.org, f.mate, shareDBFinger("a")}, "23503"},
		{"a sandbox without a say about its logins", `UPDATE sandboxes SET foreign_logins = NULL WHERE id = $1`, []any{sbx}, "23502"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.s.Pool().Exec(t.Context(), tc.sql, tc.args...)
			if got := orgsDBCode(err); got != tc.code {
				t.Fatalf("SQLSTATE = %q (%v), want %s", got, err, tc.code)
			}
		})
	}
}

// TestSSHKeysMigration: 00075 rolls back and comes again, first without a sandbox.
// It marks what was recorded while only the creator could use a sandbox, and its
// rollback refuses while a key or a wipe is recorded.
func TestSSHKeysMigration(t *testing.T) {
	f := accessDBSetup(t)
	provider := phase1Provider(t, f.s)
	if _, err := provider.DownTo(t.Context(), shareDBBefore); err != nil {
		t.Fatalf("down without a sandbox: %v", err)
	}
	if _, err := provider.UpTo(t.Context(), shareDBMigration); err != nil {
		t.Fatalf("up without a sandbox: %v", err)
	}
	private := shareDBReady(t, f, f.creator, db.VisibilityPrivate, nil).ID
	shared := shareDBReady(t, f, f.creator, db.VisibilityShared, nil).ID
	for _, id := range []string{private, shared} {
		sweepCommand(t, f.s, f.org, id, db.CommandModeSync, false, time.Minute)
	}
	snapshot := insertSnapshot(t, f.s, f.org, shared, "named", orgsDBArtifact(), 1)
	set := func(assignment string) func(*testing.T) {
		return func(t *testing.T) { genExec(t, f.s, `UPDATE sandboxes SET `+assignment+` WHERE id = $1`, shared) }
	}
	for _, tt := range []struct {
		name       string
		set, clear func(*testing.T)
		want       string
	}{
		{
			"a key in a sandbox", func(t *testing.T) {
				// Not with the store, which is written for the newest schema.
				genExec(t, f.s, `INSERT INTO sandbox_ssh_keys (sandbox_id, owner_id, added_by, fingerprint, add_deadline)
					VALUES ($1, $2, $3, $4, now())`, shared, f.org, f.mate, shareDBFinger("mate"))
			},
			func(t *testing.T) { genExec(t, f.s, `DELETE FROM sandbox_ssh_keys`) }, "sandbox_ssh_keys has a row",
		},
		{
			"a key in a saved snapshot", func(t *testing.T) {
				genExec(t, f.s, `INSERT INTO saved_snapshot_ssh_keys (saved_snapshot_id, owner_id, added_by, fingerprint)
					VALUES ($1, $2, $3, $4)`, snapshot, f.org, f.mate, shareDBFinger("mate"))
			},
			func(t *testing.T) { genExec(t, f.s, `DELETE FROM saved_snapshot_ssh_keys`) }, "saved_snapshot_ssh_keys has a row",
		},
		{"a wiped generation", set(`logins_wiped_generation = -1`), set(`logins_wiped_generation = NULL`), "a row of sandboxes"},
		{"a wipe that began", set(`logins_wipe_start = 0`), set(`logins_wipe_start = NULL`), "a row of sandboxes"},
		{"foreign logins", set(`foreign_logins = true`), set(`foreign_logins = false`), "a row of sandboxes"},
	} {
		if !t.Run(tt.name, func(t *testing.T) {
			tt.set(t)
			_, err := provider.DownTo(t.Context(), shareDBBefore)
			if err == nil || !strings.Contains(err.Error(), "cannot roll back the SSH key records: "+tt.want) {
				t.Fatalf("down = %v, want a refusal with %q", err, tt.want)
			}
			if version := phase1SchemaVersion(t, f.s); version != shareDBMigration {
				t.Fatalf("schema version after the refusal: %d, want %d", version, shareDBMigration)
			}
			tt.clear(t)
		}) {
			return // the schema may be rolled back: the rest would fail on that
		}
	}
	if _, err := provider.DownTo(t.Context(), shareDBBefore); err != nil {
		t.Fatalf("down: %v", err)
	}
	for _, table := range []string{"command_records", "sandbox_events"} {
		genExec(t, f.s, `UPDATE `+table+` SET private = false`)
	}
	if _, err := provider.UpTo(t.Context(), shareDBMigration); err != nil {
		t.Fatalf("up: %v", err)
	}
	for _, table := range []string{"command_records", "sandbox_events"} {
		for id, want := range map[string]bool{private: true, shared: false} {
			all := count(t, f.s, `SELECT count(*) FROM `+table+` WHERE sandbox_id = $1`, id)
			marked := count(t, f.s, `SELECT count(*) FROM `+table+` WHERE sandbox_id = $1 AND private`, id)
			if all == 0 || want && marked != all || !want && marked != 0 {
				t.Errorf("%s of a sandbox private=%v: %d of %d rows are marked", table, want, marked, all)
			}
		}
	}
}

// TestDueSSHKeys: whose key must leave a sandbox after each change that ends
// somebody's use of it, and that the change queues the job that removes it.
func TestDueSSHKeys(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(t *testing.T, f accessDBOrg, sandboxID string)
		// due are the keys that must go, jobs whether the change queues a job.
		due  []string
		jobs bool
	}{
		{name: "nothing changed", change: func(*testing.T, accessDBOrg, string) {}},
		{
			name: "member removed", due: []string{"mate"}, jobs: true,
			change: func(t *testing.T, f accessDBOrg, _ string) {
				if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "member left", due: []string{"mate"}, jobs: true,
			change: func(t *testing.T, f accessDBOrg, _ string) {
				if err := f.s.RemoveMember(t.Context(), f.mate, f.org, f.mate); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "member suspended", due: []string{"mate"}, jobs: true,
			change: func(t *testing.T, f accessDBOrg, _ string) {
				if _, err := f.s.SetSuspended(t.Context(), f.mate, true); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			// The job takes the raw ports back; the keys stay.
			name: "organization suspended", jobs: true,
			change: func(t *testing.T, f accessDBOrg, _ string) {
				if _, err := f.s.SetSuspended(t.Context(), f.org, true); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unshared", due: []string{"mate"}, jobs: true,
			change: func(t *testing.T, f accessDBOrg, id string) { shareDBUnshare(t, f, id) },
		},
		{
			name: "logins arrived", due: []string{"mate"},
			change: func(t *testing.T, f accessDBOrg, id string) {
				genExec(t, f.s, `UPDATE sandboxes SET holds_creator_logins = true WHERE id = $1`, id)
			},
		},
		{
			// The creator may have the same key, and a key is in the guest once:
			// nothing has to go, so no job is queued either.
			name: "a key of two people",
			change: func(t *testing.T, f accessDBOrg, id string) {
				genExec(t, f.s, `DELETE FROM sandbox_ssh_keys WHERE sandbox_id = $1`, id)
				shareDBAddKey(t, f, id, f.creator, "both")
				shareDBAddKey(t, f, id, f.mate, "both")
				if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := accessDBSetup(t)
			id := shareDBReady(t, f, f.creator, db.VisibilityShared, nil).ID
			shareDBAddKey(t, f, id, f.creator, "creator")
			shareDBAddKey(t, f, id, f.mate, "mate")
			tt.change(t, f, id)
			var want []string
			for _, name := range tt.due {
				want = append(want, shareDBFinger(name))
			}
			if got := shareDBDue(t, f, id).Fingerprints; !slices.Equal(got, want) {
				t.Errorf("due keys = %v, want %v", got, want)
			}
			if got := shareDBAccessJobs(t, f.s, id) > 0; got != tt.jobs {
				t.Errorf("a job was queued: %v, want %v", got, tt.jobs)
			}
		})
	}
}

// TestSSHKeyRefused: a person who may not use the sandbox records no key.
func TestSSHKeyRefused(t *testing.T) {
	f := accessDBSetup(t)
	id := shareDBReady(t, f, f.creator, db.VisibilityPrivate, nil).ID
	for name, person := range map[string]uuid.UUID{"a teammate": f.mate, "a stranger": owner(t, f.s)} {
		if _, err := f.s.BeginSSHKey(t.Context(), db.SSHKeyAdd{
			Owner: f.org, SandboxID: id, Person: person, Fingerprint: shareDBFinger(name),
		}); !errors.Is(err, db.ErrSSHKeyRefused) {
			t.Errorf("a key of %s in a private sandbox = %v, want ErrSSHKeyRefused", name, err)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM sandbox_ssh_keys`); n != 0 {
		t.Errorf("%d refused keys were recorded", n)
	}
}

// TestSSHKeyRemovalWaitsForItsCall: a removal that was planned while the call that
// adds the key could still arrive does not end the key; the next one does.
func TestSSHKeyRemovalWaitsForItsCall(t *testing.T) {
	f := accessDBSetup(t)
	id := shareDBReady(t, f, f.creator, db.VisibilityShared, nil).ID
	if _, err := f.s.BeginSSHKey(t.Context(), db.SSHKeyAdd{
		Owner: f.org, SandboxID: id, Person: f.mate, Fingerprint: shareDBFinger("mate"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	remove := func() int {
		t.Helper()
		due := shareDBDue(t, f, id)
		if err := f.s.SSHKeysRemoved(t.Context(), f.org, id, due, false); err != nil {
			t.Fatal(err)
		}
		return len(shareDBDue(t, f, id).Fingerprints)
	}
	if n := remove(); n != 1 {
		t.Errorf("%d keys are due while the add can still arrive, want 1", n)
	}
	shareDBCallsEnded(t, f.s, id)
	if n := remove(); n != 0 {
		t.Errorf("%d keys are due after a removal that nothing can undo, want 0", n)
	}
}

// TestSSHKeysOfCopies: a disk carries its keys, so a sandbox made from a copy
// answers for the keys of the one it was copied from, those removed since too.
func TestSSHKeysOfCopies(t *testing.T) {
	f := accessDBSetup(t)
	id := shareDBReady(t, f, f.creator, db.VisibilityShared, nil).ID
	shareDBAddKey(t, f, id, f.mate, "mate")
	gen := genComplete(t, f.s, f.org, id, time.Now().UTC())
	saved, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: f.org, CreatedBy: f.creator, SandboxID: id, Name: "saved", GenerationBacked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM saved_snapshot_ssh_keys WHERE saved_snapshot_id = $1 AND fingerprint = $2`,
		saved.ID, shareDBFinger("mate")); n != 1 {
		t.Errorf("the saved snapshot has %d rows of the key, want 1", n)
	}
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SSHKeysRemoved(t.Context(), f.org, id, shareDBDue(t, f, id), false); err != nil {
		t.Fatal(err)
	}
	if due := shareDBDue(t, f, id).Fingerprints; len(due) != 0 {
		t.Fatalf("control: %v is still due in the source", due)
	}
	fork := create(t, f.s, db.CreateSandboxParams{
		Owner: f.org, CreatedBy: f.creator, Visibility: db.VisibilityShared,
		FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID,
	}).Sandbox
	if due := shareDBDue(t, f, fork.ID).Fingerprints; !slices.Equal(due, []string{shareDBFinger("mate")}) {
		t.Errorf("due in the copy = %v, want the removed member's key", due)
	}
	if needs, err := f.s.SandboxNeedsEnvironment(t.Context(), f.org, fork.ID); err != nil || !needs {
		t.Errorf("the copy may start on a node that cannot hold its ingress: %v, %v", needs, err)
	}
}

// TestShareSandbox: what a share does to a sandbox with and without its creator's
// logins, running and stopped, and who cannot be shared.
func TestShareSandbox(t *testing.T) {
	env := map[string]string{"OWN": "value"}
	for _, tt := range []struct {
		name             string
		env              map[string]string
		stopped          bool
		restart, pending bool
	}{
		{name: "without logins"},
		{name: "with logins, running", env: env, restart: true, pending: true},
		{name: "with logins, stopped", env: env, stopped: true, pending: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := accessDBSetup(t)
			sbx := shareDBReady(t, f, f.creator, db.VisibilityPrivate, tt.env)
			if stored := psamplesStore(t, f.s, *sbx.NodeID, psamplesSample(sbx.ID, time.Now(), 1)); len(stored) != 1 {
				t.Fatalf("control: %d samples were stored, want 1", len(stored))
			}
			if tt.stopped {
				phase1Stopped(t, f.s, f.org, sbx)
			}
			for range 2 { // a repeat answers the same
				got := shareDBShare(t, f, sbx.ID)
				if got.RestartRequired != tt.restart {
					t.Errorf("restart required = %v, want %v", got.RestartRequired, tt.restart)
				}
				s := got.Sandbox
				if s.Visibility != db.VisibilityShared || s.MadePrivate || s.HoldsCreatorLogins != tt.pending || s.WipePending != tt.pending ||
					s.NoEnv != tt.pending || tt.pending && s.EnvironmentVersionID != nil {
					t.Errorf("shared: %s made private %v, holds %v, wipe %v, no env %v; want shared with logins=%v",
						s.Visibility, s.MadePrivate, s.HoldsCreatorLogins, s.WipePending, s.NoEnv, tt.pending)
				}
			}
			if n := count(t, f.s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND env_sealed IS NOT NULL`, sbx.ID); n != 0 {
				t.Error("the shared sandbox keeps its creator's variables")
			}
			if n := count(t, f.s, `SELECT count(*) FROM process_samples WHERE sandbox_id = $1`, sbx.ID); n != 0 {
				t.Error("the shared sandbox shows the process list from before")
			}
		})
	}
	t.Run("refused", func(t *testing.T) {
		f := accessDBSetup(t)
		personal := phase1CreateReady(t, f.s, f.creator, db.CreateSandboxParams{}).ID
		for name, call := range map[string]func(own uuid.UUID, id string) error{
			"share": func(own uuid.UUID, id string) error {
				_, err := f.s.ShareSandbox(t.Context(), own, id, true)
				return err
			},
			"unshare": func(own uuid.UUID, id string) error { _, err := f.s.UnshareSandbox(t.Context(), own, id); return err },
		} {
			if err := call(f.creator, personal); !errors.Is(err, db.ErrNotOrgSandbox) {
				t.Errorf("%s of a personal sandbox = %v, want ErrNotOrgSandbox", name, err)
			}
			if err := call(f.org, personal); !errors.Is(err, db.ErrNotFound) {
				t.Errorf("%s of another wallet's sandbox = %v, want ErrNotFound", name, err)
			}
		}
	})
}

// TestShareWipeOption: a share with the wipe option marks a sandbox that the
// server delivered no logins to, private or shared already. One that runs asks for
// a restart, and when the others could use it their keys leave it now. The
// environment, which passes none of the creator's logins, stays. A repeat without
// the option changes nothing of that.
func TestShareWipeOption(t *testing.T) {
	for _, tt := range []struct {
		name    string
		from    db.SandboxVisibility
		stopped bool
		jobs    int64
	}{
		{name: "private, running", from: db.VisibilityPrivate},
		{name: "private, stopped", from: db.VisibilityPrivate, stopped: true},
		{name: "shared, running", from: db.VisibilityShared, jobs: 1},
		{name: "shared, stopped", from: db.VisibilityShared, stopped: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := accessDBSetup(t)
			env, err := f.s.CreateEnvironmentAs(t.Context(), f.creator, f.org, "dev", nil)
			if err != nil {
				t.Fatal(err)
			}
			version := f.setVar(t, env.ID, "FROM", "org")
			sbx := phase1CreateReady(t, f.s, f.org, db.CreateSandboxParams{
				CreatedBy: f.creator, Visibility: tt.from, Environment: db.EnvironmentChoice{ID: env.ID},
			})
			if sbx.HoldsCreatorLogins || sbx.WipePending {
				t.Fatal("control: the sandbox is marked before the share")
			}
			if tt.from == db.VisibilityShared {
				shareDBAddKey(t, f, sbx.ID, f.mate, "mate")
			}
			if tt.stopped {
				phase1Stopped(t, f.s, f.org, sbx)
			}
			for _, wipe := range []bool{true, false} {
				got := shareDBShareWith(t, f, sbx.ID, wipe)
				if got.RestartRequired == tt.stopped {
					t.Errorf("wipe %v: restart required = %v, want %v", wipe, got.RestartRequired, !tt.stopped)
				}
				s := got.Sandbox
				if s.Visibility != db.VisibilityShared || !s.HoldsCreatorLogins || !s.WipePending || !s.WipesLogins() {
					t.Errorf("wipe %v: %s, holds logins %v, wipe pending %v; want shared with both marks",
						wipe, s.Visibility, s.HoldsCreatorLogins, s.WipePending)
				}
				startPinned(t, s, version.ID, false)
				if n := shareDBAccessJobs(t, f.s, sbx.ID); n != tt.jobs {
					t.Errorf("wipe %v: %d jobs that remove keys were queued, want %d", wipe, n, tt.jobs)
				}
			}
			if due := shareDBDue(t, f, sbx.ID); tt.from == db.VisibilityShared && len(due.Fingerprints) != 1 {
				t.Errorf("%d keys are due to leave the sandbox, want the teammate's", len(due.Fingerprints))
			}
		})
	}
}

// TestShareWipeOptionStart: the start after a share with the wipe option wipes,
// applies the environment that stayed, and clears the marks.
func TestShareWipeOptionStart(t *testing.T) {
	f := accessDBSetup(t)
	env, err := f.s.CreateEnvironmentAs(t.Context(), f.creator, f.org, "dev", nil)
	if err != nil {
		t.Fatal(err)
	}
	f.setVar(t, env.ID, "FROM", "org")
	sbx, claim := startFixture{s: f.s, own: f.org}.provisioning(t, db.CreateSandboxParams{
		CreatedBy: f.creator, Visibility: db.VisibilityPrivate, Environment: db.EnvironmentChoice{ID: env.ID},
	})
	shareDBShareWith(t, f, sbx.ID, true)
	plan, got := shareDBStart(t, f, sbx, claim, nil)
	if !plan.Wipe || !plan.Scrub {
		t.Errorf("the start wipes: %v (scrub %v), want both", plan.Wipe, plan.Scrub)
	}
	if plan.Env["FROM"] != "org" {
		t.Error("the start does not apply the environment that stayed")
	}
	if got.WipePending || got.HoldsCreatorLogins {
		t.Errorf("after the start: wipe pending %v, holds logins %v, want neither", got.WipePending, got.HoldsCreatorLogins)
	}
}

// TestShareErasesMemory: a memory snapshot does not outlive a change of who may
// use its sandbox.
func TestShareErasesMemory(t *testing.T) {
	f := accessDBSetup(t)
	memEraseNode(t, f.s, "node-a", "key-1")
	for _, tt := range []struct {
		name   string
		from   db.SandboxVisibility
		change func(t *testing.T, id string)
	}{
		{"share", db.VisibilityPrivate, func(t *testing.T, id string) { shareDBShare(t, f, id) }},
		{"unshare", db.VisibilityShared, func(t *testing.T, id string) { shareDBUnshare(t, f, id) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			id := shareDBReady(t, f, f.creator, tt.from, nil).ID
			_, _, memory := memEraseKept(t, f.s, f.org, id)
			tt.change(t, id)
			memEraseGone(t, f.s, f.org, id, memory, "node-a", db.MemoryRefusedSharing)
		})
	}
}

// TestPrivateCommands: a command is private when it was recorded while only the
// creator could use the sandbox, or still ran when that began, and the list
// leaves it out when asked to.
func TestPrivateCommands(t *testing.T) {
	f := accessDBSetup(t)
	id := shareDBReady(t, f, f.creator, db.VisibilityPrivate, nil).ID
	run := func(ended bool) string {
		t.Helper()
		command := sweepCommand(t, f.s, f.org, id, db.CommandModeSync, false, time.Minute)
		if ended {
			genExec(t, f.s, `UPDATE command_records SET status = 'exited', exit_code = 0, finished_at = now() WHERE id = $1`, command)
		}
		return command
	}
	before := run(true)
	shareDBShare(t, f, id)
	during, across := run(true), run(false)
	shareDBUnshare(t, f, id)
	after := run(true)

	list := func(hide bool) []string {
		t.Helper()
		page, _, err := f.s.CommandHistory(t.Context(), f.org, db.CommandHistoryParams{SandboxID: id, HidePrivate: hide})
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(page))
		for _, rec := range page {
			if want := rec.CommandID != during; rec.Private != want {
				t.Errorf("command %s is private: %v, want %v", rec.CommandID, rec.Private, want)
			}
			out = append(out, rec.CommandID)
		}
		slices.Sort(out)
		return out
	}
	all := []string{before, during, across, after}
	slices.Sort(all)
	if got := list(false); !slices.Equal(got, all) {
		t.Errorf("the creator's list = %v, want %v", got, all)
	}
	if got := list(true); !slices.Equal(got, []string{during}) {
		t.Errorf("a teammate's list = %v, want only %s", got, during)
	}
}

// shareDBStart runs the first start of a sandbox to ready, with a node that wipes
// what it is asked to. between runs while the start is under way.
func shareDBStart(t *testing.T, f accessDBOrg, sbx db.Sandbox, claim db.JobClaim, between func()) (db.EnvironmentPlan, db.Sandbox) {
	t.Helper()
	plan, err := f.s.BeginEnvironment(t.Context(), claim, f.org, sbx.ID, sbx.LifecycleGeneration)
	if err != nil {
		t.Fatalf("begin environment: %v", err)
	}
	if between != nil {
		between()
	}
	out, err := f.s.RecordEnvironment(t.Context(), claim, f.org, sbx.ID, db.EnvironmentRecord{
		LifecycleGeneration: sbx.LifecycleGeneration, Revision: plan.Revision,
		Delivery: db.EnvDeliveryApplied, Scrubbed: plan.Scrub,
	})
	if err != nil {
		t.Fatalf("record environment: %v", err)
	}
	out, err = f.s.TransitionSandboxJob(t.Context(), claim.JobID, claim.Worker, claim.Token, db.TransitionParams{
		SandboxID: sbx.ID, Owner: f.org, ExpectedVersion: out.Version,
		FromStates: []db.SandboxState{db.StateProvisioned}, To: db.StateReady,
		DiskScrubbed: plan.Scrub, LoginsWiped: plan.Wipe,
	})
	if err != nil {
		t.Fatalf("move to ready: %v", err)
	}
	return plan, out
}

// TestLoginsWipedByStart: the start of a shared sandbox with logins wipes them and
// clears the marks. A share during the start keeps them, because that start may
// have delivered the logins itself. A sandbox that is private again starts with
// its creator's logins, and keeps the marks for the next share.
func TestLoginsWipedByStart(t *testing.T) {
	for _, tt := range []struct {
		name            string
		before, between func(t *testing.T, f accessDBOrg, id string)
		wipe, marked    bool
	}{
		{
			name: "shared", wipe: true,
			before: func(t *testing.T, f accessDBOrg, id string) { shareDBShare(t, f, id) },
		},
		{
			name: "shared again during the start", wipe: true, marked: true,
			before:  func(t *testing.T, f accessDBOrg, id string) { shareDBShare(t, f, id) },
			between: func(t *testing.T, f accessDBOrg, id string) { shareDBShare(t, f, id) },
		},
		{
			name: "private again", marked: true,
			before: func(t *testing.T, f accessDBOrg, id string) { shareDBShare(t, f, id); shareDBUnshare(t, f, id) },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := accessDBSetup(t)
			sbx, claim := startFixture{s: f.s, own: f.org}.provisioning(t, db.CreateSandboxParams{
				CreatedBy: f.creator, Visibility: db.VisibilityPrivate, Env: map[string]string{"OWN": "value"},
			})
			tt.before(t, f, sbx.ID)
			var between func()
			if tt.between != nil {
				between = func() { tt.between(t, f, sbx.ID) }
			}
			plan, got := shareDBStart(t, f, sbx, claim, between)
			if plan.Wipe != tt.wipe || tt.wipe && !plan.Scrub {
				t.Errorf("the start wipes: %v (scrub %v), want %v", plan.Wipe, plan.Scrub, tt.wipe)
			}
			if _, ok := plan.Env["OWN"]; ok {
				t.Error("the start delivers a variable that the share took away")
			}
			if got.WipePending != tt.marked || got.HoldsCreatorLogins != tt.marked {
				t.Errorf("after the start: wipe pending %v, holds logins %v, want both %v", got.WipePending, got.HoldsCreatorLogins, tt.marked)
			}
		})
	}
}

// TestCopiesFromBeforeAWipe: a copy that was made before its sandbox was wiped
// still has the logins, so what starts from it is wiped first, also when it is
// private to somebody else. A copy from after the wipe has none.
func TestCopiesFromBeforeAWipe(t *testing.T) {
	f := accessDBSetup(t)
	id := shareDBReady(t, f, f.creator, db.VisibilityPrivate, map[string]string{"OWN": "value"}).ID
	old := genComplete(t, f.s, f.org, id, time.Now().UTC())
	genExec(t, f.s, `UPDATE sandboxes SET visibility = 'shared', holds_creator_logins = false, env_sealed = NULL,
		logins_wiped_generation = $2 WHERE id = $1`, id, int64(old.Number))
	fresh := genComplete(t, f.s, f.org, id, time.Now().UTC())

	for _, tt := range []struct {
		name string
		from db.Generation
		want bool
	}{{"before the wipe", old, true}, {"after the wipe", fresh, false}} {
		t.Run(tt.name, func(t *testing.T) {
			sbx, claim := startFixture{s: f.s, own: f.org}.provisioning(t, db.CreateSandboxParams{
				CreatedBy: f.mate, Visibility: db.VisibilityPrivate,
				FromManifest: tt.from.ManifestKey, SourceGenerationID: &tt.from.ID,
			})
			if sbx.HoldsCreatorLogins != tt.want || sbx.WipePending != tt.want || sbx.ForeignLogins != tt.want || sbx.WipesLogins() != tt.want {
				t.Errorf("the copy: holds %v, wipe pending %v, foreign %v, want all %v",
					sbx.HoldsCreatorLogins, sbx.WipePending, sbx.ForeignLogins, tt.want)
			}
			plan, got := shareDBStart(t, f, sbx, claim, nil)
			if plan.Wipe != tt.want {
				t.Errorf("the copy's start wipes: %v, want %v", plan.Wipe, tt.want)
			}
			if got = shareDBReload(t, f, got.ID); got.HoldsCreatorLogins || got.WipePending || got.ForeignLogins {
				t.Errorf("after the start: holds %v, wipe pending %v, foreign %v, want none",
					got.HoldsCreatorLogins, got.WipePending, got.ForeignLogins)
			}
		})
	}
}
