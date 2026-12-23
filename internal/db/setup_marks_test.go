package db_test

// The marks of a start's clones and files, and migration 00029. These tests need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// setupEnv makes an environment that selects the repositories acme/<name>, the
// first one with a script, and has a secret file in each.
func setupEnv(t *testing.T, f startFixture, name string, repositories ...string) db.EnvironmentVersion {
	t.Helper()
	env, err := f.s.CreateEnvironment(t.Context(), f.own, name)
	if err != nil {
		t.Fatal(err)
	}
	var repos []environments.Repository
	for i, repo := range repositories {
		r := environments.Repository{RepositoryID: envsRepo(t, f.s, f.own, "acme/"+repo).ID, BaseBranch: "main"}
		if i == 0 {
			r.SetupScript = "make planted-script"
		}
		repos = append(repos, r)
	}
	v, err := f.s.ChangeEnvironment(t.Context(), f.own, env.ID, func(c *environments.Config) error {
		c.PassGithub, c.PassSecrets = true, true
		c.Repositories = repos
		c.SecretFiles = []environments.SecretFile{{Path: ".outside", Contents: "x"}}
		for _, repo := range repositories {
			c.SecretFiles = append(c.SecretFiles, environments.SecretFile{Path: repo + "/.env", Contents: "x"})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

var setupFiles = []db.SetupFile{{Path: "/home/user/a", Content: []byte("planted-file")}}

// setupStart is a first start of a sandbox in an environment, with its claim.
func (f startFixture) setupStart(t *testing.T, env string, in db.SetupInput) (db.Sandbox, db.JobClaim) {
	t.Helper()
	return f.provisioning(t, db.CreateSandboxParams{Environment: db.EnvironmentChoice{Name: env}, Setup: in})
}

func (f startFixture) beginSetup(t *testing.T, sbx db.Sandbox, claim db.JobClaim) db.StartSetup {
	t.Helper()
	out, err := f.s.BeginSetup(t.Context(), claim, sbx.OwnerID, sbx.ID, sbx.LifecycleGeneration)
	if err != nil {
		t.Fatalf("begin setup: %v", err)
	}
	return out
}

// setupReady moves a sandbox in a start to ready.
func (f startFixture) setupReady(t *testing.T, sbx db.Sandbox, claim db.JobClaim) {
	t.Helper()
	if _, err := f.s.TransitionSandboxJob(t.Context(), claim.JobID, claim.Worker, claim.Token, db.TransitionParams{
		SandboxID: sbx.ID, Owner: sbx.OwnerID, ExpectedVersion: f.reload(t, sbx).Version, To: db.StateReady,
		FromStates: []db.SandboxState{db.StateProvisioning, db.StateProvisioned, db.StateCloning},
	}); err != nil {
		t.Fatalf("move to ready: %v", err)
	}
}

// cloneStates are the rows as "directory status reason".
func cloneStates(rows []db.SetupRepository) []string {
	var out []string
	for _, r := range rows {
		out = append(out, strings.TrimSpace(fmt.Sprintf("%s %s %s", r.Directory, r.Status, r.Reason)))
	}
	return out
}

// TestSetupClones walks two repositories through a start, with a crash between
// any two marks, and begins the next start.
func TestSetupClones(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "two", "web", "api")
	sbx, claim := f.setupStart(t, "two", db.SetupInput{})
	own, id, gen, ctx := sbx.OwnerID, sbx.ID, sbx.LifecycleGeneration, t.Context()

	// expect reads the marks as a redelivery does.
	expect := func(when string, temporaries []string, states ...string) db.StartSetup {
		t.Helper()
		got := f.beginSetup(t, sbx, claim)
		if !slices.Equal(cloneStates(got.Repositories), states) || !slices.Equal(got.Temporaries, temporaries) {
			t.Fatalf("%s: %q, temporaries %q; want %q, %q", when, cloneStates(got.Repositories), got.Temporaries, states, temporaries)
		}
		return got
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	conflict := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, db.ErrConflict) {
			t.Errorf("%s: %v, want ErrConflict", what, err)
		}
	}

	first := expect("begun", nil, "web pending", "api pending")
	if first.FilesPending || first.Repositories[0].URL != "https://git.example.test/acme/web" || first.Repositories[0].Branch != "main" {
		t.Errorf("setup %+v", first)
	}
	conflict("a move before its clone", f.s.MoveClone(ctx, claim, own, id, gen, 0))
	plan, err := f.s.BeginEnvironment(ctx, claim, own, id, gen)
	must(err)
	_, err = f.s.RecordEnvironment(ctx, claim, own, id, db.EnvironmentRecord{
		LifecycleGeneration: gen, Revision: plan.Revision, Delivery: db.EnvDeliveryApplied,
	})
	must(err) // provisioned
	must(f.s.BeginClone(ctx, claim, own, id, gen, 0, "tmp-1"))
	if got := f.reload(t, sbx); got.State != db.StateCloning {
		t.Errorf("state %s", got.State)
	}
	must(f.s.BeginClone(ctx, claim, own, id, gen, 0, "tmp-2"))
	if n := count(t, f.s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = 'state.cloning'`, id); n != 1 {
		t.Errorf("%d events for the move to cloning", n)
	}
	expect("cloning", []string{"tmp-1", "tmp-2"}, "web running", "api pending")
	must(f.s.MoveClone(ctx, claim, own, id, gen, 0))
	if got := expect("moving", []string{"tmp-1", "tmp-2"}, "web moving", "api pending"); got.Repositories[0].Temporary != "tmp-2" {
		t.Errorf("moving from %q", got.Repositories[0].Temporary)
	}
	must(f.s.FinishClone(ctx, claim, own, id, gen, 0, db.CloneResult{Status: db.CloneCloned}))
	conflict("a second end", f.s.FinishClone(ctx, claim, own, id, gen, 0, db.CloneResult{Status: db.CloneFailed, Reason: "unknown"}))
	conflict("a clone after the end", f.s.BeginClone(ctx, claim, own, id, gen, 0, "tmp-3"))
	must(f.s.ForgetCloneTemporaries(ctx, claim, own, id, gen, []string{"tmp-2", "never-there"}))
	must(f.s.FinishClone(ctx, claim, own, id, gen, 1, db.CloneResult{Status: db.CloneFailed, Reason: "auth"}))
	last := expect("finished", []string{"tmp-1"}, "web cloned", "api failed auth")
	if !last.ClonesStartedAt.Equal(first.ClonesStartedAt) || last.Elapsed < first.Elapsed {
		t.Error("a redelivery began the time of the clones anew")
	}
	for name, r := range map[string]db.CloneResult{
		"no end": {Status: db.CloneRunning}, "no reason": {Status: db.CloneFailed}, "a reason": {Status: db.CloneCloned, Reason: "auth"},
	} {
		if err := f.s.FinishClone(ctx, claim, own, id, gen, 0, r); err == nil || errors.Is(err, db.ErrConflict) {
			t.Errorf("%s: %v", name, err)
		}
	}
	var event string
	if err := f.s.Pool().QueryRow(ctx, `SELECT data::text FROM sandbox_events WHERE sandbox_id = $1 AND type = $2`,
		id, db.EventSandboxCloneFailed).Scan(&event); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(event, last.Repositories[1].RepositoryID.String()) || !strings.Contains(event, `"auth"`) {
		t.Errorf("event %s", event)
	}

	// The next start looks at both again, and what it left on the disk is still
	// known.
	genExec(t, f.s, `UPDATE sandboxes SET lifecycle_generation = lifecycle_generation + 1 WHERE id = $1`, id)
	conflict("a mark of the old start", f.s.MoveClone(ctx, claim, own, id, gen, 1))
	if _, err := f.s.BeginSetup(ctx, claim, own, id, gen); !errors.Is(err, db.ErrConflict) {
		t.Errorf("the old start begins: %v", err)
	}
	sbx = f.reload(t, sbx)
	expect("the next start", []string{"tmp-1"}, "web pending", "api pending")
}

// TestSetupClaim: no mark is written without the start's job, in another state or
// for another account.
func TestSetupClaim(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	sbx, claim := f.setupStart(t, "one", db.SetupInput{Files: setupFiles})
	f.beginSetup(t, sbx, claim)
	calls := map[string]func(c db.JobClaim, own uuid.UUID) error{
		"BeginSetup": func(c db.JobClaim, own uuid.UUID) error {
			_, err := f.s.BeginSetup(t.Context(), c, own, sbx.ID, 0)
			return err
		},
		"BeginClone": func(c db.JobClaim, own uuid.UUID) error {
			return f.s.BeginClone(t.Context(), c, own, sbx.ID, 0, 0, "x")
		},
		"MoveClone": func(c db.JobClaim, own uuid.UUID) error { return f.s.MoveClone(t.Context(), c, own, sbx.ID, 0, 0) },
		"FinishClone": func(c db.JobClaim, own uuid.UUID) error {
			return f.s.FinishClone(t.Context(), c, own, sbx.ID, 0, 0, db.CloneResult{Status: db.CloneCloned})
		},
		"ForgetCloneTemporaries": func(c db.JobClaim, own uuid.UUID) error {
			return f.s.ForgetCloneTemporaries(t.Context(), c, own, sbx.ID, 0, []string{"x"})
		},
		"FinishSetupFiles": func(c db.JobClaim, own uuid.UUID) error {
			return f.s.FinishSetupFiles(t.Context(), c, own, sbx.ID, 0, "", "")
		},
	}
	lapsed, stranger := claim, owner(t, f.s)
	lapsed.Token = uuid.NewV7()
	for name, call := range calls {
		if err := call(lapsed, f.own); !errors.Is(err, db.ErrJobNotLeased) {
			t.Errorf("%s with another claim: %v", name, err)
		}
		if err := call(claim, stranger); err == nil {
			t.Errorf("%s for another account was accepted", name)
		}
	}
	genExec(t, f.s, `UPDATE sandboxes SET state = 'archiving' WHERE id = $1`, sbx.ID)
	for name, call := range calls {
		if err := call(claim, f.own); !errors.Is(err, db.ErrConflict) {
			t.Errorf("%s after a stop: %v, want ErrConflict", name, err)
		}
	}
}

// TestSetupTemporariesLimit: names of directories that can't be removed never
// stop a start; the newest are kept.
func TestSetupTemporariesLimit(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	sbx, claim := f.setupStart(t, "one", db.SetupInput{})
	f.beginSetup(t, sbx, claim)
	for i := range 70 {
		if err := f.s.BeginClone(t.Context(), claim, sbx.OwnerID, sbx.ID, 0, 0, fmt.Sprintf("tmp-%02d", i)); err != nil {
			t.Fatalf("clone %d: %v", i, err)
		}
	}
	got := f.beginSetup(t, sbx, claim).Temporaries
	if len(got) != 64 || got[0] != "tmp-06" || got[63] != "tmp-69" {
		t.Fatalf("%d names: %q", len(got), got)
	}
}

// TestSetupUnusableRepositories: a repository that is gone, and one that an older
// build saved with a name that is no directory, fail without a clone and do not
// fail the start.
func TestSetupUnusableRepositories(t *testing.T) {
	f := startSetup(t)
	v := setupEnv(t, f, "three", "web", "api", "docs")
	_, cfg, err := f.s.EnvironmentVersionConfig(t.Context(), f.own, v.ID)
	if err != nil {
		t.Fatal(err)
	}
	gone, bad := cfg.Repositories[0].RepositoryID, cfg.Repositories[1].RepositoryID
	genExec(t, f.s, `DELETE FROM repositories WHERE id = $1`, gone)
	genExec(t, f.s, `UPDATE repositories SET name = '.ssh' WHERE id = $1`, bad)
	sbx, claim := f.setupStart(t, "three", db.SetupInput{})
	got := cloneStates(f.beginSetup(t, sbx, claim).Repositories)
	want := []string{gone.String() + " failed not_found", ".ssh failed invalid_name", "docs pending"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if n := count(t, f.s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = $2`, sbx.ID, db.EventSandboxCloneFailed); n != 2 {
		t.Errorf("%d events, want 2", n)
	}
	if n := count(t, f.s, `SELECT count(*) FROM sandbox_setup_repositories WHERE sandbox_id = $1
		AND script_status = 'failed' AND script_reason = $2`, sbx.ID, db.ScriptReasonNotCloned); n != 1 {
		t.Errorf("%d failed scripts, want that of the repository that is gone", n)
	}
	// A second look writes no second event.
	f.beginSetup(t, sbx, claim)
	if n := count(t, f.s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = $2`, sbx.ID, db.EventSandboxCloneFailed); n != 2 {
		t.Errorf("%d events after a redelivery, want 2", n)
	}
}

// setupRow is what the tests read of a setup row.
type setupRow struct {
	files, script, finished, open bool
	status, reason                string
}

func (f startFixture) setupRow(t *testing.T, id string) setupRow {
	t.Helper()
	var r setupRow
	if err := f.s.Pool().QueryRow(t.Context(), `
		SELECT files_sealed IS NOT NULL, setup_script_sealed IS NOT NULL, files_finished_at IS NOT NULL, scripts_open,
			COALESCE(setup_status, ''), setup_reason
		FROM sandbox_setup WHERE sandbox_id = $1`, id).
		Scan(&r.files, &r.script, &r.finished, &r.open, &r.status, &r.reason); err != nil {
		t.Fatal(err)
	}
	return r
}

// TestSetupFilesMark: the files are finished once, their contents stay until the
// sandbox is ready, and a failure takes the script with it.
func TestSetupFilesMark(t *testing.T) {
	f := startSetup(t)
	cases := []struct {
		name         string
		in           db.SetupInput
		reason, text string
		done, ready  setupRow
	}{
		{
			"files", db.SetupInput{Files: setupFiles}, "", "",
			setupRow{files: true, finished: true, status: "done"},
			setupRow{finished: true, status: "done"},
		},
		{
			"files and a script", db.SetupInput{Files: setupFiles, Script: "true"}, "", "",
			setupRow{files: true, script: true, finished: true, open: true, status: "pending"},
			setupRow{script: true, finished: true, open: true, status: "pending"},
		},
		{
			"failed files and a script", db.SetupInput{Files: setupFiles, Script: "true"}, "files", "/home/user/a: planted-text",
			setupRow{files: true, script: true, finished: true, status: "failed", reason: "files"},
			setupRow{finished: true, status: "failed", reason: "files"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sbx, claim := f.setupStart(t, "dev", tc.in)
			if !f.beginSetup(t, sbx, claim).FilesPending {
				t.Fatal("the files are not pending")
			}
			finish := func() error {
				return f.s.FinishSetupFiles(t.Context(), claim, sbx.OwnerID, sbx.ID, 0, tc.reason, tc.text)
			}
			if err := finish(); err != nil {
				t.Fatal(err)
			}
			if err := finish(); !errors.Is(err, db.ErrConflict) {
				t.Errorf("finished twice: %v", err)
			}
			if f.beginSetup(t, sbx, claim).FilesPending {
				t.Error("a redelivery would write the files again")
			}
			if got := f.setupRow(t, sbx.ID); got != tc.done {
				t.Errorf("before ready %+v, want %+v", got, tc.done)
			}
			var sealed []byte
			if err := f.s.Pool().QueryRow(t.Context(), `SELECT setup_error_sealed FROM sandbox_setup WHERE sandbox_id = $1`, sbx.ID).Scan(&sealed); err != nil {
				t.Fatal(err)
			}
			if (sealed != nil) != (tc.text != "") || bytes.Contains(sealed, []byte("planted")) {
				t.Errorf("the text is stored as %d bytes, in the clear: %v", len(sealed), bytes.Contains(sealed, []byte("planted")))
			}
			f.setupReady(t, sbx, claim)
			if got := f.setupRow(t, sbx.ID); got != tc.ready {
				t.Errorf("ready %+v, want %+v", got, tc.ready)
			}
		})
	}
	t.Run("a script alone", func(t *testing.T) {
		sbx, claim := f.setupStart(t, "dev", db.SetupInput{Script: "true"})
		if f.beginSetup(t, sbx, claim).FilesPending {
			t.Error("files are pending")
		}
		f.setupReady(t, sbx, claim)
		if got, want := f.setupRow(t, sbx.ID), (setupRow{script: true, open: true, status: "pending"}); got != want {
			t.Errorf("%+v, want %+v", got, want)
		}
	})
	t.Run("nothing", func(t *testing.T) {
		sbx, claim := f.setupStart(t, "dev", db.SetupInput{})
		f.beginSetup(t, sbx, claim)
		f.setupReady(t, sbx, claim)
		if got := f.setupRow(t, sbx.ID); got != (setupRow{}) {
			t.Errorf("%+v", got)
		}
	})
}

// TestSetupForget: the marks go with a disk that was never ready. Of a sandbox
// that was, only the clones are looked at again.
func TestSetupForget(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	sbx, claim := f.setupStart(t, "one", db.SetupInput{Files: setupFiles})
	f.beginSetup(t, sbx, claim)
	finish := func() {
		t.Helper()
		if err := f.s.BeginClone(t.Context(), claim, sbx.OwnerID, sbx.ID, 0, 0, "tmp-1"); err != nil {
			t.Fatal(err)
		}
		if err := f.s.FinishClone(t.Context(), claim, sbx.OwnerID, sbx.ID, 0, 0, db.CloneResult{Status: db.CloneCloned}); err != nil {
			t.Fatal(err)
		}
		if err := f.s.FinishSetupFiles(t.Context(), claim, sbx.OwnerID, sbx.ID, 0, "files", "x"); err != nil {
			t.Fatal(err)
		}
	}
	finish()
	if err := f.s.ForgetSetup(t.Context(), owner(t, f.s), sbx.ID); err != nil {
		t.Fatal(err)
	}
	if got := f.beginSetup(t, sbx, claim); got.FilesPending || got.Repositories[0].Status != db.CloneCloned {
		t.Fatalf("another account took the marks back: %+v", got)
	}
	if err := f.s.ForgetSetup(t.Context(), sbx.OwnerID, sbx.ID); err != nil {
		t.Fatal(err)
	}
	got := f.beginSetup(t, sbx, claim)
	if !got.FilesPending || len(got.Temporaries) != 0 || !slices.Equal(cloneStates(got.Repositories), []string{"web pending"}) {
		t.Fatalf("after the disk was lost: %+v", got)
	}
	in, err := f.s.SandboxSetupInput(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil || len(in.Files) != 1 || !bytes.Equal(in.Files[0].Content, setupFiles[0].Content) {
		t.Fatalf("the files are gone: %d, %v", len(in.Files), err)
	}
	finish()
	f.setupReady(t, sbx, claim)
	if err := f.s.ForgetSetup(t.Context(), sbx.OwnerID, sbx.ID); err != nil {
		t.Fatal(err)
	}
	if got, want := f.setupRow(t, sbx.ID), (setupRow{finished: true, status: "failed", reason: "files"}); got != want {
		t.Errorf("a sandbox that was ready: %+v, want %+v", got, want)
	}
}

// TestSetupPlan: which secret files an apply gets, for a start and for every later
// call that applies the environment.
func TestSetupPlan(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "two", "web", "api")
	sbx, claim := f.setupStart(t, "two", db.SetupInput{})
	expect := func(when string, inRepositories []string, leftOut ...string) {
		t.Helper()
		plan, err := f.s.BeginEnvironment(t.Context(), claim, sbx.OwnerID, sbx.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range plan.LeftOut {
			if r.Reason != db.FileReasonNotCloned {
				t.Errorf("%s: reason %s", when, r.Reason)
			}
			out = append(out, r.Path)
		}
		if !slices.Equal(out, leftOut) || !slices.Equal(plan.InRepositories, inRepositories) || len(plan.Files)+len(out) != 3 {
			t.Errorf("%s: left out %q, in repositories %q, %d files; want %q, %q", when, out, plan.InRepositories, len(plan.Files), leftOut, inRepositories)
		}
	}
	expect("no start of this build looked yet", nil)
	f.beginSetup(t, sbx, claim)
	expect("both missing", nil, "web/.env", "api/.env")
	for i, r := range []db.CloneResult{{Status: db.CloneCloned}, {Status: db.CloneFailed, Reason: "network"}} {
		if err := f.s.FinishClone(t.Context(), claim, sbx.OwnerID, sbx.ID, 0, i, r); err != nil {
			t.Fatal(err)
		}
	}
	expect("one cloned, one failed", []string{"web/.env"}, "api/.env")
	f.setupReady(t, sbx, claim)
	expect("a repair", []string{"web/.env"}, "api/.env")
	genExec(t, f.s, `UPDATE sandbox_setup_repositories SET clone_reason = 'exists' WHERE sandbox_id = $1 AND position = 1`, sbx.ID)
	expect("a directory of the user's is in the way", []string{"web/.env", "api/.env"})
}

// TestSetupPlanScrub: a start that scrubs does not remove what its own clone has
// at a path of the environment before.
func TestSetupPlanScrub(t *testing.T) {
	f := startSetup(t)
	before := setupEnv(t, f, "before", "web", "api")
	setupEnv(t, f, "after", "web")
	sbx, claim := f.setupStart(t, "after", db.SetupInput{})
	genExec(t, f.s, `UPDATE sandboxes SET disk_env_versions = ARRAY[$2::uuid] WHERE id = $1`, sbx.ID, before.ID)
	paths := func() []string {
		t.Helper()
		plan, err := f.s.BeginEnvironment(t.Context(), claim, sbx.OwnerID, sbx.ID, 0)
		if err != nil || !plan.Scrub {
			t.Fatalf("scrub=%v, %v", plan.Scrub, err)
		}
		return plan.ScrubPaths
	}
	f.beginSetup(t, sbx, claim)
	if got := paths(); !slices.Equal(got, []string{".outside", "api/.env", "web/.env"}) {
		t.Errorf("before the clone %q", got)
	}
	if err := f.s.FinishClone(t.Context(), claim, sbx.OwnerID, sbx.ID, 0, 0, db.CloneResult{Status: db.CloneCloned}); err != nil {
		t.Fatal(err)
	}
	if got := paths(); !slices.Equal(got, []string{".outside", "api/.env"}) {
		t.Errorf("after the clone %q", got)
	}
}

// setupMigration is the version this migration has.
const setupMigration = 29

func setupDown(t *testing.T, s *db.Store) error {
	t.Helper()
	_, err := phase1Provider(t, s).DownTo(t.Context(), setupMigration-1)
	return err
}

// TestSetupMigrationOldRows: what the build before stored and never used is
// written by the first start of a sandbox that was never ready, and never in one
// that was.
func TestSetupMigrationOldRows(t *testing.T) {
	s, own := genStore(t)
	const stopped = `UPDATE sandboxes SET state = 'archived' WHERE id = $1`
	never := setupRow{files: true, script: true, finished: true, status: "failed", reason: "never_run"}
	waits := setupRow{files: true, script: true, open: true, status: "pending"}
	cases := []struct {
		name   string
		change []string
		plain  bool
		want   setupRow
	}{
		{name: "never started", want: waits},
		{name: "stopped in its first start", change: []string{stopped}, want: waits},
		{name: "ready", change: []string{`UPDATE sandboxes SET state = 'ready' WHERE id = $1`}, want: never},
		{name: "a later start", change: []string{`UPDATE sandboxes SET lifecycle_generation = 1 WHERE id = $1`}, want: never},
		{name: "stopped after it was ready", change: []string{stopped,
			`INSERT INTO sandbox_events (sandbox_id, owner_id, type, data) SELECT id, owner_id, 'state.ready', '{}' FROM sandboxes WHERE id = $1`}, want: never},
		{name: "a create without either", plain: true},
	}
	ids := make([]string, len(cases))
	for i, tc := range cases {
		in := db.SetupInput{Files: setupFiles, Script: "true"}
		if tc.plain {
			in = db.SetupInput{}
		}
		ids[i] = create(t, s, db.CreateSandboxParams{Owner: own, Setup: in}).Sandbox.ID
	}
	if err := setupDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version >= setupMigration || environmentsTable(t, s, "sandbox_setup_repositories") {
		t.Fatalf("schema version %d after down", version)
	}
	if n := count(t, s, `SELECT count(*) FROM pg_proc WHERE proname = 'bbraft_empty_setup_files'
		AND pronamespace = current_schema()::regnamespace`); n != 0 {
		t.Fatal("the trigger function survived the down migration")
	}
	for i, tc := range cases {
		for _, sql := range tc.change {
			genExec(t, s, sql, ids[i])
		}
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	f := startFixture{s: s, own: own}
	check := func(when string) {
		t.Helper()
		for i, tc := range cases {
			if got := f.setupRow(t, ids[i]); got != tc.want {
				t.Errorf("%s, %s: %+v, want %+v", when, tc.name, got, tc.want)
			}
		}
	}
	check("up")
	// Nobody has done anything since: what the Up wrote does not hold the Down.
	if err := setupDown(t, s); err != nil {
		t.Fatalf("down right after the up: %v", err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("the second up: %v", err)
	}
	check("up, down, up")
}

// TestSetupMigrationDownRefusals: the Down refuses while a script runs or a
// result would be lost, and only for sandboxes that still exist. The cases share a
// database: each ends with its sandbox deleted, and the last Down goes through.
// Every sandbox is made before the first Down: after one, also a refused one, the
// schema is no longer the store's.
func TestSetupMigrationDownRefusals(t *testing.T) {
	const running = `UPDATE sandbox_setup SET setup_status = 'running', script_claimed_at = now() WHERE sandbox_id = $1`
	const result = `UPDATE sandbox_setup SET setup_status = 'done', files_finished_at = now() WHERE sandbox_id = $1`
	const deleted = `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`
	cases := []struct {
		name    string
		change  []string
		message string
	}{
		{"a running script", []string{running}, "setup scripts are running"},
		{"a running script of a repository", []string{`
			INSERT INTO sandbox_setup_repositories (sandbox_id, position, owner_id, repository_id, version_id, directory,
				clone_status, script_status, script_claimed_at)
			SELECT id, 0, owner_id, gen_random_uuid(), gen_random_uuid(), 'web', 'cloned', 'running', now() FROM sandboxes WHERE id = $1`},
			"setup scripts are running"},
		{"a result", []string{result}, "results of setup files or scripts exist"},
	}
	s, own := genStore(t)
	ids := make([]string, len(cases))
	for i := range cases {
		ids[i] = create(t, s, db.CreateSandboxParams{Owner: own, Setup: db.SetupInput{Script: "true"}}).Sandbox.ID
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, sql := range tc.change {
				genExec(t, s, sql, ids[i])
			}
			err := setupDown(t, s)
			genExec(t, s, deleted, ids[i])
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("down: %v, want it to say %q", err, tc.message)
			}
			if version := phase1SchemaVersion(t, s); version != setupMigration {
				t.Fatalf("schema version after a refused rollback: %d", version)
			}
		})
	}
	if err := setupDown(t, s); err != nil {
		t.Fatalf("down with deleted sandboxes only: %v", err)
	}
}
