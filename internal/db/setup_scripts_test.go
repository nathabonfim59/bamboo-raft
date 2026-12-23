package db_test

// The marks of the setup scripts (setup_scripts.go). These tests need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// scriptsReady starts a sandbox of the environment "one" (acme/web with a
// script) with a create's script, clones web and moves it to ready.
func scriptsReady(t *testing.T, f startFixture, in db.SetupInput) (db.Sandbox, db.JobClaim) {
	t.Helper()
	sbx, claim := f.setupStart(t, "one", in)
	own, id, gen, ctx := sbx.OwnerID, sbx.ID, sbx.LifecycleGeneration, t.Context()
	f.beginSetup(t, sbx, claim)
	plan, err := f.s.BeginEnvironment(ctx, claim, own, id, gen)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.RecordEnvironment(ctx, claim, own, id, db.EnvironmentRecord{
		LifecycleGeneration: gen, Revision: plan.Revision, Delivery: db.EnvDeliveryApplied,
	}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []func() error{
		func() error { return f.s.BeginClone(ctx, claim, own, id, gen, 0, "tmp-1") },
		func() error { return f.s.MoveClone(ctx, claim, own, id, gen, 0) },
		func() error {
			return f.s.FinishClone(ctx, claim, own, id, gen, 0, db.CloneResult{Status: db.CloneCloned})
		},
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	f.setupReady(t, sbx, claim)
	return f.reload(t, sbx), claim
}

// setupSealedHoldsPlanted is true when the bytes of setup_script_sealed hold
// the text "planted". It searches the bytea itself: a ciphertext may hold any
// byte, 0x00 too, which no conversion to text accepts.
const setupSealedHoldsPlanted = `position(convert_to('planted', 'UTF8') in setup_script_sealed) > 0`

// TestSetupSealedSearchTakesAnyByte: the search for a planted text in sealed
// bytes answers for bytes with 0x00 in them, before and after the text,
// instead of failing as a conversion to text did (a flaky
// TestSetupScriptsMarks when the random ciphertext held a 0x00).
func TestSetupSealedSearchTakesAnyByte(t *testing.T) {
	s, _ := genStore(t)
	// Three rows: "planted" between 0x00 bytes, 0x00 and 0xff without it, and
	// "plante" cut short by 0x00.
	if n := count(t, s, `SELECT count(*) FROM (VALUES
		('\x00ff00706c616e74656400'::bytea),
		('\x0000ff01'::bytea),
		('\x706c616e746500'::bytea)) AS x(setup_script_sealed)
		WHERE `+setupSealedHoldsPlanted); n != 1 {
		t.Fatalf("rows holding planted: %d, want 1", n)
	}
}

// scriptClaim is a claim of the script at position in the sandbox's boot.
func scriptClaim(sbx db.Sandbox, position int, monitoring bool) db.ScriptClaim {
	return db.ScriptClaim{
		Position: position, Generation: sbx.LifecycleGeneration, NodeID: *sbx.NodeID,
		Label: "setup script", Monitoring: monitoring, Captured: monitoring,
	}
}

// TestSetupScriptsMarks walks the two scripts of a sandbox through claim, start
// and end: one at a time, each claimed once, the first end wins, the texts go
// with the end and are sealed meanwhile.
func TestSetupScriptsMarks(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	sbx, _ := scriptsReady(t, f, db.SetupInput{Script: "echo planted-create"})
	own, id, ctx := sbx.OwnerID, sbx.ID, t.Context()

	due, err := f.s.DueSetupScripts(ctx, 10, time.Minute)
	if err != nil || len(due) != 1 || due[0].SandboxID != id || due[0].OwnerID != own {
		t.Fatalf("due %+v, %v", due, err)
	}
	if again, err := f.s.DueSetupScripts(ctx, 10, time.Minute); err != nil || len(again) != 0 {
		t.Fatalf("taken twice: %+v, %v", again, err)
	}
	st, err := f.s.SandboxSetupScripts(ctx, own, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Scripts) != 2 || !st.Open || st.Scripts[0].Directory != "web" || st.Scripts[1].Position != db.SetupScriptCreate {
		t.Fatalf("scripts %+v", st)
	}
	web, create := st.Scripts[0], st.Scripts[1]
	if next := st.Next(); next == nil || next.Position != 0 || next.Generation != sbx.LifecycleGeneration {
		t.Fatalf("next %+v", next)
	}
	for s, want := range map[*db.SetupScript]string{&web: "make planted-script", &create: "echo planted-create"} {
		if text, err := f.s.SetupScriptText(ctx, own, id, *s); err != nil || text != want {
			t.Errorf("text of %d: %q, %v", s.Position, text, err)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM sandbox_setup WHERE sandbox_id = $1
		AND `+setupSealedHoldsPlanted, id); n != 0 {
		t.Error("the create's script is stored in the clear")
	}

	// Refusals before the claim.
	other := scriptClaim(sbx, 0, true)
	other.NodeID = "node-elsewhere"
	if _, err := f.s.ClaimSetupScript(ctx, own, id, other); !errors.Is(err, db.ErrSandboxMoved) {
		t.Errorf("another node: %v", err)
	}
	old := scriptClaim(sbx, 0, true)
	old.Generation++
	if _, err := f.s.ClaimSetupScript(ctx, own, id, old); !errors.Is(err, db.ErrConflict) {
		t.Errorf("another boot: %v", err)
	}

	// The repository's script, with monitoring: a command record of mode process.
	claimed, err := f.s.ClaimSetupScript(ctx, own, id, scriptClaim(sbx, 0, true))
	if err != nil || claimed.ProcessID == 0 || claimed.CommandID == "" || !claimed.Claimed {
		t.Fatalf("claim %+v, %v", claimed, err)
	}
	var mode, command, status string
	if err := f.s.Pool().QueryRow(ctx, `SELECT mode, command, status FROM command_records WHERE id = $1 AND process_id = $2`,
		claimed.CommandID, int64(claimed.ProcessID)).Scan(&mode, &command, &status); err != nil {
		t.Fatal(err)
	}
	if mode != string(db.CommandModeProcess) || command != "setup script" || status != "starting" {
		t.Errorf("record %s %q %s", mode, command, status)
	}
	for name, c := range map[string]db.ScriptClaim{"the same": scriptClaim(sbx, 0, true), "a second one at once": scriptClaim(sbx, db.SetupScriptCreate, true)} {
		if _, err := f.s.ClaimSetupScript(ctx, own, id, c); !errors.Is(err, db.ErrConflict) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM command_records WHERE sandbox_id = $1`, id); n != 1 {
		t.Errorf("%d records after refused claims", n)
	}
	web.CommandID = claimed.CommandID
	if err := f.s.SetupScriptStarted(ctx, own, id, web); err != nil {
		t.Fatal(err)
	}
	st, _ = f.s.SandboxSetupScripts(ctx, own, id)
	if next := st.Next(); next == nil || next.Position != 0 || !next.Started || next.ProcessID != claimed.ProcessID {
		t.Fatalf("running %+v", next)
	}

	// Its end: the error is sealed, and a second end loses.
	exit := new(int32(2))
	if err := f.s.FinishSetupScript(ctx, own, id, web, db.ScriptResult{Status: db.SetupStatusFailed, ExitCode: exit, Error: "planted-error"}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.FinishSetupScript(ctx, own, id, web, db.ScriptResult{Status: db.SetupStatusDone}); !errors.Is(err, db.ErrConflict) {
		t.Errorf("a second end: %v", err)
	}
	var sealed []byte
	var code int32
	if err := f.s.Pool().QueryRow(ctx, `SELECT script_error_sealed, script_exit_code FROM sandbox_setup_repositories
		WHERE sandbox_id = $1 AND position = 0`, id).Scan(&sealed, &code); err != nil {
		t.Fatal(err)
	}
	if len(sealed) == 0 || bytes.Contains(sealed, []byte("planted")) || code != 2 {
		t.Errorf("error of %d bytes, in the clear %v, exit %d", len(sealed), bytes.Contains(sealed, []byte("planted")), code)
	}
	if again, _ := f.s.DueSetupScripts(ctx, 10, time.Minute); len(again) != 1 {
		t.Error("the next script is not due at once")
	}

	// The create's, without monitoring: a process id and no record.
	c, err := f.s.ClaimSetupScript(ctx, own, id, scriptClaim(sbx, db.SetupScriptCreate, false))
	if err != nil || c.ProcessID <= claimed.ProcessID {
		t.Fatalf("claim %+v, %v", c, err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM command_records WHERE sandbox_id = $1`, id); n != 1 {
		t.Errorf("%d records, want none for a sandbox without monitoring", n)
	}
	create.CommandID = c.CommandID
	if err := f.s.FinishSetupScript(ctx, own, id, create, db.ScriptResult{Status: db.SetupStatusDone, ExitCode: new(int32(0))}); err != nil {
		t.Fatal(err)
	}
	if got, want := f.setupRow(t, id), (setupRow{status: "done"}); got != want {
		t.Errorf("row %+v, want %+v", got, want)
	}
	if st, _ := f.s.SandboxSetupScripts(ctx, own, id); st.Open || st.Next() != nil {
		t.Errorf("after the ends: %+v", st)
	}
	if again, _ := f.s.DueSetupScripts(ctx, 10, 0); len(again) != 0 {
		t.Error("due without a script")
	}
}

// TestSetupScriptsRefusals: no claim before ready or of a stopped sandbox; a
// deleted sandbox's scripts are never due; a script that will never run ends
// without a claim.
func TestSetupScriptsRefusals(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	ctx := t.Context()

	starting, claim := f.setupStart(t, "one", db.SetupInput{Script: "true"})
	f.beginSetup(t, starting, claim)
	starting = f.reload(t, starting)
	if starting.NodeID == nil {
		t.Fatal("no node")
	}
	if _, err := f.s.ClaimSetupScript(ctx, starting.OwnerID, starting.ID, scriptClaim(starting, db.SetupScriptCreate, true)); !errors.Is(err, db.ErrInvalidState) {
		t.Errorf("a claim before ready: %v", err)
	}

	// The not-ready sandbox above is due too: the loop looks at it and
	// looks again later (lifecycle: lookIn while not ready). So the
	// deleted one is checked by id: due before its deletion, never after.
	dueIDs := func() []string {
		t.Helper()
		due, err := f.s.DueSetupScripts(ctx, 10, 0)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, d := range due {
			out = append(out, d.SandboxID)
		}
		return out
	}
	gone, _ := scriptsReady(t, f, db.SetupInput{Script: "true"})
	if ids := dueIDs(); !slices.Contains(ids, gone.ID) || !slices.Contains(ids, starting.ID) {
		t.Fatalf("due %v, want the ready %s and the starting %s", ids, gone.ID, starting.ID)
	}
	genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, gone.ID)
	if ids := dueIDs(); slices.Contains(ids, gone.ID) || !slices.Contains(ids, starting.ID) {
		t.Errorf("a deleted sandbox is due: %v (deleted %s, starting %s)", ids, gone.ID, starting.ID)
	}

	sbx, _ := scriptsReady(t, f, db.SetupInput{Script: "true"})
	st, err := f.s.SandboxSetupScripts(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Too large: it ends unclaimed, and its text goes.
	if err := f.s.FinishSetupScript(ctx, sbx.OwnerID, sbx.ID, st.Scripts[1], db.ScriptResult{
		Status: db.SetupStatusFailed, Reason: db.ScriptReasonTooLarge,
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := f.setupRow(t, sbx.ID), (setupRow{open: true, status: "failed", reason: db.ScriptReasonTooLarge}); got != want {
		t.Errorf("row %+v, want %+v (the repository's still waits)", got, want)
	}
	if _, err := f.s.ClaimSetupScript(ctx, sbx.OwnerID, sbx.ID, scriptClaim(sbx, db.SetupScriptCreate, true)); !errors.Is(err, db.ErrConflict) {
		t.Errorf("a claim after the end: %v", err)
	}
}

// TestSetupScriptsInterrupted: a claim that nobody will watch any more ends its
// record as lost, by its end or by the next start's repositories.
func TestSetupScriptsInterrupted(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	ctx := t.Context()
	status := func(commandID string) string {
		t.Helper()
		var s string
		if err := f.s.Pool().QueryRow(ctx, `SELECT status FROM command_records WHERE id = $1`, commandID).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	sbx, _ := scriptsReady(t, f, db.SetupInput{})
	c, err := f.s.ClaimSetupScript(ctx, sbx.OwnerID, sbx.ID, scriptClaim(sbx, 0, true))
	if err != nil {
		t.Fatal(err)
	}
	st, _ := f.s.SandboxSetupScripts(ctx, sbx.OwnerID, sbx.ID)
	if err := f.s.FinishSetupScript(ctx, sbx.OwnerID, sbx.ID, *st.Next(), db.ScriptResult{
		Status: db.SetupStatusFailed, Reason: db.ScriptReasonInterrupted,
	}); err != nil {
		t.Fatal(err)
	}
	if got := status(c.CommandID); got != "lost" {
		t.Errorf("record of an interrupted script: %s", got)
	}

	// The next start replaces the rows of a script that still runs.
	next, claim := scriptsReady(t, f, db.SetupInput{})
	c, err = f.s.ClaimSetupScript(ctx, next.OwnerID, next.ID, scriptClaim(next, 0, true))
	if err != nil {
		t.Fatal(err)
	}
	genExec(t, f.s, `UPDATE sandboxes SET lifecycle_generation = lifecycle_generation + 1, state = 'provisioning' WHERE id = $1`, next.ID)
	f.beginSetup(t, f.reload(t, next), claim)
	if got := status(c.CommandID); got != "lost" {
		t.Errorf("record of a script of the start before: %s", got)
	}
	if st, _ := f.s.SandboxSetupScripts(ctx, next.OwnerID, next.ID); len(st.Scripts) != 1 || st.Scripts[0].Claimed || st.Scripts[0].Status != db.SetupStatusPending {
		t.Errorf("the next start's script: %+v", st.Scripts)
	}
}

// TestSetupScriptsKeepVersion: an upgrade of a ready sandbox to a version with
// another script does not change the scripts of the start that runs them.
func TestSetupScriptsKeepVersion(t *testing.T) {
	f := startSetup(t)
	v := setupEnv(t, f, "one", "web")
	sbx, _ := scriptsReady(t, f, db.SetupInput{})
	newer, err := f.s.ChangeEnvironment(t.Context(), f.own, v.EnvironmentID, func(c *environments.Config) error {
		c.Repositories[0].SetupScript = "make other-script"
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	genExec(t, f.s, `UPDATE sandboxes SET environment_version_id = $2 WHERE id = $1`, sbx.ID, newer.ID)
	st, err := f.s.SandboxSetupScripts(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	if text, err := f.s.SetupScriptText(t.Context(), sbx.OwnerID, sbx.ID, st.Scripts[0]); err != nil || text != "make planted-script" {
		t.Fatalf("text %q, %v", text, err)
	}
}

// TestSetupScriptsEnv: the variables in force, and whether they go with every
// call.
func TestSetupScriptsEnv(t *testing.T) {
	f := startSetup(t)
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{Environment: db.EnvironmentChoice{Name: "dev"}})
	f.apply(t, sbx, claim)
	env, perCall, err := f.s.SetupScriptEnv(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil || env["FROM"] != "dev" || perCall {
		t.Fatalf("FROM set %v, per call %v, %v", env["FROM"] != "", perCall, err)
	}
	genExec(t, f.s, `UPDATE sandboxes SET env_delivery = 'call' WHERE id = $1`, sbx.ID)
	if env, perCall, err = f.s.SetupScriptEnv(t.Context(), sbx.OwnerID, sbx.ID); err != nil || env["FROM"] != "dev" || !perCall {
		t.Fatalf("an old guest: FROM set %v, per call %v, %v", env["FROM"] != "", perCall, err)
	}
}

// TestSetupUpgradeLeavesOutNewRepository: an upgrade of a ready sandbox to a
// version with a new repository leaves the secret file inside it out, so that
// the directory is not made before its clone; the next start clones it and
// writes the file.
func TestSetupUpgradeLeavesOutNewRepository(t *testing.T) {
	f := startSetup(t)
	v := setupEnv(t, f, "one", "web")
	sbx, _ := scriptsReady(t, f, db.SetupInput{})
	own, id, ctx := sbx.OwnerID, sbx.ID, t.Context()
	newer, err := f.s.ChangeEnvironment(ctx, own, v.EnvironmentID, func(c *environments.Config) error {
		c.Repositories = append(c.Repositories, environments.Repository{RepositoryID: envsRepo(t, f.s, own, "acme/api").ID, BaseBranch: "main"})
		c.SecretFiles = append(c.SecretFiles, environments.SecretFile{Path: "api/.env", Contents: "x"})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	paths := func(files []environments.SecretFile) []string {
		var out []string
		for _, f := range files {
			out = append(out, f.Path)
		}
		return out
	}

	claim := upgradeClaim(t, f.s, own, id)
	plan, err := f.s.BeginUpgrade(ctx, claim, own, id, sbx.LifecycleGeneration, db.UpgradeTarget{Version: newer.ID, Budget: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if got := paths(plan.Files); slices.Contains(got, "api/.env") || !slices.Contains(got, "web/.env") {
		t.Errorf("files of the upgrade: %q", got)
	}
	if !slices.Contains(plan.LeftOut, db.SetupResult{Path: "api/.env", Reason: db.FileReasonNotCloned}) {
		t.Errorf("left out: %+v", plan.LeftOut)
	}
	if _, err := f.s.RecordEnvironment(ctx, claim, own, id, db.EnvironmentRecord{
		LifecycleGeneration: sbx.LifecycleGeneration, Revision: plan.Revision, Delivery: db.EnvDeliveryApplied,
		PinTo: &newer.ID, EndsAt: plan.EndsAt, Results: plan.LeftOut,
	}); err != nil {
		t.Fatal(err)
	}

	// The next start clones api and writes its file.
	genExec(t, f.s, `UPDATE sandboxes SET lifecycle_generation = lifecycle_generation + 1, state = 'provisioning' WHERE id = $1`, id)
	next := f.reload(t, sbx)
	if *next.EnvironmentVersionID != newer.ID {
		t.Fatal("the pin did not move")
	}
	gen := next.LifecycleGeneration
	setup := f.beginSetup(t, next, claim)
	if got := cloneStates(setup.Repositories); !slices.Equal(got, []string{"web pending", "api pending"}) {
		t.Fatalf("clones %q", got)
	}
	for _, step := range []func() error{
		func() error { return f.s.BeginClone(ctx, claim, own, id, gen, 1, "tmp-api") },
		func() error { return f.s.MoveClone(ctx, claim, own, id, gen, 1) },
		func() error {
			return f.s.FinishClone(ctx, claim, own, id, gen, 1, db.CloneResult{Status: db.CloneCloned})
		},
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	second, err := f.s.BeginEnvironment(ctx, claim, own, id, gen)
	if err != nil {
		t.Fatal(err)
	}
	if got := paths(second.Files); !slices.Contains(got, "api/.env") {
		t.Errorf("files of the next start: %q", got)
	}
}

// TestSetupView: what the API reads, opened for the owner and nobody else.
func TestSetupView(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	sbx, _ := scriptsReady(t, f, db.SetupInput{Script: "true"})
	plain, _ := scriptsReady(t, f, db.SetupInput{})
	own, id, ctx := sbx.OwnerID, sbx.ID, t.Context()
	c, err := f.s.ClaimSetupScript(ctx, own, id, scriptClaim(sbx, 0, true))
	if err != nil {
		t.Fatal(err)
	}
	st, _ := f.s.SandboxSetupScripts(ctx, own, id)
	if err := f.s.FinishSetupScript(ctx, own, id, *st.Next(), db.ScriptResult{
		Status: db.SetupStatusFailed, ExitCode: new(int32(2)), Error: "tail-text",
	}); err != nil {
		t.Fatal(err)
	}
	view, err := f.s.SandboxSetupView(ctx, own, id)
	if err != nil {
		t.Fatal(err)
	}
	if view.Create.Status != db.SetupStatusPending || len(view.Repositories) != 1 {
		t.Fatalf("view %+v", view)
	}
	r := view.Repositories[0]
	if r.FullName != "acme/web" || r.Directory != "web" || r.CloneStatus != db.CloneCloned || r.Script == nil ||
		r.Script.Status != db.SetupStatusFailed || *r.Script.ExitCode != 2 || r.Script.CommandID != c.CommandID || r.Script.Text != "tail-text" {
		t.Errorf("repository %+v, script %+v", r, r.Script)
	}
	outcomes, err := f.s.SetupOutcomes(ctx, own, []string{id, plain.ID, "bx_missing1"})
	if err != nil || len(outcomes) != 1 || outcomes[id].Status != db.SetupStatusPending {
		t.Errorf("outcomes %+v, %v", outcomes, err)
	}
	other := owner(t, f.s)
	if _, err := f.s.SandboxSetupView(ctx, other, id); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("another account: %v", err)
	}
	if got, err := f.s.SetupOutcomes(ctx, other, []string{id}); err != nil || len(got) != 0 {
		t.Errorf("another account's outcomes: %+v, %v", got, err)
	}
}

// TestSetupScriptsAge: a script's age is the database's, of the repository's
// script and of the create's.
func TestSetupScriptsAge(t *testing.T) {
	f := startSetup(t)
	setupEnv(t, f, "one", "web")
	sbx, _ := scriptsReady(t, f, db.SetupInput{Script: "true"})
	own, id, ctx := sbx.OwnerID, sbx.ID, t.Context()
	if _, err := f.s.ClaimSetupScript(ctx, own, id, scriptClaim(sbx, 0, true)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.Pool().Exec(ctx, `UPDATE sandbox_setup_repositories SET script_claimed_at = now() - interval '2 hours'
		WHERE sandbox_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.Pool().Exec(ctx, `UPDATE sandbox_setup SET script_claimed_at = now() - interval '3 hours'
		WHERE sandbox_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	st, err := f.s.SandboxSetupScripts(ctx, own, id)
	if err != nil || len(st.Scripts) != 2 {
		t.Fatalf("%+v %v", st, err)
	}
	near := func(d, want time.Duration) bool { return d >= want && d < want+time.Minute }
	if !near(st.Scripts[0].Age, 2*time.Hour) || !near(st.Scripts[1].Age, 3*time.Hour) {
		t.Errorf("ages %v %v", st.Scripts[0].Age, st.Scripts[1].Age)
	}
}
