package db_test

// The accept of an environment upgrade, the marker of an applying version and the
// jobs' bookkeeping (environment_upgrade.go, migration 00028). They need
// BBRAFT_TEST_DATABASE_URL (dbtest.Open).

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// upgradeFixture is an account with "base" at version 1 and sandboxes of every kind
// pinned to it, then base at version 2.
type upgradeFixture struct {
	s          *db.Store
	own        uuid.UUID
	base       db.Environment
	v1, v2     db.EnvironmentVersion
	other      db.Environment
	otherPin   db.EnvironmentVersion
	sandboxes  map[string]string // by name
	pinsBefore map[string]uuid.UUID
}

func upgradeSetup(t *testing.T) *upgradeFixture {
	t.Helper()
	s, own := genStore(t)
	f := &upgradeFixture{s: s, own: own, base: envsBase(t, s, own), sandboxes: map[string]string{}, pinsBefore: map[string]uuid.UUID{}}
	f.v1 = envsSetVar(t, s, own, f.base.ID, "A", "1")
	other, err := s.CreateEnvironment(t.Context(), own, "other")
	if err != nil {
		t.Fatal(err)
	}
	f.other = other
	f.otherPin = envsSetVar(t, s, own, other.ID, "B", "1")
	node := func(id, state string, p db.CreateSandboxParams) {
		p.Owner = own
		sbx := create(t, s, p).Sandbox
		genExec(t, s, `UPDATE sandboxes SET state = $2 WHERE id = $1`, sbx.ID, state)
		f.sandboxes[id] = sbx.ID
	}
	node("running", "running", db.CreateSandboxParams{})
	node("ready", "ready", db.CreateSandboxParams{})
	node("stopped", "archived", db.CreateSandboxParams{})
	node("stopped2", "archived", db.CreateSandboxParams{})
	node("archiving", "archiving", db.CreateSandboxParams{})
	node("starting", "provisioning", db.CreateSandboxParams{})
	node("noenv", "ready", db.CreateSandboxParams{Environment: db.EnvironmentChoice{NoEnv: true}})
	node("elsewhere", "ready", db.CreateSandboxParams{Environment: db.EnvironmentChoice{Name: "other"}})
	node("deleted", "ready", db.CreateSandboxParams{})
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, f.sandboxes["deleted"])
	f.v2 = envsSetVar(t, s, own, f.base.ID, "A", "2")
	node("current", "ready", db.CreateSandboxParams{}) // created after: on the latest
	f.snapshotPins(t)
	return f
}

func (f *upgradeFixture) snapshotPins(t *testing.T) {
	t.Helper()
	for name, id := range f.sandboxes {
		f.pinsBefore[name] = f.pin(t, f.own, id)
	}
}

func (f *upgradeFixture) pin(t *testing.T, own uuid.UUID, id string) uuid.UUID {
	t.Helper()
	var pin *uuid.UUID
	if err := f.s.Pool().QueryRow(t.Context(), `SELECT environment_version_id FROM sandboxes WHERE id = $1`, id).Scan(&pin); err != nil {
		t.Fatal(err)
	}
	if pin == nil {
		return uuid.Nil()
	}
	return *pin
}

func (f *upgradeFixture) accept(t *testing.T, req db.UpgradeRequest) db.UpgradeAccepted {
	t.Helper()
	req.Owner, req.Environment = f.own, f.base.ID
	if req.StartWithin == 0 {
		req.StartWithin = time.Minute
	}
	acc, err := f.s.AcceptEnvironmentUpgrade(t.Context(), req)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	return acc
}

func (f *upgradeFixture) events(t *testing.T, name string) []db.SandboxEvent {
	t.Helper()
	all, err := f.s.SandboxEvents(t.Context(), f.own, f.sandboxes[name], 50)
	if err != nil {
		t.Fatal(err)
	}
	var out []db.SandboxEvent
	for _, e := range all {
		if e.Type == db.EventEnvironmentUpgradeFailed {
			out = append(out, e)
		}
	}
	return out
}

// TestUpgradeAcceptSelection (U4): only the caller's sandboxes of this one
// environment that are older than the target are chosen. Stopped ones move at once,
// running ones get a job, starting and stopping ones are failures with an event,
// and every other row stays as it was.
func TestUpgradeAcceptSelection(t *testing.T) {
	f := upgradeSetup(t)
	acc := f.accept(t, db.UpgradeRequest{})
	if acc.Target.ID != f.v2.ID {
		t.Fatalf("target %s, want the latest %s", acc.Target.ID, f.v2.ID)
	}
	if acc.Moved != 2 || len(acc.JobIDs) != 2 || acc.Failed != 2 {
		t.Fatalf("moved %d, jobs %d, failed %d; want 2, 2, 2", acc.Moved, len(acc.JobIDs), acc.Failed)
	}
	want := []string{"running", "ready", "stopped", "stopped2", "archiving", "starting"}
	wantIDs := make([]string, len(want))
	for i, n := range want {
		wantIDs[i] = f.sandboxes[n]
	}
	slices.Sort(wantIDs)
	got := slices.Clone(acc.Selected)
	slices.Sort(got)
	if !slices.Equal(got, wantIDs) {
		t.Fatalf("selected %v, want %v", got, wantIDs)
	}
	for _, name := range []string{"stopped", "stopped2"} {
		if pin := f.pin(t, f.own, f.sandboxes[name]); pin != f.v2.ID {
			t.Errorf("%s is on %s, want the target", name, pin)
		}
	}
	// What the accept leaves alone, pins included: running ones move only by their job.
	for _, name := range []string{"running", "ready", "archiving", "starting", "noenv", "elsewhere", "deleted", "current"} {
		if pin := f.pin(t, f.own, f.sandboxes[name]); pin != f.pinsBefore[name] {
			t.Errorf("%s: pin moved from %s to %s", name, f.pinsBefore[name], pin)
		}
	}
	for _, name := range []string{"archiving", "starting"} {
		ev := f.events(t, name)
		if len(ev) != 1 || !upgradeEventIs(t, ev[0], db.UpgradeReasonBusy, f.v2.Number) {
			t.Errorf("%s: events %+v", name, ev)
		}
	}
	for _, name := range []string{"running", "ready", "stopped", "noenv", "elsewhere", "current"} {
		if ev := f.events(t, name); len(ev) != 0 {
			t.Errorf("%s has failure events %+v", name, ev)
		}
	}

	// The jobs: one per running sandbox of the environment, with the target and a
	// time, and nothing else in the payload.
	rows, err := f.s.Pool().Query(t.Context(), `SELECT sandbox_id, payload::text FROM jobs WHERE kind = $1 AND state = 'queued'`, db.JobEnvironment)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var id, payload string
		if err := rows.Scan(&id, &payload); err != nil {
			t.Fatal(err)
		}
		seen[id] = true
		var p db.EnvironmentPayload
		if err := json.Unmarshal([]byte(payload), &p); err != nil || p.Target == nil || *p.Target != f.v2.ID || p.NotAfterMs == 0 {
			t.Errorf("payload %s: %+v, %v", payload, p, err)
		}
		if strings.Contains(payload, "=") || strings.Contains(payload, "A\":") {
			t.Errorf("payload %s holds more than ids", payload)
		}
	}
	if len(seen) != 2 || !seen[f.sandboxes["running"]] || !seen[f.sandboxes["ready"]] {
		t.Fatalf("jobs for %v", seen)
	}
}

// TestUpgradeAcceptOtherAccount: the same request as another account moves
// nothing and finds nothing; the first account's sandbox ids are as unknown to it as
// an id that never existed, and the answer is byte for byte the same.
func TestUpgradeAcceptOtherAccount(t *testing.T) {
	f := upgradeSetup(t)
	stranger := owner(t, f.s)
	_, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{Owner: stranger, Environment: f.base.ID})
	if err != db.ErrNotFound {
		t.Fatalf("foreign environment: %v", err)
	}
	// The stranger's own environment, with the first account's sandbox named.
	strangerEnv := envsBase(t, f.s, stranger)
	envsSetVar(t, f.s, stranger, strangerEnv.ID, "Z", "1")
	var errs []string
	for _, id := range []string{f.sandboxes["running"], f.sandboxes["deleted"], ids.Sandbox()} {
		_, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
			Owner: stranger, Environment: strangerEnv.ID, AgentIDs: []string{id}, AgentIDsGiven: true,
		})
		if err != db.ErrUnknownAgent {
			t.Fatalf("%s: %v", id, err)
		}
		errs = append(errs, fmt.Sprint(err))
	}
	if errs[0] != errs[1] || errs[1] != errs[2] {
		t.Fatalf("answers differ: %v", errs)
	}
	for name, id := range f.sandboxes {
		if pin := f.pin(t, f.own, id); pin != f.pinsBefore[name] {
			t.Errorf("%s moved", name)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM jobs WHERE kind = $1`, db.JobEnvironment); n != 0 {
		t.Fatalf("%d jobs", n)
	}
}

// TestUpgradeAcceptAgentIDs: a list selects those and no others; an empty list
// selects nothing; one unknown id refuses the whole request before anything changes;
// ids that are not eligible are skipped without an error and are not counted.
func TestUpgradeAcceptAgentIDs(t *testing.T) {
	f := upgradeSetup(t)
	ids := func(names ...string) []string {
		var out []string
		for _, n := range names {
			out = append(out, f.sandboxes[n])
		}
		return out
	}
	acc := f.accept(t, db.UpgradeRequest{AgentIDs: []string{}, AgentIDsGiven: true})
	if len(acc.Selected) != 0 || acc.Moved != 0 || len(acc.JobIDs) != 0 {
		t.Fatalf("an empty list selected %+v", acc)
	}
	_, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.own, Environment: f.base.ID, AgentIDsGiven: true,
		AgentIDs: append(ids("stopped", "running"), "bx_doesnotexist"),
	})
	if err != db.ErrUnknownAgent {
		t.Fatalf("an unknown id: %v", err)
	}
	if pin := f.pin(t, f.own, f.sandboxes["stopped"]); pin != f.pinsBefore["stopped"] {
		t.Fatal("a refused request moved a sandbox")
	}
	// A deleted id is unknown too.
	if _, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.own, Environment: f.base.ID, AgentIDsGiven: true, AgentIDs: ids("deleted"),
	}); err != db.ErrUnknownAgent {
		t.Fatalf("a deleted id: %v", err)
	}
	// noEnv, another environment and already-current ones are no error and not counted; the same id twice is one.
	acc = f.accept(t, db.UpgradeRequest{AgentIDsGiven: true, AgentIDs: append(ids("noenv", "elsewhere", "current", "stopped", "stopped"), f.sandboxes["running"])})
	if acc.Moved != 1 || len(acc.JobIDs) != 1 || len(acc.Selected) != 2 {
		t.Fatalf("%+v", acc)
	}
	if pin := f.pin(t, f.own, f.sandboxes["stopped2"]); pin != f.pinsBefore["stopped2"] {
		t.Fatal("a sandbox that was not named moved")
	}
}

// TestUpgradeAcceptIsRepeatable: the second request counts only what is still
// older. A sandbox that moved is not selected again.
func TestUpgradeAcceptIsRepeatable(t *testing.T) {
	f := upgradeSetup(t)
	f.accept(t, db.UpgradeRequest{})
	acc := f.accept(t, db.UpgradeRequest{})
	if acc.Moved != 0 || len(acc.Selected) != 4 { // the two running and the two failures
		t.Fatalf("second request: %+v", acc)
	}
}

// TestUpgradeAcceptStoppedLimits: a stopped sandbox whose own env is over the
// limits together with the target's variables stays on its version and has an event
// with a fixed reason; the others of the same request move (three stopped, one over).
func TestUpgradeAcceptStoppedLimits(t *testing.T) {
	s, own := genStore(t)
	base := envsBase(t, s, own)
	envsSetVar(t, s, own, base.ID, "A", "1")
	big := map[string]string{}
	for i := range 700 {
		big[fmt.Sprintf("OWN_%d", i)] = "x"
	}
	var made []string
	for _, p := range []db.CreateSandboxParams{{Owner: own}, {Owner: own, Env: big}, {Owner: own}} {
		sbx := create(t, s, p).Sandbox
		genExec(t, s, `UPDATE sandboxes SET state = 'archived' WHERE id = $1`, sbx.ID)
		made = append(made, sbx.ID)
	}
	target, err := s.ChangeEnvironment(t.Context(), own, base.ID, func(c *environments.Config) error {
		var b strings.Builder
		for i := range 700 {
			fmt.Fprintf(&b, "ENV_%d=y\n", i)
		}
		c.EnvContents = b.String()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	acc, err := s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{Owner: own, Environment: base.ID, StartWithin: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if acc.Moved != 2 || acc.Failed != 1 {
		t.Fatalf("moved %d, failed %d; want 2, 1", acc.Moved, acc.Failed)
	}
	f := &upgradeFixture{s: s, own: own, sandboxes: map[string]string{"over": made[1]}}
	pins := func(id string) uuid.UUID { return f.pin(t, own, id) }
	if pins(made[0]) != target.ID || pins(made[2]) != target.ID || pins(made[1]) == target.ID {
		t.Fatalf("pins: %v %v %v, target %v", pins(made[0]), pins(made[1]), pins(made[2]), target.ID)
	}
	ev := f.events(t, "over")
	if len(ev) != 1 || !upgradeEventIs(t, ev[0], db.UpgradeReasonTooLarge, target.Number) {
		t.Fatalf("events %+v", ev)
	}
	// The same check for one that stopped after the accept.
	moved, over, err := s.MoveStoppedPin(t.Context(), own, made[1], target.ID)
	if err != nil || moved || !over {
		t.Fatalf("MoveStoppedPin of the one over the limit: moved=%v over=%v %v", moved, over, err)
	}
	// Another variable of the sandbox's own, with a copy of the target's name, would have fit.
}

// TestUpgradeAcceptLockTimeout: a row that another transaction holds fails the accept
// with the lock timeout the neighbours map to 503, and writes nothing.
func TestUpgradeAcceptLockTimeout(t *testing.T) {
	f := upgradeSetup(t)
	tx, err := f.s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	if _, err := tx.Exec(t.Context(), `SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE`, f.sandboxes["stopped2"]); err != nil {
		t.Fatal(err)
	}
	_, err = f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{Owner: f.own, Environment: f.base.ID, StartWithin: time.Minute})
	if !db.IsLockTimeout(err) {
		t.Fatalf("accept with a held row: %v", err)
	}
	for name, id := range f.sandboxes {
		if pin := f.pin(t, f.own, id); pin != f.pinsBefore[name] {
			t.Errorf("%s moved by a failed accept", name)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM jobs WHERE kind = $1`, db.JobEnvironment); n != 0 {
		t.Fatalf("%d jobs written by a failed accept", n)
	}
}

// TestUpgradeLiveOnly: the push of /secrets leaves stopped sandboxes on their
// version and does not mark the busy ones.
func TestUpgradeLiveOnly(t *testing.T) {
	f := upgradeSetup(t)
	acc := f.accept(t, db.UpgradeRequest{LiveOnly: true, Version: f.v2.ID})
	if acc.Moved != 0 || len(acc.JobIDs) != 2 {
		t.Fatalf("%+v", acc)
	}
	for _, name := range []string{"stopped", "stopped2"} {
		if pin := f.pin(t, f.own, f.sandboxes[name]); pin != f.pinsBefore[name] {
			t.Errorf("%s moved by a push", name)
		}
	}
	// A version of another environment is not the caller's target.
	if _, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.own, Environment: f.base.ID, Version: f.otherPin.ID, LiveOnly: true,
	}); err != db.ErrNotFound {
		t.Fatalf("a version of another environment: %v", err)
	}
}

// TestUpgradeWithdrawAndPending: the wait and the withdraw are one statement each
// for any number of jobs, and a running job is not withdrawn.
func TestUpgradeWithdrawAndPending(t *testing.T) {
	f := upgradeSetup(t)
	acc := f.accept(t, db.UpgradeRequest{})
	q, r, err := f.s.UpgradeJobsPending(t.Context(), acc.JobIDs)
	if err != nil || q != 2 || r != 0 {
		t.Fatalf("pending %d queued %d running: %v", q, r, err)
	}
	genExec(t, f.s, `UPDATE jobs SET state = 'running' WHERE id = $1`, acc.JobIDs[0])
	n, err := f.s.WithdrawUpgradeJobs(t.Context(), acc.JobIDs)
	if err != nil || n != 1 {
		t.Fatalf("withdrew %d: %v", n, err)
	}
	q, r, _ = f.s.UpgradeJobsPending(t.Context(), acc.JobIDs)
	if q != 0 || r != 1 {
		t.Fatalf("after the withdraw: %d queued %d running", q, r)
	}
	if q, r, err = f.s.UpgradeJobsPending(t.Context(), nil); q != 0 || r != 0 || err != nil {
		t.Fatalf("no jobs: %d %d %v", q, r, err)
	}
}

// TestUpgradeOutcome: the final counts are what the rows say.
func TestUpgradeOutcome(t *testing.T) {
	f := upgradeSetup(t)
	acc := f.accept(t, db.UpgradeRequest{})
	// "running" got its pin, "ready" did not, one stopped one is deleted since.
	genExec(t, f.s, `UPDATE sandboxes SET environment_version_id = $2 WHERE id = $1`, f.sandboxes["running"], f.v2.ID)
	genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, f.sandboxes["stopped2"])
	c, err := f.s.UpgradeOutcome(t.Context(), f.own, acc.Selected, f.v2)
	if err != nil {
		t.Fatal(err)
	}
	// live: running; stopped: stopped; failed: ready, archiving, starting; stopped2 is gone.
	if c.Live != 1 || c.Stopped != 1 || c.Failed != 3 {
		t.Fatalf("%+v", c)
	}
	// Another account's count of the same ids is empty.
	if c, _ := f.s.UpgradeOutcome(t.Context(), owner(t, f.s), acc.Selected, f.v2); c != (db.UpgradeCounts{}) {
		t.Fatalf("a stranger counted %+v", c)
	}
}

// TestUpgradeEventsNoContent (U7): neither an event nor a job holds a value, a path or a
// script; the planted ones are in the environment and the sandbox's own env.
func TestUpgradeEventsNoContent(t *testing.T) {
	s, own := genStore(t)
	base := envsBase(t, s, own)
	const planted = "PLANTED-ENV-VALUE-4711"
	envsSetVar(t, s, own, base.ID, "SECRET_NAME_4711", planted)
	sbx := create(t, s, db.CreateSandboxParams{Owner: own, Env: map[string]string{"OWN_4711": planted}}).Sandbox
	genExec(t, s, `UPDATE sandboxes SET state = 'archiving' WHERE id = $1`, sbx.ID)
	if _, err := s.ChangeEnvironment(t.Context(), own, base.ID, func(c *environments.Config) error {
		c.SecretFiles = []environments.SecretFile{{Path: ".planted/4711", Contents: planted}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{Owner: own, Environment: base.ID, StartWithin: time.Minute}); err != nil {
		t.Fatal(err)
	}
	f := &upgradeFixture{s: s, own: own, sandboxes: map[string]string{"s": sbx.ID}}
	events := f.events(t, "s")
	if len(events) != 1 {
		t.Fatalf("%d events", len(events))
	}
	for _, text := range []string{events[0].Data, events[0].Type} {
		for _, leak := range []string{planted, "4711", ".planted"} {
			if strings.Contains(text, leak) {
				t.Errorf("event holds %q: %s", leak, text)
			}
		}
	}
	var data map[string]any
	if err := json.Unmarshal([]byte(events[0].Data), &data); err != nil || len(data) != 2 {
		t.Fatalf("event data %s: %v", events[0].Data, err)
	}
	if !slices.Equal(slices.Sorted(maps.Keys(data)), []string{"reason", "version"}) {
		t.Fatalf("event data %s", events[0].Data)
	}
}

// upgradeEventIs decodes the data of a failure event and compares the reason and the
// version number exactly.
func upgradeEventIs(t *testing.T, e db.SandboxEvent, reason string, version int) bool {
	t.Helper()
	var data struct {
		Reason  string `json:"reason"`
		Version int    `json:"version"`
	}
	if err := json.Unmarshal([]byte(e.Data), &data); err != nil {
		t.Fatalf("event data %q: %v", e.Data, err)
	}
	return e.Type == db.EventEnvironmentUpgradeFailed && data.Reason == reason && data.Version == version
}

// upgradeClaim queues a sandbox.environment job for the sandbox, claims it and
// returns the claim, the way a worker holds one.
func upgradeClaim(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string) db.JobClaim {
	t.Helper()
	genExec(t, s, `UPDATE jobs SET state = 'cancelled' WHERE state <> 'done'`)
	job, err := s.EnqueueJob(t.Context(), db.JobInput{
		Kind: db.JobEnvironment, OwnerID: own, SandboxID: &sandboxID, Payload: `{"NodeID":"node-a"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.ClaimJob(t.Context(), "w", time.Minute)
	if err != nil || got.ID != job.ID {
		t.Fatalf("claim: %v %v", got.ID, err)
	}
	return db.JobClaim{JobID: got.ID, Worker: "w", Token: got.LeaseToken}
}

// upgradeOne is a ready sandbox of an account whose base has versions 1 and 2, on
// version 1.
func upgradeOne(t *testing.T) (s *db.Store, own uuid.UUID, sbx db.Sandbox, v1, v2 db.EnvironmentVersion) {
	t.Helper()
	s, own = genStore(t)
	base := envsBase(t, s, own)
	v1 = envsSetVar(t, s, own, base.ID, "A", "1")
	sbx = genSandbox(t, s, own, db.StateReady)
	v2 = envsSetVar(t, s, own, base.ID, "A", "2")
	return s, own, sbx, v1, v2
}

// TestUpgradeRecordOfAnOlderCall: the record of a call that a newer begin has
// overtaken moves nothing: the pin stays and the mark stays, because the node may
// hold either call's set. The newer call's record then clears the mark.
func TestUpgradeRecordOfAnOlderCall(t *testing.T) {
	s, own, sbx, v1, v2 := upgradeOne(t)
	claim := upgradeClaim(t, s, own, sbx.ID)
	first, err := s.BeginUpgrade(t.Context(), claim, own, sbx.ID, 0, db.UpgradeTarget{Version: v2.ID, Budget: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.BeginEnvironment(t.Context(), claim, own, sbx.ID, 0) // the way back
	if err != nil || second.Revision != first.Revision+1 {
		t.Fatalf("second begin: revision %d after %d: %v", second.Revision, first.Revision, err)
	}
	_, err = s.RecordEnvironment(t.Context(), claim, own, sbx.ID, db.EnvironmentRecord{
		Revision: first.Revision, Delivery: db.EnvDeliveryApplied, PinTo: &v2.ID, EndsAt: first.EndsAt,
	})
	if !errors.Is(err, db.ErrConflict) {
		t.Fatalf("the record of the older call: %v", err)
	}
	got, err := s.Sandbox(t.Context(), own, sbx.ID)
	if err != nil || *got.EnvironmentVersionID != v1.ID || got.EnvApplyingVersionID == nil || *got.EnvApplyingVersionID != v2.ID {
		t.Fatalf("pin %v, mark %v: the pin stays and the mark stays (%v)", got.EnvironmentVersionID, got.EnvApplyingVersionID, err)
	}
	if _, err := s.RecordEnvironment(t.Context(), claim, own, sbx.ID, db.EnvironmentRecord{
		Revision: second.Revision, Delivery: db.EnvDeliveryApplied,
	}); err != nil {
		t.Fatal(err)
	}
	got, _ = s.Sandbox(t.Context(), own, sbx.ID)
	if *got.EnvironmentVersionID != v1.ID || got.EnvApplyingVersionID != nil {
		t.Fatalf("after the way back: pin %v, mark %v", got.EnvironmentVersionID, got.EnvApplyingVersionID)
	}
}

// TestUpgradeNeverMovesBackwards: a job whose target is not newer than the pin (a
// slow push of version 2 while the sandbox is on 3, or the same version) is stale and
// writes nothing: no revision, no mark. A record that would move the pin back
// is refused too.
func TestUpgradeNeverMovesBackwards(t *testing.T) {
	s, own, sbx, v1, v2 := upgradeOne(t)
	base := envsBase(t, s, own)
	v3 := envsSetVar(t, s, own, base.ID, "A", "3")
	genExec(t, s, `UPDATE sandboxes SET environment_version_id = $2 WHERE id = $1`, sbx.ID, v3.ID)
	claim := upgradeClaim(t, s, own, sbx.ID)
	for name, target := range map[string]db.EnvironmentVersion{"older": v2, "oldest": v1, "same": v3} {
		_, err := s.BeginUpgrade(t.Context(), claim, own, sbx.ID, 0, db.UpgradeTarget{Version: target.ID, Budget: time.Minute})
		if !errors.Is(err, db.ErrUpgradeStale) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	got, _ := s.Sandbox(t.Context(), own, sbx.ID)
	if *got.EnvironmentVersionID != v3.ID || got.EnvironmentRevision != sbx.EnvironmentRevision || got.EnvApplyingVersionID != nil {
		t.Fatalf("pin %v, revision %d (was %d), mark %v", got.EnvironmentVersionID, got.EnvironmentRevision, sbx.EnvironmentRevision, got.EnvApplyingVersionID)
	}
	// A record with a mark that names an older version does not move the pin back.
	plan, err := s.BeginEnvironment(t.Context(), claim, own, sbx.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	genExec(t, s, `UPDATE sandboxes SET env_applying_version_id = $2 WHERE id = $1`, sbx.ID, v2.ID)
	_, err = s.RecordEnvironment(t.Context(), claim, own, sbx.ID, db.EnvironmentRecord{
		Revision: plan.Revision, Delivery: db.EnvDeliveryApplied, PinTo: &v2.ID, EndsAt: time.Now().Add(time.Minute),
	})
	if !errors.Is(err, db.ErrConflict) {
		t.Fatalf("a record that moves the pin back: %v", err)
	}
	if got, _ = s.Sandbox(t.Context(), own, sbx.ID); *got.EnvironmentVersionID != v3.ID {
		t.Fatalf("the pin moved back to %v", got.EnvironmentVersionID)
	}
}

// TestUpgradeAcceptPartition: every selected sandbox is exactly one of moved, queued
// or failed, also when one of them stops being stopped while the accept waits for its
// lock: it is counted as busy, not lost between two reads.
func TestUpgradeAcceptPartition(t *testing.T) {
	f := upgradeSetup(t)
	tx, err := f.s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(t.Context()))
	if _, err := tx.Exec(t.Context(), `SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE`, f.sandboxes["stopped2"]); err != nil {
		t.Fatal(err)
	}
	type result struct {
		acc db.UpgradeAccepted
		err error
	}
	done := make(chan result, 1)
	go func() {
		acc, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{Owner: f.own, Environment: f.base.ID, StartWithin: time.Minute})
		done <- result{acc, err}
	}()
	time.Sleep(300 * time.Millisecond) // the accept is waiting for the lock
	// The sandbox is resumed meanwhile.
	if _, err := tx.Exec(t.Context(), `UPDATE sandboxes SET state = 'provisioning' WHERE id = $1`, f.sandboxes["stopped2"]); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("the accept failed (the lock wait is 10 s, the pause 300 ms): %v", r.err)
	}
	if !slices.Contains(r.acc.Selected, f.sandboxes["stopped2"]) {
		t.Fatalf("the sandbox that was resumed meanwhile is in no list: %v", r.acc.Selected)
	}
	if got := r.acc.Moved + len(r.acc.JobIDs) + r.acc.Failed; got != len(r.acc.Selected) {
		t.Fatalf("moved %d + jobs %d + failed %d = %d, selected %d", r.acc.Moved, len(r.acc.JobIDs), r.acc.Failed, got, len(r.acc.Selected))
	}
	if pin := f.pin(t, f.own, f.sandboxes["stopped2"]); pin != f.pinsBefore["stopped2"] {
		t.Fatal("a sandbox that is no longer stopped had its pin moved by the accept")
	}
}

// TestUpgradeWithdrawWritesTheEvents: the jobs that were not begun are cancelled and
// their sandboxes get the event, in one statement; a running job and its sandbox are left.
func TestUpgradeWithdrawWritesTheEvents(t *testing.T) {
	f := upgradeSetup(t)
	acc := f.accept(t, db.UpgradeRequest{})
	var running string
	if err := f.s.Pool().QueryRow(t.Context(), `UPDATE jobs SET state = 'running' WHERE id = $1 RETURNING sandbox_id`, acc.JobIDs[0]).Scan(&running); err != nil {
		t.Fatal(err)
	}
	var queued string
	if err := f.s.Pool().QueryRow(t.Context(), `SELECT sandbox_id FROM jobs WHERE id = $1`, acc.JobIDs[1]).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	before := map[string]int{}
	for name, id := range f.sandboxes {
		if id == queued || id == running {
			before[id] = len(f.events(t, name))
		}
	}
	if n, err := f.s.WithdrawUpgradeJobs(t.Context(), acc.JobIDs); err != nil || n != 1 {
		t.Fatalf("withdrew %d: %v", n, err)
	}
	for name, id := range f.sandboxes {
		switch id {
		case queued:
			ev := f.events(t, name)
			if len(ev) != before[id]+1 || !upgradeEventIs(t, ev[len(ev)-1], db.UpgradeReasonUnavailable, acc.Target.Number) {
				t.Errorf("the withdrawn job's sandbox %s: events %+v", name, ev)
			}
		case running:
			if got := len(f.events(t, name)); got != before[id] {
				t.Errorf("the running job's sandbox %s got an event", name)
			}
		}
	}
	// A second withdraw finds nothing and writes nothing.
	if n, _ := f.s.WithdrawUpgradeJobs(t.Context(), acc.JobIDs); n != 0 {
		t.Fatalf("a second withdraw cancelled %d", n)
	}
}

// TestPushOutcomeAfterAFailedAccept: the accept of a push meets a lock it cannot get
// (the row of the running sandbox is held, and the job's foreign key waits for it;
// the wait ends with the context, which is the same error path as the lock timeout
// without the 10 s) and fails. The read that
// follows, on a context of its own, counts what the push left behind: of one running
// sandbox on the old version, one starting, one stopped, one of another environment
// and one of another account, exactly the first two are failed, none updated; the
// stopped one and the foreign ones are in no count. A sandbox that is on the new
// version is updated.
func TestPushOutcomeAfterAFailedAccept(t *testing.T) {
	s, own := genStore(t)
	base := envsBase(t, s, own)
	envsSetVar(t, s, own, base.ID, "A", "1")
	other, err := s.CreateEnvironment(t.Context(), own, "other")
	if err != nil {
		t.Fatal(err)
	}
	envsSetVar(t, s, own, other.ID, "B", "1")
	mk := func(owner uuid.UUID, state string, env db.EnvironmentChoice) string {
		sbx := create(t, s, db.CreateSandboxParams{Owner: owner, Environment: env}).Sandbox
		genExec(t, s, `UPDATE sandboxes SET state = $2 WHERE id = $1`, sbx.ID, state)
		return sbx.ID
	}
	running := mk(own, "ready", db.EnvironmentChoice{})
	mk(own, "provisioning", db.EnvironmentChoice{})
	mk(own, "archived", db.EnvironmentChoice{})
	mk(own, "ready", db.EnvironmentChoice{Name: "other"})
	stranger := owner(t, s)
	envsBase(t, s, stranger)
	mk(stranger, "ready", db.EnvironmentChoice{})
	v2 := envsSetVar(t, s, own, base.ID, "A", "2")

	// Hold the running sandbox's row: the accept waits for it.
	tx, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(t.Context()))
	if _, err := tx.Exec(t.Context(), `SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE`, running); err != nil {
		t.Fatal(err)
	}
	flow, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if _, err := s.AcceptEnvironmentUpgrade(flow, db.UpgradeRequest{
		Owner: own, Environment: base.ID, Version: v2.ID, LiveOnly: true, StartWithin: time.Minute,
	}); err == nil {
		t.Fatal("the accept got its lock although the row is held")
	}
	// The flow's time is over; the read has a context of its own.
	read := context.WithoutCancel(flow)
	got, err := s.PushOutcome(read, own, base.ID, v2)
	if err != nil {
		t.Fatal(err)
	}
	if got != (db.PushCounts{Updated: 0, Failed: 2}) {
		t.Fatalf("counts %+v, want 0 updated and exactly the running and the starting one failed", got)
	}

	// A running sandbox created after the version is on it: updated.
	mk(own, "ready", db.EnvironmentChoice{})
	if got, err = s.PushOutcome(read, own, base.ID, v2); err != nil || got != (db.PushCounts{Updated: 1, Failed: 2}) {
		t.Fatalf("counts %+v: %v", got, err)
	}
}
