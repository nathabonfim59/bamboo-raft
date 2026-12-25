package db_test

// Whose settings an organization's sandbox follows: data retention is its
// creator's, and a member's private webhook and telemetry endpoints get nothing
// of it. These tests need BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestZDROfAnOrgSandboxFollowsItsCreator: what a member with zero data retention
// makes in an org keeps nothing, and what a teammate makes there is kept,
// although the member with the setting is in the same org.
func TestZDROfAnOrgSandboxFollowsItsCreator(t *testing.T) {
	t.Run("stop", func(t *testing.T) {
		f := accessDBSetup(t)
		me, mate := f.mate, f.creator
		theirs := f.ready(t, mate, db.EnvironmentChoice{})
		mine := f.ready(t, me, db.EnvironmentChoice{})
		zdrSet(t, f.s, me, db.RetentionZDR, true)
		kdStop(t, f.s, f.org, theirs, "", false, db.FinalizeStopParams{})
		zdrKept(t, f.s, f.org, theirs.ID, db.StateArchived)
		if out := kdStop(t, f.s, f.org, mine, "", false, db.FinalizeStopParams{}); out.DeletedAt == nil {
			t.Fatal("a stop kept the org sandbox of a member with zero data retention")
		}
		zdrDeleted(t, f.s, f.org, mine.ID)
	})

	t.Run("save", func(t *testing.T) {
		f := accessDBSetup(t)
		me, mate := f.mate, f.creator
		zdrSet(t, f.s, me, db.RetentionZDR, true)
		save := func(person uuid.UUID, name string) error {
			sbx := f.ready(t, person, db.EnvironmentChoice{})
			_, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
				Owner: f.org, CreatedBy: person, SandboxID: sbx.ID, Name: name,
			})
			return err
		}
		if err := save(me, "mine"); !errors.Is(err, db.ErrZeroDataRetention) {
			t.Fatalf("save of a member with zero data retention: %v, want ErrZeroDataRetention", err)
		}
		if err := save(mate, "theirs"); err != nil {
			t.Fatalf("save of a teammate: %v", err)
		}
	})

	t.Run("enabling", func(t *testing.T) {
		f := accessDBSetup(t)
		me, mate := f.mate, f.creator
		personal := phase1CreateReady(t, f.s, me, db.CreateSandboxParams{})
		running := f.ready(t, me, db.EnvironmentChoice{})
		mine := f.ready(t, me, db.EnvironmentChoice{})
		theirs := f.ready(t, mate, db.EnvironmentChoice{})
		for _, p := range []db.AcceptSnapshotSaveParams{
			{Owner: f.org, CreatedBy: me, SandboxID: running.ID, Name: "mine"},
			{Owner: f.org, CreatedBy: mate, SandboxID: theirs.ID, Name: "theirs"},
		} {
			saved, err := f.s.AcceptSnapshotSave(t.Context(), p)
			if err != nil {
				t.Fatalf("save %q: %v", p.Name, err)
			}
			snapshotCompleteSave(t, f.s, saved, 4096)
		}
		phase1Stopped(t, f.s, me, personal)
		phase1Stopped(t, f.s, f.org, mine)
		phase1Stopped(t, f.s, f.org, theirs)

		impact, err := f.s.RetentionImpact(t.Context(), me)
		if err != nil || impact != (db.RetentionImpact{ArchivedSandboxes: 2, SavedSnapshots: 1}) {
			t.Errorf("impact = %+v %v, want 2 sandboxes and 1 saved snapshot", impact, err)
		}
		zdrSet(t, f.s, me, db.RetentionZDR, true)
		queued, err := f.s.QueueZDR(t.Context(), me, 100)
		if err != nil || queued != (db.ZDRQueue{Sandboxes: 2, Snapshots: 1}) {
			t.Fatalf("enabling queued %+v %v, want 2 sandboxes and 1 saved snapshot", queued, err)
		}
		zdrDeleted(t, f.s, me, personal.ID)
		zdrDeleted(t, f.s, f.org, mine.ID)
		zdrKept(t, f.s, f.org, theirs.ID, db.StateArchived)
		zdrKept(t, f.s, f.org, running.ID, db.StateReady)
		if _, err := f.s.SavedSnapshotByName(t.Context(), f.org, "mine"); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("the member's saved snapshot survived: %v", err)
		}
		if _, err := f.s.SavedSnapshotByName(t.Context(), f.org, "theirs"); err != nil {
			t.Errorf("the teammate's saved snapshot: %v", err)
		}
		if swept, err := f.s.QueueZDR(t.Context(), uuid.Nil(), 100); err != nil || swept != (db.ZDRQueue{}) {
			t.Errorf("the sweep after it: %+v %v, want nothing", swept, err)
		}

		// The member follows the deletions of what they made, and nobody else's
		// listing shows them. Out of the org, only those of the own wallet stay.
		listed := func(person uuid.UUID) int {
			t.Helper()
			ops, _, err := f.s.ZDROperations(t.Context(), person, db.SandboxScope{}, nil, 10)
			if err != nil {
				t.Fatal(err)
			}
			return len(ops)
		}
		if n := listed(me); n != 2 {
			t.Errorf("the member's operations: %d, want 2", n)
		}
		if n := listed(mate); n != 0 {
			t.Errorf("the teammate's operations: %d, want 0", n)
		}
		genExec(t, f.s, `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, f.org, me)
		if n := listed(me); n != 1 {
			t.Errorf("operations of a former member: %d, want 1", n)
		}
	})

	t.Run("memory snapshot", func(t *testing.T) {
		f := accessDBSetup(t)
		me, mate := f.mate, f.creator
		memEraseNode(t, f.s, "node-a", "key-1")
		mine := f.ready(t, me, db.EnvironmentChoice{})
		theirs := f.ready(t, mate, db.EnvironmentChoice{})
		running := f.ready(t, me, db.EnvironmentChoice{})
		_, _, midMine := memEraseKept(t, f.s, f.org, mine.ID)
		_, _, midTheirs := memEraseKept(t, f.s, f.org, theirs.ID)
		zdrSet(t, f.s, me, db.RetentionZDR, true)
		memEraseGone(t, f.s, f.org, mine.ID, midMine, "node-a", db.MemoryRefusedNotAllowed)
		memEraseKeeps(t, f.s, f.org, theirs.ID, midTheirs)
		if _, _, _, _, err := f.s.AcceptSandboxSuspend(t.Context(), f.org, running.ID, false,
			db.MemorySettings{Enabled: true, Expiry: time.Hour}); !errors.Is(err, db.ErrMemoryNotAllowed) {
			t.Errorf("a suspend under zero data retention: %v, want ErrMemoryNotAllowed", err)
		}
	})

	t.Run("log store", func(t *testing.T) {
		f := accessDBSetup(t)
		me, mate := f.mate, f.creator
		mine := f.ready(t, me, db.EnvironmentChoice{})
		theirs := f.ready(t, mate, db.EnvironmentChoice{})
		zdrSet(t, f.s, me, db.RetentionZDR, true)
		if res := sinkAppend(t, outputStart(t, f.s, f.org, mine.ID, true), 4); res.Sink.Ship {
			t.Error("output of the member's sandbox is shipped")
		}
		if res := sinkAppend(t, outputStart(t, f.s, f.org, theirs.ID, true), 4); !res.Sink.Ship {
			t.Error("output of the teammate's sandbox is not shipped")
		}
		// Earlier events (the creates, ...) are not part of this test.
		genExec(t, f.s, `UPDATE sandbox_events SET sink_shipped_at = now()`)
		sinkEvent(t, f.s, f.org, mine.ID, `{}`, 0)
		want := sinkEvent(t, f.s, f.org, theirs.ID, `{}`, 0)
		res, err := f.s.ShipSandboxEvents(t.Context(), 100, time.Hour)
		if err != nil || len(res.Events) != 1 || res.Events[0].ID != want {
			t.Errorf("shipped events %+v %v, want only event %d", res.Events, err, want)
		}
	})
}

// TestZDREnablingLeavesAFormerOrgAlone: what a person made in an org they left
// stays the org's: enabling zero data retention neither counts, deletes nor
// lists it, and the sweep leaves it too. The person's own wallet is covered.
func TestZDREnablingLeavesAFormerOrgAlone(t *testing.T) {
	f := accessDBSetup(t)
	me := f.mate
	memEraseNode(t, f.s, "node-a", "key-1")
	personal := phase1CreateReady(t, f.s, me, db.CreateSandboxParams{})
	left := f.ready(t, me, db.EnvironmentChoice{})
	saved, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: f.org, CreatedBy: me, SandboxID: left.ID, Name: "left",
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshotCompleteSave(t, f.s, saved, 4096)
	phase1Stopped(t, f.s, me, personal)
	_, _, memory := memEraseKept(t, f.s, f.org, left.ID)
	genExec(t, f.s, `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, f.org, me)

	impact, err := f.s.RetentionImpact(t.Context(), me)
	if err != nil || impact != (db.RetentionImpact{ArchivedSandboxes: 1}) {
		t.Errorf("impact = %+v %v, want the personal sandbox only", impact, err)
	}
	zdrSet(t, f.s, me, db.RetentionZDR, true)
	memEraseKeeps(t, f.s, f.org, left.ID, memory)
	queued, err := f.s.QueueZDR(t.Context(), me, 100)
	if err != nil || queued != (db.ZDRQueue{Sandboxes: 1}) {
		t.Errorf("enabling queued %+v %v, want the personal sandbox only", queued, err)
	}
	if swept, err := f.s.QueueZDR(t.Context(), uuid.Nil(), 100); err != nil || swept != (db.ZDRQueue{}) {
		t.Errorf("the sweep queued %+v %v, want nothing", swept, err)
	}
	// Also when the person left after the sweep had read its page.
	if _, accepted, err := f.s.AcceptZDRDeletion(t.Context(), f.org, left.ID); err != nil || accepted {
		t.Errorf("a deletion in the org the person left: accepted %v, %v", accepted, err)
	}
	ops, _, err := f.s.ZDROperations(t.Context(), me, db.SandboxScope{}, nil, 10)
	if err != nil || len(ops) != 1 || ops[0].TargetID != personal.ID {
		t.Errorf("operations %+v %v, want the personal sandbox only", ops, err)
	}
	zdrDeleted(t, f.s, me, personal.ID)
	zdrKept(t, f.s, f.org, left.ID, db.StateArchived)
	if _, err := f.s.SavedSnapshotByName(t.Context(), f.org, "left"); err != nil {
		t.Errorf("the snapshot saved in the org the person left: %v", err)
	}
}

// TestZDROfAFormerMemberEndsInTheOrg: once a person has left an org, their zero
// data retention does not apply to the sandboxes they made there, not even to one
// that was running: a stop keeps it, a suspend may keep its memory and its output
// is shipped. Their own wallet's sandboxes still follow it.
func TestZDROfAFormerMemberEndsInTheOrg(t *testing.T) {
	f := accessDBSetup(t)
	me := f.mate
	memEraseNode(t, f.s, "node-a", "key-1")
	personal := phase1CreateReady(t, f.s, me, db.CreateSandboxParams{})
	stopped := f.ready(t, me, db.EnvironmentChoice{})
	suspended := f.ready(t, me, db.EnvironmentChoice{})
	running := f.ready(t, me, db.EnvironmentChoice{})
	zdrSet(t, f.s, me, db.RetentionZDR, true)
	if r, err := f.s.SandboxRetention(t.Context(), f.org, stopped.ID); err != nil || !r.ZDR() {
		t.Fatalf("retention of a member's sandbox: %+v %v, want zero data retention on", r, err)
	}
	genExec(t, f.s, `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, f.org, me)

	if r, err := f.s.SandboxRetention(t.Context(), f.org, stopped.ID); err != nil || r.ZDR() {
		t.Errorf("retention of a former member's sandbox: %+v %v, want zero data retention off", r, err)
	}
	if _, err := f.s.SandboxRetention(t.Context(), me, stopped.ID); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("retention of a sandbox in another wallet: %v, want ErrNotFound", err)
	}
	if res := sinkAppend(t, outputStart(t, f.s, f.org, running.ID, true), 4); !res.Sink.Ship {
		t.Error("output of a former member's org sandbox is not shipped")
	}
	if out := kdStop(t, f.s, f.org, stopped, "", false, db.FinalizeStopParams{}); out.DeletedAt != nil {
		t.Error("a stop deleted the org sandbox of a former member")
	}
	if out := kdStop(t, f.s, me, personal, "", false, db.FinalizeStopParams{}); out.DeletedAt == nil {
		t.Error("a stop kept the personal sandbox of a person with zero data retention")
	}
	_, _, memory := memEraseKept(t, f.s, f.org, suspended.ID)
	memEraseKeeps(t, f.s, f.org, suspended.ID, memory)
}

// TestAccountDefaultsInAnOrgFollowTheCreator: snapshots off and monitoring off
// apply to what the person creates and forks in an org, and not to a
// teammate's sandboxes.
func TestAccountDefaultsInAnOrgFollowTheCreator(t *testing.T) {
	f := accessDBSetup(t)
	me, mate := f.mate, f.creator
	source := f.ready(t, me, db.EnvironmentChoice{})
	genComplete(t, f.s, f.org, source.ID, time.Now().UTC())
	zdrSet(t, f.s, me, db.RetentionSnapshotsOff, true)
	zdrSet(t, f.s, me, db.RetentionMonitoringOff, true)

	if got := create(t, f.s, f.params(me)).Sandbox; got.SnapshotsEnabled || got.Monitoring {
		t.Errorf("a create of the member: snapshots %v monitoring %v, want both off", got.SnapshotsEnabled, got.Monitoring)
	}
	if got := create(t, f.s, f.params(mate)).Sandbox; !got.SnapshotsEnabled || !got.Monitoring {
		t.Errorf("a create of a teammate: snapshots %v monitoring %v, want both on", got.SnapshotsEnabled, got.Monitoring)
	}
	explicit := f.params(me)
	explicit.SnapshotsEnabled = new(true)
	if _, err := f.s.CreateSandbox(t.Context(), explicit); !errors.Is(err, db.ErrSnapshotsOffForAccount) {
		t.Errorf("a create that asks for snapshots: %v, want ErrSnapshotsOffForAccount", err)
	}
	fork := forkAdmitParams(f.org, source.ID)
	fork.CreatedBy, fork.IdempotencyKey, fork.RequestSHA256 = me, "", nil
	out, err := f.s.AdmitFork(t.Context(), fork)
	if err != nil {
		t.Fatal(err)
	}
	if out.Sandbox.SnapshotsEnabled || out.Sandbox.Monitoring {
		t.Errorf("a fork of the member: snapshots %v monitoring %v, want both off", out.Sandbox.SnapshotsEnabled, out.Sandbox.Monitoring)
	}
}

// TestOrgSandboxReachesNoPersonalEndpoint: the events of an org's sandbox go to
// no member's webhook or telemetry destination, its creator's included; the same
// person's own sandbox still sends.
func TestOrgSandboxReachesNoPersonalEndpoint(t *testing.T) {
	f := accessDBSetup(t)
	personal := phase1CreateReady(t, f.s, f.creator, db.CreateSandboxParams{})
	shared := f.ready(t, f.creator, db.EnvironmentChoice{})
	translate := func(e db.WebhookSourceEvent) (db.WebhookMessage, bool) {
		return db.WebhookMessage{
			Type:    "sandbox.ready",
			Payload: func(string) ([]byte, error) { return []byte(`{}`), nil },
		}, e.Type == "x.sent"
	}
	webhooks := func() db.FanOutResult {
		t.Helper()
		res, err := f.s.FanOutWebhookEvents(t.Context(), 1000, translate)
		if err != nil {
			t.Fatalf("fan out webhooks: %v", err)
		}
		return res
	}
	// Earlier events (the creates, ...) are not part of this test.
	webhooks()
	telFanOut(t, f.s, 1000)
	if _, err := webhookCreate(t, f.s, f.creator, "https://example.com/h", "whsec_test"); err != nil {
		t.Fatal(err)
	}
	telSet(t, f.s, f.creator, "https://otlp.example.com")

	telAppend(t, f.s, f.org, shared.ID, "x.sent", 1)
	telAppend(t, f.s, f.creator, personal.ID, "x.sent", 1)
	if res := webhooks(); res.Events != 2 || res.Deliveries != 1 {
		t.Errorf("webhooks: %d deliveries of %d events, want 1 of 2", res.Deliveries, res.Events)
	}
	if res := telFanOut(t, f.s, 1000); res.Events != 2 || res.Deliveries != 1 {
		t.Errorf("telemetry: %d deliveries of %d events, want 1 of 2", res.Deliveries, res.Events)
	}
	if n := count(t, f.s, `SELECT count(*) FROM telemetry_deliveries WHERE sandbox_id = $1`, shared.ID); n != 0 {
		t.Errorf("telemetry: %d deliveries of the org's sandbox, want 0", n)
	}
}
