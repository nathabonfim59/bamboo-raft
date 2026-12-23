package db_test

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// webhookPreviousStates lists previousState of the sandbox's events of one
// type, oldest first; "<absent>" for an event without the member.
func webhookPreviousStates(t *testing.T, s *db.Store, sandboxID, eventType string) []string {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `
		SELECT COALESCE(data->>'previousState', '<absent>') FROM sandbox_events
		WHERE sandbox_id = $1 AND type = $2 ORDER BY id`, sandboxID, eventType)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// webhookWantMove asserts that the sandbox's newest event of the type says it
// left previous.
func webhookWantMove(t *testing.T, s *db.Store, sandboxID, eventType, previous string) {
	t.Helper()
	got := webhookPreviousStates(t, s, sandboxID, eventType)
	if len(got) == 0 || got[len(got)-1] != previous {
		t.Fatalf("%s previousState = %v, want the newest to be %q", eventType, got, previous)
	}
}

// TestStateEventsCarryPreviousState follows a sandbox through create, first
// boot, stop, resume and a failure.
func TestStateEventsCarryPreviousState(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	created := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	id := created.ID
	want := func(eventType string, previous ...string) {
		t.Helper()
		if got := webhookPreviousStates(t, s, id, eventType); !slices.Equal(got, previous) {
			t.Fatalf("%s previousState = %v, want %v", eventType, got, previous)
		}
	}
	// A new sandbox left no state.
	want("state.provisioning", "<absent>")

	// Create to ready, through the boot job.
	boot := phase1ClaimKind(t, s, "boot-worker", db.JobProvision)
	ready, err := s.TransitionSandboxJob(t.Context(), boot.ID, "boot-worker", boot.LeaseToken, db.TransitionParams{
		SandboxID: id, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
		ExpectedVersion: created.Version, To: db.StateReady,
	})
	if err != nil {
		t.Fatalf("ready: %v", err)
	}
	if err := s.CompleteJob(t.Context(), boot.ID, "boot-worker", boot.LeaseToken); err != nil {
		t.Fatal(err)
	}
	want("state.ready", "provisioning")

	// The stop path ends in archived.
	archiving, op, stop := phase1ArchivingStop(t, s, own, ready, "stop-worker")
	if _, _, err := s.FinalizeSandboxStop(t.Context(), stop.ID, "stop-worker", stop.LeaseToken, db.FinalizeStopParams{
		Owner: own, SandboxID: id, StopID: op.ID, ExpectedVersion: archiving.Version,
	}); err != nil {
		t.Fatalf("finalize stop: %v", err)
	}
	want("state.archived", "archiving")
	// The stop's own event is still there.
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = 'stop.completed'`, id); n != 1 {
		t.Fatalf("stop.completed events = %d", n)
	}
	if err := s.CompleteJob(t.Context(), stop.ID, "stop-worker", stop.LeaseToken); err != nil {
		t.Fatal(err)
	}

	// Resume to ready.
	accepted, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: id})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	resume := phase1ClaimKind(t, s, "resume-worker", db.JobResume)
	resumed, err := s.FinalizeSandboxResume(t.Context(), resume.ID, "resume-worker", resume.LeaseToken, db.FinalizeResumeParams{
		Owner: own, SandboxID: id, Generation: accepted.Sandbox.LifecycleGeneration,
	})
	if err != nil {
		t.Fatalf("finalize resume: %v", err)
	}
	want("state.ready", "provisioning", "provisioning")

	// A move outside a job.
	if _, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: id, Owner: own, FromStates: []db.SandboxState{db.StateReady},
		ExpectedVersion: resumed.Version, To: db.StateError, ErrorReason: "vm_missing",
		Event: db.EventInput{Data: `{"reason":"vm_missing"}`},
	}); err != nil {
		t.Fatalf("error: %v", err)
	}
	want("state.error", "ready")
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = 'state.error'
		AND data->>'reason' = 'vm_missing'`, id); n != 1 {
		t.Fatal("the caller's event data was lost")
	}
}

func webhookCreate(t *testing.T, s *db.Store, own uuid.UUID, url, secret string) (db.Webhook, error) {
	t.Helper()
	return s.CreateWebhook(t.Context(), db.CreateWebhookParams{
		Owner: own, URL: url, Events: []string{"sandbox.ready"}, Secret: secret,
	})
}

func TestWebhookStore(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	secret := "whsec_" + strings.Repeat("1", 64)
	hook, err := s.CreateWebhook(t.Context(), db.CreateWebhookParams{
		Owner: own, Name: new("ci"), URL: "https://example.com/h",
		Events: []string{"sandbox.ready", "sandbox.error"}, Secret: secret,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if !strings.HasPrefix(hook.ID, "wh_") || len(hook.ID) != 27 || hook.Name == nil || *hook.Name != "ci" {
		t.Fatalf("created = %+v", hook)
	}

	var sealed []byte
	if err := s.Pool().QueryRow(t.Context(), `SELECT secret_sealed FROM webhooks WHERE id = $1`, hook.ID).Scan(&sealed); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, []byte(secret)) || bytes.Contains(sealed, []byte(strings.Repeat("1", 16))) {
		t.Fatal("the secret is stored in the clear")
	}
	if got, err := s.WebhookSigningSecret(t.Context(), own, hook.ID); err != nil || got != secret {
		t.Fatalf("signing secret does not round trip: %v", err)
	}

	// A sealed secret copied to another webhook does not open.
	second, err := webhookCreate(t, s, own, "https://example.com/second", secret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE webhooks SET secret_sealed = $2 WHERE id = $1`, second.ID, sealed); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WebhookSigningSecret(t.Context(), own, second.ID); err == nil {
		t.Fatal("a secret sealed for another webhook opened")
	}

	// Another account reaches none of it.
	if list, err := s.Webhooks(t.Context(), other); err != nil || len(list) != 0 {
		t.Fatalf("foreign list = %v, %v", list, err)
	}
	for name, call := range map[string]func() error{
		"get": func() error { _, err := s.Webhook(t.Context(), other, hook.ID); return err },
		"update": func() error {
			_, err := s.UpdateWebhook(t.Context(), other, hook.ID, db.UpdateWebhookParams{SetName: true})
			return err
		},
		"rotate": func() error { _, err := s.RotateWebhookSecret(t.Context(), other, hook.ID, "whsec_x"); return err },
		"secret": func() error { _, err := s.WebhookSigningSecret(t.Context(), other, hook.ID); return err },
		"delete": func() error { return s.DeleteWebhook(t.Context(), other, hook.ID) },
	} {
		if err := call(); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("foreign %s = %v, want ErrNotFound", name, err)
		}
	}

	// An update changes only what it names.
	updated, err := s.UpdateWebhook(t.Context(), own, hook.ID, db.UpdateWebhookParams{Events: []string{"sandbox.archived"}})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.URL != hook.URL || updated.Name == nil || !slices.Equal(updated.Events, []string{"sandbox.archived"}) ||
		!updated.UpdatedAt.After(hook.UpdatedAt) {
		t.Fatalf("updated = %+v", updated)
	}
	updated, err = s.UpdateWebhook(t.Context(), own, hook.ID, db.UpdateWebhookParams{SetName: true, URL: new("https://example.com/new")})
	if err != nil || updated.Name != nil || updated.URL != "https://example.com/new" {
		t.Fatalf("clear name: %+v, %v", updated, err)
	}

	next := "whsec_" + strings.Repeat("2", 64)
	if _, err := s.RotateWebhookSecret(t.Context(), own, hook.ID, next); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if got, err := s.WebhookSigningSecret(t.Context(), own, hook.ID); err != nil || got != next {
		t.Fatalf("secret after rotate: %v", err)
	}

	if list, err := s.Webhooks(t.Context(), own); err != nil || len(list) != 2 || list[0].ID != hook.ID {
		t.Fatalf("list = %+v, %v", list, err)
	}
	if err := s.DeleteWebhook(t.Context(), own, hook.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := s.Webhook(t.Context(), own, hook.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("get after delete = %v", err)
	}
}

func TestWebhookURLIsUniquePerOwner(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	first, err := webhookCreate(t, s, own, "https://example.com/a", "whsec_a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := webhookCreate(t, s, own, "https://example.com/a", "whsec_b"); !errors.Is(err, db.ErrWebhookURLTaken) {
		t.Fatalf("duplicate create = %v", err)
	}
	if _, err := webhookCreate(t, s, other, "https://example.com/a", "whsec_c"); err != nil {
		t.Fatalf("another owner, same url: %v", err)
	}
	second, err := webhookCreate(t, s, own, "https://example.com/b", "whsec_d")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateWebhook(t.Context(), own, second.ID, db.UpdateWebhookParams{URL: new(first.URL)}); !errors.Is(err, db.ErrWebhookURLTaken) {
		t.Fatalf("duplicate update = %v", err)
	}
	if _, err := s.UpdateWebhook(t.Context(), own, second.ID, db.UpdateWebhookParams{URL: new(second.URL)}); err != nil {
		t.Fatalf("update to its own url: %v", err)
	}
}

// TestWebhookLimitUnderConcurrentCreates: however creates race, an account
// ends with exactly the maximum.
func TestWebhookLimitUnderConcurrentCreates(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	const attempts = db.MaxWebhooks * 2
	errs := make([]error, attempts)
	var wg sync.WaitGroup
	for i := range attempts {
		wg.Go(func() {
			_, errs[i] = webhookCreate(t, s, own, fmt.Sprintf("https://example.com/%d", i), "whsec_x")
		})
	}
	wg.Wait()
	refused := 0
	for _, err := range errs {
		switch {
		case errors.Is(err, db.ErrWebhookLimit):
			refused++
		case err != nil:
			t.Fatalf("create: %v", err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM webhooks WHERE owner_id = $1`, own); n != db.MaxWebhooks || refused != attempts-db.MaxWebhooks {
		t.Fatalf("webhooks = %d, refused = %d", n, refused)
	}
}

// TestWebhookMigrationDownUp rolls migration 00019 back and applies it again
// over existing events, which must all come up already fanned out.
func TestWebhookMigrationDownUp(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	if _, err := webhookCreate(t, s, own, "https://example.com/h", "whsec_x"); err != nil {
		t.Fatal(err)
	}

	check := func(stage string, want int64) {
		t.Helper()
		if n := count(t, s, `SELECT count(*) FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name IN ('webhooks', 'webhook_deliveries')`); n != 2*want {
			t.Fatalf("%s: webhook tables = %d, want %d", stage, n, 2*want)
		}
		if n := count(t, s, `SELECT count(*) FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = 'sandbox_events' AND column_name = 'webhook_fanout_at'`); n != want {
			t.Fatalf("%s: fan-out columns = %d, want %d", stage, n, want)
		}
		if n := count(t, s, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = current_schema() AND p.proname = 'bbraft_notify_sandbox_events'`); n != want {
			t.Fatalf("%s: notify functions = %d, want %d", stage, n, want)
		}
	}
	check("up", 1)
	if err := snapshotMigrateDownTo(t, s, 18); err != nil {
		t.Fatalf("down: %v", err)
	}
	check("down", 0)
	events := count(t, s, `SELECT count(*) FROM sandbox_events`)
	if events == 0 {
		t.Fatal("no events to backfill")
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	check("up again", 1)
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE webhook_fanout_at IS NOT NULL`); n != events {
		t.Fatalf("backfilled events = %d, want %d", n, events)
	}
	// Events written from now on wait for the fan-out.
	if err := s.AppendEvent(t.Context(), own, sbx.ID, db.EventInput{Type: "agent.note"}); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE webhook_fanout_at IS NULL`); n != 1 {
		t.Fatalf("pending events = %d, want 1", n)
	}
}
