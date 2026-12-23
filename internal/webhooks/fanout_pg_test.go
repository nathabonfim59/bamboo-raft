package webhooks_test

// The fan-out against PostgreSQL. Every test needs BBRAFT_TEST_DATABASE_URL.

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// webhooksTestSandbox creates an account with one provisioning sandbox.
func webhooksTestSandbox(t *testing.T, s *db.Store) db.Sandbox {
	t.Helper()
	if err := s.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: "node-a", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 262144}, DiskFreeGiB: 2000, SeenAt: time.Now(),
	}); err != nil {
		t.Fatalf("node: %v", err)
	}
	account, err := s.EnsureAccount(t.Context(), "acct-"+uuid.NewV7().String())
	if err != nil {
		t.Fatalf("account: %v", err)
	}
	res, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: account.ID, NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	})
	if err != nil {
		t.Fatalf("sandbox: %v", err)
	}
	return res.Sandbox
}

func webhooksTestHook(t *testing.T, s *db.Store, owner uuid.UUID, path string, events ...string) db.Webhook {
	t.Helper()
	secret, err := webhooks.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	hook, err := s.CreateWebhook(t.Context(), db.CreateWebhookParams{
		Owner: owner, URL: "https://example.com/" + path, Events: events, Secret: secret,
	})
	if err != nil {
		t.Fatalf("webhook: %v", err)
	}
	return hook
}

func webhooksTestAppend(t *testing.T, s *db.Store, sbx db.Sandbox, eventType string, n int) {
	t.Helper()
	for range n {
		if err := s.AppendEvent(t.Context(), sbx.OwnerID, sbx.ID, db.EventInput{Type: eventType}); err != nil {
			t.Fatalf("append %s: %v", eventType, err)
		}
	}
}

func webhooksTestCount(t *testing.T, s *db.Store, query string, args ...any) int {
	t.Helper()
	var n int
	if err := s.Pool().QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return n
}

const webhooksTestUnmarked = `SELECT count(*) FROM sandbox_events WHERE webhook_fanout_at IS NULL`

// TestFanoutExactlyOnceWithTwoWorkers runs two workers over the same events:
// each event is claimed once and each (webhook, event) pair is queued once.
func TestFanoutExactlyOnceWithTwoWorkers(t *testing.T) {
	s := dbtest.Open(t)
	sbx := webhooksTestSandbox(t, s)
	webhooksTestHook(t, s, sbx.OwnerID, "both", webhooks.TypeSandboxReady, webhooks.TypeSandboxArchived)
	webhooksTestHook(t, s, sbx.OwnerID, "ready", webhooks.TypeSandboxReady)
	webhooksTestAppend(t, s, sbx, "state.ready", 120)
	webhooksTestAppend(t, s, sbx, "state.archived", 60)
	webhooksTestAppend(t, s, sbx, "agent.note", 30)
	events := webhooksTestCount(t, s, webhooksTestUnmarked)

	var (
		mu    sync.Mutex
		total db.FanOutResult
		wg    sync.WaitGroup
	)
	for range 2 {
		wg.Go(func() {
			for {
				res, err := s.FanOutWebhookEvents(t.Context(), 7, webhooks.Translate)
				if err != nil {
					t.Errorf("fan out: %v", err)
					return
				}
				if res.Events == 0 {
					return
				}
				mu.Lock()
				total.Events += res.Events
				total.Deliveries += res.Deliveries
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	const want = 120*2 + 60
	if total.Events != events || total.Deliveries != want {
		t.Fatalf("workers claimed %d events and queued %d, want %d and %d", total.Events, total.Deliveries, events, want)
	}
	if n := webhooksTestCount(t, s, `SELECT count(*) FROM webhook_deliveries`); n != want {
		t.Fatalf("deliveries = %d, want %d", n, want)
	}
	if n := webhooksTestCount(t, s, `SELECT count(DISTINCT (webhook_id, event_id)) FROM webhook_deliveries`); n != want {
		t.Fatalf("distinct deliveries = %d, want %d", n, want)
	}
	if n := webhooksTestCount(t, s, webhooksTestUnmarked); n != 0 {
		t.Fatalf("unmarked events = %d", n)
	}
}

// TestFanoutSkipsEventsAnotherWorkerHolds: while one transaction holds its
// batch, a second one claims the next events without waiting for it.
func TestFanoutSkipsEventsAnotherWorkerHolds(t *testing.T) {
	s := dbtest.Open(t)
	sbx := webhooksTestSandbox(t, s)
	webhooksTestHook(t, s, sbx.OwnerID, "h", webhooks.TypeSandboxReady)
	webhooksTestAppend(t, s, sbx, "state.ready", 4)
	events := webhooksTestCount(t, s, webhooksTestUnmarked)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var first db.FanOutResult
	var firstErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		first, firstErr = s.FanOutWebhookEvents(ctx, 2, func(e db.WebhookSourceEvent) (db.WebhookMessage, bool) {
			once.Do(func() {
				close(held)
				<-release
			})
			return webhooks.Translate(e)
		})
	})
	select {
	case <-held:
	case <-ctx.Done():
		t.Fatal("the first worker claimed nothing")
	}
	second, err := s.FanOutWebhookEvents(ctx, 100, webhooks.Translate)
	close(release)
	wg.Wait()
	if err != nil || firstErr != nil {
		t.Fatalf("fan out: %v, %v", firstErr, err)
	}
	if first.Events != 2 || second.Events != events-2 {
		t.Fatalf("claimed %d and %d of %d events", first.Events, second.Events, events)
	}
}

// TestFanoutSubscriptionsAndPayload: only the owner's webhooks subscribed to
// the type get a delivery, every event is marked, and the body matches the
// document, with the sandbox's name at fan-out time and the state it left.
func TestFanoutSubscriptionsAndPayload(t *testing.T) {
	s := dbtest.Open(t)
	sbx := webhooksTestSandbox(t, s)
	other := webhooksTestSandbox(t, s)
	subscribed := webhooksTestHook(t, s, sbx.OwnerID, "ready", webhooks.TypeSandboxReady)
	webhooksTestHook(t, s, sbx.OwnerID, "error", webhooks.TypeSandboxError)
	webhooksTestHook(t, s, other.OwnerID, "foreign", webhooks.TypeSandboxReady)

	if _, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: sbx.ID, Owner: sbx.OwnerID,
		FromStates: []db.SandboxState{db.StateProvisioning}, ExpectedVersion: sbx.Version, To: db.StateReady,
	}); err != nil {
		t.Fatalf("ready: %v", err)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET name = 'renamed' WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}

	res, err := s.FanOutWebhookEvents(t.Context(), 100, webhooks.Translate)
	if err != nil {
		t.Fatalf("fan out: %v", err)
	}
	// Two creations (not delivered) and one ready move.
	if res.Events != 3 || res.Deliveries != 1 {
		t.Fatalf("result = %+v, want 3 events and 1 delivery", res)
	}
	if n := webhooksTestCount(t, s, webhooksTestUnmarked); n != 0 {
		t.Fatalf("unmarked events = %d", n)
	}
	var (
		id, webhookID, eventType, status string
		owner                            uuid.UUID
		attempt                          int
		payload                          []byte
	)
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT id, webhook_id, owner_id, event_type, status, attempt, payload FROM webhook_deliveries`).
		Scan(&id, &webhookID, &owner, &eventType, &status, &attempt, &payload); err != nil {
		t.Fatal(err)
	}
	if webhookID != subscribed.ID || owner != sbx.OwnerID || eventType != "sandbox.ready" || status != "pending" || attempt != 0 {
		t.Fatalf("delivery = %s %s %s %s %d", webhookID, owner, eventType, status, attempt)
	}
	body := webhooksTestBody(t, webhooksTestSchema(t, "WebhookEvent"), payload)
	data := body["data"].(map[string]any)
	if body["id"] != id || !strings.HasPrefix(id, "evt_") || data["previousState"] != "provisioning" || data["state"] != "ready" {
		t.Fatalf("body = %s", payload)
	}
	if name := data["sandbox"].(map[string]any)["name"]; name != "renamed" {
		t.Fatalf("sandbox name = %v", name)
	}

	// Deleting the webhook takes its deliveries along.
	if err := s.DeleteWebhook(t.Context(), sbx.OwnerID, subscribed.ID); err != nil {
		t.Fatal(err)
	}
	if n := webhooksTestCount(t, s, `SELECT count(*) FROM webhook_deliveries`); n != 0 {
		t.Fatalf("deliveries after delete = %d", n)
	}
}

// TestFanoutRunWakesOnNewEvents: with a poll interval of an hour, only the
// insert trigger's notification can get the second event delivered.
func TestFanoutRunWakesOnNewEvents(t *testing.T) {
	s := dbtest.Open(t)
	sbx := webhooksTestSandbox(t, s)
	webhooksTestHook(t, s, sbx.OwnerID, "h", webhooks.TypeSandboxReady)

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() {
		_ = webhooks.Fanout{Store: s, Log: slog.New(slog.DiscardHandler), Interval: time.Hour}.Run(ctx)
	})
	wait := func(want int) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for webhooksTestCount(t, s, `SELECT count(*) FROM webhook_deliveries`) != want {
			if time.Now().After(deadline) {
				t.Fatalf("deliveries never reached %d", want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	webhooksTestAppend(t, s, sbx, "state.ready", 1)
	wait(1)
	time.Sleep(500 * time.Millisecond) // let LISTEN register
	webhooksTestAppend(t, s, sbx, "state.ready", 1)
	wait(2)
}
