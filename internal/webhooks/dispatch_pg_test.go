package webhooks_test

// The dispatcher against PostgreSQL and a TLS receiver. Every test needs
// BBRAFT_TEST_DATABASE_URL.

import (
	"io"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// dispatchPGQueue registers a webhook for url and queues one delivery per
// ready event, through the fan-out.
func dispatchPGQueue(t *testing.T, s *db.Store, url, secret string, events int) db.Webhook {
	t.Helper()
	sbx := webhooksTestSandbox(t, s)
	hook, err := s.CreateWebhook(t.Context(), db.CreateWebhookParams{
		Owner: sbx.OwnerID, URL: url, Events: []string{webhooks.TypeSandboxReady}, Secret: secret,
	})
	if err != nil {
		t.Fatalf("webhook: %v", err)
	}
	webhooksTestAppend(t, s, sbx, "state.ready", events)
	for {
		res, err := s.FanOutWebhookEvents(t.Context(), 100, webhooks.Translate)
		if err != nil {
			t.Fatalf("fan out: %v", err)
		}
		if res.Events == 0 {
			break
		}
	}
	return hook
}

// dispatchPGWait waits until query counts want.
func dispatchPGWait(t *testing.T, s *db.Store, want int, query string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		n := webhooksTestCount(t, s, query, args...)
		if n == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s = %d, want %d", query, n, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestDispatchTwoDispatchersSendEachAttemptOnce: two dispatchers over one
// queue deliver every delivery exactly once, each as attempt 1.
func TestDispatchTwoDispatchersSendEachAttemptOnce(t *testing.T) {
	s := dbtest.Open(t)
	var (
		mu   sync.Mutex
		seen = map[string][]string{}
	)
	r := newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		id := req.Header.Get("X-Ascii-Delivery")
		seen[id] = append(seen[id], req.Header.Get("X-Ascii-Attempt"))
		mu.Unlock()
		time.Sleep(time.Millisecond)
	})
	const events = 60
	dispatchPGQueue(t, s, r.url, "whsec_pg", events)
	dispatchPGQueue(t, s, r.url+"&second", "whsec_pg2", events)

	for _, name := range []string{"one", "two"} {
		dispatchTestRun(t, webhooks.Dispatcher{
			Store: s, Sender: webhooks.NewSender(r.options()), Log: dispatchTestLog(),
			LeaseOwner: name, Interval: 5 * time.Millisecond,
		})
	}
	dispatchPGWait(t, s, 2*events, `SELECT count(*) FROM webhook_deliveries WHERE status = 'delivered' AND attempt = 1`)

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2*events {
		t.Fatalf("the receiver saw %d deliveries, want %d", len(seen), 2*events)
	}
	for id, attempts := range seen {
		if len(attempts) != 1 || attempts[0] != "1" {
			t.Fatalf("%s was sent as attempts %v", id, attempts)
		}
	}
	var owners int
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT count(*) FROM webhook_deliveries WHERE lease_owner IS NOT NULL OR lease_expires_at IS NOT NULL`).Scan(&owners); err != nil || owners != 0 {
		t.Fatalf("leases left: %d, %v", owners, err)
	}
}

// TestDispatchRetryKeepsTheDeliveryID: 500 twice then 200 is attempts 1, 2
// and 3 of one delivery id, each signed with the secret, the database
// waiting the curve's delay between them (shortened here by moving
// next_attempt_at).
func TestDispatchRetryKeepsTheDeliveryID(t *testing.T) {
	s := dbtest.Open(t)
	const secret = "whsec_pgretry"
	var (
		mu       sync.Mutex
		requests []dispatchTestRequest
	)
	r := newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		body, _ := io.ReadAll(req.Body)
		requests = append(requests, dispatchTestRequest{header: req.Header.Clone(), body: body})
		if len(requests) < 3 {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	dispatchPGQueue(t, s, r.url, secret, 1)
	wake := make(chan struct{}, 1)
	dispatchTestRun(t, webhooks.Dispatcher{
		Store: s, Sender: webhooks.NewSender(r.options()), Log: dispatchTestLog(), Wake: wake, Interval: 5 * time.Millisecond,
	})

	for _, step := range []struct{ attempt, delaySecs int }{{1, 10}, {2, 40}} {
		dispatchPGWait(t, s, 1, `SELECT count(*) FROM webhook_deliveries
			WHERE attempt = $1 AND status = 'pending' AND lease_owner IS NULL AND last_status = 500`, step.attempt)
		var wait float64
		if err := s.Pool().QueryRow(t.Context(),
			`SELECT EXTRACT(EPOCH FROM next_attempt_at - now())::float8 FROM webhook_deliveries`).Scan(&wait); err != nil {
			t.Fatal(err)
		}
		if wait < float64(step.delaySecs)-5 || wait > float64(step.delaySecs) {
			t.Fatalf("after attempt %d the next waits %.1f s, want about %d", step.attempt, wait, step.delaySecs)
		}
		if _, err := s.Pool().Exec(t.Context(), `UPDATE webhook_deliveries SET next_attempt_at = now()`); err != nil {
			t.Fatal(err)
		}
		wake <- struct{}{}
	}
	dispatchPGWait(t, s, 1, `SELECT count(*) FROM webhook_deliveries WHERE attempt = 3 AND status = 'delivered' AND last_status = 200`)

	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 3 {
		t.Fatalf("%d requests, want 3", len(requests))
	}
	id := requests[0].header.Get("X-Ascii-Delivery")
	for i, req := range requests {
		ts, _ := strconv.ParseInt(req.header.Get("X-Ascii-Timestamp"), 10, 64)
		if req.header.Get("X-Bbraft-Delivery") != id || req.header.Get("X-Ascii-Attempt") != strconv.Itoa(i+1) ||
			req.header.Get("X-Ascii-Signature") != webhooks.Sign(secret, id, ts, req.body) {
			t.Fatalf("request %d: %v", i+1, req.header)
		}
	}
}
