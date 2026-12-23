package db_test

// The webhook dispatcher's claim and finishing writes against PostgreSQL.
// Every test needs BBRAFT_TEST_DATABASE_URL.

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// dispatchHook registers a webhook with the given secret.
func dispatchHook(t *testing.T, s *db.Store, own uuid.UUID, path, secret string) db.Webhook {
	t.Helper()
	hook, err := s.CreateWebhook(t.Context(), db.CreateWebhookParams{
		Owner: own, URL: "https://example.com/" + path, Events: []string{"sandbox.ready"}, Secret: secret,
	})
	if err != nil {
		t.Fatalf("webhook: %v", err)
	}
	return hook
}

// dispatchQueue inserts n pending deliveries of the webhook and returns their
// ids in insertion order.
func dispatchQueue(t *testing.T, s *db.Store, hook db.Webhook, n int) []string {
	t.Helper()
	var out []string
	for range n {
		id := "evt_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
		if _, err := s.Pool().Exec(t.Context(), `
			INSERT INTO webhook_deliveries (id, webhook_id, owner_id, event_id, event_type, payload)
			VALUES ($1, $2, $3, (SELECT COALESCE(max(event_id), 0) + 1 FROM webhook_deliveries), 'sandbox.ready',
				jsonb_build_object('id', $1::text))`,
			id, hook.ID, hook.OwnerID); err != nil {
			t.Fatalf("queue delivery: %v", err)
		}
		out = append(out, id)
	}
	return out
}

// dispatchExec runs one statement for a test setup.
func dispatchExec(t *testing.T, s *db.Store, sql string, args ...any) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// dispatchRow is the stored state of one delivery.
type dispatchRow struct {
	status      string
	attempt     int
	leaseOwner  *string
	leased      bool
	lastStatus  *int
	lastError   *string
	delivered   bool
	retryInSecs float64
}

func dispatchRead(t *testing.T, s *db.Store, id string) dispatchRow {
	t.Helper()
	var r dispatchRow
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT status, attempt, lease_owner, lease_expires_at IS NOT NULL, last_status, last_error,
			delivered_at IS NOT NULL, EXTRACT(EPOCH FROM next_attempt_at - now())::float8
		FROM webhook_deliveries WHERE id = $1`, id).Scan(
		&r.status, &r.attempt, &r.leaseOwner, &r.leased, &r.lastStatus, &r.lastError, &r.delivered, &r.retryInSecs); err != nil {
		t.Fatalf("read delivery %s: %v", id, err)
	}
	return r
}

func dispatchClaim(t *testing.T, s *db.Store, p db.ClaimWebhookDeliveriesParams) []db.WebhookDelivery {
	t.Helper()
	if p.Lease == 0 {
		p.Lease = time.Minute
	}
	got, err := s.ClaimWebhookDeliveries(t.Context(), p)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return got
}

func dispatchIDs(ds []db.WebhookDelivery) []string {
	out := make([]string, 0, len(ds))
	for _, d := range ds {
		out = append(out, d.ID)
	}
	slices.Sort(out)
	return out
}

// TestClaimWebhookDeliveriesFields: a claim takes the attempt, leases the row
// and returns the payload with the webhook's URL and opened secret.
func TestClaimWebhookDeliveriesFields(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	hook := dispatchHook(t, s, own, "h?k=v", "whsec_first")
	ids := dispatchQueue(t, s, hook, 1)

	got := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 10})
	if len(got) != 1 {
		t.Fatalf("claimed %d deliveries, want 1", len(got))
	}
	d := got[0]
	if d.ID != ids[0] || d.WebhookID != hook.ID || d.OwnerID != own || d.EventType != "sandbox.ready" ||
		d.Attempt != 1 || d.LeaseOwner != "a" || d.URL != "https://example.com/h?k=v" ||
		d.Secret != "whsec_first" || d.SecretErr != nil {
		t.Fatalf("claimed %+v", d)
	}
	if !strings.Contains(string(d.Payload), ids[0]) {
		t.Fatalf("payload %s does not hold the delivery id", d.Payload)
	}
	row := dispatchRead(t, s, ids[0])
	if row.status != "pending" || row.attempt != 1 || row.leaseOwner == nil || *row.leaseOwner != "a" || !row.leased {
		t.Fatalf("row after claim = %+v", row)
	}
	// Leased: nobody else takes it.
	if again := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "b", Limit: 10}); len(again) != 0 {
		t.Fatalf("a leased delivery was claimed again: %v", dispatchIDs(again))
	}
}

// TestClaimWebhookDeliveriesDueAndLeases: rows not due, leased, finished or at
// the attempt limit are skipped; an expired lease is taken over with the same
// delivery id and the next attempt.
func TestClaimWebhookDeliveriesDueAndLeases(t *testing.T) {
	s := dbtestOpen(t)
	hook := dispatchHook(t, s, owner(t, s), "h", "whsec_x")
	ids := dispatchQueue(t, s, hook, 6)
	dispatchExec(t, s, `UPDATE webhook_deliveries SET next_attempt_at = now() + interval '1 hour' WHERE id = $1`, ids[0])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET attempt = 2, lease_owner = 'x', lease_expires_at = now() + interval '1 minute' WHERE id = $1`, ids[1])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET status = 'delivered' WHERE id = $1`, ids[2])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET status = 'failed', attempt = 8 WHERE id = $1`, ids[3])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET attempt = 8, lease_owner = 'x', lease_expires_at = now() - interval '1 second' WHERE id = $1`, ids[4])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET attempt = 3, lease_owner = 'crashed', lease_expires_at = now() - interval '1 second' WHERE id = $1`, ids[5])

	got := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 10})
	if len(got) != 1 || got[0].ID != ids[5] || got[0].Attempt != 4 || got[0].LeaseOwner != "a" {
		t.Fatalf("claimed %+v, want only the expired lease at attempt 4", got)
	}
}

// TestClaimWebhookDeliveriesPerWebhookCap: the claim counts the caller's
// in-flight attempts per webhook and never exceeds Limit.
func TestClaimWebhookDeliveriesPerWebhookCap(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	a := dispatchHook(t, s, own, "a", "whsec_a")
	b := dispatchHook(t, s, own, "b", "whsec_b")
	c := dispatchHook(t, s, own, "c", "whsec_c")
	dispatchQueue(t, s, a, 5)
	dispatchQueue(t, s, b, 3)
	dispatchQueue(t, s, c, 3)

	got := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{
		LeaseOwner: "d", Limit: 10, PerWebhook: 2, InFlight: map[string]int{a.ID: 1, c.ID: 2},
	})
	per := map[string]int{}
	for _, d := range got {
		per[d.WebhookID]++
	}
	if per[a.ID] != 1 || per[b.ID] != 2 || per[c.ID] != 0 || len(got) != 3 {
		t.Fatalf("claimed per webhook %v, want a:1 b:2 c:0", per)
	}

	limited := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "e", Limit: 2, PerWebhook: 2})
	if len(limited) != 2 {
		t.Fatalf("claimed %d with limit 2", len(limited))
	}
}

// TestClaimWebhookDeliveriesConcurrentClaimersNeverShare: concurrent claimers
// split the queue, each attempt claimed exactly once.
func TestClaimWebhookDeliveriesConcurrentClaimersNeverShare(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	var queued []string
	for _, path := range []string{"a", "b", "c", "d"} {
		queued = append(queued, dispatchQueue(t, s, dispatchHook(t, s, own, path, "whsec_"+path), 25)...)
	}

	var (
		mu  sync.Mutex
		all []string
		wg  sync.WaitGroup
	)
	for _, name := range []string{"one", "two", "three"} {
		wg.Go(func() {
			for {
				got, err := s.ClaimWebhookDeliveries(t.Context(), db.ClaimWebhookDeliveriesParams{
					LeaseOwner: name, Limit: 3, Lease: time.Minute,
				})
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				if len(got) == 0 {
					return
				}
				mu.Lock()
				for _, d := range got {
					if d.Attempt != 1 {
						t.Errorf("%s claimed attempt %d", d.ID, d.Attempt)
					}
					all = append(all, d.ID)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	slices.Sort(all)
	slices.Sort(queued)
	if !slices.Equal(all, queued) {
		t.Fatalf("claimed %d ids (%d distinct), want each of %d once", len(all), len(slices.Compact(slices.Clone(all))), len(queued))
	}
}

// TestClaimWebhookDeliveriesCurrentSecretAndURL: each claim reads the secret
// and URL as they are then, so the attempt after a rotation signs with the
// new secret.
func TestClaimWebhookDeliveriesCurrentSecretAndURL(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	hook := dispatchHook(t, s, own, "old", "whsec_old")
	ids := dispatchQueue(t, s, hook, 1)

	first := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 1})
	if len(first) != 1 || first[0].Secret != "whsec_old" {
		t.Fatalf("first claim = %+v", first)
	}
	if err := s.FinishWebhookDelivery(t.Context(), db.WebhookDeliveryResult{
		ID: ids[0], LeaseOwner: "a", Attempt: 1, Status: db.WebhookDeliveryPending, Error: "status 500", HTTPStatus: 500,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RotateWebhookSecret(t.Context(), own, hook.ID, "whsec_new"); err != nil {
		t.Fatal(err)
	}
	newURL := "https://example.com/new"
	if _, err := s.UpdateWebhook(t.Context(), own, hook.ID, db.UpdateWebhookParams{URL: &newURL}); err != nil {
		t.Fatal(err)
	}
	second := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 1})
	if len(second) != 1 || second[0].Attempt != 2 || second[0].Secret != "whsec_new" || second[0].URL != newURL {
		t.Fatalf("second claim = %+v", second)
	}
}

// TestClaimWebhookDeliveriesSecretThatDoesNotOpen: a sealed secret that does
// not open is reported per row, without its text, and does not stop the
// claim.
func TestClaimWebhookDeliveriesSecretThatDoesNotOpen(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	bad := dispatchHook(t, s, own, "bad", "whsec_bad")
	good := dispatchHook(t, s, own, "good", "whsec_good")
	dispatchQueue(t, s, bad, 1)
	dispatchQueue(t, s, good, 1)
	dispatchExec(t, s, `UPDATE webhooks SET secret_sealed = '\x00010203'::bytea WHERE id = $1`, bad.ID)

	got := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 10})
	if len(got) != 2 {
		t.Fatalf("claimed %d, want 2", len(got))
	}
	for _, d := range got {
		switch d.WebhookID {
		case bad.ID:
			if d.SecretErr == nil || d.Secret != "" {
				t.Fatalf("bad secret claimed as %+v", d)
			}
		case good.ID:
			if d.SecretErr != nil || d.Secret != "whsec_good" {
				t.Fatalf("good secret claimed as %+v", d)
			}
		}
	}
}

// TestFinishWebhookDeliveryOutcomes: delivered, retried and failed results
// write their columns and clear the lease.
func TestFinishWebhookDeliveryOutcomes(t *testing.T) {
	tests := []struct {
		name   string
		result db.WebhookDeliveryResult
		check  func(t *testing.T, r dispatchRow)
	}{
		{"delivered", db.WebhookDeliveryResult{Status: db.WebhookDeliveryDelivered, HTTPStatus: 204}, func(t *testing.T, r dispatchRow) {
			if r.status != "delivered" || !r.delivered || r.lastStatus == nil || *r.lastStatus != 204 || r.lastError != nil {
				t.Fatalf("row = %+v", r)
			}
		}},
		{"retry", db.WebhookDeliveryResult{Status: db.WebhookDeliveryPending, HTTPStatus: 500, Error: "status 500", RetryAfter: 40 * time.Second}, func(t *testing.T, r dispatchRow) {
			if r.status != "pending" || r.delivered || *r.lastStatus != 500 || *r.lastError != "status 500" ||
				r.retryInSecs < 35 || r.retryInSecs > 40 {
				t.Fatalf("row = %+v", r)
			}
		}},
		{"failed without a response", db.WebhookDeliveryResult{Status: db.WebhookDeliveryFailed, Error: "timeout"}, func(t *testing.T, r dispatchRow) {
			if r.status != "failed" || r.delivered || r.lastStatus != nil || *r.lastError != "timeout" {
				t.Fatalf("row = %+v", r)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := dbtestOpen(t)
			ids := dispatchQueue(t, s, dispatchHook(t, s, owner(t, s), "h", "whsec_x"), 1)
			dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 1})
			res := tt.result
			res.ID, res.LeaseOwner, res.Attempt = ids[0], "a", 1
			if err := s.FinishWebhookDelivery(t.Context(), res); err != nil {
				t.Fatal(err)
			}
			r := dispatchRead(t, s, ids[0])
			if r.leaseOwner != nil || r.leased || r.attempt != 1 {
				t.Fatalf("lease not cleared: %+v", r)
			}
			tt.check(t, r)
			// A second finish of the same attempt changes nothing.
			if err := s.FinishWebhookDelivery(t.Context(), res); !errors.Is(err, db.ErrWebhookDeliveryNotLeased) {
				t.Fatalf("second finish = %v", err)
			}
			if again := dispatchRead(t, s, ids[0]); again.status != r.status || again.attempt != r.attempt {
				t.Fatalf("second finish changed the row: %+v", again)
			}
		})
	}
}

// TestFinishWebhookDeliveryLostLease: after another dispatcher took the
// expired lease over, the first one's late result changes nothing; the new
// holder's result is recorded.
func TestFinishWebhookDeliveryLostLease(t *testing.T) {
	s := dbtestOpen(t)
	ids := dispatchQueue(t, s, dispatchHook(t, s, owner(t, s), "h", "whsec_x"), 1)
	dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 1})
	dispatchExec(t, s, `UPDATE webhook_deliveries SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, ids[0])
	taken := dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "b", Limit: 1})
	if len(taken) != 1 || taken[0].Attempt != 2 {
		t.Fatalf("takeover = %+v", taken)
	}
	before := dispatchRead(t, s, ids[0])

	for _, late := range []db.WebhookDeliveryResult{
		{ID: ids[0], LeaseOwner: "a", Attempt: 1, Status: db.WebhookDeliveryDelivered, HTTPStatus: 200},
		{ID: ids[0], LeaseOwner: "a", Attempt: 2, Status: db.WebhookDeliveryFailed, Error: "timeout"},
		{ID: ids[0], LeaseOwner: "b", Attempt: 1, Status: db.WebhookDeliveryDelivered, HTTPStatus: 200},
	} {
		if err := s.FinishWebhookDelivery(t.Context(), late); !errors.Is(err, db.ErrWebhookDeliveryNotLeased) {
			t.Fatalf("late finish %+v = %v, want ErrWebhookDeliveryNotLeased", late, err)
		}
	}
	if after := dispatchRead(t, s, ids[0]); after.status != before.status || after.attempt != 2 ||
		after.leaseOwner == nil || *after.leaseOwner != "b" || after.delivered {
		t.Fatalf("a late finish changed the row: %+v", after)
	}
	if err := s.FinishWebhookDelivery(t.Context(), db.WebhookDeliveryResult{
		ID: ids[0], LeaseOwner: "b", Attempt: 2, Status: db.WebhookDeliveryDelivered, HTTPStatus: 200,
	}); err != nil {
		t.Fatal(err)
	}
	if r := dispatchRead(t, s, ids[0]); r.status != "delivered" || !r.delivered {
		t.Fatalf("holder's finish = %+v", r)
	}
}

// TestFinishWebhookDeliveryExpiredNotReclaimed: an expired lease nobody took
// over still records its result, so the receiver gets no duplicate.
func TestFinishWebhookDeliveryExpiredNotReclaimed(t *testing.T) {
	s := dbtestOpen(t)
	ids := dispatchQueue(t, s, dispatchHook(t, s, owner(t, s), "h", "whsec_x"), 1)
	dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 1})
	dispatchExec(t, s, `UPDATE webhook_deliveries SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, ids[0])
	if err := s.FinishWebhookDelivery(t.Context(), db.WebhookDeliveryResult{
		ID: ids[0], LeaseOwner: "a", Attempt: 1, Status: db.WebhookDeliveryDelivered, HTTPStatus: 200,
	}); err != nil {
		t.Fatal(err)
	}
	if r := dispatchRead(t, s, ids[0]); r.status != "delivered" {
		t.Fatalf("row = %+v", r)
	}
}

// TestFinishWebhookDeliveryWebhookDeleted: deleting the webhook removes its
// deliveries; a finish after that is dropped.
func TestFinishWebhookDeliveryWebhookDeleted(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	hook := dispatchHook(t, s, own, "h", "whsec_x")
	ids := dispatchQueue(t, s, hook, 1)
	dispatchClaim(t, s, db.ClaimWebhookDeliveriesParams{LeaseOwner: "a", Limit: 1})
	if err := s.DeleteWebhook(t.Context(), own, hook.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishWebhookDelivery(t.Context(), db.WebhookDeliveryResult{
		ID: ids[0], LeaseOwner: "a", Attempt: 1, Status: db.WebhookDeliveryDelivered, HTTPStatus: 200,
	}); !errors.Is(err, db.ErrWebhookDeliveryNotLeased) {
		t.Fatalf("finish = %v", err)
	}
}

// TestFailStrandedWebhookDeliveries: only a last attempt whose lease expired
// is failed.
func TestFailStrandedWebhookDeliveries(t *testing.T) {
	s := dbtestOpen(t)
	ids := dispatchQueue(t, s, dispatchHook(t, s, owner(t, s), "h", "whsec_x"), 3)
	dispatchExec(t, s, `UPDATE webhook_deliveries SET attempt = 8, lease_owner = 'x', lease_expires_at = now() - interval '1 second' WHERE id = $1`, ids[0])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET attempt = 8, lease_owner = 'x', lease_expires_at = now() + interval '1 minute' WHERE id = $1`, ids[1])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET attempt = 7, lease_owner = 'x', lease_expires_at = now() - interval '1 second' WHERE id = $1`, ids[2])

	n, err := s.FailStrandedWebhookDeliveries(t.Context())
	if err != nil || n != 1 {
		t.Fatalf("failed %d, %v; want 1", n, err)
	}
	if r := dispatchRead(t, s, ids[0]); r.status != "failed" || r.leased || *r.lastError != "lease expired" {
		t.Fatalf("stranded row = %+v", r)
	}
	for _, id := range ids[1:] {
		if r := dispatchRead(t, s, id); r.status != "pending" {
			t.Fatalf("%s = %+v, want pending", id, r)
		}
	}
}

// TestPruneWebhookDeliveries: only delivered and failed rows past the age go,
// in batches.
func TestPruneWebhookDeliveries(t *testing.T) {
	s := dbtestOpen(t)
	ids := dispatchQueue(t, s, dispatchHook(t, s, owner(t, s), "h", "whsec_x"), 7)
	old := `UPDATE webhook_deliveries SET created_at = now() - interval '8 days', status = $2 WHERE id = $1`
	dispatchExec(t, s, old, ids[0], "delivered")
	dispatchExec(t, s, old, ids[1], "delivered")
	dispatchExec(t, s, old, ids[2], "failed")
	dispatchExec(t, s, old, ids[3], "pending")
	dispatchExec(t, s, `UPDATE webhook_deliveries SET status = 'delivered' WHERE id = $1`, ids[4])
	dispatchExec(t, s, `UPDATE webhook_deliveries SET status = 'failed' WHERE id = $1`, ids[5])

	var total int64
	for round := 0; ; round++ {
		n, err := s.PruneWebhookDeliveries(t.Context(), 7*24*time.Hour, 2)
		if err != nil {
			t.Fatal(err)
		}
		total += n
		if n < 2 {
			break
		}
		if round > 5 {
			t.Fatal("prune never ran short")
		}
	}
	if total != 3 {
		t.Fatalf("pruned %d, want 3", total)
	}
	var left []string
	rows, err := s.Pool().Query(t.Context(), `SELECT id FROM webhook_deliveries ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		left = append(left, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := slices.Sorted(slices.Values(ids[3:]))
	if !slices.Equal(left, want) {
		t.Fatalf("left %v, want %v", left, want)
	}
}
