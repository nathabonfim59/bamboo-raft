package db_test

// The telemetry destination, its queue and its claims against PostgreSQL.
// Every test needs BBRAFT_TEST_DATABASE_URL and skips without it.

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	telPlantedKey   = "PLANTED-DB-TELEMETRY-KEY-77e"
	telPlantedToken = "PLANTED-DB-TELEMETRY-TOKEN-1c4"
	telPlantedCmd   = "curl -H 'x: PLANTED-COMMAND-TEXT-b13'"
)

var telLimits = db.TelemetryQueueLimits{MaxAttempts: 8, MaxAge: 24 * time.Hour}

func telSet(t *testing.T, s *db.Store, own uuid.UUID, endpoint string, pairs ...string) db.TelemetryTarget {
	t.Helper()
	var headers []db.TelemetryHeader
	for i := 0; i+1 < len(pairs); i += 2 {
		headers = append(headers, db.TelemetryHeader{Name: pairs[i], Value: pairs[i+1]})
	}
	target, err := s.SetTelemetry(t.Context(), own, endpoint, headers)
	if err != nil {
		t.Fatalf("set telemetry: %v", err)
	}
	return target
}

// telRecord sends the events of type "x.sent" as {"event": id}.
func telRecord(e db.WebhookSourceEvent) (db.TelemetryRecord, bool) {
	if e.Type != "x.sent" {
		return db.TelemetryRecord{}, false
	}
	return db.TelemetryRecord{Type: e.Type, JSON: fmt.Appendf(nil, `{"event":%d}`, e.ID)}, true
}

func telFanOut(t *testing.T, s *db.Store, max int) db.FanOutResult {
	t.Helper()
	res, err := s.FanOutTelemetryEvents(t.Context(), 1000, db.TelemetryFanOutLimits{MaxQueued: max}, telRecord)
	if err != nil {
		t.Fatalf("fan out: %v", err)
	}
	return res
}

func telAppend(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, eventType string, n int) {
	t.Helper()
	for range n {
		if err := s.AppendEvent(t.Context(), own, sandboxID, db.EventInput{Type: eventType}); err != nil {
			t.Fatalf("append event: %v", err)
		}
	}
}

// telSandbox is a ready sandbox of the account on a node, and the history that
// came with it already seen by the fan-out.
func telSandbox(t *testing.T, s *db.Store, own uuid.UUID) db.Sandbox {
	t.Helper()
	node(t, s, "node-a", db.Resources{VCPUs: 16, MemoryMiB: 32768, DiskGiB: 500})
	sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	telFanOut(t, s, 1000)
	return sbx
}

func telDue(t *testing.T, s *db.Store, own uuid.UUID) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(),
		`UPDATE telemetry_targets SET metrics_due_at = now() WHERE owner_id = $1`, own); err != nil {
		t.Fatal(err)
	}
}

func telQueued(t *testing.T, s *db.Store, own uuid.UUID) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM telemetry_deliveries WHERE owner_id = $1`, own)
}

// TestTelemetrySealing: the values are sealed under the install key; the stored row holds none
// of them in any column; a claim opens them; a blob moved to another account or an older
// generation, and a store with another master key, do not open and send nothing.
func TestTelemetrySealing(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	target := telSet(t, s, own, "https://otlp.example.com", "x-api-key", telPlantedKey, "authorization", "Bearer "+telPlantedToken)
	if target.Generation != 1 || strings.Join(target.HeaderNames, ",") != "authorization,x-api-key" {
		t.Fatalf("target %+v", target)
	}

	var row []byte
	if err := s.Pool().QueryRow(t.Context(), `SELECT row_to_json(t)::text::bytea FROM telemetry_targets t WHERE owner_id = $1`, own).Scan(&row); err != nil {
		t.Fatal(err)
	}
	for _, planted := range []string{telPlantedKey, telPlantedToken} {
		if bytes.Contains(row, []byte(planted)) {
			t.Fatalf("a value is stored in the clear: %s", planted)
		}
	}
	if got := fmt.Sprintf("%v %+v %#v %s", target, target, db.NewTelemetryAuth([]db.TelemetryHeader{{Name: "a", Value: telPlantedKey}}), db.TelemetryHeader{Name: "a", Value: telPlantedKey}); strings.Contains(got, telPlantedKey) {
		t.Fatalf("formatting shows a value: %s", got)
	}
	if b, _ := json.Marshal(db.TelemetryHeader{Name: "a", Value: telPlantedKey}); strings.Contains(string(b), telPlantedKey) {
		t.Fatal("JSON shows a value")
	}

	telDue(t, s, own)
	claims, err := s.ClaimTelemetry(t.Context(), "sender-1", 10, time.Minute)
	if err != nil || len(claims) != 1 || claims[0].Unreadable || claims[0].Headers.Len() != 2 {
		t.Fatalf("claim: %v %+v", err, claims)
	}
	got := map[string]string{}
	claims[0].Headers.Each(func(n, v string) { got[n] = v })
	if got["x-api-key"] != telPlantedKey || got["authorization"] != "Bearer "+telPlantedToken {
		t.Fatalf("opened headers: %d", len(got))
	}
	if err := s.FinishTelemetryMetrics(t.Context(), claims[0], nil, time.Hour); err != nil {
		t.Fatal(err)
	}

	// The same blob under another account's row.
	telSet(t, s, other, "https://otlp.example.com", "x", "y")
	if _, err := s.Pool().Exec(t.Context(), `UPDATE telemetry_targets
		SET headers_sealed = (SELECT headers_sealed FROM telemetry_targets WHERE owner_id = $1), metrics_due_at = now()
		WHERE owner_id = $2`, own, other); err != nil {
		t.Fatal(err)
	}
	claims, err = s.ClaimTelemetry(t.Context(), "sender-1", 10, time.Minute)
	if err != nil || len(claims) != 1 || claims[0].Owner != other || !claims[0].Unreadable || claims[0].Headers.Len() != 0 {
		t.Fatalf("a blob of another account: %v %+v", err, claims)
	}
	if err := s.FinishTelemetryMetrics(t.Context(), claims[0], nil, time.Hour); err != nil {
		t.Fatal(err)
	}

	// The blob of generation 1 under generation 2.
	var old []byte
	if err := s.Pool().QueryRow(t.Context(), `SELECT headers_sealed FROM telemetry_targets WHERE owner_id = $1`, own).Scan(&old); err != nil {
		t.Fatal(err)
	}
	if target = telSet(t, s, own, "https://otlp.example.com", "x-api-key", "new-value"); target.Generation != 2 {
		t.Fatalf("generation %d", target.Generation)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE telemetry_targets SET headers_sealed = $2, metrics_due_at = now() WHERE owner_id = $1`, own, old); err != nil {
		t.Fatal(err)
	}
	claims, err = s.ClaimTelemetry(t.Context(), "sender-1", 10, time.Minute)
	if err != nil || len(claims) != 1 || claims[0].Owner != own || !claims[0].Unreadable {
		t.Fatalf("an old generation: %v %+v", err, claims)
	}
	if err := s.FinishTelemetryMetrics(t.Context(), claims[0], nil, time.Hour); err != nil {
		t.Fatal(err)
	}

	// Another master key: the store has no install key, and nothing opens.
	telSet(t, s, own, "https://otlp.example.com", "x-api-key", telPlantedKey)
	telDue(t, s, own)
	foreign, err := db.NewSecrets([]byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := openSameSchema(t, s, foreign)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if err := wrong.Migrate(t.Context()); !errors.Is(err, db.ErrMasterKeyMismatch) {
		t.Fatalf("migrate with another master key: %v", err)
	}
	claims, err = wrong.ClaimTelemetry(t.Context(), "sender-2", 10, time.Minute)
	if err != nil || len(claims) == 0 {
		t.Fatalf("claim with another master key: %v %d", err, len(claims))
	}
	for _, c := range claims {
		if !c.Unreadable || c.Headers.Len() != 0 {
			t.Fatalf("a claim opened with the wrong key: %+v", c)
		}
	}
}

// TestTelemetryPutAndDelete: PUT replaces and counts generations; another endpoint clears the
// queue and the same one keeps it, and both start the pacing over; DELETE removes the destination
// and its queue and a second one is not found.
func TestTelemetryPutAndDelete(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	if _, err := s.Telemetry(t.Context(), own); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("none: %v", err)
	}
	if err := s.DeleteTelemetry(t.Context(), own); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delete none: %v", err)
	}
	sbx := telSandbox(t, s, own)
	telSet(t, s, own, "https://otlp.example.com", "a", "1")
	telAppend(t, s, own, sbx.ID, "x.sent", 3)
	if res := telFanOut(t, s, 100); res.Deliveries != 3 || telQueued(t, s, own) != 3 {
		t.Fatalf("fan out %+v, queued %d", res, telQueued(t, s, own))
	}
	target := telSet(t, s, own, "https://otlp.example.com", "b", "2")
	if target.Generation != 2 || strings.Join(target.HeaderNames, ",") != "b" || telQueued(t, s, own) != 3 {
		t.Fatalf("same endpoint: %+v, queued %d", target, telQueued(t, s, own))
	}
	target = telSet(t, s, own, "https://other.example.com:4318")
	if target.Generation != 3 || len(target.HeaderNames) != 0 || telQueued(t, s, own) != 0 {
		t.Fatalf("other endpoint: %+v, queued %d", target, telQueued(t, s, own))
	}
	if n := count(t, s, `SELECT count(*) FROM telemetry_targets WHERE owner_id = $1 AND headers_sealed IS NOT NULL AND length(headers_sealed) > 0`, own); n != 0 {
		t.Fatal("an empty header set was sealed")
	}
	telAppend(t, s, own, sbx.ID, "x.sent", 2)
	telFanOut(t, s, 100)
	if err := s.DeleteTelemetry(t.Context(), own); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT (SELECT count(*) FROM telemetry_targets) + (SELECT count(*) FROM telemetry_deliveries)`); n != 0 {
		t.Fatalf("%d rows after delete", n)
	}
	if err := s.DeleteTelemetry(t.Context(), own); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("second delete: %v", err)
	}
}

// TestTelemetryFanOut: only the owners that have a destination get a row, and only for the types the
// record function sends; every event is marked, so that a destination set later gets no history; an
// event of a deleted sandbox is marked and not queued; a second round finds nothing.
func TestTelemetryFanOut(t *testing.T) {
	s := dbtestOpen(t)
	with, without := owner(t, s), owner(t, s)
	a := telSandbox(t, s, with)
	b := phase1CreateReady(t, s, without, db.CreateSandboxParams{})
	telFanOut(t, s, 100)
	telSet(t, s, with, "https://otlp.example.com")

	telAppend(t, s, with, a.ID, "x.sent", 2)
	telAppend(t, s, with, a.ID, "x.ignored", 2)
	telAppend(t, s, without, b.ID, "x.sent", 4)
	res := telFanOut(t, s, 100)
	if res.Events != 8 || res.Deliveries != 2 || telQueued(t, s, with) != 2 || telQueued(t, s, without) != 0 {
		t.Fatalf("fan out %+v, queued %d / %d", res, telQueued(t, s, with), telQueued(t, s, without))
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE telemetry_fanout_at IS NULL`); n != 0 {
		t.Fatalf("%d events not marked", n)
	}
	if res := telFanOut(t, s, 100); res.Events != 0 || res.Deliveries != 0 {
		t.Fatalf("second round %+v", res)
	}
	// A destination set now does not get what happened before it.
	telSet(t, s, without, "https://otlp.example.com")
	if res := telFanOut(t, s, 100); res.Deliveries != 0 || telQueued(t, s, without) != 0 {
		t.Fatalf("history replayed: %+v", res)
	}
	// An event of a deleted sandbox is not queued.
	telAppend(t, s, with, a.ID, "x.sent", 1)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, a.ID); err != nil {
		t.Fatal(err)
	}
	before := telQueued(t, s, with)
	if res := telFanOut(t, s, 100); res.Events != 1 || res.Deliveries != 0 || telQueued(t, s, with) != before {
		t.Fatalf("deleted sandbox: %+v", res)
	}
}

// TestTelemetryFanOutOnce: events seen by two fan-outs that run at the same time are
// queued once each.
func TestTelemetryFanOutOnce(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	sbx := telSandbox(t, s, own)
	telSet(t, s, own, "https://otlp.example.com")
	telAppend(t, s, own, sbx.ID, "x.sent", 60)
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			for range 5 {
				if _, err := s.FanOutTelemetryEvents(t.Context(), 7, db.TelemetryFanOutLimits{MaxQueued: 1000}, telRecord); err != nil {
					t.Errorf("fan out: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
	telFanOut(t, s, 100)
	if n := telQueued(t, s, own); n != 60 {
		t.Fatalf("%d queued, want 60", n)
	}
	if n := count(t, s, `SELECT count(DISTINCT event_id) FROM telemetry_deliveries WHERE owner_id = $1`, own); n != 60 {
		t.Fatalf("%d distinct events", n)
	}
}

// TestTelemetryQueueCap: at the cap the newest event is dropped (nothing is inserted) and
// counted, the older ones stay, and the cap is per account.
func TestTelemetryQueueCap(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	a := telSandbox(t, s, own)
	b := phase1CreateReady(t, s, other, db.CreateSandboxParams{})
	telFanOut(t, s, 100)
	telSet(t, s, own, "https://otlp.example.com")
	telSet(t, s, other, "https://otlp.example.com")
	telAppend(t, s, own, a.ID, "x.sent", 7)
	telAppend(t, s, other, b.ID, "x.sent", 2)
	if res, err := s.FanOutTelemetryEvents(t.Context(), 100, db.TelemetryFanOutLimits{MaxQueued: 5}, telRecord); err != nil || res.Events != 9 {
		t.Fatalf("fan out %+v %v", res, err)
	}
	if telQueued(t, s, own) != 5 || telQueued(t, s, other) != 2 {
		t.Fatalf("queued %d / %d, want 5 / 2", telQueued(t, s, own), telQueued(t, s, other))
	}
	if n := count(t, s, `SELECT events_dropped FROM telemetry_targets WHERE owner_id = $1`, own); n != 2 {
		t.Fatalf("%d dropped, want 2", n)
	}
	// What stayed are the oldest.
	if n := count(t, s, `SELECT count(*) FROM telemetry_deliveries d WHERE owner_id = $1
		AND event_id > (SELECT min(event_id) + 4 FROM telemetry_deliveries WHERE owner_id = $1)`, own); n != 0 {
		t.Fatal("a newer event was kept over an older one")
	}
}

// TestTelemetryFanOutAndDelete: the account's destination is deleted while a batch with two accounts is in
// flight (its transaction has read the destinations, and the delete waits for it): the other
// account's events are queued, the batch does not fail, and nothing of the deleted one is left.
func TestTelemetryFanOutAndDelete(t *testing.T) {
	s := dbtestOpen(t)
	gone, kept := owner(t, s), owner(t, s)
	a := telSandbox(t, s, gone)
	b := phase1CreateReady(t, s, kept, db.CreateSandboxParams{})
	telFanOut(t, s, 100)
	telSet(t, s, gone, "https://otlp.example.com")
	telSet(t, s, kept, "https://otlp.example.com")
	telAppend(t, s, gone, a.ID, "x.sent", 5)
	telAppend(t, s, kept, b.ID, "x.sent", 5)

	var deleted atomic.Bool
	record := func(e db.WebhookSourceEvent) (db.TelemetryRecord, bool) {
		// The first record of the batch: the delete starts now, in the middle of the transaction.
		if deleted.CompareAndSwap(false, true) {
			go func() {
				if err := s.DeleteTelemetry(t.Context(), gone); err != nil && !errors.Is(err, db.ErrNotFound) {
					t.Errorf("delete: %v", err)
				}
			}()
			time.Sleep(200 * time.Millisecond)
		}
		return telRecord(e)
	}
	res, err := s.FanOutTelemetryEvents(t.Context(), 100, db.TelemetryFanOutLimits{MaxQueued: 100}, record)
	if err != nil {
		t.Fatalf("the batch failed: %v", err)
	}
	if res.Events != 10 || telQueued(t, s, kept) != 5 {
		t.Fatalf("batch %+v, kept account has %d queued", res, telQueued(t, s, kept))
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && count(t, s, `SELECT count(*) FROM telemetry_targets WHERE owner_id = $1`, gone) != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if n := count(t, s, `SELECT (SELECT count(*) FROM telemetry_targets WHERE owner_id = $1) + (SELECT count(*) FROM telemetry_deliveries WHERE owner_id = $1)`, gone); n != 0 {
		t.Fatalf("%d rows of the deleted destination", n)
	}
}

// TestTelemetryClaims: the lease is held by one sender; a lease that ran out is taken over; the
// claim carries what is due; nothing is claimed when nothing is due; the results of a sender that
// lost its lease (or whose destination was replaced) write nothing.
func TestTelemetryClaims(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	sbx := telSandbox(t, s, own)
	telSet(t, s, own, "https://otlp.example.com", "x", "y")
	if c, err := s.ClaimTelemetry(t.Context(), "a", 10, time.Minute); err != nil || len(c) != 0 {
		t.Fatalf("a new destination is not due: %v %+v", err, c)
	}
	telDue(t, s, own)
	first, err := s.ClaimTelemetry(t.Context(), "a", 10, time.Minute)
	if err != nil || len(first) != 1 || !first[0].MetricsDue || first[0].EventsDue {
		t.Fatalf("first claim: %v %+v", err, first)
	}
	if c, err := s.ClaimTelemetry(t.Context(), "b", 10, time.Minute); err != nil || len(c) != 0 {
		t.Fatalf("second sender while the lease is held: %v %+v", err, c)
	}

	// An expired lease is taken over; the old holder's writes are refused.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE telemetry_targets SET lease_expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	second, err := s.ClaimTelemetry(t.Context(), "b", 10, time.Minute)
	if err != nil || len(second) != 1 {
		t.Fatalf("takeover: %v %+v", err, second)
	}
	if err := s.FinishTelemetryMetrics(t.Context(), first[0], nil, time.Minute); !errors.Is(err, db.ErrTelemetryLeaseLost) {
		t.Fatalf("a lost lease wrote: %v", err)
	}
	if _, err := s.LoadTelemetryEvents(t.Context(), first[0], 10, telLimits); !errors.Is(err, db.ErrTelemetryLeaseLost) {
		t.Fatalf("a lost lease read: %v", err)
	}
	if err := s.ReleaseTelemetry(t.Context(), first[0]); err != nil { // not the holder: leaves the lease alone
		t.Fatal(err)
	}
	if c, _ := s.ClaimTelemetry(t.Context(), "c", 10, time.Minute); len(c) != 0 {
		t.Fatal("a release by a sender that is not the holder freed the lease")
	}
	if err := s.FinishTelemetryMetrics(t.Context(), second[0], nil, 90*time.Second); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM telemetry_targets WHERE last_export_at IS NOT NULL AND metrics_failures = 0
		AND metrics_due_at > now() + interval '80 seconds' AND metrics_due_at < now() + interval '100 seconds'`); n != 1 {
		t.Fatal("the export was not recorded with the next time")
	}

	// A replaced destination: the old generation's claim writes nothing.
	telSet(t, s, own, "https://otlp.example.com", "x", "z")
	if err := s.FinishTelemetryMetrics(t.Context(), second[0], nil, time.Minute); !errors.Is(err, db.ErrTelemetryLeaseLost) {
		t.Fatalf("a claim of an old generation wrote: %v", err)
	}
	if err := s.ReleaseTelemetry(t.Context(), second[0]); err != nil {
		t.Fatal(err)
	}

	// Events: due only with rows, in order, with the claim carrying EventsDue.
	telAppend(t, s, own, sbx.ID, "x.sent", 3)
	telFanOut(t, s, 100)
	claims, err := s.ClaimTelemetry(t.Context(), "d", 10, time.Minute)
	if err != nil || len(claims) != 1 || !claims[0].EventsDue || claims[0].MetricsDue {
		t.Fatalf("events claim: %v %+v", err, claims)
	}
	events, err := s.LoadTelemetryEvents(t.Context(), claims[0], 2, telLimits)
	if err != nil || len(events) != 2 || events[0].ID >= events[1].ID || events[0].Attempt != 0 {
		t.Fatalf("load: %v %+v", err, events)
	}
	// A crash after the post: the lease runs out, the next sender loads the same events.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE telemetry_targets SET lease_expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	again, err := s.ClaimTelemetry(t.Context(), "e", 10, time.Minute)
	if err != nil || len(again) != 1 {
		t.Fatal("no takeover after a crash")
	}
	resent, err := s.LoadTelemetryEvents(t.Context(), again[0], 2, telLimits)
	if err != nil || len(resent) != 2 || resent[0].ID != events[0].ID {
		t.Fatalf("resend: %v %+v", err, resent)
	}
}

// TestTelemetryFinishEvents: taken events go and the pacing starts over; rejected ones are said, in
// the fixed text, as a number; dropped ones are counted; failed ones stay with one try more and the
// wait; those at the last try go, counted; a batch older than a day goes before it is sent.
func TestTelemetryFinishEvents(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	sbx := telSandbox(t, s, own)
	telSet(t, s, own, "https://otlp.example.com")
	telAppend(t, s, own, sbx.ID, "x.sent", 6)
	telFanOut(t, s, 100)
	claim := func() db.TelemetryClaim {
		t.Helper()
		if _, err := s.Pool().Exec(t.Context(), `UPDATE telemetry_targets SET lease_owner = NULL, lease_expires_at = NULL, events_next_at = now()`); err != nil {
			t.Fatal(err)
		}
		c, err := s.ClaimTelemetry(t.Context(), "s", 10, time.Minute)
		if err != nil || len(c) != 1 {
			t.Fatalf("claim: %v %d", err, len(c))
		}
		return c[0]
	}
	ids := func(events []db.TelemetryEvent) []int64 {
		var out []int64
		for _, e := range events {
			out = append(out, e.ID)
		}
		return out
	}
	status503 := 503

	c := claim()
	events, _ := s.LoadTelemetryEvents(t.Context(), c, 2, telLimits)
	if err := s.FinishTelemetryEvents(t.Context(), c, db.TelemetryEventsResult{
		IDs: ids(events), Failure: &db.TelemetryFailure{Message: "the receiver is not able to take requests now", Status: &status503}, Delay: 30 * time.Second}, telLimits); err != nil {
		t.Fatal(err)
	}
	target, _ := s.Telemetry(t.Context(), own)
	if target.LastError == nil || target.LastError.Kind != db.TelemetryEvents || *target.LastError.Status != 503 ||
		target.LastError.Message != "the receiver is not able to take requests now" {
		t.Fatalf("last error %+v", target.LastError)
	}
	if n := count(t, s, `SELECT count(*) FROM telemetry_deliveries WHERE attempt = 1`); n != 2 || telQueued(t, s, own) != 6 {
		t.Fatalf("%d with a try, %d queued", n, telQueued(t, s, own))
	}
	if n := count(t, s, `SELECT count(*) FROM telemetry_targets WHERE events_failures = 1
		AND events_next_at > now() + interval '25 seconds' AND events_next_at < now() + interval '35 seconds'`); n != 1 {
		t.Fatal("the wait was not set")
	}

	c = claim()
	events, _ = s.LoadTelemetryEvents(t.Context(), c, 2, telLimits)
	if err := s.FinishTelemetryEvents(t.Context(), c, db.TelemetryEventsResult{IDs: ids(events), Rejected: 2}, telLimits); err != nil {
		t.Fatal(err)
	}
	target, _ = s.Telemetry(t.Context(), own)
	if target.LastError == nil || target.LastError.Message != "the receiver rejected 2 records" || target.LastError.Status != nil || telQueued(t, s, own) != 4 {
		t.Fatalf("rejected: %+v, %d queued", target.LastError, telQueued(t, s, own))
	}
	if n := count(t, s, `SELECT count(*) FROM telemetry_targets WHERE events_failures = 0 AND events_dropped = 0`); n != 1 {
		t.Fatal("a taken batch did not restart the pacing")
	}

	c = claim()
	events, _ = s.LoadTelemetryEvents(t.Context(), c, 2, telLimits)
	status401 := 401
	if err := s.FinishTelemetryEvents(t.Context(), c, db.TelemetryEventsResult{
		IDs: ids(events), Failure: &db.TelemetryFailure{Message: "the receiver refused the credentials", Status: &status401}, Drop: true}, telLimits); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT events_dropped FROM telemetry_targets WHERE owner_id = $1`, own); n != 2 || telQueued(t, s, own) != 2 {
		t.Fatalf("dropped %d, queued %d", n, telQueued(t, s, own))
	}

	// The last try: the 8th failed batch removes them and counts them.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE telemetry_deliveries SET attempt = 7`); err != nil {
		t.Fatal(err)
	}
	c = claim()
	events, _ = s.LoadTelemetryEvents(t.Context(), c, 10, telLimits)
	if len(events) != 2 {
		t.Fatalf("%d events", len(events))
	}
	if err := s.FinishTelemetryEvents(t.Context(), c, db.TelemetryEventsResult{
		IDs: ids(events), Failure: &db.TelemetryFailure{Message: "x"}, Delay: time.Minute}, telLimits); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT events_dropped FROM telemetry_targets WHERE owner_id = $1`, own); n != 4 || telQueued(t, s, own) != 0 {
		t.Fatalf("after the last try: dropped %d, queued %d", n, telQueued(t, s, own))
	}

	// A day old: removed at load, counted, not sent.
	telAppend(t, s, own, sbx.ID, "x.sent", 2)
	telFanOut(t, s, 100)
	if _, err := s.Pool().Exec(t.Context(), `UPDATE telemetry_deliveries SET created_at = now() - interval '25 hours'`); err != nil {
		t.Fatal(err)
	}
	c = claim()
	if events, err := s.LoadTelemetryEvents(t.Context(), c, 10, telLimits); err != nil || len(events) != 0 {
		t.Fatalf("old events were loaded: %v %d", err, len(events))
	}
	if n := count(t, s, `SELECT events_dropped FROM telemetry_targets WHERE owner_id = $1`, own); n != 6 {
		t.Fatalf("dropped %d, want 6", n)
	}
}

// TestTelemetryRecordTest: the result of a PUT's test export is recorded for the generation
// it wrote and for no other.
func TestTelemetryRecordTest(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	first := telSet(t, s, own, "https://otlp.example.com")
	status := 401
	if err := s.RecordTelemetryTest(t.Context(), own, first.Generation, &db.TelemetryFailure{Message: "the receiver refused the credentials", Status: &status}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Telemetry(t.Context(), own); got.LastError == nil || got.LastError.Message != "the receiver refused the credentials" || got.LastExportAt != nil {
		t.Fatalf("%+v", got)
	}
	second := telSet(t, s, own, "https://otlp.example.com")
	if got, _ := s.Telemetry(t.Context(), own); got.LastError != nil {
		t.Fatalf("a replaced destination keeps the last error: %+v", got.LastError)
	}
	// A late result of the first PUT's test does not write over the second.
	if err := s.RecordTelemetryTest(t.Context(), own, first.Generation, nil); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Telemetry(t.Context(), own); got.LastExportAt != nil {
		t.Fatal("the late result was recorded")
	}
	if err := s.RecordTelemetryTest(t.Context(), own, second.Generation, nil); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Telemetry(t.Context(), own); got.LastExportAt == nil {
		t.Fatal("the result was not recorded")
	}
}

// TestTelemetryDeleteDeliveriesOfSandbox: the queue rows of one sandbox go, the others stay, a second
// call finds none; it works inside no transaction of its own for the deletion hand-over.
func TestTelemetryDeleteDeliveriesOfSandbox(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	a := telSandbox(t, s, own)
	b := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	telFanOut(t, s, 100)
	telSet(t, s, own, "https://otlp.example.com")
	telAppend(t, s, own, a.ID, "x.sent", 3)
	telAppend(t, s, own, b.ID, "x.sent", 2)
	telFanOut(t, s, 100)
	if n, err := s.DeleteTelemetryDeliveries(t.Context(), own, a.ID); err != nil || n != 3 || telQueued(t, s, own) != 2 {
		t.Fatalf("deleted %d %v, left %d", n, err, telQueued(t, s, own))
	}
	if n, err := s.DeleteTelemetryDeliveries(t.Context(), own, a.ID); err != nil || n != 0 {
		t.Fatalf("second call: %d %v", n, err)
	}
	if n, err := s.DeleteTelemetryDeliveries(t.Context(), uuid.NewV7(), b.ID); err != nil || n != 0 || telQueued(t, s, own) != 2 {
		t.Fatalf("another account's call: %d %v", n, err)
	}
}

// TestTelemetryMetricsQuery: only running sandboxes of the account with monitoring on, not deleted and
// with a sample within the age are read; a sandbox's process list is never read, whatever it holds.
func TestTelemetryMetricsQuery(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 32, MemoryMiB: 65536, DiskGiB: 1000})
	mk := func(o uuid.UUID) db.Sandbox { return phase1CreateReady(t, s, o, db.CreateSandboxParams{}) }
	live, off, stopped, old, gone, foreign := mk(own), mk(own), mk(own), mk(own), mk(own), mk(other)
	sample := func(id string, o uuid.UUID, at time.Time) {
		t.Helper()
		processes, _ := json.Marshal([]map[string]any{{"pid": 1, "cpu": 1.5, "mem": 10, "cmd": telPlantedCmd}})
		if _, err := s.Pool().Exec(t.Context(), `
			INSERT INTO process_samples (sandbox_id, owner_id, node_id, sampled_at, processes_total, processes, vcpus,
				cpu_percent, memory_used_bytes, memory_total_bytes, disk_used_bytes, disk_total_bytes, io_pressure_percent)
			VALUES ($1, $2, 'node-a', $3, 9, $4::jsonb, 2, 12.5, 100, 200, 300, 400, 1.5)`, id, o, at, string(processes)); err != nil {
			t.Fatalf("sample: %v", err)
		}
	}
	now := time.Now()
	for _, sbx := range []db.Sandbox{live, off, stopped, old, gone} {
		sample(sbx.ID, own, now.Add(-time.Minute))
	}
	sample(foreign.ID, other, now.Add(-time.Minute))
	// The sample of "old" is the one that is too old; the monitoring flag and the state are set after
	// the sample is stored (turning monitoring off removes the detached rows, not the sample).
	for _, q := range []struct{ sql, id string }{
		{`UPDATE process_samples SET sampled_at = now() - interval '11 minutes' WHERE sandbox_id = $1`, old.ID},
		{`UPDATE sandboxes SET monitoring = false WHERE id = $1`, off.ID},
		{`UPDATE sandboxes SET state = 'archived' WHERE id = $1`, stopped.ID},
		{`UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, gone.ID},
	} {
		if _, err := s.Pool().Exec(t.Context(), q.sql, q.id); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := s.TelemetryMetrics(t.Context(), own, now.Add(-10*time.Minute), 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Sandboxes) != 1 || snap.Sandboxes[0].ID != live.ID || snap.Truncated {
		t.Fatalf("gauges of %+v", snap.Sandboxes)
	}
	g := snap.Sandboxes[0]
	if g.VCPUs != 2 || g.Processes != 9 || g.CPUPercent != 12.5 || g.MemoryUsed != 100 || g.MemoryTotal != 200 || g.DiskUsed != 300 || g.DiskTotal != 400 || g.IOPressure != 1.5 {
		t.Fatalf("gauge %+v", g)
	}
	if b, _ := json.Marshal(snap); bytes.Contains(b, []byte("PLANTED-COMMAND-TEXT")) {
		t.Fatal("a command line is in the snapshot")
	}
	if snap.States["ready"] != 3 || snap.States["archived"] != 1 || len(snap.States) != 2 {
		t.Fatalf("states %v (a deleted sandbox is not counted)", snap.States)
	}
	// The limit.
	if snap, err = s.TelemetryMetrics(t.Context(), own, time.Now().Add(-time.Hour), 1); err != nil || len(snap.Sandboxes) != 1 || !snap.Truncated {
		t.Fatalf("limit: %v %+v", err, snap)
	}
}

// TestTelemetryClaimRace: twenty senders claim and write in a loop against a few destinations: at
// no time do two hold one, and every write that was accepted came from the holder.
func TestTelemetryClaimRace(t *testing.T) {
	s := dbtestOpen(t)
	var owners []uuid.UUID
	for range 3 {
		o := owner(t, s)
		telSet(t, s, o, "https://otlp.example.com")
		telDue(t, s, o)
		owners = append(owners, o)
	}
	var holders sync.Map
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			lease := fmt.Sprintf("sender-%d", i)
			for range 15 {
				claims, err := s.ClaimTelemetry(t.Context(), lease, 2, time.Minute)
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				for _, c := range claims {
					if prev, loaded := holders.LoadOrStore(c.Owner, lease); loaded {
						t.Errorf("%s claimed a destination that %s holds", lease, prev)
					}
					if err := s.FinishTelemetryMetrics(t.Context(), c, nil, 0); err != nil {
						t.Errorf("finish: %v", err)
					}
					holders.Delete(c.Owner)
					if err := s.ReleaseTelemetry(t.Context(), c); err != nil {
						t.Errorf("release: %v", err)
					}
				}
			}
		})
	}
	wg.Wait()
	for _, o := range owners {
		if n := count(t, s, `SELECT count(*) FROM telemetry_targets WHERE owner_id = $1 AND last_export_at IS NOT NULL`, o); n != 1 {
			t.Errorf("account %s was never served", o)
		}
	}
}

// TestTelemetryMigrationDownUp: Down is refused while a destination exists and then changes nothing;
// without one it drops the tables and the column; Up again marks the events that exist and leaves
// a later one for the fan-out. After a Down only plain SQL runs until the Up.
func TestTelemetryMigrationDownUp(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	sbx := telSandbox(t, s, own)
	telSet(t, s, own, "https://otlp.example.com", "a", "b")
	telAppend(t, s, own, sbx.ID, "x.sent", 1)
	telFanOut(t, s, 100)

	if err := snapshotMigrateDownTo(t, s, 28); err == nil {
		t.Fatal("the down went on over a destination")
	}
	// Refused: nothing changed, and only plain SQL from here until the Up.
	if n := count(t, s, `SELECT count(*) FROM telemetry_targets`); n != 1 {
		t.Fatalf("a refused down left %d destinations", n)
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'sandbox_events' AND column_name = 'telemetry_fanout_at'`); n != 1 {
		t.Fatal("a refused down dropped the column")
	}
	if _, err := s.Pool().Exec(t.Context(), `DELETE FROM telemetry_deliveries; DELETE FROM telemetry_targets`); err != nil {
		t.Fatal(err)
	}
	if err := snapshotMigrateDownTo(t, s, 28); err != nil {
		t.Fatalf("down: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_name IN ('telemetry_targets', 'telemetry_deliveries')`); n != 0 {
		t.Fatalf("%d telemetry tables after the down", n)
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'sandbox_events' AND column_name = 'telemetry_fanout_at'`); n != 0 {
		t.Fatal("the column is still there")
	}
	events := count(t, s, `SELECT count(*) FROM sandbox_events`)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE telemetry_fanout_at IS NOT NULL`); n != events {
		t.Fatalf("%d of %d old events marked", n, events)
	}
	telAppend(t, s, own, sbx.ID, "x.sent", 1)
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE telemetry_fanout_at IS NULL`); n != 1 {
		t.Fatalf("%d unmarked events after the up, want the one appended", n)
	}
}

// TestTelemetryMigrationUpgradePopulated: a database that holds what version 23 holds is upgraded:
// every old event is marked (the history is never sent), the tables are empty and an event
// written afterwards waits for the fan-out.
func TestTelemetryMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	events := count(t, s, `SELECT count(*) FROM sandbox_events`)
	if events == 0 {
		t.Fatal("the fixture has no events")
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if after := populatedCounts(t, s); len(after) != len(before) {
		t.Fatalf("tables changed: %v vs %v", before, after)
	}
	for table, was := range populatedCounts(t, s) {
		if before[table] != was {
			t.Fatalf("%s: %d rows before, %d after", table, before[table], was)
		}
	}
	for _, table := range []string{"telemetry_targets", "telemetry_deliveries"} {
		if n := count(t, s, "SELECT count(*) FROM "+table); n != 0 {
			t.Fatalf("%s holds %d rows after the upgrade", table, n)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE telemetry_fanout_at IS NOT NULL`); n != events {
		t.Fatalf("%d of %d events marked", n, events)
	}
	if err := s.AppendEvent(t.Context(), fx.ownerA, fx.sandboxes["running"], db.EventInput{Type: "agent.note"}); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE telemetry_fanout_at IS NULL`); n != 1 {
		t.Fatalf("%d events wait for the fan-out, want 1", n)
	}
}

// TestTelemetryFirstPutsRace: two first PUTs of one account at the same time (both see no row) both
// succeed: one row, generations 1 and 2, and the sealed blob opens with the generation that is stored.
// It is repeated over many accounts, with the two calls released together.
func TestTelemetryFirstPutsRace(t *testing.T) {
	s := dbtestOpen(t)
	for round := range 15 {
		own := owner(t, s)
		gate := make(chan struct{})
		results := make([]db.TelemetryTarget, 2)
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i := range 2 {
			wg.Go(func() {
				<-gate
				results[i], errs[i] = s.SetTelemetry(t.Context(), own, "https://otlp.example.com",
					[]db.TelemetryHeader{{Name: "x-writer", Value: fmt.Sprintf("writer-%d", i)}})
			})
		}
		close(gate)
		wg.Wait()
		if errs[0] != nil || errs[1] != nil {
			t.Fatalf("round %d: both first PUTs must succeed: %v / %v", round, errs[0], errs[1])
		}
		if g0, g1 := results[0].Generation, results[1].Generation; g0+g1 != 3 || g0 == g1 {
			t.Fatalf("round %d: generations %d and %d, want 1 and 2", round, g0, g1)
		}
		if n := count(t, s, `SELECT count(*) FROM telemetry_targets WHERE owner_id = $1`, own); n != 1 {
			t.Fatalf("round %d: %d rows", round, n)
		}
		last := 0
		if results[1].Generation == 2 {
			last = 1
		}
		telDue(t, s, own)
		claims, err := s.ClaimTelemetry(t.Context(), "race", 100, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var mine *db.TelemetryClaim
		for i := range claims {
			if claims[i].Owner == own {
				mine = &claims[i]
			}
		}
		if mine == nil || mine.Unreadable || mine.Generation != 2 {
			t.Fatalf("round %d: claim %+v", round, mine)
		}
		var got string
		mine.Headers.Each(func(_, v string) { got = v })
		if got != fmt.Sprintf("writer-%d", last) {
			t.Fatalf("round %d: the blob holds the other writer's headers", round)
		}
		for _, c := range claims {
			if err := s.FinishTelemetryMetrics(t.Context(), c, nil, time.Hour); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestTelemetryUnknownOwner: no account, no destination.
func TestTelemetryUnknownOwner(t *testing.T) {
	s := dbtestOpen(t)
	if _, err := s.SetTelemetry(t.Context(), uuid.NewV7(), "https://otlp.example.com", nil); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("set for an unknown account: %v", err)
	}
	if _, err := s.SetTelemetry(t.Context(), uuid.Nil(), "https://otlp.example.com", nil); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("set for the nil account: %v", err)
	}
	if err := s.DeleteTelemetry(t.Context(), uuid.Nil()); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("delete for the nil account: %v", err)
	}
}

// TestTelemetryLockTimeout: a row lock that is held for good ends the PUT, the DELETE and the fan-out
// with a lock timeout (nothing written) instead of blocking them for good. The three wait at the same
// time, so the test takes about one timeout.
func TestTelemetryLockTimeout(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	sbx := telSandbox(t, s, own)
	telSet(t, s, own, "https://otlp.example.com", "a", "1")
	telAppend(t, s, own, sbx.ID, "x.sent", 1)

	tx, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context()) //nolint:errcheck // the test is over
	var generation int64
	if err := tx.QueryRow(t.Context(), `SELECT generation FROM telemetry_targets WHERE owner_id = $1 FOR UPDATE`, own).Scan(&generation); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var setErr, delErr, fanErr error
	begin := time.Now()
	wg.Go(func() { _, setErr = s.SetTelemetry(t.Context(), own, "https://otlp.example.com", nil) })
	wg.Go(func() { delErr = s.DeleteTelemetry(t.Context(), own) })
	wg.Go(func() {
		_, fanErr = s.FanOutTelemetryEvents(t.Context(), 100, db.TelemetryFanOutLimits{MaxQueued: 100}, telRecord)
	})
	wg.Wait()
	if took := time.Since(begin); took > 25*time.Second {
		t.Fatalf("the waits took %v", took)
	}
	for name, err := range map[string]error{"set": setErr, "delete": delErr, "fan-out": fanErr} {
		if !db.IsLockTimeout(err) {
			t.Errorf("%s: %v, want a lock timeout", name, err)
		}
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Nothing was written: the destination is as it was, and the event still waits for the fan-out.
	if target, err := s.Telemetry(t.Context(), own); err != nil || target.Generation != generation {
		t.Fatalf("after the timeouts: %+v %v", target, err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE telemetry_fanout_at IS NULL`); n != 1 {
		t.Fatalf("%d events wait, want 1", n)
	}
}
