package webhooks_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// dispatchTestClock is a settable clock shared by the fake store and the
// dispatcher's signed timestamps.
type dispatchTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *dispatchTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *dispatchTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// dispatchTestRow is one delivery in the fake store.
type dispatchTestRow struct {
	id, webhook, status, leaseOwner string
	attempt                         int
	next, leaseUntil                time.Time
	payload                         []byte
}

// dispatchTestStore keeps deliveries in memory with the claim and finish
// rules of the database, on the test clock.
type dispatchTestStore struct {
	clock *dispatchTestClock

	mu        sync.Mutex
	rows      []*dispatchTestRow
	urls      map[string]string
	secrets   map[string]string
	results   []db.WebhookDeliveryResult
	claims    int
	stranded  int
	prunes    []int64 // what each prune call answers, consumed in order
	pruned    int
	finishErr error
}

func newDispatchTestStore() *dispatchTestStore {
	return &dispatchTestStore{
		clock:   &dispatchTestClock{now: time.Unix(1700000000, 0)},
		urls:    map[string]string{},
		secrets: map[string]string{},
	}
}

func (s *dispatchTestStore) hook(id, url, secret string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.urls[id], s.secrets[id] = url, secret
}

func (s *dispatchTestStore) queue(webhook string, n int) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for range n {
		id := "evt_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
		s.rows = append(s.rows, &dispatchTestRow{
			id: id, webhook: webhook, status: db.WebhookDeliveryPending, next: s.clock.Now(),
			payload: []byte(`{"id":"` + id + `","type":"sandbox.ready"}`),
		})
		ids = append(ids, id)
	}
	return ids
}

func (s *dispatchTestStore) ClaimWebhookDeliveries(_ context.Context, p db.ClaimWebhookDeliveriesParams) ([]db.WebhookDelivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims++
	now := s.clock.Now()
	taken := map[string]int{}
	var out []db.WebhookDelivery
	for _, r := range s.rows {
		if len(out) == p.Limit {
			break
		}
		if r.status != db.WebhookDeliveryPending || r.attempt >= db.WebhookMaxAttempts || r.next.After(now) ||
			(r.leaseOwner != "" && !r.leaseUntil.Before(now)) {
			continue
		}
		if p.PerWebhook > 0 && p.InFlight[r.webhook]+taken[r.webhook] >= p.PerWebhook {
			continue
		}
		taken[r.webhook]++
		r.attempt++
		r.leaseOwner, r.leaseUntil = p.LeaseOwner, now.Add(p.Lease)
		out = append(out, db.WebhookDelivery{
			ID: r.id, WebhookID: r.webhook, EventType: "sandbox.ready", Payload: r.payload, Attempt: r.attempt,
			LeaseOwner: p.LeaseOwner, URL: s.urls[r.webhook], Secret: s.secrets[r.webhook],
		})
	}
	return out, nil
}

func (s *dispatchTestStore) FinishWebhookDelivery(ctx context.Context, res db.WebhookDeliveryResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.finishErr != nil {
		return s.finishErr
	}
	for _, r := range s.rows {
		if r.id != res.ID || r.leaseOwner != res.LeaseOwner || r.attempt != res.Attempt || r.status != db.WebhookDeliveryPending {
			continue
		}
		r.status, r.leaseOwner = res.Status, ""
		if res.Status == db.WebhookDeliveryPending {
			r.next = s.clock.Now().Add(res.RetryAfter)
		}
		s.results = append(s.results, res)
		return nil
	}
	return db.ErrWebhookDeliveryNotLeased
}

func (s *dispatchTestStore) FailStrandedWebhookDeliveries(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stranded++
	return 0, nil
}

func (s *dispatchTestStore) PruneWebhookDeliveries(_ context.Context, age time.Duration, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if age != 7*24*time.Hour || limit <= 0 {
		return 0, errors.New("unexpected prune arguments")
	}
	s.pruned++
	if len(s.prunes) == 0 {
		return 0, nil
	}
	n := s.prunes[0]
	s.prunes = s.prunes[1:]
	return n, nil
}

// snapshot returns the recorded results.
func (s *dispatchTestStore) snapshot() []db.WebhookDeliveryResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]db.WebhookDeliveryResult(nil), s.results...)
}

// waitResults waits until at least n results are recorded.
func (s *dispatchTestStore) waitResults(t *testing.T, n int) []db.WebhookDeliveryResult {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if got := s.snapshot(); len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("results = %+v, want %d", s.snapshot(), n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// dispatchTestRun runs d until the test ends and returns a stop function that
// cancels it and waits for Run to return.
func dispatchTestRun(t *testing.T, d webhooks.Dispatcher) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	var once sync.Once
	var err error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case err = <-done:
			case <-time.After(20 * time.Second):
				err = errors.New("Run did not return")
				t.Error(err)
			}
		})
		return err
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

// dispatchTestRequest is what one request to the receiver carried.
type dispatchTestRequest struct {
	header http.Header
	body   []byte
}

// dispatchTestReceiver answers with statuses in order (then the last one)
// and records each request.
type dispatchTestReceiver struct {
	*sendTestReceiver
	mu       sync.Mutex
	statuses []int
	requests []dispatchTestRequest
}

func newDispatchTestReceiver(t *testing.T, statuses ...int) *dispatchTestReceiver {
	r := &dispatchTestReceiver{statuses: statuses}
	r.sendTestReceiver = newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.requests = append(r.requests, dispatchTestRequest{header: req.Header.Clone(), body: body})
		status := r.statuses[min(len(r.requests), len(r.statuses))-1]
		r.mu.Unlock()
		w.WriteHeader(status)
	})
	return r
}

func (r *dispatchTestReceiver) got() []dispatchTestRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]dispatchTestRequest(nil), r.requests...)
}

func (r *dispatchTestReceiver) dispatcher(s *dispatchTestStore, log *slog.Logger) webhooks.Dispatcher {
	return webhooks.Dispatcher{
		Store:    s,
		Sender:   webhooks.NewSender(r.options()),
		Log:      log,
		Interval: 2 * time.Millisecond,
		Now:      s.clock.Now,
	}
}

func dispatchTestLog() *slog.Logger { return slog.New(slog.DiscardHandler) }

// TestDispatcherRetriesWithBackoff: a 500 schedules attempt 2 ten seconds
// later on the clock; it is not sent before, and once the clock gets there
// it is sent with the same delivery id, attempt 2, the new timestamp and a
// valid signature, and delivered.
func TestDispatcherRetriesWithBackoff(t *testing.T) {
	s := newDispatchTestStore()
	r := newDispatchTestReceiver(t, 500, 200)
	s.hook("wh_a", r.url, "whsec_a")
	ids := s.queue("wh_a", 1)
	dispatchTestRun(t, r.dispatcher(s, dispatchTestLog()))

	first := s.waitResults(t, 1)[0]
	if first.Status != db.WebhookDeliveryPending || first.Attempt != 1 || first.RetryAfter != 10*time.Second ||
		first.HTTPStatus != 500 || first.Error != "status 500" {
		t.Fatalf("first result = %+v", first)
	}
	s.clock.Advance(9 * time.Second)
	time.Sleep(50 * time.Millisecond) // many poll intervals
	if n := len(r.got()); n != 1 {
		t.Fatalf("%d requests before the backoff passed", n)
	}
	s.clock.Advance(time.Second)
	second := s.waitResults(t, 2)[1]
	if second.Status != db.WebhookDeliveryDelivered || second.Attempt != 2 || second.HTTPStatus != 200 {
		t.Fatalf("second result = %+v", second)
	}
	reqs := r.got()
	for i, req := range reqs {
		ts := strconv.FormatInt(1700000000+int64(i)*10, 10)
		if req.header.Get("X-Ascii-Delivery") != ids[0] || req.header.Get("X-Bbraft-Attempt") != strconv.Itoa(i+1) ||
			req.header.Get("X-Ascii-Timestamp") != ts {
			t.Fatalf("request %d headers %v", i, req.header)
		}
		tsNum, _ := strconv.ParseInt(ts, 10, 64)
		if req.header.Get("X-Ascii-Signature") != webhooks.Sign("whsec_a", ids[0], tsNum, req.body) {
			t.Fatalf("request %d signature does not verify", i)
		}
	}
}

// TestDispatcherFailsAfterEightAttempts: eight failures, each followed by the
// curve's delay, end in failed; there is no ninth request.
func TestDispatcherFailsAfterEightAttempts(t *testing.T) {
	s := newDispatchTestStore()
	r := newDispatchTestReceiver(t, 503)
	s.hook("wh_a", r.url, "whsec_a")
	s.queue("wh_a", 1)
	dispatchTestRun(t, r.dispatcher(s, dispatchTestLog()))

	for n := 1; n <= 8; n++ {
		res := s.waitResults(t, n)[n-1]
		if res.Attempt != n {
			t.Fatalf("result %d = %+v", n, res)
		}
		if n < 8 {
			if res.Status != db.WebhookDeliveryPending || res.RetryAfter != webhooks.RetryDelay(n) {
				t.Fatalf("result %d = %+v", n, res)
			}
			s.clock.Advance(res.RetryAfter)
			continue
		}
		if res.Status != db.WebhookDeliveryFailed || res.RetryAfter != 0 || res.Error != "status 503" {
			t.Fatalf("last result = %+v", res)
		}
	}
	s.clock.Advance(24 * time.Hour)
	time.Sleep(50 * time.Millisecond)
	if n := len(r.got()); n != 8 {
		t.Fatalf("%d requests, want 8", n)
	}
}

// TestDispatcherSignsWithCurrentSecret: the attempt after a rotation signs
// with the new secret only.
func TestDispatcherSignsWithCurrentSecret(t *testing.T) {
	s := newDispatchTestStore()
	r := newDispatchTestReceiver(t, 500, 200)
	s.hook("wh_a", r.url, "whsec_old")
	ids := s.queue("wh_a", 1)
	dispatchTestRun(t, r.dispatcher(s, dispatchTestLog()))

	s.waitResults(t, 1)
	s.hook("wh_a", r.url, "whsec_new")
	s.clock.Advance(10 * time.Second)
	s.waitResults(t, 2)
	reqs := r.got()
	sig := func(i int, secret string) string {
		ts, _ := strconv.ParseInt(reqs[i].header.Get("X-Ascii-Timestamp"), 10, 64)
		return webhooks.Sign(secret, ids[0], ts, reqs[i].body)
	}
	if reqs[0].header.Get("X-Ascii-Signature") != sig(0, "whsec_old") {
		t.Fatal("attempt 1 is not signed with the old secret")
	}
	if got := reqs[1].header.Get("X-Ascii-Signature"); got != sig(1, "whsec_new") || got == sig(1, "whsec_old") {
		t.Fatal("attempt 2 is not signed with the new secret alone")
	}
}

// dispatchTestBlockingSender holds every attempt until released and records
// how many run at once, per webhook and in all.
type dispatchTestBlockingSender struct {
	release chan struct{}
	started chan string

	mu         sync.Mutex
	now        map[string]int
	peak       map[string]int
	total      int
	peakTotal  int
	sentByHook map[string]int
}

func newDispatchTestBlockingSender() *dispatchTestBlockingSender {
	return &dispatchTestBlockingSender{
		release: make(chan struct{}), started: make(chan string, 100),
		now: map[string]int{}, peak: map[string]int{}, sentByHook: map[string]int{},
	}
}

func (b *dispatchTestBlockingSender) Send(ctx context.Context, a webhooks.Attempt) webhooks.Outcome {
	hook := a.URL
	b.mu.Lock()
	b.now[hook]++
	b.total++
	b.peak[hook] = max(b.peak[hook], b.now[hook])
	b.peakTotal = max(b.peakTotal, b.total)
	b.sentByHook[hook]++
	b.mu.Unlock()
	b.started <- hook
	out := webhooks.Outcome{Delivered: true, HTTPStatus: 200}
	select {
	case <-b.release:
	case <-ctx.Done():
		out = webhooks.Outcome{Error: "canceled"}
	}
	b.mu.Lock()
	b.now[hook]--
	b.total--
	b.mu.Unlock()
	return out
}

// TestDispatcherConcurrencyCaps: one slow webhook gets at most PerWebhook
// attempts at once and does not hold back the others; all together never
// exceed Concurrency.
func TestDispatcherConcurrencyCaps(t *testing.T) {
	s := newDispatchTestStore()
	for _, h := range []string{"slow", "b", "c"} {
		s.hook("wh_"+h, "https://"+h+".example.com/", "whsec_"+h)
	}
	s.queue("wh_slow", 10)
	s.queue("wh_b", 2)
	s.queue("wh_c", 3)
	sender := newDispatchTestBlockingSender()
	dispatchTestRun(t, webhooks.Dispatcher{
		Store: s, Sender: sender, Log: dispatchTestLog(), Interval: 2 * time.Millisecond,
		Concurrency: 5, PerWebhook: 2, Now: s.clock.Now,
	})
	// Five start at once: two of the slow webhook's and three others,
	// although the slow webhook's deliveries were queued first.
	for range 5 {
		select {
		case <-sender.started:
		case <-time.After(10 * time.Second):
			t.Fatal("fewer than five attempts started")
		}
	}
	time.Sleep(20 * time.Millisecond)
	sender.mu.Lock()
	slow, others, total := sender.peak["https://slow.example.com/"], sender.sentByHook["https://b.example.com/"]+sender.sentByHook["https://c.example.com/"], sender.peakTotal
	sender.mu.Unlock()
	if slow != 2 || others != 3 || total != 5 {
		t.Fatalf("slow webhook peak %d, others started %d, peak total %d; want 2, 3, 5", slow, others, total)
	}
	close(sender.release)
	s.waitResults(t, 15)
	sender.mu.Lock()
	defer sender.mu.Unlock()
	if sender.peak["https://slow.example.com/"] != 2 || sender.peakTotal > 5 {
		t.Fatalf("peaks %v, total %d", sender.peak, sender.peakTotal)
	}
}

// TestDispatcherGracefulStop: after its context ends the dispatcher claims
// nothing more, waits for the attempts in flight and records their outcome.
func TestDispatcherGracefulStop(t *testing.T) {
	s := newDispatchTestStore()
	s.hook("wh_a", "https://a.example.com/", "whsec_a")
	s.hook("wh_b", "https://b.example.com/", "whsec_b")
	s.queue("wh_a", 1)
	s.queue("wh_b", 1)
	sender := newDispatchTestBlockingSender()
	// One attempt per webhook, so the deliveries queued below cannot start
	// before the stop.
	stop := dispatchTestRun(t, webhooks.Dispatcher{
		Store: s, Sender: sender, Log: dispatchTestLog(), Interval: 2 * time.Millisecond, PerWebhook: 1, Now: s.clock.Now,
	})
	for range 2 {
		<-sender.started
	}
	s.queue("wh_a", 3)
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	select {
	case err := <-stopped:
		t.Fatalf("Run returned (%v) with attempts in flight", err)
	case <-time.After(100 * time.Millisecond):
	}
	s.mu.Lock()
	claims := s.claims
	s.mu.Unlock()
	close(sender.release)
	if err := <-stopped; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v", err)
	}
	if got := s.snapshot(); len(got) != 2 || got[0].Status != db.WebhookDeliveryDelivered || got[1].Status != db.WebhookDeliveryDelivered {
		t.Fatalf("results = %+v", got)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claims != claims {
		t.Fatalf("claimed %d more times after the stop", s.claims-claims)
	}
	if len(sender.started) != 0 {
		t.Fatal("an attempt started after the stop")
	}
}

// TestDispatcherWake: with a long poll interval, a wake makes it claim.
func TestDispatcherWake(t *testing.T) {
	s := newDispatchTestStore()
	s.hook("wh_a", "https://a.example.com/", "whsec_a")
	sender := newDispatchTestBlockingSender()
	close(sender.release)
	wake := make(chan struct{}, 1)
	dispatchTestRun(t, webhooks.Dispatcher{
		Store: s, Sender: sender, Log: dispatchTestLog(), Interval: time.Hour, Wake: wake, Now: s.clock.Now,
	})
	// Let the first claim (empty) happen, then queue and wake.
	deadline := time.Now().Add(10 * time.Second)
	for {
		s.mu.Lock()
		claims := s.claims
		s.mu.Unlock()
		if claims > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no first claim")
		}
		time.Sleep(time.Millisecond)
	}
	s.queue("wh_a", 1)
	wake <- struct{}{}
	s.waitResults(t, 1)
}

// TestDispatcherMaintenance: stranded deliveries are failed and old ones
// pruned in batches until a batch comes back short, at start and on every
// maintenance tick.
func TestDispatcherMaintenance(t *testing.T) {
	s := newDispatchTestStore()
	s.prunes = []int64{500, 500, 7}
	dispatchTestRun(t, webhooks.Dispatcher{
		Store: s, Sender: newDispatchTestBlockingSender(), Log: dispatchTestLog(),
		MaintenanceInterval: 5 * time.Millisecond, Now: s.clock.Now,
	})
	deadline := time.Now().Add(10 * time.Second)
	for {
		s.mu.Lock()
		stranded, pruned := s.stranded, s.pruned
		s.mu.Unlock()
		// The first round prunes three batches; later rounds one each.
		if stranded >= 2 && pruned >= 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stranded %d, pruned %d", stranded, pruned)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestDispatcherSecretUnavailable: a delivery whose secret did not open is
// not sent; the attempt fails and is retried.
func TestDispatcherSecretUnavailable(t *testing.T) {
	s := &dispatchTestSecretless{dispatchTestStore: newDispatchTestStore()}
	s.hook("wh_a", "https://a.example.com/", "")
	s.queue("wh_a", 1)
	sender := newDispatchTestBlockingSender()
	dispatchTestRun(t, webhooks.Dispatcher{Store: s, Sender: sender, Log: dispatchTestLog(), Interval: 2 * time.Millisecond, Now: s.clock.Now})
	res := s.waitResults(t, 1)[0]
	if res.Status != db.WebhookDeliveryPending || res.Error != webhooks.OutcomeSecretUnavailable || res.HTTPStatus != 0 {
		t.Fatalf("result = %+v", res)
	}
	if len(sender.started) != 0 {
		t.Fatal("the delivery was sent")
	}
}

// dispatchTestSecretless claims like dispatchTestStore but reports every
// secret as unavailable.
type dispatchTestSecretless struct{ *dispatchTestStore }

func (s *dispatchTestSecretless) ClaimWebhookDeliveries(ctx context.Context, p db.ClaimWebhookDeliveriesParams) ([]db.WebhookDelivery, error) {
	out, err := s.dispatchTestStore.ClaimWebhookDeliveries(ctx, p)
	for i := range out {
		out[i].Secret, out[i].SecretErr = "", errors.New("does not open")
	}
	return out, err
}

// TestDispatcherDropsALostLease: a finish refused because the lease was lost
// is logged and dropped; the dispatcher goes on.
func TestDispatcherDropsALostLease(t *testing.T) {
	s := newDispatchTestStore()
	s.finishErr = db.ErrWebhookDeliveryNotLeased
	s.hook("wh_a", "https://a.example.com/", "whsec_a")
	s.queue("wh_a", 1)
	sender := newDispatchTestBlockingSender()
	close(sender.release)
	logs := &dispatchTestLogs{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	dispatchTestRun(t, webhooks.Dispatcher{Store: s, Sender: sender, Log: log, Interval: 2 * time.Millisecond, Now: s.clock.Now})
	<-sender.started
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logs.String(), "result dropped") {
		if time.Now().After(deadline) {
			t.Fatalf("logs: %s", logs.String())
		}
		time.Sleep(time.Millisecond)
	}
}

// dispatchTestLogs is a log sink the test can read while the dispatcher
// writes to it.
type dispatchTestLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *dispatchTestLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *dispatchTestLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// TestDispatcherLogsNoSecrets: across failed, retried and delivered attempts
// at debug level, the logs carry neither the secret, a signature, the URL
// (its query, host or port) nor the payload.
func TestDispatcherLogsNoSecrets(t *testing.T) {
	s := newDispatchTestStore()
	r := newDispatchTestReceiver(t, 500, 200)
	const secret = "whsec_loggedsecretvalue"
	s.hook("wh_a", r.url, secret)
	s.hook("wh_dead", "https://dead.example.com/?token=deadquery", secret)
	ids := s.queue("wh_a", 1)
	s.queue("wh_dead", 1)

	logs := &dispatchTestLogs{}
	log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	d := r.dispatcher(s, log)
	opts := r.options()
	opts.Lookup = func(ctx context.Context, host string) ([]netip.Addr, error) {
		if host == "dead.example.com" {
			return nil, errors.New("no such host dead.example.com")
		}
		return sendTestLookup("127.0.0.1")(ctx, host)
	}
	d.Sender = webhooks.NewSender(opts)
	dispatchTestRun(t, d)
	s.waitResults(t, 2)
	s.clock.Advance(10 * time.Second)
	s.waitResults(t, 4)

	text := logs.String()
	if !strings.Contains(text, ids[0]) {
		t.Fatalf("the logs do not name the delivery: %s", text)
	}
	forbidden := []string{secret, "sendtestquery", "deadquery", "dead.example.com", "example.com:", "v1=", `"type":"sandbox.ready"`}
	for _, req := range r.got() {
		forbidden = append(forbidden, req.header.Get("X-Ascii-Signature"))
	}
	for _, f := range forbidden {
		if strings.Contains(text, f) {
			t.Errorf("the logs contain %q: %s", f, text)
		}
	}
}
