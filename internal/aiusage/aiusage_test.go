package aiusage_test

// The usage buffer against PostgreSQL (BBRAFT_TEST_DATABASE_URL; the tests skip
// without it) and against a store that fails. Helpers carry the aiuTest prefix.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/aiusage"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

var aiuTestNow = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

func aiuTestI(n int64) *int64 { return &n }

type aiuTestFixture struct {
	s       *db.Store
	own     uuid.UUID
	profile uuid.UUID
}

func aiuTestOpen(t *testing.T) aiuTestFixture {
	t.Helper()
	s := dbtest.Open(t)
	acc, err := s.EnsureAccount(t.Context(), "aiusage-"+uuid.NewV7().String())
	if err != nil {
		t.Fatal(err)
	}
	// The sandboxes of the tests exist: usage of an id that has no row is the
	// deleted sandboxes' entry, which has no id.
	for _, id := range []string{"bx_aaaaaaaa", "bx_bbbbbbbb"} {
		_, err := s.Pool().Exec(t.Context(), `
			INSERT INTO sandboxes (id, owner_id, state, machine_type, name, labels, node_id,
				reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
				desired_vcpus, desired_memory_mib, desired_disk_gib, created_at, updated_at)
			VALUES ($1, $2, 'archived', 'default', $1, '{}'::jsonb, NULL, 0, 0, 10, 1, 1024, 10, now(), now())`, id, acc.ID)
		if err != nil {
			t.Fatalf("insert sandbox: %v", err)
		}
	}
	return aiuTestFixture{s: s, own: acc.ID, profile: uuid.NewV7()}
}

func (f aiuTestFixture) usage(sandbox, credential, model string) aiusage.Usage {
	return aiusage.Usage{SandboxID: sandbox, Owner: f.own, Profile: f.profile, Credential: credential, Model: model}
}

// rows reads the usage of the owner's wallet from the first day of the test.
func (f aiuTestFixture) rows(t *testing.T) map[string]db.AIUsageCounters {
	t.Helper()
	got, err := f.s.ReadAIUsage(t.Context(), db.AIUsageRead{Since: aiuTestNow.AddDate(0, 0, -2), Wallet: f.own})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]db.AIUsageCounters{}
	for _, sb := range got {
		for _, l := range sb.Lines {
			out[sb.SandboxID+"|"+l.Day.Format("2006-01-02")+"|"+l.Credential+"|"+l.Model] = l.AIUsageCounters
		}
	}
	return out
}

func aiuTestBuffer(t *testing.T, f aiuTestFixture, o aiusage.Options) *aiusage.Buffer {
	t.Helper()
	if o.Store == nil {
		o.Store = f.s
	}
	if o.Now == nil {
		o.Now = func() time.Time { return aiuTestNow }
	}
	b, err := aiusage.New(o)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBufferAggregates(t *testing.T) {
	f := aiuTestOpen(t)
	b := aiuTestBuffer(t, f, aiusage.Options{})
	u := f.usage("bx_aaaaaaaa", "anthropic-api-key", "claude-x")
	u.InputTokens, u.OutputTokens, u.CacheReadTokens, u.CacheWriteTokens = aiuTestI(10), aiuTestI(20), aiuTestI(30), aiuTestI(40)
	b.Record(u)
	b.Record(u)
	errored := f.usage("bx_aaaaaaaa", "anthropic-api-key", "claude-x")
	errored.Errored = true // an error answer reports no tokens
	b.Record(errored)
	b.Record(f.usage("bx_aaaaaaaa", "anthropic-api-key", "claude-y"))
	b.Record(f.usage("bx_bbbbbbbb", "anthropic-api-key", "claude-x"))

	if n := len(f.rows(t)); n != 0 {
		t.Fatalf("%d rows before a write: Record must not write", n)
	}
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	if len(rows) != 3 {
		t.Fatalf("%d rows, want 3: %+v", len(rows), rows)
	}
	want := db.AIUsageCounters{Requests: 3, Errors: 1, InputTokens: 20, OutputTokens: 40, CacheReadTokens: 60, CacheWriteTokens: 80}
	if got := rows["bx_aaaaaaaa|2026-12-18|anthropic-api-key|claude-x"]; got != want {
		t.Fatalf("aggregate = %+v, want %+v", got, want)
	}
	// A second write adds to the stored row.
	b.Record(u)
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := f.rows(t)["bx_aaaaaaaa|2026-12-18|anthropic-api-key|claude-x"].Requests; got != 4 {
		t.Fatalf("requests after a second write = %d, want 4", got)
	}
	// An empty buffer writes nothing and is not an error.
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestBufferAbsentIsNotZero(t *testing.T) {
	f := aiuTestOpen(t)
	b := aiuTestBuffer(t, f, aiusage.Options{})
	// No count reported: the request counts, no token does.
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "absent"))
	// Reported zeros and a negative one: the same sums, no failure.
	zero := f.usage("bx_aaaaaaaa", "openai-api-key", "zero")
	zero.InputTokens, zero.OutputTokens, zero.CacheReadTokens, zero.CacheWriteTokens = aiuTestI(0), aiuTestI(0), aiuTestI(0), aiuTestI(0)
	b.Record(zero)
	negative := f.usage("bx_aaaaaaaa", "openai-api-key", "negative")
	negative.InputTokens = aiuTestI(-5)
	b.Record(negative)
	// One count reported, the others not: only that one adds.
	partial := f.usage("bx_aaaaaaaa", "openai-api-key", "partial")
	partial.OutputTokens = aiuTestI(9)
	b.Record(partial)
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	for _, model := range []string{"absent", "zero", "negative"} {
		if got := rows["bx_aaaaaaaa|2026-12-18|openai-api-key|"+model]; got != (db.AIUsageCounters{Requests: 1}) {
			t.Errorf("%s: %+v, want one request and no tokens", model, got)
		}
	}
	if got := rows["bx_aaaaaaaa|2026-12-18|openai-api-key|partial"]; got != (db.AIUsageCounters{Requests: 1, OutputTokens: 9}) {
		t.Errorf("partial: %+v", got)
	}
}

func TestBufferRejectsWhatHasNoOwner(t *testing.T) {
	f := aiuTestOpen(t)
	b := aiuTestBuffer(t, f, aiusage.Options{})
	for _, u := range []aiusage.Usage{
		{Owner: f.own, Profile: f.profile},             // no sandbox
		{SandboxID: "bx_aaaaaaaa", Profile: f.profile}, // no owner
		{SandboxID: "bx_aaaaaaaa", Owner: f.own},       // no profile
		{SandboxID: "bx_aaaaaaaa", Owner: uuid.Nil(), Profile: uuid.Nil()},
	} {
		b.Record(u)
	}
	if st := b.Stats(); st.Rejected != 4 || st.Recorded != 0 {
		t.Fatalf("stats %+v", st)
	}
	if err := b.Flush(t.Context()); err != nil || len(f.rows(t)) != 0 {
		t.Fatalf("flush %v, rows %v", err, f.rows(t))
	}
}

func TestBufferDayIsUTC(t *testing.T) {
	f := aiuTestOpen(t)
	west := time.FixedZone("west", -8*3600)
	// 20:00 on the 17th in UTC-8 is the 18th in UTC.
	at := time.Date(2026, 12, 17, 20, 0, 0, 0, west)
	b := aiuTestBuffer(t, f, aiusage.Options{Now: func() time.Time { return at }})
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "m"))
	at = time.Date(2026, 12, 18, 3, 59, 0, 0, west) // 11:59 UTC on the 18th
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "m"))
	at = time.Date(2026, 12, 18, 16, 0, 0, 0, west) // 00:00 UTC on the 19th
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "m"))
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	if got := rows["bx_aaaaaaaa|2026-12-18|openai-api-key|m"].Requests; got != 2 {
		t.Fatalf("the 18th UTC has %d requests, want 2: %+v", got, rows)
	}
	if got := rows["bx_aaaaaaaa|2026-12-19|openai-api-key|m"].Requests; got != 1 {
		t.Fatalf("the 19th UTC has %d requests, want 1: %+v", got, rows)
	}
}

func TestBufferConcurrentRecord(t *testing.T) {
	f := aiuTestOpen(t)
	b := aiuTestBuffer(t, f, aiusage.Options{})
	const workers, each = 8, 250
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			u := f.usage("bx_aaaaaaaa", "openai-api-key", "m")
			u.InputTokens = aiuTestI(2)
			for range each {
				b.Record(u)
				if w == 0 {
					_ = b.Flush(t.Context()) // a write between records loses nothing
				}
			}
		})
	}
	wg.Wait()
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := f.rows(t)["bx_aaaaaaaa|2026-12-18|openai-api-key|m"]
	if got.Requests != workers*each || got.InputTokens != 2*workers*each {
		t.Fatalf("counts %+v, want %d requests", got, workers*each)
	}
}

func TestBufferFlushesOnTime(t *testing.T) {
	f := aiuTestOpen(t)
	b := aiuTestBuffer(t, f, aiusage.Options{Interval: 20 * time.Millisecond})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "m"))
	deadline := time.Now().Add(10 * time.Second)
	for f.rows(t)["bx_aaaaaaaa|2026-12-18|openai-api-key|m"].Requests != 1 {
		if time.Now().After(deadline) {
			t.Fatal("the buffer was not written on its interval")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
}

func TestBufferFlushesAtShutdown(t *testing.T) {
	f := aiuTestOpen(t)
	// An interval that never comes: only the shutdown can write.
	b := aiuTestBuffer(t, f, aiusage.Options{Interval: time.Hour})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	for range 5 {
		b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "m"))
	}
	if n := len(f.rows(t)); n != 0 {
		t.Fatalf("%d rows before the shutdown", n)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := f.rows(t)["bx_aaaaaaaa|2026-12-18|openai-api-key|m"].Requests; got != 5 {
		t.Fatalf("after the shutdown %d requests are stored, want 5", got)
	}
}

func TestBufferCapWritesEarly(t *testing.T) {
	f := aiuTestOpen(t)
	b := aiuTestBuffer(t, f, aiusage.Options{Interval: time.Hour, MaxKeys: 3})
	for i := range 3 {
		b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "model-"+string(rune('a'+i))))
	}
	if n := len(f.rows(t)); n != 0 {
		t.Fatalf("%d rows written below the cap", n)
	}
	// The fourth distinct key finds the buffer full: it is written first.
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "model-d"))
	if n := len(f.rows(t)); n != 3 {
		t.Fatalf("%d rows after the cap was hit, want the 3 that were held", n)
	}
	if st := b.Stats(); st.Flushes != 1 {
		t.Fatalf("stats %+v", st)
	}
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := len(f.rows(t)); n != 4 {
		t.Fatalf("%d rows, want 4", n)
	}
	// A key that is held already adds to it, with no early write.
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "model-a"))
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", "model-a"))
	if st := b.Stats(); st.Flushes != 2 {
		t.Fatalf("stats %+v", st)
	}
}

// aiuTestFailing is a store whose writes fail while fail is set.
type aiuTestFailing struct {
	mu    sync.Mutex
	fail  bool
	calls int
	got   map[db.AIUsageKey]db.AIUsageCounters
}

func (s *aiuTestFailing) AddAIUsage(_ context.Context, adds []db.AIUsageAdd) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.fail {
		return errors.New("store down")
	}
	if s.got == nil {
		s.got = map[db.AIUsageKey]db.AIUsageCounters{}
	}
	for _, a := range adds {
		s.got[a.AIUsageKey] = s.got[a.AIUsageKey].Add(a.AIUsageCounters)
	}
	return nil
}

func (s *aiuTestFailing) DeleteAIUsageBefore(context.Context, time.Time) (int64, error) {
	return 0, nil
}

func TestBufferKeepsCountsWhileTheStoreIsDown(t *testing.T) {
	store := &aiuTestFailing{fail: true}
	b, err := aiusage.New(aiusage.Options{Store: store, MaxKeys: 2, Now: func() time.Time { return aiuTestNow }})
	if err != nil {
		t.Fatal(err)
	}
	own, profile := uuid.NewV7(), uuid.NewV7()
	rec := func(model string) {
		b.Record(aiusage.Usage{SandboxID: "bx_aaaaaaaa", Owner: own, Profile: profile, Credential: "openai-api-key", Model: model})
	}
	rec("a")
	rec("a")
	if err := b.Flush(t.Context()); err == nil {
		t.Fatal("a failed write returned nil")
	}
	rec("a") // counts that came meanwhile are summed with the ones put back
	store.mu.Lock()
	store.fail = false
	store.mu.Unlock()
	if err := b.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, c := range store.got {
		total += c.Requests
	}
	if total != 3 {
		t.Fatalf("%d requests stored, want 3: nothing is lost by a failed write", total)
	}

	// Memory is bounded while the store is down: past twice the cap, keys are
	// dropped and counted, the held ones keep adding up.
	store.mu.Lock()
	store.fail = true
	store.mu.Unlock()
	for i := range 20 {
		rec("m" + string(rune('a'+i)))
	}
	if st := b.Stats(); st.Recorded != 23 {
		t.Fatalf("stats %+v", st)
	}
	_ = b.Flush(t.Context())
	if st := b.Stats(); st.Dropped == 0 {
		t.Fatalf("no key was dropped over twice the cap: %+v", st)
	}
}

func TestBufferNeedsAStore(t *testing.T) {
	if _, err := aiusage.New(aiusage.Options{}); err == nil {
		t.Fatal("a buffer without a store")
	}
}

func TestBufferTruncatesLongNames(t *testing.T) {
	f := aiuTestOpen(t)
	b := aiuTestBuffer(t, f, aiusage.Options{})
	long := make([]rune, 300)
	for i := range long {
		long[i] = 'é' // two bytes: a cut in the middle of one would be invalid UTF-8
	}
	b.Record(f.usage("bx_aaaaaaaa", "openai-api-key", string(long)))
	if err := b.Flush(t.Context()); err != nil {
		t.Fatalf("a long model name broke the write: %v", err)
	}
	for key := range f.rows(t) {
		if len(key) > 200+60 {
			t.Fatalf("model not cut: %d bytes", len(key))
		}
	}
}
