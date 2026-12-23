package collector

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// spooled is how many bytes of the commands wait in the spool.
func (e *env) spooled(commands ...string) (n int64) {
	for _, id := range commands {
		for _, s := range e.ix.segments(id) {
			if s.Spooled {
				n += s.EncodedBytes
			}
		}
	}
	return n
}

// smallSpool makes a spool of install bytes with segments of 50 kB. A partial
// segment waits for the rest: these tests count bytes in the spool, and on a busy
// machine the short FlushDelay of the harness would cut one that is small enough
// to be stored inline instead.
func smallSpool(install, account int64) func(*Options) {
	return func(o *Options) {
		o.SegmentMax, o.SpoolInstallCap, o.SpoolAccountCap = 50_000, install, account
		o.FlushDelay = time.Minute
	}
}

// TestPutFailsForOneCommand: a store that refuses one command's objects holds
// up nobody. That command is spooled whole, the other one ends in the store.
func TestPutFailsForOneCommand(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		bad, good := ix.command(own, sb, true), ix.command(own, sb, true)
		badData, goodData := noise(20, 200_000), noise(21, 200_000)
		p := e.process(func(o *Options) { o.SegmentMax = 50_000 })
		p.beforePut = func(ctx context.Context, key string) error {
			if forCommand(key, bad) {
				<-ctx.Done() // times out
				return ctx.Err()
			}
			return nil
		}
		p.start()
		e.file(sb, "bad", badData)
		e.file(sb, "good", goodData)
		e.exec(sb, bad, "cat bad")
		e.exec(sb, good, "cat good")
		e.complete(good)
		if ix.record(bad).OutputCompleteAt != nil {
			t.Error("the failing command was not the slower one; the test shows nothing")
		}
		e.wantStream(good, db.StreamStdout, goodData)
		if rec := e.complete(bad); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(bad, db.StreamStdout, badData)
		// The mover gets the good one's segments out although the bad one's
		// are older.
		waitUntil(t, "the good command's segments to leave the spool", func() bool { return e.spooled(good) == 0 })
		if e.spooled(bad) == 0 {
			t.Error("the failing command is not in the spool")
		}
	})
}

// TestSpoolOneAccount: alone, an account may fill half of the spool, whatever
// its own cap, without a gap.
func TestSpoolOneAccount(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		var down atomic.Bool
		down.Store(true)
		p := e.process(smallSpool(1_000_000, 100_000))
		p.beforePut = func(context.Context, string) error {
			if down.Load() {
				return errInjected
			}
			return nil
		}
		p.start()
		data := noise(22, 450_000)
		id := e.output(own, sb, data)
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
		if n := e.spooled(id); n < 450_000 {
			t.Errorf("%d bytes in the spool", n)
		}
		down.Store(false)
		waitUntil(t, "the spool to empty", func() bool { return e.spooled(id) == 0 })
		e.wantStream(id, db.StreamStdout, data)
		e.noStrays(id)
	})
}

// TestSpoolNoisyAndQuiet: above half, the account over its cap gets gaps, with
// one log line, and the other one loses nothing.
func TestSpoolNoisyAndQuiet(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		noisy, quiet := ix.account(), ix.account()
		noisySb, quietSb := e.vm(noisy), e.vm(quiet)
		p := e.process(smallSpool(1_000_000, 100_000))
		p.beforePut = func(context.Context, string) error { return errInjected }
		p.start()
		loud := noise(23, 800_000)
		id := e.output(noisy, noisySb, loud)
		rec := e.complete(id)
		got, gaps := e.read(id, db.StreamStdout)
		if !rec.OutputTruncated || len(gaps) == 0 || gaps[0].Start != 450_000 || !bytes.Equal(got[:450_000], loud[:450_000]) {
			t.Errorf("truncated %t, segments:%s", rec.OutputTruncated, describe(ix.segments(id)))
		}
		for _, g := range gaps {
			if g.GapReason != db.GapSpool {
				t.Errorf("gap for %s", g.GapReason)
			}
		}
		data := noise(24, 90_000)
		second := e.output(quiet, quietSb, data)
		if rec := e.complete(second); rec.OutputTruncated {
			t.Errorf("record of the quiet account: %+v", rec)
		}
		e.wantStream(second, db.StreamStdout, data)
		if n := strings.Count(e.logs.String(), "the account over its cap"); n != 1 {
			t.Errorf("%d log lines about the full spool, want 1", n)
		}
		e.drained()
	})
}

// TestSpoolInstallCap: at the cap output waits, unacknowledged, while discards
// and small outputs go on. Once the store returns everything gets stored.
func TestSpoolInstallCap(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		var down atomic.Bool
		down.Store(true)
		// The account cap is out of the way: only the install's counts.
		p := e.process(smallSpool(400_000, 1_000_000))
		p.beforePut = func(context.Context, string) error {
			if down.Load() {
				return errInjected
			}
			return nil
		}
		var streams atomic.Int32
		dial := p.c.o.Dial
		p.c.o.Dial = func(id string) (NodeClient, error) { streams.Add(1); return dial(id) }
		p.start()
		data := map[string][]byte{}
		for i := range byte(4) {
			d := noise(30+i, 300_000)
			data[e.output(own, sb, d)] = d
		}
		waitUntil(t, "the cap", func() bool { return strings.Contains(e.logs.String(), "install's cap") })
		time.Sleep(200 * time.Millisecond)
		if e.journal() == 0 {
			t.Fatal("everything was acknowledged")
		}
		for id := range data {
			if _, gaps := e.read(id, db.StreamStdout); len(gaps) > 0 {
				t.Fatalf("dropped at the cap:%s", describe(ix.segments(id)))
			}
		}

		e.exec(sb, "cmd_unknown", "echo unwanted")
		waitUntil(t, "a discard at the cap", func() bool { return !e.holds(sb, "cmd_unknown") })
		small := e.output(own, sb, []byte("small"))
		e.complete(small)
		if n := streams.Load(); n != 1 {
			t.Errorf("%d streams, want the first one to stay open", n)
		}

		down.Store(false)
		for id, want := range data {
			if rec := e.complete(id); rec.OutputTruncated {
				t.Errorf("record: %+v", rec)
			}
			e.wantStream(id, db.StreamStdout, want)
		}
		e.drained()
		ids := []string{small}
		for id := range data {
			ids = append(ids, id)
		}
		waitUntil(t, "the spool to empty", func() bool { return e.spooled(ids...) == 0 })
		e.noStrays(ids...)
	})
}

// TestSpoolStuckAtCap: the spool is full of segments the object store never
// takes. The store works for everything else, so that must not wait behind them.
func TestSpoolStuckAtCap(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		stuck, id := ix.command(own, sb, true), ix.command(own, sb, true)
		for i := range int64(8) {
			spoolSegment(t, ix, sb, stuck, i*49_000, noise(byte(i), 49_000))
		}
		p := e.process(func(o *Options) {
			smallSpool(400_000, 1_000_000)(o)
			o.MoveSkip = 10 * time.Millisecond // some upload fails in every round
		})
		var down atomic.Bool
		down.Store(true)
		p.beforePut = func(_ context.Context, key string) error {
			if down.Load() || forCommand(key, stuck) {
				return errInjected
			}
			return nil
		}
		p.start()
		waitUntil(t, "the breaker", p.c.health.failing)
		data := noise(42, 300_000)
		e.file(sb, "data", data)
		e.exec(sb, id, "cat data")
		waitUntil(t, "the cap", func() bool { return strings.Contains(e.logs.String(), "install's cap") })
		down.Store(false)
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
	})
}

// TestFailingStoreCostsFewPuts: once the object store is known to be failing,
// segments go to the spool without a PUT of their own.
func TestFailingStoreCostsFewPuts(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.vm(own)
	p := e.process(func(o *Options) {
		o.SegmentMax, o.StoreProbe, o.MoveInterval = 50_000, time.Hour, time.Hour
	})
	p.beforePut = func(context.Context, string) error { return errInjected }
	p.start()
	data := noise(41, 1_000_000)
	id := e.output(own, sb, data)
	if rec := e.complete(id); rec.OutputTruncated {
		t.Errorf("record: %+v", rec)
	}
	e.wantStream(id, db.StreamStdout, data)
	// All tries of the first segment and one of the second.
	if n := p.puts.Load(); n != DefaultPutTries+1 {
		t.Errorf("%d PUTs, want %d", n, DefaultPutTries+1)
	}
}

// TestPostgresAway: while every call to the store fails, output waits on the
// same stream; afterwards all of it is there.
func TestPostgresAway(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.vm(own)
	p := e.process(func(o *Options) { o.SegmentMax = 50_000 })
	var away atomic.Bool
	p.beforeAppend = func(context.Context, db.AppendSegmentParams) error {
		if away.Load() {
			return errInjected
		}
		return nil
	}
	p.start()
	e.complete(e.output(own, sb, []byte("works")))
	away.Store(true)
	data := noise(40, 300_000)
	id := e.output(own, sb, data)
	time.Sleep(200 * time.Millisecond)
	if rec := e.ix.record(id); rec.StoredStdout != 0 || e.journal() != uint64(len(data)) {
		t.Errorf("stored %d, the node holds %d", rec.StoredStdout, e.journal())
	}
	away.Store(false)
	if rec := e.complete(id); rec.OutputTruncated {
		t.Errorf("record: %+v", rec)
	}
	e.wantStream(id, db.StreamStdout, data)
	e.noStrays(id)
}

// spoolSegment puts one spooled segment into the index.
func spoolSegment(t *testing.T, ix index, sandbox, command string, from int64, raw []byte) {
	t.Helper()
	encoded, err := outsegment.Encode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ix.AppendSegment(t.Context(), db.AppendSegmentParams{
		SandboxID: sandbox, CommandID: command, Stream: db.StreamStdout, Start: from, End: from + int64(len(raw)),
		Kind: db.SegmentData, Inline: encoded, Spooled: true,
		Limits: db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: 1 << 40, SpoolAccountCap: 1 << 40},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
}

// TestMoverPassesWhatFails: segments the store never takes do not keep the ones
// behind them in the spool.
func TestMoverPassesWhatFails(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := ix.sandbox(own)
		bad, good := ix.command(own, sb, true), ix.command(own, sb, true)
		const n = 3 * movePage
		for i := range int64(n) {
			spoolSegment(t, ix, sb, bad, i*10, []byte("0123456789"))
		}
		data := noise(50, 100_000)
		spoolSegment(t, ix, sb, good, 0, data)
		if e.spooled(good) == 0 || e.spooled(bad) == 0 {
			t.Fatal("the spool is not set up")
		}
		p := e.process(func(o *Options) { o.MoveSkip = time.Minute })
		p.beforePut = func(_ context.Context, key string) error {
			if forCommand(key, bad) {
				return errInjected
			}
			return nil
		}
		p.start()
		waitUntil(t, "the segment behind them", func() bool { return e.spooled(good) == 0 })
		e.wantStream(good, db.StreamStdout, data)
	})
}

// TestMoverLosesTheRow: the row goes away during the upload, so the object goes
// as well.
func TestMoverLosesTheRow(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.ix.sandbox(own)
	id := e.ix.command(own, sb, true)
	spoolSegment(t, e.ix, sb, id, 0, noise(51, 1000))
	p := e.process(nil)
	var puts atomic.Int32
	p.afterPut = func(string) { e.ix.restore(id); puts.Add(1) }
	p.start()
	waitUntil(t, "the upload", func() bool { return puts.Load() > 0 })
	waitUntil(t, "the object to go", func() bool { return len(e.objects()) == 0 })
}

// TestSweep: only an old object of our form without a row is deleted, and
// nothing when the listing or a check fails.
func TestSweep(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := ix.sandbox(own)
		id := ix.command(own, sb, true)
		now := time.Now()
		clock := now.Add(-48 * time.Hour)
		e.mem.SetClock(func() time.Time { return clock })
		put := func(key string) string {
			t.Helper()
			if err := e.mem.PutIfAbsent(t.Context(), key, strings.NewReader("x"), 1); err != nil {
				t.Fatal(err)
			}
			return key
		}
		key := func(from int64) string {
			t.Helper()
			k, err := newObjectKey(own, sb, id, db.StreamStdout, from)
			if err != nil {
				t.Fatal(err)
			}
			return put(k)
		}
		named := key(0)
		if _, err := ix.AppendSegment(t.Context(), db.AppendSegmentParams{
			SandboxID: sb, CommandID: id, Stream: db.StreamStdout, Start: 0, End: 10,
			Kind: db.SegmentData, ObjectKey: named, EncodedBytes: 1, Limits: db.OutputLimits{HourlyBudget: -1},
		}); err != nil {
			t.Fatal(err)
		}
		sameOffset := key(0) // of a refused or repeated append
		orphan := key(500)
		other := put("logs/README")
		elsewhere := put("chunks/aa")
		clock = now.Add(-time.Hour)
		young := key(600)
		all := []string{named, sameOffset, orphan, other, elsewhere, young}
		slices.Sort(all)

		broken := e.process(nil)
		broken.listErr = errInjected
		if err := broken.c.sweep(t.Context()); !errors.Is(err, errInjected) {
			t.Errorf("sweep with a broken listing: %v", err)
		}
		if got := e.objects(); !slices.Equal(got, all) {
			t.Errorf("a broken listing deleted something: %v", got)
		}
		blind := e.process(func(o *Options) { o.Store = failingCheck{Store: ix} })
		if err := blind.c.sweep(t.Context()); !errors.Is(err, errInjected) {
			t.Errorf("sweep with a failing check: %v", err)
		}
		if got := e.objects(); !slices.Equal(got, all) {
			t.Errorf("a failing check deleted something: %v", got)
		}

		release, locked, err := ix.TryLockOutputJob(t.Context(), db.OutputSweep)
		if err != nil || !locked {
			t.Fatalf("lock: %t, %v", locked, err)
		}
		if err := e.process(nil).c.sweep(t.Context()); err != nil {
			t.Error(err)
		}
		if got := e.objects(); !slices.Equal(got, all) {
			t.Errorf("swept while another instance does: %v", got)
		}
		release()

		if err := e.process(nil).c.sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
		want := []string{named, other, elsewhere, young}
		slices.Sort(want)
		if got := e.objects(); !slices.Equal(got, want) {
			t.Errorf("left %v, want %v", got, want)
		}
		if n := strings.Count(e.logs.String(), "key of another form"); n != 1 {
			t.Errorf("%d log lines about the foreign key, want 1", n)
		}
	})
}

// failingCheck can't say which objects have a row.
type failingCheck struct{ Store }

func (failingCheck) StoredOutputObjects(context.Context, []db.OutputObject) (map[string]bool, error) {
	return nil, errInjected
}

// TestSweepChecksAgain: an object that gets its row between the listing and the
// delete stays.
func TestSweepChecksAgain(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	e.mem.SetClock(func() time.Time { return time.Now().Add(-48 * time.Hour) })
	key, err := newObjectKey(own, "bx_1", "cmd_1", db.StreamStdout, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.mem.PutIfAbsent(t.Context(), key, strings.NewReader("x"), 1); err != nil {
		t.Fatal(err)
	}
	late := &lateRow{Store: e.ix}
	if err := e.process(func(o *Options) { o.Store = late }).c.sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	if late.asked != 2 || len(e.objects()) != 1 {
		t.Errorf("asked %d times, %d objects left", late.asked, len(e.objects()))
	}
}

// lateRow knows every object from the second question on.
type lateRow struct {
	Store
	asked int
}

func (l *lateRow) StoredOutputObjects(_ context.Context, objs []db.OutputObject) (map[string]bool, error) {
	l.asked++
	stored := map[string]bool{}
	for _, o := range objs {
		stored[o.Key] = l.asked > 1
	}
	return stored, nil
}

// --- Units -----------------------------------------------------------------------------

// TestHealth: one segment that keeps failing does not make the store count as
// failing; a second one does, one success ends it, and while it lasts one
// segment per probe interval is tried.
func TestHealth(t *testing.T) {
	h := health{probe: 30 * time.Millisecond}
	a, b := segmentID{"a", 1, 0}, segmentID{"b", 1, 0}
	for range 10 {
		if h.refused(a) || h.failing() || !h.allow() {
			t.Fatal("one segment opened the breaker")
		}
	}
	h.works()
	if h.refused(b) {
		t.Fatal("a success in between did not count")
	}
	if !h.refused(a) || !h.failing() || h.allow() {
		t.Fatal("two segments in a row did not open it")
	}
	time.Sleep(40 * time.Millisecond)
	if !h.allow() || h.allow() {
		t.Error("want exactly one probe")
	}
	if !h.works() || h.failing() || !h.allow() || h.recoveries() != 1 {
		t.Error("a success did not close it")
	}
}

// TestStoreRefusedErrors: errors that say nothing about the store don't count.
func TestStoreRefusedErrors(t *testing.T) {
	c := newEnv(t, newMemIndex()).process(nil).c
	for i, err := range []error{&objstore.KeyError{Key: "x"}, errOtherObject, &objstore.KeyError{Key: "y"}} {
		c.storeRefused(segmentID{"a", 1, int64(i)}, err)
	}
	if c.health.failing() {
		t.Error("an invalid key counted as a failing store")
	}
	c.storeRefused(segmentID{"a", 1, 0}, context.DeadlineExceeded)
	c.storeRefused(segmentID{"a", 1, 1}, errInjected)
	if !c.health.failing() {
		t.Error("a timeout and a refusal did not count")
	}
}

// TestPutExists: an existing key counts as ours only when the object is there
// with our size; a service can answer so while the write is still under way.
func TestPutExists(t *testing.T) {
	e := newEnv(t, newMemIndex())
	p := e.process(nil)
	ctx := t.Context()
	if err := p.c.putObject(ctx, "logs/a", []byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := p.c.putObject(ctx, "logs/a", []byte("data")); err != nil {
		t.Errorf("the same object again: %v", err)
	}
	if err := p.c.putObject(ctx, "logs/a", []byte("other size")); !errors.Is(err, errOtherObject) {
		t.Errorf("another object: %v", err)
	}
	p.beforePut = func(context.Context, string) error { return objstore.ErrExists }
	if err := p.c.putObject(ctx, "logs/b", []byte("data")); !errors.Is(err, objstore.ErrNotFound) {
		t.Errorf("a key that exists without an object: %v", err)
	}
}

func TestBudgets(t *testing.T) {
	var b budgets
	a, other := uuid.NewV7(), uuid.NewV7()
	if b.spent(a, 1) {
		t.Error("spent before any refusal")
	}
	b.refused(a, 100)
	b.refused(a, 200)
	if !b.spent(a, 100) || b.spent(a, 99) || b.spent(other, 100) {
		t.Error("want what is at least as large as the refused one, of this account only")
	}
	b.over[a] = overBudget{size: 1, until: time.Now()}
	if b.spent(a, 100) {
		t.Error("the refusal never ends")
	}
}

func TestObjectKeys(t *testing.T) {
	own := uuid.NewV7()
	key, err := newObjectKey(own, "bx_abc", "cmd_abc-d", db.StreamStderr, 4194304)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(key, "logs/"+own.String()+"/bx_abc/cmd_abc-d/stderr-4194304-") {
		t.Errorf("key %q", key)
	}
	got, ok := parseObjectKey(key)
	if want := (db.OutputObject{Key: key, CommandID: "cmd_abc-d", Stream: db.StreamStderr, Start: 4194304}); !ok || got != want {
		t.Errorf("parsed %+v, %t", got, ok)
	}
	for _, bad := range []string{
		"", "logs/", "logs/a/b/c", "logs/a/b/c/stdout-1", "logs/a/b/c/stdout-01-x", "logs/a/b/c/stdout--1-x",
		"logs/a/b/c/stdout-1-", "logs/a/b/c/stdin-1-x", "logs/a/b/c/d/stdout-1-x", "logs/a//c/stdout-1-x",
		"chunks/a/b/c/stdout-1-x", "logs/a/b/c/stdout-1-x-y", "logs/a/b/c/stdout-99999999999999999999-x",
	} {
		if _, ok := parseObjectKey(bad); ok {
			t.Errorf("parsed %q", bad)
		}
	}
	if _, err := newObjectKey(own, "bx_abc", "a//b", db.StreamStdout, 0); err == nil {
		t.Error("made an invalid key")
	}
}

// TestViolations: events that break the contract end the stream instead of
// storing bytes at wrong offsets.
func TestViolations(t *testing.T) {
	const out = nodev1.OutputStream_OUTPUT_STREAM_STDOUT
	started := &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Started{Started: &nodev1.OutputStarted{StdoutOffset: 10}}}
	chunk := func(stream nodev1.OutputStream, offset int64, n int) *nodev1.OutputEvent {
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Chunk{Chunk: &nodev1.OutputChunk{Stream: stream, Offset: offset, Data: make([]byte, n)}}}
	}
	gap := func(from, to int64) *nodev1.OutputEvent {
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Gap{Gap: &nodev1.OutputGap{Stream: out, From: from, To: to}}}
	}
	finished := func(stdout int64) *nodev1.OutputEvent {
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Finished{Finished: &nodev1.OutputFinished{StdoutBytes: stdout}}}
	}
	for name, tc := range map[string]struct {
		events []*nodev1.OutputEvent
		ok     bool
	}{
		"in order":           {[]*nodev1.OutputEvent{started, chunk(out, 10, 5), gap(15, 20), finished(20)}, true},
		"unknown command":    {[]*nodev1.OutputEvent{chunk(out, 10, 5)}, true},
		"started twice":      {[]*nodev1.OutputEvent{started, started}, false},
		"hole":               {[]*nodev1.OutputEvent{started, chunk(out, 11, 5)}, false},
		"repeat":             {[]*nodev1.OutputEvent{started, chunk(out, 10, 5), chunk(out, 12, 5)}, false},
		"no stream":          {[]*nodev1.OutputEvent{started, chunk(0, 10, 5)}, false},
		"empty chunk":        {[]*nodev1.OutputEvent{started, chunk(out, 10, 0)}, false},
		"empty gap":          {[]*nodev1.OutputEvent{started, gap(10, 10)}, false},
		"finished too early": {[]*nodev1.OutputEvent{started, chunk(out, 10, 5), finished(14)}, false},
		"finished too late":  {[]*nodev1.OutputEvent{started, finished(11)}, false},
		"after finished":     {[]*nodev1.OutputEvent{started, finished(10), chunk(out, 10, 1)}, false},
		"over the window":    {[]*nodev1.OutputEvent{started, chunk(out, 10, window), chunk(out, 10+window, 1)}, false},
	} {
		// No lane runs: the events are filed and nothing else happens.
		s := &session{c: &Collector{}, ctx: t.Context(), commands: map[cmdKey]*command{}, turns: map[string][]*command{}}
		var err error
		for _, ev := range tc.events {
			if err = s.event(ev); err != nil {
				break
			}
		}
		if _, broke := errors.AsType[violation](err); broke == tc.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestRetryDelay(t *testing.T) {
	o := Options{RetryDelay: time.Second, MaxRetryDelay: 5 * time.Second}
	for fails, want := range map[int]time.Duration{0: 1, 1: 1, 2: 2, 3: 4, 4: 5, 1000: 5} {
		if got := o.retryDelay(fails); got != want*time.Second {
			t.Errorf("after %d failures %s", fails, got)
		}
	}
}
