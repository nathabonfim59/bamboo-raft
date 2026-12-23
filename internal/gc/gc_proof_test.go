package gc_test

// What a round records for the deletion proof, against the scripted Store and
// the in-memory object store (no PostgreSQL): how it ended, the epochs it
// issues before it deletes, what it found in tracked manifests, and the
// rounds a deletion is due for. gc_proof_db_test.go has the PostgreSQL side.

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/gc"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// proofRecords is the fake's side of the round records.
type proofRecords struct {
	mu        sync.Mutex
	rounds    map[int64]*db.GCRound
	nextRound int64
	epochs    map[int64][]snapformat.Hash
	last      int64
	tracked   map[string]uuid.UUID
	sweeps    []db.GCGenerationSweep
	due       bool
	dueCalls  int
	published []db.GCSettings
	abandons  int
}

func (f *fakeStore) GCStartRound(_ context.Context, holder string, graceCut time.Time) (db.GCRound, error) {
	p := &f.proof
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rounds == nil {
		p.rounds = map[int64]*db.GCRound{}
	}
	p.nextRound++
	r := &db.GCRound{ID: p.nextRound, Holder: holder, Status: db.GCRoundRunning, StartedAt: time.Now(), GraceCut: graceCut}
	p.rounds[r.ID] = r
	return *r, nil
}

func (f *fakeStore) GCEndRound(_ context.Context, id int64, end db.GCRoundEnd) (db.GCRound, error) {
	p := &f.proof
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.rounds[id]
	if !ok || r.Status != db.GCRoundRunning {
		return db.GCRound{}, db.ErrConflict
	}
	r.Status, r.ErrorKind, r.EndedAt = end.Status, end.ErrorKind, new(time.Now())
	if end.Status == db.GCRoundCompleted {
		r.LastEpoch = new(p.last)
	}
	if end.Status == db.GCRoundCompleted {
		p.due = false // the fake's due flag is served by a completed round
	}
	return *r, nil
}

func (f *fakeStore) GCAbandonRounds(context.Context, time.Duration) (int64, error) {
	f.proof.mu.Lock()
	defer f.proof.mu.Unlock()
	f.proof.abandons++
	return 0, nil
}

func (f *fakeStore) GCRoundDue(context.Context) (bool, error) {
	f.proof.mu.Lock()
	defer f.proof.mu.Unlock()
	f.proof.dueCalls++
	return f.proof.due, nil
}

func (f *fakeStore) GCPublishSettings(_ context.Context, set db.GCSettings) error {
	f.proof.mu.Lock()
	defer f.proof.mu.Unlock()
	f.proof.published = append(f.proof.published, set)
	return nil
}

func (f *fakeStore) GCIssueEpochs(_ context.Context, _ int64, hashes []snapformat.Hash) (int64, error) {
	f.log.add("epoch")
	p := &f.proof
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.epochs == nil {
		p.epochs = map[int64][]snapformat.Hash{}
	}
	for part := range slices.Chunk(hashes, db.MaxEpochHashes) {
		p.last++
		p.epochs[p.last] = slices.Clone(part)
	}
	return p.last, nil
}

func (f *fakeStore) GCTrackedManifests(_ context.Context, keys []string) (map[string]uuid.UUID, error) {
	f.proof.mu.Lock()
	defer f.proof.mu.Unlock()
	out := map[string]uuid.UUID{}
	for _, k := range keys {
		if id, ok := f.proof.tracked[k]; ok {
			out[k] = id
		}
	}
	return out, nil
}

func (f *fakeStore) GCRecordSweeps(_ context.Context, _ int64, sweeps []db.GCGenerationSweep) error {
	f.proof.mu.Lock()
	defer f.proof.mu.Unlock()
	f.proof.sweeps = append(f.proof.sweeps, sweeps...)
	return nil
}

// proofRound returns the record of round id.
func (e *testEnv) proofRound(id int64) db.GCRound {
	e.t.Helper()
	e.store.proof.mu.Lock()
	defer e.store.proof.mu.Unlock()
	r, ok := e.store.proof.rounds[id]
	if !ok {
		e.t.Fatalf("round %d was not recorded", id)
	}
	return *r
}

// epochHas reports whether an issued epoch names h.
func (e *testEnv) epochHas(h snapformat.Hash) bool {
	e.store.proof.mu.Lock()
	defer e.store.proof.mu.Unlock()
	for _, hashes := range e.store.proof.epochs {
		if slices.Contains(hashes, h) {
			return true
		}
	}
	return false
}

// TestRoundRecordsHowItEnded: a round that runs to its end is completed;
// every error, a held fence and a cancelled context leave it failed (with its
// kind) or skipped, never completed. Mutation control: recording
// db.GCRoundCompleted whatever the error (gc.go, round.end) turns every
// failed case red.
func TestRoundRecordsHowItEnded(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setup  func(e *testEnv) (*gc.Collector, context.Context)
		status db.GCRoundStatus
		kind   db.GCErrorKind
	}{
		{"completed", func(e *testEnv) (*gc.Collector, context.Context) {
			e.chunk("orphan")
			return e.collector(nil), e.t.Context()
		}, db.GCRoundCompleted, ""},
		{"list error", func(e *testEnv) (*gc.Collector, context.Context) {
			e.objs.failList = snapformat.ChunkPrefix
			return e.collector(nil), e.t.Context()
		}, db.GCRoundFailed, db.GCErrorList},
		{"corrupt manifest", func(e *testEnv) (*gc.Collector, context.Context) {
			key := snapformat.ManifestKey(newChain(), 0)
			if err := e.mem.PutIfAbsent(e.t.Context(), key, strings.NewReader("not a zstd frame"), 16); err != nil {
				e.t.Fatal(err)
			}
			e.liveKeys(key)
			return e.collector(nil), e.t.Context()
		}, db.GCRoundFailed, db.GCErrorRead},
		{"delete error", func(e *testEnv) (*gc.Collector, context.Context) {
			e.chunk("orphan")
			e.objs.failDelete = true
			return e.collector(nil), e.t.Context()
		}, db.GCRoundFailed, db.GCErrorDelete},
		{"live query error", func(e *testEnv) (*gc.Collector, context.Context) {
			failing := &failingLiveStore{fakeStore: e.store}
			return e.collector(func(o *gc.Options) { o.Store = failing }), e.t.Context()
		}, db.GCRoundFailed, db.GCErrorDatabase},
		{"pending timeout", func(e *testEnv) (*gc.Collector, context.Context) {
			e.chunk("orphan")
			e.store.pending = func() []db.GCInFlightGeneration {
				return []db.GCInFlightGeneration{{ID: uuid.NewV7(), SandboxID: "bx_x", DeadlineAt: time.Now().Add(time.Hour)}}
			}
			return e.collector(func(o *gc.Options) {
				o.SnapshotTimeout, o.PendingMargin = time.Millisecond, time.Millisecond
			}), e.t.Context()
		}, db.GCRoundFailed, db.GCErrorPendingTimeout},
		{"fence held", func(e *testEnv) (*gc.Collector, context.Context) {
			e.chunk("orphan")
			e.store.refuse = true
			return e.collector(nil), e.t.Context()
		}, db.GCRoundSkipped, ""},
		{"cancelled", func(e *testEnv) (*gc.Collector, context.Context) {
			e.chunk("orphan")
			ctx, cancel := context.WithCancel(e.t.Context())
			cancel()
			return e.collector(nil), ctx
		}, db.GCRoundFailed, db.GCErrorCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			c, ctx := tc.setup(e)
			e.advance(48 * time.Hour)
			sum, _ := c.Round(ctx)
			if sum.RoundID == 0 {
				t.Fatal("the round has no record")
			}
			r := e.proofRound(sum.RoundID)
			if r.Status != tc.status || r.ErrorKind != tc.kind {
				t.Fatalf("round recorded %s/%q, want %s/%q", r.Status, r.ErrorKind, tc.status, tc.kind)
			}
			if r.Status == db.GCRoundCompleted && r.LastEpoch == nil {
				t.Fatal("a completed round without its last epoch")
			}
		})
	}
}

// cutStore stops one listing quietly, as an object store may do when its
// context ends: after the first entry it cancels the round's context and
// returns without an error.
type cutStore struct {
	objstore.Store
	prefix string
	cancel context.CancelFunc
}

func (c *cutStore) List(ctx context.Context, prefix string) iter.Seq2[objstore.Info, error] {
	inner := c.Store.List(ctx, prefix)
	if prefix != c.prefix {
		return inner
	}
	return func(yield func(objstore.Info, error) bool) {
		for info, err := range inner {
			yield(info, err)
			c.cancel()
			return
		}
	}
}

// TestRoundCutListingIsNotComplete: a listing that ends quietly because the
// round's context was cut is not a complete listing; the round fails and
// nothing after the cut counts. In the "young" case nothing after the cut
// looks at the context again (every chunk listed is too young to delete, so
// no batch follows), which is where only the check at the end of the listing
// stands between a cut listing and a completed round. Mutation control:
// dropping the listEnded checks in round.run records that round completed.
func TestRoundCutListingIsNotComplete(t *testing.T) {
	for _, tc := range []struct {
		name, prefix string
		age          time.Duration
	}{
		{"manifests", snapformat.ManifestPrefix, 48 * time.Hour},
		{"chunks", snapformat.ChunkPrefix, 48 * time.Hour},
		{"chunks young", snapformat.ChunkPrefix, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			prefix := tc.prefix
			for i := range 3 {
				e.chunk(fmt.Sprintf("orphan %d", i))
				e.manifest(newChain(), 0)
			}
			e.advance(tc.age)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cut := &cutStore{Store: e.objs, prefix: prefix, cancel: cancel}
			sum, err := e.collector(func(o *gc.Options) { o.Objects = cut }).Round(ctx)
			if err == nil {
				t.Fatal("a round whose listing was cut returned no error")
			}
			if r := e.proofRound(sum.RoundID); r.Status != db.GCRoundFailed {
				t.Fatalf("round recorded %s after a cut listing", r.Status)
			}
		})
	}
}

// TestEpochBeforeDelete: every chunk a round deletes is named in an epoch
// that was issued before the object was deleted. Mutation control: deleting
// before GCIssueEpochs in sweepChunks fails the check in the delete hook.
func TestEpochBeforeDelete(t *testing.T) {
	e := newEnv(t)
	var orphans []snapformat.Hash
	for i := range 4 {
		orphans = append(orphans, e.chunk(fmt.Sprintf("orphan %d", i)))
	}
	e.advance(48 * time.Hour)
	var unnamed []string
	hooked := &deleteHookStore{Store: e.objs, before: func(key string) {
		if h, err := snapformat.ParseChunkKey(key); err == nil && !e.epochHas(h) {
			unnamed = append(unnamed, key)
		}
	}}
	sum, err := e.collector(func(o *gc.Options) { o.Objects = hooked; o.Batch = 3 }).Round(t.Context())
	if err != nil || sum.ChunksDeleted != len(orphans) {
		t.Fatalf("round = %+v, %v", sum, err)
	}
	if len(unnamed) > 0 {
		t.Fatalf("%d chunks were deleted before an epoch named them", len(unnamed))
	}
	// One epoch per batch, numbered on.
	if sum.Epochs != 2 || sum.LastEpoch != 2 {
		t.Fatalf("epochs %d, last %d; want 2 batches -> epochs 1 and 2", sum.Epochs, sum.LastEpoch)
	}
	for _, h := range orphans {
		if !e.epochHas(h) {
			t.Fatalf("chunk %x is in no epoch", h[:4])
		}
	}
}

// TestEpochIssueFailureDeletesNothing: when the epoch cannot be written the
// batch deletes nothing and the round fails.
func TestEpochIssueFailureDeletesNothing(t *testing.T) {
	e := newEnv(t)
	orphan := e.chunk("orphan")
	e.advance(48 * time.Hour)
	failing := &failingEpochStore{fakeStore: e.store}
	sum, err := e.collector(func(o *gc.Options) { o.Store = failing }).Round(t.Context())
	if !errors.Is(err, errBoom) {
		t.Fatalf("round error = %v, want the epoch error", err)
	}
	if !e.has(snapformat.ChunkKey(orphan)) {
		t.Fatal("a chunk was deleted although its epoch was not written")
	}
	if r := e.proofRound(sum.RoundID); r.Status != db.GCRoundFailed || r.ErrorKind != db.GCErrorDatabase {
		t.Fatalf("round recorded %s/%s", r.Status, r.ErrorKind)
	}
}

type failingEpochStore struct{ *fakeStore }

func (*failingEpochStore) GCIssueEpochs(context.Context, int64, []snapformat.Hash) (int64, error) {
	return 0, errBoom
}

// deleteHookStore runs before ahead of every delete.
type deleteHookStore struct {
	objstore.Store
	before func(key string)
}

func (d *deleteHookStore) Delete(ctx context.Context, key string) error {
	d.before(key)
	return d.Store.Delete(ctx, key)
}

// TestTrackedManifestStats: the round reads a tracked manifest before it
// deletes it and records, at its end, how many of its chunks stayed because a
// live manifest names them or because they are younger than the grace cut.
func TestTrackedManifestStats(t *testing.T) {
	e := newEnv(t)
	shared, gone, young := e.chunk("shared"), e.chunk("gone"), snapformat.HashChunk([]byte("young"))
	liveKey := e.manifest(newChain(), 0, shared)
	e.liveKeys(liveKey)
	deleted := e.manifest(newChain(), 3, shared, gone, young, shared)
	id := uuid.NewV7()
	e.store.proof.tracked = map[string]uuid.UUID{deleted: id}
	e.advance(48 * time.Hour)
	e.chunk("young") // written after the grace cut of the round below
	sum, err := e.collector(nil).Round(t.Context())
	if err != nil {
		t.Fatalf("round: %v", err)
	}
	if e.has(deleted) || e.has(snapformat.ChunkKey(gone)) || !e.has(snapformat.ChunkKey(shared)) || !e.has(snapformat.ChunkKey(young)) {
		t.Fatalf("round %+v deleted the wrong objects", sum)
	}
	want := []db.GCGenerationSweep{{GenerationID: id, Chunks: 3, ChunksShared: 1, ChunksYoung: 1}}
	if !slices.Equal(e.store.proof.sweeps, want) {
		t.Fatalf("sweeps %+v, want %+v", e.store.proof.sweeps, want)
	}
}

// TestRunServesDueRounds: Run starts a round as soon as a deletion is due
// for one, without waiting for its interval, and publishes its settings.
func TestRunServesDueRounds(t *testing.T) {
	e := newEnv(t)
	e.store.proof.due = true
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	c := e.collector(func(o *gc.Options) { o.Interval = 24 * time.Hour; o.CheckInterval = 5 * time.Millisecond })
	go func() { done <- c.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.store.proof.mu.Lock()
		served, published := !e.store.proof.due, len(e.store.proof.published)
		e.store.proof.mu.Unlock()
		if served && published > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Run did not serve the due round (published %d)", published)
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	e.store.proof.mu.Lock()
	defer e.store.proof.mu.Unlock()
	if got := e.store.proof.published[0]; got.Grace != 24*time.Hour || got.Interval != 24*time.Hour {
		t.Fatalf("published %+v", got)
	}
}
