// Phase 2b lazy restore (decisions D1, D5-D9, D11): a CreateVM
// from_manifest that is not eager, on a node that supports it
// (Manager.lazyAvailable), boots at once over the chain
//
//	base  ←  lazy  ←  rootdisk
//
// where lazy is a synthetic read-only qcow2 (lazy.Image) the node serves
// over NBD on a per-VM unix socket from the source manifest: a chunk is
// fetched from the object store when the guest first reads it, the rest in
// the background (lazy.Fetcher). The guest's first reads are recorded for
// a read-order window (lazy.Recorder); when the window ends, block-stream
// copies the manifest's chunks into rootdisk and drops lazy: the VM is
// hydrated. Every per-VM piece lives in a vmLazy.

package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/node/nbd"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Lazy restore defaults (Config) and fixed names.
const (
	// DefaultLazyFetchParallel is Config.LazyFetchParallel's default.
	DefaultLazyFetchParallel = 8
	// DefaultLazyFetchTimeout is Config.LazyFetchTimeout's default.
	DefaultLazyFetchTimeout = 2 * time.Minute
	// DefaultReadOrderWindow is the -node.read-order-window default.
	DefaultReadOrderWindow = 30 * time.Second
	// DefaultLazyReconnectSeconds is Config.LazyReconnectSeconds's default.
	DefaultLazyReconnectSeconds = 60
	// lazyReopenWait bounds how long an adoption tries to resume a QEMU
	// paused on io-error: past its reconnect-delay, QEMU's NBD client must
	// first connect to the export again.
	lazyReopenWait = 45 * time.Second
	// lazyContSettle is how long an adoption lets a cont from io-error run
	// before it checks that QEMU did not pause again.
	lazyContSettle = 250 * time.Millisecond
	// lazyContRetry is how often an adoption conts a QEMU paused on io-error
	// that has not opened the export yet.
	lazyContRetry = time.Second
	// MinLazyChunkCacheBytes is the smallest chunk cache lazy restore runs
	// with (D5): a smaller cache restores eagerly.
	MinLazyChunkCacheBytes = 1 << 30

	// lazyExportName is the NBD export the lazy layer opens (qemu.LazyBacking).
	lazyExportName = "lazy"
	// lazyBlockNode is the lazy layer's block node.
	lazyBlockNode = "lazy"
	// streamJobID is the hydration's block-stream job.
	streamJobID = "bbraft-stream"
	// lazyBaseNode is the base image's block node, the stream's base.
	lazyBaseNode = "base"

	lazyPersistInterval = time.Second
	streamPollInterval  = time.Second
	streamBackoffMin    = time.Second
	streamBackoffMax    = 30 * time.Second
)

// errLazyClosed ends a vmLazy (delete, failure, shutdown).
var errLazyClosed = errors.New("node: lazy restore closed")

// lazyAvailable reports whether CreateVM from_manifest restores lazily here
// (D15, Info.lazy_restore): an object store and a chunk cache of at least
// MinLazyChunkCacheBytes, and a QEMU known to pass both the Phase 2 and the
// lazy capability gates. An unknown gate restores eagerly.
func (m *Manager) lazyAvailable() bool {
	if m.cfg.Store == nil || m.chunks == nil || m.cfg.ChunkCacheBytes < MinLazyChunkCacheBytes {
		return false
	}
	s, known := m.phase2Support()
	return known && s.Available() && s.LazyAvailable()
}

// checkLazyRequest validates CreateVM's prefetch_chunks and eager exactly as
// nodefake does (D16). man is the loaded manifest, nil without
// from_manifest. It runs before any reservation or record exists.
func checkLazyRequest(req *nodev1.CreateVMRequest, man *snapformat.Manifest) error {
	pf := req.GetPrefetchChunks()
	if man == nil {
		if len(pf) > 0 {
			return status.Error(codes.InvalidArgument, "prefetch_chunks needs from_manifest")
		}
		if req.GetEager() {
			return status.Error(codes.InvalidArgument, "eager needs from_manifest")
		}
		return nil
	}
	if len(pf) > lazy.MaxPrefetch {
		return status.Errorf(codes.InvalidArgument, "prefetch_chunks has %d entries, at most %d", len(pf), lazy.MaxPrefetch)
	}
	seen := make(map[uint32]bool, len(pf))
	for _, i := range pf {
		if _, ok := man.Lookup(uint64(i)); !ok {
			return status.Errorf(codes.InvalidArgument, "prefetch_chunks: %d is not an entry of the manifest", i)
		}
		if seen[i] {
			return status.Errorf(codes.InvalidArgument, "prefetch_chunks: %d repeats", i)
		}
		seen[i] = true
	}
	return nil
}

// lazyQMP is the QMP surface hydration needs (qmp.Client); tests inject a
// scripted one.
type lazyQMP interface {
	Execute(ctx context.Context, command string, args, result any) error
}

// lazyOptions configures newVMLazy. Every callback runs with no vmLazy lock
// held.
type lazyOptions struct {
	ID          string
	ManifestKey string
	Manifest    *snapformat.Manifest
	Prefetch    []uint32
	// BackingName is the overlay's stored backing file name, block-stream's
	// backing-file.
	BackingName string
	Getter      lazy.Getter
	Parallel    int
	Readahead   int
	FailAfter   time.Duration
	// Window is the read-order window from the first cont; 0 records
	// nothing and streams at once.
	Window time.Duration
	// Resume is the stored state of a hydration that continues (resumeLazy):
	// its fetched set and read order are kept and the recording is final (a
	// stop, fence, crash or node restart ended it, D6), so the stream starts
	// at the first cont. nil: a fresh restore.
	Resume *lazy.State
	// Persist writes lazy.json (serialized by the vmLazy).
	Persist func(*lazy.State) error
	// Hydrated records the hydration in the VM record.
	Hydrated func(atUnixMs int64)
	// Failed runs once, on the vmLazy's own goroutine, when the fetcher gave
	// up on a chunk (D11): it stops QEMU hard. err is "hydration: chunk
	// <i>: <cause>".
	Failed func(err error)
	Now    func() time.Time
	Log    *slog.Logger
	// Parent bounds every goroutine (the manager's lifetime).
	Parent context.Context
}

// vmLazy is one lazily restored VM's export, fetcher, recorder and
// hydration. It is created at the create's boot before the first launch,
// stored once in vm.lazy and kept after hydration (it reports the final
// read order).
//
// Goroutines, all in wg and ended by close: the NBD server (from listen),
// the persister (lazy.json at most once per lazyPersistInterval), the fail
// goroutine (waits for the fetcher's OnFail) and the hydrator (from
// started: read-order window, then block-stream). The fetcher's own
// background workers end with fetcher.Close.
//
// Lock order: Manager.mu → vm.mu → vmLazy.mu → the fetcher's and
// recorder's internal locks. No vmLazy method takes vm.mu or Manager.mu,
// and none does I/O with mu held.
type vmLazy struct {
	o       lazyOptions
	total   uint64 // data entries (chunks_total)
	img     *lazy.Image
	fetcher *lazy.Fetcher
	rec     *lazy.Recorder

	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
	gate   streamGate // rootdisk's owner: the stream or a snapshot cut

	persistMu sync.Mutex    // serializes Persist
	dirty     chan struct{} // 1-buffered: the fetched set changed
	failCh    chan struct{} // closed when the fetcher gave up
	failOnce  sync.Once

	mu    sync.Mutex
	exp   *lazyListener
	gone  <-chan struct{} // the current QEMU's Done; nil before launch
	began bool
	// hydratedAt is set when the hydration completed, so every state written
	// from then on says so; hydrated only once it is recorded, which is when
	// anyone may read the VM as hydrated.
	hydratedAt int64
	hydrated   bool
	failErr    error
	abortBoot  context.CancelCauseFunc // the create's boot wait while it runs
}

// newVMLazy builds the lazy layer of o.Manifest. Nothing runs until listen
// and started.
func newVMLazy(o lazyOptions) (*vmLazy, error) {
	if o.Persist == nil || o.Hydrated == nil || o.Failed == nil || o.Parent == nil {
		return nil, errors.New("node: lazy restore needs persist, hydrated and failed callbacks and a parent context")
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
	}
	if o.Window < 0 {
		return nil, fmt.Errorf("node: negative read-order window %s", o.Window)
	}
	lz := &vmLazy{
		o:      o,
		total:  dataEntries(o.Manifest),
		dirty:  make(chan struct{}, 1),
		failCh: make(chan struct{}),
	}
	var initial []uint32
	var fetched *lazy.Bitset
	final := o.Window == 0
	if o.Resume != nil {
		if o.Resume.Hydrated {
			return nil, errors.New("node: lazy restore resumed from a hydrated state")
		}
		initial, fetched, final = o.Resume.ReadOrder, o.Resume.Fetched, true
	}
	rec, err := lazy.NewRecorder(o.Manifest, o.Window, initial, final)
	if err != nil {
		return nil, err
	}
	lz.rec = rec
	lz.fetcher, err = lazy.NewFetcher(lazy.FetcherOptions{
		Manifest:  o.Manifest,
		Getter:    o.Getter,
		Prefetch:  o.Prefetch,
		Fetched:   fetched,
		Recorder:  rec,
		Parallel:  o.Parallel,
		Readahead: o.Readahead,
		FailAfter: o.FailAfter,
		OnFail:    lz.onFail,
		OnFetched: lz.markDirty,
		Log:       o.Log,
	})
	if err != nil {
		return nil, err
	}
	lz.img, err = lazy.NewImage(o.Manifest, lz.fetcher)
	if err != nil {
		lz.fetcher.Close()
		return nil, err
	}
	lz.ctx, lz.cancel = context.WithCancelCause(o.Parent)
	lz.wg.Go(lz.persister)
	lz.wg.Go(func() {
		select {
		case <-lz.failCh:
		case <-lz.ctx.Done():
			return
		}
		lz.o.Failed(lz.failure())
	})
	return lz, nil
}

// state is the durable State now.
func (lz *vmLazy) state() *lazy.State {
	lz.mu.Lock()
	at := lz.hydratedAt
	lz.mu.Unlock()
	hydrated := at != 0
	order, final := lz.rec.Order()
	return &lazy.State{
		Version:          lazy.StateVersion,
		ManifestKey:      lz.o.ManifestKey,
		Prefetch:         slices.Clone(lz.o.Prefetch),
		ReadOrder:        order,
		ReadOrderFinal:   final || hydrated,
		Fetched:          lz.fetcher.Fetched(),
		Hydrated:         hydrated,
		HydratedAtUnixMs: at,
	}
}

// persist writes the current state. A failure is logged: the in-memory
// state stays authoritative for this process and the next write retries.
func (lz *vmLazy) persist() error {
	lz.persistMu.Lock()
	defer lz.persistMu.Unlock()
	err := lz.o.Persist(lz.state())
	if err != nil {
		lz.o.Log.Warn("node: persist lazy restore state", "sandbox", lz.o.ID, "error", err)
	}
	return err
}

// markDirty is the fetcher's OnFetched.
func (lz *vmLazy) markDirty() {
	select {
	case lz.dirty <- struct{}{}:
	default:
	}
}

// persister writes lazy.json after fetched-set changes, at most once per
// lazyPersistInterval (transitions write directly).
func (lz *vmLazy) persister() {
	for {
		select {
		case <-lz.ctx.Done():
			return
		case <-lz.dirty:
		}
		lz.persist()
		t := time.NewTimer(lazyPersistInterval)
		select {
		case <-lz.ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// onFail is the fetcher's OnFail: it only records the failure and wakes the
// fail goroutine (it runs inside a demand read, which must not stop QEMU
// itself).
func (lz *vmLazy) onFail(e snapformat.Entry, err error) {
	lz.mu.Lock()
	if lz.failErr == nil {
		lz.failErr = fmt.Errorf("hydration: chunk %d: %w", e.Index, err)
	}
	abort := lz.abortBoot
	lz.mu.Unlock()
	if abort != nil {
		abort(lz.failure())
	}
	lz.failOnce.Do(func() { close(lz.failCh) })
}

// failure is the store failure that failed this VM, nil if none.
func (lz *vmLazy) failure() error {
	lz.mu.Lock()
	defer lz.mu.Unlock()
	return lz.failErr
}

// setAbortBoot registers (or, with nil, clears) the create boot's cancel: a
// store failure during the boot ends its wait for the guest at once.
func (lz *vmLazy) setAbortBoot(abort context.CancelCauseFunc) {
	lz.mu.Lock()
	lz.abortBoot = abort
	failed := lz.failErr
	lz.mu.Unlock()
	if abort != nil && failed != nil {
		abort(failed)
	}
}

// setGone records the launched QEMU's Done channel: a failed read is
// answered only once it is closed.
func (lz *vmLazy) setGone(gone <-chan struct{}) {
	lz.mu.Lock()
	lz.gone = gone
	lz.mu.Unlock()
}

// isHydrated reports whether the stream completed.
func (lz *vmLazy) isHydrated() bool {
	lz.mu.Lock()
	defer lz.mu.Unlock()
	return lz.hydrated
}

// hydration is the VM's Hydration now. hydrated is read before the order:
// it is set only after the recorder is final, so a hydrated observation
// always carries the final order.
func (lz *vmLazy) hydration() *nodev1.Hydration {
	lz.mu.Lock()
	hydrated, at := lz.hydrated, lz.hydratedAt
	lz.mu.Unlock()
	order, final := lz.rec.Order()
	h := &nodev1.Hydration{ChunksTotal: lz.total, ReadOrder: order, ReadOrderFinal: final}
	if hydrated {
		h.Hydrated, h.HydratedAtUnixMs, h.ChunksDone, h.ReadOrderFinal = true, at, lz.total, true
		return h
	}
	h.ChunksDone = min(lz.fetcher.Done(), lz.total)
	return h
}

// listen starts the export on a fresh socket in dir (D3), before a QEMU
// launch: the previous listener, if any, is closed and its socket removed
// first. dir is the pinned directory the socket lives in (the jail's
// control directory, or the VM directory in user mode); allow must check
// the peer's credentials. It returns the new socket's inode, which the
// jailed launch hands to the jailer (LaunchSpec.LazySocket).
func (lz *vmLazy) listen(dir *os.File, allow func(unix.Ucred) error) (jailer.LazySocketID, error) {
	lz.mu.Lock()
	old := lz.exp
	lz.exp = nil
	lz.mu.Unlock()
	if old != nil {
		old.close(true)
	}
	exp, id, err := startLazyExport(lz.ctx, &lz.wg, dir, lazyExport{lz}, allow, lz.o.Log)
	if err != nil {
		return jailer.LazySocketID{}, err
	}
	lz.mu.Lock()
	lz.exp = exp
	lz.mu.Unlock()
	return id, nil
}

// exportOpened returns a channel closed once a client has opened the current
// export (nil: no export is served).
func (lz *vmLazy) exportOpened() <-chan struct{} {
	lz.mu.Lock()
	defer lz.mu.Unlock()
	if lz.exp == nil {
		return nil
	}
	return lz.exp.opened
}

// started runs at the first cont: the read-order window begins, the
// background copy starts and the hydrator waits for the window's end.
// client is the VM's QMP connection (nil for a test process without one:
// nothing streams).
func (lz *vmLazy) started(client lazyQMP) {
	lz.mu.Lock()
	if lz.began || lz.ctx.Err() != nil {
		lz.mu.Unlock()
		return
	}
	lz.began = true
	lz.mu.Unlock()
	lz.rec.Begin()
	lz.fetcher.Start(lz.ctx)
	lz.wg.Go(func() { lz.hydrate(client) })
}

// hydrate ends the read-order window and runs block-stream until it
// completes, restarting a failed job with backoff (D8) while the VM runs.
func (lz *vmLazy) hydrate(client lazyQMP) {
	window := time.NewTimer(lz.o.Window)
	select {
	case <-lz.rec.Final():
	case <-window.C:
	case <-lz.ctx.Done():
		window.Stop()
		return
	}
	window.Stop()
	lz.rec.Finish()
	lz.persist()
	if client == nil {
		return
	}
	backoff := streamBackoffMin
	for {
		done, err := lz.hydrateStep(client)
		if done {
			return
		}
		if errors.Is(err, errStreamPaused) {
			continue
		}
		if lz.ctx.Err() != nil || lz.failure() != nil {
			return
		}
		lz.o.Log.Warn("node: hydration stream failed; restarting", "sandbox", lz.o.ID, "retry_in", backoff, "error", err)
		t := time.NewTimer(backoff)
		select {
		case <-lz.ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		backoff = min(2*backoff, streamBackoffMax)
	}
}

// streamJob is one query-block-jobs entry.
type streamJob struct {
	Device string `json:"device"`
	Offset uint64 `json:"offset"`
	Len    uint64 `json:"len"`
	Status string `json:"status"`
	Error  string `json:"error"`
}

// findStreamJob returns bbraft-stream from query-block-jobs.
func findStreamJob(ctx context.Context, client lazyQMP) (streamJob, bool, error) {
	var jobs []streamJob
	if err := client.Execute(ctx, "query-block-jobs", nil, &jobs); err != nil {
		return streamJob{}, false, fmt.Errorf("query-block-jobs: %w", err)
	}
	i := slices.IndexFunc(jobs, func(j streamJob) bool { return j.Device == streamJobID })
	if i < 0 {
		return streamJob{}, false, nil
	}
	return jobs[i], true, nil
}

// lazyNodePresent reports whether the lazy block node is still in the graph.
func lazyNodePresent(ctx context.Context, client lazyQMP) (bool, error) {
	var nodes []struct {
		NodeName string `json:"node-name"`
	}
	if err := client.Execute(ctx, "query-named-block-nodes", map[string]bool{"flat": true}, &nodes); err != nil {
		return false, fmt.Errorf("query-named-block-nodes: %w", err)
	}
	return slices.ContainsFunc(nodes, func(n struct {
		NodeName string `json:"node-name"`
	}) bool {
		return n.NodeName == lazyBlockNode
	}), nil
}

// stream runs one bbraft-stream job to its end: nil when it completed and
// the lazy node is deleted (dropLazyNode). A job left running (by an earlier attempt) is
// followed instead of starting a second one; a concluded one is dismissed.
// While it runs, the job's offset releases the fetcher's readahead slots of
// the chunks it passed (a chunk the guest overwrote is never read through
// the export).
func (lz *vmLazy) stream(client lazyQMP) error {
	ctx := lz.ctx
	job, found, err := findStreamJob(ctx, client)
	if err != nil {
		return err
	}
	if found && job.Status == "concluded" {
		if err := client.Execute(ctx, "job-dismiss", map[string]string{"id": streamJobID}, nil); err != nil {
			return fmt.Errorf("job-dismiss %s: %w", streamJobID, err)
		}
		found = false
	}
	if !found {
		if err := client.Execute(ctx, "block-stream", map[string]any{
			"job-id":       streamJobID,
			"device":       qemu.RootDiskNode,
			"base-node":    lazyBaseNode,
			"backing-file": lz.o.BackingName,
			"on-error":     "report",
			"auto-dismiss": false,
		}, nil); err != nil {
			return fmt.Errorf("block-stream: %w", err)
		}
	}
	tick := time.NewTicker(streamPollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-lz.pauseWanted():
			return errStreamPaused
		case <-tick.C:
		}
		job, found, err := findStreamJob(ctx, client)
		if err != nil {
			return err
		}
		if !found {
			// Dismissed by someone else: only the graph tells how it ended.
			return dropLazyNode(ctx, client)
		}
		lz.fetcher.StreamPassed(job.Offset / snapformat.ChunkSize)
		if job.Status != "concluded" {
			continue
		}
		if err := client.Execute(ctx, "job-dismiss", map[string]string{"id": streamJobID}, nil); err != nil {
			lz.o.Log.Warn("node: dismiss stream job", "sandbox", lz.o.ID, "error", err)
		}
		if job.Error != "" {
			return fmt.Errorf("stream job: %s", job.Error)
		}
		return dropLazyNode(ctx, client)
	}
}

// dropLazyNode removes the lazy layer after a stream job ended. A node
// created by -blockdev belongs to the monitor and stays in the graph (with
// its NBD connection to the export) after the stream drops it from
// rootdisk's chain, so its presence proves nothing; blockdev-del does: QEMU
// refuses it while rootdisk still uses the node. A node already gone was
// removed by an earlier attempt.
func dropLazyNode(ctx context.Context, client lazyQMP) error {
	err := client.Execute(ctx, "blockdev-del", map[string]string{"node-name": lazyBlockNode}, nil)
	if err == nil {
		return nil
	}
	present, perr := lazyNodePresent(ctx, client)
	switch {
	case perr != nil:
		return errors.Join(fmt.Errorf("blockdev-del %s: %w", lazyBlockNode, err), perr)
	case present:
		return fmt.Errorf("stream job ended with the lazy layer still in place: blockdev-del %s: %w", lazyBlockNode, err)
	}
	return nil
}

// complete records the hydration (D8): the recording ends, the export
// closes, lazy.json and then the VM record say hydrated, and only then does
// the VM read hydrated: a node that died before the records were written
// comes back hydrating, and hydrated must never go back to false. The
// fetcher stops last. Later launches render the 2a graph.
func (lz *vmLazy) complete() {
	at := lz.o.Now().UnixMilli()
	lz.rec.Finish()
	// The export goes first (QEMU dropped the lazy node already), so a VM
	// that reads hydrated never still has its socket.
	lz.mu.Lock()
	exp := lz.exp
	lz.exp = nil
	lz.mu.Unlock()
	if exp != nil {
		exp.close(true)
	}
	lz.mu.Lock()
	lz.hydratedAt = at
	lz.mu.Unlock()
	lz.persist()
	lz.o.Hydrated(at)
	lz.mu.Lock()
	lz.hydrated = true
	lz.mu.Unlock()
	lz.fetcher.Close()
	lz.o.Log.Info("node: vm hydrated", "sandbox", lz.o.ID, "manifest", lz.o.ManifestKey, "chunks", lz.total)
}

// close ends the lazy restore: the hydrator, the export (its socket is
// unlinked), the fetcher (demand reads get ErrClosed) and every goroutine.
// Callers run it only once QEMU is gone (delete, failure), or with keep set
// when the hydration pauses (StopVM, a fence, an aborted start, node
// shutdown): the recording ends (D6) and the state is persisted once more
// for the next launch or node process, which continue it from a fresh
// vmLazy (resumeLazy). Idempotent; never called with vm.mu held.
func (lz *vmLazy) close(keep bool) {
	lz.cancel(errLazyClosed)
	lz.mu.Lock()
	exp := lz.exp
	lz.exp = nil
	lz.mu.Unlock()
	if exp != nil {
		exp.close(true)
	}
	lz.fetcher.Close()
	lz.wg.Wait()
	if keep {
		lz.rec.Finish()
		lz.persist()
	}
}

// lazyExport is the nbd.Export of a vmLazy: the lazy image, with failed
// reads held until QEMU is gone (D11), so a failure never reaches a guest
// that still runs.
type lazyExport struct{ lz *vmLazy }

func (e lazyExport) Size() uint64 { return e.lz.img.Size() }

func (e lazyExport) ReadAt(ctx context.Context, p []byte, off uint64) error {
	err := e.lz.img.ReadAt(ctx, p, off)
	if err != nil {
		e.lz.holdFailedRead(ctx)
	}
	return err
}

// holdFailedRead waits until QEMU is gone, the lazy restore ends or the
// connection closes.
func (lz *vmLazy) holdFailedRead(ctx context.Context) {
	lz.mu.Lock()
	gone := lz.gone
	lz.mu.Unlock()
	select {
	case <-gone:
	case <-lz.ctx.Done():
	case <-ctx.Done():
	}
}

// lazyListener is one running export.
type lazyListener struct {
	dir    *os.File // a duplicate of the socket's directory, closed by close
	id     jailer.LazySocketID
	cancel context.CancelFunc
	done   chan struct{}
	// opened is closed when a client first completes the handshake: QEMU
	// has the export open.
	opened     chan struct{}
	openedOnce sync.Once
}

// startLazyExport binds a fresh unix socket named storage.LazySocketName in
// dir and serves exp read-only on it as the "lazy" export until close or
// ctx ends. allow checks every peer's credentials and is required: an
// export without a peer check is refused.
//
// The directory may be writable by a VM uid (the jail's control
// directory), so every step goes through dir's descriptor, never a host
// path resolved again: an existing entry at the name must be a socket and
// is unlinked (anything else, or one that cannot be removed, fails and
// nothing is served); the bind goes through /proc/self/fd/<dir>; the new
// entry is then opened O_PATH without following links, checked to be a
// socket owned by the node, made mode 0600 through that same descriptor
// and its inode returned. No VM process can write the directory while this
// runs (a launch's QEMU does not exist yet and earlier ones are proven
// gone), and until the chmod the umask-derived mode never lets another uid
// connect beyond what allow refuses anyway. The server goroutine is
// tracked in wg.
func startLazyExport(ctx context.Context, wg *sync.WaitGroup, dir *os.File, exp nbd.Export, allow func(unix.Ucred) error, log *slog.Logger) (*lazyListener, jailer.LazySocketID, error) {
	var none jailer.LazySocketID
	if allow == nil {
		return nil, none, errors.New("node: lazy export without a peer credential check")
	}
	if dir == nil {
		return nil, none, errors.New("node: lazy export without its directory")
	}
	name := storage.LazySocketName
	dfd := int(dir.Fd())
	var st unix.Stat_t
	switch err := unix.Fstatat(dfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); {
	case err == nil:
		if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
			return nil, none, fmt.Errorf("node: lazy export: %s exists and is not a socket", name)
		}
		if err := unix.Unlinkat(dfd, name, 0); err != nil {
			return nil, none, fmt.Errorf("node: lazy export: remove stale %s: %w", name, err)
		}
	case !errors.Is(err, unix.ENOENT):
		return nil, none, fmt.Errorf("node: lazy export: inspect %s: %w", name, err)
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: fmt.Sprintf("/proc/self/fd/%d/%s", dfd, name), Net: "unix"})
	if err != nil {
		return nil, none, fmt.Errorf("node: lazy export: listen: %w", err)
	}
	ln.SetUnlinkOnClose(false)
	id, err := sealLazySocket(dfd, name)
	if err != nil {
		ln.Close()
		unlinkLazySocket(dfd, name, id)
		return nil, none, err
	}
	keep, err := unix.Dup(dfd)
	if err != nil {
		ln.Close()
		unlinkLazySocket(dfd, name, id)
		return nil, none, fmt.Errorf("node: lazy export: keep directory: %w", err)
	}
	unix.CloseOnExec(keep)
	sctx, cancel := context.WithCancel(ctx)
	l := &lazyListener{dir: os.NewFile(uintptr(keep), dir.Name()), id: id, cancel: cancel, done: make(chan struct{}), opened: make(chan struct{})}
	onOpen := func() { l.openedOnce.Do(func() { close(l.opened) }) }
	wg.Go(func() {
		defer close(l.done)
		if err := nbd.Serve(sctx, ln, exp, nbd.ServerOptions{Name: lazyExportName, Allow: allow, OnOpen: onOpen, Log: log}); err != nil {
			log.Warn("node: lazy export stopped", "dir", dir.Name(), "error", err)
		}
	})
	return l, id, nil
}

// sealLazySocket opens the just bound socket O_PATH, requires a socket
// owned by the node, sets mode 0600 on that very inode and returns its
// identity.
func sealLazySocket(dfd int, name string) (jailer.LazySocketID, error) {
	var none jailer.LazySocketID
	pfd, err := unix.Openat(dfd, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return none, fmt.Errorf("node: lazy export: open bound %s: %w", name, err)
	}
	defer unix.Close(pfd)
	var st unix.Stat_t
	if err := unix.Fstat(pfd, &st); err != nil {
		return none, fmt.Errorf("node: lazy export: inspect bound %s: %w", name, err)
	}
	id := jailer.LazySocketID{Dev: uint64(st.Dev), Ino: st.Ino}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Uid != uint32(os.Geteuid()) {
		return none, fmt.Errorf("node: lazy export: %s is not the node's socket", name)
	}
	// The classic fchmodat (flags 0: no fchmodat2, AT_EMPTY_PATH or
	// AT_SYMLINK_NOFOLLOW, so any kernel) on the O_PATH descriptor's
	// /proc/self/fd magic link follows it to exactly that inode.
	if err := unix.Fchmodat(unix.AT_FDCWD, fmt.Sprintf("/proc/self/fd/%d", pfd), 0o600, 0); err != nil {
		return none, fmt.Errorf("node: lazy export: chmod %s: %w", name, err)
	}
	if err := unix.Fstat(pfd, &st); err != nil {
		return none, fmt.Errorf("node: lazy export: inspect sealed %s: %w", name, err)
	}
	if st.Mode&0o7777 != 0o600 {
		return none, fmt.Errorf("node: lazy export: %s has mode %#o after chmod, want 0600", name, st.Mode&0o7777)
	}
	return id, nil
}

// unlinkLazySocket removes name from the directory dfd only while it still
// is the socket id.
func unlinkLazySocket(dfd int, name string, id jailer.LazySocketID) {
	var st unix.Stat_t
	if err := unix.Fstatat(dfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return
	}
	if st.Mode&unix.S_IFMT == unix.S_IFSOCK && uint64(st.Dev) == id.Dev && st.Ino == id.Ino {
		unix.Unlinkat(dfd, name, 0)
	}
}

// close stops the server, waits for it and, with unlink, removes the socket
// (if the name still holds it).
func (l *lazyListener) close(unlink bool) {
	l.cancel()
	<-l.done
	if unlink {
		unlinkLazySocket(int(l.dir.Fd()), storage.LazySocketName, l.id)
	}
	l.dir.Close()
}

// lazyChunkGetter reads chunks through the node's chunk cache.
type lazyChunkGetter struct{ m *Manager }

func (g lazyChunkGetter) Get(ctx context.Context, h snapformat.Hash, dst []byte) ([]byte, error) {
	return g.m.chunks.Get(ctx, snapshotStore{g.m.cfg.Store}, h, dst)
}
