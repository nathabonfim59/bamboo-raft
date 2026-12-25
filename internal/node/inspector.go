// The snapshot inspector (Phase 7): a small jailed VM that reads one
// manifest's disk and serves its files over vsock. The node never mounts or
// parses that disk; the guest kernel does, inside the jail.
//
// An inspector is not a sandbox: it is not in Manager.vms, has no durable
// record of its own and is never adopted. The jailer's record is the only
// trace it leaves on the host, and New settles those before anything else.
//
// One goroutine (runInspector) owns each inspector from the manifest's load to
// the release of its capacity. Everything that ends one (CloseInspector, its
// idle time or lifetime, a dead QEMU, a chunk that cannot be fetched, a full
// serial log, the node's shutdown) only cancels its context with a cause; the
// goroutine then tears it down. A teardown that cannot prove the process dead
// or its jail released gives nothing back and is tried again; if the node stops
// first, the next start settles the record or refuses to start.

package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
	"uuid"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Limits of the inspector (node.proto) and of Config.InspectorsMax.
const (
	// DefaultInspectorsMax is the -node.inspectors-max default.
	DefaultInspectorsMax = 4
	// MaxInspectors is the largest Config.InspectorsMax.
	MaxInspectors = 64

	defaultInspectorIdle = 300 * time.Second
	maxInspectorIdle     = 1800 * time.Second
	inspectorLifetime    = 30 * time.Minute

	// inspectorTick is how often an inspector's expiry is checked; a failed
	// teardown is tried again every inspectorRetryTicks.
	inspectorTick       = time.Second
	inspectorRetryTicks = 10

	// inspectorLogMax bounds an inspector's serial log: room for all the
	// kernel says in a boot that fails, and 16 MiB with MaxInspectors open. It
	// is below jailer.InspectorLogBytes, the limit on what QEMU itself could
	// write to a file.
	inspectorLogMax = 256 << 10
)

// The console's buffer must hold a whole log, or it could lose the start of
// it (consoleBuffer.first); this constant is negative, and does not compile,
// otherwise.
const _ uint = 2*consoleGeneration - inspectorLogMax

// inspectorResources is what one inspector takes of the node's capacity.
var inspectorResources = resources{vcpus: qemu.InspectorVCPUs, memoryMib: qemu.InspectorMemoryMiB}

// Why an inspector ended: the causes of its context.
var (
	errInspectorClosed  = errors.New("it was closed")
	errInspectorExpired = errors.New("its time is over")
	errInspectorExited  = errors.New("its QEMU exited")
	errInspectorLogFull = errors.New("its serial log is full")
	errInspectorEnded   = errors.New("it ended")
)

// inspector is one inspector, booting until booted is set.
type inspector struct {
	id, manifestKey string
	idle            time.Duration
	cid             uint32

	// ctx is the inspector's life: calls end with it, and its cause says why.
	ctx    context.Context
	cancel context.CancelCauseFunc
	// settled is closed once the boot's result is known: ready, or failed and
	// torn down (or stuck). stuck is closed when a teardown failed: the
	// inspector keeps its capacity. gone is closed when nothing is left.
	settled, stuck, gone chan struct{}

	// Guarded by Manager.mu.
	booted   bool
	bootErr  error // the OpenInspector status of a failed boot
	image    string
	client   guestv1.InspectorClient
	expires  time.Time // whatever its calls
	idleFrom time.Time // the end of its last call, or ready
	active   int       // calls in flight

	run inspectorRun
}

// inspectorRun is what runInspector's goroutine holds on the host; only it
// touches these fields. attempt is written before anything can read it.
type inspectorRun struct {
	attempt  string // empty until scratch exists for it
	control  *os.File
	serial   *os.File // the console's once attached, which closes it
	fetcher  *lazy.Fetcher
	export   *lazyListener
	proc     *jailedProcess
	conn     *grpc.ClientConn
	released bool
	// wg holds the export's server and the watchers, which end with ctx, and
	// the console's reader and writer, which end with QEMU.
	wg sync.WaitGroup
}

func (ins *inspector) idleExpiry() time.Time { return ins.idleFrom.Add(ins.idle) }

// expiredLocked reports whether ins is past its lifetime, or idle for too
// long. Manager.mu must be held.
func (ins *inspector) expiredLocked(now time.Time) bool {
	if !ins.booted {
		return false
	}
	return now.After(ins.expires) || ins.active == 0 && now.After(ins.idleExpiry())
}

// viewLocked is the RPC view of a ready inspector. Manager.mu must be held.
func (ins *inspector) viewLocked() *nodev1.Inspector {
	return &nodev1.Inspector{
		InspectorId:         ins.id,
		ManifestKey:         ins.manifestKey,
		Image:               ins.image,
		IdleExpiresAtUnixMs: ins.idleExpiry().UnixMilli(),
		ExpiresAtUnixMs:     ins.expires.UnixMilli(),
	}
}

// inspectorsEnabled reports whether this node serves the inspector RPCs: the
// jailed launcher with its reclaimer, a chunk cache and QEMU that can serve a
// manifest lazily, and an image with the inspector's initramfs. Info reports the
// same (InfoResponse.inspector).
func (m *Manager) inspectorsEnabled() bool {
	if m.cfg.InspectorsMax == 0 || m.jail == nil || m.cfg.JailScratch == nil || !m.lazyAvailable() {
		return false
	}
	_, ok := m.inspectorBootImage(storage.Image{})
	return ok
}

// checkInspectors is the guard of every inspector RPC.
func (m *Manager) checkInspectors(rpc string) error {
	if !m.inspectorsEnabled() {
		return status.Errorf(codes.Unimplemented, "%s: this node has no inspector", rpc)
	}
	return nil
}

// inspectorBootImage returns the image whose kernel and initramfs an inspector
// over base runs: base itself, else the default image, else the first by id
// that has them. Snapshots taken on an image older than the initramfs stay
// readable that way; their disk is always read against base.
func (m *Manager) inspectorBootImage(base storage.Image) (storage.Image, bool) {
	if base.Inspector {
		return base, true
	}
	if img := m.images[m.cfg.DefaultImage]; img.Inspector {
		return img, true
	}
	for _, id := range slices.Sorted(maps.Keys(m.images)) {
		if img := m.images[id]; img.Inspector {
			return img, true
		}
	}
	return storage.Image{}, false
}

// validInspectorID: 1 to 64 characters of [A-Za-z0-9_-].
func validInspectorID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, c := range []byte(id) {
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func errInspectorID() error {
	return status.Error(codes.InvalidArgument, "inspector_id is not 1 to 64 characters of [A-Za-z0-9_-]")
}

// unknownInspector is the NOT_FOUND of an inspector the node does not hold.
func unknownInspector(id string) error {
	return inspectStatus(codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR, "inspector %s not found", id)
}

func inspectorStuck(id string) error {
	return status.Errorf(codes.Internal, "inspector %s could not be removed; the node keeps trying", id)
}

// OpenInspector implements nodev1.NodeServer.
func (m *Manager) OpenInspector(ctx context.Context, req *nodev1.OpenInspectorRequest) (*nodev1.Inspector, error) {
	if err := m.checkInspectors("OpenInspector"); err != nil {
		return nil, err
	}
	id := req.GetInspectorId()
	if !validInspectorID(id) {
		return nil, errInspectorID()
	}
	if _, _, err := snapformat.ParseManifestKey(req.GetManifestKey()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "manifest_key: %v", err)
	}
	if s := req.GetIdleSeconds(); s > uint32(maxInspectorIdle/time.Second) {
		return nil, status.Errorf(codes.InvalidArgument, "idle_seconds %d is above %d", s, maxInspectorIdle/time.Second)
	}
	for {
		ins, ending, err := m.joinInspector(req)
		if err != nil {
			return nil, err
		}
		if !ending {
			return m.waitInspector(ctx, ins)
		}
		// It is going away on its own (expired, died): once it is gone, this
		// call opens a new one.
		select {
		case <-ins.gone:
		case <-ins.stuck:
			return nil, inspectorStuck(id)
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
}

// joinInspector returns the inspector of the request, starting it when there
// is none. ending reports one that is being torn down and was not closed by
// its owner; the caller waits for it and tries again.
func (m *Manager) joinInspector(req *nodev1.OpenInspectorRequest) (ins *inspector, ending bool, err error) {
	id := req.GetInspectorId()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false, status.Error(codes.Unavailable, "node is shutting down")
	}
	if ins := m.inspectors[id]; ins != nil {
		if ins.expiredLocked(m.now()) {
			ins.cancel(errInspectorExpired)
		}
		switch {
		case ins.ctx.Err() == nil && ins.manifestKey != req.GetManifestKey():
			return nil, false, status.Errorf(codes.AlreadyExists, "inspector %s reads another manifest", id)
		case ins.ctx.Err() == nil:
			return ins, false, nil
		case errors.Is(context.Cause(ins.ctx), errInspectorClosed):
			return nil, false, status.Errorf(codes.Aborted, "inspector %s is being closed", id)
		}
		return ins, true, nil
	}
	if uint32(len(m.inspectors)) >= m.cfg.InspectorsMax {
		return nil, false, status.Errorf(codes.ResourceExhausted, "the node holds %d inspectors, at most %d", len(m.inspectors), m.cfg.InspectorsMax)
	}
	total, ok := m.reserved.add(inspectorResources)
	if !ok || !total.fits(m.capacity) {
		return nil, false, status.Error(codes.ResourceExhausted, "no room for an inspector")
	}
	cid, ok := m.allocCIDLocked()
	if !ok {
		return nil, false, status.Error(codes.ResourceExhausted, "no vsock CID is free")
	}
	idle := defaultInspectorIdle
	if s := req.GetIdleSeconds(); s > 0 {
		idle = time.Duration(s) * time.Second
	}
	ictx, cancel := context.WithCancelCause(m.ctx)
	ins = &inspector{
		id: id, manifestKey: req.GetManifestKey(), idle: idle, cid: cid,
		ctx: ictx, cancel: cancel,
		settled: make(chan struct{}), stuck: make(chan struct{}), gone: make(chan struct{}),
	}
	m.reserved = total
	if m.inspectors == nil {
		m.inspectors = map[string]*inspector{}
	}
	m.inspectors[id] = ins
	image, prefetch := req.GetImage(), slices.Clone(req.GetPrefetchChunks())
	m.wg.Go(func() { m.runInspector(ins, image, prefetch) })
	return ins, false, nil
}

// waitInspector waits for ins's boot and answers OpenInspector with it. The
// boot goes on when the caller gives up; its idle time then ends it.
func (m *Manager) waitInspector(ctx context.Context, ins *inspector) (*nodev1.Inspector, error) {
	select {
	case <-ins.settled:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ins.bootErr != nil {
		return nil, ins.bootErr
	}
	if ins.ctx.Err() != nil {
		return nil, ins.endedStatus()
	}
	if ins.active == 0 {
		ins.idleFrom = m.now()
	}
	return ins.viewLocked(), nil
}

// CloseInspector implements nodev1.NodeServer. It returns once the process,
// its jail, its scratch and its capacity are gone.
func (m *Manager) CloseInspector(ctx context.Context, req *nodev1.CloseInspectorRequest) (*nodev1.CloseInspectorResponse, error) {
	if err := m.checkInspectors("CloseInspector"); err != nil {
		return nil, err
	}
	id := req.GetInspectorId()
	if !validInspectorID(id) {
		return nil, errInspectorID()
	}
	m.mu.Lock()
	ins := m.inspectors[id]
	m.mu.Unlock()
	if ins == nil {
		return &nodev1.CloseInspectorResponse{}, nil
	}
	ins.cancel(errInspectorClosed)
	select {
	case <-ins.gone:
		return &nodev1.CloseInspectorResponse{}, nil
	case <-ins.stuck:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	select {
	case <-ins.gone: // a later try removed it
		return &nodev1.CloseInspectorResponse{}, nil
	default:
		return nil, inspectorStuck(id)
	}
}

// useInspector marks a call on a ready inspector; release ends it.
func (m *Manager) useInspector(id string) (ins *inspector, release func(), err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ins = m.inspectors[id]
	if ins == nil || !ins.booted || ins.ctx.Err() != nil {
		return nil, nil, unknownInspector(id)
	}
	if ins.expiredLocked(m.now()) {
		ins.cancel(errInspectorExpired)
		return nil, nil, unknownInspector(id)
	}
	ins.active++
	return ins, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		ins.active--
		ins.idleFrom = m.now()
	}, nil
}

// callContext is ctx, also ended by the end of the inspector.
func (ins *inspector) callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(ins.ctx, func() { cancel(context.Cause(ins.ctx)) })
	return ctx, func() {
		stop()
		cancel(nil)
	}
}

// endedStatus is what a call on a ready inspector gets once that ended,
// whatever the reason (node.proto: UNAVAILABLE).
func (ins *inspector) endedStatus() error {
	return status.Errorf(codes.Unavailable, "inspector %s was deleted: %v", ins.id, context.Cause(ins.ctx))
}

// callError is the status of a call on ins whose guest answered err:
// UNAVAILABLE when the inspector itself ended or lost its guest, the caller's
// own end, else INTERNAL. The guest's message and details stop here: a hostile
// one could put anything in them, another inspector's reasons included.
func (ins *inspector) callError(ctx context.Context, err error) error {
	switch code := status.Code(err); {
	case ins.ctx.Err() != nil:
		return ins.endedStatus()
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	case code == codes.Unavailable:
		return status.Errorf(codes.Unavailable, "inspector %s lost its guest", ins.id)
	default:
		return status.Errorf(codes.Internal, "inspector %s: its guest failed the call (%s)", ins.id, code)
	}
}

// inspectorStatus is the OpenInspector status of a boot that ended with err.
func (m *Manager) inspectorStatus(ins *inspector, err error) error {
	if ins.ctx.Err() != nil {
		err = context.Cause(ins.ctx)
	}
	switch {
	case errors.Is(err, errInspectorClosed):
		return status.Errorf(codes.Aborted, "inspector %s was closed while booting", ins.id)
	case m.ctx.Err() != nil:
		return status.Error(codes.Unavailable, "node is shutting down")
	}
	if re, ok := errors.AsType[*restoreError](err); ok {
		return status.Errorf(re.code, "inspector %s: %v", ins.id, re.err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "inspector %s did not boot in %s: %v", ins.id, m.cfg.BootTimeout, err)
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Errorf(codes.Internal, "inspector %s: %v", ins.id, err)
}

// inspectorPeriod is how often expiry is checked.
func (m *Manager) inspectorPeriod() time.Duration {
	if m.cfg.inspectorTick > 0 {
		return m.cfg.inspectorTick
	}
	return inspectorTick
}

// runInspector owns ins: it boots it, watches its time and tears it down.
func (m *Manager) runInspector(ins *inspector, image string, prefetch []uint32) {
	start := m.now()
	err := m.bootInspector(ins, image, prefetch)
	m.mu.Lock()
	if err == nil && ins.ctx.Err() != nil {
		err = context.Cause(ins.ctx)
	}
	booted := err == nil
	if booted {
		now := m.now()
		ins.booted, ins.idleFrom, ins.expires = true, now, now.Add(inspectorLifetime)
	} else {
		ins.bootErr = m.inspectorStatus(ins, err)
	}
	m.mu.Unlock()
	if booted {
		m.log.Info("node: inspector ready", "inspector", ins.id, "manifest", ins.manifestKey, "image", ins.image,
			"attempt", ins.run.attempt, "duration", m.now().Sub(start))
		close(ins.settled)
		m.watchInspector(ins)
	} else {
		m.log.Warn("node: inspector did not boot", "inspector", ins.id, "manifest", ins.manifestKey, "error", err)
	}
	ins.cancel(errInspectorEnded) // keeps an earlier cause
	for first := true; ; first = false {
		err := m.teardownInspector(ins)
		if err == nil {
			break
		}
		m.log.Error("node: inspector not removed; its capacity stays held", "inspector", ins.id, "attempt", ins.run.attempt, "error", err)
		if first {
			if !booted {
				close(ins.settled)
				booted = true
			}
			close(ins.stuck)
		}
		if m.ctx.Err() != nil {
			// The jail record stays: the next start settles it or refuses.
			return
		}
		select {
		case <-m.ctx.Done():
		case <-time.After(inspectorRetryTicks * m.inspectorPeriod()):
		}
	}
	m.mu.Lock()
	delete(m.inspectors, ins.id)
	m.reserved.vcpus = subClamp(m.reserved.vcpus, inspectorResources.vcpus)
	m.reserved.memoryMib = subClamp(m.reserved.memoryMib, inspectorResources.memoryMib)
	m.mu.Unlock()
	if !booted {
		close(ins.settled)
	}
	close(ins.gone)
	m.log.Info("node: inspector gone", "inspector", ins.id, "attempt", ins.run.attempt, "reason", context.Cause(ins.ctx))
}

// watchInspector returns when ins ended, ending it itself once its time is
// over.
func (m *Manager) watchInspector(ins *inspector) {
	tick := time.NewTicker(m.inspectorPeriod())
	defer tick.Stop()
	for {
		select {
		case <-ins.ctx.Done():
			return
		case <-tick.C:
		}
		m.mu.Lock()
		expired := ins.expiredLocked(m.now())
		m.mu.Unlock()
		if expired {
			ins.cancel(errInspectorExpired)
			return
		}
	}
}

// bootInspector loads the manifest, starts the jailed QEMU over it and waits
// for the guest. What it opened stays in ins.run, also when it fails:
// teardownInspector gives it back.
func (m *Manager) bootInspector(ins *inspector, image string, prefetch []uint32) error {
	ctx, cancel := context.WithTimeout(ins.ctx, m.cfg.BootTimeout)
	defer cancel()
	src, err := m.loadRestore(ctx, &nodev1.CreateVMRequest{FromManifest: ins.manifestKey, Image: image})
	if err != nil {
		return err
	}
	if err := checkLazyRequest(&nodev1.CreateVMRequest{PrefetchChunks: prefetch}, src.manifest); err != nil {
		return err
	}
	m.mu.Lock()
	ins.image = src.image.ID
	m.mu.Unlock()
	boot, ok := m.inspectorBootImage(src.image)
	if !ok {
		return status.Errorf(codes.FailedPrecondition, "no image on this node has %s", storage.InspectorArtifact)
	}
	if err := m.launchInspector(ctx, ins, src, boot); err != nil {
		return err
	}
	r := &ins.run
	r.wg.Go(func() { m.prefetchInspector(ins.ctx, src.manifest, prefetch) })
	if r.conn, err = m.dialer.Dial(ctx, ins.cid); err != nil {
		return fmt.Errorf("dial guest: %w", err)
	}
	if _, err := m.pingGuest(ctx, guestv1.NewGuestClient(r.conn)); err != nil {
		return fmt.Errorf("guest did not answer: %w", err)
	}
	m.mu.Lock()
	ins.client = guestv1.NewInspectorClient(r.conn)
	m.mu.Unlock()
	return nil
}

// launchInspector serves src's disk on a socket in fresh scratch and starts
// the jailed QEMU that reads it, over src's own image with boot's kernel and
// initramfs.
func (m *Manager) launchInspector(ctx context.Context, ins *inspector, src *restoreSource, boot storage.Image) (err error) {
	r := &ins.run
	limits, err := jailLimits(storage.Resources{VCPUs: inspectorResources.vcpus, MemoryMiB: inspectorResources.memoryMib}, m.cfg.JailIO)
	if err != nil {
		return err
	}
	cpu, err := m.jailLaunchConfig(storage.VMMeta{}, nil).CPU()
	if err != nil {
		return err
	}
	pins, err := storage.PinInspector(src.image, boot)
	if err != nil {
		return err
	}
	defer pins.Close()
	vsock, err := m.openJailVsock()
	if err != nil {
		return fmt.Errorf("open vhost-vsock: %w", err)
	}
	defer vsock.Close()

	r.attempt = uuid.NewV7().String()
	if r.control, r.serial, err = m.cfg.JailScratch.InspectorScratch(ctx, r.attempt); err != nil {
		return err
	}
	if r.fetcher, err = lazy.NewFetcher(lazy.FetcherOptions{
		Manifest:  src.manifest,
		Getter:    lazyChunkGetter{m},
		Parallel:  m.cfg.LazyFetchParallel,
		Readahead: lazy.ReadaheadForCache(m.cfg.ChunkCacheBytes),
		FailAfter: m.cfg.LazyFetchTimeout,
		OnFail:    func(e snapformat.Entry, err error) { ins.cancel(chunkError(e, err)) },
		Log:       m.log,
	}); err != nil {
		return err
	}
	// The fetcher is never started: that would copy the whole disk in the
	// background. An inspector reads what the guest asks for.
	img, err := lazy.NewImage(src.manifest, r.fetcher)
	if err != nil {
		return err
	}
	var socket jailer.LazySocketID
	if r.export, socket, err = startLazyExport(ins.ctx, &r.wg, r.control, inspectorExport{ins, img}, m.inspectorAllow(r.attempt), m.log); err != nil {
		return err
	}

	id := jailer.InspectorID(r.attempt)
	stderr := &jailTail{}
	run, err := m.jail.StartInspector(ctx, jailer.InspectorSpec{
		Attempt: r.attempt, Binary: m.cfg.JailBinary, CPU: cpu.String(), CID: ins.cid,
		ReconnectSeconds: m.cfg.LazyReconnectSeconds,
		Kernel:           pins.Kernel, Initramfs: pins.Initramfs, Base: pins.Base, Vsock: vsock,
		ControlDir: r.control, SerialLog: r.serial, LazySocket: socket,
		Limits: limits, Stdout: io.Discard, Stderr: stderr,
	})
	if run == nil {
		if err == nil {
			err = errors.New("no child and no error")
		}
		return fmt.Errorf("jail: %w", err)
	}
	proc := newJailedProcess(id, jailer.Ref{SandboxID: id, Attempt: r.attempt}, run, m.log, stderr)
	r.proc = proc
	r.wg.Go(func() {
		select {
		case <-proc.Done():
			ins.cancel(errors.Join(errInspectorExited, proc.Err()))
		case <-ins.ctx.Done():
		}
	})
	if err != nil {
		return fmt.Errorf("jail: %w", err)
	}
	dial := m.jailDial
	if dial == nil {
		dial = dialJailQMP
	}
	client, err := dial(ctx, filepath.Join(r.control.Name(), qemu.QMPFilename), run.PID(), proc.done)
	if err != nil {
		return err
	}
	if client != nil {
		proc.setClient(client)
		r.wg.Go(func() { drainQMPClient(client) }) // ends with the client, closed by the teardown
	}
	if err := m.attachInspectorConsole(ctx, ins); err != nil {
		return fmt.Errorf("attach the console: %w", err)
	}
	return nil
}

// inspectorExport is the disk an inspector reads. A read that fails ends the
// inspector and is never answered, so the guest cannot take an outage for a
// damaged file system and report files as missing.
type inspectorExport struct {
	ins *inspector
	img *lazy.Image
}

func (e inspectorExport) Size() uint64 { return e.img.Size() }

func (e inspectorExport) ReadAt(ctx context.Context, p []byte, off uint64) error {
	err := e.img.ReadAt(ctx, p, off)
	if err != nil && ctx.Err() == nil {
		e.ins.cancel(fmt.Errorf("read the snapshot: %w", err)) // keeps OnFail's cause
		<-ctx.Done()
	}
	return err
}

// inspectorAllow is the export's peer check: only the uid the jailer gave this
// very attempt.
func (m *Manager) inspectorAllow(attempt string) func(unix.Ucred) error {
	return func(c unix.Ucred) error {
		rec, ok := m.jail.Record(jailer.InspectorID(attempt))
		switch {
		case !ok || rec.Attempt != attempt:
			return errors.New("no jail record for this inspector")
		case c.Uid != rec.UID:
			return fmt.Errorf("peer uid %d is not attempt %s's uid %d", c.Uid, attempt, rec.UID)
		}
		return nil
	}
}

// attachInspectorConsole attaches the console of an inspector's QEMU like a
// sandbox's (console.go), to the attempt's serial log. The guest runs already:
// what it wrote before is lost. The log keeps the first inspectorLogMax bytes,
// and a guest that writes more ends its inspector: it has nothing to say that a
// reader needs, and it is hostile or broken.
//
// The reader does not end with ins.ctx, which a full log cancels. It drains the
// console until QEMU is gone, so the guest never waits for the node, and the
// teardown waits for it only after that.
func (m *Manager) attachInspectorConsole(ctx context.Context, ins *inspector) error {
	r := &ins.run
	client := r.proc.QMP()
	connect := m.consoleConnect
	if connect == nil {
		if client == nil {
			return nil // a test's process without QMP; a real launch always has it
		}
		connect = connectConsole
	}
	rec, ok := m.jail.Record(jailer.InspectorID(r.attempt))
	if !ok || rec.Attempt != r.attempt {
		return errors.New("no jail record for this inspector")
	}
	t := consoleTarget{
		path: filepath.Join(r.control.Name(), qemu.SerialSocketFilename),
		pid:  r.proc.PID(), uid: rec.UID, gone: r.proc.Done(),
	}
	if client != nil {
		t.qmp = client
	}
	dialCtx, cancel := context.WithTimeout(ctx, consoleAttachTimeout)
	defer cancel()
	src, err := connect(dialCtx, t)
	if err != nil {
		return err
	}
	c := newConsole(m.log.With("inspector", ins.id), t, connect)
	c.keepFirst(inspectorLogMax, func() { ins.cancel(errInspectorLogFull) })
	log := newConsoleLog(r.serial, nil, inspectorLogMax)
	r.serial = nil // the writer closes it
	r.wg.Go(func() { c.drain(m.ctx, src) })
	r.wg.Go(func() { c.write(log, nil) })
	return nil
}

// prefetchInspector brings the listed chunks into the chunk cache, at most a
// quarter of it so that they cannot evict one another. It is a hint: a
// failure is left to the guest's own read.
func (m *Manager) prefetchInspector(ctx context.Context, man *snapformat.Manifest, list []uint32) {
	list = list[:min(int64(len(list)), m.cfg.ChunkCacheBytes/4/snapformat.ChunkSize)]
	work := make(chan snapformat.Entry)
	var wg sync.WaitGroup
	for range min(m.cfg.LazyFetchParallel, len(list)) {
		wg.Go(func() {
			var buf []byte
			for e := range work {
				data, err := lazyChunkGetter{m}.Get(ctx, e.Hash, buf)
				if err != nil {
					m.log.Debug("node: inspector prefetch", "chunk", e.Index, "error", err)
					continue
				}
				buf = data
			}
		})
	}
feed:
	for _, i := range list {
		e, ok := man.Lookup(uint64(i))
		if !ok || e.Zero {
			continue
		}
		select {
		case work <- e:
		case <-ctx.Done():
			break feed
		}
	}
	close(work)
	wg.Wait()
}

// teardownInspector gives back everything in ins.run. ins.ctx has ended. Every
// step is done once; after an error it is called again and goes on where it
// stopped. The capacity is the caller's to release, only after nil.
func (m *Manager) teardownInspector(ins *inspector) error {
	r := &ins.run
	if r.conn != nil {
		if err := r.conn.Close(); err != nil {
			m.log.Warn("node: close inspector guest connection", "inspector", ins.id, "error", err)
		}
		r.conn = nil
	}
	// Nothing in an inspector is worth a graceful stop.
	if r.proc != nil && !r.proc.exited() {
		killErr := r.proc.kill()
		wait := time.NewTimer(m.cleanupWait())
		defer wait.Stop()
		select {
		case <-r.proc.done:
		case <-wait.C:
			return errors.Join(fmt.Errorf("process %d is not proven dead", r.proc.PID()), killErr)
		}
	}
	if r.proc != nil {
		if err := r.proc.Close(); err != nil {
			m.log.Debug("node: close inspector QMP connection", "inspector", ins.id, "error", err)
		}
	}
	if r.export != nil {
		r.export.close(true)
		r.export = nil
	}
	if r.fetcher != nil {
		r.fetcher.Close()
		r.fetcher = nil
	}
	r.wg.Wait()
	if r.attempt != "" && !r.released {
		if err := m.releaseInspectorJail(r); err != nil {
			return err
		}
		r.released = true
	}
	for _, f := range []**os.File{&r.control, &r.serial} {
		if *f != nil {
			if err := (*f).Close(); err != nil {
				m.log.Warn("node: close inspector scratch", "inspector", ins.id, "error", err)
			}
			*f = nil
		}
	}
	return nil
}

// releaseInspectorJail releases the attempt's jail, whose reclaim removes the
// scratch; without a jail record it removes the scratch itself.
func (m *Manager) releaseInspectorJail(r *inspectorRun) error {
	ctx, cancel := context.WithTimeout(context.Background(), jailSettleTimeout)
	defer cancel()
	err := errJailHandleClosed
	if r.proc != nil {
		err = r.proc.releaseJail(ctx)
	}
	if !errors.Is(err, errJailHandleClosed) {
		return err
	}
	if rec, ok := m.jail.Record(jailer.InspectorID(r.attempt)); ok {
		return m.jail.ReleaseAttempt(ctx, rec.Ref())
	}
	return m.cfg.JailScratch.RemoveInspectorScratch(ctx, r.attempt)
}

// settleInspectors deletes every inspector an earlier node process left: its
// jail by the jailer's proofs, then scratch no record names. One that cannot be
// proven gone still uses memory and a vsock CID nobody accounts for, so the
// node refuses to start, as for a VM jail without a record.
func settleInspectors(ctx context.Context, jail jailRunner, scratch *JailReclaimer) error {
	report, err := jail.SettleInspectors(ctx)
	if err != nil {
		return fmt.Errorf("node: settle inspectors: %w", err)
	}
	if len(report.Retained) > 0 {
		ref := report.Retained[0]
		return fmt.Errorf("node: retained inspector jail reservation %s attempt %s could not be released (%d in all); resolve it before starting",
			ref.SandboxID, ref.Attempt, len(report.Retained))
	}
	if scratch == nil {
		return nil
	}
	return scratch.SweepInspectorScratch(ctx)
}
