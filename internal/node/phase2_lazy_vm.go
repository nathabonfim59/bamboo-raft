// The manager's side of a lazy restore: building a VM's vmLazy at its
// create, the export's socket and peer check at launch, the store-failure
// stop (D11) and the cleanup hooks.

package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// prepareLazy runs a lazy create's durable steps after the overlay exists
// and before any launch (D9): lazy-manifest (the source bytes) and lazy.json
// (State v1: the key, the prefetch list, nothing fetched), then the source
// as the VM's last manifest, so its first snapshot is incremental over it.
// It then attaches the VM's vmLazy.
func (m *Manager) prepareLazy(v *vm, img storage.Image) error {
	src := v.restore
	lz, err := newVMLazy(m.lazyOptionsFor(v, src.manifestKey, src.manifest, src.prefetch, img.ID, nil))
	if err != nil {
		return err
	}
	if err := m.writeLazyFiles(v.id, lz, src); err != nil {
		lz.close(false)
		return err
	}
	v.mu.Lock()
	v.lazy = lz
	v.mu.Unlock()
	return nil
}

// lazyOptionsFor is the vmLazy configuration of v over manifest man (stored
// under key) on image; resume is the stored state of a continued hydration,
// nil at the create.
func (m *Manager) lazyOptionsFor(v *vm, key string, man *snapformat.Manifest, prefetch []uint32, image string, resume *lazy.State) lazyOptions {
	return lazyOptions{
		ID:          v.id,
		ManifestKey: key,
		Manifest:    man,
		Prefetch:    prefetch,
		BackingName: m.store.OverlayBackingName(image),
		Getter:      lazyChunkGetter{m},
		Parallel:    m.cfg.LazyFetchParallel,
		Readahead:   lazy.ReadaheadForCache(m.cfg.ChunkCacheBytes),
		FailAfter:   m.cfg.LazyFetchTimeout,
		Window:      m.cfg.ReadOrderWindow,
		Resume:      resume,
		Persist:     func(st *lazy.State) error { return m.store.WriteLazyState(v.id, st) },
		Hydrated:    func(at int64) { m.commitHydrated(v, at) },
		Failed:      func(err error) { m.failHydration(v, err) },
		Now:         m.now,
		Log:         m.log,
		Parent:      m.ctx,
	}
}

// resumeLazy prepares the continuation of v's hydration before a launch
// (StartVM, a stopped snapshot's maintenance launch) or an adoption: when
// v's lazy.json exists and is not hydrated, a fresh vmLazy is built from the
// stored source manifest (lazy-manifest, re-validated against its key) and
// state (State.Check): the prefetch list, the fetched set and the read
// order, whose recording is final, so the stream starts at the first cont.
// It replaces v's earlier vmLazy, which is closed first (a closed vmLazy
// cannot be reopened). A hydrated or absent state attaches nothing: the VM
// runs the 2a graph. Nothing listens or streams until the launch (listenLazy,
// lazyStarted). Never called with vm.mu held.
func (m *Manager) resumeLazy(v *vm) error {
	if old := lazyOf(v); old != nil && !old.isHydrated() {
		// Its last state reaches the disk before it is read back below.
		old.close(true)
	}
	st, ok, err := m.store.ReadLazyState(v.id)
	if err != nil {
		return fmt.Errorf("lazy restore: %w", err)
	}
	if !ok || st.Hydrated {
		return nil
	}
	if m.cfg.Store == nil || m.chunks == nil {
		return errors.New("lazy restore: the node has no object store to hydrate from")
	}
	raw, err := m.store.LazyManifest(v.id)
	if err != nil {
		return fmt.Errorf("lazy restore: source manifest: %w", err)
	}
	man, err := lazy.DecodeSourceManifest(raw, st.ManifestKey)
	if err != nil {
		return fmt.Errorf("lazy restore: %w", err)
	}
	if err := st.Check(man); err != nil {
		return fmt.Errorf("lazy restore: %w", err)
	}
	v.mu.Lock()
	image := v.meta.Image
	v.mu.Unlock()
	lz, err := newVMLazy(m.lazyOptionsFor(v, st.ManifestKey, man, st.Prefetch, image, st))
	if err != nil {
		return fmt.Errorf("lazy restore: %w", err)
	}
	v.mu.Lock()
	v.lazy = lz
	v.mu.Unlock()
	return nil
}

func (m *Manager) writeLazyFiles(id string, lz *vmLazy, src *restoreSource) error {
	if err := m.store.WriteLazyManifest(id, src.encoded); err != nil {
		return fmt.Errorf("record source manifest: %w", err)
	}
	if err := lz.persist(); err != nil {
		return fmt.Errorf("record lazy state: %w", err)
	}
	if err := m.store.SetLastManifest(id, src.manifestKey, src.encoded); err != nil {
		return fmt.Errorf("record last manifest %s: %w", src.manifestKey, err)
	}
	return nil
}

// lazyOf returns v's lazy restore, nil for any other VM.
func lazyOf(v *vm) *vmLazy {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.lazy
}

// hydratingLazy returns v's lazy restore while it is not hydrated.
func hydratingLazy(v *vm) *vmLazy {
	if lz := lazyOf(v); lz != nil && !lz.isHydrated() {
		return lz
	}
	return nil
}

// lazySocketPath is the host path of v's export socket: the jail's control
// directory (qemu.JailLazyPath inside the chroot), or the VM directory.
func (m *Manager) lazySocketPath(id string) string {
	if m.jail != nil {
		return filepath.Join(m.store.VMDir(id), storage.ControlDirName, storage.LazySocketName)
	}
	return filepath.Join(m.store.VMDir(id), storage.LazySocketName)
}

// lazyAllow is the export's peer check (D3): a jailed VM's QEMU runs as
// THIS VM's current jail attempt's uid, read from the jailer's record of v
// on every connection (the uid exists only once the jailer started the
// attempt; the record must be the attempt v holds, so another VM's or an
// older attempt's uid is refused); an unjailed one as the node's own uid.
func (m *Manager) lazyAllow(v *vm) func(unix.Ucred) error {
	if m.jail == nil {
		uid := uint32(os.Getuid())
		return func(c unix.Ucred) error {
			if c.Uid != uid {
				return fmt.Errorf("peer uid %d is not the node's uid %d", c.Uid, uid)
			}
			return nil
		}
	}
	return func(c unix.Ucred) error {
		v.mu.Lock()
		ref := v.jail
		v.mu.Unlock()
		rec, ok := m.jail.Record(v.id)
		switch {
		case !ok || ref.Attempt == "" || rec.Attempt != ref.Attempt:
			return errors.New("no current jail attempt for this sandbox")
		case c.Uid != rec.UID:
			return fmt.Errorf("peer uid %d is not attempt %s's uid %d", c.Uid, rec.Attempt, rec.UID)
		}
		return nil
	}
}

// applyLazy gives cfg the lazy layer (D4) when v is a lazy restore that is
// not hydrated, and reports whether it did; a hydrated or non-lazy VM keeps
// the 2a graph. The jailed graph connects to qemu.JailLazyPath; the
// user-mode one to the VM directory's socket over an explicit base.
func (m *Manager) applyLazy(v *vm, cfg *qemu.Config) bool {
	if hydratingLazy(v) == nil {
		return false
	}
	cfg.Lazy = &qemu.LazyBacking{ReconnectSeconds: m.cfg.LazyReconnectSeconds}
	if m.jail == nil {
		v.mu.Lock()
		image := v.meta.Image
		v.mu.Unlock()
		cfg.Lazy.SocketPath = m.lazySocketPath(v.id)
		cfg.BasePath = m.store.OverlayBackingName(image)
	}
	return true
}

// listenLazy binds v's export on a fresh socket in dir before every launch
// of its QEMU and returns the socket's inode. dir is the pinned jail
// control directory, or nil in user mode (the VM directory, which only the
// node's uid can write, is opened here).
func (m *Manager) listenLazy(v *vm, dir *os.File) (jailer.LazySocketID, error) {
	lz := lazyOf(v)
	if lz == nil {
		return jailer.LazySocketID{}, errors.New("lazy export: not a lazy restore")
	}
	if dir == nil {
		d, err := m.openLazyVMDir(v.id)
		if err != nil {
			return jailer.LazySocketID{}, fmt.Errorf("lazy export: %w", err)
		}
		defer d.Close()
		dir = d
	}
	id, err := lz.listen(dir, m.lazyAllow(v))
	if err != nil {
		return jailer.LazySocketID{}, fmt.Errorf("lazy export: %w", err)
	}
	return id, nil
}

// openLazyVMDir opens the VM directory, the user-mode socket's directory
// (only the node's uid can write it).
func (m *Manager) openLazyVMDir(id string) (*os.File, error) {
	d, err := os.OpenFile(m.store.VMDir(id), os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open vm directory: %w", err)
	}
	return d, nil
}

// lazyQMPOf is the QMP connection hydration drives (nil without one).
func (m *Manager) lazyQMPOf(proc VMProcess) lazyQMP {
	if m.lazyQMP != nil {
		return m.lazyQMP(proc)
	}
	if c := qmpOf(proc); c != nil {
		return c
	}
	return nil
}

// lazyStarted runs after a launch's first cont. At the create the fresh
// bitmap is trusted over the source manifest (startGuest's bitmap step
// created it and marked a full scan); a StartVM keeps the 2a bitmap rules.
// The recording window (none for a resumed hydration) and the background
// copy begin.
func (m *Manager) lazyStarted(v *vm, proc VMProcess) error {
	lz := hydratingLazy(v)
	if lz == nil {
		return nil
	}
	v.mu.Lock()
	create := !v.startKeep
	v.mu.Unlock()
	if create {
		// Only now, after the bitmap exists: the disk equals the source
		// manifest plus what bbraft-dirty records from here on.
		if err := m.store.ClearFullScanNext(v.id); err != nil {
			return fmt.Errorf("clear full scan next: %w", err)
		}
	}
	lz.started(m.lazyQMPOf(proc))
	return nil
}

// commitHydrated records the hydration time in vm.json and the record.
func (m *Manager) commitHydrated(v *vm, at int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.deleting {
		return
	}
	if err := m.store.CommitHydrated(v.id, at); err != nil {
		m.log.Warn("node: record hydration time", "sandbox", v.id, "error", err)
		return
	}
	if v.meta.HydratedAtUnixMs == 0 {
		v.meta.HydratedAtUnixMs = at
	}
}

// killer is a process that can be killed without QMP quit.
type killer interface{ Kill(context.Context) error }

// failHydration stops a VM whose chunk fetch gave up (D11), on the vmLazy's
// fail goroutine: its QEMU is killed hard and waited out; the exit watcher
// (or the boot's failure path) then makes the record FAILED with err as its
// error and keeps the disk. The failing NBD reads are answered only once
// QEMU is gone (lazyExport).
func (m *Manager) failHydration(v *vm, err error) {
	m.log.Error("node: hydration failed; stopping the vm", "sandbox", v.id, "error", err)
	v.mu.Lock()
	proc := v.process
	v.mu.Unlock()
	if proc == nil {
		// Not launched yet: the boot, aborted with err, never starts it.
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(m.ctx), maintTeardownTimeout)
	defer cancel()
	var kerr error
	if k, ok := proc.(killer); ok {
		kerr = k.Kill(ctx)
	} else {
		kerr = proc.Stop(ctx)
	}
	if kerr != nil {
		m.log.Warn("node: kill vm after hydration failure", "sandbox", v.id, "error", kerr)
	}
	lz := lazyOf(v)
	select {
	case <-proc.Done():
	case <-lz.ctx.Done():
	}
}

// lazyFailure is the store failure of v's lazy restore, nil if none.
func lazyFailure(v *vm) error {
	if lz := lazyOf(v); lz != nil {
		return lz.failure()
	}
	return nil
}

// closeLazy ends v's lazy restore once its QEMU is gone (delete, failure);
// keep pauses it instead (StopVM, a fence, a failed or aborted start, a
// crash, shutdown): the recording ends and the state is persisted for the
// next launch or node process. The socket goes either way. It never runs
// with vm.mu or Manager.mu held.
func (m *Manager) closeLazy(v *vm, keep bool) {
	if lz := lazyOf(v); lz != nil {
		lz.close(keep)
	}
}

// Ranges of the lazy restore settings (the bbraft-node flags).
const (
	// MaxLazyFetchParallel is the largest Config.LazyFetchParallel.
	MaxLazyFetchParallel = 64
	// MinLazyFetchTimeout is the smallest -node.lazy-fetch-timeout.
	MinLazyFetchTimeout = 10 * time.Second
	// MaxLazyFetchTimeout is the largest Config.LazyFetchTimeout.
	MaxLazyFetchTimeout = time.Hour
	// MaxReadOrderWindow is the largest Config.ReadOrderWindow.
	MaxReadOrderWindow = 10 * time.Minute
	// MaxLazyReconnectSeconds is the largest Config.LazyReconnectSeconds.
	MaxLazyReconnectSeconds = 3600
)

// normalizeLazyConfig applies the lazy restore defaults and checks ranges.
func normalizeLazyConfig(cfg *Config) error {
	if cfg.LazyFetchParallel == 0 {
		cfg.LazyFetchParallel = DefaultLazyFetchParallel
	}
	if cfg.LazyFetchTimeout == 0 {
		cfg.LazyFetchTimeout = DefaultLazyFetchTimeout
	}
	if cfg.LazyReconnectSeconds == 0 {
		cfg.LazyReconnectSeconds = DefaultLazyReconnectSeconds
	}
	switch {
	case cfg.LazyFetchParallel < 1 || cfg.LazyFetchParallel > MaxLazyFetchParallel:
		return fmt.Errorf("node: LazyFetchParallel %d is outside 1..%d", cfg.LazyFetchParallel, MaxLazyFetchParallel)
	case cfg.LazyFetchTimeout < 0 || cfg.LazyFetchTimeout > MaxLazyFetchTimeout:
		return fmt.Errorf("node: LazyFetchTimeout %s is outside 0..%s", cfg.LazyFetchTimeout, MaxLazyFetchTimeout)
	case cfg.ReadOrderWindow < 0 || cfg.ReadOrderWindow > MaxReadOrderWindow:
		return fmt.Errorf("node: ReadOrderWindow %s is outside 0..%s", cfg.ReadOrderWindow, MaxReadOrderWindow)
	case cfg.LazyReconnectSeconds > MaxLazyReconnectSeconds:
		return fmt.Errorf("node: LazyReconnectSeconds %d is outside 1..%d", cfg.LazyReconnectSeconds, MaxLazyReconnectSeconds)
	}
	return nil
}
