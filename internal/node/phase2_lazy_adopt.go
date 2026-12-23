// Node restart during a lazy restore (D17): the NBD export lived in the
// previous node process, so an adopted QEMU still hydrating needs it served
// again, from the stored state, before its guest is trusted READY.

package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// adoptLazy continues the hydration of an adopted QEMU, before its guest is
// probed. A VM without lazy.json, or whose lazy.json says hydrated, needs
// nothing. Otherwise, in order:
//
//   - A QEMU whose root disk no longer has the lazy layer below it hydrated
//     while the node was away (blockdev-del of lazy succeeds or finds it
//     gone; QEMU refuses it while the layer is in the chain, and only a
//     completed stream drops it): the VM is marked hydrated, nothing served.
//   - Otherwise the export is served on a fresh socket bound through the
//     pinned directory (the jail's control directory, proven to be the
//     attempt's recorded inode, or the VM directory): a stale socket is
//     unlinked through the directory descriptor, anything else there (a
//     non-socket, an entry that cannot be removed) fails the adoption and is
//     never served. A jailed socket is then handed to the running attempt's
//     recorded uid on its O_PATH descriptor (the jailer does this at a
//     launch), and Allow admits only that uid.
//   - A QEMU that rerror=stop paused on the lost export (io-error) is
//     continued, and the hydration resumes: a running bbraft-stream is
//     followed, a gone or failed one restarted (vmLazy.stream).
//
// A returned error fails the adoption: the caller kills QEMU hard (D11) and
// records the VM FAILED with the error, which starts with "lazy export: ".
func (m *Manager) adoptLazy(ctx context.Context, v *vm, proc VMProcess) error {
	st, ok, err := m.store.ReadLazyState(v.id)
	if err != nil {
		return fmt.Errorf("lazy export: %w", err)
	}
	if !ok || st.Hydrated {
		return nil
	}
	client := m.lazyQMPOf(proc)
	if client == nil {
		return errors.New("lazy export: the adopted QEMU has no QMP connection")
	}
	if err := m.resumeLazy(v); err != nil {
		return fmt.Errorf("lazy export: %w", err)
	}
	lz := hydratingLazy(v)
	if lz == nil {
		return errors.New("lazy export: the stored state did not resume")
	}
	away, err := hydratedWhileAway(ctx, client)
	if err != nil {
		return fmt.Errorf("lazy export: %w", err)
	}
	if away {
		lz.complete()
		m.log.Info("node: adopted vm hydrated while the node was away", "sandbox", v.id)
		return nil
	}
	if err := m.serveAdoptedLazy(ctx, v); err != nil {
		return fmt.Errorf("lazy export: %w", err)
	}
	lz.setGone(proc.Done())
	if err := continueIOError(ctx, client, lz.exportOpened(), m.lazyReopenWait); err != nil {
		return fmt.Errorf("lazy export: %w", err)
	}
	lz.started(client)
	m.log.Info("node: adopted vm continues hydrating", "sandbox", v.id)
	return nil
}

// adoptsLazyIOError reports whether VM id may be adopted while QEMU reports
// io-error: its lazy.json exists and is not hydrated (the export it lost is
// served again by adoptLazy). An unreadable lazy.json never qualifies.
func (m *Manager) adoptsLazyIOError(id string) bool {
	st, ok, err := m.store.ReadLazyState(id)
	return err == nil && ok && !st.Hydrated
}

// hydratedWhileAway reports whether the lazy layer is out of the root
// disk's chain: a concluded bbraft-stream is dismissed first (best effort),
// then blockdev-del of lazy decides (refused: still in the chain).
func hydratedWhileAway(ctx context.Context, client lazyQMP) (bool, error) {
	job, found, err := findStreamJob(ctx, client)
	if err != nil {
		return false, err
	}
	if found && job.Status == "concluded" {
		// A failed job leaves lazy in the chain and is restarted by the
		// stream; a completed one already dropped it.
		_ = client.Execute(ctx, "job-dismiss", map[string]string{"id": streamJobID}, nil)
	}
	if err := client.Execute(ctx, "blockdev-del", map[string]string{"node-name": lazyBlockNode}, nil); err == nil {
		return true, nil
	}
	present, err := lazyNodePresent(ctx, client)
	if err != nil {
		return false, err
	}
	return !present, nil
}

// serveAdoptedLazy binds v's export for its adopted QEMU (adoptLazy).
func (m *Manager) serveAdoptedLazy(ctx context.Context, v *vm) error {
	lz := lazyOf(v)
	if lz == nil {
		return errors.New("not a lazy restore")
	}
	if m.jail == nil {
		dir, err := m.openLazyVMDir(v.id)
		if err != nil {
			return err
		}
		defer dir.Close()
		_, err = lz.listen(dir, m.lazyAllow(v))
		return err
	}
	v.mu.Lock()
	ref := v.jail
	v.mu.Unlock()
	// The durable record names the attempt's pinned control directory.
	meta, err := m.store.ReadVM(v.id)
	if err != nil {
		return err
	}
	rec, ok := m.jail.Record(v.id)
	if !ok || ref.Attempt == "" || rec.Attempt != ref.Attempt {
		return errors.New("no jail record of the adopted attempt")
	}
	if meta.Control == nil {
		return errors.New("the manifest records no control directory pin")
	}
	dir, err := m.store.OpenVMEntry(ctx, v.id, storage.ControlDirName, os.O_RDONLY|syscall.O_DIRECTORY)
	if err != nil {
		return fmt.Errorf("open control directory: %w", err)
	}
	defer dir.Close()
	var dst syscall.Stat_t
	if err := syscall.Fstat(int(dir.Fd()), &dst); err != nil {
		return fmt.Errorf("inspect control directory: %w", err)
	}
	if (storage.Identity{Dev: uint64(dst.Dev), Ino: dst.Ino}) != *meta.Control {
		return errors.New("the control directory is not the attempt's recorded inode")
	}
	// Allow admits the attempt's uid only once the socket is handed to it:
	// until then every peer is refused.
	var owned atomic.Bool
	attemptOnly := m.lazyAllow(v)
	id, err := lz.listen(dir, func(c unix.Ucred) error {
		if !owned.Load() {
			return errors.New("the export is not handed to the attempt yet")
		}
		return attemptOnly(c)
	})
	if err != nil {
		return err
	}
	if err := m.ownAdoptedLazySocket(dir, id, rec.UID); err != nil {
		// The listener closes with the vmLazy the failed adoption closes;
		// nothing was ever admitted.
		return err
	}
	owned.Store(true)
	return nil
}

// ownAdoptedLazySocket hands the socket just bound in dir (inode id) to uid,
// on an O_PATH descriptor of exactly that inode, never by name.
func (m *Manager) ownAdoptedLazySocket(dir *os.File, id jailer.LazySocketID, uid uint32) error {
	sock, err := jailer.OpenLazySocket(dir)
	if err != nil {
		return fmt.Errorf("own %s: %w", storage.LazySocketName, err)
	}
	defer sock.Close()
	if sock.Dev() != id.Dev || sock.Ino() != id.Ino {
		return fmt.Errorf("own %s: replaced after the bind", storage.LazySocketName)
	}
	chown := m.lazyChown
	if chown == nil {
		chown = func(s *jailer.LazySocket, uid uint32) error { return s.Chown(int(uid), int(uid)) }
	}
	if err := chown(sock, uid); err != nil {
		return fmt.Errorf("own %s: %w", storage.LazySocketName, err)
	}
	return nil
}

// continueIOError conts a QEMU that rerror=stop paused because the lazy
// layer's reads failed while no export served them (D17), once the export
// is back. A cont retries the failed read; past reconnect-delay QEMU's NBD
// client may not be connected yet (it reconnects on its own backoff), and
// then the read fails at once and QEMU pauses again. So the cont is sent as
// soon as QEMU has opened the export (opened), or every lazyContRetry
// meanwhile (a retried read also makes QEMU try to reconnect), until QEMU
// still runs lazyContSettle after a cont, for at most wait. Any other
// status is left alone (adoptPhase2 handled it).
func continueIOError(ctx context.Context, client lazyQMP, opened <-chan struct{}, wait time.Duration) error {
	var st struct {
		Running bool   `json:"running"`
		Status  string `json:"status"`
	}
	if err := client.Execute(ctx, "query-status", nil, &st); err != nil {
		return fmt.Errorf("query-status: %w", err)
	}
	if st.Status != "io-error" {
		return nil
	}
	if opened == nil {
		return errors.New("io-error paused with no export served")
	}
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	sleep := func(d time.Duration, early <-chan struct{}) error {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-early:
		case <-ctx.Done():
			return fmt.Errorf("cont after io-error: %w", context.Cause(ctx))
		}
		return nil
	}
	for conts := 1; ; conts++ {
		if err := client.Execute(ctx, "cont", nil, nil); err != nil {
			return fmt.Errorf("cont after io-error: %w", err)
		}
		if err := sleep(lazyContSettle, nil); err != nil {
			return err
		}
		if err := client.Execute(ctx, "query-status", nil, &st); err != nil {
			return fmt.Errorf("query-status after cont: %w", err)
		}
		if st.Running && st.Status == "running" {
			return nil
		}
		if st.Status != "io-error" {
			return fmt.Errorf("cont after io-error: status %q (running=%t)", st.Status, st.Running)
		}
		select {
		case <-deadline.C:
			reopened := false
			select {
			case <-opened:
				reopened = true
			default:
			}
			return fmt.Errorf("io-error paused: QEMU did not resume within %s (%d conts, export reopened %t)", wait, conts, reopened)
		default:
		}
		select {
		case <-opened:
			// QEMU has the export: cont again at once (its client may not
			// have taken the connection when the last read was retried).
		default:
			if err := sleep(lazyContRetry, opened); err != nil {
				return err
			}
		}
	}
}

// killAdopted stops an adopted QEMU hard (no quit, no grace): its lazy
// export could not be served (D11's rule for a VM whose disk cannot be
// read).
func killAdopted(proc VMProcess) error {
	if _, ok := proc.(killer); ok {
		return killProcess(proc)
	}
	// An adopted process has no Kill: a canceled context makes its Stop skip
	// the quit and the grace and SIGKILL through the pidfd at once.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := proc.Stop(ctx)
	if procDone(proc) {
		return nil
	}
	return err
}
