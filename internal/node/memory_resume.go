package node

// A memory resume: StartVM with memory (node.proto: StartVM, "Memory
// snapshots"; design §3 and D1).
//
// The snapshot is single use. The boot worker of a StartVM decides once,
// before anything launches (takeMemory), whether this boot resumes:
//
//  1. The file is opened (O_RDONLY|O_NOFOLLOW) and its header read without
//     the key (memsnap.ReadHeader). The checks that need no key compare it
//     with the record, the request and the node: "missing" (no such
//     snapshot, or no file), "version" (key_id, QEMU, CPU model, machine
//     type, format), "resources" (vCPUs, memory, disk), "epoch" (the disk
//     booted since), "corrupt" (a header that names another snapshot or is
//     cut). A refusal closes the file and erases the snapshot (file and
//     record), and the VM boots its disk. A StartVM without memory erases a
//     snapshot the VM holds the same way, without a reason.
//  2. The launch intent of the resume raises the disk epoch, sets
//     RestoredMemory, writes the loading mark and drops the memory record,
//     in one manifest write (storage.WriteResumeLaunchIntent). From here on
//     the snapshot can't load again: its record is gone and its epoch is old.
//  3. QEMU starts paused with "-incoming defer": it boots nothing.
//  4. The file is unlinked and the memory directory synced, before the first
//     byte is loaded; the open descriptor keeps the data (loadMemory).
//  5. The helper (memhelper ModeLoad) decrypts the open file into a pipe
//     whose read end QEMU got by getfd; QMP migrate-incoming fd:. Both the
//     helper's OK and the incoming migration's `completed` are needed: a
//     helper that refused the file is "corrupt", anything else "load_failed".
//  6. The dirty bitmap is made healthy as after a disk boot's paused launch
//     (ensureVMBitmap: it covers every write from here on), then QMP cont.
//  7. The guest's Resumed (finishResume): node time, 32 fresh bytes, the new
//     network and the hostname. It is never retried: any error is "guest".
//  8. The loading mark goes (storage.CommitResumed), the suspended journals
//     are unmarked, so the session's follower goes on from each journal's
//     end, and the VM becomes READY like any boot.
//
// The loading mark goes after Resumed, not right after cont: between cont and
// Resumed the guest still has its old clock and address, and only a guest
// that finished Resumed may be adopted by a restarted node.
//
// Any refusal after step 2 kills QEMU, tears its jail and network down as a
// failed boot does (discardResume), ends the suspended journals LOST
// (truncated), and boots the disk in the same call: a normal boot whose
// launch intent raises the epoch again and sets RestoredDisk.
//
// The restart rule (D1): a restarted node that finds a VM with a loading
// mark, or with a saving mark (a suspend that never finished: the mark is
// written before the guest prepares), kills
// its QEMU, never adopts or continues it, and leaves the VM STOPPED without
// memory, refused "interrupted" or "save_failed" (memoryRestartRefusal;
// settleAdoptedMemory for a live QEMU, settleStoppedMemory for one gone).

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The VM.memory_refused values of a StartVM and of the node by itself
// (node.proto: VM.memory_refused).
const (
	refusedMissing     = "missing"
	refusedResources   = "resources"
	refusedVersion     = "version"
	refusedEpoch       = "epoch"
	refusedCorrupt     = "corrupt"
	refusedLoadFailed  = "load_failed"
	refusedInterrupted = "interrupted"
)

const (
	// loadFDName is the name QEMU gets the load's descriptor under.
	loadFDName = "bbraft-memory-in"
	// loadBase and loadPerGiB bound the whole load, as saveBase and
	// savePerGiB the save.
	loadBase   = time.Minute
	loadPerGiB = 4 * time.Second
	// resumeGuestBound bounds what follows the cont of a memory resume: the
	// dial and Ping of the guest agent and its Resumed (a clock, a reseed, an
	// address change, a thaw). From the cont on the guest's PrepareSuspend
	// lease runs again: suspendLease (3 min) less what the suspend's drain
	// (at most outputDrainBound) and RSS wait (at most 30 s) used, so at
	// least about 2 min are left. A guest that has not finished Resumed by
	// then would be thawed by its own watchdog with the old clock and
	// address; 30 s keeps well inside that, and a miss is the usual refusal
	// (QEMU killed, disk boot, "guest").
	resumeGuestBound = 30 * time.Second
	// resumeSeedLen is ResumedRequest.random_seed's size.
	resumeSeedLen = 32
)

// memoryMutations each remove one rule of D1, for the mutation runs of the
// KVM kill tests (TestKVMMemoryUnlinkBeforeLoad, TestKVMMemoryRestartRule):
// with a rule removed its test must fail. They live in an unexported Config
// field that only a test sets; production leaves both false
// (TestMemoryMutationsOffInProduction).
type memoryMutations struct {
	// keepFileUntilReady unlinks the snapshot's file only once the guest
	// finished its resume, instead of before the first byte is loaded.
	keepFileUntilReady bool
	// adoptLoading lets a restarted node adopt a VM with a loading mark like
	// any other, instead of killing its QEMU.
	adoptLoading bool
}

// memoryLoad is a memory resume that passed the checks without the key: the
// open file (positioned at its start) and what the resume needs from the
// record and the request. The file is owned by the load: loadMemory hands it
// to the helper, which closes it; every other path closes it with close.
type memoryLoad struct {
	mk   *nodev1.MemoryKey
	rec  storage.MemoryRecord
	file *os.File
	// unlinked: the snapshot's file is gone from the VM's directory (D1's
	// unlink ran). Until then a load that ends removes it (releaseLoad).
	unlinked bool
}

// close closes the file, if the helper did not take it.
func (l *memoryLoad) close() {
	if l != nil && l.file != nil {
		_ = l.file.Close() // read-only: nothing to flush
		l.file = nil
	}
}

// removeStrayMemory removes memory files of a VM that holds no record.
func (m *Manager) removeStrayMemory(v *vm) {
	n, err := m.store.RemoveMemoryFiles(v.id, "")
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return // the VM is being deleted
		}
		m.log.Error("node: remove a memory file without a record", "sandbox", v.id, "error", err)
		return
	}
	if n > 0 {
		m.log.Warn("node: removed memory files without a record", "sandbox", v.id, "files", n)
	}
}

// releaseLoad ends a load this boot no longer uses: it closes the file and,
// when the file was never unlinked (the boot failed or fell back before the
// load began), removes the VM's memory files. The launch intent already
// dropped the record, so nothing else would: no encrypted RAM stays behind
// without a record.
func (m *Manager) releaseLoad(v *vm, load *memoryLoad) {
	if load == nil {
		return
	}
	load.close()
	if load.unlinked {
		return
	}
	load.unlinked = true
	if _, err := m.store.RemoveMemoryFiles(v.id, ""); err != nil && !errors.Is(err, fs.ErrNotExist) {
		m.log.Error("node: resume: remove the unused memory file", "sandbox", v.id, "error", err)
	}
}

// resumeFacts is what resumePrecheck compares: the snapshot's header and
// record, the request, the VM and the node.
type resumeFacts struct {
	hdr       memsnap.Header
	rec       storage.MemoryRecord
	mk        *nodev1.MemoryKey
	sandboxID string
	res       storage.Resources // the boot's resources
	epoch     uint64            // vm.json's disk epoch
	nodeKeyID string
	qemu      string
	cpuModel  string
	machine   string
}

// resumePrecheck returns why a snapshot can't be loaded, from what is known
// without the key, or "" to load it.
func resumePrecheck(f resumeFacts) string {
	h := f.hdr
	switch {
	case h.SandboxID != f.sandboxID || h.MemoryID != f.mk.GetMemoryId() || h.MemoryID != f.rec.MemoryID:
		// Another snapshot's file under this name: it can't be ours.
		return refusedCorrupt
	case f.mk.GetKeyId() != f.nodeKeyID || h.KeyID != f.nodeKeyID,
		h.QEMUVersion != f.qemu, h.CPUModel != f.cpuModel, h.Machine != f.machine:
		return refusedVersion
	case h.VCPUs != int(f.res.VCPUs) || h.MemoryMiB != int(f.res.MemoryMiB) || h.DiskGiB != int(f.res.DiskGiB):
		return refusedResources
	case h.DiskEpoch != f.epoch || f.rec.DiskEpoch != f.epoch:
		return refusedEpoch
	}
	return ""
}

// guestMachine is the machine type every guest boot of this node uses.
func (m *Manager) guestMachine() string {
	return qemu.Config{Machine: m.cfg.Machine}.EffectiveMachine()
}

// takeMemory decides, in a StartVM's boot worker before the launch, whether
// this boot resumes from memory (steps 1 above). It returns the load, or nil
// for a boot of the disk; then the snapshot the VM held, if any, is erased and
// a refusal recorded.
func (m *Manager) takeMemory(v *vm) *memoryLoad {
	v.mu.Lock()
	mk := v.startMemory
	v.startMemory = nil
	rec := v.meta.Memory
	res := v.meta.Resources
	v.mu.Unlock()
	if !m.memoryEnabled() {
		return nil
	}
	switch {
	case mk == nil:
		// Without memory: the disk boots and the snapshot is erased. The
		// latest refusal stays what it was (nothing was refused).
		if rec != nil {
			m.eraseForBoot(v, "")
		} else {
			// A file without a record (a cut step left it) is erased too.
			m.removeStrayMemory(v)
		}
		return nil
	case rec == nil || rec.MemoryID != mk.GetMemoryId():
		m.eraseForBoot(v, refusedMissing)
		return nil
	}
	f, err := m.store.OpenMemoryFile(v.id, rec.MemoryID)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			m.log.Error("node: resume: open the memory file", "sandbox", v.id, "memory_id", rec.MemoryID, "error", err)
		}
		m.eraseForBoot(v, refusedMissing)
		return nil
	}
	refused := ""
	hdr, err := memsnap.ReadHeader(f)
	switch {
	case errors.Is(err, memsnap.ErrFormat):
		refused = refusedVersion
	case err != nil:
		refused = refusedCorrupt
	}
	if refused == "" {
		meta, err := m.store.ReadVM(v.id)
		if err != nil {
			m.log.Error("node: resume: read vm.json", "sandbox", v.id, "error", err)
			refused = refusedLoadFailed
		} else {
			refused = resumePrecheck(resumeFacts{
				hdr: hdr, rec: *rec, mk: mk, sandboxID: v.id, res: res, epoch: meta.DiskEpoch,
				nodeKeyID: m.memKey.id, qemu: m.cfg.QemuVersion, cpuModel: m.cpuModel(), machine: m.guestMachine(),
			})
		}
	}
	if refused == "" {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			m.log.Error("node: resume: rewind the memory file", "sandbox", v.id, "error", err)
			refused = refusedLoadFailed
		}
	}
	if refused != "" {
		_ = f.Close() // read-only
		m.eraseForBoot(v, refused)
		return nil
	}
	m.probeMemory(v.id, pointResumeChecked)
	return &memoryLoad{mk: mk, rec: *rec, file: f}
}

// eraseForBoot erases the VM's snapshot before a boot of its disk: the files
// go (the directory synced), then the record, with refused as
// VM.memory_refused (empty: unchanged), then the suspended journals end LOST.
// A failure is logged: the boot goes on, and its launch intent drops the
// record and raises the epoch, so the snapshot can never load.
func (m *Manager) eraseForBoot(v *vm, refused string) {
	m.log.Info("node: memory snapshot not used; booting the disk", "sandbox", v.id, "memory_refused", refused)
	if _, err := m.store.RemoveMemoryFiles(v.id, ""); err != nil {
		m.log.Error("node: remove the memory file", "sandbox", v.id, "error", err)
	}
	var err error
	if refused != "" {
		err = m.store.CommitMemoryRefused(v.id, refused)
	} else {
		err = m.store.CommitMemoryDropped(v.id)
	}
	if err != nil {
		m.log.Error("node: record the erased memory snapshot", "sandbox", v.id, "error", err)
	}
	v.mu.Lock()
	v.meta.Memory = nil
	if refused != "" {
		v.meta.MemoryRefused = refused
	}
	v.mu.Unlock()
	m.endSuspended(v)
}

// loadMemory loads the snapshot into a QEMU launched for the resume (steps 4
// to 6): unlink, helper and incoming migration, bitmap, cont. It returns why
// the RAM was not loaded, "" once the guest runs.
func (m *Manager) loadMemory(ctx context.Context, v *vm, proc VMProcess, load *memoryLoad) string {
	m.probeMemory(v.id, pointResumeLaunched)
	q := m.memoryQMPOf(proc)
	if q == nil {
		load.close()
		m.log.Error("node: resume: load", "sandbox", v.id, "error", errNoMemoryQMP)
		return refusedLoadFailed
	}
	// D1, single use: the file is gone before the first byte is loaded; the
	// open descriptor keeps the data.
	if !m.memMut.keepFileUntilReady {
		if _, err := m.store.RemoveMemoryFiles(v.id, ""); err != nil {
			load.close()
			m.log.Error("node: resume: unlink the memory file", "sandbox", v.id, "error", err)
			return refusedLoadFailed
		}
		load.unlinked = true
	}
	m.probeMemory(v.id, pointResumeUnlinked)
	if r := m.memoryFault(v.id, MemoryStepLoad); r != "" {
		load.close()
		return r
	}
	lctx, cancel := context.WithTimeout(ctx, loadBase+time.Duration(load.rec.MemoryMiB>>10+1)*loadPerGiB)
	defer cancel()
	if err := m.runLoad(lctx, v.id, q, load); err != nil {
		if he, ok := errors.AsType[*memhelper.HelperError](err); ok && (he.Code == memhelper.CodeCorrupt || he.Code == memhelper.CodeNoKey) {
			// node.proto: a sealed key that does not open, or a file that
			// fails authentication, is "corrupt".
			m.log.Warn("node: resume: the snapshot does not open", "sandbox", v.id, "memory_id", load.rec.MemoryID)
			return refusedCorrupt
		}
		m.log.Error("node: resume: load", "sandbox", v.id, "memory_id", load.rec.MemoryID, "error", err)
		return refusedLoadFailed
	}
	m.probeMemory(v.id, pointResumeLoaded)
	// The bitmap covers every write from here on, as after a disk boot's
	// paused launch (D2); then the guest runs.
	if c := qmpOf(proc); c != nil {
		if err := m.ensureVMBitmap(lctx, v.id, c); err != nil {
			m.log.Error("node: resume: dirty bitmap", "sandbox", v.id, "error", err)
			return refusedLoadFailed
		}
	}
	m.probeMemory(v.id, pointResumeBitmap)
	qctx, qcancel := context.WithTimeout(lctx, saveQMPTimeout)
	defer qcancel()
	if err := q.Execute(qctx, "cont", nil, nil); err != nil {
		m.log.Error("node: resume: cont", "sandbox", v.id, "error", err)
		return refusedLoadFailed
	}
	m.probeMemory(v.id, pointResumeRunning)
	return ""
}

// runLoad streams the open file through the helper into QEMU's incoming
// migration. It returns nil once the helper reported OK and QEMU reported the
// migration completed; a *memhelper.HelperError when the helper failed.
func (m *Manager) runLoad(ctx context.Context, id string, q memoryQMP, load *memoryLoad) error {
	qemuEnd, sink, err := os.Pipe()
	if err != nil {
		load.close()
		return fmt.Errorf("pipe: %w", err)
	}
	qctx, qcancel := context.WithTimeout(ctx, saveQMPTimeout)
	err = q.ExecuteWithFiles(qctx, "getfd", map[string]any{"fdname": loadFDName}, nil, qemuEnd)
	qcancel()
	// QEMU holds its own copy now (or none): the node keeps no end of the
	// plaintext stream.
	_ = qemuEnd.Close() // a pipe end: nothing to flush
	if err != nil {
		_ = sink.Close()
		load.close()
		return fmt.Errorf("getfd: %w", err)
	}

	hctx, hcancel := context.WithCancel(ctx)
	defer hcancel()
	type helperResult struct{ err error }
	done := make(chan helperResult, 1)
	src := load.file
	load.file = nil // Run takes and closes it
	go func() {
		_, err := m.memRun(hctx, memhelper.Spec{
			Mode:      memhelper.ModeLoad,
			DataDir:   m.store.DataDir(),
			SandboxID: id,
			MemoryID:  load.rec.MemoryID,
			KeyID:     load.mk.GetKeyId(),
			SealedKey: load.mk.GetSealedKey(),
			Workers:   max(1, min(saveWorkersMax, int(m.hostVCPUs))),
			Source:    src,
			Sink:      sink,
		})
		done <- helperResult{err}
	}()

	var started func()
	if m.memProbe != nil {
		started = func() { m.probeMemory(id, pointResumeLoading) }
	}
	migrated, merr := migrateIncoming(ctx, q, started)
	if merr != nil || !migrated {
		// The helper may still write into a pipe nobody reads: end it, and
		// take its answer, which says why when it refused the file.
		hcancel()
		hr := <-done
		if he, ok := errors.AsType[*memhelper.HelperError](hr.err); ok {
			return he
		}
		if merr == nil {
			merr = errors.New("the incoming migration failed")
		}
		return fmt.Errorf("migrate-incoming: %w", merr)
	}
	select {
	case hr := <-done:
		return hr.err
	case <-ctx.Done():
		hcancel()
		<-done
		return fmt.Errorf("helper: %w", context.Cause(ctx))
	}
}

// migrateIncoming starts QEMU's incoming migration from the descriptor
// loadFDName and waits for its end. It reports whether it completed; an error
// is a QMP failure (QEMU may be gone). started, when not nil (the test probe
// only), runs once QEMU accepted the incoming migration.
func migrateIncoming(ctx context.Context, q memoryQMP, started func()) (bool, error) {
	qctx, cancel := context.WithTimeout(ctx, saveQMPTimeout)
	err := q.Execute(qctx, "migrate-incoming", map[string]any{"uri": "fd:" + loadFDName}, nil)
	cancel()
	if err != nil {
		return false, err
	}
	if started != nil {
		started()
	}
	tick := time.NewTicker(savePollEvery)
	defer tick.Stop()
	for {
		var st struct {
			Status string `json:"status"`
		}
		qctx, cancel := context.WithTimeout(ctx, saveQMPTimeout)
		err := q.Execute(qctx, "query-migrate", nil, &st)
		cancel()
		if err != nil {
			return false, err
		}
		switch st.Status {
		case "completed":
			return true, nil
		case "failed", "cancelled":
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, context.Cause(ctx)
		case <-tick.C:
		}
	}
}

// finishResume runs the guest's Resumed (step 7) and ends the resume (step
// 8), within ctx (resumeGuestBound from the cont on). It returns the guest's environment revision, or why the resume is
// refused ("guest"; "load_failed" when the end could not be recorded). Resumed
// is never retried: after a lost answer the preparation is gone. It calls
// releaseConsole as soon as Resumed answered or failed.
func (m *Manager) finishResume(ctx context.Context, v *vm, guest guestv1.GuestClient, nic *qemu.Network, load *memoryLoad, releaseConsole func()) (uint64, string) {
	if r := m.memoryFault(v.id, MemoryStepResumed); r != "" {
		return 0, r
	}
	v.mu.Lock()
	hostname := v.meta.Hostname
	v.mu.Unlock()
	seed := make([]byte, resumeSeedLen)
	defer clear(seed)
	_, _ = rand.Read(seed) // crypto/rand.Read never fails; it crashes the program instead
	req := &guestv1.ResumedRequest{
		LeaseToken: load.rec.LeaseToken,
		NowUnixNs:  m.now().UnixNano(),
		RandomSeed: seed,
		Network:    resumedNetwork(nic),
		Hostname:   hostname,
	}
	res, err := guest.Resumed(ctx, req)
	releaseConsole()
	req.RandomSeed = nil
	if err != nil {
		// The error is the guest's; it never holds the seed (debug_redact,
		// and the guest validates only its length).
		m.log.Warn("node: resume: the guest's Resumed failed", "sandbox", v.id, "error", err)
		return 0, refusedGuest
	}
	if m.memMut.keepFileUntilReady {
		if _, err := m.store.RemoveMemoryFiles(v.id, ""); err != nil {
			m.log.Error("node: resume: unlink the memory file", "sandbox", v.id, "error", err)
			return 0, refusedLoadFailed
		}
		load.unlinked = true
	}
	m.probeMemory(v.id, pointResumeResumed)
	if err := m.store.CommitResumed(v.id); err != nil {
		m.log.Error("node: resume: record the end of the load", "sandbox", v.id, "error", err)
		return 0, refusedLoadFailed
	}
	v.mu.Lock()
	v.meta.Loading = nil
	v.meta.MemoryRefused = ""
	v.mu.Unlock()
	m.probeMemory(v.id, pointResumeCommitted)
	m.resumeJournals(v)
	return res.GetEnvironmentRevision(), ""
}

// resumedNetwork is ResumedRequest.network for the VM's NIC of this boot:
// what a disk boot would give the guest. nil (user-mode networking) keeps the
// guest's address.
func resumedNetwork(nic *qemu.Network) *guestv1.GuestNetwork {
	if nic == nil {
		return nil
	}
	out := &guestv1.GuestNetwork{
		Address: netip.PrefixFrom(nic.GuestIP, nic.PrefixLen).String(),
		Gateway: nic.Gateway.String(),
		Mac:     nic.MAC,
	}
	for _, r := range nic.Resolvers {
		out.Resolvers = append(out.Resolvers, r.String())
	}
	return out
}

// resumeJournals unmarks the VM's suspended journals: their commands run
// again, and the ready session's follower goes on from each journal's end
// (followSession). A mark that can't be removed is logged: the follower
// follows the journal all the same.
func (m *Manager) resumeJournals(v *vm) {
	if m.output.store == nil {
		return
	}
	for _, j := range m.unfinishedProcesses(v.id) {
		if !j.Suspended() {
			continue
		}
		if err := j.Resume(); err != nil {
			m.log.Warn("node: resume: unmark a journal", "sandbox", v.id, "command", j.Spec().Command, "error", err)
		}
	}
}

// discardResume ends the QEMU of a refused memory resume before the disk
// boots: the guest connection closes, QEMU is killed (its RAM is lost by
// design), then its jail and network are released as a failed boot does. The
// suspended journals end LOST. An error leaves the process attached for
// failBoot, which then keeps the whole reservation.
func (m *Manager) discardResume(v *vm, proc VMProcess) error {
	v.mu.Lock()
	conn := v.detachGuestLocked(errSessionFailed)
	v.process = nil
	v.mu.Unlock()
	if conn != nil {
		_ = conn.Close() // the guest is being killed
	}
	m.endSuspended(v)
	if err := killProcess(proc); err != nil {
		v.mu.Lock()
		v.process = proc
		v.mu.Unlock()
		return fmt.Errorf("kill the refused resume's QEMU: %w", err)
	}
	if err := m.settleJailDetached(v, proc); err != nil {
		return err
	}
	return m.releaseNetwork(v)
}

// resumeRefused records why a memory resume that launched was refused, before
// the disk boots (the launch intent of that boot clears the loading mark).
func (m *Manager) resumeRefused(v *vm, refused string) {
	m.log.Warn("node: memory resume refused; booting the disk", "sandbox", v.id, "memory_refused", refused)
	if err := m.store.CommitMemoryRefused(v.id, refused); err != nil {
		m.log.Error("node: record the refused memory resume", "sandbox", v.id, "error", err)
	}
	v.mu.Lock()
	v.meta.Memory = nil
	v.meta.MemoryRefused = refused
	v.mu.Unlock()
}

// memoryRestartRefusal is the restart rule's verdict on a recovered record:
// "interrupted" for a load in flight, "save_failed" for a save in flight, ""
// for neither. Such a VM's QEMU is killed, never adopted or continued.
func (m *Manager) memoryRestartRefusal(meta storage.VMMeta) string {
	switch {
	case meta.Loading != nil && !m.memMut.adoptLoading:
		return refusedInterrupted
	case meta.Saving != nil:
		return refusedSaveFailed
	}
	return ""
}
