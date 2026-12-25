package node

// SuspendVM (node.proto: SuspendVM): a stop that keeps the guest's RAM.
//
// The suspend is a variant of StopVM's stop, not a lifecycle of its own: it
// claims the VM the same way (claimStop: STOPPING, stopDone, the operation
// gate held throughout), so a concurrent StopVM or SuspendVM waits for it,
// and it ends in the same runStop, whose durable STOPPED record then also
// carries the snapshot or why there is none (CommitSuspended). Once begun it
// belongs to the node: nothing in it uses the caller's context.
//
// The order:
//
//  1. Checks that keep no RAM and stop the VM plainly, with the reason: a
//     FAILED VM ("failed"), a lazy restore still hydrating ("hydrating"),
//     a key_id that is not the node's ("no_key"), not enough disk for the
//     whole RAM ("no_space").
//  2. The saving mark in vm.json (storage.MarkSaving: a restarted node kills
//     a QEMU it finds with it and settles the VM STOPPED, "save_failed", see
//     memory_resume.go), then the guest's PrepareSuspend: it freezes every
//     command and service of the user, syncs, drops the page cache
//     (drop_caches: with free page
//     reporting that is what keeps the file small) and freezes the file
//     systems. An error, an agent that predates it ("guest") or a guest that
//     uses KVM itself ("nested_kvm") thaws and stops plainly.
//  3. Command output: an Exec in flight ends LOST (truncated), as at a stop.
//     A captured detached process is drained up to its current end, its
//     journal synced and marked suspended (outjournal.Journal.Suspend): no
//     end, no `finished`, the process not LOST.
//  4. The wait for QEMU's RSS to settle (memsettle.go, at most 30 s), while
//     the guest gives its freed pages back.
//  5. The save: QMP stop; the file is created (O_EXCL, 0600); a pipe's write
//     end goes to QEMU (getfd) and the node closes its copy; the helper
//     (memhelper.Run, save) reads the read end and seals into the file;
//     QMP migrate-set-parameters lifts the migration's rate limit
//     (saveMaxBandwidth), then migrate to fd:; the node polls query-migrate to `completed` or
//     `failed`, then waits for the helper. Only both a helper that reported
//     OK and a migration that completed make a snapshot: the helper seals
//     whatever stream it gets, so a QEMU that died mid-save leaves a well
//     formed but cut file.
//  6. The memory directory is synced, QEMU quit (it is paused), jail and
//     network torn down as by StopVM, and the record written with the
//     STOPPED commit.
//
// Any failure after the guest prepared removes the file (and syncs its
// directory). If QEMU lives the guest runs again (cont, Thaw with the token)
// and the VM stops plainly with the request's grace; else the plain stop
// finds QEMU gone. Its reason is "save_failed", or the helper's "no_key".

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// suspendLease is the guest's lease for PrepareSuspend. It runs on the
	// guest's monotonic clock, which a paused VM does not advance, so it
	// covers what happens while the guest runs frozen: the drain (at most
	// outputDrainBound), the RSS wait (at most rssSettleMax), and, after a
	// failed save, the cont and the Thaw.
	suspendLease = 3 * time.Minute
	// suspendPrepareTimeout bounds the PrepareSuspend call: a sync and a
	// drop of the page cache can take a while on a busy guest.
	suspendPrepareTimeout = 2 * time.Minute
	// suspendThawTimeout bounds the Thaw after a failed suspend.
	suspendThawTimeout = 30 * time.Second
	// suspendSpaceMargin is the free disk a suspend leaves above the VM's
	// whole RAM: the file is at most the RAM plus the format's overhead.
	suspendSpaceMargin = 256 << 20
	// saveQMPTimeout bounds each QMP command of the save but migrate's wait.
	saveQMPTimeout = 30 * time.Second
	// savePollEvery is how often query-migrate is asked.
	savePollEvery = 50 * time.Millisecond
	// helperSettle is how long a failed migration waits for the helper to
	// end on its own (it sees the stream end once QEMU's end is closed),
	// so that its status reaches the error, before it is killed.
	helperSettle = 5 * time.Second
	// saveBase and savePerGiB bound the whole save: the stream runs at about
	// 1 GiB/s (design §8), the bound at a quarter of that.
	saveBase   = time.Minute
	savePerGiB = 4 * time.Second
	// saveMaxBandwidth is the migration's max-bandwidth (bytes/s) for the
	// save. QEMU rate-limits every migration, 128 MiB/s by default, which
	// would make an 8 GiB save take a minute and a large one overrun the
	// save's bound into save_failed. The VM is paused: no guest and no other
	// migration competes for the bandwidth, so the limit is set far above
	// what the pipe and the helper can take (about 1 GiB/s), and well inside
	// the range QEMU accepts (up to SIZE_MAX). The VM never migrates again in
	// this run of QEMU but after a failed save, which leaves no migration.
	saveMaxBandwidth = 64 << 30
	// saveFDName is the name QEMU gets the stream's descriptor under.
	saveFDName = "bbraft-memory"
	// saveWorkersMax bounds the helper's workers (M0: 4 reach the stream's
	// rate).
	saveWorkersMax = 4
)

// SuspendVM implements nodev1.NodeServer (node.proto: SuspendVM). The
// request carries a sealed key: it is never formatted, logged or put in an
// error.
func (m *Manager) SuspendVM(ctx context.Context, req *nodev1.SuspendVMRequest) (_ *nodev1.VM, err error) {
	if err := m.memoryUnimplemented("SuspendVM"); err != nil {
		return nil, err
	}
	if err := checkMemoryKey(req.GetMemory()); err != nil {
		return nil, err
	}
	grace := time.Duration(req.GetGraceSeconds()) * time.Second
	if req.GetGraceSeconds() == 0 {
		grace = DefaultStopGrace
	}
	if err := m.beginNodeOperation(); err != nil {
		return nil, err
	}
	defer m.wg.Done()
	ctx, end, err := m.beginWork(ctx, req.GetSandboxId(), "SuspendVM")
	if err != nil {
		return nil, err
	}
	defer end(&err)
	v, err := m.lookup(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	for {
		v.mu.Lock()
		if v.deleting {
			v.mu.Unlock()
			return nil, status.Errorf(codes.NotFound, "sandbox %s not found", v.id)
		}
		switch v.state {
		case nodev1.VMState_VM_STATE_STOPPED:
			// Idempotent whatever the request says; VM.memory tells whether
			// this memory_id's RAM was kept.
			if !v.ownershipUnresolved {
				out := m.cloneVM(v)
				v.mu.Unlock()
				return out, nil
			}
		case nodev1.VMState_VM_STATE_BOOTING:
			v.mu.Unlock()
			return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s is BOOTING; retry after the boot ends", v.id)
		case nodev1.VMState_VM_STATE_STOPPING:
			stopDone := v.stopDone
			v.mu.Unlock()
			select {
			case <-stopDone:
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			continue
		}
		v.mu.Unlock()
		if err := acquireVMOperation(ctx, v); err != nil {
			return nil, err
		}
		out, err := m.ownSuspend(v, grace, req.GetMemory())
		releaseVMOperation(v)
		return out, err
	}
}

// ownSuspend runs one suspend while holding the VM operation gate.
func (m *Manager) ownSuspend(v *vm, grace time.Duration, mk *nodev1.MemoryKey) (*nodev1.VM, error) {
	c, out, err := m.claimStop(v)
	if c == nil {
		return out, err
	}
	v.mu.Lock()
	hydrated := v.lazy == nil || v.lazy.hydration().GetHydrated()
	proc := v.process
	ramBytes := v.meta.Resources.MemoryMiB << 20
	v.mu.Unlock()

	// The reservation is taken by the space check, before the guest is asked
	// to prepare, and given back whatever the outcome: after the record
	// commits it is the record that counts the file.
	var res *memReservation
	defer func() { res.release() }()
	refused := suspendPrecheck(suspendFacts{
		failed:   c.failed,
		hydrated: hydrated,
		keyID:    mk.GetKeyId() == m.memKey.id,
		space: func() (ok bool) {
			res, ok = m.reserveMemory(ramBytes)
			return ok
		},
		guest: c.guest != nil && proc != nil,
	})
	if refused != "" {
		return m.plainSuspendStop(v, c, grace, c.guest, refused)
	}
	m.probeMemory(v.id, pointSuspendReserved)
	// The saving mark goes before the guest is asked to prepare: a restarted
	// node that finds it kills this QEMU (its guest perhaps frozen, its
	// journals marked suspended) instead of adopting it. Every way on ends
	// in a STOPPED commit, which removes it.
	if err := m.store.MarkSaving(v.id, mk.GetMemoryId()); err != nil {
		m.log.Error("node: suspend: write the saving mark", "sandbox", v.id, "error", err)
		return m.plainSuspendStop(v, c, grace, c.guest, refusedSaveFailed)
	}
	m.probeMemory(v.id, pointSuspendMarked)

	token, leaseLeft, refused := m.prepareSuspend(v, c.guest)
	if refused != "" {
		return m.plainSuspendStop(v, c, grace, c.guest, refused)
	}
	m.probeMemory(v.id, pointSuspendPrepared)
	suspended, err := m.suspendCommands(v, c.guest)
	if err != nil {
		m.log.Error("node: suspend: mark the journals", "sandbox", v.id, "error", err)
		return m.failedSuspend(v, c, grace, proc, token, suspended, "", refusedSaveFailed)
	}
	m.probeMemory(v.id, pointSuspendJournals)
	if settled, err := waitRSSSettled(m.ctx, m.memRSS, proc.PID(), m.memSettle); err != nil {
		m.log.Warn("node: suspend: QEMU's RSS unreadable; saving anyway", "sandbox", v.id, "error", err)
	} else if !settled {
		m.log.Warn("node: suspend: QEMU's RSS did not settle; saving anyway", "sandbox", v.id)
	}
	m.probeMemory(v.id, pointSuspendSettled)
	saveStart := time.Now()
	rec, refused := m.saveMemory(v, proc, mk)
	took := time.Since(saveStart)
	if refused != "" {
		return m.failedSuspend(v, c, grace, proc, token, suspended, mk.GetMemoryId(), refused)
	}
	res.shrink(rec.SizeBytes) // the file's real size stays reserved until the record commits
	// The guest's Resumed takes the preparation back with its token.
	rec.LeaseToken, rec.LeaseRemainingMs = token, leaseLeft
	// The stream's rate is the guest RAM QEMU sent per second of the save
	// (stop to the helper's end and the directory's fsync); the file's is
	// what reached the disk.
	m.log.Info("node: vm suspended", "sandbox", v.id, "memory_id", rec.MemoryID, "bytes", rec.SizeBytes,
		"save_ms", took.Milliseconds(), "stream_bytes_per_second", saveRate(ramBytes, took),
		"file_bytes_per_second", saveRate(rec.SizeBytes, took))
	out, err = m.endStop(v, c, m.runStop(v, grace, &stopOutcome{memory: rec, quit: true}))
	if err == nil && out.GetMemory() != nil {
		m.probeMemory(v.id, pointSuspendCommitted)
	}
	return out, err
}

// saveRate is n bytes over d, per second; 0 for no time at all.
func saveRate(n uint64, d time.Duration) uint64 {
	if d <= 0 {
		return 0
	}
	return uint64(float64(n) / d.Seconds())
}

// suspendFacts is what the checks before the guest's preparation look at.
type suspendFacts struct {
	failed   bool        // the VM was FAILED
	hydrated bool        // its disk is all local
	keyID    bool        // key_id is the node's current key pair
	space    func() bool // room for a snapshot of the whole RAM
	guest    bool        // a guest connection and a QEMU to save
}

// suspendPrecheck returns why a suspend keeps no RAM before it asks the
// guest, or "" to go on. The order is the contract's: a FAILED VM first, then
// what no retry with the same VM can change, then the node's room.
func suspendPrecheck(f suspendFacts) string {
	switch {
	case f.failed:
		return refusedFailed
	case !f.hydrated:
		return refusedHydrating
	case !f.keyID:
		return refusedNoKey
	case !f.space():
		return refusedNoSpace
	case !f.guest:
		return refusedGuest
	}
	return ""
}

// plainSuspendStop stops a claimed VM as StopVM does and records why no RAM
// was kept.
func (m *Manager) plainSuspendStop(v *vm, c *stopClaim, grace time.Duration, guest guestv1.GuestClient, refused string) (*nodev1.VM, error) {
	m.log.Info("node: suspend keeps no RAM; stopping", "sandbox", v.id, "memory_refused", refused)
	m.stopCommands(v, guest)
	return m.endStop(v, c, m.runStop(v, grace, &stopOutcome{refused: refused}))
}

// failedSuspend unwinds a suspend that failed after the guest prepared: the
// file mid (if any) is removed, a live QEMU runs again and its guest thaws,
// the journals marked suspended are open again, and the VM stops plainly.
func (m *Manager) failedSuspend(v *vm, c *stopClaim, grace time.Duration, proc VMProcess, token string,
	suspended []*outjournal.Journal, mid, refused string) (*nodev1.VM, error) {
	if mid != "" {
		if _, err := m.store.RemoveMemoryFiles(v.id, mid); err != nil {
			m.log.Error("node: suspend: remove the memory file", "sandbox", v.id, "memory_id", mid, "error", err)
		}
	}
	guest := c.guest
	if procDone(proc) {
		guest = nil // nothing to thaw or drain: the plain stop finds QEMU gone
	} else {
		var w *contWatch // nil for a VM that may still be paused
		if q := m.memoryQMPOf(proc); q != nil {
			ctx, cancel := context.WithTimeout(m.ctx, saveQMPTimeout)
			if err := q.Execute(ctx, "cont", nil, nil); err != nil {
				m.log.Warn("node: suspend: cont after a failed save", "sandbox", v.id, "error", err)
			} else {
				w = m.watchCont(v)
			}
			cancel()
		}
		_ = w.call("Thaw", func() error { return m.thaw(v, guest, token) }) // logged
	}
	for _, j := range suspended {
		if err := j.Resume(); err != nil {
			// The plain stop records the journal's end, which overrides the
			// mark.
			m.log.Warn("node: suspend: unmark a journal", "sandbox", v.id, "command", j.Spec().Command, "error", err)
		}
	}
	return m.plainSuspendStop(v, c, grace, guest, refused)
}

// prepareSuspend asks the guest to prepare. It returns the lease token and
// what the guest reported left of the lease, or why no RAM can be kept; the
// guest is thawed again then.
func (m *Manager) prepareSuspend(v *vm, guest guestv1.GuestClient) (token string, leaseLeftMs uint64, refused string) {
	ctx, cancel := context.WithTimeout(m.ctx, suspendPrepareTimeout)
	defer cancel()
	res, err := guest.PrepareSuspend(ctx, &guestv1.PrepareSuspendRequest{
		LeaseMs: uint32(suspendLease / time.Millisecond), DropCaches: true,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			m.log.Info("node: suspend: the guest agent predates PrepareSuspend", "sandbox", v.id)
		} else {
			m.log.Warn("node: suspend: PrepareSuspend failed", "sandbox", v.id, "error", err)
		}
		// A reply lost after the guest froze: the lease ends it, and so
		// does the plain stop's power-off.
		return "", 0, refusedGuest
	}
	token = res.GetLeaseToken()
	switch {
	case res.GetKvmInUse():
		refused = refusedNestedKVM
	default:
		refused = m.memoryFault(v.id, MemoryStepPrepare)
	}
	if refused != "" {
		_ = m.thaw(v, guest, token) // logged
		return "", 0, refused
	}
	return token, res.GetLeaseRemainingMs(), ""
}

// thaw ends the guest's preparation; a failure is logged too (the lease ends it).
func (m *Manager) thaw(v *vm, guest guestv1.GuestClient, token string) error {
	if guest == nil || token == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(m.ctx, suspendThawTimeout)
	defer cancel()
	_, err := guest.Thaw(ctx, &guestv1.ThawRequest{LeaseToken: token})
	if err != nil {
		m.log.Warn("node: suspend: thaw", "sandbox", v.id, "error", err)
	}
	return err
}

// suspendCommands ends the VM's Execs LOST and drains its captured detached
// processes into their journals, which it marks suspended. It returns the
// journals it marked; an error means one could not be marked.
func (m *Manager) suspendCommands(v *vm, guest guestv1.GuestClient) ([]*outjournal.Journal, error) {
	if m.output.store == nil {
		return nil, nil
	}
	cut := status.Errorf(codes.Unavailable, "sandbox %s: the command's stream ended with a memory snapshot", v.id)
	for _, c := range v.captured() {
		if c.processID == 0 {
			c.end(nodev1.CommandStatus_COMMAND_STATUS_LOST, cut)
		}
	}
	ctx, cancel := context.WithTimeout(m.ctx, outputDrainBound)
	defer cancel()
	var (
		mu     sync.Mutex
		marked []*outjournal.Journal
		errs   []error
		wg     sync.WaitGroup
	)
	drain := func(j *outjournal.Journal) {
		ok, err := m.drainSuspended(ctx, guest, j)
		mu.Lock()
		defer mu.Unlock()
		if ok {
			marked = append(marked, j)
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	starting := map[uint32]bool{}
	for _, c := range v.captured() {
		if c.processID == 0 {
			continue
		}
		starting[c.processID] = true
		wg.Go(func() {
			select {
			case <-c.done:
				if j := m.startJournal(c); j != nil {
					drain(j)
				}
			case <-ctx.Done():
				// A start that has not settled by now: its process may run
				// in the snapshot, and its journal is found below on the
				// next look; leave it to whoever ends it.
			}
		})
	}
	for _, j := range m.unfinishedProcesses(v.id) {
		if !starting[j.Spec().ProcessID] {
			wg.Go(func() { drain(j) })
		}
	}
	wg.Wait()
	return marked, errors.Join(errs...)
}

// drainSuspended takes a frozen detached process's output up to its current
// end and marks its journal suspended. A process that ended before the
// freeze gets its end, as in StopVM's drain. ok reports a marked journal.
func (m *Manager) drainSuspended(ctx context.Context, guest guestv1.GuestClient, j *outjournal.Journal) (ok bool, err error) {
	release, claimed := m.output.claim(ctx, j, nil) // the session's follower is leaving
	if !claimed {
		return false, fmt.Errorf("journal %s: not drained in time", j.Spec().Command)
	}
	defer release()
	f := &follower{client: guest, j: j, id: j.Spec().ProcessID}
	p, lerr := f.look(ctx)
	switch {
	case status.Code(lerr) == codes.NotFound:
		f.gone()
		return false, nil
	case lerr != nil:
		// The output stays in the guest's log for a resume to take; the
		// journal is suspended all the same.
	case p.GetState() != nodev1.ProcessState_PROCESS_STATE_RUNNING:
		_ = f.close(ctx, p) // an end the drain could not record, the resume's follower does
		if j.Ended() {
			return false, nil
		}
	default:
		// Not `last`: what the journal has no room for stays in the guest's
		// log, and the resume's follower takes it from the journal's end.
		if cerr := f.copy(ctx, p, false); cerr != nil && !errors.Is(cerr, errNoRoom) {
			m.log.Warn("node: suspend: drain", "sandbox", j.Spec().Sandbox, "command", j.Spec().Command, "error", cerr)
		}
	}
	if err := j.Suspend(); err != nil {
		if errors.Is(err, outjournal.ErrEnded) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// saveMemory saves the paused-to-be guest's RAM into memory snapshot mk of
// v. It returns the record, or why there is none; the file is then the
// caller's to remove.
func (m *Manager) saveMemory(v *vm, proc VMProcess, mk *nodev1.MemoryKey) (*storage.MemoryRecord, string) {
	// The epoch and machine type in the header are vm.json's: what this
	// boot's launch intent made durable, which a resume compares with.
	meta, err := m.store.ReadVM(v.id)
	if err != nil {
		m.log.Error("node: suspend: read vm.json", "sandbox", v.id, "error", err)
		return nil, refusedSaveFailed
	}
	res := meta.Resources
	ctx, cancel := context.WithTimeout(m.ctx, saveBase+time.Duration(res.MemoryMiB>>10+1)*savePerGiB)
	defer cancel()
	q := m.memoryQMPOf(proc)
	if q == nil {
		m.log.Error("node: suspend: save", "sandbox", v.id, "error", errNoMemoryQMP)
		return nil, refusedSaveFailed
	}
	hdr := memsnap.Header{
		Format:          memsnap.FormatVersion,
		SandboxID:       v.id,
		MemoryID:        mk.GetMemoryId(),
		DiskEpoch:       meta.DiskEpoch,
		QEMUVersion:     m.cfg.QemuVersion,
		Machine:         meta.Machine,
		CPUModel:        m.cpuModel(),
		VCPUs:           int(res.VCPUs),
		MemoryMiB:       int(res.MemoryMiB),
		DiskGiB:         int(res.DiskGiB),
		KeyID:           mk.GetKeyId(),
		CreatedAtUnixMs: m.now().UnixMilli(),
	}
	size, err := m.runSave(ctx, v.id, q, mk, hdr)
	if err != nil {
		if he, ok := errors.AsType[*memhelper.HelperError](err); ok && he.Code == memhelper.CodeNoKey {
			m.log.Info("node: suspend: the sealed key does not open", "sandbox", v.id)
			return nil, refusedNoKey
		}
		m.log.Error("node: suspend: save", "sandbox", v.id, "memory_id", mk.GetMemoryId(), "error", err)
		return nil, refusedSaveFailed
	}
	m.probeMemory(v.id, pointSuspendSealed)
	if r := m.memoryFault(v.id, MemoryStepSave); r != "" {
		return nil, r
	}
	if err := m.store.SyncMemoryDir(v.id); err != nil {
		m.log.Error("node: suspend: sync the memory directory", "sandbox", v.id, "error", err)
		return nil, refusedSaveFailed
	}
	m.probeMemory(v.id, pointSuspendSynced)
	return &storage.MemoryRecord{
		MemoryID:        hdr.MemoryID,
		SizeBytes:       size,
		CreatedAtUnixMs: hdr.CreatedAtUnixMs,
		DiskEpoch:       hdr.DiskEpoch,
		QEMUVersion:     hdr.QEMUVersion,
		Machine:         hdr.Machine,
		CPUModel:        hdr.CPUModel,
		VCPUs:           hdr.VCPUs,
		MemoryMiB:       hdr.MemoryMiB,
		DiskGiB:         hdr.DiskGiB,
		KeyID:           hdr.KeyID,
	}, ""
}

// cpuModel is the -cpu model every VM of this node runs with.
func (m *Manager) cpuModel() string {
	if m.cfg.CPUModel != "" {
		return m.cfg.CPUModel
	}
	return qemu.DefaultCPUModel
}

// runSave pauses QEMU and streams its RAM through the helper into a new file.
// It returns the file's size once the helper reported OK and QEMU reported the
// migration completed; any error leaves QEMU paused or gone and the file for
// the caller to remove.
func (m *Manager) runSave(ctx context.Context, id string, q memoryQMP, mk *nodev1.MemoryKey, hdr memsnap.Header) (uint64, error) {
	// The saving mark is in vm.json already (ownSuspend, before the guest
	// prepared).
	qctx, qcancel := context.WithTimeout(ctx, saveQMPTimeout)
	err := q.Execute(qctx, "stop", nil, nil)
	qcancel()
	if err != nil {
		return 0, fmt.Errorf("stop: %w", err)
	}
	m.probeMemory(id, pointSuspendStopped)
	// A file a crashed suspend left: the VM is READY, so none is valid.
	if _, err := m.store.RemoveMemoryFiles(id, ""); err != nil {
		return 0, err
	}
	sink, err := m.store.CreateMemoryFile(id, hdr.MemoryID)
	if err != nil {
		return 0, err
	}
	m.probeMemory(id, pointSuspendFile)
	src, qemuEnd, err := os.Pipe()
	if err != nil {
		sink.Close()
		return 0, fmt.Errorf("pipe: %w", err)
	}
	qctx, qcancel = context.WithTimeout(ctx, saveQMPTimeout)
	err = q.ExecuteWithFiles(qctx, "getfd", map[string]any{"fdname": saveFDName}, nil, qemuEnd)
	qcancel()
	// QEMU holds its own copy now (or none): the node keeps no end of the
	// plaintext stream.
	qemuEnd.Close()
	if err != nil {
		src.Close()
		sink.Close()
		return 0, fmt.Errorf("getfd: %w", err)
	}
	m.probeMemory(id, pointSuspendGetfd)

	hctx, hcancel := context.WithCancel(ctx)
	defer hcancel()
	type helperResult struct {
		res memhelper.Result
		err error
	}
	done := make(chan helperResult, 1)
	go func() {
		// Run takes and closes src and sink.
		res, err := m.memRun(hctx, memhelper.Spec{
			Mode:      memhelper.ModeSave,
			DataDir:   m.store.DataDir(),
			SandboxID: id,
			MemoryID:  hdr.MemoryID,
			KeyID:     mk.GetKeyId(),
			SealedKey: mk.GetSealedKey(),
			Header:    hdr,
			Workers:   max(1, min(saveWorkersMax, int(m.hostVCPUs))),
			Source:    src,
			Sink:      sink,
		})
		done <- helperResult{res, err}
	}()
	m.probeMemory(id, pointSuspendHelper)

	var started func()
	if m.memProbe != nil {
		started = func() { m.probeMemory(id, pointSuspendMigrating) }
	}
	migrated, merr := migrate(ctx, q, started)
	if merr != nil || !migrated {
		// QEMU may still hold its end: take it back, so the helper sees the
		// stream end, and end the helper either way.
		cctx, ccancel := context.WithTimeout(m.ctx, saveQMPTimeout)
		_ = q.Execute(cctx, "closefd", map[string]any{"fdname": saveFDName}, nil) // gone with a failed migrate already
		ccancel()
		// With QEMU's end closed the helper sees the stream end and ends at
		// once; one that failed first (its hardening, say) has ended
		// already, and its status is often why the migration failed (QEMU
		// wrote into a closed pipe). Run reports that status only if it is
		// not cancelled first, so wait for it, bounded, before killing it.
		settle := time.NewTimer(helperSettle)
		var hr helperResult
		select {
		case hr = <-done:
		case <-settle.C:
			hcancel()
			hr = <-done
		}
		settle.Stop()
		hcancel()
		if merr == nil {
			merr = errors.New("the migration failed")
		}
		if he, ok := errors.AsType[*memhelper.HelperError](hr.err); ok {
			return 0, fmt.Errorf("migrate: %w; the helper: %w", merr, he)
		}
		return 0, fmt.Errorf("migrate: %w", merr)
	}
	m.probeMemory(id, pointSuspendMigrated)
	var hr helperResult
	select {
	case hr = <-done:
	case <-ctx.Done():
		hcancel()
		<-done
		return 0, fmt.Errorf("helper: %w", context.Cause(ctx))
	}
	if hr.err != nil {
		return 0, hr.err
	}
	return hr.res.Size, nil
}

// migrate lifts QEMU's migration rate limit (saveMaxBandwidth), starts the
// migration into the descriptor saveFDName and waits for its end. It reports
// whether it completed; an error is a QMP failure (QEMU may be gone).
// started, when not nil (the test probe only), runs once QEMU accepted the
// migration.
func migrate(ctx context.Context, q memoryQMP, started func()) (bool, error) {
	qctx, cancel := context.WithTimeout(ctx, saveQMPTimeout)
	err := q.Execute(qctx, "migrate-set-parameters", map[string]any{"max-bandwidth": saveMaxBandwidth}, nil)
	cancel()
	if err != nil {
		return false, fmt.Errorf("migrate-set-parameters: %w", err)
	}
	qctx, cancel = context.WithTimeout(ctx, saveQMPTimeout)
	err = q.Execute(qctx, "migrate", map[string]any{"uri": "fd:" + saveFDName}, nil)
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
