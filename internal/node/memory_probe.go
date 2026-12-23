package node

// The memory probe: a test-only hook that names every gap between two steps
// of a SuspendVM and of a memory resume (docs/node.md, "Suspend" and
// "Resume"), so a crash test can kill the node exactly there
// (TestKVMMemoryCrashSweep). It is an unexported Config field that only a
// test sets; production leaves it nil and every call is a no-op
// (TestMemoryProbeOffInProduction).

// memoryPoint names one gap between two steps of a suspend or a resume. The
// names are the crash sweep's subtest names.
type memoryPoint string

// The gaps of a SuspendVM that keeps the RAM, in order.
const (
	// pointSuspendReserved: the prechecks passed and the space is reserved;
	// the saving mark is not written yet.
	pointSuspendReserved memoryPoint = "suspend-reserved"
	// pointSuspendMarked: the saving mark is in vm.json; the guest has not
	// been asked to prepare.
	pointSuspendMarked memoryPoint = "suspend-marked"
	// pointSuspendPrepared: the guest prepared (frozen); the journals are not
	// marked yet.
	pointSuspendPrepared memoryPoint = "suspend-prepared"
	// pointSuspendJournals: the journals are marked suspended; the RSS wait
	// has not begun.
	pointSuspendJournals memoryPoint = "suspend-journals"
	// pointSuspendSettled: the RSS wait ended; the save has not begun.
	pointSuspendSettled memoryPoint = "suspend-settled"
	// pointSuspendStopped: QMP stop paused QEMU; no file exists yet.
	pointSuspendStopped memoryPoint = "suspend-stopped"
	// pointSuspendFile: the snapshot file is created, empty.
	pointSuspendFile memoryPoint = "suspend-file"
	// pointSuspendGetfd: QEMU holds the stream's write end; no helper runs.
	pointSuspendGetfd memoryPoint = "suspend-getfd"
	// pointSuspendHelper: the helper is started; the migration is not.
	pointSuspendHelper memoryPoint = "suspend-helper"
	// pointSuspendMigrating: QEMU accepted the migrate command; the stream
	// is under way.
	pointSuspendMigrating memoryPoint = "suspend-migrating"
	// pointSuspendMigrated: the migration completed; the helper's answer is
	// not taken yet.
	pointSuspendMigrated memoryPoint = "suspend-migrated"
	// pointSuspendSealed: the helper reported the file sealed; the memory
	// directory is not synced yet.
	pointSuspendSealed memoryPoint = "suspend-sealed"
	// pointSuspendSynced: the memory directory is synced; QEMU still runs,
	// paused.
	pointSuspendSynced memoryPoint = "suspend-synced"
	// pointSuspendQuit: QEMU is gone; jail and network are not released.
	pointSuspendQuit memoryPoint = "suspend-quit"
	// pointSuspendReleased: jail and network are released and the disk is
	// synced; the STOPPED record is not written.
	pointSuspendReleased memoryPoint = "suspend-released"
	// pointSuspendCommitted: the STOPPED record with the snapshot is written;
	// SuspendVM has not answered.
	pointSuspendCommitted memoryPoint = "suspend-committed"
)

// The gaps of a memory resume that loads the RAM, in order.
const (
	// pointResumeChecked: the checks without the key passed and the file is
	// open; the launch intent is not written.
	pointResumeChecked memoryPoint = "resume-checked"
	// pointResumeIntent: the launch intent (loading mark, epoch raised,
	// record dropped) is written; QEMU is not started.
	pointResumeIntent memoryPoint = "resume-intent"
	// pointResumeLaunched: QEMU runs, waiting for its incoming migration;
	// the file is not unlinked yet.
	pointResumeLaunched memoryPoint = "resume-launched"
	// pointResumeUnlinked: the file is unlinked and its directory synced;
	// nothing is loaded.
	pointResumeUnlinked memoryPoint = "resume-unlinked"
	// pointResumeLoading: QEMU accepted migrate-incoming; the stream is under
	// way.
	pointResumeLoading memoryPoint = "resume-loading"
	// pointResumeLoaded: the load completed (helper OK, migration
	// completed); the bitmap is not checked yet.
	pointResumeLoaded memoryPoint = "resume-loaded"
	// pointResumeBitmap: the dirty bitmap is healthy; QEMU is still paused.
	pointResumeBitmap memoryPoint = "resume-bitmap"
	// pointResumeRunning: QMP cont ran (the guest runs); Resumed has not been
	// asked.
	pointResumeRunning memoryPoint = "resume-running"
	// pointResumeResumed: the guest finished Resumed; the loading mark is
	// still in vm.json.
	pointResumeResumed memoryPoint = "resume-resumed"
	// pointResumeCommitted: the loading mark is gone; the journals are not
	// unmarked and the VM is not READY yet.
	pointResumeCommitted memoryPoint = "resume-committed"
)

// memorySuspendPoints are the gaps of a suspend that keeps the RAM, in the
// order a suspend passes them.
var memorySuspendPoints = []memoryPoint{
	pointSuspendReserved, pointSuspendMarked, pointSuspendPrepared, pointSuspendJournals,
	pointSuspendSettled, pointSuspendStopped, pointSuspendFile, pointSuspendGetfd,
	pointSuspendHelper, pointSuspendMigrating, pointSuspendMigrated, pointSuspendSealed,
	pointSuspendSynced, pointSuspendQuit, pointSuspendReleased, pointSuspendCommitted,
}

// memoryResumePoints are the gaps of a memory resume that loads the RAM, in
// the order a resume passes them.
var memoryResumePoints = []memoryPoint{
	pointResumeChecked, pointResumeIntent, pointResumeLaunched, pointResumeUnlinked,
	pointResumeLoading, pointResumeLoaded, pointResumeBitmap, pointResumeRunning,
	pointResumeResumed, pointResumeCommitted,
}

// memoryCrashDefault is the crash sweep's default subset
// (TestKVMMemoryCrashSweep; BBRAFT_TEST_CRASH_POINTS=all runs every point):
// one point per distinct state a restarted node recovers. Each point left out
// leaves the same durable state and the same processes as one in the list:
//
//   - suspend-prepared as suspend-journals: saving mark, guest frozen, QEMU
//     running; journals takes the stronger case (a detached command's journal
//     already marked suspended, which the restart must end).
//   - suspend-settled as suspend-journals: the RSS wait writes nothing.
//   - suspend-file and suspend-getfd as suspend-migrating: QEMU paused and a
//     file to remove (empty or cut, both refused); migrating also has the
//     helper child alive, which must die with the node.
//   - suspend-helper as suspend-migrating: a helper started, no stream yet.
//   - suspend-migrated and suspend-synced as suspend-sealed: a whole,
//     well-formed file under a saving mark, QEMU paused; durable or not, the
//     restart removes it.
//   - suspend-quit as suspend-released: QEMU gone under a saving mark; quit
//     also leaves the network unreleased, which for the sweep's unjailed,
//     user-networking VM is nothing to release.
//   - resume-launched as resume-intent (the file still there, a loading mark)
//     plus resume-unlinked (a waiting QEMU to kill): both halves are covered.
//   - resume-loading as resume-loaded: a paused QEMU holding part or all of
//     the RAM, the file unlinked; the mid-stream case is also
//     TestKVMMemoryUnlinkBeforeLoad's first-byte kill.
//   - resume-bitmap as resume-loaded: the bitmap check writes nothing the
//     restart reads.
//
// The test adds resume-ready (killed by the test after StartVM answered,
// no probe) to whatever runs.
var memoryCrashDefault = []memoryPoint{
	pointSuspendReserved, pointSuspendMarked, pointSuspendJournals, pointSuspendStopped,
	pointSuspendMigrating, pointSuspendSealed, pointSuspendReleased, pointSuspendCommitted,
	pointResumeChecked, pointResumeIntent, pointResumeUnlinked, pointResumeLoaded,
	pointResumeRunning, pointResumeResumed, pointResumeCommitted,
}

// memoryProbe is called at every gap between two steps of a suspend or a
// resume; tests only. It may block or end the process, never change what the
// node does next.
type memoryProbe func(sandboxID string, p memoryPoint)

// probeMemory tells the test probe that sandbox id reached p; a no-op in
// production.
func (m *Manager) probeMemory(id string, p memoryPoint) {
	if m.memProbe != nil {
		m.memProbe(id, p)
	}
}
