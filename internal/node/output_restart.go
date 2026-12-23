package node

import (
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Journals without an end after a restart (node.proto "Command output").
//
// The previous node process left them. settleJournals decides each once, from
// New, after reconcile has settled every VM record and before the Manager is
// returned, so no command can start meanwhile:
//
//   - an Exec: its handler died with the old process. Started, it ends LOST,
//     truncated; one that never recorded its start is removed, as capture.end
//     does;
//   - a detached process of an adopted READY VM: nothing. The session's
//     follower (followSession) goes on from the journal's end, and it also
//     settles one that never recorded its start (follower.look, gone);
//   - a detached process of a VM whose process may still live (ownership
//     unresolved, or an adopted process whose stop is not proven): left open.
//     Every path that later proves the process gone ends it: the death watcher
//     (LOST), StopVM and DeleteVM (STOPPED), both through commandsOf, which
//     reads the store and so also finds these journals; ResetVM and the
//     self-fence need a READY VM;
//   - a suspended journal (outjournal.Journal.Suspended) of a STOPPED VM that
//     holds a memory record: left open, in this boot or another, since the
//     snapshot holds the process. One whose VM holds no record (erased by the
//     start check, a cut save or load settled by reconcile, a deleted VM)
//     falls to the cases below and ends LOST, truncated. The restart rule
//     (settleStoppedMemory, settleAdoptedMemory) ends them itself at once,
//     since an adopted VM can still count as maybe-alive here;
//   - any other detached process, of a VM that is FAILED, STOPPED,
//     quarantined or unknown: LOST, truncated;
//   - a detached process whose start is never confirmed: the guest does not
//     answer for it, or only with errors, while its VM stays up (or the VM's
//     ownership stays unresolved), so no follower can settle it. endUnconfirmed
//     ends it LOST, truncated, once its journal is unconfirmedBound old;
//   - a journal of another host boot: LOST, truncated, whatever its VM is (an
//     Exec that never recorded its start is removed). The store ends one that
//     had started by itself when it opens (Store.adopt); one that never
//     recorded its start reaches this code, so it has its own case.
//
// An unconfirmed start must always end, since ReadCommandOutput answers
// UNAVAILABLE for it meanwhile. Every way it ends: an Exec's handler abandons
// its journal when the RPC ends in any way (capture.end, the deferred Abandon),
// and settleJournals does it after a restart; a start the guest refused or that
// never reached it is abandoned by startOnce or follower.gone, or ends LOST in
// another host boot; a VM that stops, is deleted, reset, fenced or dies ends
// its commands through commandsOf and endCommands; a restarted node's follower
// starts the journal (look) or ends it (gone); settleJournals ends the
// journals of a VM that is not READY and gone. What is left is a guest that
// never answers while the VM stays up: endUnconfirmed.
//
// An end is first-wins in the journal. A follower, the death watcher or a
// lifecycle step that records one while this runs does not conflict: whoever
// comes second changes nothing.

// settleJournals applies the table above to every journal without an end.
func (m *Manager) settleJournals() {
	journals := m.output.store.Unfinished("")
	if len(journals) == 0 {
		return
	}
	type fate struct{ ready, maybeAlive, holdsMemory bool }
	fates := map[string]fate{}
	m.mu.Lock()
	for _, j := range journals {
		id := j.Spec().Sandbox
		if _, done := fates[id]; done {
			continue
		}
		v := m.vms[id]
		if v == nil {
			fates[id] = fate{}
			continue
		}
		v.mu.Lock()
		ready := v.state == nodev1.VMState_VM_STATE_READY
		fates[id] = fate{
			ready:       ready,
			maybeAlive:  !ready && (v.ownershipUnresolved || v.process != nil),
			holdsMemory: v.state == nodev1.VMState_VM_STATE_STOPPED && v.meta.Memory != nil,
		}
		v.mu.Unlock()
	}
	m.mu.Unlock()

	for _, j := range journals {
		f := fates[j.Spec().Sandbox]
		switch {
		case j.Spec().ProcessID == 0:
			endJournal(j, nodev1.CommandStatus_COMMAND_STATUS_LOST)
		case j.Suspended() && f.holdsMemory:
			// The snapshot still holds the process, across a restart and a host
			// boot alike; a resume follows it on. Whatever erases the snapshot
			// ends the journal (endSuspended).
		case j.OtherBoot():
			endJournal(j, nodev1.CommandStatus_COMMAND_STATUS_LOST)
		case f.ready, f.maybeAlive:
			// Followed, or ended by whoever proves the process gone.
		default:
			endJournal(j, nodev1.CommandStatus_COMMAND_STATUS_LOST)
		}
	}
}

// endJournal records the end of a command that the node can no longer see:
// st, truncated. An Exec that never recorded its start is removed instead:
// nobody saw it run.
func endJournal(j *outjournal.Journal, st nodev1.CommandStatus) {
	if _, started := j.Started(); !started && j.Spec().ProcessID == 0 {
		j.Abandon()
		return
	}
	j.Finish(outjournal.End{Status: st, Truncated: true})
}

const (
	// unconfirmedEvery is how often endUnconfirmed looks at the journals. The
	// first look is one period after New: a follower of an adopted VM gets
	// that long for a fair try, whatever the age of the journal.
	unconfirmedEvery = time.Minute
	// unconfirmedBound is how old (Journal.Created) a detached process's journal
	// may be with its start still not confirmed before it ends LOST. It must be
	// well above what runStart takes at most: startOnce makes at most two
	// GetProcess calls (lookCallTimeout each) before creating the journal, then
	// StartProcess (startCallTimeout) and a GetProcess after its failure
	// (lookCallTimeout): 10 + 10 + 30 + 10 s at the most, about a minute. A
	// start in flight is never ended whatever its age.
	unconfirmedBound = 10 * time.Minute
)

// endUnconfirmed runs until the Manager's context ends, in a goroutine that
// shutdown waits for. Every unconfirmedEvery it ends the journals whose start
// is still not confirmed unconfirmedBound after they were made (endJournal: a
// detached process is LOST, truncated). An Exec's handler ends its own journal,
// so there is none of an Exec to end here. It reads the store's memory only.
// If the process runs after all, it runs without capture: a repeated
// StartProcess still returns it.
func (m *Manager) endUnconfirmed() {
	t := time.NewTicker(m.unconfirmedEvery)
	defer t.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-t.C:
		}
		for _, j := range m.output.store.Unfinished("") {
			// Created has no monotonic reading: after the wall clock was set
			// back the age is negative, and only its size says that the
			// journal is old (or from the future), so that it always ends.
			if time.Since(j.Created()).Abs() < m.unconfirmedBound {
				continue
			}
			if _, started := j.Started(); started || m.startInFlight(j) {
				continue
			}
			endJournal(j, nodev1.CommandStatus_COMMAND_STATUS_LOST)
		}
	}
}

// startInFlight reports whether a StartProcess of j's process is running, or
// for the journal of an Exec, whether any Exec of its sandbox is.
func (m *Manager) startInFlight(j *outjournal.Journal) bool {
	spec := j.Spec()
	m.mu.Lock()
	v := m.vms[spec.Sandbox]
	m.mu.Unlock()
	if v == nil {
		return false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.startLocked(spec.ProcessID) != nil
}
