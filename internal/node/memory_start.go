package node

// The version check of memory snapshots at node start (node.proto:
// VM.memory_refused, "the node by itself").
//
// A snapshot opens only on the node and the QEMU that made it, over the key
// pair that sealed its key. checkMemoryVersions runs once per start, after
// reconcile has settled every VM record and before settleJournals, and erases
// the snapshot of every recovered VM whose record differs from the node now:
// QEMU version, guest machine type, CPU model or key id. The VM stays STOPPED
// without memory, refused "version"; its next StartVM boots the disk.
//
// A replaced key pair needs no rule of its own: the key id is the id of the
// public key (memkey.KeyID), so a new pair gives a new id and every record of
// the old one differs. Two ways the node has no current key:
//
//   - the memory budget is 0 (the feature is off): every snapshot is erased;
//   - the key pair is unavailable. If the key file is gone, the pair is lost
//     and every snapshot is erased. If the file is still there and only the
//     helper failed (a transient fault), the snapshots are kept untouched
//     (Info still counts their bytes, DropMemory is UNIMPLEMENTED) and one
//     warning names the cause; a StartVM of such a VM boots the disk and
//     erases that snapshot, as for any StartVM without memory.
//
// An erase writes nothing before the file is gone: files first (directory
// synced), then the record in one manifest write with the refusal. A crash in
// between leaves a record without a file, which the next start finishes (and
// a StartVM says "missing").

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// The causes logged for an erase or a keep at start; the first four name the
// record field that changed.
const (
	changedQEMU     = "qemu_version"
	changedMachine  = "machine"
	changedCPUModel = "cpu_model"
	changedKeyID    = "key_id"
	changedBudget   = "budget_zero"
	changedKeyFile  = "key_file_missing"
)

// memoryChanged returns what differs between a snapshot's record and the node
// now, "" when nothing does.
func (m *Manager) memoryChanged(rec storage.MemoryRecord) string {
	switch {
	case rec.QEMUVersion != m.cfg.QemuVersion:
		return changedQEMU
	case rec.Machine != m.guestMachine():
		return changedMachine
	case rec.CPUModel != m.cpuModel():
		return changedCPUModel
	case rec.KeyID != m.memKey.id:
		return changedKeyID
	}
	return ""
}

// memoryKeyFileGone reports that the node's private key file is certainly
// missing. It only looks for the name: bbraft-node never reads the key. Any
// other error counts as "there", so a snapshot is never erased on a doubt.
func (m *Manager) memoryKeyFileGone() bool {
	_, err := os.Lstat(filepath.Join(m.store.DataDir(), memhelper.KeyFile))
	return errors.Is(err, fs.ErrNotExist)
}

// checkMemoryVersions erases the memory snapshots this node can no longer
// use. It runs in New, before the node serves anything.
func (m *Manager) checkMemoryVersions() {
	m.mu.Lock()
	vms := make([]*vm, 0, len(m.vms))
	for _, v := range m.vms {
		vms = append(vms, v)
	}
	m.mu.Unlock()

	// all: the cause that erases every snapshot; "" when each is compared.
	all := ""
	switch {
	case m.cfg.MemorySnapshotsMax == 0:
		all = changedBudget
	case m.memKey == nil && m.memoryKeyFileGone():
		all = changedKeyFile
	}
	keep := m.memKey == nil && all == ""

	kept, keptBytes := 0, uint64(0)
	for _, v := range vms {
		v.mu.Lock()
		var rec storage.MemoryRecord
		held := v.meta.Memory != nil
		if held {
			rec = *v.meta.Memory
		}
		v.mu.Unlock()
		if !held {
			continue
		}
		if keep {
			kept++
			keptBytes += rec.SizeBytes
			continue
		}
		changed := all
		if changed == "" {
			changed = m.memoryChanged(rec)
		}
		if changed == "" {
			continue
		}
		m.eraseVersioned(v, rec, changed)
	}
	if kept > 0 {
		m.log.Warn("node: memory snapshots are off because the memory key pair is unavailable; keeping the snapshots on disk until it is back",
			"snapshots", kept, "bytes", keptBytes)
	}
}

// eraseVersioned erases v's snapshot rec at start: its files, then its record
// with the refusal "version". A failure is logged and leaves the record, for
// the next start to finish.
func (m *Manager) eraseVersioned(v *vm, rec storage.MemoryRecord, changed string) {
	if _, err := m.store.RemoveMemoryFiles(v.id, ""); err != nil {
		m.log.Error("node: erase a memory snapshot at start", "sandbox", v.id, "memory_id", rec.MemoryID, "changed", changed, "error", err)
		return
	}
	if err := m.store.CommitMemoryRefused(v.id, refusedVersion); err != nil {
		m.log.Error("node: record the erase of a memory snapshot at start", "sandbox", v.id, "memory_id", rec.MemoryID, "changed", changed, "error", err)
		return
	}
	v.mu.Lock()
	v.meta.Memory = nil
	v.meta.MemoryRefused = refusedVersion
	v.mu.Unlock()
	m.log.Info("node: memory snapshot erased at start", "sandbox", v.id, "memory_id", rec.MemoryID, "changed", changed, "refused", refusedVersion)
}
