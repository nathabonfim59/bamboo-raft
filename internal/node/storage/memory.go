package storage

// Memory snapshots in a VM's directory (node.proto, "Memory snapshots").
//
// A STOPPED VM holds at most one memory snapshot: the file
// vms/<id>/memory/<memory_id>.bbmem (mode 0600, directory 0700), sealed by the
// memory helper, and its record VMMeta.Memory. The file is under the VM's
// directory so that RemoveVM takes it with the disk. The record is written
// with the STOPPED commit of the suspend that made the file (CommitSuspended),
// so a crash leaves either a file without a record (the suspend never
// finished; the next one or DropMemory removes it) or both.
//
// Two marks tell a restarted node that a memory step was cut: Saving (a
// suspend's save began, MarkSaving) and Loading (a memory resume began, in
// the same write as its launch intent and the raised disk epoch). Either
// with a live QEMU means: kill it, never adopt it (node.proto: "A node
// restart during a load never continues that load").

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
)

const (
	// memoryDir is the memory snapshots' directory inside a VM's directory.
	memoryDir = "memory"
	// MemoryFileExt ends a memory snapshot's file name.
	MemoryFileExt = ".bbmem"
)

// RestoredFrom is how a VM's latest boot began (VM.restored_from).
type RestoredFrom string

// The values of VMMeta.RestoredFrom. Empty: no boot since the field exists.
const (
	RestoredDisk   RestoredFrom = "disk"
	RestoredMemory RestoredFrom = "memory"
)

// MemoryRecord describes the memory snapshot a STOPPED VM holds. It holds
// nothing secret: no key, sealed or plain.
type MemoryRecord struct {
	// MemoryID is MemoryKey.memory_id; the file is MemoryID + MemoryFileExt.
	MemoryID string `json:"memoryId"`
	// SizeBytes is the file's size.
	SizeBytes uint64 `json:"sizeBytes"`
	// CreatedAtUnixMs is when the snapshot was taken (the header's).
	CreatedAtUnixMs int64 `json:"createdAtUnixMs"`
	// The header the file was written with (internal/memsnap.Header), for the
	// checks of a memory resume without opening the file.
	DiskEpoch   uint64 `json:"diskEpoch"`
	QEMUVersion string `json:"qemuVersion"`
	Machine     string `json:"machine"`
	CPUModel    string `json:"cpuModel"`
	VCPUs       int    `json:"vcpus"`
	MemoryMiB   int    `json:"memoryMiB"`
	DiskGiB     int    `json:"diskGiB"`
	KeyID       string `json:"keyId"`
	// LeaseToken is the guest's PrepareSuspend lease token, which the
	// guest's Resumed takes back after a memory resume. It only lets the node
	// thaw that one frozen guest: it is no platform secret and no key, but
	// it is never logged all the same.
	LeaseToken string `json:"leaseToken,omitzero"`
	// LeaseRemainingMs is what the guest reported left of that lease at the
	// suspend (PrepareSuspendResponse.lease_remaining_ms). The lease runs on
	// the guest's monotonic clock, so after the resume's cont it runs on from
	// about this minus the drain and the RSS wait; the resume logs it.
	LeaseRemainingMs uint64 `json:"leaseRemainingMs,omitzero"`
}

// LoadingRecord marks a memory resume in flight (design D1): written with
// the resume's launch intent, before the snapshot file is unlinked, and
// removed once the guest finished its resume (CommitResumed). A restarted
// node that finds it kills the VM's QEMU, never adopts or continues it, and
// leaves the VM STOPPED without memory, refused "interrupted".
type LoadingRecord struct {
	// MemoryID is the snapshot being loaded; its file is gone.
	MemoryID string `json:"memoryId"`
	// DiskEpoch is the epoch of the resume's boot (VMMeta.DiskEpoch).
	DiskEpoch uint64 `json:"diskEpoch"`
}

// SavingRecord marks a SuspendVM's save in flight: written before QEMU is
// paused for the save (MarkSaving), removed by the stop's commit
// (CommitSuspended, CommitStopped) and by any later launch. A restarted node
// that finds it with a live QEMU kills that QEMU (paused, its guest frozen)
// instead of adopting it, and leaves the VM STOPPED without memory, refused
// "save_failed".
type SavingRecord struct {
	// MemoryID is the snapshot being written.
	MemoryID string `json:"memoryId"`
}

// MarkSaving durably records that a save of memory snapshot mid of VM id
// begins (VMMeta.Saving).
func (s *Store) MarkSaving(id, mid string) error {
	if !memkey.ValidMemoryID(mid) {
		return fmt.Errorf("storage: %q is not a memory id", mid)
	}
	meta, err := s.ReadVM(id)
	if err != nil {
		return err
	}
	meta.Saving = &SavingRecord{MemoryID: mid}
	return s.writeManifest(meta)
}

// CommitResumed durably ends a memory resume: the guest finished it, so the
// loading record goes (VMMeta.Loading) and VMMeta.MemoryRefused is cleared.
// It writes nothing when there is nothing to clear.
func (s *Store) CommitResumed(id string) error {
	meta, err := s.ReadVM(id)
	if err != nil {
		return err
	}
	if meta.Loading == nil && meta.MemoryRefused == "" {
		return nil
	}
	meta.Loading = nil
	meta.MemoryRefused = ""
	return s.writeManifest(meta)
}

// CommitMemoryRefused durably erases the memory record of VM id and records
// why its RAM was not used (VMMeta.MemoryRefused): a StartVM that boots the
// disk instead.
func (s *Store) CommitMemoryRefused(id, refused string) error {
	if refused == "" {
		return fmt.Errorf("storage: vm %s: a memory refusal needs a reason", id)
	}
	meta, err := s.ReadVM(id)
	if err != nil {
		return err
	}
	meta.Memory = nil
	meta.MemoryRefused = refused
	return s.writeManifest(meta)
}

// CommitMemoryInterrupted durably settles a VM whose memory resume or save a
// node restart cut, as CommitStopped does, in the same manifest write: the
// loading and saving marks and the memory record go, and refused becomes
// VMMeta.MemoryRefused. The caller must have proven QEMU gone.
func (s *Store) CommitMemoryInterrupted(id string, nowUnixMs int64, refused string) error {
	if nowUnixMs <= 0 {
		return fmt.Errorf("storage: vm %s: stop timestamp %d is invalid", id, nowUnixMs)
	}
	if refused == "" {
		return fmt.Errorf("storage: vm %s: an interrupted memory step needs a reason", id)
	}
	meta, err := s.ReadVM(id)
	if err != nil {
		return err
	}
	meta.QEMU = nil
	meta.LastError = ""
	meta.StoppedAtUnixMs = nowUnixMs
	meta.IngressHeld = false
	meta.Loading = nil
	meta.Saving = nil
	meta.Memory = nil
	meta.MemoryRefused = refused
	return s.writeManifest(meta)
}

// OpenMemoryFile opens the file of memory snapshot mid of VM id read-only,
// without following a symlink. fs.ErrNotExist (wrapped) when it is missing.
func (s *Store) OpenMemoryFile(id, mid string) (*os.File, error) {
	name, err := memoryName(mid)
	if err != nil {
		return nil, err
	}
	root, err := s.vmRoot(id)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("storage: vm %s: open memory file: %w", id, err)
	}
	return f, nil
}

// memoryName returns the file name of memory snapshot mid, relative to the
// VM's directory.
func memoryName(mid string) (string, error) {
	if !memkey.ValidMemoryID(mid) {
		return "", fmt.Errorf("storage: %q is not a memory id", mid)
	}
	return path.Join(memoryDir, mid+MemoryFileExt), nil
}

// vmRoot opens the directory of VM id.
func (s *Store) vmRoot(id string) (*os.Root, error) {
	if !ids.ValidSandbox(id) {
		return nil, fmt.Errorf("storage: %q is not a sandbox id", id)
	}
	root, err := s.root.OpenRoot(path.Join(vmsDir, id))
	if err != nil {
		return nil, fmt.Errorf("storage: open vm root %s: %w", id, err)
	}
	return root, nil
}

// CreateMemoryFile creates the empty file of memory snapshot mid of VM id,
// write-only, mode 0600, in its directory (made 0700 when missing). It never
// opens a file that exists: a name taken is an error.
func (s *Store) CreateMemoryFile(id, mid string) (*os.File, error) {
	name, err := memoryName(mid)
	if err != nil {
		return nil, err
	}
	root, err := s.vmRoot(id)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	switch err := root.Mkdir(memoryDir, 0o700); {
	case err == nil:
		if err := syncDir(root, "."); err != nil {
			return nil, fmt.Errorf("storage: vm %s: %w", id, err)
		}
	case !errors.Is(err, fs.ErrExist):
		return nil, fmt.Errorf("storage: vm %s: memory dir: %w", id, err)
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("storage: vm %s: create memory file: %w", id, err)
	}
	return f, nil
}

// SyncMemoryDir makes the entries of VM id's memory directory durable.
func (s *Store) SyncMemoryDir(id string) error {
	root, err := s.vmRoot(id)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := syncDir(root, memoryDir); err != nil {
		return fmt.Errorf("storage: vm %s: %w", id, err)
	}
	return nil
}

// RemoveMemoryFiles removes every memory snapshot file of VM id, or only
// mid's when mid is not empty, and syncs the directory. Nothing to remove is
// no error. It returns how many files it removed.
func (s *Store) RemoveMemoryFiles(id, mid string) (int, error) {
	root, err := s.vmRoot(id)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	var names []string
	if mid != "" {
		name, err := memoryName(mid)
		if err != nil {
			return 0, err
		}
		names = []string{name}
	} else {
		entries, err := fs.ReadDir(root.FS(), memoryDir)
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil
		}
		if err != nil {
			return 0, fmt.Errorf("storage: vm %s: read memory dir: %w", id, err)
		}
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), MemoryFileExt) {
				names = append(names, path.Join(memoryDir, e.Name()))
			}
		}
	}
	removed := 0
	for _, name := range names {
		switch err := root.Remove(name); {
		case err == nil:
			removed++
		case errors.Is(err, fs.ErrNotExist):
		default:
			return removed, fmt.Errorf("storage: vm %s: remove memory file: %w", id, err)
		}
	}
	if removed == 0 {
		return 0, nil
	}
	if err := syncDir(root, memoryDir); err != nil {
		return removed, fmt.Errorf("storage: vm %s: %w", id, err)
	}
	return removed, nil
}

// CommitSuspended durably records the stop of a SuspendVM, as CommitStopped
// does, together with its outcome in the same manifest write: the memory
// snapshot the VM now holds (nil for none) and why it holds none (refused,
// empty when it holds one). The caller must have proven QEMU gone.
func (s *Store) CommitSuspended(id string, nowUnixMs int64, mem *MemoryRecord, refused string) error {
	if nowUnixMs <= 0 {
		return fmt.Errorf("storage: vm %s: stop timestamp %d is invalid", id, nowUnixMs)
	}
	if mem != nil && (refused != "" || !memkey.ValidMemoryID(mem.MemoryID)) {
		return fmt.Errorf("storage: vm %s: inconsistent memory outcome", id)
	}
	meta, err := s.ReadVM(id)
	if err != nil {
		return err
	}
	meta.QEMU = nil
	meta.LastError = ""
	meta.StoppedAtUnixMs = nowUnixMs
	meta.IngressHeld = false
	meta.Saving = nil
	meta.Loading = nil
	meta.Memory = mem
	meta.MemoryRefused = refused
	return s.writeManifest(meta)
}

// CommitMemoryDropped durably clears the memory record of VM id. It writes
// nothing when the VM holds none.
func (s *Store) CommitMemoryDropped(id string) error {
	meta, err := s.ReadVM(id)
	if err != nil {
		return err
	}
	if meta.Memory == nil {
		return nil
	}
	meta.Memory = nil
	return s.writeManifest(meta)
}
