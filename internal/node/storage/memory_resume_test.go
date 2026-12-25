package storage

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"uuid"
)

// resumeStoreRead reads vm.json from the disk.
func resumeStoreRead(t *testing.T, s *Store, id string) VMMeta {
	t.Helper()
	m, err := s.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// TestResumeLaunchIntent: a resume's launch intent raises the epoch, sets
// RestoredMemory, writes the loading mark with the new epoch and drops the
// record, in one write; both launch-intent writers. A plain boot after it
// clears the mark.
func TestResumeLaunchIntent(t *testing.T) {
	for _, jailed := range []bool{false, true} {
		t.Run(map[bool]string{false: "Unjailed", true: "Jailed"}[jailed], func(t *testing.T) {
			s, id := memoryTestVM(t)
			if err := s.WriteLaunchIntent(id, "pc-q35-10.0"); err != nil {
				t.Fatal(err)
			}
			rec := &MemoryRecord{MemoryID: "mem_1", SizeBytes: 10, DiskEpoch: 1}
			if err := s.CommitSuspended(id, 2000, rec, ""); err != nil {
				t.Fatal(err)
			}
			intent := func(mid string) error {
				if jailed {
					return s.WriteJailedResumeLaunchIntent(t.Context(), id, uuid.NewV7().String(), strings.Repeat("ab", 32), "pc-q35-10.0", mid)
				}
				return s.WriteResumeLaunchIntent(id, "pc-q35-10.0", mid)
			}
			if err := intent("not a memory id"); err == nil {
				t.Fatal("a resume intent without a memory id was accepted")
			}
			if err := intent("mem_1"); err != nil {
				t.Fatal(err)
			}
			m := resumeStoreRead(t, s, id)
			if m.DiskEpoch != 2 || m.RestoredFrom != RestoredMemory || m.Memory != nil || m.QEMU == nil ||
				m.Loading == nil || *m.Loading != (LoadingRecord{MemoryID: "mem_1", DiskEpoch: 2}) {
				t.Fatalf("after the resume intent: %+v loading %+v", m, m.Loading)
			}
			if err := s.CommitResumed(id); err != nil {
				t.Fatal(err)
			}
			if m = resumeStoreRead(t, s, id); m.Loading != nil || m.RestoredFrom != RestoredMemory {
				t.Fatalf("after CommitResumed: loading %+v restored %q", m.Loading, m.RestoredFrom)
			}
			// A disk boot after a refused resume: no mark, disk, epoch again.
			if err := intent("mem_1"); err != nil {
				t.Fatal(err)
			}
			if err := s.CommitMemoryRefused(id, "guest"); err != nil {
				t.Fatal(err)
			}
			if err := s.WriteLaunchIntent(id, "pc-q35-10.0"); err != nil {
				t.Fatal(err)
			}
			if m = resumeStoreRead(t, s, id); m.Loading != nil || m.RestoredFrom != RestoredDisk || m.DiskEpoch != 4 || m.MemoryRefused != "guest" {
				t.Fatalf("the disk boot after: %+v", m)
			}
		})
	}
}

// TestMemoryMarksCleared: the saving mark goes with CommitSuspended and with
// CommitStopped; CommitMemoryInterrupted settles either mark, STOPPED, with
// the reason, and needs one.
func TestMemoryMarksCleared(t *testing.T) {
	s, id := memoryTestVM(t)
	if err := s.MarkSaving(id, "bad id"); err == nil {
		t.Fatal("a saving mark without a memory id was accepted")
	}
	for i, commit := range []func() error{
		func() error {
			return s.CommitSuspended(id, 3000, &MemoryRecord{MemoryID: "mem_1", SizeBytes: 10, DiskEpoch: 1}, "")
		},
		func() error { return s.CommitStopped(id, 3001) },
	} {
		if err := s.WriteLaunchIntent(id, "pc-q35-10.0"); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkSaving(id, "mem_1"); err != nil {
			t.Fatal(err)
		}
		if m := resumeStoreRead(t, s, id); m.Saving == nil || m.Saving.MemoryID != "mem_1" {
			t.Fatalf("saving mark %+v", m.Saving)
		}
		if err := commit(); err != nil {
			t.Fatal(err)
		}
		if m := resumeStoreRead(t, s, id); m.Saving != nil {
			t.Fatalf("commit %d kept the saving mark", i)
		}
	}
	if err := s.WriteResumeLaunchIntent(id, "pc-q35-10.0", "mem_1"); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitMemoryInterrupted(id, 4000, ""); err == nil {
		t.Fatal("an interruption without a reason was accepted")
	}
	if err := s.CommitMemoryInterrupted(id, 4000, "interrupted"); err != nil {
		t.Fatal(err)
	}
	m := resumeStoreRead(t, s, id)
	if !m.Stopped() || m.StoppedAtUnixMs != 4000 || m.QEMU != nil || m.Loading != nil || m.Saving != nil || m.Memory != nil || m.MemoryRefused != "interrupted" {
		t.Fatalf("after CommitMemoryInterrupted: %+v", m)
	}
	if err := s.CommitMemoryRefused(id, ""); err == nil {
		t.Fatal("a refusal without a reason was accepted")
	}
}

// TestOpenMemoryFile: the file opens read-only; a symlink in its place and a
// missing one are refused.
func TestOpenMemoryFile(t *testing.T) {
	s, id := memoryTestVM(t)
	f, err := s.CreateMemoryFile(id, "mem_1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("ram")); err != nil {
		t.Fatal(err)
	}
	f.Close()
	r, err := s.OpenMemoryFile(id, "mem_1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Write([]byte("x")); err == nil {
		t.Fatal("the memory file opened writable")
	}
	r.Close()
	if _, err := s.OpenMemoryFile(id, "mem_2"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a missing file: %v", err)
	}
	// The link is relative: os.Root refuses an absolute one whatever the open
	// does.
	dir := filepath.Dir(f.Name())
	if err := os.Symlink(filepath.Base(f.Name()), filepath.Join(dir, "mem_3"+MemoryFileExt)); err != nil {
		t.Fatal(err)
	}
	if r, err := s.OpenMemoryFile(id, "mem_3"); err == nil {
		r.Close()
		t.Fatal("a symlink was followed")
	}
	if _, err := s.OpenMemoryFile(id, "../vm"); err == nil {
		t.Fatal("a bad memory id was accepted")
	}
}
