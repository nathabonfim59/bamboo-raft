package storage

import (
	"encoding/json/v2"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"uuid"
)

// memoryTestVM makes a stopped VM for the memory tests.
func memoryTestVM(t *testing.T) (*Store, string) {
	t.Helper()
	s, _ := stopTestStore(t)
	id := "bx_mmmmmmmm"
	poolTestVM(t, s, id, false, "")
	return s, id
}

// TestDiskEpochRaisedPerGuestBoot: every guest boot raises the disk epoch by
// one and marks the boot a disk boot, in the launch intent's own manifest
// write (so it is durable before QEMU runs); a maintenance launch (machine
// "") changes neither. Both launch-intent writers.
func TestDiskEpochRaisedPerGuestBoot(t *testing.T) {
	s, id := memoryTestVM(t)
	read := func() VMMeta {
		t.Helper()
		m, err := s.ReadVM(id)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	if m := read(); m.DiskEpoch != 0 || m.RestoredFrom != "" {
		t.Fatalf("new VM: epoch %d restored %q", m.DiskEpoch, m.RestoredFrom)
	}
	steps := []struct {
		name   string
		launch func() error
		epoch  uint64
	}{
		{"boot", func() error { return s.WriteLaunchIntent(id, "pc-q35-10.0") }, 1},
		{"maintenance", func() error { return s.WriteLaunchIntent(id, "") }, 1},
		{"boot again", func() error { return s.WriteLaunchIntent(id, "pc-q35-10.0") }, 2},
		{"jailed boot", func() error {
			return s.WriteJailedLaunchIntent(t.Context(), id, uuid.NewV7().String(), strings.Repeat("ab", 32), "pc-q35-10.0")
		}, 3},
		{"jailed maintenance", func() error {
			return s.WriteJailedLaunchIntent(t.Context(), id, uuid.NewV7().String(), strings.Repeat("ab", 32), "")
		}, 3},
	}
	for i, st := range steps {
		if err := st.launch(); err != nil {
			t.Fatalf("%s: %v", st.name, err)
		}
		// Read from the disk: the intent's write carries the epoch.
		if m := read(); m.DiskEpoch != st.epoch || m.QEMU == nil || m.RestoredFrom != RestoredDisk {
			t.Fatalf("%s: epoch %d restored %q qemu %v, want epoch %d, disk", st.name, m.DiskEpoch, m.RestoredFrom, m.QEMU, st.epoch)
		}
		if err := s.CommitStopped(id, int64(1000+i)); err != nil {
			t.Fatal(err)
		}
	}
}

// TestVMMetaMemoryJSON: the Phase 5 memory fields round-trip, are omitted when
// zero, and a record written before them reads as zero values.
func TestVMMetaMemoryJSON(t *testing.T) {
	rec := &MemoryRecord{MemoryID: "mem_1", SizeBytes: 42, CreatedAtUnixMs: 7, DiskEpoch: 3, QEMUVersion: "10.0.0",
		Machine: "pc-q35-10.0", CPUModel: "Haswell-noTSX", VCPUs: 2, MemoryMiB: 2048, DiskGiB: 10, KeyID: "kid"}
	in := VMMeta{SandboxID: "bx_55555555", DiskEpoch: 3, RestoredFrom: RestoredMemory, Memory: rec, MemoryRefused: "no_key"}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var back VMMeta
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.DiskEpoch != 3 || back.RestoredFrom != RestoredMemory || back.MemoryRefused != "no_key" || back.Memory == nil || *back.Memory != *rec {
		t.Fatalf("round trip: %+v (memory %+v)", back, back.Memory)
	}
	raw, err = json.Marshal(VMMeta{SandboxID: "bx_55555555"})
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"diskEpoch", "restoredFrom", `"memory"`, "memoryRefused"} {
		if strings.Contains(string(raw), field) {
			t.Errorf("zero %s is written: %s", field, raw)
		}
	}
	var legacy VMMeta
	if err := json.Unmarshal([]byte(`{"sandboxId":"bx_55555555","image":"img-v0"}`), &legacy); err != nil ||
		legacy.DiskEpoch != 0 || legacy.RestoredFrom != "" || legacy.Memory != nil || legacy.MemoryRefused != "" {
		t.Fatalf("old record: %+v, %v", legacy, err)
	}
}

// TestVMMetaMemoryValidated: a manifest with an unknown restoredFrom or a
// memory record with a bad id is refused like any other nonsense value.
func TestVMMetaMemoryValidated(t *testing.T) {
	s, id := memoryTestVM(t)
	good, err := s.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*VMMeta){
		"restoredFrom": func(m *VMMeta) { m.RestoredFrom = "tape" },
		"memory id":    func(m *VMMeta) { m.Memory = &MemoryRecord{MemoryID: "a/b"} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			bad := good
			mutate(&bad)
			if err := validateVMMeta(bad, id); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	ok := good
	ok.Memory, ok.RestoredFrom = &MemoryRecord{MemoryID: "mem_ok"}, RestoredMemory
	if err := validateVMMeta(ok, id); err != nil {
		t.Fatalf("valid record refused: %v", err)
	}
}

// TestMemoryFileLifecycle: the file is created 0600 in a 0700 directory,
// never over an existing one, and removed (one or all) with the directory
// synced; removing nothing is no error.
func TestMemoryFileLifecycle(t *testing.T) {
	s, id := memoryTestVM(t)
	f, err := s.CreateMemoryFile(id, "mem_a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("sealed"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	path := filepath.Join(s.VMDir(id), "memory", "mem_a"+MemoryFileExt)
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("file %v, %v; want mode 0600", fi, err)
	}
	di, err := os.Stat(filepath.Dir(path))
	if err != nil || di.Mode().Perm() != 0o700 {
		t.Fatalf("dir %v, %v; want mode 0700", di, err)
	}
	if _, err := s.CreateMemoryFile(id, "mem_a"); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("second create: %v, want ErrExist", err)
	}
	if _, err := s.CreateMemoryFile(id, "../x"); err == nil {
		t.Fatal("a bad memory id was accepted")
	}
	g, err := s.CreateMemoryFile(id, "mem_b")
	if err != nil {
		t.Fatal(err)
	}
	g.Close()
	if err := s.SyncMemoryDir(id); err != nil {
		t.Fatal(err)
	}
	if n, err := s.RemoveMemoryFiles(id, "mem_other"); err != nil || n != 0 {
		t.Fatalf("remove another id: %d, %v", n, err)
	}
	if n, err := s.RemoveMemoryFiles(id, "mem_a"); err != nil || n != 1 {
		t.Fatalf("remove mem_a: %d, %v", n, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("mem_a still there: %v", err)
	}
	if n, err := s.RemoveMemoryFiles(id, ""); err != nil || n != 1 {
		t.Fatalf("remove all: %d, %v", n, err)
	}
	if n, err := s.RemoveMemoryFiles(id, ""); err != nil || n != 0 {
		t.Fatalf("remove all again: %d, %v", n, err)
	}
	// RemoveVM takes the directory, files and all.
	h, err := s.CreateMemoryFile(id, "mem_c")
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	if err := s.RemoveVM(id); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.VMDir(id)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("vm dir after RemoveVM: %v", err)
	}
}

// TestCommitSuspended: the stop record carries the memory outcome in the same
// write; CommitStopped leaves it; CommitMemoryDropped clears the record only.
func TestCommitSuspended(t *testing.T) {
	s, id := memoryTestVM(t)
	if err := s.WriteLaunchIntent(id, "pc-q35-10.0"); err != nil {
		t.Fatal(err)
	}
	rec := &MemoryRecord{MemoryID: "mem_1", SizeBytes: 10, DiskEpoch: 1}
	if err := s.CommitSuspended(id, 2000, rec, "x"); err == nil {
		t.Fatal("a record with a refusal was accepted")
	}
	if err := s.CommitSuspended(id, 2000, rec, ""); err != nil {
		t.Fatal(err)
	}
	m, err := s.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	if !m.Stopped() || m.Memory == nil || *m.Memory != *rec || m.MemoryRefused != "" {
		t.Fatalf("after CommitSuspended: stopped %v memory %+v refused %q", m.Stopped(), m.Memory, m.MemoryRefused)
	}
	if err := s.CommitMemoryDropped(id); err != nil {
		t.Fatal(err)
	}
	if m, _ = s.ReadVM(id); m.Memory != nil || !m.Stopped() {
		t.Fatalf("after drop: memory %+v stopped %v", m.Memory, m.Stopped())
	}
	if err := s.WriteLaunchIntent(id, "pc-q35-10.0"); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitSuspended(id, 2001, nil, "guest"); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLaunchIntent(id, "pc-q35-10.0"); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitStopped(id, 2002); err != nil {
		t.Fatal(err)
	}
	if m, _ = s.ReadVM(id); m.MemoryRefused != "guest" || m.Memory != nil {
		t.Fatalf("a plain stop changed the memory outcome: %+v refused %q", m.Memory, m.MemoryRefused)
	}
}
