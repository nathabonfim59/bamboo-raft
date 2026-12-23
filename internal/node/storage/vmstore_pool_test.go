package storage

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// poolTestVM creates a VM with the pool fields set and returns its id.
func poolTestVM(t *testing.T, s *Store, id string, pool bool, machineID string) {
	t.Helper()
	meta := VMMeta{
		SandboxID: id,
		Image:     "img-v0",
		Resources: Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: testGiB},
		VsockCID:  7,
		Pool:      pool,
		MachineID: machineID,
	}
	img := Image{ID: "img-v0", Dir: filepath.Join(s.ImageDir(), "img-v0"), RootVirtualSize: testGiB << 30, RootVirtualSizeGiB: testGiB}
	if err := s.CreateVM(t.Context(), meta, img); err != nil {
		t.Fatal(err)
	}
}

// TestVMMetaPoolSurvivesRewrites: pool and machine id are in vm.json and stay
// through the writes of a VM's life; CommitAssigned changes pool, assigned and
// hostname in one write and only for a pool VM.
func TestVMMetaPoolSurvivesRewrites(t *testing.T) {
	const mid = "0123456789abcdef0123456789abcdef"
	s, _ := stopTestStore(t)
	id := "bx_33333333"
	poolTestVM(t, s, id, true, mid)

	if err := s.WriteLaunchIntent(id, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.SetVMError(id, "boom"); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitStopped(id, 1234); err != nil {
		t.Fatal(err)
	}
	got, err := s.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Pool || got.Assigned || got.MachineID != mid || got.Hostname != "" {
		t.Fatalf("after rewrites: pool=%v assigned=%v machine=%q hostname=%q", got.Pool, got.Assigned, got.MachineID, got.Hostname)
	}

	if err := s.CommitAssigned(id, "sandbox-a"); err != nil {
		t.Fatal(err)
	}
	got, err = s.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Pool || !got.Assigned || got.Hostname != "sandbox-a" || got.MachineID != mid {
		t.Fatalf("after CommitAssigned: pool=%v assigned=%v hostname=%q machine=%q", got.Pool, got.Assigned, got.Hostname, got.MachineID)
	}
	if err := s.CommitAssigned(id, "sandbox-b"); !errors.Is(err, ErrNotPool) {
		t.Fatalf("CommitAssigned of an assigned VM: %v, want ErrNotPool", err)
	}
	if got, _ = s.ReadVM(id); got.Hostname != "sandbox-a" {
		t.Errorf("a refused CommitAssigned changed the hostname to %q", got.Hostname)
	}

	plain := "bx_44444444"
	poolTestVM(t, s, plain, false, "")
	if err := s.CommitAssigned(plain, "x"); !errors.Is(err, ErrNotPool) {
		t.Fatalf("CommitAssigned of a plain VM: %v, want ErrNotPool", err)
	}
	if got, _ = s.ReadVM(plain); got.Hostname != "" || got.Assigned {
		t.Errorf("a refused CommitAssigned changed a plain VM: %+v", got)
	}
}

// TestVMMetaWithoutPoolFields: a vm.json written before Phase 5 reads as a
// plain VM, and a plain VM writes none of the new keys.
func TestVMMetaWithoutPoolFields(t *testing.T) {
	old := `{"schemaVersion":1,"sandboxId":"bx_55555555","image":"img-v0",
		"resources":{"vcpus":2,"memoryMib":2048,"diskGib":1},"vsockCID":7,"createdAtUnixMs":1}`
	var meta VMMeta
	if err := json.Unmarshal([]byte(old), &meta); err != nil {
		t.Fatal(err)
	}
	if err := validateVMMeta(meta, "bx_55555555"); err != nil {
		t.Fatalf("an old record is refused: %v", err)
	}
	if meta.Pool || meta.Assigned || meta.MachineID != "" {
		t.Errorf("old record: pool=%v assigned=%v machine=%q", meta.Pool, meta.Assigned, meta.MachineID)
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"pool"`, `"assigned"`, `"machineId"`} {
		if strings.Contains(string(raw), key) {
			t.Errorf("a plain VM writes %s: %s", key, raw)
		}
	}
}
