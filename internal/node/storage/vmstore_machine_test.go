package storage

import (
	"encoding/json/v2"
	"strings"
	"testing"

	"uuid"
)

// TestLaunchIntentRecordsMachine: a guest boot's launch intent records the
// machine type in the same write; a launch that boots no guest (machine "")
// leaves the last boot's value; the next guest boot replaces it.
func TestLaunchIntentRecordsMachine(t *testing.T) {
	s, _ := stopTestStore(t)
	id := "bx_44444444"
	poolTestVM(t, s, id, false, "")

	read := func() VMMeta {
		t.Helper()
		m, err := s.ReadVM(id)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	if m := read(); m.Machine != "" {
		t.Fatalf("new VM machine %q, want empty", m.Machine)
	}
	if err := s.WriteLaunchIntent(id, "pc-q35-10.0"); err != nil {
		t.Fatal(err)
	}
	if m := read(); m.Machine != "pc-q35-10.0" || m.QEMU == nil {
		t.Fatalf("after boot intent: machine %q qemu %v", m.Machine, m.QEMU)
	}
	if err := s.CommitStopped(id, 1234); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLaunchIntent(id, ""); err != nil { // maintenance
		t.Fatal(err)
	}
	if m := read(); m.Machine != "pc-q35-10.0" {
		t.Fatalf("a maintenance intent changed the machine to %q", m.Machine)
	}
	if err := s.CommitStopped(id, 1235); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLaunchIntent(id, "pc-q35-11.0"); err != nil {
		t.Fatal(err)
	}
	if m := read(); m.Machine != "pc-q35-11.0" {
		t.Fatalf("after the next boot machine %q, want pc-q35-11.0", m.Machine)
	}
}

// TestJailedLaunchIntentRecordsMachine is the jailed twin of the test above.
func TestJailedLaunchIntentRecordsMachine(t *testing.T) {
	s, _ := storageJailFixture(t, nil, nil)
	attempt, sha := uuid.NewV7().String(), strings.Repeat("ab", 32)
	if err := s.WriteJailedLaunchIntent(t.Context(), storageJailID, attempt, sha, "pc-q35-8.2"); err != nil {
		t.Fatal(err)
	}
	m, err := s.ReadVM(storageJailID)
	if err != nil {
		t.Fatal(err)
	}
	if m.Machine != "pc-q35-8.2" || m.QEMU == nil || m.QEMU.JailAttempt != attempt {
		t.Fatalf("machine %q qemu %+v", m.Machine, m.QEMU)
	}
}

// TestVMMetaMachineJSON: the field round-trips, is omitted when empty, and a
// record written before it existed reads as empty.
func TestVMMetaMachineJSON(t *testing.T) {
	raw, err := json.Marshal(VMMeta{SandboxID: "bx_55555555", Machine: "pc-q35-10.0"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"machine":"pc-q35-10.0"`) {
		t.Fatalf("json %s lacks machine", raw)
	}
	var back VMMeta
	if err := json.Unmarshal(raw, &back); err != nil || back.Machine != "pc-q35-10.0" {
		t.Fatalf("round trip: %+v, %v", back, err)
	}
	raw, err = json.Marshal(VMMeta{SandboxID: "bx_55555555"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "machine\"") {
		t.Fatalf("empty machine is written: %s", raw)
	}
	old := `{"sandboxId":"bx_55555555","image":"img-v0"}`
	var legacy VMMeta
	if err := json.Unmarshal([]byte(old), &legacy); err != nil || legacy.Machine != "" {
		t.Fatalf("old record: %+v, %v", legacy, err)
	}
}
