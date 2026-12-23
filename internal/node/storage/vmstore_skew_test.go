package storage

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
)

// skewRawSchema reads the schemaVersion of vms/<id>/vm.json as written.
func skewRawSchema(t *testing.T, s *Store, id string) int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(s.dataDir, vmsDir, id, manifestName))
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		SchemaVersion int `json:"schemaVersion"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return v.SchemaVersion
}

// skewOlderNodeReads is the one rule an older node (before the versioned
// machine type) applies to a manifest's version: its validateVMMeta reads only
// schemaVersion 1. Anything else is an unreadable manifest to it, which it
// never rewrites; with the VM's jail reservation present it refuses to start.
func skewOlderNodeReads(version int) bool { return version == 1 }

// TestManifestSchemaFollowsLiveQEMU: vm.json is version 2 from the launch
// intent of a boot of a versioned machine (written before QEMU starts) until
// the commit that records QEMU gone, and version 1 otherwise, through every
// write that sets or clears the QEMU record. An older node can never read, and
// so never rewrite, a manifest while such a QEMU may exist.
func TestManifestSchemaFollowsLiveQEMU(t *testing.T) {
	s, _ := stopTestStore(t)
	id := "bx_66666666"
	poolTestVM(t, s, id, false, "")
	const machine = "pc-q35-8.2"
	steps := []struct {
		name string
		do   func() error
		want int
	}{
		{"created", func() error { return nil }, manifestSchema},
		{"launch intent (before QEMU starts)", func() error { return s.WriteLaunchIntent(id, machine) }, manifestSchemaLive},
		{"running", func() error { return s.CommitRunning(id, os.Getpid()) }, manifestSchemaLive},
		{"ready", func() error { _, err := s.CommitReady(id, 1000); return err }, manifestSchemaLive},
		{"save begins", func() error { return s.MarkSaving(id, "mem-1") }, manifestSchemaLive},
		{"stopped (QEMU proven gone)", func() error { return s.CommitStopped(id, 1001) }, manifestSchema},
		{"maintenance intent keeps the last boot's machine", func() error { return s.WriteLaunchIntent(id, "") }, manifestSchemaLive},
		{"maintenance stopped", func() error { return s.CommitStopped(id, 1002) }, manifestSchema},
		{"boot again", func() error { return s.WriteLaunchIntent(id, machine) }, manifestSchemaLive},
		{"fenced", func() error { return s.CommitFenced(id, 1003) }, manifestSchema},
		{"boot again", func() error { return s.WriteLaunchIntent(id, machine) }, manifestSchemaLive},
		{"suspended", func() error { return s.CommitSuspended(id, 1004, nil, "disabled") }, manifestSchema},
		{"memory resume intent", func() error { return s.WriteResumeLaunchIntent(id, machine, "mem-2") }, manifestSchemaLive},
		{"memory step interrupted", func() error { return s.CommitMemoryInterrupted(id, 1005, "interrupted") }, manifestSchema},
		{"boot with the q35 alias", func() error { return s.WriteLaunchIntent(id, aliasMachine) }, manifestSchema},
		{"alias stopped", func() error { return s.CommitStopped(id, 1006) }, manifestSchema},
	}
	for i, st := range steps {
		if err := st.do(); err != nil {
			t.Fatalf("step %d %s: %v", i, st.name, err)
		}
		got := skewRawSchema(t, s, id)
		if got != st.want {
			t.Fatalf("step %d %s: vm.json schemaVersion %d, want %d", i, st.name, got, st.want)
		}
		live := st.want == manifestSchemaLive
		if skewOlderNodeReads(got) == live {
			t.Fatalf("step %d %s: an older node reads it: %t, want %t", i, st.name, skewOlderNodeReads(got), !live)
		}
		// This node reads both versions, as a restart after a crash right
		// after this write would.
		if _, err := s.ReadVM(id); err != nil {
			t.Fatalf("step %d %s: ReadVM: %v", i, st.name, err)
		}
	}
}

// TestManifestSchemaCrashWindows: the two windows around a live QEMU. A crash
// after the launch intent and before QEMU starts leaves version 2 with a
// launching record and no process; one after QEMU ended and before the stop's
// commit leaves version 2 with the record of the dead process. Both are read
// by a node reopened on the same data (this version), never by an older one.
func TestManifestSchemaCrashWindows(t *testing.T) {
	for _, tt := range []struct {
		name  string
		steps func(s *Store, id string) error
		state QEMUState
	}{
		{"intent written, QEMU never started", func(s *Store, id string) error {
			return s.WriteLaunchIntent(id, "pc-q35-8.2")
		}, QEMULaunching},
		{"QEMU ended, stop not committed", func(s *Store, id string) error {
			if err := s.WriteLaunchIntent(id, "pc-q35-8.2"); err != nil {
				return err
			}
			return s.CommitRunning(id, os.Getpid())
		}, QEMURunning},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := stopTestStore(t)
			id := "bx_77777777"
			poolTestVM(t, s, id, false, "")
			if err := tt.steps(s, id); err != nil {
				t.Fatal(err)
			}
			// The crash: the store goes away without another write (the
			// cleanup's second Close only reports an error nobody reads).
			dataDir, imageDir := s.DataDir(), s.ImageDir()
			s.Close()
			re, err := Open(Config{DataDir: dataDir, ImageDir: imageDir, Imager: &stopImager{}})
			if err != nil {
				t.Fatal(err)
			}
			defer re.Close()
			if v := skewRawSchema(t, re, id); v != manifestSchemaLive || skewOlderNodeReads(v) {
				t.Fatalf("schemaVersion %d after the crash, want %d (unreadable to an older node)", v, manifestSchemaLive)
			}
			m, err := re.ReadVM(id)
			if err != nil {
				t.Fatalf("this node cannot read it: %v", err)
			}
			if m.QEMU == nil || m.QEMU.State != tt.state || m.Machine != "pc-q35-8.2" {
				t.Fatalf("record after the crash: qemu %+v machine %q", m.QEMU, m.Machine)
			}
		})
	}
}

// TestReadVMSchemaVersions: this node reads versions 1 and 2 and refuses any
// other.
func TestReadVMSchemaVersions(t *testing.T) {
	s, _ := stopTestStore(t)
	id := "bx_88888888"
	poolTestVM(t, s, id, false, "")
	path := filepath.Join(s.dataDir, vmsDir, id, manifestName)
	orig, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		version string
		ok      bool
	}{{"0", false}, {"1", true}, {"2", true}, {"3", false}} {
		raw := strings.Replace(string(orig), `"schemaVersion":1`, `"schemaVersion":`+tt.version, 1)
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := s.ReadVM(id)
		if (err == nil) != tt.ok {
			t.Fatalf("schemaVersion %s: ReadVM error %v, want ok=%t", tt.version, err, tt.ok)
		}
	}
}

// TestAliasMachineMatchesQEMU: the alias that keeps a manifest at version 1
// (the machine an older node launched with) is qemu.DefaultMachine.
func TestAliasMachineMatchesQEMU(t *testing.T) {
	if aliasMachine != qemu.DefaultMachine {
		t.Fatalf("storage alias %q, qemu.DefaultMachine %q", aliasMachine, qemu.DefaultMachine)
	}
}

// TestCommitRecoveredMachine: a live record an older node rewrote (no
// machine, version 1) gets the machine proven from its argv back, and with it
// version 2; any other record is left alone.
func TestCommitRecoveredMachine(t *testing.T) {
	s, _ := stopTestStore(t)
	id := "bx_99999999"
	poolTestVM(t, s, id, false, "")
	if err := s.CommitRecoveredMachine(id, "pc-q35-8.2"); err == nil {
		t.Fatal("a record without a QEMU record was repaired")
	}
	if err := s.WriteLaunchIntent(id, "pc-q35-8.2"); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitRecoveredMachine(id, "pc-q35-8.2"); err == nil {
		t.Fatal("a record that has its machine was repaired")
	}
	// The older node's rewrite: machine and the other new fields gone, version 1.
	path := filepath.Join(s.dataDir, vmsDir, id, manifestName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	delete(m, "machine")
	delete(m, "diskEpoch")
	delete(m, "restoredFrom")
	m["schemaVersion"] = 1
	if raw, err = json.Marshal(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", aliasMachine} {
		if err := s.CommitRecoveredMachine(id, bad); err == nil {
			t.Fatalf("machine %q was recorded", bad)
		}
	}
	if err := s.CommitRecoveredMachine(id, "pc-q35-8.2"); err != nil {
		t.Fatal(err)
	}
	got, err := s.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Machine != "pc-q35-8.2" || got.QEMU == nil {
		t.Fatalf("after the repair: machine %q qemu %v", got.Machine, got.QEMU)
	}
	if v := skewRawSchema(t, s, id); v != manifestSchemaLive {
		t.Fatalf("after the repair: schemaVersion %d, want %d", v, manifestSchemaLive)
	}
}
