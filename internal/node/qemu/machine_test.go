package qemu

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
)

// query-machines-8.2.2-0ubuntu1.20.json is the return array of a real
// query-machines, captured from Ubuntu 24.04's QEMU 8.2.2 (Debian
// 1:8.2.2+ds-0ubuntu1.20) in p5-a's AWS run 1: it puts the q35 alias on both
// pc-q35-noble and pc-q35-8.2. query-machines-no-q35-alias.json is written by
// hand from the shape qapi/machine.json documents.
func TestResolveQ35Machine(t *testing.T) {
	file := func(name string) []byte {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	v82 := qmp.Version{Major: 8, Minor: 2, Micro: 2}
	v90 := qmp.Version{Major: 9, Minor: 0}
	v100 := qmp.Version{Major: 10, Minor: 0}
	tests := []struct {
		name    string
		reply   []byte
		version qmp.Version
		want    string
		wantErr string
	}{
		{name: "ubuntu qemu 8.2.2 capture, two aliases", reply: file("query-machines-8.2.2-0ubuntu1.20.json"), version: v82, want: "pc-q35-8.2"},
		{name: "capture with another version", reply: file("query-machines-8.2.2-0ubuntu1.20.json"), version: v90, wantErr: "2 machines with alias q35"},
		{name: "one alias", reply: []byte(`[{"name":"pc-i440fx-10.0","alias":"pc"},{"name":"pc-q35-10.0","alias":"q35"},{"name":"pc-q35-9.2"}]`), version: v100, want: "pc-q35-10.0"},
		{name: "one alias, version not consulted", reply: []byte(`[{"name":"pc-q35-9.2","alias":"q35"}]`), version: v100, want: "pc-q35-9.2"},
		{name: "one distribution alias", reply: []byte(`[{"name":"pc-q35-noble","alias":"q35"},{"name":"pc-q35-8.2"}]`), version: v82, wantErr: "not a versioned"},
		{name: "no q35 alias", reply: file("query-machines-no-q35-alias.json"), version: v82, wantErr: "no machine with alias q35"},
		{name: "empty list", reply: []byte(`[]`), version: v82, wantErr: "no machine with alias q35"},
		{name: "two aliases, none upstream", reply: []byte(`[{"name":"pc-q35-noble","alias":"q35"},{"name":"pc-q35-noble-v2","alias":"q35"},{"name":"pc-q35-8.2"}]`), version: v82, wantErr: "2 machines with alias q35"},
		{name: "two versioned aliases, other version", reply: []byte(`[{"name":"pc-q35-8.2","alias":"q35"},{"name":"pc-q35-9.0","alias":"q35"}]`), version: v100, wantErr: "2 machines"},
		{name: "two versioned aliases, matching version", reply: []byte(`[{"name":"pc-q35-8.2","alias":"q35"},{"name":"pc-q35-9.0","alias":"q35"}]`), version: v90, want: "pc-q35-9.0"},
		{name: "two aliases, zero version", reply: []byte(`[{"name":"pc-q35-noble","alias":"q35"},{"name":"pc-q35-8.2","alias":"q35"}]`), wantErr: "2 machines"},
		{name: "two aliases, negative version", reply: []byte(`[{"name":"pc-q35-noble","alias":"q35"},{"name":"pc-q35-8.2","alias":"q35"}]`), version: qmp.Version{Major: -8, Minor: 2}, wantErr: "2 machines"},
		{name: "alias names a non-versioned type", reply: []byte(`[{"name":"q35","alias":"q35"}]`), version: v82, wantErr: "not a versioned"},
		{name: "odd characters", reply: []byte(`[{"name":"pc-q35-8.2,accel=tcg","alias":"q35"}]`), version: v82, wantErr: "not a versioned"},
		{name: "shell characters", reply: []byte(`[{"name":"pc-q35-8.2;x","alias":"q35"}]`), version: v82, wantErr: "not a versioned"},
		{name: "not json", reply: []byte(`nope`), version: v82, wantErr: "query-machines reply"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ResolveQ35Machine(tt.reply, tt.version)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("ResolveQ35Machine = %q, %v; want error containing %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("ResolveQ35Machine = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

func TestValidMachineName(t *testing.T) {
	for name, want := range map[string]bool{
		"pc-q35-8.2": true, "pc-q35-10.0": true, "pc-q35-2.12": true, "pc-q35-10": true, "pc-q35-8.2.1": true,
		"": false, "q35": false, "pc-q35-": false, "pc-q35-.": false, "pc-q35-8.": false, "pc-q35-8..2": false,
		"pc-q35-8.2,accel=tcg": false, "pc-q35-8.2 ": false, "pc-q35-a": false, "pc-i440fx-8.2": false,
		"pc-q35-8.2\n": false, "pc-q35-123456789012345678901234567890": false, "PC-Q35-8.2": false,
	} {
		if got := ValidMachineName(name); got != want {
			t.Errorf("ValidMachineName(%q) = %t, want %t", name, got, want)
		}
	}
}

// machineOf returns the value following "-machine" in argv.
func machineOf(t *testing.T, argv []string) string {
	t.Helper()
	i := slices.Index(argv, "-machine")
	if i < 0 || i+1 >= len(argv) {
		t.Fatalf("no -machine in %v", argv)
	}
	if slices.Index(argv[i+1:], "-machine") >= 0 {
		t.Fatalf("-machine twice in %v", argv)
	}
	return argv[i+1]
}

// TestGuestBootsCarryTheVersionedMachine: both guest argv builders emit the
// versioned name; maintenance (jailed and plain) keeps the alias, and an empty
// Machine is the alias.
func TestGuestBootsCarryTheVersionedMachine(t *testing.T) {
	cfg := testConfig(t)
	cfg.Network = testNetwork(t)
	cfg.Machine = "pc-q35-10.0"
	plain, err := cfg.Args()
	if err != nil {
		t.Fatal(err)
	}
	jailed, err := cfg.JailedArgs()
	if err != nil {
		t.Fatal(err)
	}
	maint, err := cfg.MaintenanceArgs()
	if err != nil {
		t.Fatal(err)
	}
	plainMaint, err := cfg.PlainMaintenanceArgs()
	if err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		argv []string
		want string
	}{
		"plain":             {plain, "pc-q35-10.0,accel=kvm"},
		"jailed":            {jailed, "pc-q35-10.0,accel=kvm"},
		"maintenance":       {maint, "q35,accel=kvm"},
		"plain maintenance": {plainMaint, "q35,accel=kvm"},
		"probe":             {probeArgv("qemu", CPUOption{Model: "Haswell-noTSX"}, "/s"), "q35,accel=kvm"},
	} {
		if got := machineOf(t, tt.argv); got != tt.want {
			t.Errorf("%s: -machine %q, want %q", name, got, tt.want)
		}
	}
	cfg.Machine = ""
	argv, err := cfg.JailedArgs()
	if err != nil {
		t.Fatal(err)
	}
	if got := machineOf(t, argv); got != "q35,accel=kvm" {
		t.Errorf("empty Machine: -machine %q, want the alias", got)
	}
	if got := (Config{}).EffectiveMachine(); got != "q35" {
		t.Errorf("EffectiveMachine() = %q", got)
	}
	if got := (Config{Machine: "pc-q35-8.2"}).EffectiveMachine(); got != "pc-q35-8.2" {
		t.Errorf("EffectiveMachine() = %q", got)
	}
}

// TestConfigRejectsOddMachine: a Machine that could smuggle another option
// into -machine never reaches an argv.
func TestConfigRejectsOddMachine(t *testing.T) {
	for _, machine := range []string{"pc-q35-8.2,accel=tcg", "pc-i440fx-8.2", "microvm", "pc-q35-x", "q35,accel=tcg"} {
		cfg := testConfig(t)
		cfg.Machine = machine
		if _, err := cfg.Args(); err == nil || !strings.Contains(err.Error(), "machine type") {
			t.Errorf("Args with Machine %q = %v, want a machine type error", machine, err)
		}
	}
	cfg := testConfig(t)
	cfg.Machine = "q35"
	if _, err := cfg.Args(); err != nil {
		t.Errorf("Args with the alias: %v", err)
	}
}

// TestQueryQ35Machine runs QueryQ35Machine over a real QMP connection to the
// in-process fake, whose greeting says QEMU 8.2.2: one q35 alias gives its
// name, two give the upstream pc-q35-8.2 of the greeting's version (the
// Ubuntu capture included), no alias and a QMP error reply are errors, and
// the only command asked is query-machines.
func TestQueryQ35Machine(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "query-machines-8.2.2-0ubuntu1.20.json"))
	if err != nil {
		t.Fatal(err)
	}
	var ubuntu []any
	if err := json.Unmarshal(raw, &ubuntu); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		machines []any
		failCmd  string
		want     string
		wantErr  string
	}{
		{name: "one alias", machines: []any{
			map[string]any{"name": "pc-i440fx-10.0", "alias": "pc"},
			map[string]any{"name": "pc-q35-10.0", "alias": "q35"},
		}, want: "pc-q35-10.0"},
		{name: "ubuntu capture", machines: ubuntu, want: "pc-q35-8.2"},
		{name: "two aliases, upstream first", machines: []any{
			map[string]any{"name": "pc-q35-8.2", "alias": "q35"},
			map[string]any{"name": "pc-q35-noble", "alias": "q35"},
		}, want: "pc-q35-8.2"},
		{name: "two aliases, none upstream", machines: []any{
			map[string]any{"name": "pc-q35-noble", "alias": "q35"},
			map[string]any{"name": "pc-q35-10.0", "alias": "q35"},
		}, wantErr: "none is pc-q35-8.2"},
		{name: "no alias", machines: []any{map[string]any{"name": "pc-q35-10.0"}}, wantErr: "no machine with alias q35"},
		{name: "empty", machines: []any{}, wantErr: "no machine with alias q35"},
		{name: "odd name", machines: []any{map[string]any{"name": "pc-q35-1;x", "alias": "q35"}}, wantErr: "not a versioned"},
		{name: "qmp error", failCmd: "query-machines", wantErr: "injected failure of query-machines"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := bitmapStartFake(t)
			f.machines, f.failCmd = tt.machines, tt.failCmd
			got, err := QueryQ35Machine(t.Context(), f.dial(t))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("QueryQ35Machine = %q, %v; want error containing %q", got, err, tt.wantErr)
				}
			} else if err != nil || got != tt.want {
				t.Fatalf("QueryQ35Machine = %q, %v; want %q", got, err, tt.want)
			}
			if log := f.log(); len(log) != 1 || log[0] != "query-machines" {
				t.Fatalf("commands %v, want exactly query-machines", log)
			}
		})
	}
}
