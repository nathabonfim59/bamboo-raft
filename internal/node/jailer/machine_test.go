package jailer

import (
	"errors"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
)

func TestValidMachine(t *testing.T) {
	for name, want := range map[string]bool{
		"pc-q35-8.2": true, "pc-q35-10.0": true, "pc-q35-10": true, "pc-q35-8.2.1": true,
		"": false, "q35": false, "pc-q35-": false, "pc-q35-8.": false, "pc-q35-8..2": false,
		"pc-q35-8.2,accel=tcg": false, "pc-i440fx-8.2": false, "pc-q35-8.2\n": false, "pc-q35-a": false,
		"pc-q35-123456789012345678901234567890": false,
	} {
		if got := ValidMachine(name); got != want {
			t.Errorf("ValidMachine(%q) = %t, want %t", name, got, want)
		}
	}
}

// TestValidateArgsMachine: the accepted -machine value of a guest launch is
// the alias until a machine is configured and exactly "<machine>,accel=kvm"
// after; maintenance launches always take the alias.
func TestValidateArgsMachine(t *testing.T) {
	const versioned = "pc-q35-10.0,accel=kvm"
	tests := []struct {
		name        string
		maintenance bool
		machine     string // LaunchSpec.machine, as Manager.Start sets it
		value       string
		ok          bool
	}{
		{"guest alias, none configured", false, "", "q35,accel=kvm", true},
		{"guest versioned, none configured", false, "", versioned, false},
		{"guest versioned", false, "pc-q35-10.0", versioned, true},
		{"guest alias once configured", false, "pc-q35-10.0", "q35,accel=kvm", false},
		{"guest other version", false, "pc-q35-10.0", "pc-q35-9.2,accel=kvm", false},
		{"guest extra property", false, "pc-q35-10.0", versioned + ",usb=on", false},
		{"guest accelerator list", false, "pc-q35-10.0", "pc-q35-10.0,accel=kvm:tcg", false},
		{"guest no accelerator", false, "pc-q35-10.0", "pc-q35-10.0", false},
		{"maintenance alias, configured", true, "pc-q35-10.0", "q35,accel=kvm", true},
		{"maintenance versioned, configured", true, "pc-q35-10.0", versioned, false},
		{"maintenance alias, none configured", true, "", "q35,accel=kvm", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := jailerSpec(t, jailerArgvID)
			if tt.maintenance {
				spec = jailerMaintSpec(t, jailerArgvID)
			}
			spec.machine = tt.machine
			qcow, err := validateDiskChain(spec)
			if err != nil {
				t.Fatal(err)
			}
			spec.Args = jailerArgvReplace(spec.Args, "-machine", 0, tt.value)
			err = validateArgs(spec, qcow)
			if (err == nil) != tt.ok {
				t.Fatalf("validateArgs = %v, want ok=%t", err, tt.ok)
			}
			if err != nil && !strings.Contains(err.Error(), "-machine") {
				t.Fatalf("error %q does not name -machine", err)
			}
		})
	}
}

// TestRecoveredArgvMachine: recovery validates against the machine recorded
// for the VM; an empty record (a VM booted before the type was recorded) is the
// alias, and the other form is refused.
func TestRecoveredArgvMachine(t *testing.T) {
	spec := jailerSpec(t, jailerLaunchID, jailerQCOW("", 0), jailerQCOW("/base.qcow2", 0))
	alias := spec.Args
	versioned := jailerArgvReplace(alias, "-machine", 0, "pc-q35-8.2,accel=kvm")
	tests := []struct {
		name    string
		args    []string
		machine string
		ok      bool
	}{
		{"alias, no record", alias, "", true},
		{"versioned, recorded", versioned, "pc-q35-8.2", true},
		{"versioned, no record", versioned, "", false},
		{"alias, versioned record", alias, "pc-q35-8.2", false},
		{"other version", versioned, "pc-q35-9.2", false},
		{"invalid record", versioned, "pc-q35-8.2,accel=tcg", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateArgvMachine(jailerLaunchID, tt.args, spec.Disks, tt.machine); (err == nil) != tt.ok {
				t.Fatalf("ValidateArgvMachine = %v, want ok=%t", err, tt.ok)
			}
		})
	}
}

// TestSetMachine: SetMachine refuses anything but a versioned type and, once
// set, Manager.Start copies it into the spec it validates: a guest Start
// refuses the q35 alias and takes the versioned type; a maintenance Start
// still takes the alias. Each Start passes validation and then stops at the
// injected pre-spawn failure, so no process or privilege is needed.
func TestSetMachine(t *testing.T) {
	env := newJailerEnv(t)
	m := env.open(t)
	defer m.Close()
	for _, bad := range []string{"", "q35", "pc-q35-8.2,accel=tcg", "pc-i440fx-8.2"} {
		if err := m.SetMachine(bad); err == nil {
			t.Errorf("SetMachine(%q) accepted", bad)
		}
	}
	if err := m.SetMachine("pc-q35-10.0"); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected before spawn")
	env.stages.failAt, env.stages.err = stageSpawn, injected

	start := func(spec LaunchSpec) error {
		child, err := m.Start(t.Context(), spec)
		if child != nil {
			t.Fatalf("Start returned a child: %v", child)
		}
		return err
	}
	guest := jailerSpec(t, jailerArgvID)
	if err := start(guest); err == nil || errors.Is(err, injected) || !strings.Contains(err.Error(), "-machine") {
		t.Fatalf("guest Start with the q35 alias = %v, want a -machine refusal", err)
	}
	guest.Args = jailerArgvReplace(guest.Args, "-machine", 0, "pc-q35-10.0,accel=kvm")
	if err := start(guest); !errors.Is(err, injected) {
		t.Fatalf("guest Start with the versioned type = %v, want to reach the injected failure", err)
	}
	if err := start(jailerMaintSpec(t, jailerArgvID)); !errors.Is(err, injected) {
		t.Fatalf("maintenance Start with the alias = %v, want to reach the injected failure", err)
	}
}

// TestValidMachineMatchesQEMU: ValidMachine (the jailer's independent check of
// an argv) and qemu.ValidMachineName (the check on what the node builds) are
// one rule written twice; every name gets the same answer from both.
func TestValidMachineMatchesQEMU(t *testing.T) {
	for _, name := range []string{
		"pc-q35-8.2", "pc-q35-10.0", "pc-q35-10", "pc-q35-8.2.1", "pc-q35-2.12",
		"", "q35", "pc-q35-", "pc-q35-.", "pc-q35-8.", "pc-q35-.8", "pc-q35-8..2", "pc-q35-a", "pc-q35-8.2a",
		"pc-q35-8.2,accel=tcg", "pc-q35-8.2 ", " pc-q35-8.2", "pc-q35-8.2\n", "pc-q35-8.2\x00", "PC-Q35-8.2",
		"pc-i440fx-8.2", "microvm", "pc-q35-123456789012345678901234567890", "pc-q35-" + strings.Repeat("1", 25),
		"pc-q35-٣.٢", "pc-q35-8.2;rm",
		// Ubuntu's own q35 machine types and alias: never valid.
		"pc-q35-noble", "pc-q35-noble-v2", "ubuntu-q35", "pc-q35-jammy-maxcpus",
	} {
		if j, q := ValidMachine(name), qemu.ValidMachineName(name); j != q {
			t.Errorf("%q: jailer.ValidMachine = %t, qemu.ValidMachineName = %t", name, j, q)
		}
	}
}
