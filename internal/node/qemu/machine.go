package qemu

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
)

// DefaultMachine is the q35 alias. It is the machine of the CPU probe and of
// the maintenance launches, which hold no guest state, and what a guest boot
// uses when Config.Machine is empty (tests and the dev fallback). It is never
// what a production guest boots with: the alias means another machine after a
// QEMU upgrade, and a memory snapshot loads only into the machine type it was
// saved from, so production boots use the versioned name ResolveQ35Machine
// finds at node start.
const DefaultMachine = "q35"

// machineVersionedPrefix starts every versioned q35 machine type.
const machineVersionedPrefix = "pc-q35-"

// ValidMachineName reports whether name is a versioned q35 machine type that
// may be put into an argv: "pc-q35-" followed by one or more dot-separated runs
// of decimal digits ("pc-q35-8.2", "pc-q35-10.0"). The jailer applies the same
// rule to the argv it accepts (jailer.ValidMachine, written again on purpose so
// it is independent of this builder); jailer.TestValidMachineMatchesQEMU keeps
// the two equal.
func ValidMachineName(name string) bool {
	rest, ok := strings.CutPrefix(name, machineVersionedPrefix)
	if !ok || len(name) > 32 {
		return false
	}
	for part := range strings.SplitSeq(rest, ".") {
		if part == "" || strings.Trim(part, "0123456789") != "" {
			return false
		}
	}
	return true
}

// machineArg renders the -machine value of a guest boot: the versioned type of
// Config.Machine (DefaultMachine when empty), always on the KVM accelerator
// alone (no TCG fallback). It is the only place a guest boot's -machine value
// is built.
func (c Config) machineArg() string {
	return guestMachineArg(c.Machine)
}

func guestMachineArg(machine string) string {
	if machine == "" {
		machine = DefaultMachine
	}
	return machine + ",accel=kvm"
}

// EffectiveMachine returns the machine type a guest boot of c uses: Machine,
// or DefaultMachine when empty. The node records it for every boot.
func (c Config) EffectiveMachine() string {
	if c.Machine == "" {
		return DefaultMachine
	}
	return c.Machine
}

// validateMachine rejects a Machine that is neither empty, the alias, nor a
// versioned q35 type, before it can reach an argv.
func (c Config) validateMachine() error {
	if c.Machine == "" || c.Machine == DefaultMachine || ValidMachineName(c.Machine) {
		return nil
	}
	return fmt.Errorf("qemu: invalid machine type %q", c.Machine)
}

// machineInfo is one entry of query-machines' return (QEMU qapi/machine.json,
// MachineInfo). alias is absent for a machine without one.
type machineInfo struct {
	Name  string `json:"name"`
	Alias string `json:"alias"`
}

// ResolveQ35Machine returns the versioned machine type the q35 alias names in
// a query-machines reply (a JSON array of MachineInfo) of the QEMU whose
// version is version (the QMP greeting's).
//
// One machine with the alias: its name, which must be a versioned q35 type.
// Several (a distribution build may put the alias on its own machine type as
// well, as Ubuntu's QEMU 8.2 does on pc-q35-noble and pc-q35-8.2): the one
// named upstream for this QEMU, pc-q35-<major>.<minor>, which stays the same
// across rebuilds of that QEMU where a distribution's name need not. It fails
// when no machine has the alias, or several do and none is the upstream name.
func ResolveQ35Machine(reply []byte, version qmp.Version) (string, error) {
	var machines []machineInfo
	if err := json.Unmarshal(reply, &machines); err != nil {
		return "", fmt.Errorf("qemu: query-machines reply: %w", err)
	}
	return pickQ35(machines, version)
}

func pickQ35(machines []machineInfo, version qmp.Version) (string, error) {
	var found []string
	for _, m := range machines {
		if m.Alias == DefaultMachine {
			found = append(found, m.Name)
		}
	}
	switch len(found) {
	case 0:
		return "", errors.New("qemu: query-machines lists no machine with alias q35; cannot pin the guest machine type")
	case 1:
		if !ValidMachineName(found[0]) {
			return "", fmt.Errorf("qemu: the q35 alias names %q, not a versioned pc-q35-X.Y machine type", found[0])
		}
		return found[0], nil
	}
	upstream := fmt.Sprintf("%s%d.%d", machineVersionedPrefix, version.Major, version.Minor)
	if !ValidMachineName(upstream) || !slices.Contains(found, upstream) {
		return "", fmt.Errorf("qemu: query-machines lists %d machines with alias q35 (%s) and none is %s, the upstream name for QEMU %d.%d",
			len(found), strings.Join(found, ", "), upstream, version.Major, version.Minor)
	}
	return upstream, nil
}

// QueryQ35Machine asks a verified QMP connection which versioned machine type
// the q35 alias is on this QEMU binary (query-machines, with the version of
// the connection's greeting; see ResolveQ35Machine). Both CPU probes call it
// on the connection they already hold, so no extra QEMU is started.
func QueryQ35Machine(ctx context.Context, client *qmp.Client) (string, error) {
	var machines []machineInfo
	if err := client.Execute(ctx, "query-machines", nil, &machines); err != nil {
		return "", fmt.Errorf("qemu: query-machines: %w", err)
	}
	return pickQ35(machines, client.Greeting().Version)
}
