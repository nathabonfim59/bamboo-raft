package node

import (
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	nodenet "github.com/nathabonfim59/bamboo-raft/internal/node/net"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
)

// jailKVMDirectRendered is a complete rendered ExecStart flag set, as
// kvm-harness-render.yml writes it.
func jailKVMDirectRendered() map[string]string {
	return map[string]string{
		"-server.addr": "127.0.0.1:7701", "-node.id": "kt-a1", "-node.token-file": "/etc/bbraft-kt-a1/node.token",
		"-node.data-dir": "/var/lib/bbraft-kt-a1", "-node.image-dir": "/var/lib/bbraft-kt-a1/images", "-node.default-image": "v1",
		"-node.cpu-model": "Haswell-noTSX", "-node.cpu-nested": "auto", "-node.boot-timeout": "2m",
		"-node.capacity-vcpus": "0", "-node.capacity-memory-mib": "0", "-node.capacity-disk-gib": "0",
		"-node.cpu-overcommit": "1.0", "-node.memory-overcommit": "1.0", "-node.disk-overcommit": "1.0",
		"-node.reserve-vcpus": "1", "-node.reserve-memory-mib": "1024", "-node.reserve-disk-gib": "1",
		"-node.network-mode": "tap", "-node.network-bridge": "bbraft0", "-node.network-prefix": "10.42.0.0/16",
		"-node.network-gateway": "10.42.0.1", "-node.network-resolvers": "1.1.1.1,9.9.9.9",
		"-node.ssh-ingress-addr": "203.0.113.1", "-node.ssh-ingress-iface": "up0", "-node.ssh-port-range": "30000-30010",
		"-node.jail-uid-range": "900000-900999", "-node.jail-cgroup": "/sys/fs/cgroup/system.slice/bbraft-kt-a1.service/vms",
		"-node.jail-qemu-binary": "/usr/bin/qemu-system-x86_64", "-node.jail-tool-binary": "/usr/bin/qemu-img",
		"-node.jail-firmware":     "/usr/share/seabios/bios-256k.bin,/usr/share/qemu/linuxboot_dma.bin",
		"-node.jail-io-write-bps": "104857600", "-node.jail-io-device": "8:0",
		"-node.raw-port-range": "30020-30030", "-node.port-streams-per-vm": "64", "-node.port-streams": "512",
		"-node.port-mark": "0x7171", "-node.health-interval": "1s",
		"-node.self-fence-seconds": "0", "-node.read-order-window": "45s", "-node.lazy-fetch-parallel": "3",
		"-node.lazy-fetch-timeout": "90s", "-node.lazy-reconnect-seconds": "7",
		"-node.output-journal-max": "2147483648", "-node.output-journal-max-per-sandbox": "0",
		"-node.console-log-max": "65536",
		"-node.inspectors-max":  "2",
		// Not the default, so a plan that drops it shows.
		"-node.vsock-kick-fix": "absent",
	}
}

func TestJailKVMDirectPlan(t *testing.T) {
	facts := jailKVMHostFacts{VCPUs: 8, MemoryMiB: 16384, DiskGiB: 100}
	cfg := jailKVMDirectConfig{Flags: jailKVMDirectRendered(), Socket: "/var/lib/bbraft-kt-a1/direct.sock"}
	got, err := jailKVMDirectPlan(cfg, facts)
	if err != nil {
		t.Fatalf("rendered flags refused: %v", err)
	}
	switch {
	case got.NodeID != "kt-a1" || got.DataDir != "/var/lib/bbraft-kt-a1" || got.ImageDir != "/var/lib/bbraft-kt-a1/images" || got.DefaultImage != "v1":
		t.Fatalf("identity %+v", got)
	case got.CPUModel != "Haswell-noTSX" || got.Nested != qemu.NestedAuto || got.BootTimeout != 2*time.Minute:
		t.Fatalf("cpu %+v", got)
	case got.Capacity.GetVcpus() != 7 || got.Capacity.GetMemoryMib() != 15360 || got.Capacity.GetDiskGib() != 99 || got.HostVCPUs != 8:
		t.Fatalf("capacity %+v (host vcpus %d), want host facts minus reserves", got.Capacity, got.HostVCPUs)
	case got.Socket != "/var/lib/bbraft-kt-a1/direct.sock":
		t.Fatalf("socket %q", got.Socket)
	}
	n := got.Network
	if n.Bridge != "bbraft0" || n.Prefix != netip.MustParsePrefix("10.42.0.0/16") || n.Gateway != netip.MustParseAddr("10.42.0.1") ||
		!slices.Equal(n.Resolvers, []netip.Addr{netip.MustParseAddr("1.1.1.1"), netip.MustParseAddr("9.9.9.9")}) ||
		n.IngressAddr != netip.MustParseAddr("203.0.113.1") || n.IngressIface != "up0" || n.SSHPorts.Min != 30000 || n.SSHPorts.Max != 30010 ||
		n.StateDir != "/var/lib/bbraft-kt-a1/net" || len(n.Management) != 0 ||
		n.RawPorts.Min != 30020 || n.RawPorts.Max != 30030 || n.PortMark != 0x7171 {
		t.Fatalf("network %+v", n)
	}
	if got.UIDs != (jailer.UIDRange{Min: 900000, Max: 900999}) || got.Cgroup != "/sys/fs/cgroup/system.slice/bbraft-kt-a1.service/vms" ||
		got.QEMUBinary != "/usr/bin/qemu-system-x86_64" || got.ToolBinary != "/usr/bin/qemu-img" ||
		!slices.Equal(got.Firmware, []string{"/usr/share/seabios/bios-256k.bin", "/usr/share/qemu/linuxboot_dma.bin"}) || len(got.LibraryDirs) != 0 ||
		got.IO != (jailer.IOLimits{Device: jailer.BlockDevice{Major: 8, Minor: 0}, WriteBPS: 104857600}) {
		t.Fatalf("jail %+v", got)
	}
	with := func(k, v string) jailKVMDirectConfig {
		f := maps.Clone(cfg.Flags)
		if v == "\x00drop" {
			delete(f, k)
		} else {
			f[k] = v
		}
		return jailKVMDirectConfig{Flags: f, Socket: cfg.Socket}
	}
	for name, c := range map[string]jailKVMDirectConfig{
		"unknown flag":     with("-node.cpu-allow-host", ""),
		"unmapped flag":    with("-node.something-new", "1"),
		"no node id":       with("-node.id", "\x00drop"),
		"no default image": with("-node.default-image", "\x00drop"),
		// Without the required check a missing reserve would read as 0 and
		// offer the whole host.
		"no vcpu reserve":         with("-node.reserve-vcpus", "\x00drop"),
		"explicit capacity":       with("-node.capacity-vcpus", "4"),
		"other ratio":             with("-node.memory-overcommit", "1.5"),
		"reserve eats the host":   with("-node.reserve-vcpus", "8"),
		"user networking":         with("-node.network-mode", "user"),
		"bad prefix":              with("-node.network-prefix", "10.42.0.0"),
		"gateway outside":         with("-node.network-gateway", "10.43.0.1"),
		"bad port range":          with("-node.ssh-port-range", "30010-30000"),
		"bad uid range":           with("-node.jail-uid-range", "0-10"),
		"cgroup not vms":          with("-node.jail-cgroup", "/sys/fs/cgroup/system.slice/bbraft-kt-a1.service"),
		"relative qemu":           with("-node.jail-qemu-binary", "qemu-system-x86_64"),
		"relative firmware":       with("-node.jail-firmware", "bios.bin"),
		"empty firmware entry":    with("-node.jail-firmware", "/usr/share/a.bin,"),
		"no io device":            with("-node.jail-io-device", "\x00drop"),
		"no io rate":              with("-node.jail-io-write-bps", "\x00drop"),
		"bad io rate":             with("-node.jail-io-write-bps", "fast"),
		"bad boot timeout":        with("-node.boot-timeout", "soon"),
		"bad nested":              with("-node.cpu-nested", "sometimes"),
		"zero port mark":          with("-node.port-mark", "0"),
		"no port mark":            with("-node.port-mark", "\x00drop"),
		"raw overlaps ssh":        with("-node.raw-port-range", "30005-30020"),
		"bad raw range":           with("-node.raw-port-range", "30030-30020"),
		"streams below per-vm":    with("-node.port-streams", "32"),
		"no per-vm streams":       with("-node.port-streams-per-vm", "\x00drop"),
		"bad health interval":     with("-node.health-interval", "often"),
		"self-fence on":           with("-node.self-fence-seconds", "60"),
		"no lazy parallel":        with("-node.lazy-fetch-parallel", "0"),
		"bad lazy timeout":        with("-node.lazy-fetch-timeout", "soon"),
		"negative order window":   with("-node.read-order-window", "-1s"),
		"no lazy reconnect":       with("-node.lazy-reconnect-seconds", "\x00drop"),
		"no journal max":          with("-node.output-journal-max", "\x00drop"),
		"no journal share":        with("-node.output-journal-max-per-sandbox", "\x00drop"),
		"no console bound":        with("-node.console-log-max", "\x00drop"),
		"console bound too small": with("-node.console-log-max", "65535"),
		"no inspector limit":      with("-node.inspectors-max", "\x00drop"),
		"inspector limit too big": with("-node.inspectors-max", "65"),
		"negative inspectors":     with("-node.inspectors-max", "-1"),
		"no kick fix setting":     with("-node.vsock-kick-fix", "\x00drop"),
		"empty kick fix setting":  with("-node.vsock-kick-fix", ""),
		"bad kick fix setting":    with("-node.vsock-kick-fix", "maybe"),
		"kick fix wrong case":     with("-node.vsock-kick-fix", "Present"),
		"socket outside data dir": {Flags: cfg.Flags, Socket: "/tmp/direct.sock"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := jailKVMDirectPlan(c, facts); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	if got.PortStreamsPerVM != 64 || got.PortStreams != 512 || got.HealthInterval != time.Second {
		t.Errorf("phase 3 limits %d/%d, health interval %v", got.PortStreamsPerVM, got.PortStreams, got.HealthInterval)
	}
	if got.LazyFetchParallel != 3 || got.LazyFetchTimeout != 90*time.Second || got.ReadOrderWindow != 45*time.Second || got.LazyReconnectSeconds != 7 {
		t.Errorf("lazy settings %+v", got)
	}
	if got.OutputJournalMax != 2<<30 || got.OutputJournalMaxPerSandbox != 0 {
		t.Errorf("journal bounds %d and %d, want the rendered 2 GiB and 0", got.OutputJournalMax, got.OutputJournalMaxPerSandbox)
	}
	if got.ConsoleLogMax != 64<<10 {
		t.Errorf("console log bound %d, want the rendered 64 KiB", got.ConsoleLogMax)
	}
	if got.InspectorsMax != 2 {
		t.Errorf("inspector limit %d, want the rendered 2", got.InspectorsMax)
	}
	if got.VsockKickFix != "absent" {
		t.Errorf("vsock kick fix %q, want the rendered absent", got.VsockKickFix)
	}
	noRaw := with("-node.raw-port-range", "\x00drop")
	if s, err := jailKVMDirectPlan(noRaw, facts); err != nil || s.Network.RawPorts != (nodenet.PortRange{}) {
		t.Errorf("no raw pool: %+v, %v", s.Network.RawPorts, err)
	}
	if _, err := jailKVMDirectPlan(cfg, jailKVMHostFacts{VCPUs: 8, MemoryMiB: 1024, DiskGiB: 100}); err == nil {
		t.Error("a memory reserve that leaves nothing was accepted")
	}
}

// TestJailKVMDirectPlanOutputJournal: the Direct helper gives its node the
// rendered journal bounds, keeps a per-sandbox 0 (a quarter, as bbraft-node
// reads it), and refuses every value bbraft-node refuses.
func TestJailKVMDirectPlanOutputJournal(t *testing.T) {
	facts := jailKVMHostFacts{VCPUs: 8, MemoryMiB: 16384, DiskGiB: 100}
	plan := func(total, each string) (jailKVMDirectSettings, error) {
		flags := jailKVMDirectRendered()
		flags["-node.output-journal-max"], flags["-node.output-journal-max-per-sandbox"] = total, each
		return jailKVMDirectPlan(jailKVMDirectConfig{Flags: flags, Socket: "/var/lib/bbraft-kt-a1/direct.sock"}, facts)
	}
	for _, ok := range []struct {
		total, each string
		max, share  uint64
	}{
		{"4294967296", "0", 4 << 30, 0}, // the role's defaults
		{"524288", "0", 512 << 10, 0},   // the smallest total with a quarter share
		{"2097152", "2097152", 2 << 20, 2 << 20},
		{"1152921504606846976", "131072", 1 << 60, 128 << 10}, // the largest total, the smallest share
	} {
		got, err := plan(ok.total, ok.each)
		if err != nil || got.OutputJournalMax != ok.max || got.OutputJournalMaxPerSandbox != ok.share {
			t.Errorf("%s/%s: %d and %d, %v; want %d and %d", ok.total, ok.each,
				got.OutputJournalMax, got.OutputJournalMaxPerSandbox, err, ok.max, ok.share)
		}
	}
	for name, bad := range map[string][2]string{
		"zero total":            {"0", "0"},
		"quarter too small":     {"524287", "0"},
		"share too small":       {"4294967296", "131071"},
		"share above the total": {"1048576", "1048577"},
		"total too large":       {"1152921504606846977", "0"},
		"total overflows":       {"18446744073709551616", "0"},
		"negative total":        {"-1", "0"},
		"empty share":           {"4294967296", ""},
		"text share":            {"4294967296", "quarter"},
	} {
		if got, err := plan(bad[0], bad[1]); err == nil {
			t.Errorf("%s (%q, %q) accepted as %d and %d", name, bad[0], bad[1], got.OutputJournalMax, got.OutputJournalMaxPerSandbox)
		}
	}
}

func TestJailKVMReadDirectConfig(t *testing.T) {
	uid := uint32(os.Geteuid())
	good := `{"flags":{"-node.id":"kt-a1"},"socket":"/var/lib/bbraft-kt-a1/direct.sock"}`
	write := func(t *testing.T, body string, mode os.FileMode) string {
		p := filepath.Join(t.TempDir(), "direct.json")
		if err := os.WriteFile(p, []byte(body), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	got, err := jailKVMReadDirectConfig(write(t, good, 0o600), uid)
	if err != nil || got.Flags["-node.id"] != "kt-a1" || got.Socket != "/var/lib/bbraft-kt-a1/direct.sock" {
		t.Fatalf("read = %+v, %v", got, err)
	}
	for name, path := range map[string]func(t *testing.T) string{
		"group readable": func(t *testing.T) string { return write(t, good, 0o640) },
		"symlink": func(t *testing.T) string {
			p := filepath.Join(t.TempDir(), "link.json")
			if err := os.Symlink(write(t, good, 0o600), p); err != nil {
				t.Fatal(err)
			}
			return p
		},
		"fifo": func(t *testing.T) string {
			p := filepath.Join(t.TempDir(), "fifo.json")
			if err := syscall.Mkfifo(p, 0o600); err != nil {
				t.Fatal(err)
			}
			return p
		},
		"hard linked": func(t *testing.T) string {
			p := write(t, good, 0o600)
			if err := os.Link(p, p+".2"); err != nil {
				t.Fatal(err)
			}
			return p
		},
		"unknown member": func(t *testing.T) string { return write(t, `{"flags":{},"socket":"/x","extra":1}`, 0o600) },
		"trailing data":  func(t *testing.T) string { return write(t, good+`{}`, 0o600) },
		"oversized": func(t *testing.T) string {
			return write(t, `{"flags":{"a":"`+strings.Repeat("x", 70<<10)+`"},"socket":"/x"}`, 0o600)
		},
		"missing": func(t *testing.T) string { return filepath.Join(t.TempDir(), "absent.json") },
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := jailKVMReadDirectConfig(path(t), uid); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	if _, err := jailKVMReadDirectConfig(write(t, good, 0o600), uid+1); err == nil {
		t.Error("a config owned by another uid was accepted")
	}
}

// TestJailKVMDirectFlagsCoverTemplate: every flag the role's unit template
// renders is known to the Direct helper, so a new node flag fails here and
// not minutes into a KVM run.
func TestJailKVMDirectFlagsCoverTemplate(t *testing.T) {
	raw, err := os.ReadFile("../../infra/ansible/roles/bbraft_node/templates/bbraft-node.service.j2")
	if err != nil {
		t.Fatal(err)
	}
	// Rendered only for settings the harness never uses; the plan refuses them
	// (a flag without a mapping is an error). The AI proxy forward is rendered
	// only when bbraft_node_aiproxy_forward is set, which the harness never does.
	refused := []string{"-server.tls", "-server.tls-ca-file", "-server.tls-server-name", "-node.cpu-features",
		"-node.aiproxy-forward", "-node.aiproxy-port", "-node.aiproxy-server-name", "-node.aiproxy-ca-file",
		"-node.aiproxy-max-conns", "-node.aiproxy-max-conns-per-source", "-node.aiproxy-idle-timeout",
		"-node.aiproxy-dial-timeout"}
	table := jailKVMDirectFlags()
	seen := 0
	for _, m := range regexp.MustCompile(`(?m)^    (?:\{\{ \(')?(-(?:node|server)\.[a-z0-9-]+)`).FindAllStringSubmatch(string(raw), -1) {
		names := []string{m[1]}
		if m[1] == "-node.jail-io-" { // the template's loop over the rates
			names = []string{"-node.jail-io-read-bps", "-node.jail-io-write-bps", "-node.jail-io-read-iops", "-node.jail-io-write-iops"}
		}
		for _, name := range names {
			seen++
			if _, ok := table[name]; !ok && !slices.Contains(refused, name) {
				t.Errorf("the role renders %s, which has no Direct mapping", name)
			}
		}
	}
	if seen < len(table) {
		t.Errorf("found %d flags in the template, the table has %d", seen, len(table))
	}
}

// TestJailKVMDirectPlanMemory: the memory snapshot budget flag is optional
// and maps to Config.MemorySnapshotsMax; zero, a sign or a non-number is
// refused.
func TestJailKVMDirectPlanMemory(t *testing.T) {
	facts := jailKVMHostFacts{VCPUs: 8, MemoryMiB: 16384, DiskGiB: 100}
	plan := func(v string) (jailKVMDirectSettings, error) {
		f := jailKVMDirectRendered()
		if v != "\x00drop" {
			f["-node.memory-snapshots-max"] = v
		}
		return jailKVMDirectPlan(jailKVMDirectConfig{Flags: f, Socket: "/var/lib/bbraft-kt-a1/direct.sock"}, facts)
	}
	if got, err := plan("\x00drop"); err != nil || got.MemorySnapshotsMax != 0 {
		t.Errorf("without the flag: %d, %v; want 0, nil", got.MemorySnapshotsMax, err)
	}
	if got, err := plan("68719476736"); err != nil || got.MemorySnapshotsMax != 68719476736 {
		t.Errorf("with the flag: %d, %v; want 68719476736", got.MemorySnapshotsMax, err)
	}
	for _, bad := range []string{"0", "-1", "64GiB", "", "9223372036854775808"} {
		if _, err := plan(bad); err == nil {
			t.Errorf("-node.memory-snapshots-max %q accepted", bad)
		}
	}
}
