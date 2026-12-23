package nodenet

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// portTestEqual compares allocations, which are not comparable with ==.
func portTestEqual(a, b Allocation) bool { return reflect.DeepEqual(a, b) }

const (
	portTestFirst  = "bx_abcdefgh"
	portTestSecond = "bx_98765432"
)

// portTestConfig is the reference node with a three-port raw pool.
func portTestConfig(t *testing.T) Config {
	t.Helper()
	cfg := netTestConfig(t)
	cfg.RawPorts = PortRange{Min: 40000, Max: 40002}
	return cfg
}

// portTestManager builds a manager with the given sandboxes set up.
func portTestManager(t *testing.T, cfg Config, sandboxes ...string) (*Manager, *netTestRunner) {
	t.Helper()
	m, runner, _ := netTestManager(t, cfg)
	for _, id := range sandboxes {
		lease, err := m.Setup(t.Context(), id, false)
		if err != nil {
			t.Fatalf("Setup(%s): %v", id, err)
		}
		lease.Close()
	}
	return m, runner
}

func portTestPublish(t *testing.T, m *Manager, id string, guestPort uint16, protocol string) Publication {
	t.Helper()
	p, err := m.Publish(t.Context(), id, guestPort, protocol)
	if err != nil {
		t.Fatalf("Publish(%s, %d, %s): %v", id, guestPort, protocol, err)
	}
	return p
}

// portTestStored reads the publications of the durable record.
func portTestStored(t *testing.T, m *Manager, id string) []Publication {
	t.Helper()
	a, err := readAllocation(m.root, stateName(id))
	if err != nil {
		t.Fatalf("read state of %s: %v", id, err)
	}
	return a.Published
}

// portTestWant asserts that memory, the state file and the installed rules all
// hold exactly these publications of the sandbox.
func portTestWant(t *testing.T, m *Manager, runner *netTestRunner, id string, want ...Publication) {
	t.Helper()
	a, ok := m.Allocation(id)
	if !ok {
		t.Fatalf("no allocation for %s", id)
	}
	if !slices.Equal(a.Published, want) {
		t.Errorf("allocation publications = %+v, want %+v", a.Published, want)
	}
	if got := portTestStored(t, m, id); !slices.Equal(got, want) {
		t.Errorf("stored publications = %+v, want %+v", got, want)
	}
	rules, err := Ruleset(m.cfg, m.Allocations())
	if err != nil {
		t.Fatalf("Ruleset: %v", err)
	}
	if got := runner.lastNftBatch(t); got != rules {
		t.Errorf("installed rules do not match the allocations:\n%s", netTestDiff(rules, got))
	}
}

func TestPublish(t *testing.T) {
	cfg := portTestConfig(t)
	cfg.RawPorts = PortRange{Min: 40000, Max: 40009}
	m, runner := portTestManager(t, cfg, portTestFirst, portTestSecond)

	tcp := portTestPublish(t, m, portTestFirst, 8080, ProtocolTCP)
	if want := (Publication{GuestPort: 8080, Protocol: ProtocolTCP, HostPort: 40000}); tcp != want {
		t.Errorf("first publication = %+v, want %+v", tcp, want)
	}
	// Publishing again returns the same publication and takes no port.
	if again := portTestPublish(t, m, portTestFirst, 8080, ProtocolTCP); again != tcp {
		t.Errorf("publishing again = %+v, want %+v", again, tcp)
	}
	// The same guest port over UDP is another publication with its own port.
	udp := portTestPublish(t, m, portTestFirst, 8080, ProtocolUDP)
	if udp.HostPort != 40001 {
		t.Errorf("udp host port = %d, want 40001", udp.HostPort)
	}
	// One pool for every sandbox.
	other := portTestPublish(t, m, portTestSecond, 8080, ProtocolTCP)
	if other.HostPort != 40002 {
		t.Errorf("second sandbox host port = %d, want 40002", other.HostPort)
	}
	low := portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
	// Ordered by protocol, then guest port.
	portTestWant(t, m, runner, portTestFirst, low, tcp, udp)
	portTestWant(t, m, runner, portTestSecond, other)

	// The lowest free port is taken first.
	if err := m.Unpublish(t.Context(), portTestFirst, 8080, ProtocolUDP); err != nil {
		t.Fatalf("Unpublish: %v", err)
	}
	if reused := portTestPublish(t, m, portTestSecond, 53, ProtocolUDP); reused.HostPort != 40001 {
		t.Errorf("host port after a gap = %d, want 40001", reused.HostPort)
	}
}

func TestPublishPoolExhaustion(t *testing.T) {
	m, runner := portTestManager(t, portTestConfig(t), portTestFirst, portTestSecond)
	a := portTestPublish(t, m, portTestFirst, 1, ProtocolTCP)
	b := portTestPublish(t, m, portTestFirst, 2, ProtocolTCP)
	c := portTestPublish(t, m, portTestSecond, 1, ProtocolUDP)
	batches := len(runner.nftBatches())

	_, err := m.Publish(t.Context(), portTestSecond, 3, ProtocolTCP)
	if !errors.Is(err, ErrPortExhausted) || !strings.Contains(err.Error(), "raw ports 40000-40002") {
		t.Fatalf("Publish on a full pool = %v, want ErrPortExhausted naming the raw range", err)
	}
	if got := len(runner.nftBatches()); got != batches {
		t.Errorf("an exhausted publish applied rules")
	}
	if again := portTestPublish(t, m, portTestFirst, 1, ProtocolTCP); again != a {
		t.Errorf("a published port on a full pool = %+v, want %+v", again, a)
	}
	portTestWant(t, m, runner, portTestFirst, a, b)
	portTestWant(t, m, runner, portTestSecond, c)
}

func TestUnpublish(t *testing.T) {
	m, runner := portTestManager(t, portTestConfig(t), portTestFirst)
	tcp := portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
	udp := portTestPublish(t, m, portTestFirst, 80, ProtocolUDP)

	if err := m.Unpublish(t.Context(), portTestFirst, 80, ProtocolTCP); err != nil {
		t.Fatalf("Unpublish: %v", err)
	}
	portTestWant(t, m, runner, portTestFirst, udp)
	batches := len(runner.nftBatches())
	for name, unpublish := range map[string]func() error{
		"again":           func() error { return m.Unpublish(t.Context(), portTestFirst, 80, tcp.Protocol) },
		"never published": func() error { return m.Unpublish(t.Context(), portTestFirst, 81, ProtocolUDP) },
		"no allocation":   func() error { return m.Unpublish(t.Context(), portTestSecond, 80, ProtocolUDP) },
	} {
		if err := unpublish(); err != nil {
			t.Errorf("Unpublish %s = %v, want success", name, err)
		}
	}
	if got := len(runner.nftBatches()); got != batches {
		t.Errorf("a no-op unpublish applied rules")
	}
}

func TestPublishRefusals(t *testing.T) {
	m, runner := portTestManager(t, portTestConfig(t), portTestFirst)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	batches := len(runner.nftBatches())

	if _, err := m.Publish(t.Context(), portTestSecond, 80, ProtocolTCP); !errors.Is(err, ErrNoAllocation) {
		t.Errorf("Publish without an allocation = %v, want ErrNoAllocation", err)
	}
	if _, err := m.Publish(cancelled, portTestFirst, 80, ProtocolTCP); !errors.Is(err, context.Canceled) {
		t.Errorf("Publish with a cancelled context = %v, want context.Canceled", err)
	}
	if err := m.Unpublish(cancelled, portTestFirst, 80, ProtocolTCP); !errors.Is(err, context.Canceled) {
		t.Errorf("Unpublish with a cancelled context = %v, want context.Canceled", err)
	}
	for _, bad := range []struct {
		id       string
		port     uint16
		protocol string
	}{
		{"nope", 80, ProtocolTCP},
		{portTestFirst, 0, ProtocolTCP},
		{portTestFirst, 80, "sctp"},
		{portTestFirst, 80, ""},
	} {
		if _, err := m.Publish(t.Context(), bad.id, bad.port, bad.protocol); err == nil {
			t.Errorf("Publish(%q, %d, %q) succeeded", bad.id, bad.port, bad.protocol)
		}
		if err := m.Unpublish(t.Context(), bad.id, bad.port, bad.protocol); err == nil {
			t.Errorf("Unpublish(%q, %d, %q) succeeded", bad.id, bad.port, bad.protocol)
		}
	}
	if got := len(runner.nftBatches()); got != batches {
		t.Errorf("refused calls applied rules")
	}

	plain, _ := portTestManager(t, netTestConfig(t), portTestFirst)
	if _, err := plain.Publish(t.Context(), portTestFirst, 80, ProtocolTCP); !errors.Is(err, ErrRawPortsDisabled) {
		t.Errorf("Publish without a raw pool = %v, want ErrRawPortsDisabled", err)
	}
	if addr, ok := plain.RawIngress(); ok {
		t.Errorf("RawIngress without a raw pool = %s, true", addr)
	}
	if addr, ok := m.RawIngress(); !ok || addr != netip.MustParseAddr("203.0.113.10") {
		t.Errorf("RawIngress = %s, %t; want the ingress address", addr, ok)
	}
}

// TestPublishRollsBack injects each failure of the rules-then-state
// transaction: memory, the state file and the rules must stay as they were.
func TestPublishRollsBack(t *testing.T) {
	faults := map[string]func(*Manager, *netTestRunner, context.CancelFunc){
		"rules fail": func(_ *Manager, r *netTestRunner, _ context.CancelFunc) {
			r.failOnce, r.failErr = "nft", errors.New("nft: injected")
		},
		"cancelled while applying rules": func(_ *Manager, r *netTestRunner, cancel context.CancelFunc) {
			r.cancelOn, r.cancel = "nft", cancel
		},
		"state write fails": func(m *Manager, _ *netTestRunner, _ context.CancelFunc) {
			m.state = &netTestState{writeFailures: 1}
		},
		"state write fails after the rename": func(m *Manager, _ *netTestRunner, _ context.CancelFunc) {
			m.state = &netTestState{writeFailures: 1, afterRename: true}
		},
	}
	for name, inject := range faults {
		t.Run("publish/"+name, func(t *testing.T) {
			m, runner := portTestManager(t, portTestConfig(t), portTestFirst)
			kept := portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			inject(m, runner, cancel)

			if _, err := m.Publish(ctx, portTestFirst, 81, ProtocolTCP); err == nil {
				t.Fatal("Publish succeeded through the fault")
			}
			portTestWant(t, m, runner, portTestFirst, kept)
			// The port the failed publish picked is free again.
			if next := portTestPublish(t, m, portTestFirst, 82, ProtocolTCP); next.HostPort != 40001 {
				t.Errorf("host port after a rollback = %d, want 40001", next.HostPort)
			}
		})
		t.Run("unpublish/"+name, func(t *testing.T) {
			m, runner := portTestManager(t, portTestConfig(t), portTestFirst)
			kept := portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			inject(m, runner, cancel)

			if err := m.Unpublish(ctx, portTestFirst, 80, ProtocolTCP); err == nil {
				t.Fatal("Unpublish succeeded through the fault")
			}
			portTestWant(t, m, runner, portTestFirst, kept)
			if err := m.Unpublish(t.Context(), portTestFirst, 80, ProtocolTCP); err != nil {
				t.Fatalf("retry: %v", err)
			}
			portTestWant(t, m, runner, portTestFirst)
		})
	}
}

// TestPublishUncertainCommitKeepsThePortReserved: when neither the new nor the
// old record can be written, the host port is not handed out again, and a retry
// settles it.
func TestPublishUncertainCommitKeepsThePortReserved(t *testing.T) {
	t.Run("publish", func(t *testing.T) {
		m, runner := portTestManager(t, portTestConfig(t), portTestFirst, portTestSecond)
		m.state = &netTestState{writeFailures: 2, afterRename: true}
		_, err := m.Publish(t.Context(), portTestFirst, 80, ProtocolTCP)
		if err == nil || !strings.Contains(err.Error(), "uncertain") {
			t.Fatalf("Publish = %v, want an uncertain commit", err)
		}
		if other := portTestPublish(t, m, portTestSecond, 80, ProtocolTCP); other.HostPort != 40001 {
			t.Errorf("the reserved port was handed out: %+v", other)
		}
		retried := portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
		if retried.HostPort != 40000 {
			t.Errorf("retry = %+v, want host port 40000", retried)
		}
		portTestWant(t, m, runner, portTestFirst, retried)
	})
	t.Run("unpublish", func(t *testing.T) {
		m, runner := portTestManager(t, portTestConfig(t), portTestFirst, portTestSecond)
		kept := portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
		m.state = &netTestState{writeFailures: 2, afterRename: true}
		err := m.Unpublish(t.Context(), portTestFirst, 80, ProtocolTCP)
		if err == nil || !strings.Contains(err.Error(), "uncertain") {
			t.Fatalf("Unpublish = %v, want an uncertain commit", err)
		}
		if a, _ := m.Allocation(portTestFirst); !slices.Equal(a.Published, []Publication{kept}) {
			t.Errorf("publications after an uncertain unpublish = %+v, want %+v", a.Published, kept)
		}
		if other := portTestPublish(t, m, portTestSecond, 80, ProtocolTCP); other.HostPort != 40001 {
			t.Errorf("the reserved port was handed out: %+v", other)
		}
		if err := m.Unpublish(t.Context(), portTestFirst, 80, ProtocolTCP); err != nil {
			t.Fatalf("retry: %v", err)
		}
		portTestWant(t, m, runner, portTestFirst)
	})
}

func TestReleaseDropsPublications(t *testing.T) {
	cfg := portTestConfig(t)
	m, runner := portTestManager(t, cfg, portTestFirst, portTestSecond)
	portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
	portTestPublish(t, m, portTestFirst, 80, ProtocolUDP)

	if err := m.Release(t.Context(), portTestFirst); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if strings.Contains(runner.lastNftBatch(t), "40000") {
		t.Error("released publications are still in the rules")
	}
	if got := netTestStateFiles(t, cfg.StateDir); !slices.Equal(got, []string{portTestSecond + ".json"}) {
		t.Errorf("state files = %v", got)
	}
	if next := portTestPublish(t, m, portTestSecond, 80, ProtocolTCP); next.HostPort != 40000 {
		t.Errorf("host port after a release = %d, want 40000", next.HostPort)
	}
	// A new boot of the released sandbox starts with nothing published.
	lease, err := m.Setup(t.Context(), portTestFirst, false)
	if err != nil {
		t.Fatalf("Setup again: %v", err)
	}
	defer lease.Close()
	if len(lease.Published) != 0 {
		t.Errorf("publications came back: %+v", lease.Published)
	}
}

// TestPublicationsSurviveRestart: a restarted manager loads them, and both
// reconciliation and adoption install their rules again.
func TestPublicationsSurviveRestart(t *testing.T) {
	cfg := portTestConfig(t)
	first, _ := portTestManager(t, cfg, portTestFirst)
	tcp := portTestPublish(t, first, portTestFirst, 80, ProtocolTCP)
	udp := portTestPublish(t, first, portTestFirst, 53, ProtocolUDP)
	saved := first.Allocations()
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	m, runner, _ := netTestRestartManager(t, cfg, portTestFirst)
	if got := m.Allocations(); !slices.EqualFunc(got, saved, portTestEqual) {
		t.Fatalf("reloaded = %+v, want %+v", got, saved)
	}
	if _, err := m.Reconcile(t.Context(), []string{portTestFirst}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	portTestWant(t, m, runner, portTestFirst, tcp, udp)
	lease, err := m.Setup(t.Context(), portTestFirst, false)
	if err != nil {
		t.Fatalf("adopt: %v", err)
	}
	defer lease.Close()
	portTestWant(t, m, runner, portTestFirst, tcp, udp)
}

// TestAllocationCopiesDoNotAlias: callers cannot change the manager's
// publications through a returned allocation.
func TestAllocationCopiesDoNotAlias(t *testing.T) {
	m, _ := portTestManager(t, portTestConfig(t), portTestFirst)
	want := portTestPublish(t, m, portTestFirst, 80, ProtocolTCP)
	a, _ := m.Allocation(portTestFirst)
	a.Published[0].HostPort = 1
	m.Allocations()[0].Published[0].HostPort = 2
	if got, _ := m.Allocation(portTestFirst); got.Published[0] != want {
		t.Errorf("publication changed through a copy: %+v", got.Published[0])
	}
}

// TestLoadAllocationWithoutPublications: a state file written before raw ports
// existed loads unchanged, and an allocation without publications writes none.
func TestLoadAllocationWithoutPublications(t *testing.T) {
	cfg := portTestConfig(t)
	alloc := netTestAllocation(cfg, portTestFirst, netip.MustParseAddr("10.42.0.2"), 30000)
	old := `{"sandboxId":"` + alloc.SandboxID + `","guestIp":"10.42.0.2","prefix":"10.42.0.0/16",` +
		`"gateway":"10.42.0.1","bridge":"bbraft0","mac":"` + alloc.MAC + `","tap":"` + alloc.TAPName + `",` +
		`"ingressAddr":"203.0.113.10","sshPort":30000,"createdAt":"2026-01-02T03:04:05Z"}`
	path := filepath.Join(cfg.StateDir, stateName(alloc.SandboxID))
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatalf("write old state: %v", err)
	}
	m, _, _ := netTestManager(t, cfg)
	loaded, ok := m.Allocation(portTestFirst)
	if !ok || loaded.SSHPort != 30000 || loaded.Published != nil {
		t.Fatalf("loaded = %+v (ok %t)", loaded, ok)
	}
	if err := writeAllocation(m.root, loaded); err != nil {
		t.Fatalf("write: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if strings.Contains(string(data), "published") {
		t.Errorf("an allocation without publications writes the field: %s", data)
	}
}

func TestLoadRejectsBadPublications(t *testing.T) {
	pub := func(guest uint16, protocol string, host uint16) Publication {
		return Publication{GuestPort: guest, Protocol: protocol, HostPort: host}
	}
	tests := []struct {
		name          string
		first, second []Publication
		config        func(*Config)
		mismatch      bool
		wantErr       string
	}{
		{name: "host port shared across sandboxes",
			first: []Publication{pub(80, "tcp", 40000)}, second: []Publication{pub(80, "udp", 40000)},
			wantErr: "share host port 40000"},
		{name: "host port shared within a sandbox",
			first:   []Publication{pub(80, "tcp", 40000), pub(81, "tcp", 40000)},
			wantErr: "share host port 40000"},
		{name: "duplicate publication",
			first:   []Publication{pub(80, "tcp", 40000), pub(80, "tcp", 40001)},
			wantErr: "not unique and ordered"},
		{name: "out of order",
			first:   []Publication{pub(80, "udp", 40000), pub(80, "tcp", 40001)},
			wantErr: "not unique and ordered"},
		{name: "unknown protocol", first: []Publication{pub(80, "sctp", 40000)}, wantErr: "protocol"},
		{name: "guest port zero", first: []Publication{pub(0, "tcp", 40000)}, wantErr: "guest port is zero"},
		{name: "privileged host port", first: []Publication{pub(80, "tcp", 22)}, wantErr: "below 1024"},
		{name: "host port outside the pool", first: []Publication{pub(80, "tcp", 40003)},
			mismatch: true, wantErr: "raw port 40003 is outside the configured range 40000-40002"},
		{name: "pool moved", first: []Publication{pub(80, "tcp", 40000)},
			config:   func(c *Config) { c.RawPorts = PortRange{Min: 41000, Max: 41002} },
			mismatch: true, wantErr: "outside the configured range 41000-41002"},
		{name: "pool removed", first: []Publication{pub(80, "tcp", 40000)},
			config:   func(c *Config) { c.RawPorts = PortRange{} },
			mismatch: true, wantErr: "outside the configured range"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := portTestConfig(t)
			first := netTestAllocation(cfg, portTestFirst, netip.MustParseAddr("10.42.0.2"), 30000)
			first.Published = tt.first
			second := netTestAllocation(cfg, portTestSecond, netip.MustParseAddr("10.42.0.3"), 30001)
			second.Published = tt.second
			writeStateFile(t, cfg.StateDir, first)
			writeStateFile(t, cfg.StateDir, second)
			if tt.config != nil {
				tt.config(&cfg)
			}
			runner := netTestNewRunner(t)
			m, err := New(cfg, Deps{Runner: runner, Taps: netTestNewTapper(t, runner)})
			if err == nil {
				m.Close()
				t.Fatal("New accepted the state")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("New error %q does not contain %q", err, tt.wantErr)
			}
			if got := errors.Is(err, ErrStateMismatch); got != tt.mismatch {
				t.Errorf("errors.Is(ErrStateMismatch) = %t, want %t", got, tt.mismatch)
			}
			if got := runner.commands(); len(got) != 0 {
				t.Errorf("host was touched before the state was refused: %v", got)
			}
		})
	}
}

// TestCheckUniqueRawAgainstSSHPort: one host port is never both an SSH port and
// a publication. Disjoint ranges already prevent it; this is the state check.
func TestCheckUniqueRawAgainstSSHPort(t *testing.T) {
	cfg := portTestConfig(t)
	a := netTestAllocation(cfg, portTestFirst, netip.MustParseAddr("10.42.0.2"), 30000)
	b := netTestAllocation(cfg, portTestSecond, netip.MustParseAddr("10.42.0.3"), 30001)
	for name, port := range map[string]uint16{"its own": 30001, "another sandbox's": 30000} {
		b.Published = []Publication{{GuestPort: 80, Protocol: ProtocolTCP, HostPort: port}}
		if err := checkUnique(map[string]Allocation{a.SandboxID: a, b.SandboxID: b}); err == nil {
			t.Errorf("checkUnique accepted a publication on %s SSH port", name)
		}
	}
}

func TestValidatePublicationNeedsIngress(t *testing.T) {
	cfg := portTestConfig(t)
	a := netTestAllocation(cfg, portTestFirst, netip.MustParseAddr("10.42.0.2"), 0)
	a.Published = []Publication{{GuestPort: 80, Protocol: ProtocolTCP, HostPort: 40000}}
	if err := a.Validate(); err == nil || !strings.Contains(err.Error(), "without an ingress address") {
		t.Errorf("Validate = %v, want an ingress address error", err)
	}
}
