package nodenet

import (
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestRulesetHeldGolden: the held sandbox has no SSH rules, the open one next
// to it has all three, and a raw port of the held one is still published.
func TestRulesetHeldGolden(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.RawPorts = PortRange{Min: 40000, Max: 40009}
	held := netTestAllocation(cfg, "bx_abcdefgh", netip.MustParseAddr("10.42.0.2"), 30000)
	held.IngressHeld = true
	held.Published = []Publication{{GuestPort: 8080, Protocol: ProtocolTCP, HostPort: 40000}}
	open := netTestAllocation(cfg, "bx_98765432", netip.MustParseAddr("10.42.0.3"), 30001)
	got, err := Ruleset(cfg, []Allocation{held, open})
	if err != nil {
		t.Fatalf("Ruleset: %v", err)
	}
	netTestGolden(t, "ruleset-held.nft", got)

	for _, frag := range []string{
		"tcp dport 30000 dnat ip to 10.42.0.2:22",
		"ip daddr 10.42.0.2 tcp dport 22 ct status dnat",
		"ip saddr 10.42.0.2 tcp sport 22 ct state established",
	} {
		if strings.Contains(got, frag) {
			t.Errorf("a held sandbox has the rule %q", frag)
		}
	}
	for _, frag := range []string{
		"tcp dport 30001 dnat ip to 10.42.0.3:22",
		"ip daddr 10.42.0.3 tcp dport 22 ct status dnat",
		"ip saddr 10.42.0.3 tcp sport 22 ct state established",
		"tcp dport 40000 dnat ip to 10.42.0.2:8080",
	} {
		if !strings.Contains(got, frag) {
			t.Errorf("ruleset lacks %q", frag)
		}
	}
	// Opening is the same ruleset as never holding: the never-held allocation
	// is built from scratch, not from the held one.
	opened := held
	opened.IngressHeld = false
	never := netTestAllocation(cfg, "bx_abcdefgh", netip.MustParseAddr("10.42.0.2"), 30000)
	never.Published = []Publication{{GuestPort: 8080, Protocol: ProtocolTCP, HostPort: 40000}}
	gotOpened, err := Ruleset(cfg, []Allocation{opened, open})
	if err != nil {
		t.Fatal(err)
	}
	gotNever, err := Ruleset(cfg, []Allocation{never, open})
	if err != nil {
		t.Fatal(err)
	}
	if gotOpened != gotNever {
		t.Error("an opened allocation renders differently from one never held")
	}
	if gotOpened == got {
		t.Error("the held and the opened ruleset are the same: the hold changes nothing")
	}
}

// TestAllocationHeldRecord: the field is omitted when false, so a record of
// the version before reads open, and a held one survives a restart.
func TestAllocationHeldRecord(t *testing.T) {
	cfg := netTestConfig(t)
	m, _, _ := netTestManager(t, cfg)
	lease, err := m.Setup(t.Context(), "bx_abcdefgh", true)
	if err != nil {
		t.Fatal(err)
	}
	lease.Close()
	raw, err := os.ReadFile(filepath.Join(cfg.StateDir, "bx_abcdefgh.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"ingressHeld":true`) {
		t.Errorf("a held record reads %s", raw)
	}
	reopened, err := New(cfg, Deps{Runner: netTestNewRunner(t), Taps: netTestNewTapper(t, netTestNewRunner(t))})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !reopened.IngressHeld("bx_abcdefgh") {
		t.Error("a held allocation reads open after a restart")
	}
	if err := reopened.OpenIngress(t.Context(), "bx_abcdefgh"); err != nil {
		t.Fatal(err)
	}
	raw, _ = os.ReadFile(filepath.Join(cfg.StateDir, "bx_abcdefgh.json"))
	if strings.Contains(string(raw), "ingressHeld") {
		t.Errorf("an open record names the field: %s", raw)
	}

	// A record written before the field existed reads open: a literal, as an
	// older node wrote it.
	legacy := `{"sandboxId":"bx_abcdefgh","guestIp":"10.42.0.2","prefix":"10.42.0.0/16","gateway":"10.42.0.1",` +
		`"bridge":"bbraft0","mac":"52:54:00:2a:00:02","tap":"` + tapFor("bx_abcdefgh") + `",` +
		`"ingressAddr":"203.0.113.10","sshPort":30000,"createdAt":"2026-11-01T10:00:00Z"}`
	if err := os.WriteFile(filepath.Join(cfg.StateDir, "bx_abcdefgh.json"), []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadAllocations(reopened.root, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := loaded["bx_abcdefgh"]; !ok || a.IngressHeld {
		t.Errorf("a record without the field reads %+v", a)
	}
}

// TestSetupHeldAndAdopt: the first ruleset that names a held sandbox is
// already closed, and an allocation adopted with the other value takes the
// value of this start, in the ruleset and on disk, both ways.
func TestSetupHeldAndAdopt(t *testing.T) {
	const id = "bx_abcdefgh"
	cfg := netTestConfig(t)
	for _, tt := range []struct {
		name          string
		first, second bool
	}{
		{"open to held", false, true},
		{"held to open", true, false},
		{"held to held", true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := cfg
			cfg.StateDir = t.TempDir()
			m, runner, _ := netTestManager(t, cfg)
			lease, err := m.Setup(t.Context(), id, tt.first)
			if err != nil {
				t.Fatal(err)
			}
			lease.Close()
			if got := m.IngressHeld(id); got != tt.first {
				t.Fatalf("held after the first Setup = %v", got)
			}
			rules := runner.lastNftBatch(t)
			if has := strings.Contains(rules, "dnat ip to 10.42.0.2:22"); has == tt.first {
				t.Errorf("first ruleset has the DNAT rule = %v, held = %v", has, tt.first)
			}
			lease, err = m.Setup(t.Context(), id, tt.second)
			if err != nil {
				t.Fatal(err)
			}
			lease.Close()
			if !lease.IngressHeld == tt.second {
				t.Errorf("lease says held = %v", lease.IngressHeld)
			}
			rules = runner.lastNftBatch(t)
			if has := strings.Contains(rules, "dnat ip to 10.42.0.2:22"); has == tt.second {
				t.Errorf("ruleset after adopt has the DNAT rule = %v, held = %v", has, tt.second)
			}
			raw, _ := os.ReadFile(filepath.Join(cfg.StateDir, id+".json"))
			if got := strings.Contains(string(raw), `"ingressHeld":true`); got != tt.second {
				t.Errorf("record on disk held = %v: %s", got, raw)
			}
		})
	}
}

// TestSetupAdoptFailureKeepsRecord: an adopt that fails keeps what the
// record says, in memory too.
func TestSetupAdoptFailureKeepsRecord(t *testing.T) {
	const id = "bx_abcdefgh"
	cfg := netTestConfig(t)
	m, runner, _ := netTestManager(t, cfg)
	lease, err := m.Setup(t.Context(), id, true)
	if err != nil {
		t.Fatal(err)
	}
	lease.Close()
	m.state = &netTestState{writeFailures: 1, writeErr: errors.New("state: input/output error")}
	if _, err := m.Setup(t.Context(), id, false); err == nil {
		t.Fatal("Setup must fail when the record cannot be written")
	}
	if !m.IngressHeld(id) {
		t.Error("a failed adopt opened the allocation in memory")
	}
	if strings.Contains(runner.lastNftBatch(t), "dnat ip to 10.42.0.2:22") {
		t.Error("the ruleset left after a failed adopt is open")
	}
}

// TestOpenIngress covers the order (ruleset, then record), both failures, and
// the no-hold shortcut.
func TestOpenIngress(t *testing.T) {
	const id = "bx_abcdefgh"
	dnat := "dnat ip to 10.42.0.2:22"
	setup := func(t *testing.T) (*Manager, *netTestRunner, string) {
		cfg := netTestConfig(t)
		m, runner, _ := netTestManager(t, cfg)
		lease, err := m.Setup(t.Context(), id, true)
		if err != nil {
			t.Fatal(err)
		}
		lease.Close()
		return m, runner, cfg.StateDir
	}
	recordHeld := func(t *testing.T, dir string) bool {
		raw, err := os.ReadFile(filepath.Join(dir, id+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return strings.Contains(string(raw), `"ingressHeld":true`)
	}

	t.Run("opens", func(t *testing.T) {
		m, runner, dir := setup(t)
		if err := m.OpenIngress(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		if m.IngressHeld(id) || recordHeld(t, dir) || !strings.Contains(runner.lastNftBatch(t), dnat) {
			t.Error("not opened in memory, on disk and in the rules")
		}
	})
	t.Run("not held or unknown changes nothing", func(t *testing.T) {
		m, runner, _ := setup(t)
		if err := m.OpenIngress(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		before := len(runner.nftBatches())
		for _, who := range []string{id, "bx_98765432"} {
			if err := m.OpenIngress(t.Context(), who); err != nil {
				t.Errorf("OpenIngress(%s) = %v", who, err)
			}
		}
		if got := len(runner.nftBatches()); got != before {
			t.Errorf("%d rulesets rendered for nothing", got-before)
		}
	})
	t.Run("failing ruleset changes nothing", func(t *testing.T) {
		m, runner, dir := setup(t)
		runner.failOnce, runner.failErr = "nft -f -", errors.New("nft: busy")
		if err := m.OpenIngress(t.Context(), id); err == nil {
			t.Fatal("want an error")
		}
		if !m.IngressHeld(id) || !recordHeld(t, dir) {
			t.Error("a failed ruleset changed the hold")
		}
		if err := m.OpenIngress(t.Context(), id); err != nil {
			t.Errorf("the repeat: %v", err)
		}
	})
	for _, afterRename := range []bool{false, true} {
		name := "failing record"
		if afterRename {
			name += " after its rename"
		}
		t.Run(name, func(t *testing.T) {
			m, runner, dir := setup(t)
			// The first write of the open fails; the one that restores the
			// held record succeeds.
			m.state = &netTestState{afterRename: afterRename, writeFailures: 1, writeErr: errors.New("state: input/output error")}
			if err := m.OpenIngress(t.Context(), id); err == nil {
				t.Fatal("want an error")
			}
			if !m.IngressHeld(id) || !recordHeld(t, dir) {
				t.Error("memory or record opened although the record write failed")
			}
			if strings.Contains(runner.lastNftBatch(t), dnat) {
				t.Error("the ruleset was not closed again")
			}
		})
	}
}

// TestOpenIngressCrash: a crash after each step of an open comes back closed
// (a restart reads the record and renders from it), except after the record,
// where it is open.
func TestOpenIngressCrash(t *testing.T) {
	const id = "bx_abcdefgh"
	steps := []struct {
		name     string
		prepare  func(m *Manager, r *netTestRunner)
		wantHeld bool
	}{
		{"before the ruleset", func(m *Manager, r *netTestRunner) {
			r.failOnce, r.failErr = "nft -f -", errors.New("nft: busy")
		}, true},
		{"between ruleset and record", func(m *Manager, r *netTestRunner) {
			m.state = &netTestState{writeFailures: 1}
		}, true},
		{"after the record", func(m *Manager, r *netTestRunner) {}, false},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			cfg := netTestConfig(t)
			m, runner, _ := netTestManager(t, cfg)
			lease, err := m.Setup(t.Context(), id, true)
			if err != nil {
				t.Fatal(err)
			}
			lease.Close()
			step.prepare(m, runner)
			_ = m.OpenIngress(t.Context(), id)

			// The process dies here: a new one reads the state directory
			// and renders the rules from it.
			r2 := netTestNewRunner(t)
			m2, err := New(cfg, Deps{Runner: r2, Taps: netTestNewTapper(t, r2)})
			if err != nil {
				t.Fatal(err)
			}
			defer m2.Close()
			if got := m2.IngressHeld(id); got != step.wantHeld {
				t.Fatalf("held after a crash %s = %v, want %v", step.name, got, step.wantHeld)
			}
			if _, err := m2.Reconcile(t.Context(), []string{id}); err != nil {
				t.Fatal(err)
			}
			open := strings.Contains(r2.lastNftBatch(t), "dnat ip to 10.42.0.2:22")
			if open == step.wantHeld {
				t.Errorf("the ruleset after the restart is open = %v, held = %v", open, step.wantHeld)
			}
		})
	}
}

// TestIngressHeldNeverWaits: a ruleset that is stuck in nft for one sandbox
// does not delay IngressHeld, which says what the last finished operation
// decided, and never says open before an open succeeded.
func TestIngressHeldNeverWaits(t *testing.T) {
	cfg := netTestConfig(t)
	m, runner, _ := netTestManager(t, cfg)
	for _, id := range []string{"bx_abcdefgh", "bx_98765432"} {
		lease, err := m.Setup(t.Context(), id, true)
		if err != nil {
			t.Fatal(err)
		}
		lease.Close()
	}
	reached, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce) // a failed test must not leave the command stuck
	runner.before = func(c netTestCommand) {
		if c.Name == "nft" {
			close(reached)
			<-release
		}
	}
	done := make(chan error, 1)
	go func() { done <- m.OpenIngress(t.Context(), "bx_abcdefgh") }()
	<-reached
	answered := make(chan [2]bool, 1)
	go func() { answered <- [2]bool{m.IngressHeld("bx_abcdefgh"), m.IngressHeld("bx_98765432")} }()
	select {
	case got := <-answered:
		if !got[0] || !got[1] {
			t.Errorf("held while the open is in progress = %v, want both true", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("IngressHeld waited for a ruleset")
	}
	runner.before = nil
	releaseOnce()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if m.IngressHeld("bx_abcdefgh") || !m.IngressHeld("bx_98765432") {
		t.Error("after the open: the opened sandbox is held or the other is not")
	}
}

// TestIngressHeldAfterFailedOpen: a failed open (ruleset or record) leaves the
// snapshot held.
func TestIngressHeldAfterFailedOpen(t *testing.T) {
	cfg := netTestConfig(t)
	m, runner, _ := netTestManager(t, cfg)
	lease, err := m.Setup(t.Context(), "bx_abcdefgh", true)
	if err != nil {
		t.Fatal(err)
	}
	lease.Close()
	runner.failOnce, runner.failErr = "nft -f -", errors.New("nft: busy")
	if err := m.OpenIngress(t.Context(), "bx_abcdefgh"); err == nil || !m.IngressHeld("bx_abcdefgh") {
		t.Errorf("failed ruleset: err %v, held %v", err, m.IngressHeld("bx_abcdefgh"))
	}
	m.state = &netTestState{writeFailures: 1}
	if err := m.OpenIngress(t.Context(), "bx_abcdefgh"); err == nil || !m.IngressHeld("bx_abcdefgh") {
		t.Errorf("failed record: err %v, held %v", err, m.IngressHeld("bx_abcdefgh"))
	}
	if err := m.Release(t.Context(), "bx_abcdefgh"); err != nil || m.IngressHeld("bx_abcdefgh") {
		t.Errorf("after release: err %v, held %v", err, m.IngressHeld("bx_abcdefgh"))
	}
}
