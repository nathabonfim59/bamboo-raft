package nodenet

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

// Rules of a closed SSH ingress (SetIngressClosed), as the reference
// allocation bx_abcdefgh (10.42.0.2, port 30000) renders them.
const (
	closedTestID       = "bx_abcdefgh"
	closedTestDNAT     = `iifname != "bbraft0" ip daddr 203.0.113.10 tcp dport 30000 dnat ip to 10.42.0.2:22`
	closedTestAccept   = `ip daddr 10.42.0.2 tcp dport 22 ct status dnat ct original ip daddr 203.0.113.10 ct original proto-dst 30000 accept`
	closedTestReply    = `ip saddr 10.42.0.2 tcp sport 22 ct state established ct status dnat ct original ip daddr 203.0.113.10 ct original proto-dst 30000 accept`
	closedTestInReset  = `oifname "bbraft0" ip daddr 10.42.0.2 tcp dport 22 ct status dnat ct original ip daddr 203.0.113.10 ct original proto-dst 30000 reject with tcp reset`
	closedTestOutReset = `iifname "bbraft0" ip saddr 10.42.0.2 tcp sport 22 ct status dnat ct original ip daddr 203.0.113.10 ct original proto-dst 30000 reject with tcp reset`
	closedTestFlowDst  = "203.0.113.10:30000"
)

// closedTestFlows is a Flows that records each call as a "flows <dst>"
// command in the runner, so its order against the nft batches shows.
type closedTestFlows struct {
	runner *netTestRunner
	mu     sync.Mutex
	err    error // returned by the next call, then cleared
}

func (f *closedTestFlows) DeleteTCPFlows(_ context.Context, dst netip.AddrPort) (int, error) {
	f.runner.mu.Lock()
	f.runner.runs = append(f.runner.runs, netTestCommand{Name: "flows", Args: []string{dst.String()}})
	f.runner.mu.Unlock()
	f.mu.Lock()
	defer f.mu.Unlock()
	err := f.err
	f.err = nil
	return 1, err
}

func (f *closedTestFlows) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// closedTestManager is netTestManager with a recording Flows; it returns the
// configuration so a test can start a second manager on the same state.
func closedTestManager(t *testing.T) (*Manager, *netTestRunner, *closedTestFlows, Config) {
	t.Helper()
	cfg := netTestConfig(t)
	runner := netTestNewRunner(t)
	flows := &closedTestFlows{runner: runner}
	m, err := New(cfg, Deps{Runner: runner, Taps: netTestNewTapper(t, runner), Flows: flows})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	return m, runner, flows, cfg
}

// closedTestRestart is a new manager over cfg's state directory, as a node
// restart makes it, with the first ruleset it renders (Reconcile).
func closedTestRestart(t *testing.T, cfg Config) (*Manager, string) {
	t.Helper()
	runner := netTestNewRunner(t)
	m, err := New(cfg, Deps{Runner: runner, Taps: netTestNewTapper(t, runner), Flows: &closedTestFlows{runner: runner}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	if _, err := m.Reconcile(t.Context(), []string{closedTestID}); err != nil {
		t.Fatal(err)
	}
	return m, runner.lastNftBatch(t)
}

// closedTestSetup allocates closedTestID with the given ingress state.
func closedTestSetup(t *testing.T, m *Manager, ingress IngressState) {
	t.Helper()
	lease, err := m.SetupIngress(t.Context(), closedTestID, ingress)
	if err != nil {
		t.Fatal(err)
	}
	lease.Close()
}

// closedTestRules says whether a ruleset has the closed rules of closedTestID
// (DNAT and both resets, no accept) or its open ones (DNAT and both accepts,
// no reset); anything else fails the test.
func closedTestRules(t *testing.T, when, batch string) (closed bool) {
	t.Helper()
	has := func(s string) bool { return strings.Contains(batch, s) }
	switch {
	case has(closedTestDNAT) && has(closedTestInReset) && has(closedTestOutReset) && !has(closedTestAccept) && !has(closedTestReply):
		return true
	case has(closedTestDNAT) && has(closedTestAccept) && has(closedTestReply) && !has(closedTestInReset) && !has(closedTestOutReset):
		return false
	}
	t.Fatalf("%s: the ruleset is neither closed nor open for %s:\n%s", when, closedTestID, batch)
	return false
}

// closedTestRecord says whether the state file of closedTestID records closed.
func closedTestRecord(t *testing.T, cfg Config) bool {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(cfg.StateDir, closedTestID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Contains(string(raw), `"ingressClosed":true`)
}

// TestRulesetClosedGolden: a closed allocation keeps its DNAT and resets both
// directions instead of accepting them; held and closed renders as closed;
// the SYN-only rule is there whatever the allocations.
func TestRulesetClosedGolden(t *testing.T) {
	cfg := netTestConfig(t)
	closed := netTestAllocation(cfg, closedTestID, netip.MustParseAddr("10.42.0.2"), 30000)
	closed.IngressClosed = true
	heldClosed := netTestAllocation(cfg, "bx_98765432", netip.MustParseAddr("10.42.0.3"), 30001)
	heldClosed.IngressClosed = true
	heldClosed.IngressHeld = true
	got, err := Ruleset(cfg, []Allocation{closed, heldClosed})
	if err != nil {
		t.Fatalf("Ruleset: %v", err)
	}
	netTestGolden(t, "ruleset-closed.nft", got)
	if !closedTestRules(t, "closed", got) {
		t.Error("a closed allocation renders open")
	}
	for _, frag := range []string{
		"tcp dport 30001 dnat ip to 10.42.0.3:22",
		`oifname "bbraft0" ip daddr 10.42.0.3 tcp dport 22 ct status dnat ct original ip daddr 203.0.113.10 ct original proto-dst 30001 reject with tcp reset`,
		`iifname "bbraft0" ip saddr 10.42.0.3 tcp sport 22 ct status dnat ct original ip daddr 203.0.113.10 ct original proto-dst 30001 reject with tcp reset`,
		"ct state new tcp flags & (fin|syn|rst|ack) != syn reject with tcp reset",
	} {
		if !strings.Contains(got, frag) {
			t.Errorf("ruleset lacks %q", frag)
		}
	}
	if strings.Contains(got, "proto-dst 30001 accept") {
		t.Error("a held and closed allocation has an accept rule")
	}

	// Held alone is absent, not refused: closing is what adds the resets.
	held := heldClosed
	held.IngressClosed = false
	gotHeld, err := Ruleset(cfg, []Allocation{closed, held})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(gotHeld, "proto-dst 30001 reject") || strings.Contains(gotHeld, "dnat ip to 10.42.0.3:22") {
		t.Error("a held allocation that is not closed has a DNAT or reset rule")
	}
	// Opened is the same ruleset as never closed.
	opened := closed
	opened.IngressClosed = false
	gotOpened, err := Ruleset(cfg, []Allocation{opened})
	if err != nil {
		t.Fatal(err)
	}
	never, err := Ruleset(cfg, []Allocation{netTestAllocation(cfg, closedTestID, netip.MustParseAddr("10.42.0.2"), 30000)})
	if err != nil {
		t.Fatal(err)
	}
	if gotOpened != never {
		t.Error("an opened allocation renders differently from one never closed")
	}
}

// TestRulesetSYNOnlyNeedsIngress: without an SSH ingress there is no SYN-only
// rule, and the rule never applies to the guest bridge as a source.
func TestRulesetSYNOnlyNeedsIngress(t *testing.T) {
	cfg := netTestConfig(t)
	cfg.IngressAddr = netip.Addr{}
	cfg.SSHPorts = PortRange{}
	got, err := Ruleset(cfg, []Allocation{netTestAllocation(cfg, closedTestID, netip.MustParseAddr("10.42.0.2"), 0)})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "tcp flags") {
		t.Error("a node without an SSH ingress renders the SYN-only rule")
	}
	cfg = netTestConfig(t)
	got, err = Ruleset(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := `oifname "bbraft0" iifname != "bbraft0" ip daddr @vm_addrs tcp dport 22 ct status dnat ct state new tcp flags & (fin|syn|rst|ack) != syn reject with tcp reset`
	if !strings.Contains(got, want) {
		t.Errorf("ruleset lacks %q", want)
	}
	// It comes before every SSH accept, or a picked-up flow would be accepted
	// first.
	got, err = Ruleset(cfg, []Allocation{netTestAllocation(cfg, closedTestID, netip.MustParseAddr("10.42.0.2"), 30000)})
	if err != nil {
		t.Fatal(err)
	}
	if syn, accept := strings.Index(got, want), strings.Index(got, closedTestAccept); syn < 0 || accept < 0 || syn > accept {
		t.Errorf("the SYN-only rule (at %d) is not before the SSH accept (at %d)", syn, accept)
	}
}

// TestAllocationClosedRecord: the field is omitted when false and a record
// without it reads open; a closed one survives a restart, and the first
// ruleset of the restarted manager is already closed.
func TestAllocationClosedRecord(t *testing.T) {
	m, runner, _, cfg := closedTestManager(t)
	closedTestSetup(t, m, IngressState{Closed: true})
	if !closedTestRecord(t, cfg) {
		t.Fatal("the record of a closed allocation does not say closed")
	}
	if !closedTestRules(t, "after SetupIngress", runner.lastNftBatch(t)) {
		t.Error("the first ruleset of a closed allocation is open")
	}
	m2, first := closedTestRestart(t, cfg)
	if !m2.IngressClosed(closedTestID) {
		t.Error("a closed allocation reads open after a restart")
	}
	if !closedTestRules(t, "the first ruleset after a restart", first) {
		t.Error("the first ruleset after a restart is open")
	}
	if err := m2.SetIngressClosed(t.Context(), closedTestID, false); err != nil {
		t.Fatal(err)
	}
	if closedTestRecord(t, cfg) {
		t.Error("the record still says closed after the open")
	}
	raw, err := os.ReadFile(filepath.Join(cfg.StateDir, closedTestID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "ingressClosed") {
		t.Errorf("an open record names the field: %s", raw)
	}

	// A record of the version before: a literal, as an older node wrote it.
	legacy := `{"sandboxId":"bx_abcdefgh","guestIp":"10.42.0.2","prefix":"10.42.0.0/16","gateway":"10.42.0.1",` +
		`"bridge":"bbraft0","mac":"52:54:00:2a:00:02","tap":"` + tapFor(closedTestID) + `",` +
		`"ingressAddr":"203.0.113.10","sshPort":30000,"createdAt":"2026-11-01T10:00:00Z"}`
	if err := os.WriteFile(filepath.Join(cfg.StateDir, closedTestID+".json"), []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadAllocations(m2.root, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := loaded[closedTestID]; !ok || a.IngressClosed {
		t.Errorf("a record without the field reads %+v", a)
	}
}

// TestSetIngressClosed: the order of each step and what every failure leaves.
func TestSetIngressClosed(t *testing.T) {
	closeIt := func(t *testing.T, m *Manager) {
		t.Helper()
		if err := m.SetIngressClosed(t.Context(), closedTestID, true); err != nil {
			t.Fatalf("close: %v", err)
		}
	}
	t.Run("close renders and records, every time", func(t *testing.T) {
		m, runner, _, cfg := closedTestManager(t)
		closedTestSetup(t, m, IngressState{})
		closeIt(t, m)
		if !m.IngressClosed(closedTestID) || !closedTestRecord(t, cfg) || !closedTestRules(t, "after the close", runner.lastNftBatch(t)) {
			t.Fatal("not closed in memory, on disk and in the rules")
		}
		before := len(runner.nftBatches())
		closeIt(t, m)
		if got := len(runner.nftBatches()); got != before+1 {
			t.Errorf("a repeated close rendered %d rulesets, want 1", got-before)
		}
		if runner.indexOf("flows") >= 0 {
			t.Error("a close deleted flows")
		}
	})
	t.Run("unknown sandbox and open of an open one change nothing", func(t *testing.T) {
		m, runner, _, _ := closedTestManager(t)
		closedTestSetup(t, m, IngressState{})
		before := len(runner.commands())
		for _, call := range []struct {
			id     string
			closed bool
		}{{"bx_98765432", true}, {"bx_98765432", false}, {closedTestID, false}} {
			if err := m.SetIngressClosed(t.Context(), call.id, call.closed); err != nil {
				t.Errorf("SetIngressClosed(%s, %v) = %v", call.id, call.closed, err)
			}
		}
		if got := runner.commands()[before:]; len(got) != 0 {
			t.Errorf("commands for nothing: %q", got)
		}
	})
	t.Run("open deletes the flows before the open ruleset", func(t *testing.T) {
		m, runner, _, cfg := closedTestManager(t)
		closedTestSetup(t, m, IngressState{Closed: true})
		start := len(runner.commands())
		if err := m.SetIngressClosed(t.Context(), closedTestID, false); err != nil {
			t.Fatal(err)
		}
		cmds := runner.commands()[start:]
		if len(cmds) != 2 || cmds[0] != "flows "+closedTestFlowDst || !strings.HasPrefix(cmds[1], "nft -f -") {
			t.Fatalf("the open ran %q, want the flow delete of %s and then one ruleset", cmds, closedTestFlowDst)
		}
		if m.IngressClosed(closedTestID) || closedTestRecord(t, cfg) || closedTestRules(t, "after the open", runner.lastNftBatch(t)) {
			t.Error("not open in memory, on disk and in the rules")
		}
	})
	t.Run("failed flow delete keeps it closed", func(t *testing.T) {
		m, runner, flows, cfg := closedTestManager(t)
		closedTestSetup(t, m, IngressState{Closed: true})
		before := len(runner.nftBatches())
		flows.fail(errors.New("netlink: operation not permitted"))
		if err := m.SetIngressClosed(t.Context(), closedTestID, false); err == nil {
			t.Fatal("want an error")
		}
		if got := len(runner.nftBatches()); got != before {
			t.Errorf("%d rulesets rendered after a failed delete", got-before)
		}
		if !m.IngressClosed(closedTestID) || !closedTestRecord(t, cfg) {
			t.Error("a failed delete opened the allocation")
		}
	})
	t.Run("failed open ruleset keeps it closed", func(t *testing.T) {
		m, runner, _, cfg := closedTestManager(t)
		closedTestSetup(t, m, IngressState{Closed: true})
		runner.failOnce, runner.failErr = "nft -f -", errors.New("nft: busy")
		if err := m.SetIngressClosed(t.Context(), closedTestID, false); err == nil {
			t.Fatal("want an error")
		}
		if !m.IngressClosed(closedTestID) || !closedTestRecord(t, cfg) {
			t.Error("a failed ruleset opened the allocation")
		}
		// Any later ruleset renders it closed.
		closedTestSetup(t, m, IngressState{Closed: true})
		if !closedTestRules(t, "the next ruleset", runner.lastNftBatch(t)) {
			t.Error("the next ruleset is open")
		}
	})
	for _, afterRename := range []bool{false, true} {
		name := "failed open record closes the ruleset again"
		if afterRename {
			name += ", after its rename"
		}
		t.Run(name, func(t *testing.T) {
			m, runner, _, cfg := closedTestManager(t)
			closedTestSetup(t, m, IngressState{Closed: true})
			m.state = &netTestState{afterRename: afterRename, writeFailures: 1, writeErr: errors.New("state: input/output error")}
			if err := m.SetIngressClosed(t.Context(), closedTestID, false); err == nil {
				t.Fatal("want an error")
			}
			if !m.IngressClosed(closedTestID) || !closedTestRecord(t, cfg) {
				t.Error("memory or record opened although the record write failed")
			}
			if !closedTestRules(t, "after the failed record", runner.lastNftBatch(t)) {
				t.Error("the ruleset was not closed again")
			}
		})
	}
	t.Run("failed close record keeps it closed in memory", func(t *testing.T) {
		m, runner, _, _ := closedTestManager(t)
		closedTestSetup(t, m, IngressState{})
		m.state = &netTestState{writeFailures: 1, writeErr: errors.New("state: input/output error")}
		if err := m.SetIngressClosed(t.Context(), closedTestID, true); err == nil {
			t.Fatal("want an error")
		}
		if !m.IngressClosed(closedTestID) {
			t.Fatal("a failed close record opened the allocation in memory")
		}
		// The next ruleset, of whatever operation, is closed.
		lease, err := m.Setup(t.Context(), "bx_98765432", false)
		if err != nil {
			t.Fatal(err)
		}
		lease.Close()
		if !closedTestRules(t, "the next ruleset", runner.lastNftBatch(t)) {
			t.Error("the next ruleset is open")
		}
	})
	t.Run("failed close ruleset keeps it closed", func(t *testing.T) {
		m, runner, _, cfg := closedTestManager(t)
		closedTestSetup(t, m, IngressState{})
		runner.failOnce, runner.failErr = "nft -f -", errors.New("nft: busy")
		if err := m.SetIngressClosed(t.Context(), closedTestID, true); err == nil {
			t.Fatal("want an error")
		}
		if !m.IngressClosed(closedTestID) || !closedTestRecord(t, cfg) {
			t.Error("a failed close ruleset left the allocation open")
		}
		closeIt(t, m)
		if !closedTestRules(t, "the repeat", runner.lastNftBatch(t)) {
			t.Error("the repeated close did not render closed")
		}
	})
	t.Run("cancelled context changes nothing", func(t *testing.T) {
		m, runner, _, _ := closedTestManager(t)
		closedTestSetup(t, m, IngressState{})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		before := len(runner.commands())
		if err := m.SetIngressClosed(ctx, closedTestID, true); !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		if m.IngressClosed(closedTestID) || len(runner.commands()) != before {
			t.Error("a cancelled close changed something")
		}
	})
}

// TestSetIngressClosedCrash: a node that dies after any step of a close or an
// open comes back closed, except after the open's record, and the first
// ruleset of the new process says so: no window where the forward accepts.
func TestSetIngressClosedCrash(t *testing.T) {
	steps := []struct {
		name       string
		from       IngressState
		closed     bool
		prepare    func(m *Manager, r *netTestRunner, f *closedTestFlows)
		wantClosed bool
	}{
		{"close: before the ruleset", IngressState{}, true, func(m *Manager, r *netTestRunner, f *closedTestFlows) {
			r.failOnce, r.failErr = "nft -f -", errors.New("nft: busy")
		}, true},
		{"close: done", IngressState{}, true, func(*Manager, *netTestRunner, *closedTestFlows) {}, true},
		{"open: at the flow delete", IngressState{Closed: true}, false, func(m *Manager, r *netTestRunner, f *closedTestFlows) {
			f.fail(errors.New("netlink: busy"))
		}, true},
		{"open: before the ruleset", IngressState{Closed: true}, false, func(m *Manager, r *netTestRunner, f *closedTestFlows) {
			r.failOnce, r.failErr = "nft -f -", errors.New("nft: busy")
		}, true},
		{"open: between ruleset and record", IngressState{Closed: true}, false, func(m *Manager, r *netTestRunner, f *closedTestFlows) {
			m.state = &netTestState{writeFailures: 1}
		}, true},
		{"open: done", IngressState{Closed: true}, false, func(*Manager, *netTestRunner, *closedTestFlows) {}, false},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			m, runner, flows, cfg := closedTestManager(t)
			closedTestSetup(t, m, step.from)
			step.prepare(m, runner, flows)
			_ = m.SetIngressClosed(t.Context(), closedTestID, step.closed)
			m2, first := closedTestRestart(t, cfg)
			if got := m2.IngressClosed(closedTestID); got != step.wantClosed {
				t.Errorf("closed after the restart = %v, want %v", got, step.wantClosed)
			}
			if got := closedTestRules(t, "the first ruleset after the restart", first); got != step.wantClosed {
				t.Errorf("the first ruleset after the restart is closed = %v, want %v", got, step.wantClosed)
			}
		})
	}
}

// TestSetupIngressClosed: a new allocation is closed from its first ruleset;
// an adopted one takes Closed only to close, never to open.
func TestSetupIngressClosed(t *testing.T) {
	for _, tt := range []struct {
		name          string
		first, second IngressState
		want          bool
	}{
		{"new closed", IngressState{Closed: true}, IngressState{Closed: true}, true},
		{"open adopted closed", IngressState{}, IngressState{Closed: true}, true},
		{"closed adopted open stays closed", IngressState{Closed: true}, IngressState{}, true},
		{"held and closed adopted held", IngressState{Held: true, Closed: true}, IngressState{Held: true}, true},
		{"open adopted open", IngressState{}, IngressState{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m, runner, _, cfg := closedTestManager(t)
			closedTestSetup(t, m, tt.first)
			if tt.first.Closed && !closedTestRules(t, "the first ruleset", runner.nftBatches()[0]) {
				t.Error("the first ruleset that names a closed allocation is open")
			}
			closedTestSetup(t, m, tt.second)
			if got := m.IngressClosed(closedTestID); got != tt.want {
				t.Errorf("closed after the adopt = %v, want %v", got, tt.want)
			}
			if got := closedTestRecord(t, cfg); got != tt.want {
				t.Errorf("record closed after the adopt = %v, want %v", got, tt.want)
			}
			if m.IngressHeld(closedTestID) != tt.second.Held {
				t.Errorf("held after the adopt = %v, want %v", m.IngressHeld(closedTestID), tt.second.Held)
			}
			if tt.want && !tt.second.Held && !closedTestRules(t, "after the adopt", runner.lastNftBatch(t)) {
				t.Error("the ruleset after the adopt is open")
			}
			if runner.indexOf("flows") >= 0 {
				t.Error("a Setup deleted flows")
			}
		})
	}
}

// TestOpenIngressKeepsClosed: the end of a hold leaves a closed ingress
// closed, and an open does not end a hold.
func TestOpenIngressKeepsClosed(t *testing.T) {
	m, runner, _, cfg := closedTestManager(t)
	closedTestSetup(t, m, IngressState{Held: true, Closed: true})
	if err := m.OpenIngress(t.Context(), closedTestID); err != nil {
		t.Fatal(err)
	}
	if m.IngressHeld(closedTestID) || !m.IngressClosed(closedTestID) || !closedTestRecord(t, cfg) {
		t.Fatalf("after the end of the hold: held %v, closed %v", m.IngressHeld(closedTestID), m.IngressClosed(closedTestID))
	}
	if !closedTestRules(t, "after the end of the hold", runner.lastNftBatch(t)) {
		t.Error("the end of the hold opened a closed ingress")
	}

	m2, _, _, _ := closedTestManager(t)
	closedTestSetup(t, m2, IngressState{Held: true, Closed: true})
	if err := m2.SetIngressClosed(t.Context(), closedTestID, false); err != nil {
		t.Fatal(err)
	}
	if !m2.IngressHeld(closedTestID) || m2.IngressClosed(closedTestID) {
		t.Errorf("after the open: held %v, closed %v; want held and open", m2.IngressHeld(closedTestID), m2.IngressClosed(closedTestID))
	}
}

// TestReleaseEndsClosed: a released allocation takes its closed state with
// it; the next Setup is what the caller says.
func TestReleaseEndsClosed(t *testing.T) {
	m, runner, _, _ := closedTestManager(t)
	closedTestSetup(t, m, IngressState{Closed: true})
	if err := m.Release(t.Context(), closedTestID); err != nil {
		t.Fatal(err)
	}
	if m.IngressClosed(closedTestID) {
		t.Error("a released sandbox reads closed")
	}
	closedTestSetup(t, m, IngressState{})
	if closedTestRules(t, "after release and Setup", runner.lastNftBatch(t)) {
		t.Error("a new allocation of a released closed sandbox is closed")
	}
}

// closedTestAttr is one netlink attribute, padded.
func closedTestAttr(typ uint16, value []byte) []byte {
	b := binary.NativeEndian.AppendUint16(nil, uint16(unix.SizeofNlAttr+len(value)))
	b = binary.NativeEndian.AppendUint16(b, typ)
	b = append(b, value...)
	return append(b, make([]byte, nlAlign(len(b))-len(b))...)
}

func closedTestNested(typ uint16, attrs ...[]byte) []byte {
	return closedTestAttr(typ|unix.NLA_F_NESTED, slices.Concat(attrs...))
}

// closedTestTuple is a CTA_TUPLE_ORIG of an IPv4 flow.
func closedTestTuple(src, dst netip.AddrPort, proto uint8) []byte {
	s, d := src.Addr().As4(), dst.Addr().As4()
	return closedTestNested(ctaTupleOrig,
		closedTestNested(ctaTupleIP, closedTestAttr(1, s[:]), closedTestAttr(ctaIPv4Dst, d[:])),
		closedTestNested(ctaTupleProto,
			closedTestAttr(ctaProtoNum, []byte{proto}),
			closedTestAttr(2, binary.BigEndian.AppendUint16(nil, src.Port())),
			closedTestAttr(ctaProtoDstPort, binary.BigEndian.AppendUint16(nil, dst.Port()))))
}

// closedTestMessage is one netlink message of a dump answer: the header, an
// nfgenmsg and the attributes.
func closedTestMessage(typ uint16, seq uint32, attrs []byte) []byte {
	return nlRequest(typ, unix.NLM_F_MULTI, seq, attrs)
}

// TestCtRequests: the exact bytes of a dump and a delete.
func TestCtRequests(t *testing.T) {
	dump := ctDumpRequest(7)
	if len(dump) != 20 {
		t.Fatalf("dump request is %d bytes, want 20", len(dump))
	}
	if got := binary.NativeEndian.Uint32(dump[0:4]); got != 20 {
		t.Errorf("length %d", got)
	}
	if got := binary.NativeEndian.Uint16(dump[4:6]); got != 0x101 {
		t.Errorf("type %#x, want 0x101 (ctnetlink, IPCTNL_MSG_CT_GET)", got)
	}
	if got := binary.NativeEndian.Uint16(dump[6:8]); got != unix.NLM_F_REQUEST|unix.NLM_F_DUMP {
		t.Errorf("flags %#x", got)
	}
	if got := binary.NativeEndian.Uint32(dump[8:12]); got != 7 {
		t.Errorf("seq %d", got)
	}
	if !bytes.Equal(dump[16:20], []byte{unix.AF_INET, 0, 0, 0}) {
		t.Errorf("nfgenmsg % x", dump[16:20])
	}

	orig := closedTestTuple(netip.MustParseAddrPort("198.51.100.7:50000"), netip.MustParseAddrPort(closedTestFlowDst), unix.IPPROTO_TCP)
	id := closedTestAttr(ctaID, []byte{0, 0, 0, 9})
	zone := closedTestAttr(ctaZone, []byte{0, 0})
	del := ctDeleteRequest(8, ctEntry{orig: orig, id: id[:8], zone: zone[:6]})
	if got := binary.NativeEndian.Uint16(del[4:6]); got != 0x102 {
		t.Errorf("type %#x, want 0x102 (ctnetlink, IPCTNL_MSG_CT_DELETE)", got)
	}
	if got := binary.NativeEndian.Uint16(del[6:8]); got != unix.NLM_F_REQUEST|unix.NLM_F_ACK {
		t.Errorf("flags %#x", got)
	}
	// The unpadded zone of the dump is padded on the way out.
	if want := slices.Concat(orig, id, zone); !bytes.Equal(del[20:], want) {
		t.Errorf("delete attributes\n% x\nwant\n% x", del[20:], want)
	}
	if got := binary.NativeEndian.Uint32(del[0:4]); int(got) != len(del) || len(del)%4 != 0 {
		t.Errorf("length %d of %d bytes", got, len(del))
	}
}

// TestParseCtEntry: a dumped entry yields its protocol, its original
// destination and its attributes as sent.
func TestParseCtEntry(t *testing.T) {
	orig := closedTestTuple(netip.MustParseAddrPort("198.51.100.7:50000"), netip.MustParseAddrPort(closedTestFlowDst), unix.IPPROTO_TCP)
	reply := closedTestTuple(netip.MustParseAddrPort("10.42.0.2:22"), netip.MustParseAddrPort("198.51.100.7:50000"), unix.IPPROTO_TCP)
	binary.NativeEndian.PutUint16(reply[2:4], 2|unix.NLA_F_NESTED) // CTA_TUPLE_REPLY
	id := closedTestAttr(ctaID, []byte{0, 0, 0, 9})
	body := slices.Concat([]byte{unix.AF_INET, 0, 0, 0}, orig, reply, closedTestAttr(3, []byte{0, 0, 1, 0x88}), id)
	e, err := parseCtEntry(body)
	if err != nil {
		t.Fatal(err)
	}
	if e.proto != unix.IPPROTO_TCP || e.dst != netip.MustParseAddrPort(closedTestFlowDst) {
		t.Errorf("entry proto %d dst %s", e.proto, e.dst)
	}
	if !bytes.Equal(e.orig, orig) || !bytes.Equal(e.id, id) || e.zone != nil {
		t.Errorf("attributes orig % x id % x zone % x", e.orig, e.id, e.zone)
	}

	// UDP to the same port is another flow; a tuple without ports matches
	// no port.
	udp := closedTestTuple(netip.MustParseAddrPort("198.51.100.7:50000"), netip.MustParseAddrPort(closedTestFlowDst), unix.IPPROTO_UDP)
	if e, err := parseCtEntry(slices.Concat([]byte{unix.AF_INET, 0, 0, 0}, udp)); err != nil || e.proto != unix.IPPROTO_UDP {
		t.Errorf("udp entry %+v, %v", e, err)
	}
	icmp := closedTestNested(ctaTupleOrig,
		closedTestNested(ctaTupleIP, closedTestAttr(ctaIPv4Dst, []byte{203, 0, 113, 10})),
		closedTestNested(ctaTupleProto, closedTestAttr(ctaProtoNum, []byte{1})))
	if e, err := parseCtEntry(slices.Concat([]byte{unix.AF_INET, 0, 0, 0}, icmp)); err != nil || e.dst.IsValid() {
		t.Errorf("icmp entry %+v, %v", e, err)
	}

	nfgen := []byte{unix.AF_INET, 0, 0, 0}
	for _, bad := range []struct {
		name string
		b    []byte
	}{
		{"no nfgenmsg", []byte{unix.AF_INET}},
		{"no original tuple", slices.Concat(nfgen, id)},
		{"short attribute", slices.Concat(nfgen, []byte{2, 0})},
		{"attribute too long", slices.Concat(nfgen, binary.NativeEndian.AppendUint16(nil, 40), []byte{1, 0x80, 0, 0})},
		{"bad address", slices.Concat(nfgen, closedTestNested(ctaTupleOrig,
			closedTestNested(ctaTupleIP, closedTestAttr(ctaIPv4Dst, []byte{203, 0, 113}))))},
		{"bad port", slices.Concat(nfgen, closedTestNested(ctaTupleOrig,
			closedTestNested(ctaTupleProto, closedTestAttr(ctaProtoDstPort, []byte{1}))))},
	} {
		if _, err := parseCtEntry(bad.b); err == nil {
			t.Errorf("%s: parsed", bad.name)
		}
	}
}

// TestSplitNetlink: a datagram of several messages, and broken ones.
func TestSplitNetlink(t *testing.T) {
	entry := closedTestMessage(ctMsgType(ipctnlMsgCtNew), 3, closedTestTuple(
		netip.MustParseAddrPort("198.51.100.7:50000"), netip.MustParseAddrPort(closedTestFlowDst), unix.IPPROTO_TCP))
	done := binary.NativeEndian.AppendUint32(nil, unix.NLMSG_HDRLEN+4)
	done = binary.NativeEndian.AppendUint16(done, unix.NLMSG_DONE)
	done = binary.NativeEndian.AppendUint16(done, unix.NLM_F_MULTI)
	done = binary.NativeEndian.AppendUint32(done, 3)
	done = binary.NativeEndian.AppendUint32(done, 0)
	done = binary.NativeEndian.AppendUint32(done, 0)
	msgs, err := splitNetlink(slices.Concat(entry, done))
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || msgs[0].typ != ctMsgType(ipctnlMsgCtNew) || msgs[0].seq != 3 || msgs[1].typ != unix.NLMSG_DONE {
		t.Fatalf("messages %+v", msgs)
	}
	if e, err := parseCtEntry(msgs[0].payload); err != nil || e.dst != netip.MustParseAddrPort(closedTestFlowDst) {
		t.Errorf("entry %+v, %v", e, err)
	}
	if doneErrno(msgs[1].payload) != 0 {
		t.Error("a clean NLMSG_DONE carries an error")
	}
	for _, bad := range []struct {
		name string
		b    []byte
	}{
		{"short header", entry[:10]},
		{"too long", slices.Concat(binary.NativeEndian.AppendUint32(nil, 400), entry[4:])},
		{"too short", slices.Concat(binary.NativeEndian.AppendUint32(nil, 8), entry[4:])},
	} {
		if _, err := splitNetlink(bad.b); err == nil {
			t.Errorf("%s: split", bad.name)
		}
	}

	enoent := int32(unix.ENOENT)
	ack := binary.NativeEndian.AppendUint32(nil, uint32(-enoent))
	if errno, err := ackErrno(ack); err != nil || errno != unix.ENOENT {
		t.Errorf("ack errno %v, %v", errno, err)
	}
	if _, err := ackErrno(ack[:2]); err == nil {
		t.Error("a short error message parsed")
	}
}

// TestDeleteTCPFlowsArguments: only an IPv4 address and port, and a
// cancelled context opens no socket.
func TestDeleteTCPFlowsArguments(t *testing.T) {
	opened := false
	f := netlinkFlows{socket: func() (int, error) { opened = true; return -1, errors.New("no socket in this test") }}
	for _, dst := range []netip.AddrPort{
		netip.MustParseAddrPort("[2001:db8::1]:30000"),
		netip.MustParseAddrPort("[::ffff:203.0.113.10]:30000"),
		netip.MustParseAddrPort("203.0.113.10:0"),
		{},
	} {
		if _, err := f.DeleteTCPFlows(t.Context(), dst); err == nil {
			t.Errorf("DeleteTCPFlows(%s) accepted", dst)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.DeleteTCPFlows(ctx, netip.MustParseAddrPort(closedTestFlowDst)); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
	if opened {
		t.Error("a socket was opened for a refused call")
	}
	if _, err := f.DeleteTCPFlows(t.Context(), netip.MustParseAddrPort(closedTestFlowDst)); err == nil || !opened {
		t.Errorf("a socket that fails to open: %v, opened %v", err, opened)
	}
}
