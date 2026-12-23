package node

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	healthUnknown  = nodev1.HealthState_HEALTH_STATE_UNKNOWN
	healthOK       = nodev1.HealthState_HEALTH_STATE_OK
	healthDegraded = nodev1.HealthState_HEALTH_STATE_DEGRADED
)

// TestHealthStateMachine feeds probe results to the state machine, one at
// each millisecond 1, 2, 3, ..., and checks the health after every one.
func TestHealthStateMachine(t *testing.T) {
	const agent, network = healthReasonAgent, healthReasonNetwork
	type step struct {
		fail   string // the probe's failure reason; "" is a success
		state  nodev1.HealthState
		reason string
		since  int64
	}
	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{"first success is OK", []step{
			{"", healthOK, "", 1},
			{"", healthOK, "", 1},
		}},
		{"one failure after OK keeps OK", []step{
			{"", healthOK, "", 1},
			{agent, healthOK, "", 1},
			{"", healthOK, "", 1},
			{network, healthOK, "", 1},
			{"", healthOK, "", 1},
		}},
		{"two failures in a row degrade", []step{
			{"", healthOK, "", 1},
			{agent, healthOK, "", 1},
			{agent, healthDegraded, agent, 3},
			{agent, healthDegraded, agent, 3},
		}},
		{"never OK: one failure stays UNKNOWN, two degrade", []step{
			{network, healthUnknown, "", 0},
			{network, healthDegraded, network, 2},
		}},
		{"never OK: one failure then success", []step{
			{network, healthUnknown, "", 0},
			{"", healthOK, "", 2},
		}},
		{"the second failure's reason is reported", []step{
			{agent, healthUnknown, "", 0},
			{network, healthDegraded, network, 2},
		}},
		{"a reason change keeps since", []step{
			{agent, healthUnknown, "", 0},
			{agent, healthDegraded, agent, 2},
			{network, healthDegraded, network, 2},
			{agent, healthDegraded, agent, 2},
		}},
		{"one success recovers, then two failures are needed again", []step{
			{agent, healthUnknown, "", 0},
			{agent, healthDegraded, agent, 2},
			{"", healthOK, "", 3},
			{agent, healthOK, "", 3},
			{network, healthDegraded, network, 5},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h healthState
			for i, s := range tc.steps {
				now := int64(i + 1)
				h = h.observe(time.UnixMilli(now), s.fail)
				got := h.proto()
				if got.State != s.state || got.Reason != s.reason || got.SinceUnixMs != s.since || got.CheckedAtUnixMs != now {
					t.Fatalf("after probe %d (%q): %v; want state %s reason %q since %d checked %d",
						now, s.fail, got, s.state, s.reason, s.since, now)
				}
			}
		})
	}
}

// How healthTestGuest answers Ping.
const (
	healthPingOK int32 = iota
	healthPingFail
	healthPingHang
)

// healthPings is how the test controls the guest's Ping, across boots.
type healthPings struct {
	mode   atomic.Int32
	port   atomic.Uint32 // health_port to report
	failed atomic.Int32  // Pings failed so far
}

// healthTestGuest is the real guest service of one boot with a controlled
// Ping.
type healthTestGuest struct {
	guestv1.GuestServer
	pings *healthPings
}

func (g healthTestGuest) Ping(ctx context.Context, req *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	switch g.pings.mode.Load() {
	case healthPingFail:
		g.pings.failed.Add(1)
		return nil, status.Error(codes.Unavailable, "health-test-marker: agent down")
	case healthPingHang:
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	resp, err := g.GuestServer.Ping(ctx, req)
	if err != nil {
		return nil, err
	}
	resp.HealthPort = g.pings.port.Load()
	return resp, nil
}

// How healthTestDialer answers DialGuest.
const (
	healthDialOK     int32 = iota // connects and answers "ok\n"
	healthDialRefuse              // the connect fails
	healthDialHang                // the connect never completes
	healthDialSilent              // connects, never answers
	healthDialClose               // connects and closes without answering
)

// healthTestDialer plays the guest's health port behind the fake network.
type healthTestDialer struct {
	mode atomic.Int32
}

func (d *healthTestDialer) dial(ctx context.Context, _ uint32) (net.Conn, error) {
	mode := d.mode.Load()
	switch mode {
	case healthDialRefuse:
		return nil, errors.New("health-test-marker: connection refused")
	case healthDialHang:
		<-ctx.Done()
		return nil, ctx.Err()
	}
	server, client := net.Pipe()
	switch mode {
	case healthDialSilent:
		// The pipe stays open until the prober closes its end.
		go func() {
			_, _ = io.Copy(io.Discard, server)
			server.Close()
		}()
	case healthDialClose:
		server.Close()
	default:
		go func() {
			_, _ = io.WriteString(server, "ok\n")
			server.Close()
		}()
	}
	return client, nil
}

// healthTestLog collects the node's log.
type healthTestLog struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (l *healthTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// transitions returns the health transition log lines.
func (l *healthTestLog) transitions() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.Lines(l.buf.String()) {
		if strings.Contains(line, "node: vm health changed") {
			out = append(out, strings.TrimSpace(line))
		}
	}
	return out
}

// healthEnv is a node probing every second (the shortest interval) whose
// guest and guest network the test controls.
type healthEnv struct {
	h     *harness
	guest *healthPings
	net   *fakeNetwork // nil in user mode
	dial  *healthTestDialer
	log   *healthTestLog
	id    string
}

const healthTestPortNumber = 47123

// newHealthEnv builds the node without a VM; seams set on the manager before
// create apply to its probers.
func newHealthEnv(t *testing.T, tap bool) *healthEnv {
	t.Helper()
	e := &healthEnv{guest: &healthPings{}, dial: &healthTestDialer{}, log: &healthTestLog{}, id: ids.Sandbox()}
	e.guest.port.Store(healthTestPortNumber)
	var network VMNetwork
	if tap {
		e.net = newFakeNetwork()
		e.net.dialGuest = e.dial.dial
		network = e.net
	}
	e.h = newHarness(t, harnessOptions{
		network: network,
		wrapGuest: func(g guestv1.GuestServer) guestv1.GuestServer {
			return healthTestGuest{GuestServer: g, pings: e.guest}
		},
		configure: func(cfg *Config) {
			cfg.HealthInterval = time.Second
			cfg.Log = slog.New(slog.NewTextHandler(e.log, nil))
		},
	})
	return e
}

func (e *healthEnv) create() { e.h.create(e.id, nil) }

func (e *healthEnv) health(t *testing.T) *nodev1.Health {
	t.Helper()
	return resetvmState(t, e.h.mg, e.id).GetHealth()
}

// wait polls GetVM until the health has state and reason.
func (e *healthEnv) wait(t *testing.T, state nodev1.HealthState, reason string) *nodev1.Health {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		h := e.health(t)
		if h.GetState() == state && h.GetReason() == reason {
			return h
		}
		if time.Now().After(deadline) {
			t.Fatalf("health is %v, want %s %q", h, state, reason)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestHealthProberTap(t *testing.T) {
	t.Parallel()
	e := newHealthEnv(t, true)
	// A clock that moves a second per probe, far from the real one.
	var ticks atomic.Int64
	e.h.mg.healthNow = func() time.Time { return time.Unix(1_000_000+ticks.Add(1), 0) }
	e.create()

	info, err := e.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || !info.GetHealth() {
		t.Fatalf("Info.health = %v, %v; want true", info.GetHealth(), err)
	}

	ok := e.wait(t, healthOK, "")
	if ok.SinceUnixMs != 1_000_001_000 || ok.CheckedAtUnixMs < ok.SinceUnixMs {
		t.Fatalf("first OK = %v, want since the first probe's time", ok)
	}
	want := e.id + ":47123"
	if log := e.net.dialLog(); !slices.Contains(log, want) {
		t.Fatalf("guest dials %v, want %s", log, want)
	}

	// Ping works, the guest's address does not answer.
	e.dial.mode.Store(healthDialRefuse)
	down := e.wait(t, healthDegraded, "network_unreachable")
	if down.SinceUnixMs <= ok.SinceUnixMs {
		t.Fatalf("DEGRADED since %d, want after OK since %d", down.SinceUnixMs, ok.SinceUnixMs)
	}

	e.dial.mode.Store(healthDialOK)
	back := e.wait(t, healthOK, "")
	if back.SinceUnixMs <= down.SinceUnixMs {
		t.Fatalf("recovered since %d, want after DEGRADED since %d", back.SinceUnixMs, down.SinceUnixMs)
	}

	// The agent stops answering: the guest is not dialed at all.
	e.guest.mode.Store(healthPingFail)
	agentDown := e.wait(t, healthDegraded, "guest_agent_unreachable")
	if n := e.guest.failed.Load(); n < 2 {
		t.Fatalf("DEGRADED after %d failed Pings, want 2", n)
	}
	dials := len(e.net.dialLog())

	// The agent is back but its address is not: the reason changes, since
	// stays.
	e.dial.mode.Store(healthDialRefuse)
	if n := len(e.net.dialLog()); n != dials {
		t.Fatalf("%d guest dials while the agent was down", n-dials)
	}
	e.guest.mode.Store(healthPingOK)
	changed := e.wait(t, healthDegraded, "network_unreachable")
	if changed.SinceUnixMs != agentDown.SinceUnixMs || changed.CheckedAtUnixMs <= agentDown.CheckedAtUnixMs {
		t.Fatalf("after the reason changed: %v, want since %d and a newer check", changed, agentDown.SinceUnixMs)
	}

	e.dial.mode.Store(healthDialOK)
	e.wait(t, healthOK, "")

	// One log line per change of state, none for the change of reason, and
	// nothing from the probes themselves.
	lines := e.log.transitions()
	wantLines := []string{
		`from=UNKNOWN to=OK reason=""`,
		`from=OK to=DEGRADED reason=network_unreachable`,
		`from=DEGRADED to=OK reason=""`,
		`from=OK to=DEGRADED reason=guest_agent_unreachable`,
		`from=DEGRADED to=OK reason=""`,
	}
	if len(lines) != len(wantLines) {
		t.Fatalf("transition logs:\n%s\nwant %d", strings.Join(lines, "\n"), len(wantLines))
	}
	for i, line := range lines {
		if !strings.Contains(line, "level=INFO") || !strings.Contains(line, "sandbox="+e.id+" "+wantLines[i]) {
			t.Errorf("transition log %d = %s, want INFO with %s", i, line, wantLines[i])
		}
		if strings.Contains(line, "health-test-marker") || strings.Contains(line, "47123") {
			t.Errorf("transition log carries probe data: %s", line)
		}
	}
}

// TestHealthProberFailures covers each way a probe step can fail, including
// the ones only its time bound ends.
func TestHealthProberFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		ping, dial int32
		reason     string
	}{
		{"ping error", healthPingFail, healthDialOK, "guest_agent_unreachable"},
		{"ping hangs", healthPingHang, healthDialOK, "guest_agent_unreachable"},
		{"connect refused", healthPingOK, healthDialRefuse, "network_unreachable"},
		{"connect hangs", healthPingOK, healthDialHang, "network_unreachable"},
		{"no answer", healthPingOK, healthDialSilent, "network_unreachable"},
		{"closed without answer", healthPingOK, healthDialClose, "network_unreachable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newHealthEnv(t, true)
			e.h.mg.healthTimeout = 200 * time.Millisecond
			e.create()
			e.wait(t, healthOK, "")
			e.dial.mode.Store(tc.dial)
			e.guest.mode.Store(tc.ping)
			e.wait(t, healthDegraded, tc.reason)
			e.guest.mode.Store(healthPingOK)
			e.dial.mode.Store(healthDialOK)
			e.wait(t, healthOK, "")
		})
	}
}

// TestHealthProberNoPort: a guest without a health listener is probed over
// vsock only.
func TestHealthProberNoPort(t *testing.T) {
	t.Parallel()
	e := newHealthEnv(t, true)
	e.guest.port.Store(0)
	e.dial.mode.Store(healthDialRefuse)
	e.create()
	first := e.wait(t, healthOK, "")
	deadline := time.Now().Add(10 * time.Second)
	for e.health(t).GetCheckedAtUnixMs() == first.CheckedAtUnixMs {
		if time.Now().After(deadline) {
			t.Fatal("no second probe")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if h := e.health(t); h.GetState() != healthOK {
		t.Fatalf("health = %v, want OK", h)
	}
	if log := e.net.dialLog(); len(log) != 0 {
		t.Fatalf("guest dials %v with health_port 0, want none", log)
	}
}

// TestHealthProberUserMode: without a VM network the node pings only, even
// when the guest names a health port.
func TestHealthProberUserMode(t *testing.T) {
	t.Parallel()
	e := newHealthEnv(t, false)
	e.create()
	info, err := e.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || !info.GetHealth() {
		t.Fatalf("Info.health = %v, %v; want true", info.GetHealth(), err)
	}
	e.wait(t, healthOK, "")
	e.guest.mode.Store(healthPingFail)
	e.wait(t, healthDegraded, "guest_agent_unreachable")
	e.guest.mode.Store(healthPingOK)
	e.wait(t, healthOK, "")
}

// TestHealthUnknownBeforeFirstProbe: a READY VM whose first probe is still
// running reads UNKNOWN, and reading it does not wait for the probe.
func TestHealthUnknownBeforeFirstProbe(t *testing.T) {
	t.Parallel()
	e := newHealthEnv(t, false)
	e.h.mg.healthTimeout = time.Minute
	e.h.mg.beforeReady = func() { e.guest.mode.Store(healthPingHang) }
	e.create()
	h := e.health(t)
	if h == nil || h.State != healthUnknown || h.SinceUnixMs != 0 || h.CheckedAtUnixMs != 0 {
		t.Fatalf("health before the first probe = %v, want UNKNOWN with no times", h)
	}
}

// healthTestProbers counts the running prober goroutines of this process.
func healthTestProbers() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "(*Manager).probeHealth(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// healthTestWaitProbers waits for exactly want prober goroutines.
func healthTestWaitProbers(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := healthTestProbers()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d probeHealth goroutines, want %d", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestHealthStopAndStart: a stopped VM reads UNKNOWN everywhere and has no
// prober; starting it starts a new one. Not parallel: it counts the probers
// of the whole process.
func TestHealthStopAndStart(t *testing.T) {
	e := newHealthEnv(t, true)
	e.create()
	before := e.wait(t, healthOK, "")
	healthTestWaitProbers(t, 1)

	wantUnknown := func(from string, h *nodev1.Health) {
		t.Helper()
		if h == nil || h.State != healthUnknown || h.Reason != "" || h.SinceUnixMs != 0 || h.CheckedAtUnixMs != 0 {
			t.Fatalf("%s: health %v, want UNKNOWN with no times", from, h)
		}
	}
	stopped, err := e.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
	if err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	wantUnknown("StopVM", stopped.GetHealth())
	wantUnknown("GetVM", e.health(t))
	list, err := e.h.mg.ListVMs(t.Context(), &nodev1.ListVMsRequest{})
	if err != nil || len(list.GetVms()) != 1 {
		t.Fatalf("ListVMs = %v, %v; want one VM", list, err)
	}
	wantUnknown("ListVMs", list.Vms[0].GetHealth())
	healthTestWaitProbers(t, 0)

	if _, err := e.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: e.id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	after := e.wait(t, healthOK, "")
	if after.SinceUnixMs <= before.SinceUnixMs {
		t.Fatalf("OK since %d after the restart, want newer than %d", after.SinceUnixMs, before.SinceUnixMs)
	}
	healthTestWaitProbers(t, 1)

	if _, err := e.h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: e.id}); err != nil {
		t.Fatalf("DeleteVM: %v", err)
	}
	healthTestWaitProbers(t, 0)
}
