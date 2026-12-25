package server

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// m4bRecord is one captured log line.
type m4bRecord struct {
	level slog.Level
	msg   string
	attrs map[string]slog.Value
}

// m4bHandler captures what a logger writes.
type m4bHandler struct {
	mu   sync.Mutex
	recs []m4bRecord
}

func (h *m4bHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *m4bHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *m4bHandler) WithGroup(string) slog.Handler            { return h }

func (h *m4bHandler) Handle(_ context.Context, r slog.Record) error {
	rec := m4bRecord{level: r.Level, msg: r.Message, attrs: map[string]slog.Value{}}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value
		return true
	})
	h.mu.Lock()
	h.recs = append(h.recs, rec)
	h.mu.Unlock()
	return nil
}

// take returns the lines captured since the last take.
func (h *m4bHandler) take() []m4bRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.recs
	h.recs = nil
	return out
}

// m4bWriter is an inventoryWriter with a capturing logger.
func m4bWriter() (inventoryWriter, *m4bHandler, *fakeInventoryStore) {
	h := &m4bHandler{}
	store := &fakeInventoryStore{}
	return inventoryWriter{store: store, now: time.Now, kernel: newNodeKernelLog(slog.New(h))}, h, store
}

// m4bState is one observation of a connected node in the epoch at.
func m4bState(info *nodev1.InfoResponse, at time.Time) nodegateway.NodeState {
	info.NodeId = "node-a"
	return nodegateway.NodeState{NodeID: "node-a", Connected: true, ConnectedAt: at, Info: info}
}

var m4bEpoch = time.Unix(1_800_000_000, 0)

// TestM4bConnectLines: the first Info of a connection logs one INFO line with
// the host kernel, the fix as present, absent or unknown, and the counters;
// anything but present adds the WARN. An old node reads as unknown.
func TestM4bConnectLines(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		info   *nodev1.InfoResponse
		kernel string
		fix    string
		warn   bool
	}{
		{"present", &nodev1.InfoResponse{HostKernel: "7.4.1", VsockKickFix: nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT, RingFills: 3, RingFillsCapped: 1}, "7.4.1", "present", false},
		{"absent", &nodev1.InfoResponse{HostKernel: "6.12.8", VsockKickFix: nodev1.VsockKickFix_VSOCK_KICK_FIX_ABSENT}, "6.12.8", "absent", true},
		{"unknown", &nodev1.InfoResponse{HostKernel: "7.0.0-1021-aws"}, "7.0.0-1021-aws", "unknown", true},
		{"old node", &nodev1.InfoResponse{}, "unknown", "unknown", true},
		// Longer than 80 bytes with multi-byte runes: the cut backs off to a rune
		// start. 50 two-byte runes cut at 80 keep 40; a 1-byte prefix and 30
		// four-byte runes put byte 80 inside a rune, so 19 of them are kept.
		{"long multi-byte", &nodev1.InfoResponse{HostKernel: strings.Repeat("é", 50)}, strings.Repeat("é", 40), "unknown", true},
		{"cut inside a rune", &nodev1.InfoResponse{HostKernel: "7" + strings.Repeat("😀", 30)}, "7" + strings.Repeat("😀", 19), "unknown", true},
		{"invalid bytes", &nodev1.InfoResponse{HostKernel: "7.0\xff-x"}, "7.0\uFFFD-x", "unknown", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, h, store := m4bWriter()
			if err := w.WriteNode(t.Context(), m4bState(tc.info, m4bEpoch)); err != nil {
				t.Fatalf("WriteNode: %v", err)
			}
			if len(store.upserts) != 1 {
				t.Errorf("%d inventory upserts, want 1: an old node still works", len(store.upserts))
			}
			recs := h.take()
			var infos, warns []m4bRecord
			for _, r := range recs {
				switch r.level {
				case slog.LevelInfo:
					infos = append(infos, r)
				case slog.LevelWarn:
					warns = append(warns, r)
				}
			}
			if len(infos) != 1 || infos[0].msg != nodeKernelMsg {
				t.Fatalf("INFO lines %v, want one %q", infos, nodeKernelMsg)
			}
			a := infos[0].attrs
			if a["node"].String() != "node-a" || a["host_kernel"].String() != tc.kernel || a["vsock_kick_fix"].String() != tc.fix ||
				a["ring_fills"].Uint64() != tc.info.GetRingFills() || a["ring_fills_capped"].Uint64() != tc.info.GetRingFillsCapped() {
				t.Errorf("INFO attributes %v, want node-a, kernel %q, fix %s, fills %d, capped %d", a, tc.kernel, tc.fix, tc.info.GetRingFills(), tc.info.GetRingFillsCapped())
			}
			if tc.warn {
				if len(warns) != 1 || warns[0].msg != nodeKernelWarnMsg || warns[0].attrs["vsock_kick_fix"].String() != tc.fix {
					t.Errorf("WARN lines %v, want one %q for fix %s", warns, nodeKernelWarnMsg, tc.fix)
				}
				if !strings.Contains(nodeKernelWarnMsg, "the ring fill covers it; the lasting fix is a host kernel with bb52825eddec") {
					t.Errorf("the WARN %q does not say what the operator should do", nodeKernelWarnMsg)
				}
			} else if len(warns) != 0 {
				t.Errorf("WARN lines %v for a host with the fix", warns)
			}
		})
	}
}

// TestM4bConnectLineOncePerEpoch: later Infos of the same connection log no
// connect line; a new connection logs one again.
func TestM4bConnectLineOncePerEpoch(t *testing.T) {
	t.Parallel()
	w, h, _ := m4bWriter()
	info := func() *nodev1.InfoResponse {
		return &nodev1.InfoResponse{HostKernel: "7.4", VsockKickFix: nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT}
	}
	for i, tc := range []struct {
		at    time.Time
		lines int
	}{{m4bEpoch, 1}, {m4bEpoch, 0}, {m4bEpoch, 0}, {m4bEpoch.Add(time.Minute), 1}, {m4bEpoch.Add(time.Minute), 0}} {
		if err := w.WriteNode(t.Context(), m4bState(info(), tc.at)); err != nil {
			t.Fatalf("WriteNode: %v", err)
		}
		if got := h.take(); len(got) != tc.lines {
			t.Errorf("observation %d: %d lines %v, want %d", i, len(got), got, tc.lines)
		}
	}
}

// TestM4bRingFillsGrew: a counter above the previous observation of the same
// connection logs one INFO line with both deltas; nothing when neither moved;
// a counter that went down is a WARN and the baseline restarts there.
func TestM4bRingFillsGrew(t *testing.T) {
	t.Parallel()
	w, h, _ := m4bWriter()
	steps := []struct {
		fills, capped uint64
		level         slog.Level
		msg           string // "" for no line
		dFills        uint64
		dCapped       uint64
	}{
		{0, 0, slog.LevelInfo, nodeKernelMsg, 0, 0},
		{0, 0, 0, "", 0, 0},
		{2, 0, slog.LevelInfo, nodeRingGrewMsg, 2, 0},
		{2, 0, 0, "", 0, 0},
		{2, 1, slog.LevelInfo, nodeRingGrewMsg, 0, 1},
		{5, 4, slog.LevelInfo, nodeRingGrewMsg, 3, 3},
		{1, 4, slog.LevelWarn, nodeRingDroppedMsg, 0, 0},
		{1, 4, 0, "", 0, 0},
		{2, 4, slog.LevelInfo, nodeRingGrewMsg, 1, 0}, // from the baseline of the WARN, not of before it
	}
	for i, st := range steps {
		info := &nodev1.InfoResponse{HostKernel: "7.4", VsockKickFix: nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT, RingFills: st.fills, RingFillsCapped: st.capped}
		if err := w.WriteNode(t.Context(), m4bState(info, m4bEpoch)); err != nil {
			t.Fatalf("WriteNode: %v", err)
		}
		recs := h.take()
		if st.msg == "" {
			if len(recs) != 0 {
				t.Errorf("step %d (%d fills, %d capped): lines %v, want none", i, st.fills, st.capped, recs)
			}
			continue
		}
		if len(recs) != 1 || recs[0].msg != st.msg || recs[0].level != st.level {
			t.Errorf("step %d (%d fills, %d capped): lines %v, want one %v %q", i, st.fills, st.capped, recs, st.level, st.msg)
			continue
		}
		a := recs[0].attrs
		if st.msg == nodeRingGrewMsg {
			if a["node"].String() != "node-a" || a["ring_fills"].Uint64() != st.fills || a["ring_fills_capped"].Uint64() != st.capped ||
				a["ring_fills_delta"].Uint64() != st.dFills || a["ring_fills_capped_delta"].Uint64() != st.dCapped {
				t.Errorf("step %d: attributes %v, want %d/%d with deltas %d/%d", i, a, st.fills, st.capped, st.dFills, st.dCapped)
			}
		}
	}
}

// TestM4bKernelStateBounded: the state is one entry per node id. A new
// connection replaces its entry; the disconnect of the connection it holds
// deletes it; the disconnect of an older one leaves a newer entry alone.
func TestM4bKernelStateBounded(t *testing.T) {
	t.Parallel()
	w, _, _ := m4bWriter()
	size := func() int {
		w.kernel.mu.Lock()
		defer w.kernel.mu.Unlock()
		return len(w.kernel.nodes)
	}
	observe := func(at time.Time) {
		t.Helper()
		if err := w.WriteNode(t.Context(), m4bState(&nodev1.InfoResponse{HostKernel: "7.4"}, at)); err != nil {
			t.Fatalf("WriteNode: %v", err)
		}
	}
	disconnect := func(at time.Time) {
		t.Helper()
		if err := w.WriteNode(t.Context(), nodegateway.NodeState{NodeID: "node-a", ConnectedAt: at}); err != nil {
			t.Fatalf("WriteNode disconnect: %v", err)
		}
	}
	later := m4bEpoch.Add(time.Hour)
	observe(m4bEpoch)
	observe(later)
	if got := size(); got != 1 {
		t.Fatalf("%d entries after two connections of one node, want 1", got)
	}
	disconnect(m4bEpoch) // the older connection ending
	if got := size(); got != 1 {
		t.Errorf("%d entries after the older connection's disconnect, want the newer one kept", got)
	}
	disconnect(later)
	if got := size(); got != 0 {
		t.Errorf("%d entries after the disconnect, want 0", got)
	}
}

// TestM4bNilKernelLog: an inventoryWriter without a logger writes as before.
func TestM4bNilKernelLog(t *testing.T) {
	t.Parallel()
	store := &fakeInventoryStore{}
	w := inventoryWriter{store: store, now: time.Now}
	if err := w.WriteNode(t.Context(), m4bState(&nodev1.InfoResponse{}, m4bEpoch)); err != nil {
		t.Fatalf("WriteNode: %v", err)
	}
	if err := w.WriteNode(t.Context(), nodegateway.NodeState{NodeID: "node-a", ConnectedAt: m4bEpoch}); err != nil {
		t.Fatalf("WriteNode disconnect: %v", err)
	}
	if len(store.upserts) != 1 || len(store.touches) != 1 {
		t.Errorf("%d upserts and %d touches, want 1 and 1", len(store.upserts), len(store.touches))
	}
}
