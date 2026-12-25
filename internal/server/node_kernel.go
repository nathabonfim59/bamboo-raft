package server

// What the server logs of a node's host kernel and its vsock ring fills, from
// the Info the inventory poller already reads (adapters.go, WriteNode). The
// node reports the host kernel and whether its vhost_vsock has Linux commit
// bb52825eddec (first in Linux 7.4); without it a guest can fall silent after
// a pause and the node fills its vsock ring to wake it (docs/node.md, "A guest
// that falls silent after a pause"). Nothing is gated on it: this only tells
// the operator which hosts still need the lasting fix, and how often a node
// had to fill.

import (
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// The log messages of nodeKernelLog. Operators search for them.
const nodeKernelMsg = "node: host kernel"

const nodeKernelWarnMsg = "node: host kernel may lack the vsock kick fix; the ring fill covers it; the lasting fix is a host kernel with bb52825eddec"

const nodeRingGrewMsg = "node: vsock ring fills grew"

const nodeRingDroppedMsg = "node: vsock ring fill counters went down within one connection; counting again from here"

// nodeKernelMaxLength is how many bytes of a node-supplied host_kernel a log
// line keeps.
const nodeKernelMaxLength = 80

// nodeKernelLog reports each node's host kernel once per connection and the
// growth of its ring fill counters. Its state is one small entry per node id:
// a new connection epoch replaces the entry, and a disconnect of the epoch it
// holds deletes it, so it never holds more than the nodes now connected. The
// zero value is not usable; a nil *nodeKernelLog logs nothing.
type nodeKernelLog struct {
	log *slog.Logger

	mu    sync.Mutex
	nodes map[string]nodeFills
}

// nodeFills is what was last seen of one node in one connection epoch.
type nodeFills struct {
	connectedAt   time.Time
	fills, capped uint64
}

// newNodeKernelLog returns a nodeKernelLog writing to log.
func newNodeKernelLog(log *slog.Logger) *nodeKernelLog {
	return &nodeKernelLog{log: log, nodes: map[string]nodeFills{}}
}

// kickFixName is the word the logs use for a vsock_kick_fix value. A node
// that predates the field reports UNSPECIFIED, which reads as unknown.
func kickFixName(v nodev1.VsockKickFix) string {
	switch v {
	case nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT:
		return "present"
	case nodev1.VsockKickFix_VSOCK_KICK_FIX_ABSENT:
		return "absent"
	}
	return "unknown"
}

// kernelForLog is a node-supplied host_kernel as a log value: "unknown" when
// empty, valid UTF-8 (a bad byte becomes U+FFFD), and cut to at most
// nodeKernelMaxLength bytes at a rune boundary, never inside a rune.
func kernelForLog(kernel string) string {
	if kernel == "" {
		return "unknown"
	}
	kernel = strings.ToValidUTF8(kernel, "\uFFFD")
	if len(kernel) <= nodeKernelMaxLength {
		return kernel
	}
	cut := nodeKernelMaxLength
	for cut > 0 && !utf8.RuneStart(kernel[cut]) {
		cut--
	}
	return kernel[:cut]
}

// observe reports one successful Info of a connected node: its host kernel at
// the first one of a connection epoch, and later any growth of the counters.
func (k *nodeKernelLog) observe(st nodegateway.NodeState) {
	if k == nil || st.Info == nil {
		return
	}
	info := st.Info
	now := nodeFills{connectedAt: st.ConnectedAt, fills: info.GetRingFills(), capped: info.GetRingFillsCapped()}
	k.mu.Lock()
	prev, seen := k.nodes[st.NodeID]
	k.nodes[st.NodeID] = now
	k.mu.Unlock()

	switch {
	case !seen || !prev.connectedAt.Equal(st.ConnectedAt):
		kernel := kernelForLog(info.GetHostKernel())
		fix := kickFixName(info.GetVsockKickFix())
		k.log.Info(nodeKernelMsg, "node", st.NodeID, "host_kernel", kernel, "vsock_kick_fix", fix,
			"ring_fills", now.fills, "ring_fills_capped", now.capped)
		if fix != "present" {
			k.log.Warn(nodeKernelWarnMsg, "node", st.NodeID, "host_kernel", kernel, "vsock_kick_fix", fix)
		}
	case now.fills < prev.fills || now.capped < prev.capped:
		// The counters only grow while the node process runs, and a restart
		// reconnects. This should not happen; the entry already holds the new
		// baseline.
		k.log.Warn(nodeRingDroppedMsg, "node", st.NodeID,
			"ring_fills", now.fills, "ring_fills_capped", now.capped,
			"was_ring_fills", prev.fills, "was_ring_fills_capped", prev.capped)
	case now.fills > prev.fills || now.capped > prev.capped:
		k.log.Info(nodeRingGrewMsg, "node", st.NodeID,
			"ring_fills", now.fills, "ring_fills_capped", now.capped,
			"ring_fills_delta", now.fills-prev.fills, "ring_fills_capped_delta", now.capped-prev.capped)
	}
}

// forget drops what is held of a node's connection epoch when it ends. An
// entry of a newer epoch stays.
func (k *nodeKernelLog) forget(nodeID string, connectedAt time.Time) {
	if k == nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if cur, ok := k.nodes[nodeID]; ok && cur.connectedAt.Equal(connectedAt) {
		delete(k.nodes, nodeID)
	}
}
