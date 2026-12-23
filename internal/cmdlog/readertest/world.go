// Package readertest is an in-memory stand-in for everything the output
// reader reads: the segment index of the database, the segment objects, and
// the journal of the node. It lets tests build the states a real collector
// produces, one stream at a time, and move journal bytes into the index while
// a reader is reading ([World.Move]).
//
// It is a test helper: it enforces the same contract as the real parts
// (contiguous segments from offset 0, a node that answers NOT_FOUND for what
// it released or never held) and nothing more.
package readertest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// InlineMax is the largest encoded segment [World] keeps inline; bigger ones
// become objects, as in production.
const InlineMax = 16 << 10

// Node says how the node side of a [World] answers.
type Node int

const (
	// NodeUp serves the journal.
	NodeUp Node = iota
	// NodeDown fails every call with UNAVAILABLE.
	NodeDown
	// NodeOld answers UNIMPLEMENTED (no command_output feature).
	NodeOld
	// NodeNone has no client at all (the node is not known).
	NodeNone
)

type jseg struct {
	from, to int64
	data     []byte // nil for a gap
}

type journal struct {
	segs       []jseg // contiguous from acked to end
	acked, end int64
	released   bool // the whole journal is gone (collected, discarded)
}

// World is one captured command of one sandbox.
type World struct {
	// Owner, Sandbox and Command identify the command.
	Owner   uuid.UUID
	Sandbox string
	Command string
	// NodeID is the node in the command's record; "" is a record without one.
	NodeID string
	// Objects holds the segment objects.
	Objects *memstore.Store

	mu       sync.Mutex
	idx      [2][]db.OutputSegment
	jr       [2]journal
	ended    bool
	complete bool
	captured bool
	totals   [2]int64 // for an uncaptured command
	node     Node
	nextKey  int

	segCalls, segRows, nodeReads int
	notFoundOnce                 int // node answers NOT_FOUND this many times first
	onNotFound                   func()
}

// NewWorld returns a running, captured command with no output.
func NewWorld(t testing.TB) *World {
	t.Helper()
	return &World{
		Owner:    uuid.New(),
		Sandbox:  "bx_world",
		Command:  "cmd_world",
		NodeID:   "node-world",
		Objects:  memstore.New(),
		captured: true,
	}
}

func si(s db.OutputStream) int { return int(s) - 1 }

func (w *World) stored(s db.OutputStream) int64 {
	if n := len(w.idx[si(s)]); n > 0 {
		return w.idx[si(s)][n-1].End
	}
	return 0
}

// SetNode sets how the node side answers.
func (w *World) SetNode(n Node) { w.mu.Lock(); w.node = n; w.mu.Unlock() }

// NodeNotFound makes the node answer NOT_FOUND to its next n reads.
func (w *World) NodeNotFound(n int) { w.mu.Lock(); w.notFoundOnce = n; w.mu.Unlock() }

// OnNodeNotFound sets a function that runs (without the world's lock) each time
// the node answers NOT_FOUND, before the answer is returned: a test moves the
// bytes into the index there, as the collector does in between.
func (w *World) OnNodeNotFound(f func()) { w.mu.Lock(); w.onNotFound = f; w.mu.Unlock() }

// Uncaptured turns the command into one the node never journaled, which wrote
// total bytes to each stream.
func (w *World) Uncaptured(stdout, stderr int64) {
	w.mu.Lock()
	w.captured, w.totals = false, [2]int64{stdout, stderr}
	w.mu.Unlock()
}

// Stats returns how many index queries and rows the store served and how many
// node reads were made.
func (w *World) Stats() (queries, rows, nodeReads int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.segCalls, w.segRows, w.nodeReads
}

// IndexData stores raw at the end of the index as one segment: inline when
// its encoding is small, else an object. It returns the segment.
func (w *World) IndexData(s db.OutputStream, raw []byte) db.OutputSegment {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.indexDataLocked(s, raw)
}

func (w *World) indexDataLocked(s db.OutputStream, raw []byte) db.OutputSegment {
	enc, err := outsegment.Encode(raw)
	if err != nil {
		panic(fmt.Sprintf("readertest: encode: %v", err)) // a test bug
	}
	start := w.stored(s)
	seg := db.OutputSegment{
		OwnerID: w.Owner, SandboxID: w.Sandbox, CommandID: w.Command, Stream: s,
		Start: start, End: start + int64(len(raw)), Kind: db.SegmentData,
		EncodedBytes: int64(len(enc)), CreatedAt: time.Now(),
	}
	if len(enc) <= InlineMax {
		seg.Inline = enc
	} else {
		w.nextKey++
		seg.ObjectKey = fmt.Sprintf("logs/%s/%s/%s/%d-%d", w.Owner, w.Sandbox, w.Command, s, w.nextKey)
		if err := w.Objects.PutIfAbsent(context.Background(), seg.ObjectKey, bytes.NewReader(enc), int64(len(enc))); err != nil {
			panic(fmt.Sprintf("readertest: put: %v", err))
		}
	}
	w.idx[si(s)] = append(w.idx[si(s)], seg)
	return seg
}

// IndexGap stores a gap of n bytes at the end of the index.
func (w *World) IndexGap(s db.OutputStream, n int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.indexGapLocked(s, n)
}

func (w *World) indexGapLocked(s db.OutputStream, n int64) {
	start := w.stored(s)
	w.idx[si(s)] = append(w.idx[si(s)], db.OutputSegment{
		OwnerID: w.Owner, SandboxID: w.Sandbox, CommandID: w.Command, Stream: s,
		Start: start, End: start + n, Kind: db.SegmentGap, GapReason: db.GapBudget, CreatedAt: time.Now(),
	})
}

// Segments returns a copy of the index of a stream.
func (w *World) Segments(s db.OutputStream) []db.OutputSegment {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]db.OutputSegment(nil), w.idx[si(s)]...)
}

// JournalData appends raw to the node's journal of a stream. The journal
// begins where the index ends, so add it after the index.
func (w *World) JournalData(s db.OutputStream, raw []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	j := &w.jr[si(s)]
	if j.end == 0 && len(j.segs) == 0 {
		j.acked, j.end = w.stored(s), w.stored(s)
	}
	j.segs = append(j.segs, jseg{from: j.end, to: j.end + int64(len(raw)), data: append([]byte(nil), raw...)})
	j.end += int64(len(raw))
}

// JournalGap appends a gap of n bytes to the node's journal.
func (w *World) JournalGap(s db.OutputStream, n int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	j := &w.jr[si(s)]
	if j.end == 0 && len(j.segs) == 0 {
		j.acked, j.end = w.stored(s), w.stored(s)
	}
	j.segs = append(j.segs, jseg{from: j.end, to: j.end + n})
	j.end += n
}

// End marks the command as ended (its output stays readable).
func (w *World) End() { w.mu.Lock(); w.ended = true; w.mu.Unlock() }

// Move moves up to max bytes of the front of the journal of a stream into the
// index, as the collector does: a segment is stored, then the node releases
// the bytes. It reports whether anything moved.
func (w *World) Move(s db.OutputStream, max int) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	j := &w.jr[si(s)]
	if len(j.segs) == 0 {
		return false
	}
	seg := &j.segs[0]
	if seg.data == nil {
		w.indexGapLocked(s, seg.to-seg.from)
		j.acked = seg.to
		j.segs = j.segs[1:]
		return true
	}
	n := min(len(seg.data), max)
	w.indexDataLocked(s, seg.data[:n])
	seg.data = seg.data[n:]
	seg.from += int64(n)
	j.acked = seg.from
	if seg.from == seg.to {
		j.segs = j.segs[1:]
	}
	return true
}

// MoveAll moves every journal byte of both streams in pieces of at most max.
func (w *World) MoveAll(max int) {
	for _, s := range []db.OutputStream{db.StreamStdout, db.StreamStderr} {
		for w.Move(s, max) {
		}
	}
}

// Complete finishes the command like FinishOutput: it needs the command ended
// and the journals moved; the node then forgets the journal.
func (w *World) Complete() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range w.jr {
		if len(w.jr[i].segs) != 0 {
			return errors.New("readertest: the journal is not empty")
		}
	}
	if !w.ended {
		return errors.New("readertest: the command has not ended")
	}
	w.complete = true
	for i := range w.jr {
		w.jr[i].released = true
	}
	return nil
}

// --- reader.Store -----------------------------------------------------------------------

// CommandByID implements [reader.Store].
func (w *World) CommandByID(_ context.Context, owner uuid.UUID, sandboxID, commandID string) (db.CommandRecord, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if owner != w.Owner || sandboxID != w.Sandbox || commandID != w.Command {
		return db.CommandRecord{}, db.ErrNotFound
	}
	rec := db.CommandRecord{
		CommandID: w.Command, OwnerID: w.Owner, SandboxID: w.Sandbox,
		Mode: db.CommandModeSync, Command: "world", Status: db.CommandRunning,
		Captured: w.captured, StartedAt: time.Now(), NodeID: w.NodeID,
		StoredStdout: w.stored(db.StreamStdout), StoredStderr: w.stored(db.StreamStderr),
	}
	rec.StdoutBytes = max(rec.StoredStdout, w.jr[0].end, w.totals[0])
	rec.StderrBytes = max(rec.StoredStderr, w.jr[1].end, w.totals[1])
	if w.ended {
		rec.Status = db.CommandExited
		rec.NodeStatus = "exited"
	}
	if w.complete {
		at := time.Now()
		rec.OutputCompleteAt = &at
	}
	return rec, nil
}

// SegmentsFrom implements [reader.Store] with the contract of the database
// method.
func (w *World) SegmentsFrom(_ context.Context, owner uuid.UUID, sandboxID, commandID string, s db.OutputStream, offset, before int64, limit int) ([]db.OutputSegment, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if owner != w.Owner || sandboxID != w.Sandbox || commandID != w.Command {
		return nil, db.ErrNotFound
	}
	if before <= offset {
		before = 1<<63 - 1
	}
	limit = min(max(limit, 1), 1000)
	w.segCalls++
	var out []db.OutputSegment
	for _, seg := range w.idx[si(s)] {
		if seg.End > offset && seg.Start < before && len(out) < limit {
			out = append(out, seg)
		}
	}
	w.segRows += len(out)
	return out, nil
}

// --- reader.Nodes ---------------------------------------------------------------------

// Client implements [reader.Nodes]. Only the node of the command's record is
// known.
func (w *World) Client(_ context.Context, nodeID string) (nodev1.NodeClient, func(), error) {
	w.mu.Lock()
	n := w.node
	w.mu.Unlock()
	if n == NodeNone || nodeID != w.NodeID {
		return nil, nil, reader.ErrNoNode
	}
	return nodeClient{w: w}, func() {}, nil
}

type nodeClient struct {
	nodev1.NodeClient
	w *World
}

// ReadCommandOutput mirrors the node contract (and nodefake): it never waits,
// answers NOT_FOUND for a released journal or bytes below what was acked, and
// an offset past the end returns no data at the end.
func (c nodeClient) ReadCommandOutput(_ context.Context, req *nodev1.ReadCommandOutputRequest, _ ...grpc.CallOption) (*nodev1.ReadCommandOutputResponse, error) {
	w := c.w
	w.mu.Lock()
	defer w.mu.Unlock()
	w.nodeReads++
	switch w.node {
	case NodeDown:
		return nil, status.Error(codes.Unavailable, "node is gone")
	case NodeOld:
		return nil, status.Error(codes.Unimplemented, "no command_output")
	}
	if req.GetSandboxId() != w.Sandbox || req.GetCommandId() != w.Command {
		return nil, status.Error(codes.NotFound, "no such journal")
	}
	if w.notFoundOnce > 0 {
		w.notFoundOnce--
		if f := w.onNotFound; f != nil {
			w.mu.Unlock()
			f()
			w.mu.Lock()
		}
		return nil, status.Error(codes.NotFound, "released")
	}
	s := db.StreamStdout
	if req.GetStream() == nodev1.OutputStream_OUTPUT_STREAM_STDERR {
		s = db.StreamStderr
	}
	j := &w.jr[si(s)]
	if j.released || !w.captured {
		return nil, status.Error(codes.NotFound, "no journal")
	}
	// A journal that holds nothing yet begins at the end of the index.
	acked, end := j.acked, j.end
	if len(j.segs) == 0 && end == 0 {
		acked, end = w.stored(s), w.stored(s)
	}
	if req.GetOffset() < acked {
		return nil, status.Error(codes.NotFound, "released")
	}
	limit := int64(req.GetLimit())
	if limit == 0 || limit > 1<<20 {
		limit = 1 << 20
	}
	pos := min(req.GetOffset(), end)
	out := &nodev1.ReadCommandOutputResponse{Offset: pos, Size: end}
	for _, seg := range j.segs {
		if seg.to <= pos {
			continue
		}
		if seg.data == nil {
			if len(out.Data) > 0 {
				break
			}
			pos = seg.to
			out.Offset = pos
			continue
		}
		k := min(limit-int64(len(out.Data)), seg.to-pos)
		out.Data = append(out.Data, seg.data[pos-seg.from:pos-seg.from+k]...)
		pos += k
		if int64(len(out.Data)) == limit {
			break
		}
	}
	out.Done = w.ended && pos == end
	return out, nil
}

// NodeClient returns the node side as a client, for code that opens clients
// through an api.NodeClientFactory.
func (w *World) NodeClient() nodev1.NodeClient { return nodeClient{w: w} }
