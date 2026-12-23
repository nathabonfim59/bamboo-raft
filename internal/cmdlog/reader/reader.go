// Package reader reads the output of a captured command: the stored segments
// first (inline in Postgres or objects in the object store), then the node's
// journal for what the collector has not stored yet. It never asks the guest.
//
// One read returns bytes of one stream from an offset, at most limit of them.
// The bytes are contiguous: a read never spans a gap, and a read that starts in
// a gap continues at the gap's end, so the returned offset can be larger than
// the requested one. A reader that follows offset + len(data) therefore sees
// every byte that was kept exactly once, whichever side (index or journal)
// served each page, also while the collector moves bytes from the journal into
// the index.
//
// Failures are never turned into empty data. A stored segment that is missing,
// does not decode or does not fit its place in the index is [ErrUnreadable]. A
// node that cannot be asked (unreachable, without the feature, no longer
// holding the journal) only means "nothing newer than the index": the result
// then ends where the index ends and Done is false unless the index is
// complete.
package reader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// MaxRead is the most bytes one Read returns, as the node contract.
	MaxRead = 1 << 20

	// maxRounds is how often a read looks at the index again after the node
	// said NOT_FOUND (the bytes were stored in between).
	maxRounds = 3

	// segmentBatch is how many index rows one query fetches.
	segmentBatch = 32

	// defaultNodeTimeout bounds one ReadCommandOutput call.
	defaultNodeTimeout = 10 * time.Second
)

var (
	// ErrNotFound means the owner has no such command or sandbox (also
	// deleted ones).
	ErrNotFound = errors.New("reader: command not found")

	// ErrInvalid means the arguments are out of range: the caller validates
	// before it reads.
	ErrInvalid = errors.New("reader: invalid read")

	// ErrUnreadable means stored output cannot be read: an object is missing,
	// too large or does not decode, or the index does not fit together. The
	// caller answers an internal fault; nothing is guessed.
	ErrUnreadable = errors.New("reader: stored output is unreadable")

	// ErrNoNode is returned by [Nodes.Client] when it knows no such node.
	ErrNoNode = errors.New("reader: no node to ask")
)

// Store is the part of the database the reader needs.
type Store interface {
	// CommandByID returns db.ErrNotFound for an unknown or foreign command or
	// sandbox.
	CommandByID(ctx context.Context, owner uuid.UUID, sandboxID, commandID string) (db.CommandRecord, error)
	// SegmentsFrom lists segments whose end is past offset and that start
	// before the bound (none when before <= offset), in offset order.
	SegmentsFrom(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, offset, before int64, limit int) ([]db.OutputSegment, error)
}

// Objects reads segment objects. It is the read half of objstore.Store; nil
// means the install has no object store.
type Objects interface {
	Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
}

// Nodes opens a client for the node that a command's record names: its journal
// is there, wherever the sandbox is now. The release function must be called
// when the client is no longer needed. Any error (also [ErrNoNode]) makes the
// read fall back to what is stored.
type Nodes interface {
	Client(ctx context.Context, nodeID string) (nodev1.NodeClient, func(), error)
}

// Config configures a [Reader].
type Config struct {
	// Store is required.
	Store Store
	// Objects reads segment objects; nil when the install has none.
	Objects Objects
	// Nodes is optional; without it only stored output is read.
	Nodes Nodes
	// Logger receives operational notes (never output bytes). Nil discards.
	Logger *slog.Logger
	// NodeTimeout bounds one call to a node. Zero uses 10 s.
	NodeTimeout time.Duration
}

// Reader reads command output. It is safe for concurrent use.
type Reader struct {
	store       Store
	objects     Objects
	nodes       Nodes
	logger      *slog.Logger
	nodeTimeout time.Duration
}

// New returns a Reader.
func New(cfg Config) (*Reader, error) {
	if cfg.Store == nil {
		return nil, errors.New("reader: a store is required")
	}
	r := &Reader{
		store:       cfg.Store,
		objects:     cfg.Objects,
		nodes:       cfg.Nodes,
		logger:      cfg.Logger,
		nodeTimeout: cfg.NodeTimeout,
	}
	if r.logger == nil {
		r.logger = slog.New(slog.DiscardHandler)
	}
	if r.nodeTimeout <= 0 {
		r.nodeTimeout = defaultNodeTimeout
	}
	return r, nil
}

// Result is one read.
type Result struct {
	// Data is up to limit bytes; empty when nothing is available at Offset.
	Data []byte
	// Offset is the position of Data[0]. It is above the requested offset
	// only when the bytes in between were not kept, and never below it.
	Offset int64
	// Size is the stream's length as far as it is known: the end of the
	// index or of the journal, gaps included. It is exact when Done.
	Size int64
	// Done: the command ended and Offset+len(Data) is the end of the stream.
	Done bool
}

// Next is the offset to read from next.
func (r Result) Next() int64 { return r.Offset + int64(len(r.Data)) }

// Read returns up to limit bytes of stream, starting at offset or, when the
// bytes there were not kept, at the next kept byte. An offset past the end of
// a finished stream returns no data at the end. See the package comment.
func (r *Reader) Read(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, offset int64, limit int) (Result, error) {
	if owner == uuid.Nil() || sandboxID == "" || commandID == "" ||
		(stream != db.StreamStdout && stream != db.StreamStderr) ||
		offset < 0 || limit < 1 || limit > MaxRead {
		return Result{}, ErrInvalid
	}
	q := query{owner: owner, sandbox: sandboxID, command: commandID, stream: stream, offset: offset, limit: limit}
	var res Result
	for round := 1; ; round++ {
		rec, err := r.store.CommandByID(ctx, owner, sandboxID, commandID)
		if errors.Is(err, db.ErrNotFound) {
			return Result{}, ErrNotFound
		}
		if err != nil {
			return Result{}, fmt.Errorf("reader: read command: %w", err)
		}
		var again bool
		res, again, err = r.once(ctx, q, rec)
		if err != nil {
			return Result{}, err
		}
		if !again {
			return res, nil
		}
		if round == maxRounds {
			// The bytes keep moving into the index between our two looks.
			// What we have is what is stored; the caller reads again.
			r.logger.WarnContext(ctx, "reader: journal and index disagree",
				"sandbox_id", sandboxID, "command_id", commandID)
			return res, nil
		}
	}
}

type query struct {
	owner            uuid.UUID
	sandbox, command string
	stream           db.OutputStream
	offset           int64
	limit            int
}

// once reads against one view of the index. again asks for another round.
func (r *Reader) once(ctx context.Context, q query, rec db.CommandRecord) (res Result, again bool, err error) {
	stored, total := rec.StoredStdout, rec.StdoutBytes
	if q.stream == db.StreamStderr {
		stored, total = rec.StoredStderr, rec.StderrBytes
	}
	ended := rec.Status != db.CommandStarting && rec.Status != db.CommandRunning
	if !rec.Captured {
		// Nothing was kept for this command: the bytes it is known to have
		// written are one gap.
		// The answer is at the known total whatever offset was asked: the
		// size is never invented from the offset.
		return Result{Offset: total, Size: total, Done: ended}, false, nil
	}
	complete := rec.OutputCompleteAt != nil

	var (
		out     []byte
		first   = q.offset
		pos     = q.offset
		skipped int64 // the end of the last gap this read skipped
	)
fill:
	for len(out) < q.limit {
		// Only segments that start before the bytes still needed: a 1-byte
		// read must not load a batch of 4 MiB segments. After a gap the bound
		// moves with pos and the next round asks again.
		before := pos + int64(q.limit-len(out))
		segs, err := r.store.SegmentsFrom(ctx, q.owner, q.sandbox, q.command, q.stream, pos, before, segmentBatch)
		if errors.Is(err, db.ErrNotFound) {
			return Result{}, false, ErrNotFound
		}
		if err != nil {
			return Result{}, false, fmt.Errorf("reader: read index: %w", err)
		}
		if len(segs) == 0 {
			break
		}
		for _, seg := range segs {
			if seg.Start > pos || seg.End <= pos || seg.End <= seg.Start {
				return Result{}, false, fmt.Errorf("%w: segment [%d,%d) does not continue at %d", ErrUnreadable, seg.Start, seg.End, pos)
			}
			if seg.Kind == db.SegmentGap {
				if len(out) > 0 {
					break fill // data never spans a gap
				}
				pos, first, skipped = seg.End, seg.End, seg.End
				continue
			}
			raw, err := r.segmentBytes(ctx, seg)
			if err != nil {
				return Result{}, false, err
			}
			take := raw[pos-seg.Start:]
			take = take[:min(len(take), q.limit-len(out))]
			out = append(out, take...)
			pos += int64(len(take))
			if len(out) == q.limit {
				break fill
			}
		}
	}

	// The record was read before the segments, so the index may be ahead of
	// it: the size is never below what this read has seen.
	known := max(stored, total, skipped)
	if len(out) > 0 {
		known = max(known, pos)
		res = Result{Data: out, Offset: first, Size: known}
		if complete && pos == stored {
			res.Done = true
		}
		return res, false, nil
	}

	// Nothing stored at or after pos. Skipped gaps may have moved it.
	if complete {
		// The index is the whole output, so a position past it is the end.
		end := max(stored, skipped)
		return Result{Offset: min(pos, end), Size: end, Done: true}, false, nil
	}
	return r.fromNode(ctx, q, rec.NodeID, pos, known)
}

// fromNode asks the node's journal for bytes at pos, which the index does not
// hold. known is what the index proves about the stream's size. Any failure
// other than NOT_FOUND ends the result at pos.
func (r *Reader) fromNode(ctx context.Context, q query, nodeID string, pos, known int64) (Result, bool, error) {
	nothing := Result{Offset: pos, Size: max(known, pos)}
	if r.nodes == nil || nodeID == "" {
		return nothing, false, nil
	}
	client, release, err := r.nodes.Client(ctx, nodeID)
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, false, ctx.Err()
		}
		r.logger.DebugContext(ctx, "reader: no node to ask",
			"sandbox_id", q.sandbox, "command_id", q.command, "error", errorName(err))
		return nothing, false, nil
	}
	if release != nil {
		defer release()
	}
	nctx, cancel := context.WithTimeout(ctx, r.nodeTimeout)
	defer cancel()
	stream := nodev1.OutputStream_OUTPUT_STREAM_STDOUT
	if q.stream == db.StreamStderr {
		stream = nodev1.OutputStream_OUTPUT_STREAM_STDERR
	}
	resp, err := client.ReadCommandOutput(nctx, &nodev1.ReadCommandOutputRequest{
		SandboxId: q.sandbox,
		CommandId: q.command,
		Stream:    stream,
		Offset:    pos,
		Limit:     uint32(q.limit),
	})
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, false, ctx.Err()
		}
		if status.Code(err) == codes.NotFound {
			// Collected and released in between: the index has it now.
			return nothing, true, nil
		}
		r.logger.WarnContext(ctx, "reader: node read failed",
			"sandbox_id", q.sandbox, "command_id", q.command, "error", errorName(err))
		return nothing, false, nil
	}
	data := resp.GetData()
	off, size := resp.GetOffset(), resp.GetSize()
	switch {
	case off >= pos && len(data) <= q.limit && size >= off+int64(len(data)) &&
		(!resp.GetDone() || off+int64(len(data)) == size):
		end := max(size, known)
		return Result{Data: data, Offset: off, Size: end, Done: resp.GetDone() && off+int64(len(data)) == end}, false, nil
	case off < pos && len(data) == 0 && off == size:
		// An offset past the end: no data at the stream's end. Never answer
		// below what the index holds, nor above what was asked.
		end := max(size, known)
		at := min(pos, end)
		return Result{Offset: at, Size: end, Done: resp.GetDone() && at == end}, false, nil
	}
	r.logger.WarnContext(ctx, "reader: node answered out of contract",
		"sandbox_id", q.sandbox, "command_id", q.command)
	return nothing, false, nil
}

// segmentBytes returns the raw bytes of a data segment and checks them against
// the range the index gives it.
func (r *Reader) segmentBytes(ctx context.Context, seg db.OutputSegment) ([]byte, error) {
	var encoded []byte
	switch {
	case seg.ObjectKey != "":
		if r.objects == nil {
			return nil, fmt.Errorf("%w: segment [%d,%d) is an object and there is no object store", ErrUnreadable, seg.Start, seg.End)
		}
		body, err := r.objects.Get(ctx, seg.ObjectKey, 0, outsegment.MaxEncoded+1)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(err, objstore.ErrNotFound) {
				return nil, fmt.Errorf("%w: segment [%d,%d) object is missing", ErrUnreadable, seg.Start, seg.End)
			}
			return nil, fmt.Errorf("reader: open segment object: %w", err)
		}
		defer body.Close()
		encoded, err = io.ReadAll(io.LimitReader(body, outsegment.MaxEncoded+1))
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("reader: read segment object: %w", err)
		}
	case seg.Inline != nil:
		encoded = seg.Inline
	default:
		return nil, fmt.Errorf("%w: segment [%d,%d) has no data", ErrUnreadable, seg.Start, seg.End)
	}
	if len(encoded) > outsegment.MaxEncoded {
		return nil, fmt.Errorf("%w: segment [%d,%d) is larger than any segment", ErrUnreadable, seg.Start, seg.End)
	}
	raw, err := outsegment.Decode(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: segment [%d,%d): %w", ErrUnreadable, seg.Start, seg.End, err)
	}
	if int64(len(raw)) != seg.End-seg.Start {
		return nil, fmt.Errorf("%w: segment [%d,%d) holds %d bytes", ErrUnreadable, seg.Start, seg.End, len(raw))
	}
	return raw, nil
}

// errorName names an error for logs without echoing its text.
func errorName(err error) string {
	if st, ok := status.FromError(err); ok {
		return "grpc/" + st.Code().String()
	}
	switch {
	case errors.Is(err, ErrNoNode):
		return "no_node"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	}
	return fmt.Sprintf("%T", err)
}
