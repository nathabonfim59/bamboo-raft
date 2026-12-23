package collector

import (
	"context"
	"errors"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
)

// OutputSink receives a copy of stored output for the optional log sink
// (Options.Sink). PushOutput must not block: the collector calls it after
// the segment's commit and before nothing else, but on an append lane.
type OutputSink interface {
	PushOutput(out StoredOutput)
}

// StoredOutput is one stored data segment, decoded: exactly the bytes the
// store holds for [Offset, Offset+len(Data)) of the stream.
type StoredOutput struct {
	SandboxID string
	CommandID string
	Owner     uuid.UUID
	// Mode is the command's mode: process for the sandbox's setup scripts.
	Mode   db.CommandMode
	Stream db.OutputStream
	Offset int64
	Data   []byte
	// At is when the segment was stored.
	At time.Time
}

// shipAppender is the part of *db.Store an output sink needs: the append that
// also decides whether the data may be shipped.
type shipAppender interface {
	AppendSegmentShip(ctx context.Context, p db.AppendSegmentParams) (db.AppendResult, error)
}

// errSinkStore: Options.Sink needs a Store that decides what may be shipped.
var errSinkStore = errors.New("collector: Sink needs a Store with AppendSegmentShip")

// appendSegment stores p, through AppendSegmentShip when a sink is set.
func (c *Collector) appendSegment(ctx context.Context, p db.AppendSegmentParams) (db.AppendResult, error) {
	if c.o.Sink == nil {
		stored, err := c.o.Store.AppendSegment(ctx, p)
		return db.AppendResult{Stored: stored}, err
	}
	p.SinkWindow = c.o.SinkWindow
	return c.o.Store.(shipAppender).AppendSegmentShip(ctx, p)
}

// shipOutput hands the stored bytes of a data segment to the sink when the
// append allowed it. It runs after the acknowledgement was queued; a segment
// that does not decode (it was just encoded here) is skipped and logged.
func (c *Collector) shipOutput(cmd *command, seg *segment, ship db.SinkShip) {
	if c.o.Sink == nil || !ship.Ship || seg.gap != "" || len(seg.encoded) == 0 {
		return
	}
	raw, err := outsegment.Decode(seg.encoded)
	if err != nil {
		if c.notice("sink-decode") {
			c.log.Warn("output collector: a stored segment could not be decoded for the log sink; skipped")
		}
		return
	}
	c.o.Sink.PushOutput(StoredOutput{
		SandboxID: cmd.key.sandbox,
		CommandID: cmd.key.command,
		Owner:     ship.Owner,
		Mode:      ship.Mode,
		Stream:    db.OutputStream(seg.stream + 1),
		Offset:    seg.from,
		Data:      raw,
		At:        time.Now(),
	})
}
