package server

// The optional log sink (-logs.loki-url): one logsink.Sink per process, fed
// with audit lines (logsink_audit.go), lifecycle events (the logs role's
// shipper below) and, with -logs.loki-output, stored command output (the
// collector, through sinkOutput, and the bound kept by logsink_tracker.go).
// Nothing in a request's path waits for it: Push only queues.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"
	"strconv"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/collector"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/logsink"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// The sink's labels (PLAN 8.1: few, with few values) and kinds.
const (
	sinkServiceName = "bbraft-server"
	sinkKindAudit   = "audit"
	sinkKindEvent   = "event"
	sinkKindCommand = "command"
	sinkKindSetup   = "setup"
)

// Timing of what the server ships.
const (
	// sinkOutputWindow is how far ahead of now a sandbox's shipped-until
	// bound is written: by an append that ships output, at most about once
	// per half window, and by the tracker every half window while a delivery
	// is pending.
	sinkOutputWindow = 2 * time.Minute
	// sinkEventReplayAge: the shipper marks without pushing an event older
	// than this when it first looks at it, so an install that ran without a
	// sink and turns one on does not replay the events it kept.
	sinkEventReplayAge = time.Hour
	// sinkEventBatch and sinkEventPoll: the shipper marks up to a batch per
	// transaction and looks again after a poll when it found less.
	sinkEventBatch = 500
	sinkEventPoll  = 2 * time.Second
)

// logSink is the process's sink and its settings.
type logSink struct {
	sink *logsink.Sink
	cfg  config.LogSink
}

// newLogSink returns the process's sink, or nil when -logs.loki-url is not
// set: then nothing of the sink runs and nothing is written for it. The sink
// logs through logger (its own lines are never audit lines).
func newLogSink(cfg config.LogSink, logger *slog.Logger) (*logSink, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	s, err := logsink.New(logsink.Config{
		URL:           cfg.URL,
		TenantID:      cfg.Tenant,
		MaxQueueBytes: cfg.QueueBytes(),
		Log:           logger.With("component", "logsink"),
	})
	if err != nil {
		return nil, err // logsink's errors never hold the URL
	}
	return &logSink{sink: s, cfg: cfg}, nil
}

// withSinkRetention makes every store the roles open know the sink's
// retention: a deletion any of them accepts waits for shipped output to age
// out (db.Store.SetSinkRetention).
func withSinkRetention(open StoreOpener, retention time.Duration) StoreOpener {
	if retention <= 0 {
		return open
	}
	return func(ctx context.Context, role config.Role) (*db.Store, error) {
		s, err := open(ctx, role)
		if err == nil && s != nil {
			s.SetSinkRetention(retention)
		}
		return s, err
	}
}

// sinkPusher is the part of *logsink.Sink the server's producers use.
type sinkPusher interface {
	Push(entries ...logsink.Entry)
}

// sinkEventStore is what the event shipper uses of *db.Store.
type sinkEventStore interface {
	ShipSandboxEvents(ctx context.Context, limit int, replayAge time.Duration) (db.ShipEventsResult, error)
}

var _ sinkEventStore = (*db.Store)(nil)

// shipEvents copies lifecycle events to the sink until ctx ends: a batch at a
// time, at once again while batches are full, else after a poll. Two logs
// processes never ship one event twice (the store marks under SKIP LOCKED);
// an event is pushed after its mark is committed, so it is shipped at most
// once.
func shipEvents(ctx context.Context, store sinkEventStore, sink sinkPusher, log *slog.Logger, poll time.Duration) {
	var lastWarn time.Time
	for {
		n, err := shipEventsOnce(ctx, store, sink)
		if ctx.Err() != nil {
			return
		}
		if err != nil && time.Since(lastWarn) >= time.Minute {
			lastWarn = time.Now()
			log.WarnContext(ctx, "logs: sink event shipper failed", "error", logsErrorKind(err))
		}
		if err == nil && n >= sinkEventBatch {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(poll):
		}
	}
}

// shipEventsOnce ships one batch and returns how many events it marked.
func shipEventsOnce(ctx context.Context, store sinkEventStore, sink sinkPusher) (int, error) {
	res, err := store.ShipSandboxEvents(ctx, sinkEventBatch, sinkEventReplayAge)
	if err != nil {
		return 0, err
	}
	if len(res.Events) > 0 {
		entries := make([]logsink.Entry, len(res.Events))
		for i, e := range res.Events {
			entries[i] = eventEntry(e)
		}
		sink.Push(entries...)
	}
	return res.Marked, nil
}

// eventEntry is a lifecycle event as the sink gets it: the ids in metadata,
// the type and data as the line.
func eventEntry(e db.SandboxEvent) logsink.Entry {
	data := jsontext.Value(e.Data)
	if !data.IsValid() {
		data = jsontext.Value(`{}`)
	}
	line, err := json.Marshal(struct {
		Type string         `json:"type"`
		Data jsontext.Value `json:"data"`
	}{e.Type, data})
	if err != nil {
		line = []byte(strconv.Quote(e.Type))
	}
	return logsink.Entry{
		Time:   e.CreatedAt,
		Labels: map[string]string{"service_name": sinkServiceName, "kind": sinkKindEvent},
		Meta: map[string]string{
			"sandbox_id": e.SandboxID,
			"owner_id":   e.OwnerID.String(),
			"event_id":   strconv.FormatInt(e.ID, 10),
			"event_type": e.Type,
		},
		Line: string(line),
	}
}

// sinkOutput hands stored output to the sink: the collector's OutputSink.
type sinkOutput struct {
	sink    sinkPusher
	tracker *sinkTracker
}

var _ collector.OutputSink = sinkOutput{}

// PushOutput queues the segment's lines, then tells the tracker, so that a
// Flush the tracker starts later covers them.
func (o sinkOutput) PushOutput(out collector.StoredOutput) {
	kind := sinkKindCommand
	if out.Mode == db.CommandModeProcess {
		kind = sinkKindSetup
	}
	stream := "stdout"
	if out.Stream == db.StreamStderr {
		stream = "stderr"
	}
	entries := logsink.OutputEntries(logsink.OutputChunk{
		Labels:    map[string]string{"service_name": sinkServiceName, "kind": kind},
		Meta:      map[string]string{"sandbox_id": out.SandboxID, "owner_id": out.Owner.String()},
		CommandID: out.CommandID,
		Stream:    stream,
		Offset:    uint64(max(out.Offset, 0)),
		Data:      out.Data,
		At:        out.At,
	})
	o.sink.Push(entries...)
	o.tracker.note(out.SandboxID)
}
