package agentwire

import (
	"fmt"
	"log/slog"
)

// redacted stands for the runner token wherever a [HelloRequest] is printed
// or logged.
const redacted = "[REDACTED]"

// String returns a one-line description of the hello without its token. It
// makes %v, %+v and %s of a HelloRequest (or a pointer to one) safe to log;
// the harnesses and conversations are given as counts.
func (h HelloRequest) String() string {
	return fmt.Sprintf(
		"agentwire.HelloRequest{BootID:%q Version:%q Port:%d Token:%s Harnesses:%d Conversations:%d Outbox:{%d %d}}",
		h.BootID, h.Version, h.Port, redacted, len(h.Harnesses), len(h.Conversations),
		h.Outbox.FirstSeq, h.Outbox.LastSeq,
	)
}

// GoString is [HelloRequest.String], so that %#v does not print the token
// either.
func (h HelloRequest) GoString() string { return h.String() }

// LogValue implements [slog.LogValuer]: a logger given a HelloRequest records
// a group with the token replaced by a placeholder and the lists as counts.
func (h HelloRequest) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("bootId", h.BootID),
		slog.String("version", h.Version),
		slog.Int("port", h.Port),
		slog.String("token", redacted),
		slog.Int("harnesses", len(h.Harnesses)),
		slog.Int("conversations", len(h.Conversations)),
		slog.Uint64("outboxFirstSeq", h.Outbox.FirstSeq),
		slog.Uint64("outboxLastSeq", h.Outbox.LastSeq),
	)
}
