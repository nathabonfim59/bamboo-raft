package server

import (
	"bytes"
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/logsink"
)

// sinkAuditIDs maps the attributes audit lines carry ids in to the
// structured metadata names the sink gets them as.
var sinkAuditIDs = map[string]string{
	"owner":        "owner_id",
	"owner_id":     "owner_id",
	"sandbox":      "sandbox_id",
	"sandbox_id":   "sandbox_id",
	"command_id":   "command_id",
	"process_id":   "process_id",
	"operation_id": "operation_id",
	"environment":  "environment_id",
	"credential":   "credential_id",
}

// auditSinkHandler passes every record to next unchanged and, for a record
// with audit=true (as an attribute of the record or of the logger), also
// pushes it to the sink: labels service_name, kind=audit and role, the ids
// as structured metadata, and as the line the record as slog's JSON handler
// writes it, without the time (the entry has it). Nothing else of slog goes
// to the sink: the server's own logs reach a store through journald.
type auditSinkHandler struct {
	next  slog.Handler
	sink  sinkPusher
	roles string
	// ops replays WithAttrs and WithGroup on the JSON handler of a line.
	ops []func(slog.Handler) slog.Handler
	// audit: the logger's own attributes (outside any group) say audit=true.
	audit bool
	// ids are the id attributes of the logger outside any group.
	ids     map[string]string
	inGroup bool
}

func newAuditSinkHandler(next slog.Handler, sink sinkPusher, roles string) *auditSinkHandler {
	return &auditSinkHandler{next: next, sink: sink, roles: roles}
}

// Enabled is next's.
func (h *auditSinkHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

// Handle writes r through next and pushes it when it is an audit record.
func (h *auditSinkHandler) Handle(ctx context.Context, r slog.Record) error {
	err := h.next.Handle(ctx, r)
	audit := h.audit
	ids := cloneIDs(h.ids)
	if !h.inGroup {
		r.Attrs(func(a slog.Attr) bool {
			h.scan(a, &audit, ids)
			return true
		})
	} else {
		r.Attrs(func(a slog.Attr) bool {
			// Record attributes land inside the group; only audit counts.
			if a.Key == "audit" && isTrue(a.Value) {
				audit = true
			}
			return true
		})
	}
	if audit {
		h.push(ctx, r, ids)
	}
	return err
}

// scan notes audit=true and the ids among top-level attributes.
func (h *auditSinkHandler) scan(a slog.Attr, audit *bool, ids map[string]string) {
	if a.Key == "audit" && isTrue(a.Value) {
		*audit = true
	}
	if name, ok := sinkAuditIDs[a.Key]; ok {
		if v := a.Value.Resolve(); v.Kind() != slog.KindGroup {
			ids[name] = v.String()
		}
	}
}

func isTrue(v slog.Value) bool {
	v = v.Resolve()
	return v.Kind() == slog.KindBool && v.Bool()
}

func (h *auditSinkHandler) push(ctx context.Context, r slog.Record, ids map[string]string) {
	var buf bytes.Buffer
	var jh slog.Handler = slog.NewJSONHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})
	for _, op := range h.ops {
		jh = op(jh)
	}
	if err := jh.Handle(ctx, r); err != nil {
		return
	}
	labels := map[string]string{"service_name": sinkServiceName, "kind": sinkKindAudit}
	if h.roles != "" {
		labels["role"] = h.roles
	}
	h.sink.Push(logsink.Entry{
		Time:   r.Time,
		Labels: labels,
		Meta:   ids,
		Line:   strings.TrimSuffix(buf.String(), "\n"),
	})
}

// WithAttrs returns a handler whose records carry attrs.
func (h *auditSinkHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	c := h.clone()
	c.next = h.next.WithAttrs(attrs)
	c.ops = append(c.ops, func(j slog.Handler) slog.Handler { return j.WithAttrs(attrs) })
	for _, a := range attrs {
		if c.inGroup {
			if a.Key == "audit" && isTrue(a.Value) {
				c.audit = true
			}
			continue
		}
		c.scan(a, &c.audit, c.ids)
	}
	return c
}

// WithGroup returns a handler that puts later attributes into group name.
func (h *auditSinkHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	c := h.clone()
	c.next = h.next.WithGroup(name)
	c.ops = append(c.ops, func(j slog.Handler) slog.Handler { return j.WithGroup(name) })
	c.inGroup = true
	return c
}

func (h *auditSinkHandler) clone() *auditSinkHandler {
	c := *h
	c.ops = slices.Clip(h.ops)
	c.ids = cloneIDs(h.ids)
	return &c
}

// cloneIDs copies ids into a map that can be written.
func cloneIDs(ids map[string]string) map[string]string {
	if c := maps.Clone(ids); c != nil {
		return c
	}
	return map[string]string{}
}
