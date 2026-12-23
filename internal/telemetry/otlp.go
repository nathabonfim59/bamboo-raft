package telemetry

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// The OTLP/HTTP JSON shapes this package writes (protobuf JSON: int64 as
// strings, member names in lower camel case). Only what is written is declared.

type otlpValue struct {
	String *string `json:"stringValue,omitzero"`
}

type otlpAttr struct {
	Key   string    `json:"key"`
	Value otlpValue `json:"value"`
}

func attr(key, value string) otlpAttr { return otlpAttr{Key: key, Value: otlpValue{String: &value}} }

type otlpResource struct {
	Attributes []otlpAttr `json:"attributes"`
}

type otlpScope struct {
	Name    string `json:"name"`
	Version string `json:"version,omitzero"`
}

func resource(version string) otlpResource {
	attrs := []otlpAttr{attr("service.name", "bbraft")}
	if version != "" {
		attrs = append(attrs, attr("service.version", version))
	}
	return otlpResource{Attributes: attrs}
}

type otlpPoint struct {
	Attributes []otlpAttr `json:"attributes,omitzero"`
	Time       string     `json:"timeUnixNano"`
	AsDouble   *float64   `json:"asDouble,omitzero"`
	AsInt      string     `json:"asInt,omitzero"`
}

type otlpGauge struct {
	Points []otlpPoint `json:"dataPoints"`
}

type otlpMetric struct {
	Name  string    `json:"name"`
	Unit  string    `json:"unit,omitzero"`
	Gauge otlpGauge `json:"gauge"`
}

type otlpScopeMetrics struct {
	Scope   otlpScope    `json:"scope"`
	Metrics []otlpMetric `json:"metrics"`
}

type otlpResourceMetrics struct {
	Resource     otlpResource       `json:"resource"`
	ScopeMetrics []otlpScopeMetrics `json:"scopeMetrics"`
}

type otlpMetricsRequest struct {
	ResourceMetrics []otlpResourceMetrics `json:"resourceMetrics"`
}

func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

// The gauges of a sandbox: name, unit and how to read it.
var sandboxGauges = []struct {
	name, unit string
	double     func(db.TelemetrySandbox) (float64, bool)
	integer    func(db.TelemetrySandbox) int64
}{
	{name: "bbraft.sandbox.cpu.percent", unit: "%", double: func(g db.TelemetrySandbox) (float64, bool) { return g.CPUPercent, true }},
	{name: "bbraft.sandbox.vcpus", unit: "{cpu}", integer: func(g db.TelemetrySandbox) int64 { return int64(g.VCPUs) }},
	{name: "bbraft.sandbox.memory.used", unit: "By", integer: func(g db.TelemetrySandbox) int64 { return g.MemoryUsed }},
	{name: "bbraft.sandbox.memory.limit", unit: "By", integer: func(g db.TelemetrySandbox) int64 { return g.MemoryTotal }},
	{name: "bbraft.sandbox.disk.used", unit: "By", integer: func(g db.TelemetrySandbox) int64 { return g.DiskUsed }},
	{name: "bbraft.sandbox.disk.limit", unit: "By", integer: func(g db.TelemetrySandbox) int64 { return g.DiskTotal }},
	{name: "bbraft.sandbox.io.pressure.percent", unit: "%", double: func(g db.TelemetrySandbox) (float64, bool) { return g.IOPressure, true }},
	{name: "bbraft.sandbox.processes", unit: "{process}", integer: func(g db.TelemetrySandbox) int64 { return int64(g.Processes) }},
}

// MetricsBodies builds the bodies of one metrics export: the account's
// sandboxes by state (in the first body) and the gauges of its sandboxes, at most
// [MetricsPerRequest] in a body and at most [MetricsMaxRequests] bodies. Sandboxes
// over that are left out; skipped says how many. The time of a sandbox's points
// is the time of its sample.
func MetricsBodies(snap db.TelemetrySnapshot, now time.Time, version string) (bodies [][]byte, skipped int, err error) {
	sandboxes := snap.Sandboxes
	if limit := MetricsPerRequest * MetricsMaxRequests; len(sandboxes) > limit {
		skipped = len(sandboxes) - limit
		sandboxes = sandboxes[:limit]
	}
	if snap.Truncated {
		skipped = max(skipped, 1)
	}
	for first := true; first || len(sandboxes) > 0; first = false {
		n := min(len(sandboxes), MetricsPerRequest)
		chunk := sandboxes[:n]
		sandboxes = sandboxes[n:]
		var metrics []otlpMetric
		if first {
			metrics = append(metrics, stateGauge(snap.States, now))
		}
		for _, def := range sandboxGauges {
			m := otlpMetric{Name: def.name, Unit: def.unit}
			for _, g := range chunk {
				p := otlpPoint{
					Attributes: []otlpAttr{attr("sandbox.id", g.ID), attr("sandbox.name", g.Name)},
					Time:       nanos(g.SampledAt),
				}
				if def.double != nil {
					v, _ := def.double(g)
					p.AsDouble = &v
				} else {
					p.AsInt = strconv.FormatInt(def.integer(g), 10)
				}
				m.Gauge.Points = append(m.Gauge.Points, p)
			}
			if len(m.Gauge.Points) > 0 {
				metrics = append(metrics, m)
			}
		}
		body, err := json.Marshal(otlpMetricsRequest{ResourceMetrics: []otlpResourceMetrics{{
			Resource:     resource(version),
			ScopeMetrics: []otlpScopeMetrics{{Scope: otlpScope{Name: "bbraft"}, Metrics: metrics}},
		}}})
		if err != nil {
			return nil, 0, fmt.Errorf("telemetry: encode metrics: %w", err)
		}
		bodies = append(bodies, body)
	}
	return bodies, skipped, nil
}

// stateGauge is the account's sandboxes by state.
func stateGauge(states map[string]int, now time.Time) otlpMetric {
	m := otlpMetric{Name: "bbraft.sandboxes", Unit: "{sandbox}"}
	for _, state := range slices.Sorted(maps.Keys(states)) {
		m.Gauge.Points = append(m.Gauge.Points, otlpPoint{
			Attributes: []otlpAttr{attr("state", state)},
			Time:       nanos(now),
			AsInt:      strconv.Itoa(states[state]),
		})
	}
	return m
}

type otlpLogRecord struct {
	Time           string     `json:"timeUnixNano"`
	Observed       string     `json:"observedTimeUnixNano"`
	SeverityNumber int        `json:"severityNumber"`
	SeverityText   string     `json:"severityText"`
	Body           otlpValue  `json:"body"`
	Attributes     []otlpAttr `json:"attributes"`
}

// Severity numbers of OTLP.
const (
	severityInfo  = 9
	severityWarn  = 13
	severityError = 17
)

// EventRecord says what the sandbox event e sends to /v1/logs: the OTLP log
// record that is queued, and false when the event sends nothing. Which events send
// and what they say are the webhook events' ([webhooks.Translate]); the record holds
// the event type, the sandbox's id and name, the state, the state before and the
// reason, and nothing else.
func EventRecord(e db.WebhookSourceEvent) (db.TelemetryRecord, bool) {
	msg, ok := webhooks.Translate(e)
	if !ok {
		return db.TelemetryRecord{}, false
	}
	payload, err := msg.Payload("")
	if err != nil {
		return db.TelemetryRecord{}, false
	}
	var event webhooks.Event
	if err := json.Unmarshal(payload, &event); err != nil {
		return db.TelemetryRecord{}, false
	}
	attrs := []otlpAttr{
		attr("event.name", event.Type),
		attr("sandbox.id", event.Data.Sandbox.ID),
		attr("sandbox.name", event.Data.Sandbox.Name),
	}
	if event.Data.State != "" {
		attrs = append(attrs, attr("state", event.Data.State))
	}
	if event.Data.PreviousState != "" {
		attrs = append(attrs, attr("previous_state", event.Data.PreviousState))
	}
	var reason string
	if len(event.Data.Reason) > 0 && json.Unmarshal(event.Data.Reason, &reason) == nil && reason != "" {
		attrs = append(attrs, attr("reason", reason))
	}
	severity, text := severityInfo, "INFO"
	switch event.Type {
	case webhooks.TypeSandboxError:
		severity, text = severityError, "ERROR"
	case webhooks.TypeSandboxDegraded:
		severity, text = severityWarn, "WARN"
	}
	body, err := json.Marshal(otlpLogRecord{
		Time: nanos(e.CreatedAt), Observed: nanos(e.CreatedAt),
		SeverityNumber: severity, SeverityText: text,
		Body: otlpValue{String: &event.Type}, Attributes: attrs,
	})
	if err != nil {
		return db.TelemetryRecord{}, false
	}
	return db.TelemetryRecord{Type: event.Type, JSON: body}, true
}

type otlpScopeLogs struct {
	Scope      otlpScope        `json:"scope"`
	LogRecords []jsontext.Value `json:"logRecords"`
}

type otlpResourceLogs struct {
	Resource  otlpResource    `json:"resource"`
	ScopeLogs []otlpScopeLogs `json:"scopeLogs"`
}

// LogsBody wraps queued records (each an OTLP log record as JSON) in one
// export request.
func LogsBody(records [][]byte, version string) ([]byte, error) {
	raw := make([]jsontext.Value, len(records))
	for i, r := range records {
		raw[i] = jsontext.Value(r)
	}
	body, err := json.Marshal(struct {
		ResourceLogs []otlpResourceLogs `json:"resourceLogs"`
	}{[]otlpResourceLogs{{
		Resource:  resource(version),
		ScopeLogs: []otlpScopeLogs{{Scope: otlpScope{Name: "bbraft"}, LogRecords: raw}},
	}}})
	if err != nil {
		return nil, fmt.Errorf("telemetry: encode logs: %w", err)
	}
	return body, nil
}
