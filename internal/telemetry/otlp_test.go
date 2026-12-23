package telemetry

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func sandbox(i int, at time.Time) db.TelemetrySandbox {
	return db.TelemetrySandbox{
		ID: fmt.Sprintf("bx_%04d", i), Name: fmt.Sprintf("sbx-%d", i), SampledAt: at,
		VCPUs: 2, Processes: 17, CPUPercent: 12.5, IOPressure: 0.25,
		MemoryUsed: 1 << 30, MemoryTotal: 4 << 30, DiskUsed: 5 << 30, DiskTotal: 20 << 30,
	}
}

// TestMetricsBodiesShape: the body is OTLP JSON as protobuf writes it: int64 as strings,
// gauges with the sandbox's id and name, one point per sandbox per gauge, the time of the
// sample, and the account's counts by state in the first body.
func TestMetricsBodiesShape(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	sampled := now.Add(-20 * time.Second)
	bodies, skipped, err := MetricsBodies(db.TelemetrySnapshot{
		Sandboxes: []db.TelemetrySandbox{sandbox(1, sampled)},
		States:    map[string]int{"ready": 2, "archived": 5},
	}, now, "v1.2.3")
	if err != nil || skipped != 0 || len(bodies) != 1 {
		t.Fatalf("%d bodies, skipped %d, %v", len(bodies), skipped, err)
	}
	var doc map[string]any
	if err := json.Unmarshal(bodies[0], &doc); err != nil {
		t.Fatalf("%v: %s", err, bodies[0])
	}
	rm := doc["resourceMetrics"].([]any)[0].(map[string]any)
	res := rm["resource"].(map[string]any)["attributes"].([]any)
	if attrString(res[0]) != "service.name=bbraft" || attrString(res[1]) != "service.version=v1.2.3" {
		t.Fatalf("resource %v", res)
	}
	sm := rm["scopeMetrics"].([]any)[0].(map[string]any)
	if sm["scope"].(map[string]any)["name"] != "bbraft" {
		t.Fatalf("scope %v", sm["scope"])
	}
	names := map[string]string{}
	for _, m := range sm["metrics"].([]any) {
		metric := m.(map[string]any)
		for _, p := range metric["gauge"].(map[string]any)["dataPoints"].([]any) {
			point := p.(map[string]any)
			key := metric["name"].(string)
			for _, a := range point["attributes"].([]any) {
				key += "|" + attrString(a)
			}
			var value string
			if v, ok := point["asInt"]; ok {
				value = v.(string) // an int64 is a string in protobuf JSON
			} else {
				value = fmt.Sprint(point["asDouble"])
			}
			names[key] = value + "@" + point["timeUnixNano"].(string)
		}
	}
	at := fmt.Sprint(sampled.UnixNano())
	want := map[string]string{
		"bbraft.sandboxes|state=ready":                                             "2@" + fmt.Sprint(now.UnixNano()),
		"bbraft.sandboxes|state=archived":                                          "5@" + fmt.Sprint(now.UnixNano()),
		"bbraft.sandbox.cpu.percent|sandbox.id=bx_0001|sandbox.name=sbx-1":         "12.5@" + at,
		"bbraft.sandbox.vcpus|sandbox.id=bx_0001|sandbox.name=sbx-1":               "2@" + at,
		"bbraft.sandbox.memory.used|sandbox.id=bx_0001|sandbox.name=sbx-1":         "1073741824@" + at,
		"bbraft.sandbox.memory.limit|sandbox.id=bx_0001|sandbox.name=sbx-1":        "4294967296@" + at,
		"bbraft.sandbox.disk.used|sandbox.id=bx_0001|sandbox.name=sbx-1":           "5368709120@" + at,
		"bbraft.sandbox.disk.limit|sandbox.id=bx_0001|sandbox.name=sbx-1":          "21474836480@" + at,
		"bbraft.sandbox.io.pressure.percent|sandbox.id=bx_0001|sandbox.name=sbx-1": "0.25@" + at,
		"bbraft.sandbox.processes|sandbox.id=bx_0001|sandbox.name=sbx-1":           "17@" + at,
	}
	for k, v := range want {
		if names[k] != v {
			t.Errorf("%s = %q, want %q", k, names[k], v)
		}
	}
	if len(names) != len(want) {
		t.Errorf("%d points, want %d: %v", len(names), len(want), names)
	}
}

// TestMetricsBodiesSplit: sandboxes go in bodies of at most MetricsPerRequest, at most
// MetricsMaxRequests of them; the account's counts only in the first; what is over is
// counted as skipped; no body is over MaxBody even with long names.
func TestMetricsBodiesSplit(t *testing.T) {
	now := time.Now()
	for _, tt := range []struct {
		n, bodies, skipped int
		truncated          bool
	}{
		{0, 1, 0, false},
		{1, 1, 0, false},
		{MetricsPerRequest, 1, 0, false},
		{MetricsPerRequest + 1, 2, 0, false},
		{MetricsPerRequest * MetricsMaxRequests, MetricsMaxRequests, 0, false},
		{MetricsPerRequest*MetricsMaxRequests + 7, MetricsMaxRequests, 7, false},
		{MetricsPerRequest * MetricsMaxRequests, MetricsMaxRequests, 1, true},
	} {
		snap := db.TelemetrySnapshot{States: map[string]int{"ready": tt.n}, Truncated: tt.truncated}
		for i := range tt.n {
			g := sandbox(i, now)
			g.Name = strings.Repeat("n", 100)
			snap.Sandboxes = append(snap.Sandboxes, g)
		}
		bodies, skipped, err := MetricsBodies(snap, now, "")
		if err != nil || len(bodies) != tt.bodies || skipped != tt.skipped {
			t.Fatalf("%d sandboxes: %d bodies, skipped %d, %v; want %d, %d", tt.n, len(bodies), skipped, err, tt.bodies, tt.skipped)
		}
		for i, b := range bodies {
			if len(b) > MaxBody {
				t.Errorf("%d sandboxes: body %d is %d bytes", tt.n, i, len(b))
			}
			if has := strings.Contains(string(b), `"bbraft.sandboxes"`); has != (i == 0) {
				t.Errorf("%d sandboxes: body %d has the state counts: %v", tt.n, i, has)
			}
		}
	}
}

// attrString reads one OTLP attribute as key=value.
func attrString(a any) string {
	m := a.(map[string]any)
	return m["key"].(string) + "=" + m["value"].(map[string]any)["stringValue"].(string)
}

func event(typ, data string, id int64) db.WebhookSourceEvent {
	return db.WebhookSourceEvent{
		SandboxEvent: db.SandboxEvent{
			ID: id, SandboxID: "bx_0001", OwnerID: uuid.NewV7(), Type: typ, Data: data,
			CreatedAt: time.Date(2026, 12, 15, 12, 0, 0, 5, time.UTC),
		},
		SandboxName: "my box",
	}
}

// TestEventRecord: the six webhook events become log records with the same state and
// reason the webhook says, the severity of the type, and the time of the event; any
// other event sends nothing, and nothing but the fixed attributes is in a record.
func TestEventRecord(t *testing.T) {
	tests := []struct {
		name     string
		event    db.WebhookSourceEvent
		want     bool
		typ      string
		severity int
		attrs    map[string]string
	}{
		{"ready", event("state.ready", `{"previousState":"provisioning"}`, 1), true, "sandbox.ready", 9,
			map[string]string{"state": "ready", "previous_state": "provisioning"}},
		{"error", event("state.error", `{"previousState":"ready"}`, 2), true, "sandbox.error", 17,
			map[string]string{"state": "error", "previous_state": "ready"}},
		{"archived with reason", event("state.archived", `{"previousState":"ready","reason":"node_lost"}`, 3), true, "sandbox.archived", 9,
			map[string]string{"state": "archived", "previous_state": "ready", "reason": "node_lost"}},
		{"degraded", event("sandbox.degraded", `{"state":"degraded","reason":"disk_full"}`, 4), true, "sandbox.degraded", 13,
			map[string]string{"state": "degraded", "reason": "disk_full"}},
		{"recovered", event("sandbox.recovered", `{"state":"healthy"}`, 5), true, "sandbox.recovered", 9,
			map[string]string{"state": "healthy"}},
		{"hydrated", event("sandbox.hydrated", `{}`, 6), true, "sandbox.hydrated", 9, map[string]string{}},
		{"odd data", event("state.ready", `not json`, 7), true, "sandbox.ready", 9, map[string]string{"state": "ready"}},
		{"an event webhooks do not send", event("environment.upgrade_failed", `{"reason":"busy"}`, 8), false, "", 0, nil},
		{"a command event", event("command.finished", `{"output":"PLANTED-OUTPUT"}`, 9), false, "", 0, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, ok := EventRecord(tt.event)
			if ok != tt.want {
				t.Fatalf("sends = %v, want %v", ok, tt.want)
			}
			if !ok {
				return
			}
			var got map[string]any
			if err := json.Unmarshal(rec.JSON, &got); err != nil {
				t.Fatal(err)
			}
			attrs := map[string]string{}
			for _, a := range got["attributes"].([]any) {
				k, v, _ := strings.Cut(attrString(a), "=")
				attrs[k] = v
			}
			if rec.Type != tt.typ || got["body"].(map[string]any)["stringValue"] != tt.typ || got["severityNumber"] != float64(tt.severity) ||
				got["timeUnixNano"] != fmt.Sprint(tt.event.CreatedAt.UnixNano()) ||
				attrs["sandbox.id"] != "bx_0001" || attrs["sandbox.name"] != "my box" || attrs["event.name"] != tt.typ {
				t.Fatalf("%+v %v", got, attrs)
			}
			delete(attrs, "sandbox.id")
			delete(attrs, "sandbox.name")
			delete(attrs, "event.name")
			if len(attrs) != len(tt.attrs) {
				t.Fatalf("attributes %v, want %v", attrs, tt.attrs)
			}
			for k, v := range tt.attrs {
				if attrs[k] != v {
					t.Fatalf("attributes %v, want %v", attrs, tt.attrs)
				}
			}
		})
	}
}

// TestLogsBody wraps the records as they are, and the result is valid JSON.
func TestLogsBody(t *testing.T) {
	rec, _ := EventRecord(event("state.ready", `{}`, 1))
	body, err := LogsBody([][]byte{rec.JSON, rec.JSON}, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if !jsontext.Value(body).IsValid() || strings.Count(string(body), `"timeUnixNano"`) != 2 ||
		!strings.Contains(string(body), `"resourceLogs"`) || !strings.Contains(string(body), `"logRecords"`) {
		t.Fatalf("%s", body)
	}
}
