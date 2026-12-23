package webhooks_test

import (
	"encoding/json/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// webhooksTestSchema loads one component schema of the v1 API document.
func webhooksTestSchema(t *testing.T, name string) *openapi3.Schema {
	t.Helper()
	doc, err := openapi3.NewLoader().LoadFromFile(filepath.Join(compat.Root(t), "api", "bbraft-v1.yaml"))
	if err != nil {
		t.Fatalf("load API document: %v", err)
	}
	ref := doc.Components.Schemas[name]
	if ref == nil || ref.Value == nil {
		t.Fatalf("no schema %s", name)
	}
	return ref.Value
}

// webhooksTestBody validates a delivery body against WebhookEvent and returns
// it decoded.
func webhooksTestBody(t *testing.T, schema *openapi3.Schema, body []byte) map[string]any {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	if err := schema.VisitJSON(decoded, openapi3.EnableFormatValidation()); err != nil {
		t.Fatalf("body %s does not match WebhookEvent: %v", body, err)
	}
	return decoded
}

func TestTranslatePayloads(t *testing.T) {
	schema := webhooksTestSchema(t, "WebhookEvent")
	id := "evt_" + strings.Repeat("a", 32)
	created := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name, eventType, data string
		wantType, wantData    string
	}{
		{
			name: "ready", eventType: "state.ready", data: `{"previousState":"provisioning"}`,
			wantType: "sandbox.ready", wantData: `{"previousState":"provisioning","state":"ready"}`,
		},
		{
			name: "error", eventType: "state.error", data: `{"previousState":"ready","reason":"node_lost"}`,
			wantType: "sandbox.error", wantData: `{"previousState":"ready","state":"error"}`,
		},
		{
			name: "archived", eventType: "state.archived", data: `{"previousState":"archiving"}`,
			wantType: "sandbox.archived", wantData: `{"previousState":"archiving","state":"archived"}`,
		},
		{
			name: "archived by the server has its reason", eventType: "state.archived", data: `{"previousState":"archiving","reason":"vm_failed"}`,
			wantType: "sandbox.archived", wantData: `{"previousState":"archiving","state":"archived","reason":"vm_failed"}`,
		},
		{
			name: "archived because its node was lost", eventType: "state.archived", data: `{"previousState":"ready","reason":"node_lost"}`,
			wantType: "sandbox.archived", wantData: `{"previousState":"ready","state":"archived","reason":"node_lost"}`,
		},
		{
			name: "hydrated has no state", eventType: db.EventSandboxHydrated, data: `{}`,
			wantType: "sandbox.hydrated", wantData: `{}`,
		},
		{
			name: "degraded", eventType: webhooks.EventDegraded, data: `{"state":"ready","reason":"disk_full"}`,
			wantType: "sandbox.degraded", wantData: `{"state":"ready","reason":"disk_full"}`,
		},
		{
			name: "recovered has a null reason", eventType: webhooks.EventRecovered, data: `{"state":"ready","reason":"old"}`,
			wantType: "sandbox.recovered", wantData: `{"state":"ready","reason":null}`,
		},
		{
			name: "odd data is left out", eventType: "state.ready", data: `[1]`,
			wantType: "sandbox.ready", wantData: `{"state":"ready"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg, ok := webhooks.Translate(db.WebhookSourceEvent{
				SandboxEvent: db.SandboxEvent{
					ID: 1, SandboxID: "bx_23456789", Type: tt.eventType, Data: tt.data, CreatedAt: created,
				},
				SandboxName: "web",
			})
			if !ok || msg.Type != tt.wantType {
				t.Fatalf("Translate = %q, %v; want %q", msg.Type, ok, tt.wantType)
			}
			body, err := msg.Payload(id)
			if err != nil {
				t.Fatalf("Payload: %v", err)
			}
			got := webhooksTestBody(t, schema, body)
			var wantData map[string]any
			if err := json.Unmarshal([]byte(tt.wantData), &wantData); err != nil {
				t.Fatal(err)
			}
			wantData["sandbox"] = map[string]any{"id": "bx_23456789", "name": "web"}
			want := map[string]any{"id": id, "type": tt.wantType, "createdAt": "2026-12-01T12:00:00Z", "data": wantData}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("body = %s\nwant %v", body, want)
			}
		})
	}
}

func TestTranslateIgnoresOtherEvents(t *testing.T) {
	for _, eventType := range []string{
		"state.provisioning", "state.archiving", "state.cancelled",
		"stop.requested", "stop.completed", "stop.missing_disk",
		"resume.accepted", "resume.failed", "resume.missing_disk",
		"delete.requested", "sandbox.recovering", "recover.reset", "recover.reset_failed",
		db.EventSandboxMoved, db.EventSandboxRescheduled, db.EventSandboxDiskEvicted, db.EventSandboxCloneFailed, "agent.note", "",
	} {
		if msg, ok := webhooks.Translate(db.WebhookSourceEvent{SandboxEvent: db.SandboxEvent{Type: eventType}}); ok {
			t.Errorf("%q is delivered as %q", eventType, msg.Type)
		}
	}
}

func TestEventTypesMatchDocument(t *testing.T) {
	var documented []string
	for _, v := range webhooksTestSchema(t, "WebhookEventType").Enum {
		documented = append(documented, v.(string))
	}
	if got := webhooks.EventTypes(); !slices.Equal(got, documented) {
		t.Fatalf("EventTypes = %v, the document has %v", got, documented)
	}
}
