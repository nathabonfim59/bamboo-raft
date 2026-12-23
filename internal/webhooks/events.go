// Package webhooks turns sandbox lifecycle events into webhook deliveries:
// which events an account can subscribe to, what a delivery's body says, which
// URLs may be registered, and the worker that queues deliveries from the
// sandbox_events outbox.
package webhooks

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// The event types a webhook can subscribe to.
const (
	TypeSandboxReady     = "sandbox.ready"
	TypeSandboxError     = "sandbox.error"
	TypeSandboxArchived  = "sandbox.archived"
	TypeSandboxHydrated  = "sandbox.hydrated"
	TypeSandboxDegraded  = "sandbox.degraded"
	TypeSandboxRecovered = "sandbox.recovered"
)

// The sandbox_events types of the health transitions. A sandbox is recorded
// recovered only when it goes from degraded back to healthy; the recovery
// job's own events have other names and are not delivered. Both events carry
// "state" in their data, and the degraded one "reason".
const (
	EventDegraded  = "sandbox.degraded"
	EventRecovered = "sandbox.recovered"
)

// EventTypes returns every event type a webhook can subscribe to.
func EventTypes() []string {
	return []string{
		TypeSandboxReady, TypeSandboxError, TypeSandboxArchived,
		TypeSandboxHydrated, TypeSandboxDegraded, TypeSandboxRecovered,
	}
}

// ValidEventType reports whether a webhook can subscribe to t.
func ValidEventType(t string) bool { return slices.Contains(EventTypes(), t) }

// mapping says what one sandbox_events type sends.
type mapping struct {
	// webhookType is the type delivered.
	webhookType string
	// movedTo is the state a state event moved the sandbox to. Such a body
	// carries it as state, with previousState.
	movedTo db.SandboxState
	// health marks a health transition, whose body carries state and reason.
	health bool
}

// mappingFor is the one table from sandbox_events types to webhook event
// types. An event type that is not listed is not delivered.
//
// A state.<to> event is written by every move to <to>. Besides the generic
// transitions, these moves also record one next to their own event, so
// archived and error come from them too:
//
//   - a completed stop (stop.completed): state.archived
//   - a stop completed for a lost node, and a sandbox archived because its
//     node was lost (stop.completed): state.archived
//   - a failed resume (resume.failed): state.archived
//   - a failed resume on another node (resume.failed): state.archived
//   - a resume whose disk is missing (resume.missing_disk): state.error
//   - a stop whose disk is missing (stop.missing_disk): state.error
func mappingFor(eventType string) (mapping, bool) {
	switch eventType {
	case db.EventStatePrefix + string(db.StateReady):
		return mapping{webhookType: TypeSandboxReady, movedTo: db.StateReady}, true
	case db.EventStatePrefix + string(db.StateError):
		return mapping{webhookType: TypeSandboxError, movedTo: db.StateError}, true
	case db.EventStatePrefix + string(db.StateArchived):
		return mapping{webhookType: TypeSandboxArchived, movedTo: db.StateArchived}, true
	case db.EventSandboxHydrated:
		return mapping{webhookType: TypeSandboxHydrated}, true
	case EventDegraded:
		return mapping{webhookType: TypeSandboxDegraded, health: true}, true
	case EventRecovered:
		return mapping{webhookType: TypeSandboxRecovered, health: true}, true
	default:
		return mapping{}, false
	}
}

// Event is the JSON body of a delivery (WebhookEvent in api/bbraft-v1.yaml).
type Event struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"createdAt"`
	Data      EventData `json:"data"`
}

// EventData is the data member of an [Event].
type EventData struct {
	Sandbox EventSandbox `json:"sandbox"`
	// PreviousState is set on ready, error and archived.
	PreviousState string `json:"previousState,omitzero"`
	// State is absent on hydrated.
	State string `json:"state,omitzero"`
	// Reason is present on degraded and recovered, where it is null on
	// recovered, and on archived when the server archived the sandbox itself or
	// its resume failed. A stop somebody asked for has none.
	Reason jsontext.Value `json:"reason,omitzero"`
}

// EventSandbox names the sandbox an [Event] is about.
type EventSandbox struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Translate says what the sandbox event e sends, and false when it sends
// nothing.
func Translate(e db.WebhookSourceEvent) (db.WebhookMessage, bool) {
	m, ok := mappingFor(e.Type)
	if !ok {
		return db.WebhookMessage{}, false
	}
	data := eventData(m, e)
	return db.WebhookMessage{
		Type: m.webhookType,
		Payload: func(deliveryID string) ([]byte, error) {
			body, err := json.Marshal(Event{
				ID:        deliveryID,
				Type:      m.webhookType,
				CreatedAt: e.CreatedAt.UTC(),
				Data:      data,
			})
			if err != nil {
				return nil, fmt.Errorf("webhooks: encode %s event %d: %w", m.webhookType, e.ID, err)
			}
			return body, nil
		},
	}, true
}

// eventData builds the data member from the recorded event. Data that does not
// decode leaves the optional members out: one odd row must not stop the
// fan-out of every row after it.
func eventData(m mapping, e db.WebhookSourceEvent) EventData {
	var recorded struct {
		PreviousState string `json:"previousState"`
		State         string `json:"state"`
		Reason        string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(e.Data), &recorded); err != nil {
		recorded.PreviousState, recorded.State, recorded.Reason = "", "", ""
	}
	out := EventData{Sandbox: EventSandbox{ID: e.SandboxID, Name: e.SandboxName}}
	switch {
	case m.movedTo != "":
		out.State = string(m.movedTo)
		out.PreviousState = recorded.PreviousState
		if m.movedTo == db.StateArchived {
			out.Reason = reasonValue(recorded.Reason)
		}
	case m.health:
		out.State = recorded.State
		out.Reason = jsontext.Value("null")
		if m.webhookType == TypeSandboxDegraded && recorded.Reason != "" {
			out.Reason = reasonValue(recorded.Reason)
		}
	}
	return out
}

// reasonValue is reason as a JSON string, or nothing when it is empty.
// Marshaling a string cannot fail on valid UTF-8, which is all the database
// holds.
func reasonValue(reason string) jsontext.Value {
	if reason == "" {
		return nil
	}
	v, err := json.Marshal(reason)
	if err != nil {
		return nil
	}
	return v
}
