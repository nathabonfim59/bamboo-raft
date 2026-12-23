package lifecycle

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// TestRecoverJobEventsAreNotWebhookEvents: the recovery job records its own
// event names, so a power cycle never reaches a webhook as sandbox.recovered,
// which means a degraded sandbox became healthy.
func TestRecoverJobEventsAreNotWebhookEvents(t *testing.T) {
	for got, want := range map[string]string{
		eventRecoverReset:       "recover.reset",
		eventRecoverResetFailed: "recover.reset_failed",
	} {
		if got != want {
			t.Errorf("event = %q, want %q", got, want)
		}
		if msg, ok := webhooks.Translate(db.WebhookSourceEvent{SandboxEvent: db.SandboxEvent{Type: got}}); ok {
			t.Errorf("%q is delivered as %q", got, msg.Type)
		}
	}
}
