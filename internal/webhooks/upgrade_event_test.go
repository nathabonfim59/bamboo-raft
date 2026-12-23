package webhooks_test

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// TestUpgradeFailureIsNotAWebhook: the event of a sandbox an environment upgrade did
// not move is for the sandbox's own event list. It carries a reason and a version
// number, and no webhook type of the document stands for it.
func TestUpgradeFailureIsNotAWebhook(t *testing.T) {
	event := db.WebhookSourceEvent{SandboxEvent: db.SandboxEvent{
		Type: db.EventEnvironmentUpgradeFailed, Data: `{"reason":"environment_failed","version":3}`,
	}}
	if msg, ok := webhooks.Translate(event); ok {
		t.Fatalf("delivered as %q", msg.Type)
	}
	if webhooks.ValidEventType(db.EventEnvironmentUpgradeFailed) {
		t.Fatal("a webhook can subscribe to it")
	}
}
