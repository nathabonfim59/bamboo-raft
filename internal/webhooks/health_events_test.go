package webhooks_test

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// TestHealthEventNamesMatchTheStore: internal/db writes the health events and
// this package delivers them, each with its own constants.
func TestHealthEventNamesMatchTheStore(t *testing.T) {
	for _, tc := range []struct{ delivered, written string }{
		{webhooks.EventDegraded, db.EventSandboxDegraded},
		{webhooks.EventRecovered, db.EventSandboxRecovered},
	} {
		if tc.delivered != tc.written {
			t.Errorf("the fan-out reads %q, the store writes %q", tc.delivered, tc.written)
		}
	}
}
