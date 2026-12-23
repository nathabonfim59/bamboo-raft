package webhooks_test

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// TestOutcomeTexts: the categories a delivery record shows, as literals.
func TestOutcomeTexts(t *testing.T) {
	for got, want := range map[string]string{
		webhooks.OutcomeTimeout:           "timeout",
		webhooks.OutcomeConnectRefused:    "connect refused",
		webhooks.OutcomeTLS:               "tls",
		webhooks.OutcomeDNS:               "dns",
		webhooks.OutcomeAddressNotAllowed: "address not allowed",
		webhooks.OutcomePortNotAllowed:    "port not allowed",
		webhooks.OutcomeInvalidURL:        "invalid url",
		webhooks.OutcomeConnection:        "connection error",
		webhooks.OutcomeSecretUnavailable: "secret unavailable",
	} {
		if got != want {
			t.Errorf("outcome %q, want %q", got, want)
		}
	}
	if webhooks.SendTimeout.String() != "5s" || webhooks.UserAgent != "bbraft-webhooks" {
		t.Errorf("send timeout %v, user agent %q", webhooks.SendTimeout, webhooks.UserAgent)
	}
}
