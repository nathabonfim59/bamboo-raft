package server

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/server/guestcalls"
)

// TestGitCredentialRouteKnowsTheGuestCallIdentity: the credential route serves
// only the identity the guest-call pump stamps. The two packages cannot import
// each other, so each holds the key id; if they drift, the route refuses every
// guest call (and git in a VM never gets a credential). This is the one place
// that sees both.
func TestGitCredentialRouteKnowsTheGuestCallIdentity(t *testing.T) {
	if api.GuestCallKeyID != guestcalls.GuestCallKeyID {
		t.Fatalf("api.GuestCallKeyID = %q, guestcalls.GuestCallKeyID = %q", api.GuestCallKeyID, guestcalls.GuestCallKeyID)
	}
}
