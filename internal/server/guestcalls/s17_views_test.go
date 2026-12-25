package guestcalls

import (
	"net/http"
	"testing"
)

// TestS17GuestCannotOpenViews: a guest call never reaches the desktop or the
// browser-view endpoint, so no view ticket is ever issued to a sandbox's wallet
// from inside the sandbox (item 17 of M2: a ticket names the person who asked
// for it, and the guest is no person).
func TestS17GuestCannotOpenViews(t *testing.T) {
	for _, path := range []string{
		"/api/v1/sandboxes/self/desktop",
		"/api/v1/sandboxes/" + gcStamped + "/desktop",
		"/api/bbraft/sandboxes/self/browser",
		"/api/bbraft/sandboxes/" + gcStamped + "/browser",
		"/api/bbraft/sandboxes/self/desktop/start",
		"/api/bbraft/sandboxes/" + gcStamped + "/desktop/start",
	} {
		if got := match(gcStamped, http.MethodPost, path); got.status != http.StatusNotFound {
			t.Errorf("guest call POST %s = %d %q, want 404: a guest could open a view", path, got.status, got.pattern)
		}
	}
}
