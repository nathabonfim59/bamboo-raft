package db_test

// What the edge finds of a suspended account's sandboxes. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestEdgeRoutesOfSuspendedAccount: while the wallet of a sandbox is suspended
// the edge finds none of its hosted ports, views and open tickets; once the
// suspension is lifted all of them are back as they were.
func TestEdgeRoutesOfSuspendedAccount(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	hostingMustHost(t, s, sbx, hostingSpec(3000))
	ticket := sha256.Sum256([]byte("suspended-edge-ticket"))
	if err := s.IssueOpenTicket(t.Context(), sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewDesktop, ticket[:]); err != nil {
		t.Fatal(err)
	}

	reads := map[string]func() error{
		"hosted port": func() error { _, err := s.EdgeRoute(t.Context(), name, 3000); return err },
		"desktop":     func() error { _, err := s.EdgeDesktopRoute(t.Context(), name); return err },
		"browser":     func() error { _, err := s.EdgeBrowserRoute(t.Context(), name); return err },
		"open ticket": func() error { _, err := s.EdgeOpenTicket(t.Context(), name, ticket[:]); return err },
	}
	for _, step := range []struct {
		name      string
		suspended bool
		want      error
	}{
		{"before", false, nil},
		{"suspended", true, db.ErrNotFound},
		{"lifted", false, nil},
	} {
		if _, err := s.SetSuspended(t.Context(), sbx.OwnerID, step.suspended); err != nil {
			t.Fatal(err)
		}
		for what, read := range reads {
			if err := read(); !errors.Is(err, step.want) {
				t.Errorf("%s: the edge's read of the %s = %v, want %v", step.name, what, err, step.want)
			}
		}
	}
}
