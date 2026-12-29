package db_test

// Quick tunnels in the store: who may have one, and what makes one due to end. They
// need BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"errors"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestTunnelsDue: every loss of the right to a tunnel makes it due and queues the
// job that ends it, for the people it covers alone.
func TestTunnelsDue(t *testing.T) {
	deny := new(false)
	for _, tt := range []struct {
		name string
		lose func(*testing.T, accessDBOrg) error
		due  int
	}{
		{"install policy", func(t *testing.T, f accessDBOrg) error {
			return f.s.SetPolicy(t.Context(), db.PolicyQuickTunnels, nil, deny)
		}, 2},
		{"organization policy", func(t *testing.T, f accessDBOrg) error {
			return f.s.SetPolicy(t.Context(), db.PolicyQuickTunnels, &f.org, deny)
		}, 2},
		{"person's policy", func(t *testing.T, f accessDBOrg) error {
			return f.s.SetPolicy(t.Context(), db.PolicyQuickTunnels, &f.mate, deny)
		}, 1},
		{"another feature's policy", func(t *testing.T, f accessDBOrg) error {
			return f.s.SetPolicy(t.Context(), db.PolicySSHForwarding, nil, deny)
		}, 0},
		{"member removed", func(t *testing.T, f accessDBOrg) error {
			return f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate)
		}, 1},
		{"member suspended", func(t *testing.T, f accessDBOrg) error {
			_, err := f.s.SetSuspended(t.Context(), f.mate, true)
			return err
		}, 1},
		{"organization suspended", func(t *testing.T, f accessDBOrg) error {
			_, err := f.s.SetSuspended(t.Context(), f.org, true)
			return err
		}, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := accessDBSetup(t)
			sbx := shareDBReady(t, f, f.creator, db.VisibilityShared, nil)
			for port, person := range map[int]uuid.UUID{3000: f.creator, 4000: f.mate} {
				if err := f.s.OpenTunnel(t.Context(), f.org, sbx.ID, person, port); err != nil {
					t.Fatal(err)
				}
				if err := f.s.SetTunnelURL(t.Context(), f.org, sbx.ID, port, "https://a.trycloudflare.com"); err != nil {
					t.Fatal(err)
				}
			}
			jobs := shareDBAccessJobs(t, f.s, sbx.ID)
			if err := tt.lose(t, f); err != nil {
				t.Fatal(err)
			}
			due, err := f.s.DueTunnels(t.Context(), f.org, sbx.ID)
			if err != nil || len(due) != tt.due {
				t.Fatalf("due = %v, %v; want %d", due, err, tt.due)
			}
			listed, err := f.s.AccessDue(t.Context(), *sbx.NodeID, false, false, nil)
			if err != nil || (len(listed) == 1) != (tt.due > 0) {
				t.Errorf("reconciliation finds %d sandboxes, %v", len(listed), err)
			}
			if tt.due == 0 {
				return
			}
			if n := shareDBAccessJobs(t, f.s, sbx.ID) - jobs; n < 1 {
				t.Error("no job was queued")
			}
			if err := f.s.SetTunnelURL(t.Context(), f.org, sbx.ID, 4000, "https://b.trycloudflare.com"); !errors.Is(err, db.ErrTunnelDenied) {
				t.Errorf("an address after that = %v, want ErrTunnelDenied", err)
			}
			if err := f.s.OpenTunnel(t.Context(), f.org, sbx.ID, f.mate, 5000); !errors.Is(err, db.ErrTunnelDenied) {
				t.Errorf("another tunnel = %v, want ErrTunnelDenied", err)
			}
			if err := f.s.TunnelsEnded(t.Context(), f.org, sbx.ID, append(due, db.Tunnel{Port: 3000})); err != nil {
				t.Fatal(err)
			}
			left, err := f.s.Tunnels(t.Context(), f.org, sbx.ID)
			if err != nil || len(left) != 2-tt.due {
				t.Errorf("left = %v, %v; want %d", left, err, 2-tt.due)
			}
		})
	}
}

// TestTunnelsOpen: the cap, a port that is open already, and another wallet.
func TestTunnelsOpen(t *testing.T) {
	f := accessDBSetup(t)
	sbx := shareDBReady(t, f, f.creator, db.VisibilityShared, nil)
	for i := range db.MaxTunnels {
		if err := f.s.OpenTunnel(t.Context(), f.org, sbx.ID, f.creator, 3000+i); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.s.OpenTunnel(t.Context(), f.org, sbx.ID, f.creator, 80); !errors.Is(err, db.ErrTooManyTunnels) {
		t.Errorf("one more = %v, want ErrTooManyTunnels", err)
	}
	if err := f.s.OpenTunnel(t.Context(), f.org, sbx.ID, f.mate, 3000); err != nil {
		t.Errorf("a port that is open = %v", err)
	}
	if err := f.s.OpenTunnel(t.Context(), f.mate, sbx.ID, f.mate, 3000); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("another wallet = %v, want ErrNotFound", err)
	}
	if err := f.s.CloseTunnel(t.Context(), f.org, sbx.ID, 3000); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SetTunnelURL(t.Context(), f.org, sbx.ID, 3000, "https://a.trycloudflare.com"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("an address of a closed tunnel = %v, want ErrNotFound", err)
	}
}
