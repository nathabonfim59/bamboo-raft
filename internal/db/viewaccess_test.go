package db_test

// The open tickets and the browser-view gate against PostgreSQL. These tests
// need BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"crypto/sha256"
	"errors"
	"strconv"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func viewTicketHash(n int) []byte {
	sum := sha256.Sum256([]byte("ticket-" + strconv.Itoa(n)))
	return sum[:]
}

func TestHostBrowserEpochs(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	ctx := t.Context()

	route, err := s.HostBrowser(ctx, sbx.OwnerID, sbx.ID, false)
	if err != nil || route.Public || route.TokenEpoch != 0 {
		t.Fatalf("first protected: %+v, %v", route, err)
	}
	edge, err := s.EdgeBrowserRoute(ctx, name)
	if err != nil || edge.Public || !edge.Localhost || edge.TokenSHA256 != nil || edge.SandboxID != sbx.ID {
		t.Fatalf("edge route: %+v, %v", edge, err)
	}
	if again, err := s.HostBrowser(ctx, sbx.OwnerID, sbx.ID, false); err != nil || again != route {
		t.Errorf("a second protected call changed the route: %+v, %v", again, err)
	}
	public, err := s.HostBrowser(ctx, sbx.OwnerID, sbx.ID, true)
	if err != nil || !public.Public || public.TokenEpoch != 1 {
		t.Errorf("public: %+v, %v, want epoch 1", public, err)
	}
	if edge, err := s.EdgeBrowserRoute(ctx, name); err != nil || !edge.Public {
		t.Errorf("the edge route did not go public: %+v, %v", edge, err)
	}
	protected, err := s.HostBrowser(ctx, sbx.OwnerID, sbx.ID, false)
	if err != nil || protected.Public || protected.TokenEpoch != 1 {
		t.Errorf("protected after public: %+v, %v, want epoch 1", protected, err)
	}
	// The desktop's epoch is its own.
	if desk := desktopMustHost(t, s, sbx, db.DesktopSpec{TokenSHA256: desktopHash}); desk.TokenEpoch != 0 {
		t.Errorf("the desktop's epoch moved with the browser view's: %+v", desk)
	}
	if _, err := s.HostBrowser(ctx, sbx.OwnerID, "bx_99999999", false); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("unknown sandbox: %v, want ErrNotFound", err)
	}
	if _, err := s.HostBrowser(ctx, uuid.Nil(), sbx.ID, false); !errors.Is(err, db.ErrNoOwner) {
		t.Errorf("no owner: %v, want ErrNoOwner", err)
	}
	if _, err := s.EdgeBrowserRoute(ctx, "nobody-here"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("unknown subdomain: %v, want ErrNotFound", err)
	}
}

func TestOpenTickets(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	ctx := t.Context()

	if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewDesktop, viewTicketHash(1)); err != nil {
		t.Fatalf("issue desktop ticket: %v", err)
	}
	if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewBrowser, viewTicketHash(2)); err != nil {
		t.Fatalf("issue browser ticket: %v", err)
	}
	for n, kind := range map[int]db.ViewKind{1: db.ViewDesktop, 2: db.ViewBrowser} {
		got, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(n))
		if err != nil || got.Kind != kind || !got.Current || time.Since(got.IssuedAt) > time.Minute || got.IssuedAt.After(time.Now().Add(time.Minute)) {
			t.Errorf("ticket %d: %+v, %v, want a current %s ticket issued just now", n, got, err, kind)
		}
	}
	if _, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(99)); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("unknown ticket: %v, want ErrNotFound", err)
	}
	if _, err := s.EdgeOpenTicket(ctx, "other-name", viewTicketHash(1)); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("a ticket on another subdomain: %v, want ErrNotFound", err)
	}

	// Going public moves the view's epoch: its tickets are no longer current,
	// the other view's still are, and the next issue sweeps the old ones.
	if _, err := s.HostBrowser(ctx, sbx.OwnerID, sbx.ID, true); err != nil {
		t.Fatal(err)
	}
	if got, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(2)); err != nil || got.Current {
		t.Errorf("a browser ticket after the epoch moved: %+v, %v, want not current", got, err)
	}
	if got, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(1)); err != nil || !got.Current {
		t.Errorf("a desktop ticket after the browser epoch moved: %+v, %v, want current", got, err)
	}
	if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewBrowser, viewTicketHash(3)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(2)); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("an old epoch's ticket survived the next issue: %v", err)
	}
	if got, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(3)); err != nil || !got.Current || got.Kind != db.ViewBrowser {
		t.Errorf("the new ticket: %+v, %v", got, err)
	}
}

func TestOpenTicketsRefusals(t *testing.T) {
	s := dbtestOpen(t)
	sbx, _ := hostingSandbox(t, s)
	ctx := t.Context()
	stranger := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")
	if err := s.IssueOpenTicket(ctx, stranger, stranger, sbx.ID, db.ViewDesktop, viewTicketHash(1)); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign owner: %v, want ErrNotFound", err)
	}
	if err := s.IssueOpenTicket(ctx, uuid.Nil(), sbx.OwnerID, sbx.ID, db.ViewDesktop, viewTicketHash(1)); !errors.Is(err, db.ErrNoOwner) {
		t.Errorf("no owner: %v, want ErrNoOwner", err)
	}
	if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, "files", viewTicketHash(1)); err == nil {
		t.Error("an unknown view was accepted")
	}
	if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewDesktop, []byte("short")); err == nil {
		t.Error("a short hash was accepted")
	}
}

// TestOpenTicketsBounded: a view keeps its newest tickets only, and nothing
// older than a week.
func TestOpenTicketsBounded(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	ctx := t.Context()
	for n := range 60 {
		if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewDesktop, viewTicketHash(n)); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := s.Pool().QueryRow(ctx,
		`SELECT count(*) FROM view_open_tickets WHERE sandbox_id = $1`, sbx.ID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 50 {
		t.Errorf("tickets kept = %d, want 50", count)
	}
	if _, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(59)); err != nil {
		t.Errorf("the newest ticket was dropped: %v", err)
	}
	if _, err := s.Pool().Exec(ctx,
		`UPDATE view_open_tickets SET issued_at = now() - interval '8 days' WHERE ticket_sha256 = $1`, viewTicketHash(59)); err != nil {
		t.Fatal(err)
	}
	if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewDesktop, viewTicketHash(100)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EdgeOpenTicket(ctx, name, viewTicketHash(59)); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("a ticket older than a week survived the next issue: %v", err)
	}
}
