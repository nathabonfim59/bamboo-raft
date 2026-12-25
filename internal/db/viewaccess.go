package db

// The access of the desktop and browser-only views. Both are gated routes of
// a sandbox, <subdomain>-desktop and <subdomain>-browser, and neither has a
// stored token. A protected URL carries an open ticket in its fragment: a
// random value the API mints for each call, of which only the SHA-256 is
// stored (migration 00053). The edge accepts a ticket for opening only within
// [OpenTicketWindow] of its issue and only while it belongs to the view's
// current epoch; the cookie it then sets is the same ticket, which needs no
// window. Making a view public moves its epoch, which ends every ticket and
// session of it.
//
// A ticket also names the person it was issued to (migration 00076), and admits
// only while that person may use the sandbox ([personUsesSandboxSQL]): a member
// who leaves or is suspended, or loses the use of the sandbox when it is made
// private or gets its creator's logins, loses its views at their next request.
// The edge asks again every few seconds while a stream is open
// ([Store.EdgeViewAccess]). A ticket without a person admits nobody.

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// OpenTicketWindow is how long after its issue a ticket opens a view.
const OpenTicketWindow = 10 * time.Minute

const (
	// openTicketKeep is how long an issued ticket is kept: its session may
	// outlive the window, but not this.
	openTicketKeep = 7 * 24 * time.Hour
	// maxOpenTickets bounds the tickets of one view; the oldest go first.
	maxOpenTickets = 50
)

// ViewKind names one of a sandbox's two views.
type ViewKind string

// The views.
const (
	ViewDesktop ViewKind = "desktop"
	ViewBrowser ViewKind = "browser"
)

// epochColumn is the sandboxes column holding the view's epoch. The names are
// fixed here, never taken from a caller.
func (k ViewKind) epochColumn() (string, error) {
	switch k {
	case ViewDesktop:
		return "desktop_token_epoch", nil
	case ViewBrowser:
		return "browser_token_epoch", nil
	default:
		return "", fmt.Errorf("db: unknown view %q", string(k))
	}
}

// BrowserRoute is the persisted browser-view gate of a sandbox.
type BrowserRoute struct {
	// Public routes need no ticket.
	Public bool
	// TokenEpoch is the epoch the view's tickets must belong to.
	TokenEpoch uint
}

// OpenTicket is what the edge learns about a presented ticket.
type OpenTicket struct {
	// SandboxID is the sandbox of the view.
	SandboxID string
	// Person is who the ticket was issued to.
	Person uuid.UUID
	// Kind is the view the ticket was issued for.
	Kind ViewKind
	// Epoch is the epoch the ticket was issued at.
	Epoch uint
	// IssuedAt is when it was minted.
	IssuedAt time.Time
	// Current reports whether the ticket belongs to its view's current epoch.
	Current bool
}

// HostBrowser sets the browser-view gate of a live sandbox and returns it.
// Going public moves the epoch, which retires every ticket; a protected call
// keeps the epoch. A missing, foreign or deleted sandbox answers [ErrNotFound].
func (s *Store) HostBrowser(ctx context.Context, owner uuid.UUID, sandboxID string, public bool) (BrowserRoute, error) {
	if owner == uuid.Nil() {
		return BrowserRoute{}, ErrNoOwner
	}
	var out BrowserRoute
	err := s.runTx(ctx, "host browser", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockHostingSandboxTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var epoch int64
		if err := tx.QueryRow(ctx,
			`SELECT browser_token_epoch FROM sandboxes WHERE id = $1`, sandboxID).Scan(&epoch); err != nil {
			return fmtError("browser read", err)
		}
		if public {
			epoch++
		}
		var stored int64
		if err := tx.QueryRow(ctx, `
			UPDATE sandboxes SET browser_public = $2, browser_token_epoch = $3, updated_at = now()
			WHERE id = $1
			RETURNING browser_public, browser_token_epoch`,
			sandboxID, public, epoch).Scan(&out.Public, &stored); err != nil {
			return fmtError("browser write", err)
		}
		out.TokenEpoch = uint(stored)
		return nil
	})
	if err != nil {
		return BrowserRoute{}, err
	}
	return out, nil
}

// IssueOpenTicket stores the hash of a new ticket of person for one view of a
// live sandbox of owner, at the view's current epoch, and drops what is no
// longer needed: the view's tickets of older epochs, its tickets beyond the
// newest [maxOpenTickets], and every ticket issued more than a week ago. person
// is who asked for it: the edge admits the ticket only while they may use the
// sandbox. A missing, foreign or deleted sandbox answers [ErrNotFound].
func (s *Store) IssueOpenTicket(ctx context.Context, owner, person uuid.UUID, sandboxID string, kind ViewKind, ticketSHA256 []byte) error {
	if owner == uuid.Nil() || person == uuid.Nil() {
		return ErrNoOwner
	}
	column, err := kind.epochColumn()
	if err != nil {
		return err
	}
	if len(ticketSHA256) != sha256.Size {
		return errors.New("db: open ticket hash length")
	}
	return s.runTx(ctx, "issue open ticket", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockHostingSandboxTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var epoch int64
		if err := tx.QueryRow(ctx,
			`SELECT `+column+` FROM sandboxes WHERE id = $1`, sandboxID).Scan(&epoch); err != nil {
			return fmtError("open ticket epoch", err)
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM view_open_tickets
			WHERE (sandbox_id = $1 AND kind = $2 AND epoch <> $3) OR issued_at < now() - ($4::int * interval '1 second')`,
			sandboxID, string(kind), epoch, int(openTicketKeep.Seconds())); err != nil {
			return fmtError("open ticket sweep", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO view_open_tickets (ticket_sha256, owner_id, sandbox_id, kind, epoch, issued_to)
			VALUES ($1, $2, $3, $4, $5, $6)`, ticketSHA256, owner, sandboxID, string(kind), epoch, person); err != nil {
			return fmtError("open ticket insert", err)
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM view_open_tickets
			WHERE sandbox_id = $1 AND kind = $2 AND ticket_sha256 NOT IN (
				SELECT ticket_sha256 FROM view_open_tickets
				WHERE sandbox_id = $1 AND kind = $2
				ORDER BY issued_at DESC, ticket_sha256 LIMIT $3)`,
			sandboxID, string(kind), maxOpenTickets); err != nil {
			return fmtError("open ticket cap", err)
		}
		return nil
	})
}

// EdgeOpenTicket looks a ticket up by its hash on the sandbox that currently
// has subdomain. It is not owner-scoped: the edge knows only the host name. An
// unknown ticket, another sandbox's ticket, a deleted sandbox, one of a
// suspended account, a ticket without a person and one whose person may no
// longer use the sandbox answer [ErrNotFound].
func (s *Store) EdgeOpenTicket(ctx context.Context, subdomain string, ticketSHA256 []byte) (OpenTicket, error) {
	var (
		t     OpenTicket
		kind  string
		epoch int64
	)
	err := s.pool.QueryRow(ctx, `
		SELECT s.id, t.issued_to, t.kind, t.epoch, t.issued_at,
		       t.epoch = CASE t.kind WHEN 'desktop' THEN s.desktop_token_epoch ELSE s.browser_token_epoch END
		FROM view_open_tickets t JOIN sandboxes s ON s.id = t.sandbox_id
		WHERE s.subdomain = $1 AND s.deleted_at IS NULL AND t.ticket_sha256 = $2 AND `+walletOpenSQL+`
		  AND t.issued_to IS NOT NULL AND `+personUsesSandboxSQL("t.issued_to"),
		subdomain, ticketSHA256).Scan(&t.SandboxID, &t.Person, &kind, &epoch, &t.IssuedAt, &t.Current)
	if err != nil {
		return OpenTicket{}, errNoRows("edge open ticket", err)
	}
	t.Kind = ViewKind(kind)
	t.Epoch = uint(epoch)
	return t, nil
}

// EdgeViewAccess reports whether person may still use the view kind of a
// sandbox at epoch: what admitted a ticket of theirs, asked again while its
// stream is open. It reads one sandboxes row by its primary key, and the
// person's org_members and accounts rows by theirs. A deleted sandbox, one of
// a suspended account, another epoch and a person who may no longer use the
// sandbox answer false.
func (s *Store) EdgeViewAccess(ctx context.Context, sandboxID string, person uuid.UUID, kind ViewKind, epoch uint) (bool, error) {
	column, err := kind.epochColumn()
	if err != nil {
		return false, err
	}
	var ok bool
	err = s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM sandboxes s
		WHERE s.id = $1 AND s.deleted_at IS NULL AND s.`+column+` = $3 AND `+walletOpenSQL+`
		  AND `+personUsesSandboxSQL("$2::uuid")+`)`,
		sandboxID, person, int64(epoch)).Scan(&ok)
	if err != nil {
		return false, fmtError("edge view access", err)
	}
	return ok, nil
}

// EdgeBrowserRoute resolves the browser view of a sandbox by its current
// subdomain. The view is always relayed to the sandbox's loopback and is never
// hidden. An unknown subdomain, a deleted sandbox and one of a suspended account
// answer [ErrNotFound].
func (s *Store) EdgeBrowserRoute(ctx context.Context, subdomain string) (EdgeRoute, error) {
	return scanEdgeRoute(s.pool.QueryRow(ctx, `
		SELECT s.id, s.owner_id, s.node_id, s.state, s.browser_public, true, NULL::bytea, false
		FROM sandboxes s
		WHERE s.subdomain = $1 AND s.deleted_at IS NULL AND `+walletOpenSQL, subdomain))
}
