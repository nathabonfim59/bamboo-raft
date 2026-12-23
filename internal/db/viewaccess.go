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
	// Kind is the view the ticket was issued for.
	Kind ViewKind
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

// IssueOpenTicket stores the hash of a new ticket for one view of a live
// sandbox, at the view's current epoch, and drops what is no longer needed:
// the view's tickets of older epochs, its tickets beyond the newest
// [maxOpenTickets], and every ticket issued more than a week ago. A missing,
// foreign or deleted sandbox answers [ErrNotFound].
func (s *Store) IssueOpenTicket(ctx context.Context, owner uuid.UUID, sandboxID string, kind ViewKind, ticketSHA256 []byte) error {
	if owner == uuid.Nil() {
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
			INSERT INTO view_open_tickets (ticket_sha256, owner_id, sandbox_id, kind, epoch)
			VALUES ($1, $2, $3, $4, $5)`, ticketSHA256, owner, sandboxID, string(kind), epoch); err != nil {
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
// unknown ticket, another sandbox's ticket and a deleted sandbox answer
// [ErrNotFound].
func (s *Store) EdgeOpenTicket(ctx context.Context, subdomain string, ticketSHA256 []byte) (OpenTicket, error) {
	var (
		t    OpenTicket
		kind string
	)
	err := s.pool.QueryRow(ctx, `
		SELECT t.kind, t.issued_at,
		       t.epoch = CASE t.kind WHEN 'desktop' THEN s.desktop_token_epoch ELSE s.browser_token_epoch END
		FROM view_open_tickets t JOIN sandboxes s ON s.id = t.sandbox_id
		WHERE s.subdomain = $1 AND s.deleted_at IS NULL AND t.ticket_sha256 = $2`,
		subdomain, ticketSHA256).Scan(&kind, &t.IssuedAt, &t.Current)
	if err != nil {
		return OpenTicket{}, errNoRows("edge open ticket", err)
	}
	t.Kind = ViewKind(kind)
	return t, nil
}

// EdgeBrowserRoute resolves the browser view of a sandbox by its current
// subdomain. The view is always relayed to the sandbox's loopback and is never
// hidden. An unknown subdomain and a deleted sandbox answer [ErrNotFound].
func (s *Store) EdgeBrowserRoute(ctx context.Context, subdomain string) (EdgeRoute, error) {
	return scanEdgeRoute(s.pool.QueryRow(ctx, `
		SELECT id, owner_id, node_id, state, browser_public, true, NULL::bytea, false
		FROM sandboxes
		WHERE subdomain = $1 AND deleted_at IS NULL`, subdomain))
}
