package db

// Generated sandbox subdomains: every admitted sandbox stores a stable
// three-word slug the edge later routes on. The unique live-subdomain index
// is the arbiter; generation draws uniformly from the embedded word lists
// and retries collisions, failing closed after [slugMaxTries] attempts.

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"

	"github.com/nathabonfim59/bamboo-raft/internal/db/slugwords"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// slugMaxTries caps how many candidate subdomains one operation attempts
// before it fails closed rather than claiming a taken slug.
const slugMaxTries = 8

// slugSavepoint guards the sandbox INSERT of an admission transaction so a
// subdomain collision rolls back only the failed attempt, not the locks and
// reservations the transaction already holds.
const slugSavepoint = "bbraft_subdomain"

// errSlugExhausted reports that [slugMaxTries] generated subdomains all
// collided on the live-subdomain index. It reaches the caller wrapped, as an
// internal error: the API must not pretend the sandbox was created.
var errSlugExhausted = errors.New("db: no unique generated subdomain")

// newSlug draws a subdomain of the form "adjective-adjective-noun" with two
// different adjectives, uniformly over the embedded word lists. r is the
// entropy source (crypto/rand.Reader through [Store.slugReader]); it is a
// parameter so tests can script draws. A nil r falls back to
// crypto/rand.Reader; errors from r abort the draw.
func newSlug(r io.Reader) (string, error) {
	if r == nil {
		r = rand.Reader
	}
	first, err := slugIndex(r, len(slugwords.Adjectives))
	if err != nil {
		return "", err
	}
	second, err := slugIndex(r, len(slugwords.Adjectives)-1)
	if err != nil {
		return "", err
	}
	// The second adjective comes from the remaining words, so the draw
	// terminates even when r repeats a value.
	if second >= first {
		second++
	}
	noun, err := slugIndex(r, len(slugwords.Nouns))
	if err != nil {
		return "", err
	}
	return slugwords.Adjectives[first] + "-" + slugwords.Adjectives[second] + "-" + slugwords.Nouns[noun], nil
}

// slugIndex returns a uniform index in [0, n): it draws uint16s from r and
// rejects the tail of the space that would skew the modulo.
func slugIndex(r io.Reader, n int) (int, error) {
	const space = 1 << 16
	limit := space - space%n
	for {
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, err
		}
		if v := int(binary.BigEndian.Uint16(b[:])); v < limit {
			return v % n, nil
		}
	}
}

// slugReader is the entropy source for generated subdomains.
func (s *Store) slugReader() io.Reader {
	if r := s.slugRand.Load(); r != nil {
		return *r
	}
	return rand.Reader
}

// insertSandboxSlugTx performs the sandbox INSERT of an admission path
// (create, batch create, fork) under a SAVEPOINT, so a collision on the
// live-subdomain unique index rolls back only the failed attempt and the
// surrounding transaction keeps its locks and reservations. A caller-chosen
// requested subdomain is stored once and answers [ErrSubdomainTaken] on
// collision; a nil one is generated and retried at most [slugMaxTries] times
// before failing closed. insert builds the row for one candidate; its other
// errors are wrapped with op.
func (s *Store) insertSandboxSlugTx(ctx context.Context, tx pgx.Tx, op string,
	requested *string, insert func(subdomain string) (Sandbox, error)) (Sandbox, error) {
	if _, err := tx.Exec(ctx, "SAVEPOINT "+slugSavepoint); err != nil {
		return Sandbox{}, fmtError(op+" subdomain savepoint", err)
	}
	for try := range slugMaxTries {
		subdomain := requested
		if subdomain == nil {
			slug, err := newSlug(s.slugReader())
			if err != nil {
				return Sandbox{}, fmtError(op+" subdomain", err)
			}
			subdomain = new(slug)
		}
		sbx, err := insert(*subdomain)
		switch {
		case err == nil:
			return sbx, nil
		case isUniqueViolation(err, "sandboxes_subdomain_live_uk"):
			if requested != nil {
				return Sandbox{}, ErrSubdomainTaken
			}
			if try == slugMaxTries-1 {
				return Sandbox{}, fmtError(op+" subdomain", errSlugExhausted)
			}
			if _, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+slugSavepoint); err != nil {
				return Sandbox{}, fmtError(op+" subdomain rollback", err)
			}
		default:
			return Sandbox{}, fmtError(op+" insert", err)
		}
	}
	return Sandbox{}, fmtError(op+" subdomain", errSlugExhausted)
}

// EnsureSubdomain returns the live owner-scoped sandbox's subdomain,
// generating and storing one when the row still has none (sandboxes created
// before subdomains were generated). The assignment is a single UPDATE
// guarded by `subdomain IS NULL`, so concurrent callers converge on one
// value: the loser re-reads the winner's. It is a fill-in, not a lifecycle
// move, and deliberately does not bump version. An unknown, foreign or
// deleted sandbox answers [ErrNotFound]; unique-index collisions retry with
// a fresh slug and fail closed after [slugMaxTries].
func (s *Store) EnsureSubdomain(ctx context.Context, owner uuid.UUID, sandboxID string) (string, error) {
	for range slugMaxTries {
		slug, err := newSlug(s.slugReader())
		if err != nil {
			return "", fmtError("ensure subdomain", err)
		}
		var assigned string
		err = s.pool.QueryRow(ctx, `
			UPDATE sandboxes SET subdomain = $3, updated_at = now()
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL AND subdomain IS NULL
			RETURNING subdomain`,
			sandboxID, owner, slug).Scan(&assigned)
		if err == nil {
			return assigned, nil
		}
		if isUniqueViolation(err, "sandboxes_subdomain_live_uk") {
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", fmtError("ensure subdomain assign", err)
		}
		// The UPDATE matched no row: either the sandbox does not exist for
		// this owner, or a concurrent caller already assigned a subdomain.
		var existing *string
		if err := s.pool.QueryRow(ctx, `
			SELECT subdomain FROM sandboxes
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`,
			sandboxID, owner).Scan(&existing); err != nil {
			return "", errNoRows("ensure subdomain", err)
		}
		if existing != nil {
			return *existing, nil
		}
		// A live row still without a subdomain raced a deletion or lock
		// holder; the bounded loop retries.
	}
	return "", fmtError("ensure subdomain", errSlugExhausted)
}
