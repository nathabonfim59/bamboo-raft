package db

// The desktop gate: one route per sandbox, <subdomain>-desktop.<edge
// domain>, stored on the sandbox row itself (migration 17). The store keeps
// only the SHA-256 of an access token; the API derives the token itself and
// passes its hash in, exactly like hosted ports. Writes notify
// [EdgeRoutesChannel] through the schema's triggers, so the edge needs no
// second write path.

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// DesktopSpec is what one desktop call asks to store. Every call sets all
// of it again.
type DesktopSpec struct {
	// Public removes the access gate and retires the current token.
	Public bool
	// TokenSHA256 returns the SHA-256 of the desktop's access token at
	// epoch. It is required unless Public. It may run more than once, so it
	// must be a pure function of epoch.
	TokenSHA256 func(epoch uint) []byte
}

// DesktopRoute is the persisted desktop gate of a sandbox.
type DesktopRoute struct {
	// Public routes need no token.
	Public bool
	// TokenEpoch selects the current access token.
	TokenEpoch uint
}

// errInvalidDesktopSpec rejects a spec the API should never have passed.
var errInvalidDesktopSpec = errors.New("db: invalid desktop spec")

// HostDesktop sets the desktop gate of a live sandbox and returns it.
//
// A protected desktop stores the hash of its token at the current epoch, so
// calling again keeps the same token. A public desktop stores no hash and
// moves to the next epoch, so a later protected call mints a new token.
//
// A missing, foreign or deleted sandbox answers [ErrNotFound].
func (s *Store) HostDesktop(ctx context.Context, owner uuid.UUID, sandboxID string, spec DesktopSpec) (DesktopRoute, error) {
	if owner == uuid.Nil() {
		return DesktopRoute{}, ErrNoOwner
	}
	if !spec.Public && spec.TokenSHA256 == nil {
		return DesktopRoute{}, fmt.Errorf("%w: a protected desktop needs a token hash", errInvalidDesktopSpec)
	}
	var out DesktopRoute
	err := s.runTx(ctx, "host desktop", func(ctx context.Context, tx pgx.Tx) error {
		// The sandbox row lock serializes desktop calls, so a public and a
		// protected call cannot interleave epochs, and a deletion cannot
		// slip in between.
		if err := lockHostingSandboxTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var epoch int64
		if err := tx.QueryRow(ctx,
			`SELECT desktop_token_epoch FROM sandboxes WHERE id = $1`,
			sandboxID).Scan(&epoch); err != nil {
			return fmtError("desktop read", err)
		}
		var hash []byte
		if spec.Public {
			epoch++
		} else {
			hash = spec.TokenSHA256(uint(epoch))
			if len(hash) != sha256.Size {
				return fmt.Errorf("%w: token hash length", errInvalidDesktopSpec)
			}
		}
		var storedEpoch int64
		if err := tx.QueryRow(ctx, `
			UPDATE sandboxes SET
				desktop_public = $2,
				desktop_token_sha256 = $3,
				desktop_token_epoch = $4,
				updated_at = now()
			WHERE id = $1
			RETURNING desktop_public, desktop_token_epoch`,
			sandboxID, spec.Public, hash, epoch).Scan(&out.Public, &storedEpoch); err != nil {
			return fmtError("desktop write", err)
		}
		out.TokenEpoch = uint(storedEpoch)
		return nil
	})
	if err != nil {
		return DesktopRoute{}, err
	}
	return out, nil
}
