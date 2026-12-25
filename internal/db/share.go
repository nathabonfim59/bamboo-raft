package db

// Sharing: whether the other members of an organization may use a sandbox its
// creator made.
//
// A shared sandbox that holds its creator's logins is not theirs to use yet.
// Sharing it unpins its environment and drops its own env for good (no_env), and
// marks it wipe_pending: the next start wipes the logins off the disk before
// anyone gets in, and only the node's answer that it did clears the marks
// (wipedLoginsTx).
//
// # History
//
// What is recorded while only the creator may use the sandbox is private: a
// command, its output, an event. The mark is set as the row is written and never
// cleared, so a later share does not open it. Nobody but the creator reads it.

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// ErrNotOrgSandbox means that the sandbox is a personal one: there is nobody to
// share it with.
var ErrNotOrgSandbox = errors.New("db: not an organization's sandbox")

// personUsesSandboxSQL says, for a sandbox s, that the account person (an SQL
// expression) may use it now: the level use or above of the API's access step.
// Both halves must hold: person is the sandbox's wallet or a member of it whose
// account is not suspended, AND person made the sandbox or it is shared without
// its creator's logins. For a personal sandbox that is its owner, who made it
// (created_by = owner_id); in an organization, a member who made the sandbox,
// or any such member while it is shared without the logins. The organization's
// own id passes the first half only, so a ticket issued to it opens no private
// sandbox. The organization's own suspension is [walletOpenSQL]'s, and the role
// in the organization plays no part: no role takes the use of a sandbox away.
//
// SSH keys ([sshKeyAllowedSQL]) and the tickets of the views
// ([Store.EdgeOpenTicket]) follow it. A change that narrows who may use a
// sandbox (a role that limits use, a level of its own per sandbox) must join
// this predicate, and must retire the hosted tokens of the sandboxes it narrows,
// with a trigger like those of migration 00076: what this predicate does not see
// keeps a ticket and a hosted URL working.
func personUsesSandboxSQL(person string) string {
	return `(((` + person + ` = s.owner_id OR EXISTS (
			SELECT 1 FROM org_members km JOIN accounts ka ON ka.id = km.account_id
			WHERE km.org_id = s.owner_id AND km.account_id = ` + person + ` AND ka.suspended_at IS NULL))
		AND (` + person + ` = s.created_by OR (s.visibility = 'shared' AND NOT s.holds_creator_logins))) IS TRUE)`
}

// recordsPrivateSQL says, for a sandbox s, that what is recorded of it now is
// only its creator's to read. It is [Sandbox.recordsPrivate] in SQL.
const recordsPrivateSQL = `COALESCE(s.visibility = 'private' OR (s.visibility = 'shared' AND s.holds_creator_logins), false)`

// recordsPrivate says that what is recorded of the sandbox now is only its
// creator's to read: it is an organization's, and nobody else may use it yet.
func (s Sandbox) recordsPrivate() bool {
	return s.Visibility == VisibilityPrivate || s.Visibility == VisibilityShared && s.HoldsCreatorLogins
}

// WipesLogins says that the sandbox's next start wipes the logins on its disk. A
// private sandbox keeps those of its own creator: one whose guest cannot wipe
// them starts again once it is private. The mark stays for a later share.
func (s Sandbox) WipesLogins() bool {
	return s.WipePending && (s.Visibility != VisibilityPrivate || s.ForeignLogins)
}

// ShareResult is a sandbox after [Store.ShareSandbox].
type ShareResult struct {
	Sandbox Sandbox
	// RestartRequired means that what runs in the sandbox still has its
	// creator's logins: nobody else may use it until it is stopped and resumed.
	RestartRequired bool
}

// ShareSandbox lets every member of the organization use the sandbox. One that
// holds its creator's logins loses its environment and its env for good, and
// waits for the start that wipes them. Its memory snapshot is erased. A sandbox
// that is shared already stays as it is, unless it got logins since.
// [ErrNotOrgSandbox] refuses a personal sandbox.
//
// The marks know what the server delivered, not what the creator typed in. wipe
// asks for the wipe of a sandbox without a mark, a shared one included: the others
// lose the use of it until that start, and their SSH keys with it. Its environment
// passes no logins, so it stays.
func (s *Store) ShareSandbox(ctx context.Context, owner uuid.UUID, sandboxID string, wipe bool) (ShareResult, error) {
	var out ShareResult
	err := s.runTx(ctx, "share sandbox", func(ctx context.Context, tx pgx.Tx) error {
		sbx, err := lockOrgSandboxTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		out = ShareResult{Sandbox: sbx}
		marked := sbx.HoldsCreatorLogins || sbx.WipePending
		logins := marked || wipe
		if sbx.Visibility == VisibilityShared && !logins {
			return nil
		}
		// A shared sandbox can have its mark from an earlier call with wipe.
		unpin := marked
		if marked && sbx.Visibility == VisibilityShared {
			if unpin, err = deliversLoginsTx(ctx, tx, sbx); err != nil {
				return err
			}
		}
		if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfSandbox(owner, sandboxID), MemoryRefusedSharing); err != nil {
			return err
		}
		// A start that is under way may have delivered some of the logins after
		// its wipe: it does not count as the one that wiped them.
		out.Sandbox, err = scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET visibility = 'shared', made_private = false,
				no_env = no_env OR $3,
				environment_version_id = CASE WHEN $3 THEN NULL ELSE environment_version_id END,
				env_sealed = CASE WHEN $3 THEN NULL ELSE env_sealed END,
				holds_creator_logins = $2, wipe_pending = $2,
				logins_wipe_start = NULL, updated_at = now()
			WHERE id = $1 RETURNING `+sandboxCols, sandboxID, logins, unpin))
		if err != nil {
			return fmtError("share sandbox", err)
		}
		switch sbx.State {
		case StateArchived, StateArchiving, StateError:
		default:
			out.RestartRequired = logins
			if sbx.Visibility == VisibilityShared && !sbx.HoldsCreatorLogins {
				// The others could use it until now, and may have a key in it.
				if err := enqueueAccessJobTx(ctx, tx, owner, sandboxID); err != nil {
					return err
				}
			}
		}
		return dropProcessSampleTx(ctx, tx, sandboxID)
	})
	if err != nil {
		return ShareResult{}, err
	}
	return out, nil
}

// deliversLoginsTx reports whether a start of the locked sandbox would put logins
// of its creator in it again: a variable of its own, or its environment.
func deliversLoginsTx(ctx context.Context, tx pgx.Tx, sbx Sandbox) (bool, error) {
	var own bool
	if err := tx.QueryRow(ctx, `SELECT env_sealed IS NOT NULL FROM sandboxes WHERE id = $1`, sbx.ID).Scan(&own); err != nil {
		return false, fmtError("read the variables of a shared sandbox", err)
	}
	if own {
		return true, nil
	}
	return versionHoldsLogins(ctx, tx, sbx.CreatedBy, sbx.EnvironmentVersionID)
}

// UnshareSandbox makes the sandbox its creator's alone again. The SSH keys of
// everybody else leave it, at once when it runs and before it opens when it
// starts, and its memory snapshot is erased. What still runs is recorded as
// private from its beginning, because the rest of its output is. A private
// sandbox stays as it is. [ErrNotOrgSandbox] refuses a personal sandbox.
func (s *Store) UnshareSandbox(ctx context.Context, owner uuid.UUID, sandboxID string) (Sandbox, error) {
	var out Sandbox
	err := s.runTx(ctx, "unshare sandbox", func(ctx context.Context, tx pgx.Tx) error {
		sbx, err := lockOrgSandboxTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		out = sbx
		if sbx.Visibility == VisibilityPrivate {
			return nil
		}
		if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfSandbox(owner, sandboxID), MemoryRefusedSharing); err != nil {
			return err
		}
		out, err = scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET visibility = 'private', made_private = true, updated_at = now()
			WHERE id = $1 RETURNING `+sandboxCols, sandboxID))
		if err != nil {
			return fmtError("unshare sandbox", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE command_records SET private = true
			WHERE sandbox_id = $1 AND owner_id = $2 AND status IN ('starting', 'running') AND NOT private`,
			sandboxID, owner); err != nil {
			return fmtError("mark running commands private", err)
		}
		return enqueueAccessJobTx(ctx, tx, owner, sandboxID)
	})
	if err != nil {
		return Sandbox{}, err
	}
	return out, nil
}

// lockOrgSandboxTx locks a sandbox to change who may use it.
func lockOrgSandboxTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (Sandbox, error) {
	if owner == uuid.Nil() {
		return Sandbox{}, ErrNoOwner
	}
	sbx, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID)
	if err != nil {
		return Sandbox{}, err
	}
	if sbx.Visibility == "" {
		return Sandbox{}, ErrNotOrgSandbox
	}
	return sbx, nil
}

// dropProcessSampleTx deletes the last process sample of a sandbox that other
// people may use from now on: its command lines are from before.
func dropProcessSampleTx(ctx context.Context, tx pgx.Tx, sandboxID string) error {
	if _, err := tx.Exec(ctx, `DELETE FROM process_samples WHERE sandbox_id = $1`, sandboxID); err != nil {
		return fmtError("drop process sample", err)
	}
	return nil
}
