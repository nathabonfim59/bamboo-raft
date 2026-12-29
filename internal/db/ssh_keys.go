package db

// Who added which SSH key to which sandbox, and whose keys must go.
//
// A key gives its person a shell for as long as it is in the guest, so it may
// only be there while the person may use the sandbox (sshKeyAllowedSQL). Which
// keys are due to be removed is computed from that rule at the moment of asking
// and never stored: whatever ends somebody's use of a sandbox makes their keys
// due by itself. The writers that can end it (a member removed, a person
// suspended, an unshare, logins that arrive in a shared sandbox) queue a
// [JobAccess] so that a running sandbox loses the key at once. One that is
// stopped loses it at its next start, before anyone gets in.
//
// # No key without a row
//
// [Store.BeginSSHKey] commits the row before the key is sent to the node, under
// locks that a removal of the person waits for. The call can still reach the
// guest until the row's add_deadline, so a removal that was planned before that
// time does not close the row: another one follows. [Store.SetSandboxSSHAccess]
// ends the wait when the call has answered, and asks for the removal itself when
// the person lost the use of the sandbox meanwhile.
//
// # Port forwarding
//
// A row's forwarding says that the key's line may allow port forwarding. It is
// true from before the call until the guest has said that the line refuses it,
// and again when an older disk comes back. Such a key is due as well when its
// person may not forward ports (policies.go), but not while its call may
// still be on its way.
//
// # Copies
//
// A disk carries its keys. A restored disk opens the closed rows of its sandbox
// again (reopenSSHKeysTx), and a sandbox made from a copy gets the rows of the
// copy (copySSHKeysTx).
//
// Keys from before migration 00075 have no row and are not found here, and so is
// a key that somebody writes into the guest by other means.
//
// # Locks
//
// Account rows, the membership, then the sandbox: the order of every admission.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// sshKeyAddWindow is how long after the row is written a call that adds the key
// may still reach the guest. It is longer than the API's timeout of that call.
const sshKeyAddWindow = 90 * time.Second

// ErrSSHKeyRefused means that the person may not have a key in the sandbox, or
// lost the use of it while the key was being added. The key does not stay.
var ErrSSHKeyRefused = errors.New("db: the person may not use the sandbox")

// ErrSSHForwardingNotDenied means that the person may not forward ports, and that
// the key's line in the guest allows it: the guest is too old to refuse it, or
// the policy changed while the key was on its way. The key does not stay.
var ErrSSHForwardingNotDenied = errors.New("db: the ssh key would allow port forwarding, which is denied")

// SSHKeyAdd names one key of one person in one sandbox. Owner is the sandbox's
// wallet, Fingerprint the key's SHA256 as ssh-keygen -l prints it.
type SSHKeyAdd struct {
	Owner       uuid.UUID
	SandboxID   string
	Person      uuid.UUID
	Fingerprint string
}

// SSHKeyClaim is a key that is on its way to the guest.
type SSHKeyClaim struct {
	SSHKeyAdd
	deadline time.Time
	// alone is false while an earlier call for the same key may be on its way
	// too: then the deadline stays.
	alone bool
	// DenyForwarding says that the key's line has to refuse port forwarding.
	DenyForwarding bool
}

// sshKeyAllowedSQL says, for a sandbox s and a key row, that the person who added
// the key may have it there: the owner of a personal sandbox, and in an
// organization a member who is not suspended and made the sandbox or may use it.
func sshKeyAllowedSQL(key string) string {
	return personUsesSandboxSQL(key + ".added_by")
}

// sshKeyDueSQL says, for a sandbox s and a key row k, that the key must leave the
// guest: its person may not have it, and nobody who may added the same key, or
// its line may allow port forwarding, which its person may not use.
func sshKeyDueSQL() string {
	return `(k.removed_at IS NULL AND (NOT ` + sshKeyAllowedSQL("k") + ` AND NOT EXISTS (
		SELECT 1 FROM sandbox_ssh_keys o
		WHERE o.sandbox_id = k.sandbox_id AND o.fingerprint = k.fingerprint AND o.removed_at IS NULL
		  AND ` + sshKeyAllowedSQL("o") + `)
		OR k.forwarding AND k.add_deadline <= clock_timestamp() AND NOT ` + policyAllowedSQL(PolicySSHForwarding, "k.added_by") + `))`
}

// sshKeysDueSQL says that a sandbox s has a key that must leave it.
func sshKeysDueSQL() string {
	return `EXISTS (SELECT 1 FROM sandbox_ssh_keys k WHERE k.sandbox_id = s.id AND ` + sshKeyDueSQL() + `)`
}

// BeginSSHKey records that a person is about to add a key to a sandbox. Call it
// before the node is asked, and give the claim to [Store.SetSandboxSSHAccess]
// after. [ErrSSHKeyRefused] means that the person may not have one there, and
// [ErrNotFound] that there is no such sandbox: nothing is recorded then.
func (s *Store) BeginSSHKey(ctx context.Context, add SSHKeyAdd) (SSHKeyClaim, error) {
	if add.Owner == uuid.Nil() || add.Person == uuid.Nil() {
		return SSHKeyClaim{}, ErrNoOwner
	}
	claim := SSHKeyClaim{SSHKeyAdd: add}
	err := s.runTx(ctx, "begin ssh key", func(ctx context.Context, tx pgx.Tx) error {
		// What takes the use of the sandbox away waits for this row, and then
		// finds it: a suspension the person's account, a removal the membership,
		// an unshare the sandbox.
		if err := lockOrgForUseTx(ctx, tx, add.Owner); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM accounts WHERE id = $1 FOR SHARE`, add.Person); err != nil {
			return fmtError("lock the person of an ssh key", err)
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM org_members WHERE org_id = $1 AND account_id = $2 FOR KEY SHARE`,
			add.Owner, add.Person); err != nil {
			return fmtError("lock the membership of an ssh key", err)
		}
		if _, err := sandboxRowForUpdateTx(ctx, tx, add.Owner, add.SandboxID); err != nil {
			return err
		}
		claim.alone = true
		err := tx.QueryRow(ctx, `
			SELECT add_deadline <= clock_timestamp() FROM sandbox_ssh_keys
			WHERE sandbox_id = $1 AND added_by = $2 AND fingerprint = $3`,
			add.SandboxID, add.Person, add.Fingerprint).Scan(&claim.alone)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmtError("read ssh key", err)
		}
		if err := tx.QueryRow(ctx, `SELECT NOT `+policyAllowedSQL(PolicySSHForwarding, "$2::uuid")+` FROM sandboxes s WHERE s.id = $1`,
			add.SandboxID, add.Person).Scan(&claim.DenyForwarding); err != nil {
			return fmtError("read ssh forwarding", err)
		}
		// A line that refuses forwarding already goes on refusing it when this
		// call asks for the same.
		if err := tx.QueryRow(ctx, `
			INSERT INTO sandbox_ssh_keys AS k (sandbox_id, owner_id, added_by, fingerprint, add_deadline)
			VALUES ($1, $2, $3, $4, clock_timestamp() + make_interval(secs => $5::float8))
			ON CONFLICT (sandbox_id, added_by, fingerprint) DO UPDATE
				SET removed_at = NULL, add_deadline = EXCLUDED.add_deadline,
					forwarding = k.forwarding OR k.removed_at IS NOT NULL OR NOT $6
			RETURNING add_deadline`,
			add.SandboxID, add.Owner, add.Person, add.Fingerprint, secondsOf(sshKeyAddWindow),
			claim.DenyForwarding).Scan(&claim.deadline); err != nil {
			return fmtError("record ssh key", err)
		}
		allowed, err := sshKeyAllowedTx(ctx, tx, add)
		if err != nil {
			return err
		}
		if !allowed {
			return ErrSSHKeyRefused
		}
		return nil
	})
	if err != nil {
		return SSHKeyClaim{}, err
	}
	return claim, nil
}

// sshKeyAllowedTx applies sshKeyAllowedSQL to one recorded key.
func sshKeyAllowedTx(ctx context.Context, tx pgx.Tx, add SSHKeyAdd) (bool, error) {
	var allowed bool
	if err := tx.QueryRow(ctx, `
		SELECT `+sshKeyAllowedSQL("k")+` FROM sandbox_ssh_keys k JOIN sandboxes s ON s.id = k.sandbox_id
		WHERE k.sandbox_id = $1 AND k.added_by = $2 AND k.fingerprint = $3`,
		add.SandboxID, add.Person, add.Fingerprint).Scan(&allowed); err != nil {
		return false, fmtError("read who may have an ssh key", err)
	}
	return allowed, nil
}

// endSSHKeyTx ends the wait for the call that added the key: it has answered, and
// forwardingDenied is what the guest said of the key's line. It returns nil when
// the person may still have the key as it is there; otherwise the job that
// removes it is queued and refused is [ErrSSHKeyRefused] or
// [ErrSSHForwardingNotDenied]. The caller has locked the sandbox sbx.
func endSSHKeyTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, claim SSHKeyClaim, forwardingDenied bool) (refused, err error) {
	if claim.alone {
		if _, err := tx.Exec(ctx, `
			UPDATE sandbox_ssh_keys SET add_deadline = LEAST(add_deadline, clock_timestamp())
			WHERE sandbox_id = $1 AND added_by = $2 AND fingerprint = $3 AND add_deadline = $4 AND removed_at IS NULL`,
			claim.SandboxID, claim.Person, claim.Fingerprint, claim.deadline); err != nil {
			return nil, fmtError("end adding an ssh key", err)
		}
	}
	var mayForward bool
	if err := tx.QueryRow(ctx, `
		UPDATE sandbox_ssh_keys k SET forwarding = NOT $4 FROM sandboxes s
		WHERE s.id = k.sandbox_id AND k.sandbox_id = $1 AND k.added_by = $2 AND k.fingerprint = $3
		RETURNING `+policyAllowedSQL(PolicySSHForwarding, "k.added_by"),
		claim.SandboxID, claim.Person, claim.Fingerprint, forwardingDenied).Scan(&mayForward); err != nil {
		return nil, fmtError("record an ssh key's forwarding", err)
	}
	allowed, err := sshKeyAllowedTx(ctx, tx, claim.SSHKeyAdd)
	switch {
	case err != nil:
		return nil, err
	case !allowed:
		refused = ErrSSHKeyRefused
	case !mayForward && !forwardingDenied:
		refused = ErrSSHForwardingNotDenied
	default:
		return nil, nil
	}
	return refused, enqueueAccessJobTx(ctx, tx, sbx.OwnerID, sbx.ID)
}

// SSHKeyRemoval is what must leave a sandbox's guest, as read at one moment.
type SSHKeyRemoval struct {
	Fingerprints []string
	plannedAt    time.Time
}

// DueSSHKeys returns the keys that must leave the sandbox's guest now.
func (s *Store) DueSSHKeys(ctx context.Context, owner uuid.UUID, sandboxID string) (SSHKeyRemoval, error) {
	var out SSHKeyRemoval
	if err := s.pool.QueryRow(ctx, `
		SELECT clock_timestamp(), COALESCE(array_agg(DISTINCT k.fingerprint) FILTER (WHERE k.fingerprint IS NOT NULL), '{}')
		FROM sandboxes s LEFT JOIN sandbox_ssh_keys k ON k.sandbox_id = s.id AND `+sshKeyDueSQL()+`
		WHERE s.id = $1 AND s.owner_id = $2`, sandboxID, owner).Scan(&out.plannedAt, &out.Fingerprints); err != nil {
		return SSHKeyRemoval{}, fmtError("read due ssh keys", err)
	}
	return out, nil
}

// SSHKeysRemoved records that the keys of r are not in the guest any more, or,
// with all, that no key is. A key whose call could still arrive after r was read
// stays due.
func (s *Store) SSHKeysRemoved(ctx context.Context, owner uuid.UUID, sandboxID string, r SSHKeyRemoval, all bool) error {
	if _, err := s.pool.Exec(ctx, `
		UPDATE sandbox_ssh_keys SET removed_at = clock_timestamp()
		WHERE sandbox_id = $1 AND owner_id = $2 AND removed_at IS NULL AND add_deadline <= $3
		  AND ($4 OR fingerprint = ANY ($5::text[]))`,
		sandboxID, owner, r.plannedAt, all, r.Fingerprints); err != nil {
		return fmtError("record removed ssh keys", err)
	}
	return nil
}

// reopenSSHKeysTx opens the closed key rows of a sandbox that gets an older disk
// back: any of the keys can be on it, with a line that allows forwarding.
func reopenSSHKeysTx(ctx context.Context, tx pgx.Tx, sandboxID string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE sandbox_ssh_keys SET removed_at = NULL, forwarding = true WHERE sandbox_id = $1`, sandboxID); err != nil {
		return fmtError("reopen ssh keys", err)
	}
	return nil
}

// saveSSHKeysTx records every key that was ever added to the sandbox as one that
// can be on the disk of a saved snapshot of it.
func saveSSHKeysTx(ctx context.Context, tx pgx.Tx, sandboxID string, snapshot uuid.UUID) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO saved_snapshot_ssh_keys (saved_snapshot_id, owner_id, added_by, fingerprint)
		SELECT $2, owner_id, added_by, fingerprint FROM sandbox_ssh_keys WHERE sandbox_id = $1
		ON CONFLICT DO NOTHING`, sandboxID, snapshot); err != nil {
		return fmtError("record a saved snapshot's ssh keys", err)
	}
	return nil
}

// copySSHKeysTx records on a new sandbox of owner the keys that the copy it
// starts from can hold: those of the generation's sandbox and of the saved
// snapshot, whichever it is made from.
func copySSHKeysTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, generation, saved *uuid.UUID) error {
	if generation == nil && saved == nil {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO sandbox_ssh_keys (sandbox_id, owner_id, added_by, fingerprint, add_deadline)
		SELECT $1, $2, k.added_by, k.fingerprint, now() FROM (
			SELECT added_by, fingerprint FROM sandbox_ssh_keys
			WHERE sandbox_id = (SELECT g.sandbox_id FROM snapshots g WHERE g.id = $3::uuid)
			UNION
			SELECT added_by, fingerprint FROM saved_snapshot_ssh_keys WHERE saved_snapshot_id = $4::uuid) k
		ON CONFLICT DO NOTHING`, sandboxID, owner, generation, saved); err != nil {
		return fmtError("copy ssh keys", err)
	}
	return nil
}

// enqueueAccessJobTx queues one [JobAccess] for a sandbox. It is not left out
// while another is queued or running: that one may have read the rows already.
func enqueueAccessJobTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	_, err := enqueueJobTx(ctx, tx, JobInput{Kind: JobAccess, OwnerID: owner, SandboxID: &sandboxID})
	return err
}

// enqueueAccessJobsTx queues a [JobAccess] for each sandbox s of the condition
// that may have a VM. account is the condition's $1. A stopped one needs none:
// its next start does the same work.
func enqueueAccessJobsTx(ctx context.Context, tx pgx.Tx, condition string, account uuid.UUID) error {
	rows, err := tx.Query(ctx, `
		SELECT s.id, s.owner_id FROM sandboxes s
		WHERE s.deleted_at IS NULL AND s.state NOT IN ('archived', 'error') AND (`+condition+`)
		ORDER BY s.id`, account)
	if err != nil {
		return fmtError("list sandboxes whose access changed", err)
	}
	type sandbox struct {
		ID      string
		OwnerID uuid.UUID
	}
	changed, err := pgx.CollectRows(rows, pgx.RowToStructByPos[sandbox])
	if err != nil {
		return fmtError("list sandboxes whose access changed", err)
	}
	for _, sbx := range changed {
		if err := enqueueAccessJobTx(ctx, tx, sbx.OwnerID, sbx.ID); err != nil {
			return err
		}
	}
	return nil
}

// AccessDue lists the running sandboxes of a node whose guest or publications
// are not what they should be: a key or a quick tunnel that must go, a raw port that is published
// for a suspended account, or one that is not published for any other, and an
// SSH ingress that is open for a suspended account or closed for any other.
// rawPorts and sshIngress say whether the node has raw ports and SetSSHIngress
// at all; closed are the sandboxes whose VM the node lists with its SSH ingress
// closed.
func (s *Store) AccessDue(ctx context.Context, nodeID string, rawPorts, sshIngress bool, closed []string) ([]Sandbox, error) {
	if closed == nil {
		closed = []string{} // ANY of an empty array, never of NULL
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+sandboxCols+` FROM sandboxes s
		WHERE s.node_id = $1 AND s.deleted_at IS NULL AND s.state IN ('ready', 'idle', 'running') AND (
			`+sshKeysDueSQL()+` OR `+tunnelsDueSQL()+`
			OR $2 AND EXISTS (SELECT 1 FROM raw_ports r
				WHERE r.sandbox_id = s.id AND (r.host IS NOT NULL) <> (`+walletOpenSQL+`))
			OR $3 AND (s.id = ANY($4::text[])) = (`+walletOpenSQL+`))
		ORDER BY s.id`, nodeID, rawPorts, sshIngress, closed)
	if err != nil {
		return nil, fmtError("list due access", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Sandbox, error) { return scanSandbox(row) })
	if err != nil {
		return nil, fmtError("list due access", err)
	}
	return out, nil
}
