package db

// The install admin's view of the accounts: who is an admin, new accounts and
// suspension.

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/auth"
)

// ErrInstallAdminSuspend refuses to suspend an install admin: the admin list of
// the server's configuration says who they are.
var ErrInstallAdminSuspend = errors.New("db: an install admin cannot be suspended")

// AccountInfo is one account as an install admin sees it.
type AccountInfo struct {
	ID   uuid.UUID
	Name string
	// Kind is [AccountKindPersonal] or [AccountKindOrg].
	Kind         string
	SuspendedAt  *time.Time
	InstallAdmin bool
	CreatedAt    time.Time
}

const accountInfoCols = `id, name, kind, suspended_at, install_admin, created_at`

// listedAccount leaves out a deleted org, which is one with no member.
const listedAccount = `(kind = 'personal' OR EXISTS (SELECT 1 FROM org_members m WHERE m.org_id = accounts.id))`

func scanAccountInfo(row scanner) (AccountInfo, error) {
	var a AccountInfo
	err := row.Scan(&a.ID, &a.Name, &a.Kind, &a.SuspendedAt, &a.InstallAdmin, &a.CreatedAt)
	return a, err
}

// SyncInstallAdmins makes the personal accounts named in names the install
// admins, and every other account none. It returns the names that no personal
// account has; no account is made for them.
func (s *Store) SyncInstallAdmins(ctx context.Context, names []string) (unknown []string, err error) {
	if names == nil {
		names = []string{}
	}
	err = s.runTx(ctx, "sync install admins", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE accounts SET install_admin = (name = ANY($1::text[])), updated_at = now()
			WHERE kind = 'personal' AND install_admin IS DISTINCT FROM (name = ANY($1::text[]))`, names); err != nil {
			return fmtError("set install admins", err)
		}
		rows, err := tx.Query(ctx, `SELECT name FROM accounts WHERE kind = 'personal' AND install_admin`)
		if err != nil {
			return fmtError("read install admins", err)
		}
		admins, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmtError("read install admins", err)
		}
		unknown = slices.DeleteFunc(slices.Clone(names), func(name string) bool { return slices.Contains(admins, name) })
		return nil
	})
	if err != nil {
		return nil, err
	}
	return unknown, nil
}

// CreateAccountWithKey makes a personal account and its first key, a key with
// every action, and returns the key's secret, which starts with prefix and is
// never returned again. The name follows the rules of an org's name
// ([ErrInvalidOrgName]) and is new among people ([ErrConflict]).
func (s *Store) CreateAccountWithKey(ctx context.Context, name, prefix string) (AccountInfo, APIKey, string, error) {
	name, err := NormalizeOrgName(name)
	if err != nil {
		return AccountInfo{}, APIKey{}, "", err
	}
	var (
		account AccountInfo
		key     APIKey
		secret  string
	)
	err = s.runTx(ctx, "create account", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		account, err = scanAccountInfo(tx.QueryRow(ctx, `
			INSERT INTO accounts (id, name) VALUES ($1, $2)
			ON CONFLICT (name) WHERE kind = 'personal' DO NOTHING
			RETURNING `+accountInfoCols, uuid.NewV7(), name))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return fmtError("insert account", err)
		}
		key, secret, err = insertAPIKey(ctx, tx, account.ID, NewAPIKey{
			Name: "first key", Prefix: prefix, Actions: []string{auth.ActionAll},
		})
		return err
	})
	if err != nil {
		return AccountInfo{}, APIKey{}, "", err
	}
	return account, key, secret, nil
}

// Accounts lists every account, people and orgs, by name and id. A deleted org
// is not listed.
func (s *Store) Accounts(ctx context.Context) ([]AccountInfo, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+accountInfoCols+` FROM accounts WHERE `+listedAccount+`
		ORDER BY lower(name), id`)
	if err != nil {
		return nil, fmtError("list accounts", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AccountInfo, error) { return scanAccountInfo(row) })
	if err != nil {
		return nil, fmtError("list accounts", err)
	}
	return out, nil
}

// FindAccount returns the account ref names: a person's or an org's id, an org's
// wire id, or a person's name. [ErrNotFound] means there is none.
func (s *Store) FindAccount(ctx context.Context, ref string) (AccountInfo, error) {
	id, ok := ParseOrgWireID(ref)
	if !ok {
		id, _ = uuid.Parse(ref) // a name is not a uuid and matches no id
	}
	a, err := scanAccountInfo(s.pool.QueryRow(ctx, `SELECT `+accountInfoCols+` FROM accounts
		WHERE `+listedAccount+` AND (id = $1 OR kind = 'personal' AND name = $2)
		ORDER BY id = $1 DESC LIMIT 1`, id, ref))
	if err != nil {
		return AccountInfo{}, errNoRows("find account", err)
	}
	return a, nil
}

// SetSuspended suspends the account id, a person or an org, or lifts its
// suspension, and returns it. An install admin is not suspended
// ([ErrInstallAdminSuspend]).
//
// The network ways into the account's sandboxes follow. The edge refuses their
// hosted ports, views and tickets from the commit on (walletOpenSQL), and its
// caches hear of it here. The raw ports of the running ones are taken back, or
// given again, by a [JobAccess] each; the rows of raw_ports stay, and are what is
// published again. The same job closes the SSH ingress of the running ones, or
// opens it again, on a node that can; a stopped one gets it at its next start.
// A suspended person's SSH keys also leave the sandboxes of organizations
// (ssh_keys.go), and lifting the suspension does not put back one that has
// left.
func (s *Store) SetSuspended(ctx context.Context, id uuid.UUID, suspended bool) (AccountInfo, error) {
	var out AccountInfo
	err := s.runTx(ctx, "set suspension", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		out, err = scanAccountInfo(tx.QueryRow(ctx, `UPDATE accounts
			SET suspended_at = CASE WHEN $2 THEN COALESCE(suspended_at, now()) END, updated_at = now()
			WHERE id = $1 AND NOT ($2 AND install_admin)
			RETURNING `+accountInfoCols, id, suspended))
		if errors.Is(err, pgx.ErrNoRows) {
			var admin bool
			if err := tx.QueryRow(ctx, `SELECT install_admin FROM accounts WHERE id = $1`, id).Scan(&admin); err != nil {
				return errNoRows("read account to suspend", err)
			}
			return ErrInstallAdminSuspend
		}
		if err != nil {
			return fmtError("set suspension", err)
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify($2, subdomain) FROM sandboxes
			WHERE owner_id = $1 AND deleted_at IS NULL AND subdomain IS NOT NULL`, id, EdgeRoutesChannel); err != nil {
			return fmtError("announce suspension to the edge", err)
		}
		return enqueueAccessJobsTx(ctx, tx, `s.owner_id = $1 OR EXISTS (
			SELECT 1 FROM sandbox_ssh_keys mine WHERE mine.sandbox_id = s.id AND mine.added_by = $1)
			AND `+sshKeysDueSQL()+` OR EXISTS (
			SELECT 1 FROM sandbox_tunnels mine WHERE mine.sandbox_id = s.id AND mine.added_by = $1)
			AND `+tunnelsDueSQL(), id)
	})
	if err != nil {
		return AccountInfo{}, err
	}
	return out, nil
}

// AccountSuspended reports whether the account id is suspended. An unknown
// account is not.
func (s *Store) AccountSuspended(ctx context.Context, id uuid.UUID) (bool, error) {
	var suspended bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM accounts WHERE id = $1 AND suspended_at IS NOT NULL)`, id).Scan(&suspended)
	if err != nil {
		return false, fmtError("read suspension", err)
	}
	return suspended, nil
}
