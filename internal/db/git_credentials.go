package db

// Git credentials: the token a sandbox's git asks the server for, one per
// account and host. The token is sealed with the install data key under an AAD
// that binds the field, the owner, the credential's id and the host
// ([credentialAAD]), so a sealed token copied to another credential, host or
// owner does not open. Listing never returns it; one method decrypts it, for
// the git-credential route only.
//
// Writes and deletes take the account's environments lock (L1, see the header of
// environments.go): the id that is part of the AAD must be read and used under
// one lock, and a credential is written rarely.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// fieldGitToken is the field name of a sealed git token (part of the AAD).
const fieldGitToken = "git_token"

// GitCredential is a git credential without its token.
type GitCredential struct {
	ID       uuid.UUID
	OwnerID  uuid.UUID
	Host     string
	Username string
	// CreatedAt is when the credential was first put, UpdatedAt when its user
	// name or token last changed.
	CreatedAt time.Time
	UpdatedAt time.Time
}

// credentialAAD binds a sealed token to its field, owner, credential and host.
func credentialAAD(field string, owner, credential uuid.UUID, host string) []byte {
	return fmt.Appendf(nil, `{"credential":%q,"field":%q,"host":%q,"owner":%q}`,
		credential.String(), field, host, owner.String())
}

const gitCredentialColumns = `id, owner_id, host, username, created_at, updated_at`

func scanGitCredential(row scanner) (GitCredential, error) {
	var c GitCredential
	err := row.Scan(&c.ID, &c.OwnerID, &c.Host, &c.Username, &c.CreatedAt, &c.UpdatedAt)
	return c, err
}

// PutGitCredential stores the token for a host of the account, replacing the one
// it has. host is checked and brought to its canonical form
// ([environments.CanonicalHost]: host[:port], lower case, :443 dropped), the user
// name and token with [environments.ValidateGitUsername] and
// [environments.ValidateGitToken]; their errors are returned as they are and
// never quote the input.
func (s *Store) PutGitCredential(ctx context.Context, owner uuid.UUID, host, username, token string) (GitCredential, error) {
	host, err := environments.CanonicalHost(host)
	if err != nil {
		return GitCredential{}, err
	}
	if err := environments.ValidateGitUsername(username); err != nil {
		return GitCredential{}, err
	}
	if err := environments.ValidateGitToken(token); err != nil {
		return GitCredential{}, err
	}
	if s.env.gcm == nil {
		return GitCredential{}, errStoreNotMigrated
	}
	var out GitCredential
	err = s.runTx(ctx, "put git credential", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockEnvironmentsTx(ctx, tx, owner); err != nil {
			return err
		}
		var id uuid.UUID
		exists := true
		if err := tx.QueryRow(ctx, `SELECT id FROM git_credentials WHERE owner_id = $1 AND host = $2`, owner, host).Scan(&id); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return fmtError("read git credential", err)
			}
			id, exists = uuid.NewV7(), false
		}
		sealed, err := s.env.seal([]byte(token), credentialAAD(fieldGitToken, owner, id, host))
		if err != nil {
			return fmt.Errorf("db: seal git token: %w", err)
		}
		// The times are taken now, after the account's lock, not at the start of the
		// transaction (now()), which is before the wait for the lock: of two saves
		// at once the one that commits last, so the token that is stored, must have
		// the later updated_at, because the repository sync orders credentials by
		// it. A new row has one time for both columns.
		if exists {
			out, err = scanGitCredential(tx.QueryRow(ctx, `
				UPDATE git_credentials SET username = $2, token_sealed = $3,
				  updated_at = greatest(clock_timestamp(), updated_at + interval '1 microsecond')
				WHERE id = $1 RETURNING `+gitCredentialColumns, id, username, sealed))
		} else {
			out, err = scanGitCredential(tx.QueryRow(ctx, `
				WITH t AS (SELECT clock_timestamp() AS at)
				INSERT INTO git_credentials (id, owner_id, host, username, token_sealed, created_at, updated_at)
				SELECT $1::uuid, $2::uuid, $3::text, $4::text, $5::bytea, t.at, t.at FROM t
				RETURNING `+gitCredentialColumns, id, owner, host, username, sealed))
		}
		if err != nil {
			return fmtError("write git credential", err)
		}
		return nil
	})
	return out, err
}

// GitCredentials lists the account's git credentials by host, without their tokens.
func (s *Store) GitCredentials(ctx context.Context, owner uuid.UUID) ([]GitCredential, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+gitCredentialColumns+` FROM git_credentials
		WHERE owner_id = $1 ORDER BY host`, owner)
	if err != nil {
		return nil, fmtError("list git credentials", err)
	}
	defer rows.Close()
	var out []GitCredential
	for rows.Next() {
		c, err := scanGitCredential(rows)
		if err != nil {
			return nil, fmtError("scan git credential", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list git credentials", err)
	}
	return out, nil
}

// DeleteGitCredential removes a credential of the account; [ErrNotFound] when it
// does not exist or belongs to another account.
func (s *Store) DeleteGitCredential(ctx context.Context, owner, id uuid.UUID) error {
	return s.runTx(ctx, "delete git credential", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockEnvironmentsTx(ctx, tx, owner); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM git_credentials WHERE id = $1 AND owner_id = $2`, id, owner)
		if err != nil {
			return fmtError("delete git credential", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		// A guest that had git access may hold the token in its RAM.
		_, err = s.eraseMemoryTx(ctx, tx, MemoryOfOwnerWithGitAccess(owner), MemoryRefusedGitCredentialDeleted)
		return err
	})
}

// GitCredentialForHost returns the account's credential for a host (any spelling
// [environments.CanonicalHost] accepts) and its decrypted token. TWO CALLERS MAY
// USE IT, AND NOTHING ELSE: the git-credential route of a sandbox, after it has
// checked that the sandbox's environment passes git access, that noEnv is off and
// that the host is the one the sandbox asked for; and the repository listing's
// sync, which sends the token of the github.com credential to the host's API and
// nowhere else. The credential's id and updatedAt tell a caller that the token
// was replaced. [ErrNotFound] when there is none; a token that does not open
// fails closed with the fixed error of the sealing code.
func (s *Store) GitCredentialForHost(ctx context.Context, owner uuid.UUID, host string) (GitCredential, string, error) {
	host, err := environments.CanonicalHost(host)
	if err != nil {
		return GitCredential{}, "", err
	}
	if s.env.gcm == nil {
		return GitCredential{}, "", errStoreNotMigrated
	}
	var (
		c      GitCredential
		sealed []byte
	)
	if err := s.pool.QueryRow(ctx, `SELECT `+gitCredentialColumns+`, token_sealed FROM git_credentials
		WHERE owner_id = $1 AND host = $2`, owner, host).
		Scan(&c.ID, &c.OwnerID, &c.Host, &c.Username, &c.CreatedAt, &c.UpdatedAt, &sealed); err != nil {
		return GitCredential{}, "", errNoRows("read git credential", err)
	}
	plain, err := s.env.open(sealed, credentialAAD(fieldGitToken, owner, c.ID, host))
	if err != nil {
		return GitCredential{}, "", fmt.Errorf("db: open git token: %w", err)
	}
	return c, string(plain), nil
}
