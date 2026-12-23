package db

// AI credential profiles (migrations 00048 and 00049): named sets of API keys
// and custom APIs per account. A credential (an API key id of
// internal/credprofiles) has one or more accounts, exactly one active; a switch
// of the active account reaches every sandbox that uses the profile.
//
// # What is sealed, and how
//
// A key and a custom API value are sealed with the install data key. The AAD of
// a key binds the field (ai_credential), the owner, the profile, the credential
// and the account; the AAD of a custom API binds the field (custom_api), the
// owner, the profile, the row and the name. A sealed value copied to another
// row, profile, credential or owner does not open. Lists, errors and logs never
// carry a value; the one method that opens them is [Store.CredentialSecrets].
//
// # Locks
//
// Every write takes the owner's profiles lock (P): pg_advisory_xact_lock of
// hashtextextended(current_schema() || ':credprofiles:' || owner), after
// [setLockTimeoutTx]. P serializes everything that changes which profiles an
// account has, which one is the default, and the accounts and custom APIs of
// every profile, so "one default" and "one active account" hold by the lock and
// the partial unique indexes are the backstop. The first use of an account
// makes its default profile under P. A write that changes what a profile
// delivers queues its re-delivery in the same transaction, after P
// (credential_delivery.go): it takes the account's environment-jobs lock and
// moves the revision of stopped sandbox rows, neither of which waits for P.
//
// A delete of a profile also takes the profile's row FOR UPDATE, then reads
// whether a live environment's latest version names it. A write of an
// environment version that names a profile takes the profile's row FOR SHARE
// ([Store.insertVersionTx]) and does not take P: of a delete and an edit at
// once, one wins the row. If the edit wins, the delete finds the version and
// answers [ErrProfileInUse]; if the delete wins, the edit finds no row and
// answers [ErrCredentialProfileGone]. P is never held while waiting for an
// environment lock (the delete only reads environments), so there is no cycle.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

var (
	// ErrProfileIsDefault means the profile is its owner's default and cannot be
	// deleted.
	ErrProfileIsDefault = errors.New("db: credential profile is the default")
	// ErrProfileInUse means a live environment's latest version names the
	// profile.
	ErrProfileInUse = errors.New("db: credential profile is named by an environment")
	// ErrCredentialLimit means a limit of credprofiles (profiles per owner,
	// accounts per credential, custom APIs per profile) is reached.
	ErrCredentialLimit = errors.New("db: credential profile limit reached")
	// ErrNotAnAPIKey means the credential id is not an API key: a sign-in, a
	// Bedrock id or an id that is not in the enum. The server never stores
	// those.
	ErrNotAnAPIKey = errors.New("db: credential is not an API key")
	// ErrCredentialProfileGone means the profile an environment version names
	// does not exist (for this owner).
	ErrCredentialProfileGone = errors.New("db: credential profile does not exist")

	errCredentialDecode = errors.New("db: a sealed credential does not open")
)

// Field names of sealed credentials. They are part of the AAD.
const (
	fieldAICredential = "ai_credential"
	fieldCustomAPI    = "custom_api"
)

// DefaultCredentialProfileName is the name of the profile an account starts
// with.
const DefaultCredentialProfileName = "default"

// CredentialProfile is one profile row.
type CredentialProfile struct {
	ID        uuid.UUID
	OwnerID   uuid.UUID
	Name      string
	IsDefault bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

// CredentialAccount is one account of a credential: never the key.
type CredentialAccount struct {
	ID         uuid.UUID
	Credential string
	// Label is the ellipsis and the last characters of the key.
	Label   string
	Active  bool
	AddedAt time.Time
}

// CredentialProfileView is a profile with what it holds, without values.
type CredentialProfileView struct {
	CredentialProfile
	// Accounts maps a credential id to its accounts, in the order they were
	// added. A credential without accounts is not a key.
	Accounts map[string][]CredentialAccount
	// CustomAPIs are the names of the custom APIs, sorted.
	CustomAPIs []string
}

// SecretValue is a secret that does not print: every verb, JSON and log/slog
// write a placeholder. [SecretValue.Reveal] is the one way out.
type SecretValue string

// Reveal returns the value.
func (v SecretValue) Reveal() string { return string(v) }

// String returns a placeholder.
func (SecretValue) String() string { return "[secret]" }

// GoString returns a placeholder.
func (SecretValue) GoString() string { return "[secret]" }

// Format writes a placeholder for every verb.
func (SecretValue) Format(f fmt.State, _ rune) { fmt.Fprint(f, "[secret]") }

// LogValue gives log/slog a placeholder.
func (SecretValue) LogValue() slog.Value { return slog.StringValue("[secret]") }

// MarshalJSON always fails: a secret is copied into a type of its own to be
// written.
func (SecretValue) MarshalJSON() ([]byte, error) {
	return nil, errors.New("db: a secret value has no JSON form")
}

// CustomAPISecret is one custom API with its value.
type CustomAPISecret struct {
	Name    string
	Value   SecretValue
	BaseURL string
}

// CredentialSecrets are the open values of a profile: the active key of every
// credential and every custom API. Only delivery to a sandbox reads them.
type CredentialSecrets struct {
	Profile uuid.UUID
	// Keys maps a credential id to its active key.
	Keys       map[string]SecretValue
	CustomAPIs []CustomAPISecret
}

func aiCredentialAAD(owner, profile uuid.UUID, credential string, account uuid.UUID) []byte {
	return fmt.Appendf(nil, `{"account":%q,"credential":%q,"field":%q,"owner":%q,"profile":%q}`,
		account.String(), credential, fieldAICredential, owner.String(), profile.String())
}

func customAPIAAD(owner, profile, id uuid.UUID, name string) []byte {
	return fmt.Appendf(nil, `{"field":%q,"id":%q,"name":%q,"owner":%q,"profile":%q}`,
		fieldCustomAPI, id.String(), name, owner.String(), profile.String())
}

const credentialProfileColumns = `id, owner_id, name, is_default, created_at, updated_at`

func scanCredentialProfile(row scanner) (CredentialProfile, error) {
	var p CredentialProfile
	err := row.Scan(&p.ID, &p.OwnerID, &p.Name, &p.IsDefault, &p.CreatedAt, &p.UpdatedAt)
	return p, err
}

// credTx runs fn in a transaction that holds P and in which the owner has a
// default profile.
func (s *Store) credTx(ctx context.Context, name string, owner uuid.UUID, fn func(ctx context.Context, tx pgx.Tx) error) error {
	if s.env.gcm == nil {
		return errStoreNotMigrated
	}
	return s.runTx(ctx, name, func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':credprofiles:' || $1::text, 0))`,
			owner.String()); err != nil {
			return fmtError("lock credential profiles", err)
		}
		if err := ensureDefaultProfileTx(ctx, tx, owner); err != nil {
			return err
		}
		return fn(ctx, tx)
	})
}

// ensureDefaultProfileTx makes the owner's default profile when the owner has
// no profile. The caller holds P.
func ensureDefaultProfileTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID) error {
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM credential_profiles WHERE owner_id = $1`, owner).Scan(&n); err != nil {
		return fmtError("count credential profiles", err)
	}
	if n > 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `INSERT INTO credential_profiles (id, owner_id, name, is_default) VALUES ($1, $2, $3, true)`,
		uuid.NewV7(), owner, DefaultCredentialProfileName); err != nil {
		return fmtError("insert default credential profile", err)
	}
	return nil
}

// ensureDefaultProfile is the read path of the same rule: without a lock when
// the owner already has a profile.
func (s *Store) ensureDefaultProfile(ctx context.Context, owner uuid.UUID) error {
	var has bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM credential_profiles WHERE owner_id = $1)`, owner).Scan(&has); err != nil {
		return fmtError("read credential profiles", err)
	}
	if has {
		return nil
	}
	return s.credTx(ctx, "make default credential profile", owner, func(context.Context, pgx.Tx) error { return nil })
}

// resolveCredentialProfile finds the owner's profile whose id or name is ref
// (an id wins over a name). lock is "" or a row lock clause.
func resolveCredentialProfile(ctx context.Context, q rowQuerier, owner uuid.UUID, ref, lock string) (CredentialProfile, error) {
	p, err := scanCredentialProfile(q.QueryRow(ctx, `
		SELECT `+credentialProfileColumns+` FROM credential_profiles
		WHERE owner_id = $1 AND (id::text = $2 OR name = $2)
		ORDER BY (id::text = $2) DESC LIMIT 1 `+lock, owner, ref))
	if err != nil {
		return CredentialProfile{}, errNoRows("resolve credential profile", err)
	}
	return p, nil
}

// credentialViews joins profiles with their accounts and custom API names.
func credentialViews(ctx context.Context, q environmentRows, profiles []CredentialProfile) ([]CredentialProfileView, error) {
	out := make([]CredentialProfileView, len(profiles))
	ids := make([]string, len(profiles))
	index := make(map[uuid.UUID]int, len(profiles))
	for i, p := range profiles {
		out[i] = CredentialProfileView{CredentialProfile: p, Accounts: map[string][]CredentialAccount{}, CustomAPIs: []string{}}
		ids[i] = p.ID.String()
		index[p.ID] = i
	}
	if len(profiles) == 0 {
		return out, nil
	}
	rows, err := q.Query(ctx, `
		SELECT profile_id, id, credential, label, active, added_at FROM credential_accounts
		WHERE profile_id::text = ANY($1::text[]) ORDER BY added_at, id`, ids)
	if err != nil {
		return nil, fmtError("list credential accounts", err)
	}
	for rows.Next() {
		var (
			profile uuid.UUID
			a       CredentialAccount
		)
		if err := rows.Scan(&profile, &a.ID, &a.Credential, &a.Label, &a.Active, &a.AddedAt); err != nil {
			rows.Close()
			return nil, fmtError("scan credential account", err)
		}
		v := &out[index[profile]]
		v.Accounts[a.Credential] = append(v.Accounts[a.Credential], a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmtError("list credential accounts", err)
	}
	rows, err = q.Query(ctx, `
		SELECT profile_id, name FROM custom_apis WHERE profile_id::text = ANY($1::text[]) ORDER BY name`, ids)
	if err != nil {
		return nil, fmtError("list custom apis", err)
	}
	for rows.Next() {
		var (
			profile uuid.UUID
			name    string
		)
		if err := rows.Scan(&profile, &name); err != nil {
			rows.Close()
			return nil, fmtError("scan custom api", err)
		}
		v := &out[index[profile]]
		v.CustomAPIs = append(v.CustomAPIs, name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmtError("list custom apis", err)
	}
	return out, nil
}

func credentialViewOf(ctx context.Context, q environmentRows, p CredentialProfile) (CredentialProfileView, error) {
	views, err := credentialViews(ctx, q, []CredentialProfile{p})
	if err != nil {
		return CredentialProfileView{}, err
	}
	return views[0], nil
}

// touchCredentialProfileTx sets the profile's updated_at to now and returns
// the row.
func touchCredentialProfileTx(ctx context.Context, tx pgx.Tx, id uuid.UUID) (CredentialProfile, error) {
	p, err := scanCredentialProfile(tx.QueryRow(ctx, `
		UPDATE credential_profiles SET updated_at = greatest(clock_timestamp(), updated_at + interval '1 microsecond')
		WHERE id = $1 RETURNING `+credentialProfileColumns, id))
	if err != nil {
		return CredentialProfile{}, errNoRows("touch credential profile", err)
	}
	return p, nil
}

// ListCredentialProfiles lists the owner's profiles, oldest first, making the
// default one on first use.
func (s *Store) ListCredentialProfiles(ctx context.Context, owner uuid.UUID) ([]CredentialProfileView, error) {
	if err := s.ensureDefaultProfile(ctx, owner); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT `+credentialProfileColumns+` FROM credential_profiles
		WHERE owner_id = $1 ORDER BY created_at, id`, owner)
	if err != nil {
		return nil, fmtError("list credential profiles", err)
	}
	var profiles []CredentialProfile
	for rows.Next() {
		p, err := scanCredentialProfile(rows)
		if err != nil {
			rows.Close()
			return nil, fmtError("scan credential profile", err)
		}
		profiles = append(profiles, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmtError("list credential profiles", err)
	}
	return credentialViews(ctx, s.pool, profiles)
}

// CredentialProfileByRef returns the owner's profile whose id or name is ref;
// [ErrNotFound] when there is none.
func (s *Store) CredentialProfileByRef(ctx context.Context, owner uuid.UUID, ref string) (CredentialProfileView, error) {
	if err := s.ensureDefaultProfile(ctx, owner); err != nil {
		return CredentialProfileView{}, err
	}
	p, err := resolveCredentialProfile(ctx, s.pool, owner, ref, "")
	if err != nil {
		return CredentialProfileView{}, err
	}
	return credentialViewOf(ctx, s.pool, p)
}

// DefaultCredentialProfile returns the owner's default profile, making it on
// first use.
func (s *Store) DefaultCredentialProfile(ctx context.Context, owner uuid.UUID) (CredentialProfile, error) {
	if err := s.ensureDefaultProfile(ctx, owner); err != nil {
		return CredentialProfile{}, err
	}
	p, err := scanCredentialProfile(s.pool.QueryRow(ctx, `SELECT `+credentialProfileColumns+`
		FROM credential_profiles WHERE owner_id = $1 AND is_default`, owner))
	if err != nil {
		return CredentialProfile{}, errNoRows("read default credential profile", err)
	}
	return p, nil
}

// copiedAccount and copiedAPI hold what CreateCredentialProfile copies, open.
type copiedAccount struct {
	credential, label string
	active            bool
	value             []byte
}

type copiedAPI struct {
	name, baseURL string
	value         []byte
}

// CreateCredentialProfile makes a profile. With copyFrom (id or name of one of
// the owner's profiles) it starts with a copy of that profile's API keys, every
// account with its active mark, and its custom APIs. [ErrNotFound] is a
// copyFrom that does not exist, [ErrNameTaken] a name in use,
// [ErrCredentialLimit] too many profiles.
func (s *Store) CreateCredentialProfile(ctx context.Context, owner uuid.UUID, name, copyFrom string) (CredentialProfileView, error) {
	if err := credprofiles.ValidateProfileName(name); err != nil {
		return CredentialProfileView{}, err
	}
	var out CredentialProfileView
	err := s.credTx(ctx, "create credential profile", owner, func(ctx context.Context, tx pgx.Tx) error {
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM credential_profiles WHERE owner_id = $1`, owner).Scan(&n); err != nil {
			return fmtError("count credential profiles", err)
		}
		if n >= credprofiles.MaxProfilesPerOwner {
			return ErrCredentialLimit
		}
		var (
			src      CredentialProfile
			accounts []copiedAccount
			apis     []copiedAPI
		)
		if copyFrom != "" {
			var err error
			if src, err = resolveCredentialProfile(ctx, tx, owner, copyFrom, ""); err != nil {
				return err
			}
			if accounts, apis, err = s.openProfileForCopyTx(ctx, tx, owner, src.ID); err != nil {
				return err
			}
		}
		id := uuid.NewV7()
		if _, err := tx.Exec(ctx, `INSERT INTO credential_profiles (id, owner_id, name) VALUES ($1, $2, $3)`, id, owner, name); err != nil {
			if isUniqueViolation(err, "credential_profiles_owner_id_name_key") {
				return ErrNameTaken
			}
			return fmtError("insert credential profile", err)
		}
		for _, a := range accounts {
			if _, err := s.insertAccountTx(ctx, tx, owner, id, a.credential, string(a.value), a.active); err != nil {
				return err
			}
		}
		for _, a := range apis {
			if err := s.putCustomAPITx(ctx, tx, owner, id, a.name, string(a.value), a.baseURL); err != nil {
				return err
			}
		}
		p, err := resolveCredentialProfile(ctx, tx, owner, id.String(), "")
		if err != nil {
			return err
		}
		out, err = credentialViewOf(ctx, tx, p)
		return err
	})
	return out, err
}

// openProfileForCopyTx reads and opens the accounts and custom APIs of a
// profile, in the order they were added.
func (s *Store) openProfileForCopyTx(ctx context.Context, tx pgx.Tx, owner, profile uuid.UUID) ([]copiedAccount, []copiedAPI, error) {
	type sealedAccount struct {
		id     uuid.UUID
		sealed []byte
		copiedAccount
	}
	rows, err := tx.Query(ctx, `
		SELECT id, credential, label, active, value_sealed FROM credential_accounts
		WHERE profile_id = $1 AND owner_id = $2 ORDER BY added_at, id`, profile, owner)
	if err != nil {
		return nil, nil, fmtError("read credential accounts", err)
	}
	var sealedAccounts []sealedAccount
	for rows.Next() {
		var a sealedAccount
		if err := rows.Scan(&a.id, &a.credential, &a.label, &a.active, &a.sealed); err != nil {
			rows.Close()
			return nil, nil, fmtError("scan credential account", err)
		}
		sealedAccounts = append(sealedAccounts, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("read credential accounts", err)
	}
	accounts := make([]copiedAccount, 0, len(sealedAccounts))
	for _, a := range sealedAccounts {
		plain, err := s.env.open(a.sealed, aiCredentialAAD(owner, profile, a.credential, a.id))
		if err != nil {
			return nil, nil, errCredentialDecode
		}
		a.value = plain
		accounts = append(accounts, a.copiedAccount)
	}

	type sealedAPI struct {
		id     uuid.UUID
		sealed []byte
		copiedAPI
	}
	rows, err = tx.Query(ctx, `
		SELECT id, name, base_url, value_sealed FROM custom_apis
		WHERE profile_id = $1 AND owner_id = $2 ORDER BY name`, profile, owner)
	if err != nil {
		return nil, nil, fmtError("read custom apis", err)
	}
	var sealedAPIs []sealedAPI
	for rows.Next() {
		var a sealedAPI
		if err := rows.Scan(&a.id, &a.name, &a.baseURL, &a.sealed); err != nil {
			rows.Close()
			return nil, nil, fmtError("scan custom api", err)
		}
		sealedAPIs = append(sealedAPIs, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, fmtError("read custom apis", err)
	}
	apis := make([]copiedAPI, 0, len(sealedAPIs))
	for _, a := range sealedAPIs {
		plain, err := s.env.open(a.sealed, customAPIAAD(owner, profile, a.id, a.name))
		if err != nil {
			return nil, nil, errCredentialDecode
		}
		a.value = plain
		apis = append(apis, a.copiedAPI)
	}
	return accounts, apis, nil
}

// UpdateCredentialProfile renames the profile (name non-nil) and/or makes it
// the owner's default (makeDefault; there is no way to unset a default except to
// make another). [ErrNameTaken] is a name in use.
func (s *Store) UpdateCredentialProfile(ctx context.Context, owner uuid.UUID, ref string, name *string, makeDefault bool) (CredentialProfileView, error) {
	if name != nil {
		if err := credprofiles.ValidateProfileName(*name); err != nil {
			return CredentialProfileView{}, err
		}
	}
	var out CredentialProfileView
	err := s.credTx(ctx, "update credential profile", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "FOR NO KEY UPDATE")
		if err != nil {
			return err
		}
		changed := false
		if name != nil && *name != p.Name {
			if _, err := tx.Exec(ctx, `UPDATE credential_profiles SET name = $2 WHERE id = $1`, p.ID, *name); err != nil {
				if isUniqueViolation(err, "credential_profiles_owner_id_name_key") {
					return ErrNameTaken
				}
				return fmtError("rename credential profile", err)
			}
			changed = true
		}
		if makeDefault && !p.IsDefault {
			if _, err := tx.Exec(ctx, `UPDATE credential_profiles SET is_default = false WHERE owner_id = $1 AND is_default`, owner); err != nil {
				return fmtError("unset default credential profile", err)
			}
			if _, err := tx.Exec(ctx, `UPDATE credential_profiles SET is_default = true WHERE id = $1`, p.ID); err != nil {
				return fmtError("set default credential profile", err)
			}
			// Versions that name no profile deliver from this one now.
			if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
				return err
			}
			changed = true
		}
		if changed {
			if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
				return err
			}
		} else if p, err = resolveCredentialProfile(ctx, tx, owner, p.ID.String(), ""); err != nil {
			return err
		}
		out, err = credentialViewOf(ctx, tx, p)
		return err
	})
	return out, err
}

// DeleteCredentialProfile deletes a profile with its accounts and custom APIs.
// [ErrProfileIsDefault] for the default one, [ErrProfileInUse] while a live
// environment's latest version names it, [ErrNotFound] for an unknown one.
func (s *Store) DeleteCredentialProfile(ctx context.Context, owner uuid.UUID, ref string) error {
	return s.credTx(ctx, "delete credential profile", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "FOR UPDATE")
		if err != nil {
			return err
		}
		if p.IsDefault {
			return ErrProfileIsDefault
		}
		// A new statement after the row lock: it sees every version an edit that
		// held the row FOR SHARE committed.
		var used bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM environments e
				JOIN LATERAL (SELECT credential_profile_id FROM environment_versions
				              WHERE environment_id = e.id ORDER BY number DESC LIMIT 1) v ON true
				WHERE e.owner_id = $1 AND e.deleted_at IS NULL AND v.credential_profile_id = $2)`,
			owner, p.ID).Scan(&used); err != nil {
			return fmtError("check credential profile use", err)
		}
		if used {
			return ErrProfileInUse
		}
		// An older version a sandbox is still pinned to may name it: those
		// sandboxes lose its keys, and its placeholders stop working now.
		if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
			return err
		}
		if err := revokeProfileAIPlaceholdersTx(ctx, tx, owner, p.ID, nil); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM credential_profiles WHERE id = $1`, p.ID); err != nil {
			return fmtError("delete credential profile", err)
		}
		return nil
	})
}

// insertAccountTx seals value for a new account of the credential and inserts
// it. The caller holds P.
func (s *Store) insertAccountTx(ctx context.Context, tx pgx.Tx, owner, profile uuid.UUID, credential, value string, active bool) (uuid.UUID, error) {
	id := uuid.NewV7()
	sealed, err := s.env.seal([]byte(value), aiCredentialAAD(owner, profile, credential, id))
	if err != nil {
		return uuid.Nil(), fmt.Errorf("db: seal credential: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO credential_accounts (id, owner_id, profile_id, credential, value_sealed, label, active)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		id, owner, profile, credential, sealed, credprofiles.Label(value), active); err != nil {
		return uuid.Nil(), fmtError("insert credential account", err)
	}
	return id, nil
}

func countAccountsTx(ctx context.Context, tx pgx.Tx, profile uuid.UUID, credential string) (int, error) {
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM credential_accounts WHERE profile_id = $1 AND credential = $2`,
		profile, credential).Scan(&n); err != nil {
		return 0, fmtError("count credential accounts", err)
	}
	return n, nil
}

// checkAPIKey is the rule of every key write: the credential is an API key id
// and the value is one token.
func checkAPIKey(credential, value string) error {
	if credprofiles.KindOf(credential) != credprofiles.KindAPIKey {
		return ErrNotAnAPIKey
	}
	return credprofiles.ValidateValue(value)
}

// SetCredentialKey sets the profile's key for the credential: the new key is
// the active account. The key it replaces is forgotten, or with keepCurrent
// kept as another account. [ErrNotAnAPIKey] for an id that is not an API key;
// a value that breaks the rules returns the error of credprofiles.
func (s *Store) SetCredentialKey(ctx context.Context, owner uuid.UUID, ref, credential, value string, keepCurrent bool) (CredentialProfileView, error) {
	if err := checkAPIKey(credential, value); err != nil {
		return CredentialProfileView{}, err
	}
	var out CredentialProfileView
	err := s.credTx(ctx, "set credential key", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "")
		if err != nil {
			return err
		}
		var current uuid.UUID
		has := true
		if err := tx.QueryRow(ctx, `SELECT id FROM credential_accounts WHERE profile_id = $1 AND credential = $2 AND active`,
			p.ID, credential).Scan(&current); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return fmtError("read active credential account", err)
			}
			has = false
		}
		if has {
			if keepCurrent {
				n, err := countAccountsTx(ctx, tx, p.ID, credential)
				if err != nil {
					return err
				}
				if n >= credprofiles.MaxAccountsPerCredential {
					return ErrCredentialLimit
				}
				_, err = tx.Exec(ctx, `UPDATE credential_accounts SET active = false WHERE id = $1`, current)
				if err != nil {
					return fmtError("deactivate credential account", err)
				}
			} else if _, err := tx.Exec(ctx, `DELETE FROM credential_accounts WHERE id = $1`, current); err != nil {
				return fmtError("replace credential account", err)
			}
		}
		if _, err := s.insertAccountTx(ctx, tx, owner, p.ID, credential, value, true); err != nil {
			return err
		}
		if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
			return err
		}
		if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
			return err
		}
		out, err = credentialViewOf(ctx, tx, p)
		return err
	})
	return out, err
}

// DeleteCredentialKey removes every account of the credential from the
// profile. A credential the profile does not hold is not an error.
func (s *Store) DeleteCredentialKey(ctx context.Context, owner uuid.UUID, ref, credential string) (CredentialProfileView, error) {
	var out CredentialProfileView
	err := s.credTx(ctx, "delete credential key", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "")
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM credential_accounts WHERE profile_id = $1 AND credential = $2`, p.ID, credential)
		if err != nil {
			return fmtError("delete credential accounts", err)
		}
		if tag.RowsAffected() > 0 {
			if err := revokeProfileAIPlaceholdersTx(ctx, tx, owner, p.ID, []string{credential}); err != nil {
				return err
			}
			if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
				return err
			}
			if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
				return err
			}
		}
		out, err = credentialViewOf(ctx, tx, p)
		return err
	})
	return out, err
}

// CredentialAccounts lists the accounts of one credential of a profile, in the
// order they were added, and returns the profile's id. A credential the profile
// does not hold has no accounts.
func (s *Store) CredentialAccounts(ctx context.Context, owner uuid.UUID, ref, credential string) (uuid.UUID, []CredentialAccount, error) {
	if err := s.ensureDefaultProfile(ctx, owner); err != nil {
		return uuid.Nil(), nil, err
	}
	p, err := resolveCredentialProfile(ctx, s.pool, owner, ref, "")
	if err != nil {
		return uuid.Nil(), nil, err
	}
	v, err := credentialViewOf(ctx, s.pool, p)
	if err != nil {
		return uuid.Nil(), nil, err
	}
	return p.ID, accountsOrEmpty(v.Accounts[credential]), nil
}

func accountsOrEmpty(a []CredentialAccount) []CredentialAccount {
	if a == nil {
		return []CredentialAccount{}
	}
	return a
}

// AddCredentialAccount adds an API key as another account of the credential:
// the active one when the credential has no account yet, otherwise ready to
// switch to. It returns the accounts.
func (s *Store) AddCredentialAccount(ctx context.Context, owner uuid.UUID, ref, credential, value string) (uuid.UUID, []CredentialAccount, error) {
	if err := checkAPIKey(credential, value); err != nil {
		return uuid.Nil(), nil, err
	}
	var (
		profile  uuid.UUID
		accounts []CredentialAccount
	)
	err := s.credTx(ctx, "add credential account", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "")
		if err != nil {
			return err
		}
		n, err := countAccountsTx(ctx, tx, p.ID, credential)
		if err != nil {
			return err
		}
		if n >= credprofiles.MaxAccountsPerCredential {
			return ErrCredentialLimit
		}
		if _, err := s.insertAccountTx(ctx, tx, owner, p.ID, credential, value, n == 0); err != nil {
			return err
		}
		if n == 0 { // the first account is the active one
			if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
				return err
			}
		}
		if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
			return err
		}
		v, err := credentialViewOf(ctx, tx, p)
		if err != nil {
			return err
		}
		profile, accounts = p.ID, accountsOrEmpty(v.Accounts[credential])
		return nil
	})
	return profile, accounts, err
}

// SwitchCredentialAccount makes the account the active one of its credential;
// the previous one stays as another account. Switching to the active account
// changes nothing. [ErrNotFound] for an account the credential does not have.
func (s *Store) SwitchCredentialAccount(ctx context.Context, owner uuid.UUID, ref, credential string, account uuid.UUID) (uuid.UUID, []CredentialAccount, error) {
	var (
		profile  uuid.UUID
		accounts []CredentialAccount
	)
	err := s.credTx(ctx, "switch credential account", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "")
		if err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT active FROM credential_accounts WHERE id = $1 AND profile_id = $2 AND credential = $3`,
			account, p.ID, credential).Scan(&active); err != nil {
			return errNoRows("read credential account", err)
		}
		if !active {
			if _, err := tx.Exec(ctx, `UPDATE credential_accounts SET active = false WHERE profile_id = $1 AND credential = $2 AND active`,
				p.ID, credential); err != nil {
				return fmtError("deactivate credential account", err)
			}
			if _, err := tx.Exec(ctx, `UPDATE credential_accounts SET active = true WHERE id = $1`, account); err != nil {
				return fmtError("activate credential account", err)
			}
			if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
				return err
			}
			if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
				return err
			}
		}
		v, err := credentialViewOf(ctx, tx, p)
		if err != nil {
			return err
		}
		profile, accounts = p.ID, accountsOrEmpty(v.Accounts[credential])
		return nil
	})
	return profile, accounts, err
}

// DeleteCredentialAccount forgets an account. When it was the active one, the
// credential switches to the earliest added of the others first; when it was
// the last, the credential is gone. [ErrNotFound] for an account the credential
// does not have.
func (s *Store) DeleteCredentialAccount(ctx context.Context, owner uuid.UUID, ref, credential string, account uuid.UUID) (uuid.UUID, []CredentialAccount, error) {
	var (
		profile  uuid.UUID
		accounts []CredentialAccount
	)
	err := s.credTx(ctx, "delete credential account", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "")
		if err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT active FROM credential_accounts WHERE id = $1 AND profile_id = $2 AND credential = $3`,
			account, p.ID, credential).Scan(&active); err != nil {
			return errNoRows("read credential account", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM credential_accounts WHERE id = $1`, account); err != nil {
			return fmtError("delete credential account", err)
		}
		// The last account gone is the credential gone: its placeholders
		// stop working. Another account left keeps them (the proxy reads
		// the active one on each request).
		left, err := countAccountsTx(ctx, tx, p.ID, credential)
		if err != nil {
			return err
		}
		if left == 0 {
			if err := revokeProfileAIPlaceholdersTx(ctx, tx, owner, p.ID, []string{credential}); err != nil {
				return err
			}
		}
		if active {
			if _, err := tx.Exec(ctx, `
				UPDATE credential_accounts SET active = true WHERE id = (
					SELECT id FROM credential_accounts WHERE profile_id = $1 AND credential = $2
					ORDER BY added_at, id LIMIT 1)`, p.ID, credential); err != nil {
				return fmtError("switch credential account", err)
			}
			if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
				return err
			}
		}
		if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
			return err
		}
		v, err := credentialViewOf(ctx, tx, p)
		if err != nil {
			return err
		}
		profile, accounts = p.ID, accountsOrEmpty(v.Accounts[credential])
		return nil
	})
	return profile, accounts, err
}

// putCustomAPITx seals and stores one custom API, replacing the one of the
// name. The caller holds P and has checked the name, the value and the URL.
func (s *Store) putCustomAPITx(ctx context.Context, tx pgx.Tx, owner, profile uuid.UUID, name, value, baseURL string) error {
	var id uuid.UUID
	exists := true
	if err := tx.QueryRow(ctx, `SELECT id FROM custom_apis WHERE profile_id = $1 AND name = $2`, profile, name).Scan(&id); err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmtError("read custom api", err)
		}
		exists = false
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM custom_apis WHERE profile_id = $1`, profile).Scan(&n); err != nil {
			return fmtError("count custom apis", err)
		}
		if n >= credprofiles.MaxCustomAPIsPerProfile {
			return ErrCredentialLimit
		}
		id = uuid.NewV7()
	}
	sealed, err := s.env.seal([]byte(value), customAPIAAD(owner, profile, id, name))
	if err != nil {
		return fmt.Errorf("db: seal custom api: %w", err)
	}
	if exists {
		_, err = tx.Exec(ctx, `UPDATE custom_apis SET value_sealed = $2, base_url = $3, updated_at = now() WHERE id = $1`,
			id, sealed, baseURL)
	} else {
		_, err = tx.Exec(ctx, `INSERT INTO custom_apis (id, owner_id, profile_id, name, value_sealed, base_url)
			VALUES ($1, $2, $3, $4, $5, $6)`, id, owner, profile, name, sealed, baseURL)
	}
	if err != nil {
		return fmtError("write custom api", err)
	}
	return nil
}

// SetCustomAPI adds or replaces one custom API of the profile. The name, the
// value and the base URL are checked with credprofiles; its errors are
// returned as they are.
func (s *Store) SetCustomAPI(ctx context.Context, owner uuid.UUID, ref, name, value, baseURL string) (CredentialProfileView, error) {
	if err := credprofiles.ValidateCustomAPIName(name); err != nil {
		return CredentialProfileView{}, err
	}
	if err := credprofiles.ValidateValue(value); err != nil {
		return CredentialProfileView{}, err
	}
	baseURL, err := credprofiles.NormalizeBaseURLFor(baseURL, s.allowPrivateCustomAPIs.Load())
	if err != nil {
		return CredentialProfileView{}, err
	}
	var out CredentialProfileView
	err = s.credTx(ctx, "set custom api", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "")
		if err != nil {
			return err
		}
		if err := s.putCustomAPITx(ctx, tx, owner, p.ID, name, value, baseURL); err != nil {
			return err
		}
		if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
			return err
		}
		if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
			return err
		}
		out, err = credentialViewOf(ctx, tx, p)
		return err
	})
	return out, err
}

// DeleteCustomAPI removes a custom API; [ErrNotFound] when the profile has none
// of the name.
func (s *Store) DeleteCustomAPI(ctx context.Context, owner uuid.UUID, ref, name string) (CredentialProfileView, error) {
	var out CredentialProfileView
	err := s.credTx(ctx, "delete custom api", owner, func(ctx context.Context, tx pgx.Tx) error {
		p, err := resolveCredentialProfile(ctx, tx, owner, ref, "")
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM custom_apis WHERE profile_id = $1 AND name = $2`, p.ID, name)
		if err != nil {
			return fmtError("delete custom api", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		if err := revokeProfileAIPlaceholdersTx(ctx, tx, owner, p.ID, []string{credprofiles.CustomCredential(name)}); err != nil {
			return err
		}
		if _, err := queueCredentialRedeliveryTx(ctx, tx, owner, p.ID); err != nil {
			return err
		}
		if p, err = touchCredentialProfileTx(ctx, tx, p.ID); err != nil {
			return err
		}
		out, err = credentialViewOf(ctx, tx, p)
		return err
	})
	return out, err
}

// CredentialSecrets opens the active key of every credential of the profile and
// every custom API. It is the one place that opens them, for delivery to a
// sandbox; a value that does not open (moved to another row, another key)
// fails the whole call with a fixed error. [ErrNotFound] for a profile that is
// not the owner's.
func (s *Store) CredentialSecrets(ctx context.Context, owner, profile uuid.UUID) (CredentialSecrets, error) {
	if s.env.gcm == nil {
		return CredentialSecrets{}, errStoreNotMigrated
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM credential_profiles WHERE id = $1 AND owner_id = $2)`,
		profile, owner).Scan(&exists); err != nil {
		return CredentialSecrets{}, fmtError("read credential profile", err)
	}
	if !exists {
		return CredentialSecrets{}, ErrNotFound
	}
	out := CredentialSecrets{Profile: profile, Keys: map[string]SecretValue{}}
	rows, err := s.pool.Query(ctx, `
		SELECT id, credential, value_sealed FROM credential_accounts
		WHERE profile_id = $1 AND owner_id = $2 AND active ORDER BY credential`, profile, owner)
	if err != nil {
		return CredentialSecrets{}, fmtError("read credential accounts", err)
	}
	type sealedKey struct {
		id         uuid.UUID
		credential string
		sealed     []byte
	}
	var keys []sealedKey
	for rows.Next() {
		var k sealedKey
		if err := rows.Scan(&k.id, &k.credential, &k.sealed); err != nil {
			rows.Close()
			return CredentialSecrets{}, fmtError("scan credential account", err)
		}
		keys = append(keys, k)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return CredentialSecrets{}, fmtError("read credential accounts", err)
	}
	for _, k := range keys {
		plain, err := s.env.open(k.sealed, aiCredentialAAD(owner, profile, k.credential, k.id))
		if err != nil {
			return CredentialSecrets{}, errCredentialDecode
		}
		out.Keys[k.credential] = SecretValue(plain)
	}
	rows, err = s.pool.Query(ctx, `
		SELECT id, name, base_url, value_sealed FROM custom_apis
		WHERE profile_id = $1 AND owner_id = $2 ORDER BY name`, profile, owner)
	if err != nil {
		return CredentialSecrets{}, fmtError("read custom apis", err)
	}
	type sealedAPI struct {
		id            uuid.UUID
		name, baseURL string
		sealed        []byte
	}
	var apis []sealedAPI
	for rows.Next() {
		var a sealedAPI
		if err := rows.Scan(&a.id, &a.name, &a.baseURL, &a.sealed); err != nil {
			rows.Close()
			return CredentialSecrets{}, fmtError("scan custom api", err)
		}
		apis = append(apis, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return CredentialSecrets{}, fmtError("read custom apis", err)
	}
	for _, a := range apis {
		plain, err := s.env.open(a.sealed, customAPIAAD(owner, profile, a.id, a.name))
		if err != nil {
			return CredentialSecrets{}, errCredentialDecode
		}
		out.CustomAPIs = append(out.CustomAPIs, CustomAPISecret{Name: a.name, Value: SecretValue(plain), BaseURL: a.baseURL})
	}
	return out, nil
}

// AIProxyEnabled says whether the owner has the AI credentials proxy on. An
// owner that never set it has it off.
func (s *Store) AIProxyEnabled(ctx context.Context, owner uuid.UUID) (bool, error) {
	var on bool
	err := s.pool.QueryRow(ctx, `SELECT enabled FROM ai_proxy_settings WHERE owner_id = $1`, owner).Scan(&on)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmtError("read ai proxy setting", err)
	}
	return on, nil
}

// ConnectedCredentials returns the credential ids the view holds, in the order
// of the v1 enum.
func (v CredentialProfileView) ConnectedCredentials() []string {
	out := []string{}
	for _, id := range credprofiles.IDs() {
		if len(v.Accounts[id]) > 0 {
			out = append(out, id)
		}
	}
	return out
}

// AccountName returns the name of the account, for the owner member of a
// profile. [ErrNotFound] for an account that does not exist.
func (s *Store) AccountName(ctx context.Context, owner uuid.UUID) (string, error) {
	var name string
	if err := s.pool.QueryRow(ctx, `SELECT name FROM accounts WHERE id = $1`, owner).Scan(&name); err != nil {
		return "", errNoRows("read account name", err)
	}
	return name, nil
}
