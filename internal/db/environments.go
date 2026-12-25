package db

// Environments: named, versioned configurations (variables, secret files and
// repositories) an account's sandboxes start with. The pure rules (the dotenv
// text, the limits, what a sandbox gets) are in internal/environments; this file
// stores them. Repositories are in repositories.go and git credentials in
// git_credentials.go.
//
// # What is sealed, and how
//
// A version's three contents (the dotenv text, the secret files and the
// repository selection with its setup scripts) are sealed with the install data
// key, each under an AAD that binds the field, the owner, the environment and
// the version's id (see [environmentAAD]); a sealed value copied to another
// version, environment, owner or field does not open. Every seal takes a fresh
// random nonce. Versions are immutable (a trigger refuses every UPDATE), so a
// change is a new row. The flags and the sizes of the contents are in clear.
// Contents never reach an error or a log: errors name the field only.
//
// # Locks
//
// Every writing transaction starts with [setLockTimeoutTx] (10 s per lock wait).
// An organization's environments are written under [lockEnvironmentWriterTx] too:
// the org's row, FOR KEY SHARE, before everything else, which [Store.DeleteOrg]
// takes FOR UPDATE, and then the writer's org_members row, FOR SHARE, which a
// change of their role or their removal waits for. The start of a sandbox takes
// the same two rows in the same order ([lockMemberCapTx]) and sandbox rows after
// them, as a delete here does.
// There are two levels of lock, always taken in this order, never the other way:
//
//	L1  the account's environments lock: pg_advisory_xact_lock of
//	    hashtextextended(current_schema() || ':environments:' || owner).
//	    It serializes everything that changes WHICH environments an account has,
//	    which one is the default, or their names: creating `base`, CreateEnvironment,
//	    rename, set default, DeleteEnvironment, and (in git_credentials.go) the
//	    write of a git credential, whose id is part of its AAD.
//	L2  the environment's row, FOR NO KEY UPDATE. It serializes the versions of one
//	    environment: [Store.EditEnvironment] and [Store.ChangeEnvironment] hold it
//	    while they read the latest version, run the caller's function and insert
//	    the next one. Structural operations take it after L1 for the rows they
//	    touch (set default clears the old default's flag, so two rows, in the
//	    order they are read; L1 already keeps another structural operation out).
//	    [Store.EditDefaultEnvironment] takes L1 first, reads which environment is
//	    the default under it, and only then L2 of that row, so the environment it
//	    edits is the default when it is edited: no other request can move the flag
//	    or delete the row in between.
//
// A version write that changes nothing structural takes L2 only, and re-reads
// deleted_at under it: a delete that won the row answers ErrNotFound. Delete and
// set default are both under L1, so an account never ends up without a default:
// the delete refuses the default (and the last environment), a set default that
// runs first has moved the flag, and one that runs later finds the row deleted.
// The partial unique indexes (one name, one default among rows not deleted) are
// the backstop, not the mechanism.
//
// `base` is created exactly once: a list reads without a lock; when it finds no
// environment it opens a transaction, takes L1, counts again and inserts.
//
// Foreign keys take locks too. Inserting an environment, a repository or a
// credential takes FOR KEY SHARE on the account's row, and inserting a version
// takes it on its environment's row. Those wait only for a transaction that
// holds the row FOR UPDATE or deletes it. Only an org's row is ever taken FOR
// UPDATE, by the changes of the org itself (UpdateOrg, DeleteOrg), which lock no
// environment and wait for none (the admissions lock the account row FOR NO KEY
// UPDATE, see lockQuotaTx, which does not conflict with a key share). L2 is FOR
// NO KEY UPDATE for the same reason:
// the version insert of our own transaction, and the key share of a later
// reference to the environment, never wait for it. No function here touches a
// sandbox row, a job or an event, and nothing here is called with one locked: an
// admission that holds the account row and then reads or resolves an
// environment goes through its own short transaction, which waits for L1 or L2
// at most, and neither L1 nor L2 is ever held while waiting for the account row
// (the key share it needs is never blocked), so there is no cycle. A sandbox
// that is pinned to a version only key-shares the version row, which nothing
// ever updates.
//
// The function given to ChangeEnvironment and EditEnvironment runs with L2 held
// and inside the transaction: it must be quick and must not do I/O.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

var (
	// ErrEnvironmentIsDefault means the environment is the default one and
	// cannot be deleted.
	ErrEnvironmentIsDefault = errors.New("db: environment is the default")

	// ErrLastEnvironment means the environment is the only one of the account
	// and cannot be deleted.
	ErrLastEnvironment = errors.New("db: environment is the last one")

	// errEnvironmentEncode and errEnvironmentDecode replace the errors of the
	// JSON codec for sealed contents: those may echo what they failed on.
	errEnvironmentEncode = errors.New("db: environment contents encoding failed")
	errEnvironmentDecode = errors.New("db: sealed environment contents are malformed")
)

// Field names of the sealed contents of a version. They are part of the AAD.
const (
	fieldEnvContents = "env_contents"
	fieldSecretFiles = "secret_files"
	fieldRepos       = "repositories"
)

// BaseEnvironmentName is the name of the environment a new account starts with.
const BaseEnvironmentName = "base"

// Environment is one named environment of an account, with its latest version.
type Environment struct {
	ID               uuid.UUID
	OwnerID          uuid.UUID
	Name             string
	IsDefault        bool
	SafetyAnsweredAt *time.Time
	CreatedAt        time.Time
	UpdatedAt        time.Time
	// DeletedAt is set for a deleted environment, which only
	// [Store.EnvironmentAny] and [Store.DeleteEnvironment] return.
	DeletedAt *time.Time

	LatestVersionID     uuid.UUID
	LatestVersionNumber int

	// Access says which members of the org may use an org's environment; the
	// zero value for a personal one.
	Access ResourceAccess
}

// EnvironmentVersion is the metadata of one version: no contents, only their
// sizes.
type EnvironmentVersion struct {
	ID            uuid.UUID
	EnvironmentID uuid.UUID
	OwnerID       uuid.UUID
	// Number counts from 1 per environment.
	Number                 int
	SafeForThirdParties    bool
	PassGithub             bool
	PassSecrets            bool
	PassSandboxCredentials bool
	PassAgentsCredentials  bool
	// CredentialProfileID is the profile the version names; nil: the owner's
	// default.
	CredentialProfileID *uuid.UUID
	// ProxyAICredentials is proxyAiCredentials (migration 00050).
	ProxyAICredentials bool
	// EnvBytes is the size of the dotenv text, SecretFileCount the number of
	// secret files and RepositoryCount the number of repositories.
	EnvBytes        int
	SecretFileCount int
	RepositoryCount int
	CreatedAt       time.Time
}

// EnvironmentEdit says what [Store.EditEnvironment] does, in one transaction.
type EnvironmentEdit struct {
	// Name, when set, renames the environment ([ErrNameTaken] if another one
	// that is not deleted has it).
	Name *string
	// MakeDefault makes it the default environment. Nothing happens when it
	// already is; there is no way to unset a default except to make another.
	MakeDefault bool
	// RefuseUnsetDefault makes the edit fail with [ErrEnvironmentIsDefault],
	// before anything is written, when the environment is the default one. It
	// is read under the environment's row lock, which a change of the default
	// needs too, so it cannot be stale. Ignored together with MakeDefault.
	RefuseUnsetDefault bool
	// AnswerSafety records that the owner answered the question whether the
	// environment is safe for third parties, now.
	AnswerSafety bool
	// Config, when set, edits the latest version's configuration. It runs with
	// the environment's row locked, inside the transaction: it must be quick and
	// must not do I/O. Its error is returned unchanged and nothing is written.
	// A new version is written only if the result differs from the latest
	// version (or when Always is set); the result is normalized and validated
	// first.
	Config func(*environments.Config) error
	// Always writes a version even when Config changed nothing.
	Always bool
	// Access, when set, changes who in the org may use the environment. It is
	// refused (an [*AccessError]) for a personal environment and for a list the
	// org cannot take. It writes no version.
	Access *ResourceAccessUpdate
}

// EnvironmentEditResult is what an edit left.
type EnvironmentEditResult struct {
	// Environment is the environment after the edit.
	Environment Environment
	// Version is its latest version after the edit.
	Version EnvironmentVersion
	// NewVersion reports that the edit wrote a version.
	NewVersion bool
}

// environmentAAD builds the additional data that binds a sealed content to its
// field, owner, environment and version. JSON with fixed keys is unambiguous.
func environmentAAD(field string, owner, environment, version uuid.UUID) []byte {
	return fmt.Appendf(nil, `{"environment":%q,"field":%q,"owner":%q,"version":%q}`,
		environment.String(), field, owner.String(), version.String())
}

// sealedConfig is a configuration's three sealed contents.
type sealedConfig struct {
	env, files, repos []byte
}

// wireFile and wireRepository are the plaintext forms of the secret files and the
// repository selection. The environments types refuse to be marshaled, so the
// store has types of its own.
type wireFile struct {
	Path     string `json:"path"`
	Contents string `json:"contents"`
}

type wireRepository struct {
	RepositoryID  string `json:"repositoryId"`
	BaseBranch    string `json:"baseBranch"`
	SetupScript   string `json:"setupScript"`
	SetupBlocking bool   `json:"setupBlocking"`
}

// sealConfig seals the contents of cfg for version in environment.
func (s *Store) sealConfig(cfg environments.Config, owner, environment, version uuid.UUID) (sealedConfig, error) {
	if s.env.gcm == nil {
		return sealedConfig{}, errStoreNotMigrated
	}
	files := make([]wireFile, len(cfg.SecretFiles))
	for i, f := range cfg.SecretFiles {
		files[i] = wireFile{Path: f.Path, Contents: f.Contents}
	}
	repos := make([]wireRepository, len(cfg.Repositories))
	for i, r := range cfg.Repositories {
		repos[i] = wireRepository{
			RepositoryID: r.RepositoryID.String(), BaseBranch: r.BaseBranch,
			SetupScript: r.SetupScript, SetupBlocking: r.SetupBlocking,
		}
	}
	filesJSON, err := jsonMarshal(files)
	if err != nil {
		return sealedConfig{}, errEnvironmentEncode
	}
	reposJSON, err := jsonMarshal(repos)
	if err != nil {
		return sealedConfig{}, errEnvironmentEncode
	}
	var out sealedConfig
	for _, part := range []struct {
		dst   *[]byte
		field string
		plain []byte
	}{
		{&out.env, fieldEnvContents, []byte(cfg.EnvContents)},
		{&out.files, fieldSecretFiles, filesJSON},
		{&out.repos, fieldRepos, reposJSON},
	} {
		sealed, err := s.env.seal(part.plain, environmentAAD(part.field, owner, environment, version))
		if err != nil {
			return sealedConfig{}, fmt.Errorf("db: seal environment %s: %w", part.field, err)
		}
		*part.dst = sealed
	}
	return out, nil
}

// openConfig opens the three contents of a version and joins them with its
// flags. A value that does not open fails closed with the fixed error of
// crypto.go.
func (s *Store) openConfig(v EnvironmentVersion, sealed sealedConfig) (environments.Config, error) {
	if s.env.gcm == nil {
		return environments.Config{}, errStoreNotMigrated
	}
	open := func(field string, value []byte) ([]byte, error) {
		plain, err := s.env.open(value, environmentAAD(field, v.OwnerID, v.EnvironmentID, v.ID))
		if err != nil {
			return nil, fmt.Errorf("db: open environment %s: %w", field, err)
		}
		return plain, nil
	}
	env, err := open(fieldEnvContents, sealed.env)
	if err != nil {
		return environments.Config{}, err
	}
	filesJSON, err := open(fieldSecretFiles, sealed.files)
	if err != nil {
		return environments.Config{}, err
	}
	reposJSON, err := open(fieldRepos, sealed.repos)
	if err != nil {
		return environments.Config{}, err
	}
	var files []wireFile
	var repos []wireRepository
	if err := jsonUnmarshal(filesJSON, &files); err != nil {
		return environments.Config{}, errEnvironmentDecode
	}
	if err := jsonUnmarshal(reposJSON, &repos); err != nil {
		return environments.Config{}, errEnvironmentDecode
	}
	cfg := environments.Config{
		SafeForThirdParties:    v.SafeForThirdParties,
		PassGithub:             v.PassGithub,
		PassSecrets:            v.PassSecrets,
		PassSandboxCredentials: v.PassSandboxCredentials,
		PassAgentsCredentials:  v.PassAgentsCredentials,
		ProxyAICredentials:     v.ProxyAICredentials,
		EnvContents:            string(env),
	}
	if v.CredentialProfileID != nil {
		cfg.CredentialProfileID = *v.CredentialProfileID
	}
	for _, f := range files {
		cfg.SecretFiles = append(cfg.SecretFiles, environments.SecretFile{Path: f.Path, Contents: f.Contents})
	}
	for _, r := range repos {
		id, err := uuid.Parse(r.RepositoryID)
		if err != nil {
			return environments.Config{}, errEnvironmentDecode
		}
		cfg.Repositories = append(cfg.Repositories, environments.Repository{
			RepositoryID: id, BaseBranch: r.BaseBranch, SetupScript: r.SetupScript, SetupBlocking: r.SetupBlocking,
		})
	}
	cfg.Normalize()
	return cfg, nil
}

const environmentColumns = `e.id, e.owner_id, e.name, e.is_default, e.safety_answered_at, e.created_at, e.updated_at,
	e.deleted_at, v.id, v.number, e.access_restricted,
	ARRAY(SELECT m.account_id::text FROM environment_access_members m WHERE m.environment_id = e.id ORDER BY m.account_id)`

// environmentFrom joins an environment with its latest version. Do not combine
// it with a row lock: after a lock wait the latest version would be the one of
// the statement's snapshot.
const environmentFrom = ` FROM environments e
	JOIN LATERAL (SELECT id, number FROM environment_versions
	              WHERE environment_id = e.id ORDER BY number DESC LIMIT 1) v ON true`

func scanEnvironment(row scanner) (Environment, error) {
	var (
		e       Environment
		members []string
	)
	if err := row.Scan(&e.ID, &e.OwnerID, &e.Name, &e.IsDefault, &e.SafetyAnsweredAt, &e.CreatedAt, &e.UpdatedAt,
		&e.DeletedAt, &e.LatestVersionID, &e.LatestVersionNumber, &e.Access.Restricted, &members); err != nil {
		return e, err
	}
	for _, raw := range members {
		id, err := uuid.Parse(raw)
		if err != nil {
			return e, fmt.Errorf("db: parse a listed member: %w", err)
		}
		e.Access.Members = append(e.Access.Members, id)
	}
	return e, nil
}

const versionColumns = `id, environment_id, owner_id, number, safe_for_third_parties, pass_github, pass_secrets,
	pass_sandbox_credentials, pass_agents_credentials, credential_profile_id, proxy_ai_credentials,
	env_bytes, file_count, repo_count, created_at`

func scanEnvironmentVersion(row scanner) (EnvironmentVersion, error) {
	var v EnvironmentVersion
	err := row.Scan(&v.ID, &v.EnvironmentID, &v.OwnerID, &v.Number, &v.SafeForThirdParties, &v.PassGithub, &v.PassSecrets,
		&v.PassSandboxCredentials, &v.PassAgentsCredentials, &v.CredentialProfileID, &v.ProxyAICredentials, &v.EnvBytes, &v.SecretFileCount, &v.RepositoryCount, &v.CreatedAt)
	return v, err
}

// environmentRows runs a query that selects environmentColumns.
type environmentRows interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func listEnvironmentsQ(ctx context.Context, q environmentRows, owner uuid.UUID) ([]Environment, error) {
	rows, err := q.Query(ctx, `SELECT `+environmentColumns+environmentFrom+`
		WHERE e.owner_id = $1 AND e.deleted_at IS NULL ORDER BY e.created_at, e.id`, owner)
	if err != nil {
		return nil, fmtError("list environments", err)
	}
	defer rows.Close()
	var out []Environment
	for rows.Next() {
		e, err := scanEnvironment(rows)
		if err != nil {
			return nil, fmtError("scan environment", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list environments", err)
	}
	return out, nil
}

// lockEnvironmentOwnerTx holds an organization that owns environments against
// its deletion until the transaction ends, and refuses a deleted one with
// [ErrNotOrgMember]: it has no members left, and nothing may be written for it
// again. For a person it does nothing; org says which it is. Call it before any
// other lock.
func lockEnvironmentOwnerTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID) (org bool, _ error) {
	err := tx.QueryRow(ctx, `SELECT kind = $2 FROM accounts WHERE id = $1 FOR KEY SHARE`, owner, AccountKindOrg).Scan(&org)
	if err != nil {
		return false, errNoRows("lock the owner of environments", err)
	}
	if !org {
		return false, nil
	}
	// A statement of its own: it sees what a deletion that held the row
	// committed.
	var members bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM org_members WHERE org_id = $1)`, owner).Scan(&members); err != nil {
		return true, fmtError("check the organization that owns environments", err)
	}
	if !members {
		return true, ErrNotOrgMember
	}
	return true, nil
}

// lockEnvironmentWriterTx is [lockEnvironmentOwnerTx] for a change that actor, a
// person, makes to the owner's environments. An organization's are changed by its
// owner and admins only: anyone else is refused with [ErrOrgRole], and who is no
// member with [ErrNotOrgMember]. The role is read under a lock that lasts until
// the transaction ends, so a change of it is either seen here or waits. A
// person's environments are changed by nobody else ([ErrNotFound]).
func lockEnvironmentWriterTx(ctx context.Context, tx pgx.Tx, actor, owner uuid.UUID) error {
	org, err := lockEnvironmentOwnerTx(ctx, tx, owner)
	if err != nil {
		return err
	}
	if !org {
		if actor != owner {
			return ErrNotFound
		}
		return nil
	}
	var role string
	err = tx.QueryRow(ctx, `SELECT role FROM org_members WHERE org_id = $1 AND account_id = $2 FOR SHARE`, owner, actor).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotOrgMember
	}
	if err != nil {
		return fmtError("lock the role of who writes an environment", err)
	}
	if !OrgRole(role).Manages() {
		return ErrOrgRole
	}
	return nil
}

// lockEnvironmentsTx takes L1 for the owner.
func lockEnvironmentsTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID) error {
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':environments:' || $1::text, 0))`,
		owner.String()); err != nil {
		return fmtError("lock environments", err)
	}
	return nil
}

// lockEnvironmentRowTx takes L2 on an environment of owner that is not deleted
// ([ErrNotFound] otherwise).
func lockEnvironmentRowTx(ctx context.Context, tx pgx.Tx, owner, id uuid.UUID) error {
	var locked uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT id FROM environments
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL
		FOR NO KEY UPDATE`, id, owner).Scan(&locked)
	if err != nil {
		return errNoRows("lock environment", err)
	}
	return nil
}

// latestVersionTx reads the metadata of the environment's newest version. Call
// it after the row lock, in a statement of its own.
func latestVersionTx(ctx context.Context, q rowQuerier, environment uuid.UUID) (EnvironmentVersion, error) {
	v, err := scanEnvironmentVersion(q.QueryRow(ctx, `
		SELECT `+versionColumns+` FROM environment_versions
		WHERE environment_id = $1 ORDER BY number DESC LIMIT 1`, environment))
	if err != nil {
		return EnvironmentVersion{}, errNoRows("read latest environment version", err)
	}
	return v, nil
}

// openVersionTx reads one version's metadata and sealed contents, scoped by owner.
func openVersionTx(ctx context.Context, q rowQuerier, owner uuid.UUID, where string, arg any) (EnvironmentVersion, sealedConfig, error) {
	var (
		v      EnvironmentVersion
		sealed sealedConfig
	)
	err := q.QueryRow(ctx, `SELECT `+versionColumns+`, env_contents_sealed, secret_files_sealed, repositories_sealed
		FROM environment_versions WHERE owner_id = $1 AND `+where, owner, arg).
		Scan(&v.ID, &v.EnvironmentID, &v.OwnerID, &v.Number, &v.SafeForThirdParties, &v.PassGithub, &v.PassSecrets,
			&v.PassSandboxCredentials, &v.PassAgentsCredentials, &v.CredentialProfileID, &v.ProxyAICredentials, &v.EnvBytes, &v.SecretFileCount, &v.RepositoryCount, &v.CreatedAt,
			&sealed.env, &sealed.files, &sealed.repos)
	if err != nil {
		return EnvironmentVersion{}, sealedConfig{}, errNoRows("read environment version", err)
	}
	return v, sealed, nil
}

// insertVersionTx writes version number of environment with cfg, which the caller
// has normalized and validated, under the environment's row lock.
func (s *Store) insertVersionTx(ctx context.Context, tx pgx.Tx, owner, environment uuid.UUID, number int, cfg environments.Config) (EnvironmentVersion, error) {
	id := uuid.NewV7()
	sealed, err := s.sealConfig(cfg, owner, environment, id)
	if err != nil {
		return EnvironmentVersion{}, err
	}
	// A version that names a credential profile holds the profile's row FOR SHARE
	// until the commit, so that a delete of the profile (FOR UPDATE, then a look
	// at the latest versions) either waits for this version or finds the row gone
	// here. See the header of credential_profiles.go.
	var profile *uuid.UUID
	if cfg.CredentialProfileID != uuid.Nil() {
		var locked uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT id FROM credential_profiles WHERE id = $1 AND owner_id = $2 FOR SHARE`,
			cfg.CredentialProfileID, owner).Scan(&locked); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return EnvironmentVersion{}, ErrCredentialProfileGone
			}
			return EnvironmentVersion{}, fmtError("lock credential profile", err)
		}
		profile = &cfg.CredentialProfileID
	}
	v, err := scanEnvironmentVersion(tx.QueryRow(ctx, `
		INSERT INTO environment_versions (
			id, environment_id, owner_id, number,
			safe_for_third_parties, pass_github, pass_secrets, pass_sandbox_credentials, pass_agents_credentials,
			credential_profile_id, proxy_ai_credentials,
			env_contents_sealed, secret_files_sealed, repositories_sealed, env_bytes, file_count, repo_count)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $17, $11, $12, $13, $14, $15, $16)
		RETURNING `+versionColumns,
		id, environment, owner, number,
		cfg.SafeForThirdParties, cfg.PassGithub, cfg.PassSecrets, cfg.PassSandboxCredentials, cfg.PassAgentsCredentials,
		profile,
		sealed.env, sealed.files, sealed.repos, len(cfg.EnvContents), len(cfg.SecretFiles), len(cfg.Repositories),
		cfg.ProxyAICredentials))
	if err != nil {
		return EnvironmentVersion{}, fmtError("insert environment version", err)
	}
	return v, nil
}

// createEnvironmentTx inserts an environment with its version 1 (every pass flag
// on, nothing else). The caller holds L1.
func (s *Store) createEnvironmentTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, name string, isDefault bool) (Environment, error) {
	id := uuid.NewV7()
	if _, err := tx.Exec(ctx, `
		INSERT INTO environments (id, owner_id, name, is_default) VALUES ($1, $2, $3, $4)`,
		id, owner, name, isDefault); err != nil {
		if isUniqueViolation(err, "environments_name_idx") {
			return Environment{}, ErrNameTaken
		}
		return Environment{}, fmtError("insert environment", err)
	}
	if _, err := s.insertVersionTx(ctx, tx, owner, id, 1, environments.NewConfig()); err != nil {
		return Environment{}, err
	}
	return scanEnvironment(tx.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+` WHERE e.id = $1`, id))
}

// ensureBaseTx creates the account's `base` environment when it has none that is
// not deleted. The caller holds L1.
func (s *Store) ensureBaseTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID) error {
	var n int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM environments WHERE owner_id = $1 AND deleted_at IS NULL`, owner).Scan(&n); err != nil {
		return fmtError("count environments", err)
	}
	if n > 0 {
		return nil
	}
	_, err := s.createEnvironmentTx(ctx, tx, owner, BaseEnvironmentName, true)
	return err
}

// ensureBase makes sure the account has an environment, in a transaction of its
// own. It asks for no role: a plain member's read or start may be the first.
func (s *Store) ensureBase(ctx context.Context, owner uuid.UUID) error {
	return s.runTx(ctx, "ensure base environment", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if _, err := lockEnvironmentOwnerTx(ctx, tx, owner); err != nil {
			return err
		}
		if err := lockEnvironmentsTx(ctx, tx, owner); err != nil {
			return err
		}
		return s.ensureBaseTx(ctx, tx, owner)
	})
}

// ListEnvironments returns the account's environments that are not deleted,
// oldest first. An account that has none gets `base`: the default one, version
// 1, every pass flag on and safeForThirdParties off.
func (s *Store) ListEnvironments(ctx context.Context, owner uuid.UUID) ([]Environment, error) {
	envs, err := listEnvironmentsQ(ctx, s.pool, owner)
	if err != nil || len(envs) > 0 {
		return envs, err
	}
	if err := s.ensureBase(ctx, owner); err != nil {
		return nil, err
	}
	return listEnvironmentsQ(ctx, s.pool, owner)
}

// DefaultEnvironment returns the account's default environment, creating `base`
// first when the account has none. The start of a sandbox that names no
// environment uses it.
func (s *Store) DefaultEnvironment(ctx context.Context, owner uuid.UUID) (Environment, error) {
	for range 2 {
		e, err := scanEnvironment(s.pool.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+`
			WHERE e.owner_id = $1 AND e.is_default AND e.deleted_at IS NULL`, owner))
		if err == nil {
			return e, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Environment{}, fmtError("read default environment", err)
		}
		if err := s.ensureBase(ctx, owner); err != nil {
			return Environment{}, err
		}
	}
	return Environment{}, fmtError("read default environment", errors.New("an account has environments but no default"))
}

// Environment returns one environment of the account that is not deleted
// ([ErrNotFound] for a deleted one or one of another account).
func (s *Store) Environment(ctx context.Context, owner, id uuid.UUID) (Environment, error) {
	e, err := scanEnvironment(s.pool.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+`
		WHERE e.id = $1 AND e.owner_id = $2 AND e.deleted_at IS NULL`, id, owner))
	if err != nil {
		return Environment{}, errNoRows("read environment", err)
	}
	return e, nil
}

// EnvironmentByName returns the environment of the account that has the name and
// is not deleted.
func (s *Store) EnvironmentByName(ctx context.Context, owner uuid.UUID, name string) (Environment, error) {
	e, err := scanEnvironment(s.pool.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+`
		WHERE e.owner_id = $1 AND e.name = $2 AND e.deleted_at IS NULL`, owner, name))
	if err != nil {
		return Environment{}, errNoRows("read environment by name", err)
	}
	return e, nil
}

// EnvironmentAny is [Store.Environment] that also returns a deleted environment,
// for what a sandbox pinned to it shows.
func (s *Store) EnvironmentAny(ctx context.Context, owner, id uuid.UUID) (Environment, error) {
	e, err := scanEnvironment(s.pool.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+`
		WHERE e.id = $1 AND e.owner_id = $2`, id, owner))
	if err != nil {
		return Environment{}, errNoRows("read environment", err)
	}
	return e, nil
}

// CreateEnvironment adds an environment with version 1: every pass flag on,
// safeForThirdParties off, no contents. An account without an environment gets
// `base` first. The name is checked with [environments.ValidateName]
// (a *[environments.ValidationError]); a name another environment that is not
// deleted has is [ErrNameTaken]. The owner is a person, who writes it; for an
// organization's see [Store.CreateEnvironmentAs].
func (s *Store) CreateEnvironment(ctx context.Context, owner uuid.UUID, name string) (Environment, error) {
	return s.CreateEnvironmentAs(ctx, owner, owner, name, nil)
}

// CreateEnvironmentAs is [Store.CreateEnvironment] on behalf of actor, who must be
// the owner, or an owner or admin of the organization that is
// ([ErrOrgRole], [ErrNotOrgMember]). A non-nil access is the access list of an
// organization's environment, set in the same transaction, so it is never open to
// more members than asked for. A refused list is an [*AccessError] and creates
// nothing.
func (s *Store) CreateEnvironmentAs(ctx context.Context, actor, owner uuid.UUID, name string, access *ResourceAccessUpdate) (Environment, error) {
	if err := environments.ValidateName(name); err != nil {
		return Environment{}, err
	}
	var out Environment
	err := s.runTx(ctx, "create environment", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockEnvironmentWriterTx(ctx, tx, actor, owner); err != nil {
			return err
		}
		if err := lockEnvironmentsTx(ctx, tx, owner); err != nil {
			return err
		}
		if err := s.ensureBaseTx(ctx, tx, owner); err != nil {
			return err
		}
		var err error
		out, err = s.createEnvironmentTx(ctx, tx, owner, name, false)
		if err != nil || access == nil {
			return err
		}
		if err := setAccessTx(ctx, tx, environmentAccess, owner, out.ID, *access); err != nil {
			return err
		}
		out, err = scanEnvironment(tx.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+` WHERE e.id = $1`, out.ID))
		if err != nil {
			return fmtError("read environment", err)
		}
		return nil
	})
	if err != nil {
		return Environment{}, err
	}
	return out, nil
}

// DeleteEnvironment soft-deletes an environment and returns it, DeletedAt set. Its
// versions stay: sandboxes are pinned to them. The only environment of the
// account is refused with [ErrLastEnvironment] and the default one with
// [ErrEnvironmentIsDefault]; a deleted or foreign one is [ErrNotFound]. The owner
// is a person, who deletes it; for an organization's see
// [Store.DeleteEnvironmentAs].
func (s *Store) DeleteEnvironment(ctx context.Context, owner, id uuid.UUID) (Environment, error) {
	return s.DeleteEnvironmentAs(ctx, owner, owner, id)
}

// DeleteEnvironmentAs is [Store.DeleteEnvironment] on behalf of actor (see
// [Store.CreateEnvironmentAs]).
func (s *Store) DeleteEnvironmentAs(ctx context.Context, actor, owner, id uuid.UUID) (Environment, error) {
	var out Environment
	err := s.runTx(ctx, "delete environment", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockEnvironmentWriterTx(ctx, tx, actor, owner); err != nil {
			return err
		}
		if err := lockEnvironmentsTx(ctx, tx, owner); err != nil {
			return err
		}
		if err := lockEnvironmentRowTx(ctx, tx, owner, id); err != nil {
			return err
		}
		var n int
		if err := tx.QueryRow(ctx,
			`SELECT count(*) FROM environments WHERE owner_id = $1 AND deleted_at IS NULL`, owner).Scan(&n); err != nil {
			return fmtError("count environments", err)
		}
		if n <= 1 {
			return ErrLastEnvironment
		}
		var isDefault bool
		if err := tx.QueryRow(ctx, `SELECT is_default FROM environments WHERE id = $1`, id).Scan(&isDefault); err != nil {
			return fmtError("read environment default", err)
		}
		if isDefault {
			return ErrEnvironmentIsDefault
		}
		if _, err := tx.Exec(ctx, `UPDATE environments SET deleted_at = now(), updated_at = now() WHERE id = $1`, id); err != nil {
			return fmtError("delete environment", err)
		}
		// The RAM of a stopped sandbox that had any version of it goes too
		// (design §2.5); running sandboxes keep theirs.
		if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfEnvironment(id), MemoryRefusedEnvironmentDeleted); err != nil {
			return err
		}
		var err error
		out, err = scanEnvironment(tx.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+` WHERE e.id = $1`, id))
		if err != nil {
			return fmtError("read environment", err)
		}
		return nil
	})
	return out, err
}

// ChangeEnvironment loads the environment's latest configuration under the
// environment's row lock, runs fn on a copy, normalizes and validates the
// result, and ALWAYS writes it as version n+1: it is for the calls that change
// one variable, file or repository, which mint a version even when nothing
// differs. fn runs inside the transaction with the row locked: it must be quick
// and must not do I/O. Its error is returned unchanged and nothing is written. A
// refused configuration is a *[environments.ValidationError], and a repository
// that is not one of the owner's is one on "repositories[i].repositoryId". A
// deleted or foreign environment is [ErrNotFound]. The owner is a person, who
// writes it; for an organization's see [Store.ChangeEnvironmentAs].
func (s *Store) ChangeEnvironment(ctx context.Context, owner, id uuid.UUID, fn func(*environments.Config) error) (EnvironmentVersion, error) {
	return s.ChangeEnvironmentAs(ctx, owner, owner, id, fn)
}

// ChangeEnvironmentAs is [Store.ChangeEnvironment] on behalf of actor (see
// [Store.CreateEnvironmentAs]).
func (s *Store) ChangeEnvironmentAs(ctx context.Context, actor, owner, id uuid.UUID, fn func(*environments.Config) error) (EnvironmentVersion, error) {
	res, err := s.EditEnvironmentAs(ctx, actor, owner, id, EnvironmentEdit{Config: fn, Always: true})
	return res.Version, err
}

// EditEnvironment applies an [EnvironmentEdit] in one transaction: a rename, a
// new default, a recorded safety answer and a configuration edit succeed or fail
// together. See the lock order in the file header: a rename or a new default
// takes the account's lock first; an edit of the configuration alone takes only
// the environment's row. The owner is a person, who writes it; for an
// organization's see [Store.EditEnvironmentAs].
func (s *Store) EditEnvironment(ctx context.Context, owner, id uuid.UUID, edit EnvironmentEdit) (EnvironmentEditResult, error) {
	return s.EditEnvironmentAs(ctx, owner, owner, id, edit)
}

// EditEnvironmentAs is [Store.EditEnvironment] on behalf of actor (see
// [Store.CreateEnvironmentAs]).
func (s *Store) EditEnvironmentAs(ctx context.Context, actor, owner, id uuid.UUID, edit EnvironmentEdit) (EnvironmentEditResult, error) {
	if edit.Name != nil {
		if err := environments.ValidateName(*edit.Name); err != nil {
			return EnvironmentEditResult{}, err
		}
	}
	var res EnvironmentEditResult
	err := s.runTx(ctx, "edit environment", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockEnvironmentWriterTx(ctx, tx, actor, owner); err != nil {
			return err
		}
		var err error
		res, err = s.editEnvironmentTx(ctx, tx, owner, id, edit, false)
		return err
	})
	if err != nil {
		return EnvironmentEditResult{}, err
	}
	return res, nil
}

// EditDefaultEnvironment is [Store.EditEnvironment] on the account's default
// environment, chosen inside the same transaction: the account's lock is taken
// first, `base` is made when the account has none, the default is read under
// that lock and then edited, so that a request that makes another environment
// the default or deletes this one cannot slip in between. The edit's Name and
// MakeDefault are refused ([ErrInvalidEdit]): they name an environment. The
// result says which one was edited. It is for a person's own environments: an
// organization's is refused ([ErrNotOrgMember]).
func (s *Store) EditDefaultEnvironment(ctx context.Context, owner uuid.UUID, edit EnvironmentEdit) (EnvironmentEditResult, error) {
	if edit.Name != nil || edit.MakeDefault || edit.RefuseUnsetDefault {
		return EnvironmentEditResult{}, ErrInvalidEdit
	}
	var res EnvironmentEditResult
	err := s.runTx(ctx, "edit default environment", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockEnvironmentWriterTx(ctx, tx, owner, owner); err != nil {
			return err
		}
		if err := lockEnvironmentsTx(ctx, tx, owner); err != nil {
			return err
		}
		if err := s.ensureBaseTx(ctx, tx, owner); err != nil {
			return err
		}
		var id uuid.UUID
		if err := tx.QueryRow(ctx,
			`SELECT id FROM environments WHERE owner_id = $1 AND is_default AND deleted_at IS NULL`, owner).Scan(&id); err != nil {
			return fmtError("read default environment", err)
		}
		var err error
		res, err = s.editEnvironmentTx(ctx, tx, owner, id, edit, true)
		return err
	})
	if err != nil {
		return EnvironmentEditResult{}, err
	}
	return res, nil
}

// ErrInvalidEdit is a programmer error: an edit that cannot be applied to the
// default environment.
var ErrInvalidEdit = errors.New("db: edit does not apply to the default environment")

// editEnvironmentTx is the body of [Store.EditEnvironment] and
// [Store.EditDefaultEnvironment]: the lock timeout is set; haveL1 says that the
// account's lock is already held.
func (s *Store) editEnvironmentTx(ctx context.Context, tx pgx.Tx, owner, id uuid.UUID, edit EnvironmentEdit, haveL1 bool) (EnvironmentEditResult, error) {
	var res EnvironmentEditResult
	structural := edit.Name != nil || edit.MakeDefault
	if structural && !haveL1 {
		if err := lockEnvironmentsTx(ctx, tx, owner); err != nil {
			return res, err
		}
	}
	if err := lockEnvironmentRowTx(ctx, tx, owner, id); err != nil {
		return res, err
	}
	if edit.RefuseUnsetDefault && !edit.MakeDefault {
		var isDefault bool
		if err := tx.QueryRow(ctx, `SELECT is_default FROM environments WHERE id = $1`, id).Scan(&isDefault); err != nil {
			return res, fmtError("read environment default", err)
		}
		if isDefault {
			return res, ErrEnvironmentIsDefault
		}
	}
	changed := false
	if edit.Name != nil {
		if _, err := tx.Exec(ctx, `UPDATE environments SET name = $2 WHERE id = $1 AND name <> $2`, id, *edit.Name); err != nil {
			if isUniqueViolation(err, "environments_name_idx") {
				return res, ErrNameTaken
			}
			return res, fmtError("rename environment", err)
		}
		changed = true
	}
	if edit.MakeDefault {
		if _, err := tx.Exec(ctx,
			`UPDATE environments SET is_default = false WHERE owner_id = $1 AND is_default AND id <> $2`, owner, id); err != nil {
			return res, fmtError("clear default environment", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE environments SET is_default = true WHERE id = $1 AND NOT is_default`, id); err != nil {
			return res, fmtError("set default environment", err)
		}
		changed = true
	}
	if edit.AnswerSafety {
		if _, err := tx.Exec(ctx, `UPDATE environments SET safety_answered_at = now() WHERE id = $1`, id); err != nil {
			return res, fmtError("record safety answer", err)
		}
		changed = true
	}
	if edit.Access != nil {
		if err := setAccessTx(ctx, tx, environmentAccess, owner, id, *edit.Access); err != nil {
			return res, err
		}
		changed = true
	}
	latest, err := latestVersionTx(ctx, tx, id)
	if err != nil {
		return res, err
	}
	if edit.Config != nil {
		written, err := s.editConfigTx(ctx, tx, owner, latest, edit)
		if err != nil {
			return res, err
		}
		if written != nil {
			latest, res.NewVersion, changed = *written, true, true
		}
	}
	if changed {
		if _, err := tx.Exec(ctx, `UPDATE environments SET updated_at = now() WHERE id = $1`, id); err != nil {
			return res, fmtError("touch environment", err)
		}
	}
	res.Version = latest
	res.Environment, err = scanEnvironment(tx.QueryRow(ctx, `SELECT `+environmentColumns+environmentFrom+` WHERE e.id = $1`, id))
	if err != nil {
		return res, fmtError("read environment", err)
	}
	return res, nil
}

// editConfigTx runs the caller's function on the latest configuration and
// writes the next version when it differs (or edit.Always). It returns nil
// when nothing was written. The environment's row is locked.
func (s *Store) editConfigTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, latest EnvironmentVersion, edit EnvironmentEdit) (*EnvironmentVersion, error) {
	v, sealed, err := openVersionTx(ctx, tx, owner, `id = $2`, latest.ID)
	if err != nil {
		return nil, err
	}
	before, err := s.openConfig(v, sealed)
	if err != nil {
		return nil, err
	}
	after := before.Clone()
	if err := edit.Config(&after); err != nil {
		return nil, err
	}
	after.Normalize()
	if err := environments.ValidateConfig(after); err != nil {
		return nil, err
	}
	if !edit.Always && after.Equal(before) {
		return nil, nil
	}
	if err := checkRepositoriesTx(ctx, tx, owner, after.Repositories); err != nil {
		return nil, err
	}
	next, err := s.insertVersionTx(ctx, tx, owner, latest.EnvironmentID, latest.Number+1, after)
	if err != nil {
		return nil, err
	}
	return &next, nil
}

// checkRepositoriesTx refuses a repository that is not one of owner's, and
// repositories that can't be cloned next to each other: each one gets the
// directory of its name in the home directory. Names are compared byte by byte,
// as the guest's file system does.
func checkRepositoriesTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, repos []environments.Repository) error {
	if len(repos) == 0 {
		return nil
	}
	want := make([]string, len(repos))
	for i, r := range repos {
		want[i] = r.RepositoryID.String()
	}
	rows, err := tx.Query(ctx, `SELECT id::text, name FROM repositories WHERE owner_id = $1 AND id::text = ANY($2::text[])`, owner, want)
	if err != nil {
		return fmtError("check repositories", err)
	}
	names := map[string]string{}
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			rows.Close()
			return fmtError("check repositories", err)
		}
		names[id] = name
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmtError("check repositories", err)
	}
	taken := map[string]int{}
	for i, id := range want {
		name, ok := names[id]
		rule := ""
		if first, same := taken[name]; !ok {
			rule = "unknown repository"
		} else if !environments.ValidRepositoryDirectory(name) {
			rule = "the repository's name can't be a directory in the home directory"
		} else if same {
			rule = fmt.Sprintf("same directory as repositories[%d]", first)
		}
		if rule != "" {
			return &environments.ValidationError{Field: fmt.Sprintf("repositories[%d].repositoryId", i), Rule: rule}
		}
		taken[name] = i
	}
	return nil
}

// EnvironmentVersions returns the environment's versions, newest first, at most
// limit of them (1 to 1000; 0 means 100). Every change of a variable adds one.
// The environment may be deleted. No contents.
func (s *Store) EnvironmentVersions(ctx context.Context, owner, environment uuid.UUID, limit int) ([]EnvironmentVersion, error) {
	if _, err := s.EnvironmentAny(ctx, owner, environment); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT `+versionColumns+` FROM environment_versions
		WHERE environment_id = $1 AND owner_id = $2 ORDER BY number DESC LIMIT $3`,
		environment, owner, clamp(limit, 1, 1000, 100))
	if err != nil {
		return nil, fmtError("list environment versions", err)
	}
	defer rows.Close()
	var out []EnvironmentVersion
	for rows.Next() {
		v, err := scanEnvironmentVersion(rows)
		if err != nil {
			return nil, fmtError("scan environment version", err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list environment versions", err)
	}
	return slices.Clip(out), nil
}

// EnvironmentVersion returns the metadata of one version by id, also of a
// deleted environment.
func (s *Store) EnvironmentVersion(ctx context.Context, owner, versionID uuid.UUID) (EnvironmentVersion, error) {
	v, err := scanEnvironmentVersion(s.pool.QueryRow(ctx,
		`SELECT `+versionColumns+` FROM environment_versions WHERE id = $1 AND owner_id = $2`, versionID, owner))
	if err != nil {
		return EnvironmentVersion{}, errNoRows("read environment version", err)
	}
	return v, nil
}

// EnvironmentVersionConfig returns the configuration of one version by id,
// decrypted. It also works for a version of a deleted environment: sandboxes
// stay pinned to their version. A sealed value that does not open (the master
// key was replaced, the row was copied) fails closed with the fixed error of the
// sealing code.
func (s *Store) EnvironmentVersionConfig(ctx context.Context, owner, versionID uuid.UUID) (EnvironmentVersion, environments.Config, error) {
	v, sealed, err := openVersionTx(ctx, s.pool, owner, `id = $2`, versionID)
	if err != nil {
		return EnvironmentVersion{}, environments.Config{}, err
	}
	cfg, err := s.openConfig(v, sealed)
	if err != nil {
		return EnvironmentVersion{}, environments.Config{}, err
	}
	return v, cfg, nil
}

// LatestEnvironmentConfig returns the latest version of an environment that is
// not deleted, with its configuration decrypted.
func (s *Store) LatestEnvironmentConfig(ctx context.Context, owner, environment uuid.UUID) (EnvironmentVersion, environments.Config, error) {
	e, err := s.Environment(ctx, owner, environment)
	if err != nil {
		return EnvironmentVersion{}, environments.Config{}, err
	}
	return s.EnvironmentVersionConfig(ctx, owner, e.LatestVersionID)
}
