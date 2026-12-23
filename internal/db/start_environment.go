package db

// The environment of a sandbox: which version it is pinned to, the revisions
// sent to its VM, and what its disk may still hold of another one.
//
// # Pinning
//
// An admission resolves the version inside its own transaction with a plain
// read: the named environment's latest version, or the default one's. The
// locks of environments.go are never taken there. `base` is created before the
// transaction ([Store.ensurePinnable]); an edit, a rename or a delete of the
// environment commits before or after the read and both are valid, because a
// sandbox may be pinned to a version of a deleted environment.
//
// # Revisions
//
// [Store.BeginEnvironment] commits a new revision under the job's claim before
// every ApplyEnvironment call, a repeat included. The node ignores a lower
// revision than the one in force, so a late call of a dead worker never puts an
// older environment in force, and two calls never share a number.
//
// # The disk record
//
// The pin says what a sandbox should get; it does not say what its disk was
// written under. The two differ after a failed start, a stop in the middle of
// one, and every restore. [DiskRecord] is that second fact: BeginEnvironment
// adds the pinned version before the call, a generation copies it when it
// begins, and every restore copies it back.
//
// A scrub empties the record only with the move to ready (DiskScrubbed of
// [TransitionParams] and [FinalizeResumeParams]). Until then the VM can still be
// deleted and made again from its source, and that disk is not scrubbed.
//
// # Locks
//
// BeginEnvironment and RecordEnvironment take the job row FOR SHARE, then the
// sandbox row FOR UPDATE, then write sandbox_setup: the order of every worker
// transaction. Contents are opened after the transaction: versions are
// immutable.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// ErrUnknownEnvironment means a request named an environment the account does
// not have (400 unknown_environment).
var ErrUnknownEnvironment = errors.New("db: unknown environment")

// EnvDelivery says how a sandbox's variables reach its guest.
type EnvDelivery string

const (
	// EnvDeliveryVM is the VM's own env, on a node without the environment
	// feature.
	EnvDeliveryVM EnvDelivery = "vm"
	// EnvDeliveryApplied is ApplyEnvironment.
	EnvDeliveryApplied EnvDelivery = "applied"
	// EnvDeliveryCall is the env of every call: the guest agent is too old for
	// ApplyEnvironment.
	EnvDeliveryCall EnvDelivery = "call"
)

// maxDiskVersions bounds a disk record to its newest versions. What falls off
// costs at most a dangling link: the guest keeps its own list of its links too.
const maxDiskVersions = 32

// DiskRecord is what a disk may hold of an environment.
type DiskRecord struct {
	// Versions are the environment versions that may have left a link or a
	// credential file since the last scrub, oldest first. Nil means it was not
	// recorded (before migration 00026); empty and not nil means none.
	Versions []uuid.UUID
	// Foreign is true while the disk is another account's and not scrubbed.
	Foreign bool
}

// add returns the record with version as its newest.
func (d DiskRecord) add(version uuid.UUID) DiskRecord {
	out := make([]uuid.UUID, 0, len(d.Versions)+1)
	for _, v := range d.Versions {
		if v != version {
			out = append(out, v)
		}
	}
	out = append(out, version)
	d.Versions = out[max(0, len(out)-maxDiskVersions):]
	return d
}

// merge joins two records of one disk, read at different times.
func (d DiskRecord) merge(o DiskRecord) DiskRecord {
	out := DiskRecord{Versions: d.Versions, Foreign: d.Foreign || o.Foreign}
	if len(o.Versions) == 0 {
		if o.Versions == nil && len(d.Versions) == 0 {
			out.Versions = nil // not recorded once is not recorded
		}
		return out
	}
	for _, v := range o.Versions {
		out = out.add(v)
	}
	return out
}

// uuidTexts and parseUUIDs convert an uuid[] column, read and written as text[],
// keeping nil (NULL) apart from empty.
func uuidTexts(ids []uuid.UUID) []string {
	if ids == nil {
		return nil
	}
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

func parseUUIDs(texts []string) ([]uuid.UUID, error) {
	if texts == nil {
		return nil, nil
	}
	out := make([]uuid.UUID, len(texts))
	for i, text := range texts {
		id, err := uuid.Parse(text)
		if err != nil {
			return nil, errors.New("db: corrupt disk record")
		}
		out[i] = id
	}
	return out, nil
}

// EnvironmentChoice is what a request says about the environment.
type EnvironmentChoice struct {
	// Name names an environment of the account; its latest version is pinned.
	// Empty means the default one on a create, and no change on a resume or a
	// fork. It is checked even when NoEnv wins.
	Name string
	// NoEnv asks for a sandbox without an environment. It is one-way.
	NoEnv bool
}

// SetupInput is what a create hands to the first start.
type SetupInput struct {
	// Files are written once, before the sandbox is ready.
	Files []SetupFile
	// Script runs once, after it is ready.
	Script string
}

// SetupFile is one file of [SetupInput]. Path is absolute and clean, under
// /home/user or /tmp. Content is the file's bytes, whatever encoding the request
// used.
type SetupFile struct {
	Path    string `json:"path"`
	Content []byte `json:"content"`
}

// Format writes the sizes for every verb: the contents are secret.
func (f SetupFile) Format(s fmt.State, _ rune) {
	fmt.Fprintf(s, "db.SetupFile{path:%d bytes content:%d bytes}", len(f.Path), len(f.Content))
}

// Format writes the sizes for every verb: the contents are secret.
func (i SetupInput) Format(s fmt.State, _ rune) {
	fmt.Fprintf(s, "db.SetupInput{files:%d script:%d bytes}", len(i.Files), len(i.Script))
}

// ensurePinnable makes sure the account has a default environment to pin. Call
// it before the admission's transaction: creating `base` takes the account's
// environments lock.
func (s *Store) ensurePinnable(ctx context.Context, owner uuid.UUID, c EnvironmentChoice) error {
	if c.NoEnv || c.Name != "" {
		return nil
	}
	_, err := s.DefaultEnvironment(ctx, owner)
	return err
}

// resolveEnvironmentTx returns the latest version of the named environment, or
// of the default one for an empty name. An unknown name is
// [ErrUnknownEnvironment].
func resolveEnvironmentTx(ctx context.Context, q rowQuerier, owner uuid.UUID, name string) (EnvironmentVersion, error) {
	where, args := `e.is_default`, []any{owner}
	if name != "" {
		where, args = `e.name = $2`, append(args, name)
	}
	var id uuid.UUID
	err := q.QueryRow(ctx, `
		SELECT e.id FROM environments e
		WHERE e.owner_id = $1 AND e.deleted_at IS NULL AND `+where, args...).Scan(&id)
	switch {
	case errors.Is(err, pgx.ErrNoRows) && name != "":
		return EnvironmentVersion{}, ErrUnknownEnvironment
	case err != nil:
		return EnvironmentVersion{}, fmtError("resolve environment", err)
	}
	return latestVersionTx(ctx, q, id)
}

// environmentPin is the environment part of a sandbox row an admission writes.
type environmentPin struct {
	version *EnvironmentVersion // nil: none
	noEnv   bool
}

// versionID is the pinned version's id as a query argument.
func (p environmentPin) versionID() any {
	if p.version == nil {
		return nil
	}
	return p.version.ID
}

// pinCreateTx decides the pin of a create. inherited is the noEnv of the copy
// it restores: a copy of a noEnv sandbox is noEnv.
func pinCreateTx(ctx context.Context, q rowQuerier, owner uuid.UUID, c EnvironmentChoice, inherited bool) (environmentPin, error) {
	noEnv := c.NoEnv || inherited
	if noEnv && c.Name == "" {
		return environmentPin{noEnv: true}, nil
	}
	v, err := resolveEnvironmentTx(ctx, q, owner, c.Name)
	if err != nil {
		return environmentPin{}, err
	}
	if noEnv {
		return environmentPin{noEnv: true}, nil
	}
	return environmentPin{version: &v}, nil
}

// pinChangeTx decides the pin of a resume or a fork from the one the sandbox (or
// the source) has.
func pinChangeTx(ctx context.Context, q rowQuerier, owner uuid.UUID, c EnvironmentChoice, current *uuid.UUID, noEnv bool) (environmentPin, error) {
	if c.Name != "" || c.NoEnv || noEnv {
		if c.Name == "" {
			return environmentPin{noEnv: true}, nil
		}
		return pinCreateTx(ctx, q, owner, c, noEnv)
	}
	if current == nil {
		return environmentPin{}, nil // from before migration 00026: stays unpinned
	}
	v, err := scanEnvironmentVersion(q.QueryRow(ctx,
		`SELECT `+versionColumns+` FROM environment_versions WHERE id = $1 AND owner_id = $2`, *current, owner))
	if err != nil {
		return environmentPin{}, errNoRows("read pinned environment version", err)
	}
	return environmentPin{version: &v}, nil
}

// checkMergedEnvTx refuses a per-sandbox env that, over the pinned version's
// variables, breaks the limits of the node contract: a
// *[environments.ValidationError], so the request fails and not the start. env
// is only called when the version has variables.
func (s *Store) checkMergedEnvTx(ctx context.Context, q rowQuerier, pin environmentPin, env func() (map[string]string, error)) error {
	if pin.version == nil || pin.version.EnvBytes == 0 {
		return nil // the per-sandbox env alone has smaller limits
	}
	v, sealed, err := openVersionTx(ctx, q, pin.version.OwnerID, `id = $2`, pin.version.ID)
	if err != nil {
		return err
	}
	cfg, err := s.openConfig(v, sealed)
	if err != nil {
		return err
	}
	vars, err := cfg.Variables()
	if err != nil {
		return err
	}
	own, err := env()
	if err != nil {
		return err
	}
	_, err = environments.MergeVariables(vars, own)
	return err
}

// sealedSandboxEnv opens a sandbox's sealed per-sandbox env.
func (s *Store) sealedSandboxEnv(sealed []byte, owner uuid.UUID, sandboxID string) (map[string]string, error) {
	if sealed == nil {
		return map[string]string{}, nil
	}
	if s.env.gcm == nil {
		return nil, errStoreNotMigrated
	}
	plain, err := s.env.open(sealed, aad(owner, sandboxID, "env"))
	if err != nil {
		return nil, err
	}
	return decodeEnv(plain)
}

// copiedDisk is what a generation or a saved copy says about its disk, and the
// monitoring setting of the sandbox it was made from.
type copiedDisk struct {
	owner      uuid.UUID
	record     DiskRecord
	noEnv      bool
	version    *uuid.UUID
	monitoring bool
}

// recordFor is the disk record of a sandbox of owner that restores the copy.
func (c copiedDisk) recordFor(owner uuid.UUID) DiskRecord {
	r := c.record
	r.Foreign = r.Foreign || c.owner != owner
	return r
}

// monitoringFor is the monitoring setting of a sandbox of owner that is made
// from the copy and whose create does not say one. A copy of the same account
// hands its setting on, however the create named it; one of another account gives
// the default, so that nothing tells what the source had.
func (c copiedDisk) monitoringFor(owner uuid.UUID) bool {
	return c.owner != owner || c.monitoring
}

func scanCopiedDisk(op string, row pgx.Row) (copiedDisk, error) {
	var (
		c        copiedDisk
		versions []string
		noEnv    *bool
	)
	err := row.Scan(&c.owner, &c.version, &noEnv, &versions, &c.record.Foreign, &c.monitoring)
	if err != nil {
		return copiedDisk{}, errNoRows(op, err)
	}
	c.noEnv = noEnv != nil && *noEnv
	c.record.Versions, err = parseUUIDs(versions)
	return c, err
}

const copiedDiskCols = `owner_id, environment_version_id, no_env, disk_env_versions::text[], disk_foreign, monitoring`

// generationDiskTx reads the disk record of a generation the caller has locked.
func generationDiskTx(ctx context.Context, q rowQuerier, id uuid.UUID) (copiedDisk, error) {
	return scanCopiedDisk("read generation disk record",
		q.QueryRow(ctx, `SELECT `+copiedDiskCols+` FROM snapshots WHERE id = $1`, id))
}

// savedDiskTx reads the disk record of a node-local saved copy.
func savedDiskTx(ctx context.Context, q rowQuerier, id uuid.UUID) (copiedDisk, error) {
	return scanCopiedDisk("read saved snapshot disk record",
		q.QueryRow(ctx, `SELECT `+copiedDiskCols+` FROM saved_snapshots WHERE id = $1`, id))
}

// savedMonitoringTx replaces the monitoring setting of a generation with that of
// the saved copy the create named, when that still points at the generation: the
// save may have been accepted before or after the generation was cut, and the
// copy has the setting of its own acceptance.
func savedMonitoringTx(ctx context.Context, q rowQuerier, c *copiedDisk, saved *uuid.UUID, generation uuid.UUID) error {
	if saved == nil {
		return nil
	}
	err := q.QueryRow(ctx, `
		SELECT monitoring FROM saved_snapshots
		WHERE id = $1 AND generation_id = $2 AND owner_id = $3`, *saved, generation, c.owner).Scan(&c.monitoring)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmtError("read saved snapshot monitoring", err)
	}
	return nil
}

// sandboxDiskTx reads the disk record of a sandbox.
func sandboxDiskTx(ctx context.Context, q rowQuerier, id string) (copiedDisk, error) {
	return scanCopiedDisk("read sandbox disk record",
		q.QueryRow(ctx, `SELECT `+copiedDiskCols+` FROM sandboxes WHERE id = $1`, id))
}

// restoreDiskTx gives the locked sandbox the disk record of the generation it
// will restore: the disk it had is given up. A generation of a noEnv sandbox
// never makes one noEnv here; the callers that inherit it do so themselves.
func restoreDiskTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, generation uuid.UUID) (DiskRecord, error) {
	c, err := generationDiskTx(ctx, tx, generation)
	if err != nil {
		return DiskRecord{}, err
	}
	r := c.recordFor(owner)
	if _, err := tx.Exec(ctx,
		`UPDATE sandboxes SET disk_env_versions = $2::text[]::uuid[], disk_foreign = $3 WHERE id = $1`,
		sandboxID, uuidTexts(r.Versions), r.Foreign); err != nil {
		return DiskRecord{}, fmtError("restore disk record", err)
	}
	return r, nil
}

// saveDiskTx records what is known now about the disk a node-local save copies.
// It is called when the save is accepted and when it completes, because the
// sandbox can start again under another environment in between; the two are
// joined. The monitoring setting is the one at the acceptance.
func saveDiskTx(ctx context.Context, tx pgx.Tx, sandboxID string, snapshot uuid.UUID, join bool) error {
	now, err := sandboxDiskTx(ctx, tx, sandboxID)
	if err != nil {
		return err
	}
	if join {
		before, err := savedDiskTx(ctx, tx, snapshot)
		if err != nil {
			return err
		}
		now.record = before.record.merge(now.record)
		now.noEnv = now.noEnv || before.noEnv
		now.monitoring = before.monitoring
	}
	if now.noEnv {
		now.version = nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE saved_snapshots SET environment_version_id = $2, no_env = $3,
			disk_env_versions = $4::text[]::uuid[], disk_foreign = $5, monitoring = $6
		WHERE id = $1`,
		snapshot, now.version, now.noEnv, uuidTexts(now.record.Versions), now.record.Foreign, now.monitoring); err != nil {
		return fmtError("record saved snapshot disk", err)
	}
	return nil
}

// JobClaim is a worker's live claim of a job.
type JobClaim struct {
	JobID  uuid.UUID
	Worker string
	Token  uuid.UUID
}

// EnvironmentPlan is one ApplyEnvironment call: its revision is committed, its
// contents are decrypted. It prints as counts and sizes only.
type EnvironmentPlan struct {
	Revision uint64
	// Env are the variables: the environment's under the per-sandbox ones.
	Env map[string]string
	// Files are the secret files, at paths relative to /home/user.
	Files []environments.SecretFile
	// LeftOut are the secret files that are not among Files because their
	// repository is not there (see respectRepositories).
	LeftOut []SetupResult
	// InRepositories are the paths of those Files that are in a repository's
	// directory. The caller looks for links on the way to them.
	InRepositories []string
	// GitCredentials turns the guest's git credential helper on.
	GitCredentials bool
	// Scrub is true when the disk may hold something of another environment or
	// account. ScrubPaths are the secret file paths it may hold, which can be
	// another account's: they go to the node and nowhere else.
	Scrub      bool
	ScrubPaths []string
	// MissingVersions counts versions of the disk record that no longer exist:
	// their paths are unknown.
	MissingVersions int
	// EndsAt is set for an upgrade: the database time by which its outcome must
	// be recorded (see [UpgradeTarget]).
	EndsAt time.Time
	// CredentialsWithheld is true when the variables of the AI credential
	// profile were left out because they do not fit with the sandbox's own
	// within the limits of the node contract.
	CredentialsWithheld bool
	// AIProxyUnavailable is true when the sandbox is to get placeholders of
	// the AI credentials proxy and this server has proxy mode off (no
	// -aiproxy.guest-url or no placeholder key): it gets nothing from its
	// profile, never the keys themselves.
	AIProxyUnavailable bool
}

// A plan holds the values of variables and secret files, AI keys among them.
// Every way of printing it gives the revision and the counts and nothing else:
// fmt with any verb (Format, String), log/slog with any handler (LogValue;
// slog's JSON handler would otherwise encode the struct field by field), and
// JSON (MarshalJSON).

// planSummary is what a plan prints: no value, no name, no path.
type planSummary struct {
	Revision            uint64 `json:"revision"`
	Env                 int    `json:"env"`
	Files               int    `json:"files"`
	Git                 bool   `json:"git"`
	Scrub               bool   `json:"scrub"`
	ScrubPaths          int    `json:"scrubPaths"`
	Missing             int    `json:"missing"`
	CredentialsWithheld bool   `json:"credentialsWithheld"`
}

func (p EnvironmentPlan) summary() planSummary {
	return planSummary{
		Revision: p.Revision, Env: len(p.Env), Files: len(p.Files), Git: p.GitCredentials, Scrub: p.Scrub,
		ScrubPaths: len(p.ScrubPaths), Missing: p.MissingVersions, CredentialsWithheld: p.CredentialsWithheld,
	}
}

// String gives the revision and the counts.
func (p EnvironmentPlan) String() string {
	m := p.summary()
	return fmt.Sprintf("db.EnvironmentPlan{revision:%d env:%d files:%d git:%t scrub:%t scrubPaths:%d missing:%d credentialsWithheld:%t}",
		m.Revision, m.Env, m.Files, m.Git, m.Scrub, m.ScrubPaths, m.Missing, m.CredentialsWithheld)
}

// Format writes [EnvironmentPlan.String] for every verb, %#v included.
func (p EnvironmentPlan) Format(s fmt.State, _ rune) { fmt.Fprint(s, p.String()) }

// LogValue is the revision and the counts, for every slog handler.
func (p EnvironmentPlan) LogValue() slog.Value {
	m := p.summary()
	return slog.GroupValue(
		slog.Uint64("revision", m.Revision), slog.Int("env", m.Env), slog.Int("files", m.Files),
		slog.Bool("git", m.Git), slog.Bool("scrub", m.Scrub), slog.Int("scrubPaths", m.ScrubPaths),
		slog.Int("missing", m.Missing), slog.Bool("credentialsWithheld", m.CredentialsWithheld))
}

// MarshalJSON encodes the revision and the counts.
func (p EnvironmentPlan) MarshalJSON() ([]byte, error) { return json.Marshal(p.summary()) }

// versionNeedsNode reports whether only a node with the environment feature can
// give a sandbox what the version passes: variables, secret files, git when
// the account has a credential, or AI credentials (keys or placeholders) when
// its profile holds one.
// It reads flags and sizes and opens nothing.
func versionNeedsNode(ctx context.Context, q rowQuerier, owner uuid.UUID, version *uuid.UUID) (bool, error) {
	if version == nil {
		return false, nil
	}
	var needs bool
	err := q.QueryRow(ctx, `
		SELECT NOT v.safe_for_third_parties AND (
			v.pass_secrets AND (v.env_bytes > 0 OR v.file_count > 0)
			OR v.pass_github AND EXISTS (SELECT 1 FROM git_credentials WHERE owner_id = $2))
		OR (v.pass_agents_credentials AND NOT v.safe_for_third_parties
		    OR v.proxy_ai_credentials AND v.safe_for_third_parties) AND EXISTS (
				SELECT 1 FROM credential_profiles p
				WHERE p.owner_id = $2
				  AND CASE WHEN v.credential_profile_id IS NULL THEN p.is_default ELSE p.id = v.credential_profile_id END
				  AND (EXISTS (SELECT 1 FROM credential_accounts a WHERE a.profile_id = p.id AND a.active)
				       OR EXISTS (SELECT 1 FROM custom_apis c WHERE c.profile_id = p.id)))
		FROM environment_versions v WHERE v.id = $1 AND v.owner_id = $2`, *version, owner).Scan(&needs)
	if err != nil {
		return false, errNoRows("read what an environment needs", err)
	}
	return needs, nil
}

// SandboxNeedsEnvironment reports whether a live sandbox can only start on a node
// with the environment feature: its environment passes something, or its disk
// must be scrubbed, which includes a copy that BeginEnvironment would mark
// (foreignDisk). Any other sandbox also starts on a node without it.
func (s *Store) SandboxNeedsEnvironment(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error) {
	sbx, err := s.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		return false, err
	}
	if sbx.Disk.Foreign, err = foreignDisk(ctx, s.pool, sbx); err != nil {
		return false, err
	}
	if scrub, err := needsScrub(ctx, s.pool, sbx); err != nil || scrub {
		return scrub, err
	}
	return versionNeedsNode(ctx, s.pool, owner, sbx.EnvironmentVersionID)
}

// BeginEnvironment commits the next revision of a sandbox's environment under
// the job's claim and returns the call to make with it. Every call needs its
// own, a repeat too. Before the call, the pinned version joins the disk record,
// because a call that fails half way leaves its links. A copy of another account's
// disk that the build before admitted is marked as one here (foreignDisk).
//
// A lapsed claim answers [ErrJobNotLeased], a deleted sandbox [ErrNotFound], and
// another lifecycle generation or a state in which nothing may be applied
// (stopping, stopped, error) [ErrConflict]. It does not change the row's
// version, so it never makes a PATCH or a stop lose its optimistic lock.
func (s *Store) BeginEnvironment(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64) (EnvironmentPlan, error) {
	return s.beginEnvironment(ctx, claim, owner, sandboxID, generation, nil)
}

// beginEnvironment is [Store.BeginEnvironment] and [Store.BeginUpgrade]: with a
// target the plan, the disk record and the scrub decision are those of the target
// version, and the row's mark says the call may put it in force.
func (s *Store) beginEnvironment(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, up *UpgradeTarget) (EnvironmentPlan, error) {
	if owner == uuid.Nil() {
		return EnvironmentPlan{}, ErrNoOwner
	}
	var (
		plan   EnvironmentPlan
		sbx    Sandbox
		sealed []byte
	)
	err := s.runTx(ctx, "begin environment", func(ctx context.Context, tx pgx.Tx) error {
		plan = EnvironmentPlan{}
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockJobFenceTx(ctx, tx, claim.JobID, claim.Worker, claim.Token, owner, sandboxID); err != nil {
			return err
		}
		var err error
		if sbx, err = sandboxRowForUpdateTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if sbx.LifecycleGeneration != generation || !environmentState(sbx.State) {
			return ErrConflict
		}
		var marker *uuid.UUID
		if up != nil {
			if !readyishState(sbx.State) {
				return ErrConflict
			}
			if err := upgradeAllowedTx(ctx, tx, sbx, *up); err != nil {
				return err
			}
			marker = &up.Version
			sbx.EnvironmentVersionID = marker // the plan, the record and the scrub are the target's
		}
		if sbx.Disk.Foreign, err = foreignDisk(ctx, tx, sbx); err != nil {
			return err
		}
		if plan.Scrub, err = needsScrub(ctx, tx, sbx); err != nil {
			return err
		}
		record := sbx.Disk
		if sbx.EnvironmentVersionID != nil {
			record = record.add(*sbx.EnvironmentVersionID)
		}
		var (
			revision int64
			now      time.Time
		)
		if err := tx.QueryRow(ctx, `
			UPDATE sandboxes SET environment_revision = environment_revision + 1,
				disk_env_versions = $2::text[]::uuid[], disk_foreign = $3,
				env_applying_version_id = COALESCE($4::uuid, env_applying_version_id), updated_at = now()
			WHERE id = $1
			RETURNING environment_revision, env_sealed, clock_timestamp()`,
			sandboxID, uuidTexts(record.Versions), record.Foreign, marker).Scan(&revision, &sealed, &now); err != nil {
			return fmtError("begin environment revision", err)
		}
		plan.Revision = uint64(revision)
		if up != nil {
			plan.EndsAt = now.Add(up.Budget)
		}
		return setupStepTx(ctx, tx, owner, sandboxID, generation, SetupApplying, "")
	})
	if err != nil {
		return EnvironmentPlan{}, err
	}
	if err := s.fillPlan(ctx, &plan, sbx, sealed); err != nil {
		return EnvironmentPlan{}, err
	}
	if err := s.respectRepositories(ctx, &plan, sbx); err != nil {
		return EnvironmentPlan{}, err
	}
	return plan, nil
}

// fillPlan opens what the plan applies and removes.
func (s *Store) fillPlan(ctx context.Context, plan *EnvironmentPlan, sbx Sandbox, sealed []byte) error {
	own, err := s.sealedSandboxEnv(sealed, sbx.OwnerID, sbx.ID)
	if err != nil {
		return err
	}
	var (
		vars, delivered map[string]string
		proxied         bool
	)
	if sbx.EnvironmentVersionID != nil {
		_, cfg, err := s.EnvironmentVersionConfig(ctx, sbx.OwnerID, *sbx.EnvironmentVersionID)
		if err != nil {
			return err
		}
		if vars, err = cfg.Variables(); err != nil {
			return err
		}
		passes := cfg.Effective()
		if passes.Secrets {
			plan.Files = cfg.SecretFiles
		}
		plan.GitCredentials = passes.Github
		mode, err := s.aiDeliveryOf(ctx, sbx, cfg)
		if err != nil {
			return err
		}
		switch mode {
		case aiDeliverKeys:
			delivered, err = s.credentialVariables(ctx, sbx.OwnerID, cfg, ownNames(vars, own))
		case aiDeliverProxy:
			// Placeholders and the proxy's URLs, never a key
			// (ai_placeholders.go).
			delivered, err = s.proxyVariables(ctx, sbx, cfg, ownNames(vars, own))
			proxied = true
		case aiDeliverProxyOff:
			plan.AIProxyUnavailable = true
		}
		if err != nil {
			return err
		}
	}
	if !proxied {
		// A sandbox that gets no placeholders has none valid.
		if err := revokeSandboxAIPlaceholdersTx(ctx, s.pool, sbx.OwnerID, sbx.ID); err != nil {
			return err
		}
	}
	if plan.Env, err = environments.MergeVariables(vars, own); err != nil {
		return err
	}
	// The AI credentials go under the environment's variables and the
	// sandbox's own (credential_delivery.go), and only when they fit with
	// them: a profile never makes a sandbox's environment too large.
	if len(delivered) > 0 {
		with, err := environments.MergeVariables(delivered, plan.Env)
		if err != nil {
			plan.CredentialsWithheld = true
			if proxied {
				// Not delivered: not valid either.
				if err := revokeSandboxAIPlaceholdersTx(ctx, s.pool, sbx.OwnerID, sbx.ID); err != nil {
					return err
				}
			}
		} else {
			plan.Env = with
		}
	}
	if plan.Scrub {
		plan.ScrubPaths, plan.MissingVersions, err = s.secretPaths(ctx, sbx.Disk.Versions)
	}
	return err
}

// environmentState reports whether an environment may be applied in a state: a
// start, or a running sandbox whose VM lost its RAM.
func environmentState(state SandboxState) bool {
	return StartingState(state) || readyishState(state)
}

// foreignDisk reports whether the sandbox's disk is another account's. The row
// says so, except for a copy made through a share code by a server of the
// build before migration 00026 after that migration ran: that server does not know
// the column. Such a copy is in its first start and has neither a pin nor noEnv,
// which every create of this build sets. A share that is gone counts as another
// account's. A copy that was ready once is never one of them: its owner has worked
// in it, and a scrub removes files whoever wrote them.
func foreignDisk(ctx context.Context, q rowQuerier, sbx Sandbox) (bool, error) {
	if sbx.Disk.Foreign || !StartingState(sbx.State) || sbx.LifecycleGeneration != 0 ||
		sbx.EnvironmentVersionID != nil || sbx.NoEnv {
		return sbx.Disk.Foreign, nil
	}
	var foreign bool
	if err := q.QueryRow(ctx, `
		SELECT from_share_id IS NOT NULL AND NOT EXISTS (
			SELECT 1 FROM snapshot_shares sh WHERE sh.id = from_share_id AND sh.owner_id = sandboxes.owner_id)
		FROM sandboxes WHERE id = $1`, sbx.ID).Scan(&foreign); err != nil {
		return false, fmtError("read the share of a copy", err)
	}
	return foreign, nil
}

// needsScrub decides whether the sandbox's disk must be scrubbed before
// anyone gets in: it is another account's, the sandbox is noEnv and something
// was or may have been written, or a recorded version is of another environment
// than the pinned one, or passed secrets that the pinned one withholds as safe
// for third parties. A disk of the same account that has no record is taken as
// written under the same environment: a scrub removes the user's own files too,
// so it never runs without a reason.
func needsScrub(ctx context.Context, q rowQuerier, sbx Sandbox) (bool, error) {
	switch {
	case sbx.Disk.Foreign:
		return true, nil
	case sbx.NoEnv:
		return sbx.Disk.Versions == nil || len(sbx.Disk.Versions) > 0, nil
	case sbx.EnvironmentVersionID == nil || len(sbx.Disk.Versions) == 0:
		return false, nil
	}
	// A version that is gone is not counted as the same environment.
	var same int
	if err := q.QueryRow(ctx, `
		SELECT count(*) FROM environment_versions d, environment_versions p
		WHERE p.id = $1 AND d.id::text = ANY ($2::text[])
		  AND d.environment_id = p.environment_id
		  AND (d.safe_for_third_parties OR NOT p.safe_for_third_parties)`,
		*sbx.EnvironmentVersionID, uuidTexts(sbx.Disk.Versions)).Scan(&same); err != nil {
		return false, fmtError("compare disk record", err)
	}
	return same != len(sbx.Disk.Versions), nil
}

// secretPaths returns the secret file paths the versions could have linked,
// sorted and without duplicates, and how many of the versions no longer exist.
// The versions may be another account's: nothing but the node may see the result.
func (s *Store) secretPaths(ctx context.Context, versions []uuid.UUID) (paths []string, missing int, err error) {
	for _, id := range versions {
		var (
			owner uuid.UUID
			files int
		)
		err := s.pool.QueryRow(ctx,
			`SELECT owner_id, file_count FROM environment_versions WHERE id = $1`, id).Scan(&owner, &files)
		if errors.Is(err, pgx.ErrNoRows) {
			missing++
			continue
		}
		if err != nil {
			return nil, 0, fmtError("read disk record version", err)
		}
		if files == 0 {
			continue
		}
		_, cfg, err := s.EnvironmentVersionConfig(ctx, owner, id)
		if errors.Is(err, ErrNotFound) {
			missing++
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		if !cfg.Effective().Secrets {
			continue
		}
		for _, f := range cfg.SecretFiles {
			paths = append(paths, f.Path)
		}
	}
	slices.Sort(paths)
	return slices.Compact(paths), missing, nil
}

// scrubbedDiskTx records that the locked sandbox's disk was scrubbed and then got
// the pinned version: what it holds now. An unpinned sandbox records nothing.
func scrubbedDiskTx(ctx context.Context, tx pgx.Tx, sandboxID string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE sandboxes SET disk_foreign = false, disk_env_versions = CASE
			WHEN environment_version_id IS NOT NULL THEN ARRAY[environment_version_id]
			WHEN no_env THEN '{}'::uuid[] END
		WHERE id = $1`, sandboxID); err != nil {
		return fmtError("record scrubbed disk", err)
	}
	return nil
}

// EnvironmentRecord is the outcome of one ApplyEnvironment call, or of the
// replacement an old node or guest gets.
type EnvironmentRecord struct {
	LifecycleGeneration int64
	// Revision is the one the call carried. Zero records a boot on a node
	// without the feature, which has none.
	Revision uint64
	Delivery EnvDelivery
	// Scrubbed is true when the disk was scrubbed, all its paths included. It
	// empties the disk record of a running sandbox; a start does that when it
	// moves to ready.
	Scrubbed bool
	// Results are the secret files that were not written.
	Results []SetupResult
	// PinTo and EndsAt are those of an upgrade's record: the pin moves to PinTo in
	// the same statement, if the mark still names it and the database time is
	// before EndsAt ([EnvironmentPlan].EndsAt).
	PinTo  *uuid.UUID
	EndsAt time.Time
}

// RecordEnvironment stores that an environment is in force, under the job's
// claim. A sandbox in provisioning moves to provisioned with its state event;
// any other state stays. An [ErrConflict] means the outcome is no longer this
// worker's to record: a newer revision, another lifecycle generation, or a stop
// that was accepted meanwhile. Other errors are those of
// [Store.BeginEnvironment].
func (s *Store) RecordEnvironment(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, r EnvironmentRecord) (Sandbox, error) {
	if owner == uuid.Nil() {
		return Sandbox{}, ErrNoOwner
	}
	results, err := s.sealResults(r.Results, owner, sandboxID)
	if err != nil {
		return Sandbox{}, err
	}
	var out Sandbox
	err = s.runTx(ctx, "record environment", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockJobFenceTx(ctx, tx, claim.JobID, claim.Worker, claim.Token, owner, sandboxID); err != nil {
			return err
		}
		sbx, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		if sbx.LifecycleGeneration != r.LifecycleGeneration || !environmentState(sbx.State) ||
			r.Revision != 0 && sbx.EnvironmentRevision != int64(r.Revision) {
			return ErrConflict
		}
		if r.PinTo != nil {
			if err := movePinTx(ctx, tx, sbx, r); err != nil {
				return err
			}
		}
		if r.Scrubbed && !StartingState(sbx.State) {
			if err := scrubbedDiskTx(ctx, tx, sandboxID); err != nil {
				return err
			}
		}
		out, err = scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET env_delivery = $2, env_applying_version_id = NULL,
				version = version + CASE WHEN state = 'provisioning' THEN 1 ELSE 0 END,
				state = CASE WHEN state = 'provisioning' THEN 'provisioned' ELSE state END,
				updated_at = now()
			WHERE id = $1
			RETURNING `+sandboxCols,
			sandboxID, r.Delivery))
		if err != nil {
			return fmtError("record environment", err)
		}
		if err := setupStepTx(ctx, tx, owner, sandboxID, r.LifecycleGeneration, SetupApplied, ""); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE sandbox_setup SET results_sealed = $2 WHERE sandbox_id = $1`,
			sandboxID, results); err != nil {
			return fmtError("record environment results", err)
		}
		if out.State != sbx.State {
			return insertStateEventTx(ctx, tx, out, sbx.State, EventInput{})
		}
		return nil
	})
	if err != nil {
		return Sandbox{}, err
	}
	return out, nil
}

// CheckOpenIngress reports whether the ingress may still be opened by the holder
// of claim: the claim is live, and the sandbox is in the same lifecycle
// generation, not stopping, and at revision (zero: not compared). It is asked
// directly before every attempt, because the node takes a call that arrives
// after a new start as meant for that start. [ErrJobNotLeased], [ErrNotFound]
// and [ErrConflict] all mean: do not open.
func (s *Store) CheckOpenIngress(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, revision uint64) error {
	var (
		live    bool
		state   SandboxState
		gen     int64
		current int64
	)
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1 AND `+jobFence+`), state, lifecycle_generation, environment_revision
		FROM sandboxes WHERE id = $4 AND owner_id = $5 AND deleted_at IS NULL`,
		claim.JobID, claim.Worker, claim.Token, sandboxID, owner).Scan(&live, &state, &gen, &current)
	switch {
	case err != nil:
		return errNoRows("check open ingress", err)
	case !live:
		return ErrJobNotLeased
	case gen != generation || !environmentState(state) || revision != 0 && current != int64(revision):
		return ErrConflict
	}
	return nil
}

// SandboxCallEnv returns the variables to send with each call into a sandbox
// whose guest agent is too old for ApplyEnvironment, and nil for every other
// sandbox.
func (s *Store) SandboxCallEnv(ctx context.Context, owner uuid.UUID, sandboxID string) (map[string]string, error) {
	var (
		delivery EnvDelivery
		version  *uuid.UUID
		sealed   []byte
	)
	err := s.pool.QueryRow(ctx, `
		SELECT env_delivery, environment_version_id, env_sealed FROM sandboxes
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`, sandboxID, owner).Scan(&delivery, &version, &sealed)
	if err != nil {
		return nil, errNoRows("read call env", err)
	}
	if delivery != EnvDeliveryCall {
		return nil, nil
	}
	var plan EnvironmentPlan
	if err := s.fillPlan(ctx, &plan, Sandbox{ID: sandboxID, OwnerID: owner, EnvironmentVersionID: version}, sealed); err != nil {
		return nil, err
	}
	return plan.Env, nil
}

// EnvironmentLabel is what an answer shows of a pinned version.
type EnvironmentLabel struct {
	Name   string
	Number int
}

// EnvironmentLabels returns the current environment name and the number of each
// version. A version whose environment was deleted has no entry.
func (s *Store) EnvironmentLabels(ctx context.Context, owner uuid.UUID, versions []uuid.UUID) (map[uuid.UUID]EnvironmentLabel, error) {
	out := make(map[uuid.UUID]EnvironmentLabel, len(versions))
	if len(versions) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT v.id, e.name, v.number FROM environment_versions v
		JOIN environments e ON e.id = v.environment_id AND e.deleted_at IS NULL
		WHERE v.owner_id = $1 AND v.id = ANY ($2::text[]::uuid[])`, owner, uuidTexts(versions))
	if err != nil {
		return nil, fmtError("environment labels", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id uuid.UUID
			l  EnvironmentLabel
		)
		if err := rows.Scan(&id, &l.Name, &l.Number); err != nil {
			return nil, fmtError("environment labels", err)
		}
		out[id] = l
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("environment labels", err)
	}
	return out, nil
}

// SandboxCounts returns how many of the account's active sandboxes (the states
// the active sandbox cap counts) are pinned to each version of an environment. A
// version without one has no entry.
func (s *Store) SandboxCounts(ctx context.Context, owner, environment uuid.UUID) (map[uuid.UUID]int, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.environment_version_id, count(*) FROM sandboxes s
		JOIN environment_versions v ON v.id = s.environment_version_id
		WHERE s.owner_id = $1 AND v.environment_id = $2
		  AND s.deleted_at IS NULL AND s.state = ANY ($3)
		GROUP BY s.environment_version_id`, owner, environment, activeStates)
	if err != nil {
		return nil, fmtError("count sandboxes by environment version", err)
	}
	defer rows.Close()
	out := map[uuid.UUID]int{}
	for rows.Next() {
		var (
			id uuid.UUID
			n  int
		)
		if err := rows.Scan(&id, &n); err != nil {
			return nil, fmtError("count sandboxes by environment version", err)
		}
		out[id] = n
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("count sandboxes by environment version", err)
	}
	return out, nil
}

// GitPin is what the git credential route needs to know about a sandbox: the
// version it is pinned to and the latest one of the same environment, which are
// the same until the environment changes. It is metadata without contents.
type GitPin struct {
	Pinned, Latest EnvironmentVersion
}

// SandboxGitPin returns the git pin of a live sandbox of the account, read in one
// statement. A sandbox without a pin, with noEnv or with a deleted environment has
// none: [ErrNotFound], as for one that is not there.
func (s *Store) SandboxGitPin(ctx context.Context, owner uuid.UUID, sandboxID string) (GitPin, error) {
	rows, err := s.pool.Query(ctx, `
		WITH pin AS (
			SELECT p.id, p.environment_id FROM sandboxes s
			JOIN environment_versions p ON p.id = s.environment_version_id AND p.owner_id = s.owner_id
			JOIN environments e ON e.id = p.environment_id AND e.deleted_at IS NULL
			WHERE s.id = $1 AND s.owner_id = $2 AND s.deleted_at IS NULL AND NOT s.no_env)
		SELECT `+versionColumns+` FROM environment_versions
		WHERE id = (SELECT pin.id FROM pin)
		   OR id = (SELECT v.id FROM environment_versions v WHERE v.environment_id = (SELECT pin.environment_id FROM pin)
		            ORDER BY v.number DESC LIMIT 1)
		ORDER BY number`, sandboxID, owner)
	if err != nil {
		return GitPin{}, fmtError("read git pin", err)
	}
	versions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (EnvironmentVersion, error) {
		return scanEnvironmentVersion(row)
	})
	if err != nil {
		return GitPin{}, fmtError("read git pin", err)
	}
	if len(versions) == 0 {
		return GitPin{}, ErrNotFound
	}
	return GitPin{Pinned: versions[0], Latest: versions[len(versions)-1]}, nil
}
