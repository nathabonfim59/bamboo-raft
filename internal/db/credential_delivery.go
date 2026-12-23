package db

// Delivery of AI credentials to sandboxes in real-key mode
// (passAgentsCredentials, proxy off): which variables a sandbox gets from its
// profile (internal/credprofiles decides, [Store.fillPlan] composes), and the
// re-delivery that a change of a profile queues. Whether a harness has a
// credential at all is decided by the agent server when a run starts
// (internal/agentrunner), never from a row here.
//
// # What a sandbox gets
//
// noEnv, passAgentsCredentials false, or safeForThirdParties without
// proxyAiCredentials: nothing from profiles. In proxy mode (ai_placeholders.go)
// placeholders and the proxy's URLs. Otherwise the selected keys of the profile
// the pinned version names, or of the owner's default profile when it names
// none; a profile that is gone gives nothing.
// The sandbox's own variables win (credprofiles.Variables). The values go into
// the environment the node applies (tmpfs), never into a row, a log, an event
// or an answer.
//
// # Re-delivery
//
// Every write that changes what a profile delivers calls
// [queueCredentialRedeliveryTx] in its own transaction: each live sandbox
// that uses the profile gets one sandbox.environment job with Credentials set
// (the lifecycle role applies the pinned version again, with the profile as it
// is then), unless it already has such a job queued. A running one does not
// count: its plan may predate the change. The account's room for live
// environment jobs ([MaxLiveEnvironmentJobs]) bounds the jobs; a sandbox left
// out for lack of room gets the change at its next start. A stopped sandbox
// whose variables were applied gets a higher environment revision, so that a
// resume from memory, which keeps the variables in force when the revisions
// match, applies them again.

import (
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// deliveredProfile returns the profile a version with cfg delivers keys from:
// the one it names, or the owner's default. ok is false when it delivers
// nothing: the version does not pass agents credentials, or the owner has no
// such profile (never used, or gone).
func deliveredProfile(ctx context.Context, q rowQuerier, owner uuid.UUID, cfg environments.Config) (uuid.UUID, bool, error) {
	if !cfg.Effective().AgentsCredentials {
		return uuid.Nil(), false, nil
	}
	return credentialProfileOf(ctx, q, owner, cfg.CredentialProfileID)
}

// credentialProfileOf returns the owner's profile named id, or the owner's
// default for uuid.Nil; ok is false when there is none.
func credentialProfileOf(ctx context.Context, q rowQuerier, owner, named uuid.UUID) (uuid.UUID, bool, error) {
	var id uuid.UUID
	err := q.QueryRow(ctx, `
		SELECT id FROM credential_profiles
		WHERE owner_id = $1 AND CASE WHEN $2::uuid IS NULL THEN is_default ELSE id = $2::uuid END`,
		owner, profileParam(named)).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil(), false, nil
	}
	if err != nil {
		return uuid.Nil(), false, fmtError("read delivered credential profile", err)
	}
	return id, true, nil
}

// profileParam is the profile id as a query parameter: NULL for the default.
func profileParam(id uuid.UUID) *string {
	if id == uuid.Nil() {
		return nil
	}
	return new(id.String())
}

// credentialVariables returns the variables a sandbox gets from the profile
// of cfg; own reports the names its own variables set. The values come from
// [Store.CredentialSecrets], the one opener.
func (s *Store) credentialVariables(ctx context.Context, owner uuid.UUID, cfg environments.Config, own func(string) bool) (map[string]string, error) {
	profile, ok, err := deliveredProfile(ctx, s.pool, owner, cfg)
	if err != nil || !ok {
		return nil, err
	}
	var holds bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM credential_accounts WHERE profile_id = $1 AND owner_id = $2 AND active)
		    OR EXISTS (SELECT 1 FROM custom_apis WHERE profile_id = $1 AND owner_id = $2)`,
		profile, owner).Scan(&holds); err != nil {
		return nil, fmtError("read credential profile contents", err)
	}
	if !holds {
		return nil, nil // nothing to open
	}
	secrets, err := s.CredentialSecrets(ctx, owner, profile)
	if errors.Is(err, ErrNotFound) {
		return nil, nil // deleted since: nothing to deliver
	}
	if err != nil {
		return nil, err
	}
	keys := make(map[string]string, len(secrets.Keys))
	for id, v := range secrets.Keys {
		keys[id] = v.Reveal()
	}
	apis := make([]credprofiles.CustomAPIValue, len(secrets.CustomAPIs))
	for i, a := range secrets.CustomAPIs {
		apis[i] = credprofiles.CustomAPIValue{Name: a.Name, Value: a.Value.Reveal(), BaseURL: a.BaseURL}
	}
	return credprofiles.Variables(keys, apis, own), nil
}

// ownNames reports whether either set of the sandbox's own variables has a
// name with a value.
func ownNames(sets ...map[string]string) func(string) bool {
	return func(name string) bool {
		for _, m := range sets {
			if m[name] != "" {
				return true
			}
		}
		return false
	}
}

// credentialRedeliveryUses selects, for $1 (owner) and $2 (profile), the
// sandboxes of the owner whose pinned version delivers from the profile.
const credentialRedeliveryUses = `
	FROM sandboxes s
	JOIN environment_versions v ON v.id = s.environment_version_id AND v.owner_id = s.owner_id
	WHERE s.owner_id = $1 AND s.deleted_at IS NULL AND NOT s.no_env
	  AND (v.pass_agents_credentials AND NOT v.safe_for_third_parties
	       OR v.proxy_ai_credentials AND v.safe_for_third_parties)
	  AND (v.credential_profile_id = $2 OR (v.credential_profile_id IS NULL AND EXISTS (
		SELECT 1 FROM credential_profiles d WHERE d.id = $2 AND d.owner_id = $1 AND d.is_default)))`

// CredentialRedelivery counts what one change queued, for tests and logs.
type CredentialRedelivery struct {
	// Queued are the jobs written; Joined the live sandboxes that already had
	// one queued; Skipped those left for lack of room; Stopped the stopped
	// sandboxes whose revision moved.
	Queued, Joined, Skipped, Stopped int
}

// queueCredentialRedeliveryTx queues the re-delivery of the profile to every
// sandbox that uses it (see the file comment). The caller holds P and has
// written the change in tx: a profile made the default is the default here.
func queueCredentialRedeliveryTx(ctx context.Context, tx pgx.Tx, owner, profile uuid.UUID) (CredentialRedelivery, error) {
	var out CredentialRedelivery
	// The rows are locked in id order, as every writer of several sandbox
	// rows does (moveStoppedTx).
	tag, err := tx.Exec(ctx, `
		WITH locked AS (
			SELECT s.id `+credentialRedeliveryUses+`
			  AND s.state = $3 AND s.env_delivery = $4
			ORDER BY s.id FOR UPDATE OF s)
		UPDATE sandboxes SET environment_revision = environment_revision + 1
		FROM locked WHERE sandboxes.id = locked.id`,
		owner, profile, string(StateArchived), string(EnvDeliveryApplied))
	if err != nil {
		return out, fmtError("mark stopped sandboxes for credentials", err)
	}
	out.Stopped = int(tag.RowsAffected())

	rows, err := tx.Query(ctx, `SELECT s.id, s.node_id, s.lifecycle_generation `+credentialRedeliveryUses+`
		AND s.state = ANY ($3::text[]) AND s.node_id IS NOT NULL ORDER BY s.id`,
		owner, profile, statesToStrings(upgradeLiveStates))
	if err != nil {
		return out, fmtError("read sandboxes of a credential profile", err)
	}
	type live struct {
		id, node   string
		generation int64
	}
	sandboxes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (live, error) {
		var l live
		return l, row.Scan(&l.id, &l.node, &l.generation)
	})
	if err != nil {
		return out, fmtError("read sandboxes of a credential profile", err)
	}
	if len(sandboxes) == 0 {
		return out, nil
	}
	// The room of the account is read and used under the lock that upgrades
	// take too (queueLiveTx).
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':environment-jobs:' || $1::text, 0))`,
		owner.String()); err != nil {
		return out, fmtError("lock environment jobs", err)
	}
	ids := make([]string, len(sandboxes))
	for i, l := range sandboxes {
		ids[i] = l.id
	}
	queuedRows, err := tx.Query(ctx, `
		SELECT DISTINCT sandbox_id FROM jobs
		WHERE kind = $1 AND state = 'queued' AND sandbox_id = ANY ($2::text[])
		  AND (payload->>'Credentials')::boolean IS TRUE`, JobEnvironment, ids)
	if err != nil {
		return out, fmtError("read queued credential jobs", err)
	}
	queued, err := pgx.CollectRows(queuedRows, pgx.RowTo[string])
	if err != nil {
		return out, fmtError("read queued credential jobs", err)
	}
	var liveJobs int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM jobs
		WHERE owner_id = $1 AND kind = $2 AND state IN ('queued', 'running')`, owner, JobEnvironment).Scan(&liveJobs); err != nil {
		return out, fmtError("count live environment jobs", err)
	}
	room := max(MaxLiveEnvironmentJobs-liveJobs, 0)
	var jobIDs, jobSandboxes, payloads []string
	for _, l := range sandboxes {
		switch {
		case slices.Contains(queued, l.id):
			out.Joined++
			continue
		case room == 0:
			out.Skipped++
			continue
		}
		room--
		payload, err := marshalJobPayload(EnvironmentPayload{NodeID: l.node, Generation: l.generation, Credentials: true})
		if err != nil {
			return out, fmtError("encode job payload", err)
		}
		jobIDs = append(jobIDs, uuid.NewV7().String())
		jobSandboxes = append(jobSandboxes, l.id)
		payloads = append(payloads, payload)
	}
	if len(jobIDs) == 0 {
		return out, nil
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, max_attempts)
		SELECT u.job::uuid, $1, $2, u.sandbox, u.payload::jsonb, 1
		FROM unnest($3::text[], $4::text[], $5::text[]) AS u(job, sandbox, payload)`,
		JobEnvironment, owner, jobIDs, jobSandboxes, payloads); err != nil {
		return out, fmtError("enqueue credential jobs", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, JobsChannel, string(JobEnvironment)); err != nil {
		return out, fmtError("enqueue credential jobs notify", err)
	}
	out.Queued = len(jobIDs)
	return out, nil
}
