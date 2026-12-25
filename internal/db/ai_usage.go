package db

// Usage of the AI credentials proxy (migration 00051): the store half of
// internal/aiusage (it adds counts) and of the usage routes (they read days).
// Usage is the account's accounting, not sandbox data: the rows of a deleted
// sandbox stay, with their sandbox id as a plain id, and are dropped by age
// ([Store.DeleteAIUsageBefore]). Nothing here holds a prompt, a key or a
// placeholder.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// AIUsageMaxDays is the longest window GET /ai-usage reads, and the age after
// which the retention sweep drops a day of usage (with one day of margin, so a
// request for the whole window never finds a hole).
const AIUsageMaxDays = 365

// AIUsageCounters are the counters of one row, or a sum of rows.
type AIUsageCounters struct {
	Requests         int64
	Errors           int64
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
}

// Add returns c plus o.
func (c AIUsageCounters) Add(o AIUsageCounters) AIUsageCounters {
	return AIUsageCounters{
		Requests:         c.Requests + o.Requests,
		Errors:           c.Errors + o.Errors,
		InputTokens:      c.InputTokens + o.InputTokens,
		OutputTokens:     c.OutputTokens + o.OutputTokens,
		CacheReadTokens:  c.CacheReadTokens + o.CacheReadTokens,
		CacheWriteTokens: c.CacheWriteTokens + o.CacheWriteTokens,
	}
}

// AIUsageKey is what a row is for: one UTC day, sandbox, wallet owner, profile,
// credential and model.
type AIUsageKey struct {
	// Day is a UTC day (its time of day is ignored).
	Day       time.Time
	SandboxID string
	// Owner is the sandbox's account, WalletOwner the account that pays.
	Owner       uuid.UUID
	WalletOwner uuid.UUID
	Profile     uuid.UUID
	// Credential is an API key id, or custom:NAME.
	Credential string
	Model      string
}

// AIUsageAdd is counts to add to the row of its key.
type AIUsageAdd struct {
	AIUsageKey
	AIUsageCounters
}

// UTCDay returns the UTC day of t, at 00:00 UTC.
func UTCDay(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// AddAIUsage adds the counts to their rows, making a row for a key that has
// none, in one statement. Keys that repeat in adds are summed first. Negative
// counts are refused: they are a bug in the caller, never data.
func (s *Store) AddAIUsage(ctx context.Context, adds []AIUsageAdd) error {
	if len(adds) == 0 {
		return nil
	}
	type slot = AIUsageAdd
	merged := make(map[AIUsageKey]*slot, len(adds))
	order := make([]AIUsageKey, 0, len(adds))
	for _, a := range adds {
		c := a.AIUsageCounters
		if c.Requests < 0 || c.Errors < 0 || c.InputTokens < 0 || c.OutputTokens < 0 || c.CacheReadTokens < 0 || c.CacheWriteTokens < 0 {
			return errors.New("db: add ai usage: a count is negative")
		}
		if a.Owner == uuid.Nil() || a.WalletOwner == uuid.Nil() || a.Profile == uuid.Nil() || a.SandboxID == "" {
			return errors.New("db: add ai usage: a row without an owner, a profile or a sandbox")
		}
		a.Day = UTCDay(a.Day)
		if m, ok := merged[a.AIUsageKey]; ok {
			m.AIUsageCounters = m.AIUsageCounters.Add(c)
			continue
		}
		cp := a
		merged[a.AIUsageKey] = &cp
		order = append(order, a.AIUsageKey)
	}
	n := len(order)
	var (
		days                                                []time.Time
		sandboxes, owners, wallets, profiles, creds, models []string
		reqs, errs, in, out, cr, cw                         []int64
	)
	days = make([]time.Time, 0, n)
	for _, k := range order {
		m := merged[k]
		days = append(days, k.Day)
		sandboxes = append(sandboxes, k.SandboxID)
		owners = append(owners, k.Owner.String())
		wallets = append(wallets, k.WalletOwner.String())
		profiles = append(profiles, k.Profile.String())
		creds = append(creds, k.Credential)
		models = append(models, k.Model)
		reqs = append(reqs, m.Requests)
		errs = append(errs, m.Errors)
		in = append(in, m.InputTokens)
		out = append(out, m.OutputTokens)
		cr = append(cr, m.CacheReadTokens)
		cw = append(cw, m.CacheWriteTokens)
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO ai_usage (day, sandbox_id, owner_id, wallet_owner_id, profile_id, credential, model,
		                      requests, errors, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens)
		SELECT t.day, t.sandbox_id, t.owner_id::uuid, t.wallet::uuid, t.profile::uuid, t.credential, t.model,
		       t.requests, t.errors, t.input_tokens, t.output_tokens, t.cache_read, t.cache_write
		FROM unnest($1::date[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[],
		            $8::bigint[], $9::bigint[], $10::bigint[], $11::bigint[], $12::bigint[], $13::bigint[])
		     AS t(day, sandbox_id, owner_id, wallet, profile, credential, model,
		          requests, errors, input_tokens, output_tokens, cache_read, cache_write)
		ON CONFLICT (day, sandbox_id, wallet_owner_id, profile_id, credential, model) DO UPDATE SET
			requests = ai_usage.requests + EXCLUDED.requests,
			errors = ai_usage.errors + EXCLUDED.errors,
			input_tokens = ai_usage.input_tokens + EXCLUDED.input_tokens,
			output_tokens = ai_usage.output_tokens + EXCLUDED.output_tokens,
			cache_read_tokens = ai_usage.cache_read_tokens + EXCLUDED.cache_read_tokens,
			cache_write_tokens = ai_usage.cache_write_tokens + EXCLUDED.cache_write_tokens,
			updated_at = now()`,
		days, sandboxes, owners, wallets, profiles, creds, models, reqs, errs, in, out, cr, cw)
	return fmtErrorOrNil("add ai usage", err)
}

// DeleteAIUsageBefore drops the usage of the days before day (UTC) and returns
// how many rows went. The retention sweep calls it with [AIUsageMaxDays].
func (s *Store) DeleteAIUsageBefore(ctx context.Context, day time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM ai_usage WHERE day < $1::date`, UTCDay(day))
	if err != nil {
		return 0, fmtError("delete old ai usage", err)
	}
	return tag.RowsAffected(), nil
}

// AIUsageRead says whose usage to read.
type AIUsageRead struct {
	// Since is the first UTC day included.
	Since time.Time
	// Wallet reads what the wallet pays (every sandbox of it); with Profile or
	// Sandbox set it is the caller, the tenant every row must belong to.
	Wallet uuid.UUID
	// Profile, when not nil, reads the requests made with that profile's
	// credentials, and only when the profile is Wallet's.
	Profile uuid.UUID
	// Sandbox, when not empty, reads that sandbox of Wallet only.
	Sandbox string
	// Scope keeps the lines of the sandboxes the caller's key reaches, deleted
	// ones included; the zero value keeps every line.
	Scope SandboxScope
}

// AIUsageLine is one (day, credential, model) line of one sandbox, paid by one
// wallet.
type AIUsageLine struct {
	Day time.Time
	// Payer is the wallet whose key the requests used.
	Payer      uuid.UUID
	Credential string
	Model      string
	AIUsageCounters
}

// AIUsageSandbox is the lines of one sandbox, or of every deleted one.
type AIUsageSandbox struct {
	// SandboxID and Name are empty for the entry of deleted sandboxes.
	SandboxID string
	Name      string
	Deleted   bool
	// Unnamed is a sandbox of an organization the reading wallet is no longer
	// in: only its id and its lines are read, with Name empty and Blocked and
	// Deleted false, whatever happened to it since.
	Unnamed bool
	Blocked bool
	Lines   []AIUsageLine
}

// ReadAIUsage reads the lines of the days since r.Since, by sandbox, ordered by
// day, credential, model and payer. Only the read of one sandbox can see more
// than one payer. A sandbox that is deleted (or never existed here) is not
// named: its lines are summed in one entry with Deleted set, as the v1 API
// shows them with a null sandboxId. A range without usage is empty.
//
// A payer keeps reading what their key was used for after they leave an
// organization, and nothing of the organization with it: see
// [AIUsageSandbox.Unnamed]. A payer who joins again reads as a member.
func (s *Store) ReadAIUsage(ctx context.Context, r AIUsageRead) ([]AIUsageSandbox, error) {
	if r.Wallet == uuid.Nil() {
		return nil, ErrNoOwner
	}
	where := `u.wallet_owner_id = $2`
	args := []any{UTCDay(r.Since), r.Wallet}
	switch {
	case r.Profile != uuid.Nil():
		where = `u.profile_id = $3 AND EXISTS (SELECT 1 FROM credential_profiles p
			WHERE p.id = u.profile_id AND p.owner_id = $2)`
		args = append(args, r.Profile)
	case r.Sandbox != "":
		// Whoever pays: in an organization that can be the sandbox's creator.
		where = `u.sandbox_id = $3 AND u.owner_id = $2`
		args = append(args, r.Sandbox)
	}
	for _, condition := range r.Scope.conditions("s.", func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}) {
		where += ` AND ` + condition
	}
	rows, err := s.pool.Query(ctx, `
		SELECT u.sandbox_id, u.day, u.wallet_owner_id, u.credential, u.model,
		       sum(u.requests)::bigint, sum(u.errors)::bigint, sum(u.input_tokens)::bigint,
		       sum(u.output_tokens)::bigint, sum(u.cache_read_tokens)::bigint, sum(u.cache_write_tokens)::bigint,
		       (s.id IS NULL OR (s.deleted_at IS NOT NULL AND seen.ok)),
		       (s.id IS NOT NULL AND NOT seen.ok),
		       CASE WHEN seen.ok THEN COALESCE(s.name, '') ELSE '' END,
		       (seen.ok AND COALESCE(s.ai_blocked, false))
		FROM ai_usage u
		LEFT JOIN sandboxes s ON s.id = u.sandbox_id AND s.owner_id = u.owner_id
		-- What the wallet may still be told of the sandbox: it is its own, or
		-- the wallet is a person in its organization now.
		CROSS JOIN LATERAL (SELECT COALESCE(s.owner_id = $2 OR EXISTS (
			SELECT 1 FROM org_members m WHERE m.org_id = s.owner_id AND m.account_id = $2), false) AS ok) seen
		WHERE u.day >= $1::date AND `+where+`
		GROUP BY u.sandbox_id, u.day, u.wallet_owner_id, u.credential, u.model, s.id, s.deleted_at, s.name, s.ai_blocked, seen.ok
		ORDER BY u.day, u.credential, u.model, u.wallet_owner_id, u.sandbox_id`, args...)
	if err != nil {
		return nil, fmtError("read ai usage", err)
	}
	defer rows.Close()
	var out []AIUsageSandbox
	index := map[string]int{}
	var deleted = -1
	for rows.Next() {
		var (
			id      string
			line    AIUsageLine
			gone    bool
			unnamed bool
			name    string
			blocked bool
		)
		c := &line.AIUsageCounters
		if err := rows.Scan(&id, &line.Day, &line.Payer, &line.Credential, &line.Model, &c.Requests, &c.Errors, &c.InputTokens,
			&c.OutputTokens, &c.CacheReadTokens, &c.CacheWriteTokens, &gone, &unnamed, &name, &blocked); err != nil {
			return nil, fmtError("scan ai usage", err)
		}
		line.Day = UTCDay(line.Day)
		var at int
		switch {
		case gone:
			if deleted < 0 {
				deleted = len(out)
				out = append(out, AIUsageSandbox{Deleted: true})
			}
			at = deleted
		default:
			i, ok := index[id]
			if !ok {
				i = len(out)
				index[id] = i
				out = append(out, AIUsageSandbox{SandboxID: id, Name: name, Unnamed: unnamed, Blocked: blocked})
			}
			at = i
		}
		out[at].Lines = mergeAIUsageLine(out[at].Lines, line)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read ai usage", err)
	}
	return out, nil
}

// mergeAIUsageLine adds line to lines, summing it into an existing line of the
// same day, payer, credential and model (the rows of several deleted sandboxes).
func mergeAIUsageLine(lines []AIUsageLine, line AIUsageLine) []AIUsageLine {
	for i := range lines {
		if lines[i].Day.Equal(line.Day) && lines[i].Payer == line.Payer && lines[i].Credential == line.Credential && lines[i].Model == line.Model {
			lines[i].AIUsageCounters = lines[i].AIUsageCounters.Add(line.AIUsageCounters)
			return lines
		}
	}
	return append(lines, line)
}

// AIProxySetting is an account's switch of the proxy.
type AIProxySetting struct {
	Enabled bool
	// EnabledAt is when the switch was last turned on; nil while off.
	EnabledAt *time.Time
}

// AIProxySetting reads the owner's switch. An owner that never set it has it
// off.
func (s *Store) AIProxySetting(ctx context.Context, owner uuid.UUID) (AIProxySetting, error) {
	var v AIProxySetting
	err := s.pool.QueryRow(ctx, `SELECT enabled, enabled_at FROM ai_proxy_settings WHERE owner_id = $1`, owner).
		Scan(&v.Enabled, &v.EnabledAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return AIProxySetting{}, nil
	}
	if err != nil {
		return AIProxySetting{}, fmtError("read ai proxy setting", err)
	}
	return v, nil
}

// SetAIProxyEnabled turns the owner's switch on or off and returns it. Turning
// on a switch that is on keeps its time. A running sandbox keeps the mode it
// booted in; the switch reaches it at its next disk boot.
func (s *Store) SetAIProxyEnabled(ctx context.Context, owner uuid.UUID, enabled bool) (AIProxySetting, error) {
	if owner == uuid.Nil() {
		return AIProxySetting{}, ErrNoOwner
	}
	var v AIProxySetting
	err := s.pool.QueryRow(ctx, `
		INSERT INTO ai_proxy_settings (owner_id, enabled, enabled_at)
		VALUES ($1, $2::boolean, CASE WHEN $2::boolean THEN now() END)
		ON CONFLICT (owner_id) DO UPDATE SET
			enabled = $2::boolean,
			enabled_at = CASE WHEN NOT $2::boolean THEN NULL
			                  WHEN ai_proxy_settings.enabled THEN ai_proxy_settings.enabled_at
			                  ELSE now() END
		RETURNING enabled, enabled_at`, owner, enabled).Scan(&v.Enabled, &v.EnabledAt)
	if err != nil {
		return AIProxySetting{}, fmtError("set ai proxy setting", err)
	}
	return v, nil
}

// AIProxyMode says whether this server runs in proxy mode: it has a guest URL
// and a placeholder key ([Store.SetAIProxy]). With it off no sandbox can get
// placeholders.
func (s *Store) AIProxyMode() bool { return s.aiProxy.Load() != nil }

// AIProxyGuestURL returns the URL guests reach the proxy at, or "" when proxy
// mode is off.
func (s *Store) AIProxyGuestURL() string {
	if c := s.aiProxy.Load(); c != nil {
		return c.guestURL
	}
	return ""
}

// SandboxAIState is what GET /sandboxes/{id}/ai-usage says besides the usage.
type SandboxAIState struct {
	// Blocked: the proxy refuses the sandbox's placeholders.
	Blocked bool
	// Proxied: the sandbox holds placeholders for its current boot.
	Proxied bool
	// Profile is the credential profile its environment names; uuid.Nil is the
	// default of the environment's owner (or no environment).
	Profile uuid.UUID
	// ProfileOwner is the owner of that environment, and so of the profile;
	// uuid.Nil when Profile is.
	ProfileOwner uuid.UUID
}

// SandboxAIState reads the AI state of the owner's sandbox; [ErrNotFound] for a
// missing, deleted or foreign one.
func (s *Store) SandboxAIState(ctx context.Context, owner uuid.UUID, sandboxID string) (SandboxAIState, error) {
	var st SandboxAIState
	var profile, profileOwner *uuid.UUID
	err := s.pool.QueryRow(ctx, `
		SELECT s.ai_blocked,
		       EXISTS (SELECT 1 FROM ai_placeholders p
		               WHERE p.sandbox_id = s.id AND p.owner_id = s.owner_id
		                 AND p.revoked_at IS NULL AND p.boot = s.ai_boot),
		       v.credential_profile_id, v.owner_id
		FROM sandboxes s
		LEFT JOIN environment_versions v ON v.id = s.environment_version_id AND `+pinOpenSQL+`
		WHERE s.id = $1 AND s.owner_id = $2 AND s.deleted_at IS NULL`, sandboxID, owner).
		Scan(&st.Blocked, &st.Proxied, &profile, &profileOwner)
	if err != nil {
		return SandboxAIState{}, errNoRows("read sandbox ai state", err)
	}
	if profile != nil {
		st.Profile, st.ProfileOwner = *profile, *profileOwner
	}
	return st, nil
}

// SetSandboxAIBlocked blocks or unblocks the AI placeholders of the owner's
// sandbox, running or stopped, and returns the new state. The proxy reads the
// flag with the placeholder, through a cache of at most 5 seconds.
// [ErrNotFound] for a missing, deleted or foreign sandbox.
func (s *Store) SetSandboxAIBlocked(ctx context.Context, owner uuid.UUID, sandboxID string, blocked bool) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE sandboxes SET ai_blocked = $3
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`, sandboxID, owner, blocked)
	if err != nil {
		return fmt.Errorf("db: set sandbox ai access: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
