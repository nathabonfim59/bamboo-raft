package db

// Placeholders of the AI credentials proxy (migration 00050). In proxy mode a
// sandbox gets, for each credential it is given, a placeholder instead of the
// key (internal/credprofiles, proxy.go): the proxy finds the credential by the
// placeholder and forwards with the real key, which never enters the VM.
//
// # What is stored
//
// One row per (sandbox, boot, credential): the owner, the profile, the nonce
// and the SHA-256 of the placeholder. The value is derived with the server's
// placeholder key ([Store.SetAIProxy]), which is not in the database and is
// not the data key; nothing in a row gives the value back without it. Every
// apply within the boot derives it again from the row's nonce, so the whole
// set that ApplyEnvironment sends (a credential re-delivery, an upgrade, a
// memory resume whose revision moved, the second apply after clones) holds the
// same placeholders that running harnesses already use.
//
// # Boots
//
// sandboxes.ai_boot is the lifecycle generation of the sandbox's last disk
// boot: the lifecycle calls [Store.BeginAIBoot] when a start boots the disk,
// never for a memory resume (the guest keeps its processes and their
// environment: the same boot), nor for a repair, an upgrade or a re-delivery of
// a running sandbox. BeginAIBoot revokes every placeholder of an earlier boot
// and records whether the owner's proxy switch is on (sandboxes.ai_proxy): a
// switch takes effect at the next disk boot. A resume that is accepted without
// a memory snapshot is a disk boot for sure, and revokes the set at once
// ([Store.AcceptSandboxResume]), before the VM boots.
//
// A placeholder is valid while its sandbox runs in its boot: not revoked, of
// the sandbox's ai_boot, the sandbox not deleted and in a state in which its
// VM can run guest code ([aiPlaceholderStates]). A stop writes nothing: a
// stopped sandbox matches no state, so a copied placeholder stops working when
// the sandbox stops, and a memory resume finds its set valid again. A delete
// revokes the set ([Store.AcceptSandboxDeletion]) and the records step erases
// the rows. A removed credential (a key, the last account of one, a custom
// API, a profile) revokes its placeholders in the transaction that removes it;
// a key changed or an account switched needs no new placeholder, since the
// proxy reads the active account on each request.
//
// A row's owner is the sandbox's wallet. The profile is the pinned version's
// owner's, which in an organization can be the person who made the sandbox: their
// switch, their keys, and only while pinLoginsSQL holds. The proxy's lookup checks
// that on each request, so a placeholder stops working when they leave.
//
// Placeholders are secrets like keys: they go into the plan, which prints no
// value, and nowhere else (no row, log, error, event or answer).

import (
	"context"
	"crypto/subtle"
	"errors"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// ErrAIBlocked means the placeholder is valid but its sandbox's AI access is
// blocked (the proxy answers 403).
var ErrAIBlocked = errors.New("db: the sandbox's AI access is blocked")

// aiProxyConfig is the proxy as the store delivers it.
type aiProxyConfig struct {
	// guestURL is the proxy's URL as guests reach it.
	guestURL string
	// key is the placeholder key. Secret.
	key []byte
}

// SetAIProxy configures proxy mode: guestURL is -aiproxy.guest-url, key the
// placeholder key (32 bytes). Without either, proxy mode is off: a sandbox that
// would get placeholders gets nothing from its profile instead (never its real
// keys), and plan.AIProxyUnavailable says so.
func (s *Store) SetAIProxy(guestURL string, key []byte) {
	if guestURL == "" || len(key) != credprofiles.PlaceholderKeySize {
		s.aiProxy.Store(nil)
		return
	}
	s.aiProxy.Store(&aiProxyConfig{guestURL: guestURL, key: slices.Clone(key)})
}

// EventAICredentialsWithheld is recorded for a sandbox whose AI credentials a
// start or a re-delivery left out, once per lifecycle generation and reason. Its
// data is {"reason": one of the reasons below, "generation": n}: the user sees
// in the sandbox's events why its harnesses have no key.
const EventAICredentialsWithheld = "sandbox.ai_credentials_withheld"

// The fixed reasons of EventAICredentialsWithheld.
const (
	// AIWithheldProxyOff: the sandbox is to get placeholders of the AI
	// credentials proxy, and this server has proxy mode off.
	AIWithheldProxyOff = "ai_proxy_off"
	// AIWithheldTooLarge: the credentials do not fit with the sandbox's own
	// variables within the node contract's limits.
	AIWithheldTooLarge = "environment_too_large"
)

// RecordAICredentialsWithheld records [EventAICredentialsWithheld] for the
// sandbox, unless it has one of the same generation and reason. A deleted
// sandbox gets none.
func (s *Store) RecordAICredentialsWithheld(ctx context.Context, owner uuid.UUID, sandboxID string, generation int64, reason string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO sandbox_events (sandbox_id, owner_id, type, data, private)
		SELECT s.id, s.owner_id, $3, jsonb_build_object('reason', $4::text, 'generation', $5::bigint), `+recordsPrivateSQL+`
		FROM sandboxes s
		WHERE s.id = $1 AND s.owner_id = $2 AND s.deleted_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM sandbox_events e
		                  WHERE e.sandbox_id = s.id AND e.type = $3
		                    AND e.data->>'reason' = $4 AND (e.data->>'generation')::bigint = $5)`,
		sandboxID, owner, EventAICredentialsWithheld, reason, generation)
	return fmtErrorOrNil("record ai credentials withheld", err)
}

// aiPlaceholderStates are the states in which a placeholder is valid: those in
// which the sandbox's VM can run guest code. provisioning holds a memory
// resume's VM (its harnesses go on at once: the same boot), and provisioned
// and cloning a booted VM that runs the environment's clones and setup
// scripts, which may call a provider. In a disk boot the set of the earlier
// boot is revoked before the VM boots when the resume is accepted without
// memory, and in any case by BeginAIBoot, before the environment is applied.
var aiPlaceholderStates = []SandboxState{StateProvisioning, StateProvisioned, StateCloning, StateReady, StateIdle, StateRunning}

// AIPlaceholderGrant is what a valid placeholder stands for.
type AIPlaceholderGrant struct {
	SandboxID string
	// Owner is the sandbox's wallet.
	Owner   uuid.UUID
	Profile uuid.UUID
	// ProfileOwner is whose keys the profile holds: Owner, or in an organization
	// the person who made the sandbox.
	ProfileOwner uuid.UUID
	// Credential is an API key id, or custom:<NAME>.
	Credential string
}

// AIPlaceholder answers what a placeholder stands for while it is valid (see
// the file comment), in one indexed query. Anything else, a malformed value
// included, is [ErrNotFound]; a valid one of a blocked sandbox returns the
// grant with [ErrAIBlocked]. The proxy calls it per request and caches the
// answer for at most 5 seconds.
func (s *Store) AIPlaceholder(ctx context.Context, placeholder string) (AIPlaceholderGrant, error) {
	if !credprofiles.LooksLikePlaceholder(placeholder) {
		return AIPlaceholderGrant{}, ErrNotFound
	}
	sum := credprofiles.PlaceholderHash(placeholder)
	var (
		g       AIPlaceholderGrant
		stored  []byte
		blocked bool
	)
	err := s.pool.QueryRow(ctx, `
		SELECT p.hash, p.sandbox_id, p.owner_id, p.profile_id, v.owner_id, p.credential, s.ai_blocked
		FROM ai_placeholders p
		JOIN sandboxes s ON s.id = p.sandbox_id AND s.owner_id = p.owner_id
		JOIN credential_profiles v ON v.id = p.profile_id
		WHERE p.hash = $1 AND p.revoked_at IS NULL AND p.boot = s.ai_boot
		  AND s.deleted_at IS NULL AND s.state = ANY ($2::text[]) AND `+pinLoginsSQL,
		sum[:], statesToStrings(aiPlaceholderStates)).
		Scan(&stored, &g.SandboxID, &g.Owner, &g.Profile, &g.ProfileOwner, &g.Credential, &blocked)
	if err != nil {
		return AIPlaceholderGrant{}, errNoRows("read ai placeholder", err)
	}
	// The index found the row; the stored hash is compared in constant time
	// all the same, so that no path compares a secret's digest byte by byte.
	if subtle.ConstantTimeCompare(stored, sum[:]) != 1 {
		return AIPlaceholderGrant{}, ErrNotFound
	}
	if blocked {
		return g, ErrAIBlocked
	}
	return g, nil
}

// BeginAIBoot records that the start of generation boots the sandbox's disk:
// its placeholders of every earlier boot are revoked, the boot's set is made
// by the plans that follow, and the proxy switch of the owner of its environment
// (its wallet, without one) is read for the boot.
// The lifecycle calls it once per start that boots the disk, before the
// environment is applied, and never for a memory resume. It is fenced by the
// job's claim and the generation: a stale worker changes nothing. A repeat in
// the same generation keeps the set.
//
// A lapsed claim answers [ErrJobNotLeased], a deleted sandbox [ErrNotFound],
// another generation or a state that is not a start [ErrConflict].
func (s *Store) BeginAIBoot(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	return s.runTx(ctx, "begin ai boot", func(ctx context.Context, tx pgx.Tx) error {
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
		if sbx.LifecycleGeneration != generation || !StartingState(sbx.State) {
			return ErrConflict
		}
		tag, err := tx.Exec(ctx, `
			UPDATE sandboxes s SET ai_boot = $3,
				ai_proxy = COALESCE((SELECT a.enabled FROM ai_proxy_settings a WHERE a.owner_id = COALESCE((
					SELECT v.owner_id FROM environment_versions v
					WHERE v.id = s.environment_version_id AND `+pinOpenSQL+`), s.owner_id)), false)
			WHERE s.id = $1 AND s.owner_id = $2 AND (s.ai_boot <> $3 OR s.ai_proxy IS NULL)`,
			sandboxID, owner, generation)
		if err != nil {
			return fmtError("begin ai boot", err)
		}
		if tag.RowsAffected() == 0 {
			return nil // a repeat of this start: the boot and its set stand
		}
		_, err = tx.Exec(ctx, `
			UPDATE ai_placeholders SET revoked_at = now()
			WHERE sandbox_id = $1 AND owner_id = $2 AND boot <> $3 AND revoked_at IS NULL`,
			sandboxID, owner, generation)
		return fmtErrorOrNil("revoke ai placeholders of an earlier boot", err)
	})
}

// revokeSandboxAIPlaceholdersTx revokes every valid placeholder of a sandbox.
func revokeSandboxAIPlaceholdersTx(ctx context.Context, q pgxExecer, owner uuid.UUID, sandboxID string) error {
	_, err := q.Exec(ctx, `
		UPDATE ai_placeholders SET revoked_at = now()
		WHERE sandbox_id = $1 AND owner_id = $2 AND revoked_at IS NULL`, sandboxID, owner)
	return fmtErrorOrNil("revoke ai placeholders", err)
}

// revokeProfileAIPlaceholdersTx revokes the valid placeholders of a profile the
// caller has found to be its owner's, in every wallet: of the credentials named,
// or of all of them when credentials is nil. It is called in the transaction that
// removes them.
func revokeProfileAIPlaceholdersTx(ctx context.Context, tx pgx.Tx, profile uuid.UUID, credentials []string) error {
	_, err := tx.Exec(ctx, `
		UPDATE ai_placeholders SET revoked_at = now()
		WHERE profile_id = $1 AND revoked_at IS NULL
		  AND ($2::text[] IS NULL OR credential = ANY ($2::text[]))`, profile, credentials)
	return fmtErrorOrNil("revoke ai placeholders of a credential", err)
}

// pgxExecer is a pool or a transaction.
type pgxExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// aiDelivery is how a sandbox gets its AI credentials.
type aiDelivery int

const (
	aiDeliverNothing aiDelivery = iota
	aiDeliverKeys
	aiDeliverProxy
	// aiDeliverProxyOff: proxy mode is wanted and the server has it off. The
	// sandbox gets nothing from its profile: never the real keys the proxy
	// was to keep out of it.
	aiDeliverProxyOff
)

// aiDeliveryOf decides the mode of a sandbox pinned to cfg, a version of
// versionOwner (section 4.2 of the design, docs/ai-credentials.md):
// safeForThirdParties gets placeholders only
// with proxyAiCredentials, and otherwise nothing; passAgentsCredentials gets
// placeholders when versionOwner's proxy switch was on at the sandbox's disk boot
// (the switch as it is now when no boot of this build recorded it), and the
// keys when it was off.
func (s *Store) aiDeliveryOf(ctx context.Context, sbx Sandbox, versionOwner uuid.UUID, cfg environments.Config) (aiDelivery, error) {
	var proxy bool
	switch {
	case cfg.SafeForThirdParties && cfg.ProxyAICredentials:
		proxy = true
	case cfg.SafeForThirdParties, !cfg.PassAgentsCredentials:
		return aiDeliverNothing, nil
	default:
		if err := s.pool.QueryRow(ctx, `
			SELECT COALESCE(s.ai_proxy, (SELECT enabled FROM ai_proxy_settings WHERE owner_id = $3), false)
			FROM sandboxes s WHERE s.id = $1 AND s.owner_id = $2`, sbx.ID, sbx.OwnerID, versionOwner).Scan(&proxy); err != nil {
			return aiDeliverNothing, errNoRows("read ai proxy switch", err)
		}
	}
	switch {
	case !proxy:
		return aiDeliverKeys, nil
	case s.aiProxy.Load() == nil:
		return aiDeliverProxyOff, nil
	default:
		return aiDeliverProxy, nil
	}
}

// proxyVariables returns the variables a sandbox gets in proxy mode from the
// profile of cfg, a version of versionOwner, and makes and revokes the rows of
// its current boot so that they are exactly the credentials delivered. Real keys
// are never opened here.
func (s *Store) proxyVariables(ctx context.Context, sbx Sandbox, versionOwner uuid.UUID, cfg environments.Config, own func(string) bool) (map[string]string, error) {
	ax := s.aiProxy.Load()
	if ax == nil {
		return nil, nil
	}
	profile, ok, err := credentialProfileOf(ctx, s.pool, versionOwner, cfg.CredentialProfileID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, revokeSandboxAIPlaceholdersTx(ctx, s.pool, sbx.OwnerID, sbx.ID)
	}
	keyIDs, apiNames, err := s.connectedCredentials(ctx, versionOwner, profile)
	if err != nil {
		return nil, err
	}
	// Which credentials are delivered: the selection asks for the value of
	// those alone.
	wanted := map[string]bool{}
	credprofiles.ProxyVariables(ax.guestURL, keyIDs, apiNames, own, func(credential string) string {
		wanted[credential] = true
		return "x"
	})
	var (
		boot   int64
		nonces map[string][]byte
	)
	err = s.runTx(ctx, "ai placeholders", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT ai_boot FROM sandboxes WHERE id = $1 AND owner_id = $2`,
			sbx.ID, sbx.OwnerID).Scan(&boot); err != nil {
			return errNoRows("read ai boot", err)
		}
		creds := slices.Sorted(maps.Keys(wanted))
		if creds == nil {
			creds = []string{} // NULL would match no row below
		}
		// Rows of the boot that are not delivered any more, or that stand
		// for another profile (the pin moved to a version naming another
		// one), are revoked.
		if _, err := tx.Exec(ctx, `
			UPDATE ai_placeholders SET revoked_at = now()
			WHERE sandbox_id = $1 AND owner_id = $2 AND revoked_at IS NULL
			  AND (boot <> $3 OR profile_id <> $4 OR NOT credential = ANY ($5::text[]))`,
			sbx.ID, sbx.OwnerID, boot, profile, creds); err != nil {
			return fmtError("revoke ai placeholders not delivered", err)
		}
		have, err := placeholderRowsTx(ctx, tx, sbx.OwnerID, sbx.ID, boot)
		if err != nil {
			return err
		}
		// A row made under another placeholder key (the key file changed)
		// derives a value whose hash is not the row's: nobody holds a
		// placeholder that the proxy would find under it any more. It is
		// revoked and made anew.
		for c, row := range have {
			value, err := credprofiles.Placeholder(ax.key, sbx.OwnerID, sbx.ID, boot, c, row.nonce)
			if err != nil {
				return err
			}
			sum := credprofiles.PlaceholderHash(value)
			if subtle.ConstantTimeCompare(sum[:], row.hash) == 1 {
				continue
			}
			if _, err := tx.Exec(ctx, `UPDATE ai_placeholders SET revoked_at = now() WHERE hash = $1`, row.hash); err != nil {
				return fmtError("revoke ai placeholder of another key", err)
			}
			delete(have, c)
		}
		for _, c := range creds {
			if _, ok := have[c]; ok {
				continue
			}
			nonce, err := credprofiles.NewPlaceholderNonce()
			if err != nil {
				return err
			}
			value, err := credprofiles.Placeholder(ax.key, sbx.OwnerID, sbx.ID, boot, c, nonce)
			if err != nil {
				return err
			}
			sum := credprofiles.PlaceholderHash(value)
			// A plan of the same boot that raced this one inserted its row
			// first: both derive its value from its nonce.
			if _, err := tx.Exec(ctx, `
				INSERT INTO ai_placeholders (hash, owner_id, sandbox_id, profile_id, credential, boot, nonce)
				VALUES ($1, $2, $3, $4, $5, $6, $7)
				ON CONFLICT (sandbox_id, boot, credential) WHERE revoked_at IS NULL DO NOTHING`,
				sum[:], sbx.OwnerID, sbx.ID, profile, c, boot, nonce); err != nil {
				return fmtError("insert ai placeholder", err)
			}
		}
		rows, err := placeholderRowsTx(ctx, tx, sbx.OwnerID, sbx.ID, boot)
		nonces = map[string][]byte{}
		for c, row := range rows {
			nonces[c] = row.nonce
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	var derr error
	vars := credprofiles.ProxyVariables(ax.guestURL, keyIDs, apiNames, own, func(credential string) string {
		v, err := credprofiles.Placeholder(ax.key, sbx.OwnerID, sbx.ID, boot, credential, nonces[credential])
		if err != nil && derr == nil {
			derr = errors.New("db: derive ai placeholder") // no material in the error
		}
		return v
	})
	if derr != nil {
		return nil, derr
	}
	return vars, nil
}

// placeholderRow is what a row keeps of a placeholder.
type placeholderRow struct {
	hash, nonce []byte
}

// placeholderRowsTx reads the valid placeholder rows of the boot, by
// credential.
func placeholderRowsTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, boot int64) (map[string]placeholderRow, error) {
	rows, err := tx.Query(ctx, `
		SELECT credential, hash, nonce FROM ai_placeholders
		WHERE sandbox_id = $1 AND owner_id = $2 AND boot = $3 AND revoked_at IS NULL`, sandboxID, owner, boot)
	if err != nil {
		return nil, fmtError("read ai placeholders", err)
	}
	out := map[string]placeholderRow{}
	var (
		credential  string
		hash, nonce []byte
	)
	_, err = pgx.ForEachRow(rows, []any{&credential, &hash, &nonce}, func() error {
		out[credential] = placeholderRow{hash: slices.Clone(hash), nonce: slices.Clone(nonce)}
		return nil
	})
	if err != nil {
		return nil, fmtError("read ai placeholders", err)
	}
	return out, nil
}

// connectedCredentials returns the API key ids with an active account and the
// custom API names of the owner's profile, sorted. No value is read.
func (s *Store) connectedCredentials(ctx context.Context, owner, profile uuid.UUID) (keyIDs, apiNames []string, err error) {
	rows, err := s.pool.Query(ctx, `
		SELECT credential FROM credential_accounts WHERE profile_id = $1 AND owner_id = $2 AND active
		ORDER BY credential`, profile, owner)
	if err != nil {
		return nil, nil, fmtError("read connected credentials", err)
	}
	if keyIDs, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		return nil, nil, fmtError("read connected credentials", err)
	}
	keyIDs = slices.DeleteFunc(keyIDs, func(id string) bool {
		_, ok := credprofiles.KeyVariable(id)
		return !ok
	})
	rows, err = s.pool.Query(ctx, `SELECT name FROM custom_apis WHERE profile_id = $1 AND owner_id = $2 ORDER BY name`,
		profile, owner)
	if err != nil {
		return nil, nil, fmtError("read custom apis", err)
	}
	if apiNames, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		return nil, nil, fmtError("read custom apis", err)
	}
	return keyIDs, apiNames, nil
}

// SetAllowPrivateCustomAPIs sets -aiproxy.allow-private-custom-apis: with it a
// custom API's base URL may be http, use any port and name a private network
// ([credprofiles.NormalizeBaseURLFor]). The dial check of the proxy stays the
// guard.
func (s *Store) SetAllowPrivateCustomAPIs(allow bool) { s.allowPrivateCustomAPIs.Store(allow) }
