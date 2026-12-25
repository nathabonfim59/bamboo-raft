package db_test

// Scoped API keys (migration 00070 and the key store methods). The Postgres
// tests need BBRAFT_TEST_DATABASE_URL; without it dbtest skips them (and fails
// them under BBRAFT_TEST_REQUIRE_ALL=1). TestAPIKeyPublicIDShape needs nothing.

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// apiKeysMigration is migration 00070's version.
const apiKeysMigration = 70

// apiKeysPublicIDPattern is the shape the schema enforces.
var apiKeysPublicIDPattern = regexp.MustCompile(`^sak_[0-9a-hjkmnp-tv-z]{26}$`)

// apiKeysCreate makes a scoped key of owner with the given actions.
func apiKeysCreate(t *testing.T, s *db.Store, owner uuid.UUID, p db.NewAPIKey) (db.APIKey, string) {
	t.Helper()
	if p.Prefix == "" {
		p.Prefix = "bmb_"
	}
	key, secret, err := s.CreateAPIKey(t.Context(), owner, p)
	if err != nil {
		t.Fatalf("create api key: %v", err)
	}
	return key, secret
}

// apiKeysPgCode is the SQLSTATE of err, or "".
func apiKeysPgCode(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code
	}
	return ""
}

// TestAPIKeyPublicIDShape pins the public id: sak_ and 26 lowercase
// Crockford base32 characters, one per id, in the ids' order.
func TestAPIKeyPublicIDShape(t *testing.T) {
	seen := map[string]bool{}
	var previous string
	ids := make([]uuid.UUID, 64)
	for i := range ids {
		ids[i] = uuid.NewV4()
	}
	slices.SortFunc(ids, uuid.UUID.Compare)
	for _, id := range ids {
		public := db.APIKeyPublicID(id)
		if !apiKeysPublicIDPattern.MatchString(public) {
			t.Fatalf("public id %q does not match %s", public, apiKeysPublicIDPattern)
		}
		if seen[public] {
			t.Fatalf("public id %q repeated", public)
		}
		seen[public] = true
		if public < previous {
			t.Fatalf("public ids out of id order: %q after %q", public, previous)
		}
		previous = public
	}
	if got, want := db.APIKeyPublicID(uuid.Nil()), "sak_"+strings.Repeat("0", 26); got != want {
		t.Fatalf("public id of the nil uuid = %q, want %q", got, want)
	}
	if got, want := db.APIKeyPublicID(uuid.Max()), "sak_"+strings.Repeat("z", 25)+"w"; got != want {
		t.Fatalf("public id of the max uuid = %q, want %q", got, want)
	}
}

// TestAPIKeysMigrationBackfill rolls 00070 back, writes keys as the keys file
// bootstrap made them before, and migrates again: every key becomes a
// grandfathered legacy key with every action, no expiry and the public id the
// Go code computes for its id; a revoked key stays revoked.
func TestAPIKeysMigrationBackfill(t *testing.T) {
	s := dbtestOpen(t)
	// The account comes first: the store's own SQL knows columns that later
	// migrations add, so it cannot make one once the schema is rolled back.
	own := owner(t, s)
	if _, err := phase1Provider(t, s).DownTo(t.Context(), apiKeysMigration-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version >= apiKeysMigration {
		t.Fatalf("schema version after down: %d", version)
	}
	ids := []uuid.UUID{uuid.NewV7(), uuid.NewV7(), uuid.NewV7()}
	for i, id := range ids {
		digest := sha256.Sum256(fmt.Appendf(nil, "bmb_backfill_%d", i))
		var revoked *time.Time
		if i == 2 {
			revoked = new(time.Now())
		}
		genExec(t, s, `INSERT INTO api_keys (id, account_id, name, prefix, key_sha256, revoked_at)
			VALUES ($1, $2, $3, 'bmb_', $4, $5)`, id, own, fmt.Sprintf("file-%d", i), digest[:], revoked)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up: %v", err)
	}
	for i, id := range ids {
		key, err := s.APIKeyByID(t.Context(), id)
		if err != nil {
			t.Fatalf("key %d: %v", i, err)
		}
		if key.CredentialLane != db.CredentialLegacy || !key.Grandfathered {
			t.Errorf("key %d lane/grandfathered = %q/%v", i, key.CredentialLane, key.Grandfathered)
		}
		if !slices.Equal(key.Actions, []string{"*"}) {
			t.Errorf("key %d actions = %q, want [*]", i, key.Actions)
		}
		if key.PublicID != db.APIKeyPublicID(id) {
			t.Errorf("key %d public id = %q, the Go encoding is %q", i, key.PublicID, db.APIKeyPublicID(id))
		}
		if key.ExpiresAt != nil || key.SandboxIDs != nil || key.EnvironmentIDs != nil ||
			key.OrgID != nil || key.ParentKeyID != nil || key.KeyLastFour != "" {
			t.Errorf("key %d has a scope or key material it never had: %+v", i, key)
		}
		if key.Revoked() != (i == 2) {
			t.Errorf("key %d revoked = %v", i, key.Revoked())
		}
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'sandboxes' AND column_name = 'created_by_key_id'`); n != 1 {
		t.Fatal("sandboxes.created_by_key_id is missing")
	}
}

// TestAPIKeysSchemaConstraints proves the checks of 00070: the lane, the
// public id's shape and uniqueness, the required actions, the length of the
// last four, and api_key_usage's key and count.
func TestAPIKeysSchemaConstraints(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	first, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "first", Actions: []string{"exec"}})
	second, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "second", Actions: []string{"exec"}})
	genExec(t, s, `INSERT INTO api_key_usage (key_id, day, requests) VALUES ($1, '2026-12-17', 1)`, first.ID)

	tests := []struct {
		name string
		sql  string
		args []any
		code string
	}{
		{"unknown lane", `UPDATE api_keys SET credential_lane = 'other' WHERE id = $1`, []any{first.ID}, "23514"},
		{"no lane", `UPDATE api_keys SET credential_lane = NULL WHERE id = $1`, []any{first.ID}, "23502"},
		{"public id shape", `UPDATE api_keys SET public_id = 'sak_UPPERCASEUPPERCASEUPPERCA' WHERE id = $1`, []any{first.ID}, "23514"},
		{"public id taken", `UPDATE api_keys SET public_id = $2 WHERE id = $1`, []any{first.ID, second.PublicID}, "23505"},
		{"no actions", `UPDATE api_keys SET actions = NULL WHERE id = $1`, []any{first.ID}, "23502"},
		{"last four too long", `UPDATE api_keys SET key_last_four = 'abcde' WHERE id = $1`, []any{first.ID}, "23514"},
		{"usage twice for one day", `INSERT INTO api_key_usage (key_id, day, requests) VALUES ($1, '2026-12-17', 1)`, []any{first.ID}, "23505"},
		{"negative usage", `INSERT INTO api_key_usage (key_id, day, requests) VALUES ($1, '2026-12-18', -1)`, []any{first.ID}, "23514"},
		{"usage of no key", `INSERT INTO api_key_usage (key_id, day, requests) VALUES ($1, '2026-12-18', 1)`, []any{uuid.NewV7()}, "23503"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.Pool().Exec(t.Context(), tc.sql, tc.args...)
			if got := apiKeysPgCode(err); got != tc.code {
				t.Fatalf("SQLSTATE = %q (%v), want %s", got, err, tc.code)
			}
		})
	}
}

// TestCreateAPIKey proves a created key stores only its digest, returns its
// secret once, and keeps its scope as given (nil lists apart from empty
// ones).
func TestCreateAPIKey(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	org := orgsDBOrg(t, s, own, "key-org").ID
	parent, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "parent", Actions: []string{"*"}})
	expires := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	env := uuid.NewV7()
	key, secret := apiKeysCreate(t, s, own, db.NewAPIKey{
		Name: "ci", Prefix: "bmb_", ExpiresAt: &expires,
		Actions: []string{"exec", "file.read"}, SandboxIDs: []string{"bx_one"},
		EnvironmentIDs: []uuid.UUID{env}, OrgID: &org, ParentKeyID: &parent.ID,
	})

	if !strings.HasPrefix(secret, "bmb_") || len(secret) != len("bmb_")+52 {
		t.Fatalf("secret shape: prefix %v, length %d", strings.HasPrefix(secret, "bmb_"), len(secret))
	}
	if key.KeyLastFour != secret[len(secret)-4:] {
		t.Error("key_last_four is not the end of the secret")
	}
	if key.KeySHA256 != sha256.Sum256([]byte(secret)) {
		t.Error("the stored digest is not the SHA-256 of the secret")
	}
	if key.CredentialLane != db.CredentialScoped || key.Grandfathered || key.PublicID != db.APIKeyPublicID(key.ID) {
		t.Errorf("lane/grandfathered/public id = %q/%v/%q", key.CredentialLane, key.Grandfathered, key.PublicID)
	}
	got, err := s.APIKeyByDigest(t.Context(), sha256.Sum256([]byte(secret)))
	if err != nil || got.ID != key.ID {
		t.Fatalf("by digest: %v", err)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(expires) ||
		!slices.Equal(got.Actions, []string{"exec", "file.read"}) ||
		!slices.Equal(got.SandboxIDs, []string{"bx_one"}) ||
		!slices.Equal(got.EnvironmentIDs, []uuid.UUID{env}) ||
		got.OrgID == nil || *got.OrgID != org || got.ParentKeyID == nil || *got.ParentKeyID != parent.ID {
		t.Fatalf("scope did not round-trip: %+v", got)
	}
	var row string
	if err := s.Pool().QueryRow(t.Context(), `SELECT k::text FROM api_keys k WHERE id = $1`, key.ID).Scan(&row); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(row, secret) || strings.Contains(row, secret[len("bmb_"):]) {
		t.Fatal("the stored row holds the secret")
	}

	// Nil reaches everything; empty reaches nothing. Both survive.
	all, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "all", Actions: []string{"exec"}})
	none, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "none", Actions: []string{"exec"},
		SandboxIDs: []string{}, EnvironmentIDs: []uuid.UUID{}})
	if all.SandboxIDs != nil || all.EnvironmentIDs != nil || all.ExpiresAt != nil {
		t.Errorf("nil scope came back as %v/%v/%v", all.SandboxIDs, all.EnvironmentIDs, all.ExpiresAt)
	}
	if none.SandboxIDs == nil || len(none.SandboxIDs) != 0 || none.EnvironmentIDs == nil || len(none.EnvironmentIDs) != 0 {
		t.Errorf("empty scope came back as %v/%v", none.SandboxIDs, none.EnvironmentIDs)
	}
	// Two keys never share a secret.
	_, again := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "again", Actions: []string{"exec"}})
	if again == secret {
		t.Fatal("two keys got the same secret")
	}
}

// TestAPIKeysOwnerScoped proves every owner method hides another account's
// keys as not found and lists only the owner's.
func TestAPIKeysOwnerScoped(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	key, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "mine", Actions: []string{"exec"}})
	apiKeysCreate(t, s, other, db.NewAPIKey{Name: "theirs", Actions: []string{"exec"}})

	if _, err := s.APIKeyByPublicID(t.Context(), other, key.PublicID); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign get: %v", err)
	}
	if _, err := s.RevokeAPIKey(t.Context(), other, key.PublicID); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign revoke: %v", err)
	}
	if _, _, err := s.RotateAPIKey(t.Context(), other, key.PublicID, "bmb_"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign rotate: %v", err)
	}
	if got, err := s.APIKeyByID(t.Context(), key.ID); err != nil || got.Revoked() {
		t.Fatalf("the foreign calls changed the key: %v %+v", err, got)
	}
	keys, err := s.APIKeys(t.Context(), own)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0].ID != key.ID {
		t.Fatalf("list = %+v, want only the owner's key", keys)
	}
}

// TestRevokeAPIKey proves revoking is idempotent (the first time stays) and
// the authentication lookup still finds the row, revoked, so the caller
// refuses it.
func TestRevokeAPIKey(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	key, secret := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "k", Actions: []string{"exec"}})
	first, err := s.RevokeAPIKey(t.Context(), own, key.PublicID)
	if err != nil || !first.Revoked() {
		t.Fatalf("revoke: %v %+v", err, first)
	}
	again, err := s.RevokeAPIKey(t.Context(), own, key.PublicID)
	if err != nil || again.RevokedAt == nil || !again.RevokedAt.Equal(*first.RevokedAt) {
		t.Fatalf("revoke again: %v, first %v, again %v", err, first.RevokedAt, again.RevokedAt)
	}
	got, err := s.APIKeyByDigest(t.Context(), sha256.Sum256([]byte(secret)))
	if err != nil || !got.Revoked() {
		t.Fatalf("lookup after revoke: %v %+v", err, got)
	}
	if _, err := s.RevokeAPIKey(t.Context(), own, db.APIKeyPublicID(uuid.NewV7())); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("revoke unknown: %v", err)
	}
}

// TestRotateAPIKey proves a rotation replaces the secret and keeps the id,
// public id, scope and expiry; the old secret stops matching at once; a
// revoked or expired key is refused.
func TestRotateAPIKey(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	expires := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	key, oldSecret := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "rot", ExpiresAt: &expires,
		Actions: []string{"exec"}, SandboxIDs: []string{"bx_a"}})
	rotated, newSecret, err := s.RotateAPIKey(t.Context(), own, key.PublicID, "bmb_")
	if err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if newSecret == oldSecret || rotated.KeyLastFour != newSecret[len(newSecret)-4:] {
		t.Fatal("rotation kept the secret or the wrong last four")
	}
	if rotated.ID != key.ID || rotated.PublicID != key.PublicID || rotated.ExpiresAt == nil ||
		!rotated.ExpiresAt.Equal(expires) || !slices.Equal(rotated.Actions, key.Actions) ||
		!slices.Equal(rotated.SandboxIDs, key.SandboxIDs) {
		t.Fatalf("rotation changed the key: %+v", rotated)
	}
	if _, err := s.APIKeyByDigest(t.Context(), sha256.Sum256([]byte(oldSecret))); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("old secret after rotate: %v", err)
	}
	if got, err := s.APIKeyByDigest(t.Context(), sha256.Sum256([]byte(newSecret))); err != nil || got.ID != key.ID {
		t.Fatalf("new secret after rotate: %v", err)
	}

	expired, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "old", Actions: []string{"exec"}})
	genExec(t, s, `UPDATE api_keys SET expires_at = now() - interval '1 second' WHERE id = $1`, expired.ID)
	if _, _, err := s.RotateAPIKey(t.Context(), own, expired.PublicID, "bmb_"); !errors.Is(err, db.ErrKeyExpired) {
		t.Fatalf("rotate expired: %v", err)
	}
	if _, err := s.RevokeAPIKey(t.Context(), own, key.PublicID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.RotateAPIKey(t.Context(), own, key.PublicID, "bmb_"); !errors.Is(err, db.ErrKeyRevoked) {
		t.Fatalf("rotate revoked: %v", err)
	}
}

// TestRecordKeyUse proves one flush adds requests per key and UTC day, moves
// last_used_at forward only, and skips a key that no longer exists.
func TestRecordKeyUse(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	a, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "a", Actions: []string{"exec"}})
	b, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "b", Actions: []string{"exec"}})
	// 23:30 at UTC-5 is the next day in UTC.
	late := time.Date(2026, 12, 16, 23, 30, 0, 0, time.FixedZone("UTC-5", -5*3600))
	earlier := late.Add(-time.Hour)

	gone := uuid.NewV7() // a key that does not exist
	if err := s.RecordKeyUse(t.Context(), map[uuid.UUID]db.KeyUse{
		a.ID: {LastUsed: late, Requests: 3},
		b.ID: {LastUsed: earlier, Requests: 1},
		gone: {LastUsed: late, Requests: 9},
	}); err != nil {
		t.Fatalf("first flush: %v", err)
	}
	if err := s.RecordKeyUse(t.Context(), map[uuid.UUID]db.KeyUse{
		a.ID: {LastUsed: earlier, Requests: 2}, // older than what is stored
	}); err != nil {
		t.Fatalf("second flush: %v", err)
	}
	usage := func(key uuid.UUID, day string) int64 {
		t.Helper()
		return count(t, s, `SELECT COALESCE(sum(requests), 0)::bigint FROM api_key_usage
			WHERE key_id = $1 AND day = $2::date`, key, day)
	}
	// Both flushes' last uses are on the 16th at UTC-5 and on the 17th in
	// UTC: the two counts add up on the UTC day.
	if got := usage(a.ID, "2026-12-17"); got != 5 {
		t.Errorf("a on 2026-12-17 (UTC) = %d, want 5", got)
	}
	if got := usage(a.ID, "2026-12-16"); got != 0 {
		t.Errorf("a on 2026-12-16 = %d, want 0: the day is UTC", got)
	}
	if got := usage(b.ID, "2026-12-17"); got != 1 {
		t.Errorf("b = %d, want 1", got)
	}
	if n := count(t, s, `SELECT count(*) FROM api_key_usage`); n != 2 {
		t.Errorf("usage rows = %d, want 2 (the gone key wrote none)", n)
	}
	got, err := s.APIKeyByID(t.Context(), a.ID)
	if err != nil || got.LastUsedAt == nil || !got.LastUsedAt.Equal(late) {
		t.Fatalf("a last used = %v (%v), want %v: it must not move back", got.LastUsedAt, err, late)
	}
	if err := s.RecordKeyUse(t.Context(), nil); err != nil {
		t.Fatalf("empty flush: %v", err)
	}
}

// TestRevokeLegacyKeysExcept proves the bootstrap's revoke: legacy keys
// outside keep are revoked (and returned), kept ones, already revoked ones
// and scoped-v1 keys are untouched, across owners.
func TestRevokeLegacyKeysExcept(t *testing.T) {
	s := dbtestOpen(t)
	a, b := owner(t, s), owner(t, s)
	keepDigest := sha256.Sum256([]byte("bmb_keep"))
	dropDigest := sha256.Sum256([]byte("bmb_drop"))
	otherDigest := sha256.Sum256([]byte("bmb_other_owner"))
	revokedDigest := sha256.Sum256([]byte("bmb_already"))
	kept, err := s.EnsureAPIKey(t.Context(), a, "keep", "bmb_", keepDigest)
	if err != nil {
		t.Fatal(err)
	}
	dropped, err := s.EnsureAPIKey(t.Context(), a, "drop", "bmb_", dropDigest)
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.EnsureAPIKey(t.Context(), b, "other", "bmb_", otherDigest)
	if err != nil {
		t.Fatal(err)
	}
	already, err := s.EnsureAPIKey(t.Context(), a, "already", "bmb_", revokedDigest)
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.RevokeAPIKey(t.Context(), a, already.PublicID)
	if err != nil {
		t.Fatal(err)
	}
	scoped, _ := apiKeysCreate(t, s, a, db.NewAPIKey{Name: "scoped", Actions: []string{"exec"}})

	revoked, err := s.RevokeLegacyKeysExcept(t.Context(), [][32]byte{keepDigest})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]uuid.UUID, 0, len(revoked))
	for _, key := range revoked {
		got = append(got, key.ID)
	}
	slices.SortFunc(got, uuid.UUID.Compare)
	want := []uuid.UUID{dropped.ID, other.ID}
	slices.SortFunc(want, uuid.UUID.Compare)
	if !slices.Equal(got, want) {
		t.Fatalf("revoked %v, want the dropped key and the other owner's %v", got, want)
	}
	for _, check := range []struct {
		name    string
		id      uuid.UUID
		revoked bool
	}{
		{"kept", kept.ID, false}, {"dropped", dropped.ID, true}, {"other owner", other.ID, true}, {"scoped", scoped.ID, false},
	} {
		key, err := s.APIKeyByID(t.Context(), check.id)
		if err != nil || key.Revoked() != check.revoked {
			t.Errorf("%s: revoked = %v (%v), want %v", check.name, key.Revoked(), err, check.revoked)
		}
	}
	if key, err := s.APIKeyByID(t.Context(), already.ID); err != nil || !key.RevokedAt.Equal(*first.RevokedAt) {
		t.Errorf("an already revoked key was revoked again: %v", err)
	}
}

// TestEnsureAPIKeyLegacy proves a file key is stored as a legacy key with
// every action, and a revoked one is refused with its row, so the caller can
// name it.
func TestEnsureAPIKeyLegacy(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	digest := sha256.Sum256([]byte("bmb_file_key"))
	key, err := s.EnsureAPIKey(t.Context(), own, "main", "bmb_", digest)
	if err != nil {
		t.Fatal(err)
	}
	if key.CredentialLane != db.CredentialLegacy || !key.Grandfathered || !slices.Equal(key.Actions, []string{"*"}) ||
		key.PublicID != db.APIKeyPublicID(key.ID) || key.ExpiresAt != nil {
		t.Fatalf("file key = %+v", key)
	}
	if _, err := s.RevokeAPIKey(t.Context(), own, key.PublicID); err != nil {
		t.Fatal(err)
	}
	again, err := s.EnsureAPIKey(t.Context(), own, "main", "bmb_", digest)
	if !errors.Is(err, db.ErrKeyRevoked) || again.PublicID != key.PublicID {
		t.Fatalf("revoked file key: %v, public id %q", err, again.PublicID)
	}
}
