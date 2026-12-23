package server

// The api role's key path over a real store: revoke, expiry, the file key
// bootstrap across a restart and the batched use. They require
// BBRAFT_TEST_DATABASE_URL (dbtest skips without it, and fails under
// BBRAFT_TEST_REQUIRE_ALL=1).

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// apiKeyPgFileKey is the file key of these tests.
const apiKeyPgFileKey = "bmb_pgfilekey0123456789abcdef"

// apiKeyPgBoot runs the role's bootstrap over store with one file key, as a
// start of the api role does.
func apiKeyPgBoot(t *testing.T, store *db.Store) *apiKeyAuth {
	t.Helper()
	keys, err := auth.NewKeys([]auth.KeyConfig{{ID: "main", Owner: "pg-owner", Raw: apiKeyPgFileKey}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := bootstrapAuth(t.Context(), store, keys, "bmb_", testLogger(), APIKeyTiming{})
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	return a
}

// TestAPIKeyPgRevokeAndRestart: a file key works with every action; revoked
// in the database, its next request is 401; after a restart (a second
// bootstrap) the role starts and the key is still 401.
func TestAPIKeyPgRevokeAndRestart(t *testing.T) {
	store := dbtest.Open(t)
	a := apiKeyPgBoot(t, store)
	recorder, seen := apiKeyTestDo(t, a, "Bearer "+apiKeyPgFileKey)
	if recorder.Code != http.StatusNoContent || !slices.Equal(seen.Actions, []string{auth.ActionAll}) {
		t.Fatalf("file key: %d %+v", recorder.Code, seen)
	}
	keyID := seen.KeyID
	account := seen.Owner

	owner, err := store.EnsureAccount(t.Context(), "pg-owner")
	if err != nil || owner.ID.String() != account {
		t.Fatalf("owner: %v", err)
	}
	if _, err := store.RevokeAPIKey(t.Context(), owner.ID, seen.KeyPublicID); err != nil {
		t.Fatal(err)
	}
	if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyPgFileKey); recorder.Code != http.StatusUnauthorized {
		t.Fatalf("the request after the revoke: %d, want 401", recorder.Code)
	}

	restarted := apiKeyPgBoot(t, store)
	if recorder, _ := apiKeyTestDo(t, restarted, "Bearer "+apiKeyPgFileKey); recorder.Code != http.StatusUnauthorized {
		t.Fatalf("the revoked file key after a restart: %d, want 401", recorder.Code)
	}
	if n := apiKeyPgCount(t, store, `SELECT count(*) FROM api_keys WHERE id::text = $1 AND revoked_at IS NOT NULL`, keyID); n != 1 {
		t.Fatalf("the restart changed the revoked row (%d revoked rows)", n)
	}
}

// TestAPIKeyPgRemovedFromFile: a file key removed from the keys file is 401
// after a restart, and stays 401 when added back; a scoped key made through
// the API survives both restarts.
func TestAPIKeyPgRemovedFromFile(t *testing.T) {
	const kept = "bmb_pgkeptfilekey0123456789"
	store := dbtest.Open(t)
	start := func(raws ...string) *apiKeyAuth {
		t.Helper()
		configs := make([]auth.KeyConfig, 0, len(raws))
		for _, raw := range raws {
			name := "kept"
			if raw == apiKeyPgFileKey {
				name = "main"
			}
			configs = append(configs, auth.KeyConfig{ID: name, Owner: "pg-owner", Raw: raw})
		}
		keys, err := auth.NewKeys(configs)
		if err != nil {
			t.Fatal(err)
		}
		a, err := bootstrapAuth(t.Context(), store, keys, "bmb_", testLogger(), APIKeyTiming{})
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		return a
	}
	status := func(a *apiKeyAuth, secret string) int {
		t.Helper()
		recorder, _ := apiKeyTestDo(t, a, "Bearer "+secret)
		return recorder.Code
	}

	first := start(apiKeyPgFileKey, kept)
	owner, err := store.EnsureAccount(t.Context(), "pg-owner")
	if err != nil {
		t.Fatal(err)
	}
	_, scoped, err := store.CreateAPIKey(t.Context(), owner.ID, db.NewAPIKey{Name: "api", Prefix: "bmb_", Actions: []string{"exec"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := status(first, apiKeyPgFileKey); got != http.StatusNoContent {
		t.Fatalf("file key before removal: %d", got)
	}

	restarted := start(kept)
	if got := status(restarted, apiKeyPgFileKey); got != http.StatusUnauthorized {
		t.Fatalf("removed file key after a restart: %d, want 401", got)
	}
	if got := status(restarted, kept); got != http.StatusNoContent {
		t.Fatalf("kept file key: %d", got)
	}
	if got := status(restarted, scoped); got != http.StatusNoContent {
		t.Fatalf("scoped key after a restart: %d", got)
	}

	again := start(apiKeyPgFileKey, kept)
	if got := status(again, apiKeyPgFileKey); got != http.StatusUnauthorized {
		t.Fatalf("re-added file key: %d, want 401", got)
	}
	if got := status(again, scoped); got != http.StatusNoContent {
		t.Fatalf("scoped key after the third start: %d", got)
	}
}

// TestAPIKeyPgScopedKey: a created key reaches the handler with its scope;
// once expired it is 403 api_key_expired on the next request.
func TestAPIKeyPgScopedKey(t *testing.T) {
	store := dbtest.Open(t)
	a := apiKeyPgBoot(t, store)
	owner, err := store.EnsureAccount(t.Context(), "pg-owner")
	if err != nil {
		t.Fatal(err)
	}
	key, secret, err := store.CreateAPIKey(t.Context(), owner.ID, db.NewAPIKey{
		Name: "scoped", Prefix: "bmb_", Actions: []string{"exec"}, SandboxIDs: []string{"bx_only"},
	})
	if err != nil {
		t.Fatal(err)
	}
	recorder, seen := apiKeyTestDo(t, a, "Bearer "+secret)
	if recorder.Code != http.StatusNoContent || seen.KeyID != key.ID.String() ||
		!slices.Equal(seen.Actions, []string{"exec"}) || !slices.Equal(seen.SandboxIDs, []string{"bx_only"}) {
		t.Fatalf("scoped key: %d %+v", recorder.Code, seen)
	}
	if _, err := store.Pool().Exec(t.Context(),
		`UPDATE api_keys SET expires_at = now() - interval '1 second' WHERE id = $1`, key.ID); err != nil {
		t.Fatal(err)
	}
	recorder, _ = apiKeyTestDo(t, a, "Bearer "+secret)
	if body := apiKeyTestDecode(t, recorder); recorder.Code != http.StatusForbidden || body.Code != "api_key_expired" {
		t.Fatalf("expired key: %d %s", recorder.Code, body.Code)
	}
}

// TestAPIKeyPgUseIsBatched: requests write nothing; one flush records them
// all, in last_used_at and api_key_usage.
func TestAPIKeyPgUseIsBatched(t *testing.T) {
	const n = 7
	store := dbtest.Open(t)
	a := apiKeyPgBoot(t, store)
	for range n {
		if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyPgFileKey); recorder.Code != http.StatusNoContent {
			t.Fatalf("request: %d", recorder.Code)
		}
	}
	if used := apiKeyPgCount(t, store, `SELECT count(*) FROM api_keys WHERE last_used_at IS NOT NULL`); used != 0 {
		t.Fatalf("requests wrote last_used_at on %d keys", used)
	}
	if rows := apiKeyPgCount(t, store, `SELECT count(*) FROM api_key_usage`); rows != 0 {
		t.Fatalf("requests wrote %d usage rows", rows)
	}
	if err := a.uses.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := apiKeyPgCount(t, store, `SELECT COALESCE(sum(requests), 0)::bigint FROM api_key_usage`); got != n {
		t.Fatalf("recorded requests = %d, want %d", got, n)
	}
	var lastUsed *time.Time
	if err := store.Pool().QueryRow(t.Context(), `SELECT max(last_used_at) FROM api_keys`).Scan(&lastUsed); err != nil {
		t.Fatal(err)
	}
	if lastUsed == nil || time.Since(*lastUsed) > time.Minute {
		t.Fatalf("last_used_at = %v", lastUsed)
	}
}

// APIKeyUsedEventually waits until the key with digest has a last use
// recorded, as the api role's batched flush writes it (every
// DefaultKeyUseFlushEvery unless a test sets APIKeyTiming), and returns its
// row. It is exported for the daemon and e2e tests of package server_test.
func APIKeyUsedEventually(t *testing.T, store *db.Store, digest [32]byte) db.APIKey {
	t.Helper()
	deadline := time.Now().Add(DefaultKeyUseFlushEvery + 10*time.Second)
	for {
		key, err := store.APIKeyBySHA256(t.Context(), digest)
		if err == nil && key.LastUsedAt != nil {
			return key
		}
		if time.Now().After(deadline) {
			t.Fatalf("api key last use was not recorded (lookup error: %v)", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// apiKeyPgCount runs one count query.
func apiKeyPgCount(t *testing.T, store *db.Store, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := store.Pool().QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return n
}
