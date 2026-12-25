package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/guestcalls"
)

// apiKeyTestSecret is the raw bearer key of the tests. It must never appear
// in a log line, an error or a response.
const apiKeyTestSecret = "bmb_apikeytestsecret0123456789"

// apiKeyTestStore is an APIAuthStore in memory. It counts lookups and
// writes (every RecordKeyUse, and every Ensure call once sealed is set after
// the bootstrap), and can fail lookups and flushes.
type apiKeyTestStore struct {
	mu         sync.Mutex
	account    db.Account
	byDigest   map[[32]byte]db.APIKey
	sealed     bool
	lookups    int
	writes     int
	recorded   []map[uuid.UUID]db.KeyUse
	lookupErr  error
	recordErr  error
	ensureKeys func(accountID uuid.UUID, name, prefix string, digest [32]byte) (db.APIKey, error)
	// orgs are the orgs every person of this store is a member of.
	orgs   map[uuid.UUID]db.OrgMembership
	orgErr error
}

func newAPIKeyTestStore() *apiKeyTestStore {
	return &apiKeyTestStore{byDigest: make(map[[32]byte]db.APIKey)}
}

func (s *apiKeyTestStore) EnsureAccount(_ context.Context, name string) (db.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		s.writes++
	}
	if s.account.ID == uuid.Nil() {
		s.account = db.Account{ID: uuid.NewV7(), Name: name}
	}
	return s.account, nil
}

func (s *apiKeyTestStore) EnsureAPIKey(_ context.Context, accountID uuid.UUID, name, prefix string, digest [32]byte) (db.APIKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		s.writes++
	}
	if s.ensureKeys != nil {
		return s.ensureKeys(accountID, name, prefix, digest)
	}
	if key, ok := s.byDigest[digest]; ok {
		if key.Revoked() {
			return key, db.ErrKeyRevoked
		}
		return key, nil
	}
	id := uuid.NewV7()
	key := db.APIKey{
		ID: id, AccountID: accountID, Name: name, Prefix: prefix, KeySHA256: digest,
		PublicID: db.APIKeyPublicID(id), CredentialLane: db.CredentialLegacy,
		Actions: []string{auth.ActionAll}, Grandfathered: true,
	}
	s.byDigest[digest] = key
	return key, nil
}

func (s *apiKeyTestStore) RevokeLegacyKeysExcept(_ context.Context, keep [][32]byte) ([]db.APIKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		s.writes++
	}
	var revoked []db.APIKey
	for digest, key := range s.byDigest {
		if key.CredentialLane != db.CredentialLegacy || key.Revoked() || slices.Contains(keep, digest) {
			continue
		}
		key.RevokedAt = new(time.Now())
		s.byDigest[digest] = key
		revoked = append(revoked, key)
	}
	return revoked, nil
}

func (s *apiKeyTestStore) APIKeyByDigest(_ context.Context, digest [32]byte) (db.APIKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups++
	if s.lookupErr != nil {
		return db.APIKey{}, s.lookupErr
	}
	key, ok := s.byDigest[digest]
	if !ok {
		return db.APIKey{}, db.ErrNotFound
	}
	return key, nil
}

func (s *apiKeyTestStore) APIKeyByID(_ context.Context, id uuid.UUID) (db.APIKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups++
	if s.lookupErr != nil {
		return db.APIKey{}, s.lookupErr
	}
	for _, key := range s.byDigest {
		if key.ID == id {
			return key, nil
		}
	}
	return db.APIKey{}, db.ErrNotFound
}

func (s *apiKeyTestStore) RecordKeyUse(_ context.Context, uses map[uuid.UUID]db.KeyUse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	if s.recordErr != nil {
		return s.recordErr
	}
	s.recorded = append(s.recorded, uses)
	return nil
}

func (s *apiKeyTestStore) PersonOrg(_ context.Context, _, org uuid.UUID) (db.OrgMembership, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.orgErr != nil {
		return db.OrgMembership{}, s.orgErr
	}
	m, ok := s.orgs[org]
	if !ok {
		return db.OrgMembership{}, db.ErrNotFound
	}
	return m, nil
}

// put stores key under the digest of secret, with a fresh id and public id
// unless key has them.
func (s *apiKeyTestStore) put(secret string, key db.APIKey) db.APIKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key.ID == uuid.Nil() {
		key.ID = uuid.NewV7()
	}
	if key.AccountID == uuid.Nil() {
		key.AccountID = uuid.NewV7()
	}
	key.PublicID = db.APIKeyPublicID(key.ID)
	key.KeySHA256 = sha256.Sum256([]byte(secret))
	s.byDigest[key.KeySHA256] = key
	return key
}

// update changes the stored key of secret.
func (s *apiKeyTestStore) update(secret string, change func(*db.APIKey)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	digest := sha256.Sum256([]byte(secret))
	key := s.byDigest[digest]
	change(&key)
	s.byDigest[digest] = key
}

func (s *apiKeyTestStore) counts() (lookups, writes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookups, s.writes
}

// apiKeyTestLog captures a logger's output.
type apiKeyTestLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *apiKeyTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *apiKeyTestLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func (l *apiKeyTestLog) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// apiKeyTestAuth builds the authenticator over store with no configured
// file key of its own beyond one unrelated record.
func apiKeyTestAuth(t *testing.T, store *apiKeyTestStore, log *apiKeyTestLog, timing APIKeyTiming) *apiKeyAuth {
	t.Helper()
	keys, err := auth.NewKeys([]auth.KeyConfig{{ID: "boot", Owner: "boot-owner", Raw: "bmb_bootkeyunused"}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := bootstrapAuth(t.Context(), store, keys, "bmb_", log.logger(), timing)
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	store.mu.Lock()
	store.sealed = true
	store.mu.Unlock()
	return a
}

// apiKeyTestDo sends one request with the given Authorization header
// through the middleware and returns the response and the identity the
// handler saw, if it ran.
func apiKeyTestDo(t *testing.T, a *apiKeyAuth, authorization string) (*httptest.ResponseRecorder, *auth.Identity) {
	t.Helper()
	var seen *auth.Identity
	handler := a.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		identity, ok := auth.IdentityFrom(r.Context())
		if !ok {
			t.Error("handler ran without an identity")
		}
		seen = &identity
		w.WriteHeader(http.StatusNoContent)
	}))
	request := httptest.NewRequest(http.MethodGet, "/api/v1/me", nil)
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder, seen
}

// apiKeyTestEnvelope is the comparable part of an error body: everything
// but the request id, which differs per request.
type apiKeyTestEnvelope struct {
	OK      bool   `json:"ok"`
	Type    string `json:"type"`
	Status  int    `json:"status"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Error   struct {
		Code    string `json:"code"`
		Status  int    `json:"status"`
		Message string `json:"message"`
	} `json:"error"`
}

func apiKeyTestDecode(t *testing.T, recorder *httptest.ResponseRecorder) apiKeyTestEnvelope {
	t.Helper()
	var envelope apiKeyTestEnvelope
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("body is not an error envelope: %v: %s", err, recorder.Body.String())
	}
	return envelope
}

// TestAPIKeyMiddleware covers the request path: a valid key reaches the
// handler with its scope, every refused key gets the same 401 after exactly
// one lookup (none for a token without the prefix), an expired key 403
// api_key_expired, and a database failure a safe 500.
func TestAPIKeyMiddleware(t *testing.T) {
	expires := time.Now().Add(time.Hour).UTC()
	org := uuid.NewV7()
	env := uuid.NewV7()
	unauthorizedBody := func(t *testing.T) apiKeyTestEnvelope {
		store := newAPIKeyTestStore()
		recorder, _ := apiKeyTestDo(t, apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{}), "Bearer bmb_unknown")
		return apiKeyTestDecode(t, recorder)
	}(t)
	if unauthorizedBody.Status != http.StatusUnauthorized || unauthorizedBody.Code != apierr.CodeUnauthorized {
		t.Fatalf("unknown key = %+v", unauthorizedBody)
	}

	tests := []struct {
		name          string
		authorization string
		setup         func(*apiKeyTestStore)
		wantStatus    int
		wantCode      string
		wantLookups   int
		sameAsUnknown bool
	}{
		{name: "valid", authorization: "Bearer " + apiKeyTestSecret, wantStatus: http.StatusNoContent, wantLookups: 1},
		{name: "lowercase scheme", authorization: "bearer " + apiKeyTestSecret, wantStatus: http.StatusNoContent, wantLookups: 1},
		{name: "unknown", authorization: "Bearer bmb_someotherkey", wantStatus: http.StatusUnauthorized, wantLookups: 1, sameAsUnknown: true},
		{name: "revoked", authorization: "Bearer " + apiKeyTestSecret, setup: func(s *apiKeyTestStore) {
			s.update(apiKeyTestSecret, func(k *db.APIKey) { k.RevokedAt = new(time.Now()) })
		}, wantStatus: http.StatusUnauthorized, wantLookups: 1, sameAsUnknown: true},
		{name: "revoked and expired", authorization: "Bearer " + apiKeyTestSecret, setup: func(s *apiKeyTestStore) {
			s.update(apiKeyTestSecret, func(k *db.APIKey) {
				k.RevokedAt = new(time.Now())
				k.ExpiresAt = new(time.Now().Add(-time.Hour))
			})
		}, wantStatus: http.StatusUnauthorized, wantLookups: 1, sameAsUnknown: true},
		{name: "expired", authorization: "Bearer " + apiKeyTestSecret, setup: func(s *apiKeyTestStore) {
			s.update(apiKeyTestSecret, func(k *db.APIKey) { k.ExpiresAt = new(time.Now().Add(-time.Second)) })
		}, wantStatus: http.StatusForbidden, wantCode: apierr.CodeAPIKeyExpired, wantLookups: 1},
		{name: "no prefix", authorization: "Bearer other_" + apiKeyTestSecret, wantStatus: http.StatusUnauthorized, wantLookups: 0, sameAsUnknown: true},
		{name: "no header", authorization: "", wantStatus: http.StatusUnauthorized, wantLookups: 0, sameAsUnknown: true},
		{name: "basic scheme", authorization: "Basic " + apiKeyTestSecret, wantStatus: http.StatusUnauthorized, wantLookups: 0, sameAsUnknown: true},
		{name: "database failure", authorization: "Bearer " + apiKeyTestSecret, setup: func(s *apiKeyTestStore) {
			s.lookupErr = errors.New("dial postgres://user:password@db/" + apiKeyTestSecret)
		}, wantStatus: http.StatusInternalServerError, wantCode: apierr.CodeInternal, wantLookups: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newAPIKeyTestStore()
			log := &apiKeyTestLog{}
			a := apiKeyTestAuth(t, store, log, APIKeyTiming{})
			key := store.put(apiKeyTestSecret, db.APIKey{
				CredentialLane: db.CredentialScoped, ExpiresAt: &expires,
				Actions: []string{"exec", "file.read"}, SandboxIDs: []string{"bx_one"},
				EnvironmentIDs: []uuid.UUID{env}, OrgID: &org,
			})
			if tc.setup != nil {
				tc.setup(store)
			}
			before, _ := store.counts()
			recorder, seen := apiKeyTestDo(t, a, tc.authorization)
			after, writes := store.counts()

			if recorder.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", recorder.Code, tc.wantStatus, recorder.Body.String())
			}
			if got := after - before; got != tc.wantLookups {
				t.Errorf("lookups = %d, want %d", got, tc.wantLookups)
			}
			if writes != 0 {
				t.Errorf("the request path wrote %d times", writes)
			}
			if strings.Contains(recorder.Body.String(), apiKeyTestSecret) || strings.Contains(log.String(), apiKeyTestSecret) ||
				strings.Contains(log.String(), "password") {
				t.Fatalf("the secret or the driver text leaked:\nbody: %s\nlog: %s", recorder.Body.String(), log.String())
			}
			if tc.wantStatus == http.StatusNoContent {
				if seen == nil {
					t.Fatal("the handler did not run")
				}
				want := auth.Identity{
					Owner: key.AccountID.String(), KeyID: key.ID.String(), KeyPublicID: key.PublicID,
					Actions: []string{"exec", "file.read"}, SandboxIDs: []string{"bx_one"},
					EnvironmentIDs: []string{env.String()}, OrgID: org.String(), ExpiresAt: expires,
				}
				if seen.Owner != want.Owner || seen.KeyID != want.KeyID || seen.KeyPublicID != want.KeyPublicID ||
					!slices.Equal(seen.Actions, want.Actions) || !slices.Equal(seen.SandboxIDs, want.SandboxIDs) ||
					!slices.Equal(seen.EnvironmentIDs, want.EnvironmentIDs) || seen.OrgID != want.OrgID ||
					!seen.ExpiresAt.Equal(want.ExpiresAt) {
					t.Fatalf("identity = %+v, want %+v", *seen, want)
				}
				return
			}
			if seen != nil {
				t.Fatal("the handler ran for a refused request")
			}
			body := apiKeyTestDecode(t, recorder)
			if tc.sameAsUnknown {
				if body != unauthorizedBody {
					t.Fatalf("body = %+v, want the unknown key's %+v", body, unauthorizedBody)
				}
				return
			}
			if body.Code != tc.wantCode || body.Error.Code != tc.wantCode {
				t.Fatalf("code = %q, want %q", body.Code, tc.wantCode)
			}
		})
	}
}

// TestAPIKeyRevokeAppliesToTheNextRequest proves nothing is cached: the
// request after a revoke (or an expiry) is refused.
func TestAPIKeyRevokeAppliesToTheNextRequest(t *testing.T) {
	store := newAPIKeyTestStore()
	a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{})
	store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret); recorder.Code != http.StatusNoContent {
		t.Fatalf("before revoke: %d", recorder.Code)
	}
	store.update(apiKeyTestSecret, func(k *db.APIKey) { k.RevokedAt = new(time.Now()) })
	if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret); recorder.Code != http.StatusUnauthorized {
		t.Fatalf("after revoke: %d, want 401", recorder.Code)
	}
}

// TestAPIKeyUseIsBatched proves the request path never writes and one flush
// records every request: N requests, zero writes, then one write of N.
func TestAPIKeyUseIsBatched(t *testing.T) {
	const n = 25
	store := newAPIKeyTestStore()
	a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{})
	key := store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	for range n {
		if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret); recorder.Code != http.StatusNoContent {
			t.Fatalf("request: %d", recorder.Code)
		}
	}
	if _, writes := store.counts(); writes != 0 {
		t.Fatalf("writes during %d requests = %d, want 0", n, writes)
	}
	if err := a.uses.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, writes := store.counts(); writes != 1 {
		t.Fatalf("writes after one flush = %d, want 1", writes)
	}
	use := store.recorded[0][key.ID]
	if len(store.recorded[0]) != 1 || use.Requests != n || use.LastUsed.IsZero() {
		t.Fatalf("flushed %+v, want %d requests of one key", store.recorded[0], n)
	}
	// Nothing new: no write.
	if err := a.uses.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, writes := store.counts(); writes != 1 {
		t.Fatalf("an empty flush wrote")
	}
}

// TestAPIKeyUseFlushFailure proves a failed flush is no request error, keeps
// its counts in one entry per key, and the next flush writes them all.
func TestAPIKeyUseFlushFailure(t *testing.T) {
	store := newAPIKeyTestStore()
	log := &apiKeyTestLog{}
	a := apiKeyTestAuth(t, store, log, APIKeyTiming{})
	key := store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	other := store.put("bmb_otherkey", db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	store.recordErr = errors.New("password=hunter2")
	request := func(secret string) {
		t.Helper()
		if recorder, _ := apiKeyTestDo(t, a, "Bearer "+secret); recorder.Code != http.StatusNoContent {
			t.Fatalf("request with a failing flush: %d", recorder.Code)
		}
	}
	request(apiKeyTestSecret)
	request(apiKeyTestSecret)
	request("bmb_otherkey")
	if err := a.uses.flush(t.Context()); err == nil {
		t.Fatal("the flush did not fail")
	}
	request(apiKeyTestSecret)
	if err := a.uses.flush(t.Context()); err == nil {
		t.Fatal("the second flush did not fail")
	}
	a.uses.mu.Lock()
	pending := len(a.uses.pending)
	a.uses.mu.Unlock()
	if pending != 2 {
		t.Fatalf("pending entries = %d, want one per key (2)", pending)
	}
	store.mu.Lock()
	store.recordErr = nil
	store.mu.Unlock()
	if err := a.uses.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := store.recorded[0]
	if got[key.ID].Requests != 3 || got[other.ID].Requests != 1 {
		t.Fatalf("flushed %+v, want 3 and 1", got)
	}
	if strings.Contains(log.String(), "hunter2") || strings.Contains(log.String(), apiKeyTestSecret) {
		t.Fatalf("the flush failure logged driver text or key material: %s", log.String())
	}
	if !strings.Contains(log.String(), "api key use flush failed") {
		t.Fatalf("the flush failure was not logged: %s", log.String())
	}
}

// TestAPIKeyUseFinalFlush proves the recorder's run writes what is left when
// it stops, under a context of its own.
func TestAPIKeyUseFinalFlush(t *testing.T) {
	store := newAPIKeyTestStore()
	a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{FlushEvery: time.Hour})
	key := store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { a.uses.run(ctx) })
	if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret); recorder.Code != http.StatusNoContent {
		t.Fatalf("request: %d", recorder.Code)
	}
	stop()
	wg.Wait()
	if len(store.recorded) != 1 || store.recorded[0][key.ID].Requests != 1 {
		t.Fatalf("final flush wrote %+v", store.recorded)
	}
}

// TestAPIKeyUseTickFlush proves the recorder flushes on its own tick.
func TestAPIKeyUseTickFlush(t *testing.T) {
	store := newAPIKeyTestStore()
	a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{FlushEvery: time.Millisecond})
	store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { a.uses.run(ctx) })
	defer wg.Wait()
	defer stop()
	if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret); recorder.Code != http.StatusNoContent {
		t.Fatalf("request: %d", recorder.Code)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, writes := store.counts(); writes > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no flush on the tick")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestBootstrapKeepsRevokedFileKeyRefused is the fix for a file key revoked
// in the database: the role starts (before, bootstrap failed and the role
// with it), logs the key by name and public id only, and the key gets 401.
func TestBootstrapKeepsRevokedFileKeyRefused(t *testing.T) {
	store := newAPIKeyTestStore()
	keys, err := auth.NewKeys([]auth.KeyConfig{
		{ID: "main", Owner: "owner", Raw: apiKeyTestSecret},
		{ID: "second", Owner: "owner", Raw: "bmb_secondfilekey"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The first start writes both keys; then the first is revoked.
	if _, err := bootstrapAuth(t.Context(), store, keys, "bmb_", testLogger(), APIKeyTiming{}); err != nil {
		t.Fatalf("first start: %v", err)
	}
	store.update(apiKeyTestSecret, func(k *db.APIKey) { k.RevokedAt = new(time.Now()) })
	revoked, _ := store.APIKeyByDigest(t.Context(), sha256.Sum256([]byte(apiKeyTestSecret)))

	log := &apiKeyTestLog{}
	a, err := bootstrapAuth(t.Context(), store, keys, "bmb_", log.logger(), APIKeyTiming{})
	if err != nil {
		t.Fatalf("restart with a revoked file key: %v", err)
	}
	if recorder, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret); recorder.Code != http.StatusUnauthorized {
		t.Fatalf("revoked file key after restart: %d, want 401", recorder.Code)
	}
	recorder, seen := apiKeyTestDo(t, a, "Bearer bmb_secondfilekey")
	if recorder.Code != http.StatusNoContent || !slices.Equal(seen.Actions, []string{auth.ActionAll}) {
		t.Fatalf("other file key after restart: %d %+v", recorder.Code, seen)
	}
	if !strings.Contains(log.String(), "main") || !strings.Contains(log.String(), revoked.PublicID) {
		t.Fatalf("the log does not name the revoked key: %s", log.String())
	}
	if strings.Contains(log.String(), apiKeyTestSecret) {
		t.Fatal("the log holds the key")
	}
}

// TestBootstrapRevokesKeysRemovedFromFile proves a key removed from the keys
// file stops working at the next start, as it did when file keys lived only
// in memory, and stays refused when added back; a key made through the API
// is not a file key and survives every start.
func TestBootstrapRevokesKeysRemovedFromFile(t *testing.T) {
	const second = "bmb_secondfilekey"
	const scoped = "bmb_scopedapikey"
	store := newAPIKeyTestStore()
	start := func(t *testing.T, log *slog.Logger, raws ...string) *apiKeyAuth {
		t.Helper()
		configs := make([]auth.KeyConfig, 0, len(raws))
		for _, raw := range raws {
			name := "second"
			if raw == apiKeyTestSecret {
				name = "main"
			}
			configs = append(configs, auth.KeyConfig{ID: name, Owner: "owner", Raw: raw})
		}
		keys, err := auth.NewKeys(configs)
		if err != nil {
			t.Fatal(err)
		}
		a, err := bootstrapAuth(t.Context(), store, keys, "bmb_", log, APIKeyTiming{})
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		return a
	}
	status := func(t *testing.T, a *apiKeyAuth, secret string) int {
		t.Helper()
		recorder, _ := apiKeyTestDo(t, a, "Bearer "+secret)
		return recorder.Code
	}

	first := start(t, testLogger(), apiKeyTestSecret, second)
	store.put(scoped, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	if got := status(t, first, apiKeyTestSecret); got != http.StatusNoContent {
		t.Fatalf("file key before removal: %d", got)
	}
	mainKey, _ := store.APIKeyByDigest(t.Context(), sha256.Sum256([]byte(apiKeyTestSecret)))

	// The operator removes "main" from the file and restarts.
	log := &apiKeyTestLog{}
	restarted := start(t, log.logger(), second)
	if got := status(t, restarted, apiKeyTestSecret); got != http.StatusUnauthorized {
		t.Fatalf("removed file key after a restart: %d, want 401", got)
	}
	if got := status(t, restarted, second); got != http.StatusNoContent {
		t.Fatalf("kept file key after a restart: %d", got)
	}
	if got := status(t, restarted, scoped); got != http.StatusNoContent {
		t.Fatalf("scoped key after a restart: %d, want it untouched", got)
	}
	if !strings.Contains(log.String(), "removed from the keys file") || !strings.Contains(log.String(), "main") ||
		!strings.Contains(log.String(), mainKey.PublicID) {
		t.Fatalf("the removal is not logged by name and public id: %s", log.String())
	}
	if strings.Contains(log.String(), apiKeyTestSecret) {
		t.Fatal("the log holds the key")
	}

	// Adding it back does not bring it back.
	again := start(t, testLogger(), apiKeyTestSecret, second)
	if got := status(t, again, apiKeyTestSecret); got != http.StatusUnauthorized {
		t.Fatalf("re-added file key: %d, want 401", got)
	}
	if got := status(t, again, scoped); got != http.StatusNoContent {
		t.Fatalf("scoped key after the third start: %d", got)
	}
}

// TestBootstrapOtherFailuresStopTheRole proves only a revoked key is
// tolerated: a key owned by another account still stops the role, with an
// error that does not hold the key.
func TestBootstrapOtherFailuresStopTheRole(t *testing.T) {
	store := newAPIKeyTestStore()
	store.ensureKeys = func(uuid.UUID, string, string, [32]byte) (db.APIKey, error) {
		return db.APIKey{}, db.ErrKeyOwned
	}
	keys, err := auth.NewKeys([]auth.KeyConfig{{ID: "main", Owner: "owner", Raw: apiKeyTestSecret}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = bootstrapAuth(t.Context(), store, keys, "bmb_", testLogger(), APIKeyTiming{})
	if !errors.Is(err, db.ErrKeyOwned) {
		t.Fatalf("bootstrap = %v, want ErrKeyOwned", err)
	}
	if strings.Contains(err.Error(), apiKeyTestSecret) {
		t.Fatal("the error holds the key")
	}
}

// TestAPIKeyCheckKey covers the stream re-check: by key id, a gone or
// revoked key is revoked, an expired one expired, a failed read neither.
func TestAPIKeyCheckKey(t *testing.T) {
	tests := []struct {
		name   string
		change func(*db.APIKey)
		fail   error
		gone   bool
		want   error
	}{
		{name: "valid"},
		{name: "revoked", change: func(k *db.APIKey) { k.RevokedAt = new(time.Now()) }, want: auth.ErrKeyRevoked},
		{name: "expired", change: func(k *db.APIKey) { k.ExpiresAt = new(time.Now().Add(-time.Second)) }, want: auth.ErrKeyExpired},
		{name: "gone", gone: true, want: auth.ErrKeyRevoked},
		{name: "database failure", fail: errors.New("password=hunter2")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newAPIKeyTestStore()
			a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{})
			key := store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
			if tc.change != nil {
				store.update(apiKeyTestSecret, tc.change)
			}
			id := key.ID.String()
			if tc.gone {
				id = uuid.NewV7().String()
			}
			store.lookupErr = tc.fail
			err := a.CheckKey(t.Context(), id, key.AccountID.String())
			switch {
			case tc.fail != nil:
				if err == nil || errors.Is(err, auth.ErrKeyRevoked) || errors.Is(err, auth.ErrKeyExpired) {
					t.Fatalf("a failed read = %v, want an error that ends nothing", err)
				}
				if strings.Contains(err.Error(), "hunter2") {
					t.Fatal("the error holds driver text")
				}
			case !errors.Is(err, tc.want) || (tc.want == nil && err != nil):
				t.Fatalf("CheckKey = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestAPIKeyRequestCarriesKeyWatch proves the middleware hands handlers a
// watch that ends a stream once its key is revoked, through the real
// re-check.
func TestAPIKeyRequestCarriesKeyWatch(t *testing.T) {
	store := newAPIKeyTestStore()
	a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{RecheckEvery: time.Millisecond})
	store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
	var ended error
	handler := a.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, stop := auth.WatchKey(r.Context())
		defer stop()
		store.update(apiKeyTestSecret, func(k *db.APIKey) { k.RevokedAt = new(time.Now()) })
		select {
		case <-ctx.Done():
			ended = auth.KeyEnded(ctx)
		case <-time.After(5 * time.Second):
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	request := httptest.NewRequest(http.MethodGet, "/api/v1/sandboxes/bx_x/commands", nil)
	request.Header.Set("Authorization", "Bearer "+apiKeyTestSecret)
	handler.ServeHTTP(httptest.NewRecorder(), request)
	if !errors.Is(ended, auth.ErrKeyRevoked) {
		t.Fatalf("the watched stream ended with %v, want the revoke", ended)
	}
}

// TestGuestCallIdentityIsNotWatched proves a guest call, whose identity is
// no key and which never passes the bearer middleware, is never looked up:
// its streams run without a key re-check.
func TestGuestCallIdentityIsNotWatched(t *testing.T) {
	store := newAPIKeyTestStore()
	apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{RecheckEvery: time.Millisecond})
	before, _ := store.counts()
	ctx := auth.WithIdentity(t.Context(), auth.Identity{Owner: uuid.NewV7().String(), KeyID: guestcalls.GuestCallKeyID})
	watched, stop := auth.WatchKey(ctx)
	time.Sleep(20 * time.Millisecond)
	if watched.Err() != nil {
		t.Fatal("a guest call's stream ended without a reason")
	}
	stop()
	if after, _ := store.counts(); after != before {
		t.Fatalf("a guest call looked up a key %d times", after-before)
	}
}
