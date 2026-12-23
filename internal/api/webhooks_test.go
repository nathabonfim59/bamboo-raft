package api_test

// The webhook handlers against an in-memory store, with every response checked
// against the v1 API document, and once against PostgreSQL.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

var webhookTestSecretRE = regexp.MustCompile(`^whsec_[a-f0-9]{64}$`)

const webhookTestOtherOwner = "0199a000-0000-7000-8000-0000000000bb"

// webhookTestStore keeps webhooks in memory with the database's rules.
type webhookTestStore struct {
	rows    []db.Webhook
	secrets map[string]string
	// err, when set, fails every call.
	err error
}

func (s *webhookTestStore) find(owner uuid.UUID, id string) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	i := slices.IndexFunc(s.rows, func(w db.Webhook) bool { return w.ID == id && w.OwnerID == owner })
	if i < 0 {
		return 0, db.ErrNotFound
	}
	return i, nil
}

func (s *webhookTestStore) taken(owner uuid.UUID, url, except string) bool {
	return slices.ContainsFunc(s.rows, func(w db.Webhook) bool {
		return w.OwnerID == owner && w.URL == url && w.ID != except
	})
}

func (s *webhookTestStore) CreateWebhook(_ context.Context, p db.CreateWebhookParams) (db.Webhook, error) {
	if s.err != nil {
		// An error that echoes what it was given: it must not reach a log.
		return db.Webhook{}, fmt.Errorf("insert %q %q: %w", p.Secret, p.URL, s.err)
	}
	n := 0
	for _, w := range s.rows {
		if w.OwnerID == p.Owner {
			n++
		}
	}
	if n >= db.MaxWebhooks {
		return db.Webhook{}, db.ErrWebhookLimit
	}
	if s.taken(p.Owner, p.URL, "") {
		return db.Webhook{}, db.ErrWebhookURLTaken
	}
	var b [12]byte
	_, _ = rand.Read(b[:])
	w := db.Webhook{
		ID: "wh_" + hex.EncodeToString(b[:]), OwnerID: p.Owner, Name: p.Name, URL: p.URL,
		Events: p.Events, CreatedAt: coreCompatTime, UpdatedAt: coreCompatTime,
	}
	s.rows = append(s.rows, w)
	if s.secrets == nil {
		s.secrets = map[string]string{}
	}
	s.secrets[w.ID] = p.Secret
	return w, nil
}

func (s *webhookTestStore) Webhooks(_ context.Context, owner uuid.UUID) ([]db.Webhook, error) {
	var out []db.Webhook
	for _, w := range s.rows {
		if w.OwnerID == owner {
			out = append(out, w)
		}
	}
	return out, s.err
}

func (s *webhookTestStore) Webhook(_ context.Context, owner uuid.UUID, id string) (db.Webhook, error) {
	i, err := s.find(owner, id)
	if err != nil {
		return db.Webhook{}, err
	}
	return s.rows[i], nil
}

func (s *webhookTestStore) UpdateWebhook(_ context.Context, owner uuid.UUID, id string, p db.UpdateWebhookParams) (db.Webhook, error) {
	i, err := s.find(owner, id)
	if err != nil {
		return db.Webhook{}, err
	}
	w := s.rows[i]
	if p.SetName {
		w.Name = p.Name
	}
	if p.URL != nil {
		if s.taken(owner, *p.URL, id) {
			return db.Webhook{}, db.ErrWebhookURLTaken
		}
		w.URL = *p.URL
	}
	if p.Events != nil {
		w.Events = p.Events
	}
	s.rows[i] = w
	return w, nil
}

func (s *webhookTestStore) DeleteWebhook(_ context.Context, owner uuid.UUID, id string) error {
	i, err := s.find(owner, id)
	if err != nil {
		return err
	}
	s.rows = slices.Delete(s.rows, i, i+1)
	return nil
}

func (s *webhookTestStore) RotateWebhookSecret(_ context.Context, owner uuid.UUID, id, secret string) (db.Webhook, error) {
	i, err := s.find(owner, id)
	if err != nil {
		return db.Webhook{}, err
	}
	s.secrets[id] = secret
	return s.rows[i], nil
}

// webhookTestAPI is the handlers on a mux, with their log captured.
type webhookTestAPI struct {
	mux  *http.ServeMux
	logs *bytes.Buffer
}

func webhookTestNew(t *testing.T, store api.WebhookStore, allowPrivate bool) webhookTestAPI {
	t.Helper()
	logs := &bytes.Buffer{}
	handlers, err := api.NewWebhookHandlers(api.WebhookOptions{
		Store:               store,
		AllowPrivateTargets: allowPrivate,
		Logger:              slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatalf("NewWebhookHandlers: %v", err)
	}
	mux := http.NewServeMux()
	api.RegisterWebhooks(mux, handlers)
	return webhookTestAPI{mux: mux, logs: logs}
}

// call serves one request as owner and checks the response against the
// document's operation.
func (a webhookTestAPI) call(t *testing.T, owner, operation, method, target, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	request := coreCompatRequest(method, target, body, owner)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := snapshotCompatServe(a.mux, request)
	if recorder.Code != status {
		t.Fatalf("%s %s %s: status = %d, want %d: %s", method, target, body, recorder.Code, status, recorder.Body)
	}
	coreCompatAssert(t, coreCompatValidators(t), operation, status, recorder)
	return recorder
}

func (a webhookTestAPI) create(t *testing.T, body string) api.WebhookSecretResponse {
	t.Helper()
	recorder := a.call(t, coreCompatOwner, "createWebhook", http.MethodPost, api.PathWebhooks, body, http.StatusCreated)
	var out api.WebhookSecretResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return out
}

// wantCode asserts the error code of a refusal.
func webhookTestWantCode(t *testing.T, recorder *httptest.ResponseRecorder, code string) {
	t.Helper()
	var out struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &out, json.RejectUnknownMembers(false)); err != nil || out.Code != code {
		t.Fatalf("code = %q (%v), want %q", out.Code, err, code)
	}
}

func webhookTestBody(url string) string {
	return `{"url":"` + url + `","events":["sandbox.ready"]}`
}

func TestWebhookOperationsAndSecretShownOnce(t *testing.T) {
	store := &webhookTestStore{}
	a := webhookTestNew(t, store, false)

	created := a.create(t, `{"name":"Production","url":"https://example.com/hooks","events":["sandbox.ready","sandbox.error"]}`)
	if !webhookTestSecretRE.MatchString(created.Secret) {
		t.Fatal("create did not return a whsec_ secret of 32 bytes")
	}
	if store.secrets[created.Webhook.ID] != created.Secret {
		t.Fatal("the stored secret is not the returned one")
	}
	if created.Type != api.TypeWebhookCreated || created.Webhook.Name == nil || *created.Webhook.Name != "Production" {
		t.Fatalf("created = %+v", created.Webhook)
	}
	item := api.PathWebhooks + "/" + created.Webhook.ID

	var quiet []*httptest.ResponseRecorder
	quiet = append(quiet,
		a.call(t, coreCompatOwner, "listWebhooks", http.MethodGet, api.PathWebhooks, "", http.StatusOK),
		a.call(t, coreCompatOwner, "getWebhook", http.MethodGet, item, "", http.StatusOK),
		a.call(t, coreCompatOwner, "updateWebhook", http.MethodPatch, item, `{"name":null,"events":["sandbox.archived"]}`, http.StatusOK),
	)
	if w := store.rows[0]; w.Name != nil || !slices.Equal(w.Events, []string{"sandbox.archived"}) || w.URL != "https://example.com/hooks" {
		t.Fatalf("after patch: %+v", w)
	}
	if store.secrets[created.Webhook.ID] != created.Secret {
		t.Fatal("patch changed the secret")
	}

	rotated := a.call(t, coreCompatOwner, "rotateWebhookSigningSecret", http.MethodPost, item+"/rotate", "", http.StatusOK)
	var secret api.WebhookSecretResponse
	if err := json.Unmarshal(rotated.Body.Bytes(), &secret); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !webhookTestSecretRE.MatchString(secret.Secret) || secret.Secret == created.Secret {
		t.Fatal("rotate did not return a new secret")
	}
	if rotated.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q", rotated.Header().Get("Cache-Control"))
	}

	quiet = append(quiet,
		a.call(t, coreCompatOwner, "getWebhook", http.MethodGet, item, "", http.StatusOK),
		a.call(t, coreCompatOwner, "listWebhooks", http.MethodGet, api.PathWebhooks, "", http.StatusOK),
		a.call(t, coreCompatOwner, "deleteWebhook", http.MethodDelete, item, "", http.StatusOK),
		a.call(t, coreCompatOwner, "getWebhook", http.MethodGet, item, "", http.StatusNotFound),
	)
	for _, recorder := range quiet {
		if body := recorder.Body.String(); strings.Contains(body, "whsec_") || strings.Contains(body, `"secret"`) {
			t.Fatal("a response other than create and rotate carries a secret")
		}
	}
	if strings.Contains(a.logs.String(), "whsec_") {
		t.Fatal("a secret reached the log")
	}
}

// TestWebhookStoreFailureLogsNoSecret: a store error that repeats its input
// reaches neither the log nor the response.
func TestWebhookStoreFailureLogsNoSecret(t *testing.T) {
	a := webhookTestNew(t, &webhookTestStore{err: errors.New("driver")}, false)
	recorder := a.call(t, coreCompatOwner, "createWebhook", http.MethodPost, api.PathWebhooks,
		webhookTestBody("https://example.com/h?key=private-query"), http.StatusInternalServerError)
	for _, text := range []string{a.logs.String(), recorder.Body.String()} {
		if strings.Contains(text, "whsec_") || strings.Contains(text, "private-query") {
			t.Fatal("the secret or the URL leaked")
		}
	}
	if !strings.Contains(a.logs.String(), "create webhook failed") {
		t.Fatalf("the failure was not logged: %s", a.logs)
	}
	id := "wh_" + strings.Repeat("a", 24)
	item := api.PathWebhooks + "/" + id
	a.call(t, coreCompatOwner, "listWebhooks", http.MethodGet, api.PathWebhooks, "", http.StatusInternalServerError)
	a.call(t, coreCompatOwner, "getWebhook", http.MethodGet, item, "", http.StatusInternalServerError)
	a.call(t, coreCompatOwner, "updateWebhook", http.MethodPatch, item, `{"name":"x"}`, http.StatusInternalServerError)
	a.call(t, coreCompatOwner, "deleteWebhook", http.MethodDelete, item, "", http.StatusInternalServerError)
	a.call(t, coreCompatOwner, "rotateWebhookSigningSecret", http.MethodPost, item+"/rotate", "", http.StatusInternalServerError)
}

// webhookTestLimitAndURLs runs the cap and the duplicate URL rules against any
// store.
func webhookTestLimitAndURLs(t *testing.T, a webhookTestAPI) {
	t.Helper()
	first := a.create(t, webhookTestBody("https://Example.com:443/h"))
	if first.Webhook.URL != "https://example.com/h" {
		t.Fatalf("stored url = %q", first.Webhook.URL)
	}
	webhookTestWantCode(t, a.call(t, coreCompatOwner, "createWebhook", http.MethodPost, api.PathWebhooks,
		webhookTestBody("https://example.com/h"), http.StatusConflict), "conflict")
	// The path is compared as given.
	second := a.create(t, webhookTestBody("https://example.com/H"))

	item := api.PathWebhooks + "/" + second.Webhook.ID
	webhookTestWantCode(t, a.call(t, coreCompatOwner, "updateWebhook", http.MethodPatch, item,
		`{"url":"HTTPS://EXAMPLE.COM/h"}`, http.StatusConflict), "conflict")
	a.call(t, coreCompatOwner, "updateWebhook", http.MethodPatch, item,
		`{"url":"https://example.com:443/H"}`, http.StatusOK)

	for i := range db.MaxWebhooks - 2 {
		a.create(t, webhookTestBody(fmt.Sprintf("https://example.com/%d", i)))
	}
	webhookTestWantCode(t, a.call(t, coreCompatOwner, "createWebhook", http.MethodPost, api.PathWebhooks,
		webhookTestBody("https://example.com/eleventh"), http.StatusConflict), "limit_reached")
	// Deleting one makes room.
	a.call(t, coreCompatOwner, "deleteWebhook", http.MethodDelete, item, "", http.StatusOK)
	a.create(t, webhookTestBody("https://example.com/eleventh"))
}

func TestWebhookLimitAndDuplicateURL(t *testing.T) {
	webhookTestLimitAndURLs(t, webhookTestNew(t, &webhookTestStore{}, false))
}

// TestWebhookLimitAndDuplicateURLPostgres runs the same rules on the real
// store. It needs BBRAFT_TEST_DATABASE_URL.
func TestWebhookLimitAndDuplicateURLPostgres(t *testing.T) {
	store := dbtest.Open(t)
	account, err := store.EnsureAccount(t.Context(), "webhook-api")
	if err != nil {
		t.Fatal(err)
	}
	other, err := store.EnsureAccount(t.Context(), "webhook-api-other")
	if err != nil {
		t.Fatal(err)
	}
	a := webhookTestNew(t, store, false)
	owner := account.ID.String()
	call := func(as, operation, method, target, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		return a.call(t, as, operation, method, target, body, status)
	}

	recorder := call(owner, "createWebhook", http.MethodPost, api.PathWebhooks,
		webhookTestBody("https://Example.com:443/h"), http.StatusCreated)
	var created api.WebhookSecretResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	item := api.PathWebhooks + "/" + created.Webhook.ID
	webhookTestWantCode(t, call(owner, "createWebhook", http.MethodPost, api.PathWebhooks,
		webhookTestBody("https://example.com/h"), http.StatusConflict), "conflict")
	call(owner, "updateWebhook", http.MethodPatch, item, `{"url":"https://example.com/h"}`, http.StatusOK)
	for i := range db.MaxWebhooks - 1 {
		call(owner, "createWebhook", http.MethodPost, api.PathWebhooks,
			webhookTestBody(fmt.Sprintf("https://example.com/%d", i)), http.StatusCreated)
	}
	webhookTestWantCode(t, call(owner, "createWebhook", http.MethodPost, api.PathWebhooks,
		webhookTestBody("https://example.com/eleventh"), http.StatusConflict), "limit_reached")
	webhookTestWantCode(t, call(owner, "updateWebhook", http.MethodPatch, item,
		`{"url":"https://example.com/0"}`, http.StatusConflict), "conflict")

	// Another account sees none of it and has its own limit and URLs.
	stranger := other.ID.String()
	call(stranger, "getWebhook", http.MethodGet, item, "", http.StatusNotFound)
	call(stranger, "updateWebhook", http.MethodPatch, item, `{"name":"mine"}`, http.StatusNotFound)
	call(stranger, "rotateWebhookSigningSecret", http.MethodPost, item+"/rotate", "", http.StatusNotFound)
	call(stranger, "deleteWebhook", http.MethodDelete, item, "", http.StatusNotFound)
	call(stranger, "createWebhook", http.MethodPost, api.PathWebhooks,
		webhookTestBody("https://example.com/h"), http.StatusCreated)
	call(owner, "getWebhook", http.MethodGet, item, "", http.StatusOK)
	call(owner, "rotateWebhookSigningSecret", http.MethodPost, item+"/rotate", "", http.StatusOK)
	call(owner, "listWebhooks", http.MethodGet, api.PathWebhooks, "", http.StatusOK)
	call(owner, "deleteWebhook", http.MethodDelete, item, "", http.StatusOK)
	if strings.Contains(a.logs.String(), "whsec_") {
		t.Fatal("a secret reached the log")
	}
}

func TestWebhookForeignOwnerIsNotFound(t *testing.T) {
	store := &webhookTestStore{}
	a := webhookTestNew(t, store, false)
	created := a.create(t, webhookTestBody("https://example.com/h"))
	item := api.PathWebhooks + "/" + created.Webhook.ID

	for _, target := range []string{item, api.PathWebhooks + "/wh_nope", api.PathWebhooks + "/wh_" + strings.Repeat("0", 24)} {
		owner := webhookTestOtherOwner
		if target != item {
			owner = coreCompatOwner
		}
		a.call(t, owner, "getWebhook", http.MethodGet, target, "", http.StatusNotFound)
		a.call(t, owner, "updateWebhook", http.MethodPatch, target, `{"name":"x"}`, http.StatusNotFound)
		a.call(t, owner, "deleteWebhook", http.MethodDelete, target, "", http.StatusNotFound)
		a.call(t, owner, "rotateWebhookSigningSecret", http.MethodPost, target+"/rotate", "", http.StatusNotFound)
	}
	listed := a.call(t, webhookTestOtherOwner, "listWebhooks", http.MethodGet, api.PathWebhooks, "", http.StatusOK)
	if !strings.Contains(listed.Body.String(), `"webhooks":[]`) {
		t.Fatalf("foreign list = %s", listed.Body)
	}
	if len(store.rows) != 1 || store.secrets[created.Webhook.ID] != created.Secret {
		t.Fatal("a foreign request changed the webhook")
	}
}

func TestWebhookUnauthorized(t *testing.T) {
	a := webhookTestNew(t, &webhookTestStore{}, false)
	item := api.PathWebhooks + "/wh_" + strings.Repeat("a", 24)
	for _, tc := range []struct{ operation, method, target string }{
		{"listWebhooks", http.MethodGet, api.PathWebhooks},
		{"createWebhook", http.MethodPost, api.PathWebhooks},
		{"getWebhook", http.MethodGet, item},
		{"updateWebhook", http.MethodPatch, item},
		{"deleteWebhook", http.MethodDelete, item},
		{"rotateWebhookSigningSecret", http.MethodPost, item + "/rotate"},
	} {
		a.call(t, "", tc.operation, tc.method, tc.target, "", http.StatusUnauthorized)
	}
}

func TestWebhookURLRules(t *testing.T) {
	tests := []struct {
		name, url string
		// ok and okPrivate: accepted by default, and with private targets
		// allowed.
		ok, okPrivate bool
	}{
		{"path", "https://example.com/hook", true, true},
		{"explicit 443", "https://example.com:443/x", true, true},
		{"plain http", "http://example.com/hook", false, false},
		{"other port", "https://example.com:8443/hook", false, true},
		{"userinfo", "https://user:pass@example.com/hook", false, false},
		{"fragment", "https://example.com/hook#part", false, false},
		{"rfc1918", "https://10.0.0.1/hook", false, true},
		{"loopback", "https://127.0.0.1/hook", false, true},
		{"ipv6 loopback", "https://[::1]/hook", false, true},
		{"carrier nat", "https://100.64.0.1/hook", false, true},
		{"localhost", "https://localhost/hook", false, true},
		{"internal name", "https://a.internal/hook", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, allow := range []bool{false, true} {
				want := tt.ok
				if allow {
					want = tt.okPrivate
				}
				a := webhookTestNew(t, &webhookTestStore{}, allow)
				if want {
					a.create(t, webhookTestBody(tt.url))
					continue
				}
				webhookTestWantCode(t, a.call(t, coreCompatOwner, "createWebhook", http.MethodPost,
					api.PathWebhooks, webhookTestBody(tt.url), http.StatusBadRequest), "invalid_url")
			}
		})
	}
	// The same rules hold on update.
	store := &webhookTestStore{}
	a := webhookTestNew(t, store, false)
	created := a.create(t, webhookTestBody("https://example.com/hook"))
	webhookTestWantCode(t, a.call(t, coreCompatOwner, "updateWebhook", http.MethodPatch,
		api.PathWebhooks+"/"+created.Webhook.ID, `{"url":"https://127.0.0.1/"}`, http.StatusBadRequest), "invalid_url")
}

func TestWebhookRequestValidation(t *testing.T) {
	const url = `"url":"https://example.com/h"`
	const events = `"events":["sandbox.ready"]`
	long := strings.Repeat("é", 101)
	store := &webhookTestStore{}
	a := webhookTestNew(t, store, false)
	created := a.create(t, `{"name":"`+strings.Repeat("é", 100)+`",`+url+`,`+events+`}`)
	item := api.PathWebhooks + "/" + created.Webhook.ID

	creates := []struct{ name, body, code string }{
		{"no body", ``, "invalid_json"},
		{"not an object", `[]`, "invalid_json"},
		{"unknown member", `{` + url + `,` + events + `,"enabled":true}`, "invalid_json"},
		{"no url", `{` + events + `}`, "invalid_json"},
		{"no events", `{` + url + `}`, "invalid_json"},
		{"url not a string", `{"url":7,` + events + `}`, "invalid_url"},
		{"url null", `{"url":null,` + events + `}`, "invalid_url"},
		{"events empty", `{` + url + `,"events":[]}`, "invalid_events"},
		{"events null", `{` + url + `,"events":null}`, "invalid_events"},
		{"events not an array", `{` + url + `,"events":"sandbox.ready"}`, "invalid_events"},
		{"unknown event", `{` + url + `,"events":["sandbox.deleted"]}`, "invalid_events"},
		{"repeated event", `{` + url + `,"events":["sandbox.ready","sandbox.ready"]}`, "invalid_events"},
		{"empty name", `{"name":"",` + url + `,` + events + `}`, "invalid_name"},
		{"long name", `{"name":"` + long + `",` + url + `,` + events + `}`, "invalid_name"},
		{"name not a string", `{"name":1,` + url + `,` + events + `}`, "invalid_name"},
	}
	for _, tc := range creates {
		t.Run("create "+tc.name, func(t *testing.T) {
			webhookTestWantCode(t, a.call(t, coreCompatOwner, "createWebhook", http.MethodPost,
				api.PathWebhooks, tc.body, http.StatusBadRequest), tc.code)
		})
	}
	updates := []struct{ name, body, code string }{
		{"no body", ``, "invalid_json"},
		{"empty object", `{}`, "invalid_json"},
		{"unknown member", `{"secret":"x"}`, "invalid_json"},
		{"events empty", `{"events":[]}`, "invalid_events"},
		{"url null", `{"url":null}`, "invalid_url"},
		{"long name", `{"name":"` + long + `"}`, "invalid_name"},
	}
	for _, tc := range updates {
		t.Run("update "+tc.name, func(t *testing.T) {
			webhookTestWantCode(t, a.call(t, coreCompatOwner, "updateWebhook", http.MethodPatch,
				item, tc.body, http.StatusBadRequest), tc.code)
		})
	}
	if len(store.rows) != 1 {
		t.Fatalf("a refused request stored something: %d rows", len(store.rows))
	}
	// All six types at once, and a null name, are fine.
	a.create(t, `{"name":null,"url":"https://example.com/all","events":["sandbox.ready","sandbox.error",`+
		`"sandbox.archived","sandbox.hydrated","sandbox.degraded","sandbox.recovered"]}`)
}
