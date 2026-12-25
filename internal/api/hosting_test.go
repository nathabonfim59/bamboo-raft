package api

// Handler tests of port hosting over an in-memory store. The row rules
// themselves (epochs, the cap, hiding) belong to the database and are tested
// against PostgreSQL in internal/db.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	hostingTestSandbox   = "bx_23456789"
	hostingTestSubdomain = "brisk-amber-otter"
	hostingTestDomain    = "on.example.test"
)

// hostingFakeStore keeps sandboxes and hosted ports in memory.
type hostingFakeStore struct {
	sandboxes map[string]db.Sandbox
	ports     map[string]map[int]db.HostedPort
	hashes    map[string]map[int][]byte

	hostErr      error
	listErr      error
	subdomainErr error
}

func newHostingFakeStore() *hostingFakeStore {
	s := &hostingFakeStore{
		sandboxes: map[string]db.Sandbox{},
		ports:     map[string]map[int]db.HostedPort{},
		hashes:    map[string]map[int][]byte{},
	}
	s.sandboxes[hostingTestSandbox] = db.Sandbox{
		ID: hostingTestSandbox, OwnerID: coreTestOwner, State: db.StateArchived,
		Subdomain: new(hostingTestSubdomain),
	}
	return s
}

func (s *hostingFakeStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	sandbox, ok := s.sandboxes[id]
	if !ok || sandbox.OwnerID != owner || sandbox.DeletedAt != nil {
		return db.Sandbox{}, db.ErrNotFound
	}
	return sandbox, nil
}

func (s *hostingFakeStore) EnsureSubdomain(ctx context.Context, owner uuid.UUID, id string) (string, error) {
	if s.subdomainErr != nil {
		return "", s.subdomainErr
	}
	sandbox, err := s.Sandbox(ctx, owner, id)
	if err != nil {
		return "", err
	}
	if sandbox.Subdomain == nil {
		sandbox.Subdomain = new(hostingTestSubdomain)
		s.sandboxes[id] = sandbox
	}
	return *sandbox.Subdomain, nil
}

func (s *hostingFakeStore) HostPort(ctx context.Context, owner uuid.UUID, id string, spec db.HostedPortSpec) (db.HostedPort, error) {
	if s.hostErr != nil {
		return db.HostedPort{}, s.hostErr
	}
	if _, err := s.Sandbox(ctx, owner, id); err != nil {
		return db.HostedPort{}, err
	}
	epoch := s.ports[id][spec.Port].TokenEpoch
	if spec.Public {
		epoch++
	}
	return s.put(id, spec, epoch), nil
}

// put writes one row at epoch, as the database does.
func (s *hostingFakeStore) put(id string, spec db.HostedPortSpec, epoch uint) db.HostedPort {
	if s.ports[id] == nil {
		s.ports[id] = map[int]db.HostedPort{}
		s.hashes[id] = map[int][]byte{}
	}
	row := db.HostedPort{
		Port: spec.Port, Title: spec.Title, Public: spec.Public, Localhost: spec.Localhost,
		TokenEpoch: epoch, CreatedAt: coreFixedNow, UpdatedAt: coreFixedNow,
	}
	s.ports[id][spec.Port] = row
	s.hashes[id][spec.Port] = nil
	if !spec.Public {
		s.hashes[id][spec.Port] = spec.TokenSHA256(epoch)
	}
	return row
}

// RenewHostedPortTokens lists the ports: the fake never retires a token.
func (s *hostingFakeStore) RenewHostedPortTokens(_ context.Context, _ uuid.UUID, id string, _ func(int, uint) []byte) ([]db.HostedPort, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	var out []db.HostedPort
	for _, port := range slices.Sorted(maps.Keys(s.ports[id])) {
		out = append(out, s.ports[id][port])
	}
	return out, nil
}

func (s *hostingFakeStore) HideHostedPort(ctx context.Context, owner uuid.UUID, id string, port int) error {
	if _, err := s.Sandbox(ctx, owner, id); err != nil {
		return err
	}
	row, ok := s.ports[id][port]
	if !ok {
		return db.ErrHostedPortNotFound
	}
	row.Hidden = true
	s.ports[id][port] = row
	return nil
}

// hostingHarness serves the hosting routes over a fake store and validates
// every response against the API documents.
type hostingHarness struct {
	store *hostingFakeStore
	mux   *http.ServeMux
	h     *Hosting
	v1    *compat.Validator
	ext   *compat.Validator
}

func newHostingHarness(t *testing.T, options HostingOptions) *hostingHarness {
	t.Helper()
	store := newHostingFakeStore()
	options.Store = store
	if options.TokenKey == nil {
		options.TokenKey = bytes.Repeat([]byte{7}, 32)
	}
	hosting, err := NewHosting(options)
	if err != nil {
		t.Fatalf("NewHosting: %v", err)
	}
	mux := http.NewServeMux()
	RegisterHosting(mux, hosting)
	return &hostingHarness{
		store: store, mux: mux, h: hosting,
		v1:  compat.Load(t),
		ext: compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml")),
	}
}

// do serves one request as owner and validates the answer as operation's.
func (h *hostingHarness) do(t *testing.T, operation, method, target, body string, owner uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, coreTestRequest(method, target, reader, owner))
	validator := h.v1
	if strings.HasPrefix(operation, "bbraft") {
		validator = h.ext
	}
	// The extension document has no 500 answer to validate against.
	if validator == h.v1 || recorder.Code != http.StatusInternalServerError {
		if err := validator.Response(operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
			t.Errorf("compat: %v", err)
		}
	}
	return recorder
}

func (h *hostingHarness) host(t *testing.T, body string) HostPortResponse {
	t.Helper()
	recorder := h.do(t, "hostPort", http.MethodPost, "/api/v1/sandboxes/"+hostingTestSandbox+"/host", body, coreTestOwner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("host %s: status = %d, want 200", body, recorder.Code)
	}
	var response HostPortResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode host response: %v", err)
	}
	return response
}

func (h *hostingHarness) list(t *testing.T) (HostedPortListResponse, string) {
	t.Helper()
	recorder := h.do(t, "bbraftListHostedPorts", http.MethodGet, "/api/bbraft/sandboxes/"+hostingTestSandbox+"/hosts", "", coreTestOwner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("list: status = %d, want 200", recorder.Code)
	}
	var response HostedPortListResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode list response: %v", err)
	}
	return response, recorder.Body.String()
}

func (h *hostingHarness) hide(t *testing.T, port string) *httptest.ResponseRecorder {
	t.Helper()
	return h.do(t, "bbraftHideHostedPort", http.MethodDelete, "/api/bbraft/sandboxes/"+hostingTestSandbox+"/hosts/"+port, "", coreTestOwner)
}

// hostingToken returns the _token of a hosted URL.
func hostingToken(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal("hosted URL does not parse")
	}
	return u.Query().Get("_token")
}

func TestHostPortProtectedAndPublic(t *testing.T) {
	h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
	first := h.host(t, `{"port":3000}`)
	token := hostingToken(t, first.URL)
	if want := PortToken(bytes.Repeat([]byte{7}, 32), coreTestOwner, hostingTestSandbox, "3000", 0); token != want {
		t.Fatal("URL does not carry the derived token")
	}
	if want := "https://brisk-amber-otter-3000.on.example.test/?_token=" + token; first.URL != want {
		t.Fatal("protected URL has the wrong shape")
	}
	if !first.Success || !first.IsProtected || first.Access != "private" || first.Localhost || first.Port != 3000 {
		t.Errorf("protected response fields: success=%t protected=%t access=%q localhost=%t port=%d",
			first.Success, first.IsProtected, first.Access, first.Localhost, first.Port)
	}
	sum := sha256.Sum256([]byte(token))
	if !bytes.Equal(h.store.hashes[hostingTestSandbox][3000], sum[:]) {
		t.Error("the stored hash is not the SHA-256 of the URL token")
	}

	if again := h.host(t, `{"port":3000,"public":false}`); again.URL != first.URL {
		t.Error("hosting a protected port again changed its URL")
	}

	public := h.host(t, `{"port":3000,"public":true}`)
	if public.URL != "https://brisk-amber-otter-3000.on.example.test/" || public.IsProtected || public.Access != "public" {
		t.Errorf("public response: protected=%t access=%q, URL has token=%t",
			public.IsProtected, public.Access, strings.Contains(public.URL, "_token"))
	}
	if h.store.hashes[hostingTestSandbox][3000] != nil {
		t.Error("a public port kept a token hash")
	}

	renewed := h.host(t, `{"port":3000}`)
	if got := hostingToken(t, renewed.URL); got == "" || got == token {
		t.Error("protecting a port after it was public did not mint a new token")
	}
}

func TestHostPortSetsLocalhostAndTitleEveryCall(t *testing.T) {
	h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
	if got := h.host(t, `{"port":5173,"localhost":true,"title":"web"}`); !got.Localhost {
		t.Error("localhost = false, want true")
	}
	listed, _ := h.list(t)
	if len(listed.Hosts) != 1 || listed.Hosts[0].Title == nil || *listed.Hosts[0].Title != "web" {
		t.Fatal("title was not stored")
	}
	if got := h.host(t, `{"port":5173}`); got.Localhost {
		t.Error("localhost survived a call that did not set it")
	}
	if listed, _ = h.list(t); listed.Hosts[0].Title != nil {
		t.Error("title survived a call that did not set it")
	}
}

func TestHostPortURLPort(t *testing.T) {
	for _, tt := range []struct {
		urlPort int
		host    string
	}{
		{0, "brisk-amber-otter-80.on.example.test"},
		{443, "brisk-amber-otter-80.on.example.test"},
		{8443, "brisk-amber-otter-80.on.example.test:8443"},
	} {
		h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain, URLPort: tt.urlPort})
		if got := h.host(t, `{"port":80,"public":true}`).URL; got != "https://"+tt.host+"/" {
			t.Errorf("url port %d: URL = %q", tt.urlPort, got)
		}
	}
}

func TestHostPortAssignsMissingSubdomain(t *testing.T) {
	h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
	sandbox := h.store.sandboxes[hostingTestSandbox]
	sandbox.Subdomain = nil
	h.store.sandboxes[hostingTestSandbox] = sandbox
	h.host(t, `{"port":3000}`)
	if h.store.sandboxes[hostingTestSandbox].Subdomain == nil {
		t.Error("hosting did not assign a subdomain")
	}
}

func TestHostPortRefusals(t *testing.T) {
	const target = "/api/v1/sandboxes/" + hostingTestSandbox + "/host"
	stranger := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")
	tests := []struct {
		name   string
		domain string
		target string
		body   string
		owner  uuid.UUID
		store  func(*hostingFakeStore)
		status int
		code   string
	}{
		{name: "no edge domain", domain: "-", body: `{"port":80}`, status: 409, code: apierr.CodeHostingDisabled},
		{name: "no identity", body: `{"port":80}`, owner: uuid.Nil(), status: 401, code: apierr.CodeUnauthorized},
		{name: "unknown sandbox", target: "/api/v1/sandboxes/bx_99999999/host", body: `{"port":80}`, status: 404, code: apierr.CodeNotFound},
		{name: "foreign sandbox", body: `{"port":80}`, owner: stranger, status: 404, code: apierr.CodeNotFound},
		{name: "no body", status: 400, code: apierr.CodeInvalidJSON},
		{name: "not JSON", body: `{`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "null", body: `null`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "array", body: `[{"port":80}]`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "no port", body: `{}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "null port", body: `{"port":null}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "port zero", body: `{"port":0}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "port too large", body: `{"port":65536}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "fractional port", body: `{"port":80.5}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "string port", body: `{"port":"80"}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "null public", body: `{"port":80,"public":null}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "string localhost", body: `{"port":80,"localhost":"yes"}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "number title", body: `{"port":80,"title":1}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "NUL title", body: `{"port":80,"title":"a\u0000b"}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "unknown member", body: `{"port":80,"private":true}`, status: 400, code: apierr.CodeInvalidJSON},
		{
			name: "port cap", body: `{"port":80}`, status: 400, code: apierr.CodeInvalidHostedPorts,
			store: func(s *hostingFakeStore) { s.hostErr = db.ErrTooManyHostedPorts },
		},
		{
			name: "deleted during the call", body: `{"port":80}`, status: 404, code: apierr.CodeNotFound,
			store: func(s *hostingFakeStore) { s.hostErr = db.ErrNotFound },
		},
		{
			name: "store failure", body: `{"port":80}`, status: 500, code: apierr.CodeInternal,
			store: func(s *hostingFakeStore) { s.hostErr = errors.New("boom") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			domain := hostingTestDomain
			if tt.domain == "-" {
				domain = ""
			}
			h := newHostingHarness(t, HostingOptions{Domain: domain})
			if tt.store != nil {
				tt.store(h.store)
			}
			if tt.target == "" {
				tt.target = target
			}
			owner := tt.owner
			if owner == uuid.Nil() && tt.name != "no identity" {
				owner = coreTestOwner
			}
			recorder := h.do(t, "hostPort", http.MethodPost, tt.target, tt.body, owner)
			coreAssertError(t, recorder, tt.status, tt.code)
		})
	}
}

func TestHostsListAndHide(t *testing.T) {
	h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
	if listed, body := h.list(t); len(listed.Hosts) != 0 || !strings.Contains(body, `"hosts":[]`) {
		t.Fatalf("empty listing = %s", body)
	}
	private := h.host(t, `{"port":5173,"title":"vite"}`)
	h.host(t, `{"port":3000,"public":true,"localhost":true}`)

	listed, body := h.list(t)
	if len(listed.Hosts) != 2 || listed.Hosts[0].Port != 3000 || listed.Hosts[1].Port != 5173 {
		t.Fatalf("listing is not both ports ascending: %d entries", len(listed.Hosts))
	}
	if strings.Contains(body, "_token") || strings.Contains(body, hostingToken(t, private.URL)) {
		t.Error("the listing carries a token")
	}
	if got := listed.Hosts[1]; got.URL != "https://brisk-amber-otter-5173.on.example.test/" || !got.IsProtected || got.Access != "private" {
		t.Errorf("private entry: URL=%q protected=%t access=%q", got.URL, got.IsProtected, got.Access)
	}
	if got := listed.Hosts[0]; got.IsProtected || got.Access != "public" || !got.Localhost || got.Title != nil {
		t.Errorf("public entry: protected=%t access=%q localhost=%t", got.IsProtected, got.Access, got.Localhost)
	}

	for range 2 { // hiding is idempotent
		recorder := h.hide(t, "5173")
		if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"hidden":true`) {
			t.Fatalf("hide: status = %d", recorder.Code)
		}
	}
	if listed, _ = h.list(t); len(listed.Hosts) != 1 || listed.Hosts[0].Port != 3000 {
		t.Fatal("the hidden port is still listed")
	}
	if again := h.host(t, `{"port":5173,"title":"vite"}`); again.URL != private.URL {
		t.Error("hosting a hidden port again changed its URL")
	}
	if listed, _ = h.list(t); len(listed.Hosts) != 2 {
		t.Error("hosting a hidden port again did not show it")
	}
}

func TestHostsExtensionRefusals(t *testing.T) {
	h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
	for _, port := range []string{"0", "65536", "-1", "+80", "80a", "web", "99999999999999999999"} {
		coreAssertError(t, h.hide(t, port), http.StatusBadRequest, apierr.CodeInvalidPort)
	}
	coreAssertError(t, h.hide(t, "3000"), http.StatusNotFound, apierr.CodeHostedPortNotFound)

	for _, tt := range []struct{ operation, method, target string }{
		{"bbraftListHostedPorts", http.MethodGet, "/api/bbraft/sandboxes/bx_99999999/hosts"},
		{"bbraftHideHostedPort", http.MethodDelete, "/api/bbraft/sandboxes/bx_99999999/hosts/3000"},
	} {
		coreAssertError(t, h.do(t, tt.operation, tt.method, tt.target, "", coreTestOwner), http.StatusNotFound, apierr.CodeNotFound)
		coreAssertError(t, h.do(t, tt.operation, tt.method, tt.target, "", uuid.Nil()), http.StatusUnauthorized, apierr.CodeUnauthorized)
	}
}

// TestHostingNeverLogsTokens drives the failure paths that log after a token
// exists and checks nothing secret reaches the log.
func TestHostingNeverLogsTokens(t *testing.T) {
	var logs bytes.Buffer
	key := []byte("0123456789abcdef0123456789abcdef")
	h := newHostingHarness(t, HostingOptions{
		Domain: hostingTestDomain, TokenKey: key,
		Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	token := hostingToken(t, h.host(t, `{"port":3000}`).URL)
	h.store.hostErr = errors.New("write failed near " + token)
	h.do(t, "hostPort", http.MethodPost, "/api/v1/sandboxes/"+hostingTestSandbox+"/host", `{"port":3000}`, coreTestOwner)
	h.store.listErr = errors.New("read failed near " + token)
	h.h.createdPorts(t.Context(), coreTestOwner, h.store.sandboxes[hostingTestSandbox], []HostedPortRequest{{Port: 3000}})

	if logs.Len() == 0 {
		t.Fatal("the failures were not logged")
	}
	for _, secret := range []string{token, string(key), "_token"} {
		if strings.Contains(logs.String(), secret) {
			t.Error("the log carries a secret")
		}
	}
}

func TestNewHostingRequiresDependencies(t *testing.T) {
	if _, err := NewHosting(HostingOptions{}); err == nil {
		t.Error("accepted a nil store")
	}
	store := newHostingFakeStore()
	if _, err := NewHosting(HostingOptions{Store: store, Domain: hostingTestDomain, TokenKey: make([]byte, 16)}); err == nil {
		t.Error("accepted a short token key")
	}
	if _, err := NewHosting(HostingOptions{Store: store, URLPort: 70000}); err == nil {
		t.Error("accepted a URL port out of range")
	}
	if _, err := NewHosting(HostingOptions{Store: store}); err != nil {
		t.Errorf("refused disabled hosting: %v", err)
	}
}

// hostingCreateHarness serves POST /sandboxes with hosting, through an
// admission that writes the hosted ports like the create transaction does and
// replays by idempotency key.
func hostingCreateHarness(t *testing.T, h *hostingHarness) (http.HandlerFunc, *[]AdmissionRequest) {
	t.Helper()
	var calls []AdmissionRequest
	byKey := map[string]string{}
	admission := AdmissionFunc(func(_ context.Context, request AdmissionRequest) (AdmissionResult, error) {
		calls = append(calls, request)
		if id, ok := byKey[request.IdempotencyKey]; ok {
			return AdmissionResult{Sandbox: h.store.sandboxes[id], Replayed: true}, nil
		}
		sandbox := coreSandboxFromRequest(request, db.StateProvisioning)
		sandbox.Subdomain = new(hostingTestSubdomain)
		h.store.sandboxes[sandbox.ID] = sandbox
		for _, spec := range request.HostedPorts {
			h.store.put(sandbox.ID, spec, 0)
		}
		if request.IdempotencyKey != "" {
			byKey[request.IdempotencyKey] = sandbox.ID
		}
		return AdmissionResult{Sandbox: sandbox}, nil
	})
	handlers, err := NewCoreHandlers(CoreOptions{Store: &coreFakeStore{}, Admission: admission, Hosting: h.h})
	if err != nil {
		t.Fatalf("NewCoreHandlers: %v", err)
	}
	return handlers.CreateSandbox, &calls
}

func hostingCreate(t *testing.T, h *hostingHarness, create http.HandlerFunc, body, key string) *httptest.ResponseRecorder {
	t.Helper()
	request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(body), coreTestOwner)
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	recorder := coreServe(create, request)
	if err := h.v1.Response("create", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("compat: %v", err)
	}
	return recorder
}

func TestCreateWithHostedPorts(t *testing.T) {
	h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
	create, calls := hostingCreateHarness(t, h)
	body := `{"hostedPorts":[{"port":8080,"title":"web"},{"port":3000,"public":true,"localhost":true}]}`

	decode := func(recorder *httptest.ResponseRecorder) CreateSandboxResponse {
		t.Helper()
		if recorder.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", recorder.Code)
		}
		var response CreateSandboxResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
			t.Fatalf("decode create response: %v", err)
		}
		return response
	}
	first := decode(hostingCreate(t, h, create, body, "key-1"))
	if len(first.HostedPorts) != 2 || first.HostedPorts[0].Port != 8080 || first.HostedPorts[1].Port != 3000 {
		t.Fatalf("hostedPorts are not both ports in request order: %d entries", len(first.HostedPorts))
	}
	id := first.Sandbox.ID
	token := PortToken(bytes.Repeat([]byte{7}, 32), coreTestOwner, id, "8080", 0)
	private, public := first.HostedPorts[0], first.HostedPorts[1]
	if private.URL != "https://brisk-amber-otter-8080.on.example.test/?_token="+token ||
		private.Access != "private" || private.IsProtected == nil || !*private.IsProtected ||
		private.Localhost == nil || *private.Localhost || private.Error != "" {
		t.Errorf("private entry: access=%q error=%q", private.Access, private.Error)
	}
	if public.URL != "https://brisk-amber-otter-3000.on.example.test/" ||
		public.Access != "public" || public.IsProtected == nil || *public.IsProtected ||
		public.Localhost == nil || !*public.Localhost {
		t.Errorf("public entry: access=%q", public.Access)
	}
	sum := sha256.Sum256([]byte(token))
	if !bytes.Equal(h.store.hashes[id][8080], sum[:]) {
		t.Error("the create did not hand admission the hash of the URL token")
	}

	replay := decode(hostingCreate(t, h, create, body, "key-1"))
	if replay.Sandbox.ID != id || len(replay.HostedPorts) != 2 ||
		replay.HostedPorts[0].URL != private.URL || replay.HostedPorts[1].URL != public.URL {
		t.Error("an idempotent replay did not answer the same URLs")
	}
	if len(*calls) != 2 || (*calls)[1].SandboxID == id {
		t.Fatal("the replay did not mint a fresh candidate id")
	}

	if plain := decode(hostingCreate(t, h, create, `{"hostedPorts":[]}`, "")); plain.HostedPorts != nil {
		t.Error("an empty hostedPorts answered entries")
	}
}

// TestCreateHostedPortsFailureIsPerEntry checks that a create that succeeded
// is never turned into an error by its hosted ports.
func TestCreateHostedPortsFailureIsPerEntry(t *testing.T) {
	h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
	create, _ := hostingCreateHarness(t, h)
	h.store.listErr = errors.New("boom")
	recorder := hostingCreate(t, h, create, `{"hostedPorts":[{"port":8080}]}`, "")
	var response CreateSandboxResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil || recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", recorder.Code)
	}
	if len(response.HostedPorts) != 1 || response.HostedPorts[0].Error == "" ||
		response.HostedPorts[0].Message == "" || response.HostedPorts[0].URL != "" {
		t.Errorf("entry = %+v, want an error and message without a URL", response.HostedPorts)
	}
}

func TestCreateHostedPortsRefusals(t *testing.T) {
	var many []string
	for port := range db.MaxHostedPorts + 1 {
		many = append(many, `{"port":`+strconv.Itoa(port+1)+`}`)
	}
	tests := []struct {
		name     string
		body     string
		disabled bool
		status   int
		code     string
	}{
		{name: "count", body: `{"from":"base","count":2,"hostedPorts":[{"port":80}]}`, status: 400, code: apierr.CodeCountWithHostedPorts},
		{name: "count of one", body: `{"from":"base","count":1,"hostedPorts":[{"port":80}]}`, status: 400, code: apierr.CodeCountWithHostedPorts},
		{name: "failFast", body: `{"failFast":true,"hostedPorts":[{"port":80}]}`, status: 400, code: apierr.CodeFailFastWithHostedPorts},
		{name: "duplicate port", body: `{"hostedPorts":[{"port":80},{"port":80,"public":true}]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "port zero", body: `{"hostedPorts":[{"port":0}]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "port too large", body: `{"hostedPorts":[{"port":65536}]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "no port", body: `{"hostedPorts":[{"title":"x"}]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "not an object", body: `{"hostedPorts":[80]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "null entry", body: `{"hostedPorts":[null]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "unknown member", body: `{"hostedPorts":[{"port":80,"x":1}]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "too many", body: `{"hostedPorts":[` + strings.Join(many, ",") + `]}`, status: 400, code: apierr.CodeInvalidHostedPorts},
		{name: "not an array", body: `{"hostedPorts":{}}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "no edge domain", body: `{"hostedPorts":[{"port":80}]}`, disabled: true, status: 409, code: apierr.CodeHostingDisabled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			domain := hostingTestDomain
			if tt.disabled {
				domain = ""
			}
			h := newHostingHarness(t, HostingOptions{Domain: domain})
			create, calls := hostingCreateHarness(t, h)
			coreAssertError(t, hostingCreate(t, h, create, tt.body, ""), tt.status, tt.code)
			if len(*calls) != 0 {
				t.Error("a refused create reached admission")
			}
		})
	}

	t.Run("failFast false is allowed", func(t *testing.T) {
		h := newHostingHarness(t, HostingOptions{Domain: hostingTestDomain})
		create, _ := hostingCreateHarness(t, h)
		if got := hostingCreate(t, h, create, `{"failFast":false,"hostedPorts":[{"port":80}]}`, ""); got.Code != http.StatusAccepted {
			t.Errorf("status = %d, want 202", got.Code)
		}
	})
}
