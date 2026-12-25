package api

// Handler tests of the desktop endpoint: validation, the check order, the
// token gate and the response shapes. The provisioning-to-ready flow runs
// against nodefake behind the real nodelink hub and gateway, like the file
// tests. The row rules of HostDesktop live in internal/db (Postgres).

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	desktopTestSandbox   = "bx_23456789"
	desktopTestSubdomain = "brisk-amber-otter"
	desktopTestDomain    = "on.example.test"
)

// desktopFakeStore keeps sandboxes and their desktop gates in memory.
type desktopFakeStore struct {
	sandboxes map[string]db.Sandbox
	routes    map[string]db.DesktopRoute
	hashes    map[string][]byte
	browsers  map[string]db.BrowserRoute
	tickets   []desktopFakeTicket

	features     map[string]bool
	featureErr   error
	featureCalls []string
	hostErr      error
	subdomainErr error
	ticketErr    error
}

func newDesktopFakeStore() *desktopFakeStore {
	s := &desktopFakeStore{
		sandboxes: map[string]db.Sandbox{},
		routes:    map[string]db.DesktopRoute{},
		hashes:    map[string][]byte{},
		browsers:  map[string]db.BrowserRoute{},
		features:  map[string]bool{},
	}
	nodeID := sshTestGatewayNodeID
	s.sandboxes[desktopTestSandbox] = db.Sandbox{
		ID: desktopTestSandbox, OwnerID: coreTestOwner, State: db.StateReady,
		NodeID: &nodeID, Subdomain: new(desktopTestSubdomain),
	}
	return s
}

func (s *desktopFakeStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	sandbox, ok := s.sandboxes[id]
	if !ok || sandbox.OwnerID != owner || sandbox.DeletedAt != nil {
		return db.Sandbox{}, db.ErrNotFound
	}
	return sandbox, nil
}

func (s *desktopFakeStore) EnsureSubdomain(ctx context.Context, owner uuid.UUID, id string) (string, error) {
	if s.subdomainErr != nil {
		return "", s.subdomainErr
	}
	sandbox, err := s.Sandbox(ctx, owner, id)
	if err != nil {
		return "", err
	}
	if sandbox.Subdomain == nil {
		sandbox.Subdomain = new(desktopTestSubdomain)
		s.sandboxes[id] = sandbox
	}
	return *sandbox.Subdomain, nil
}

// HostDesktop mirrors the row rules the database enforces: a public call
// stores no hash and moves to the next epoch, so a later protected call
// mints a new token.
func (s *desktopFakeStore) HostDesktop(ctx context.Context, owner uuid.UUID, id string, spec db.DesktopSpec) (db.DesktopRoute, error) {
	if s.hostErr != nil {
		return db.DesktopRoute{}, s.hostErr
	}
	if _, err := s.Sandbox(ctx, owner, id); err != nil {
		return db.DesktopRoute{}, err
	}
	route := s.routes[id]
	if spec.Public {
		route.TokenEpoch++
	}
	route.Public = spec.Public
	s.routes[id] = route
	s.hashes[id] = nil
	if !spec.Public {
		s.hashes[id] = spec.TokenSHA256(route.TokenEpoch)
	}
	return route, nil
}

// desktopFakeTicket is one stored open ticket.
type desktopFakeTicket struct {
	sandbox string
	person  uuid.UUID
	kind    db.ViewKind
	epoch   uint
	sha     []byte
}

// HostBrowser mirrors HostDesktop's epoch rule for the browser view.
func (s *desktopFakeStore) HostBrowser(ctx context.Context, owner uuid.UUID, id string, public bool) (db.BrowserRoute, error) {
	if s.hostErr != nil {
		return db.BrowserRoute{}, s.hostErr
	}
	if _, err := s.Sandbox(ctx, owner, id); err != nil {
		return db.BrowserRoute{}, err
	}
	route := s.browsers[id]
	if public {
		route.TokenEpoch++
	}
	route.Public = public
	s.browsers[id] = route
	return route, nil
}

// IssueOpenTicket keeps the ticket at the view's current epoch.
func (s *desktopFakeStore) IssueOpenTicket(ctx context.Context, owner, person uuid.UUID, id string, kind db.ViewKind, sha []byte) error {
	if s.ticketErr != nil {
		return s.ticketErr
	}
	if _, err := s.Sandbox(ctx, owner, id); err != nil {
		return err
	}
	epoch := s.routes[id].TokenEpoch
	if kind == db.ViewBrowser {
		epoch = s.browsers[id].TokenEpoch
	}
	s.tickets = append(s.tickets, desktopFakeTicket{sandbox: id, person: person, kind: kind, epoch: epoch, sha: sha})
	return nil
}

func (s *desktopFakeStore) NodeHasFeature(_ context.Context, nodeID, feature string) (bool, error) {
	s.featureCalls = append(s.featureCalls, nodeID+":"+feature)
	return s.features[nodeID], s.featureErr
}

// desktopTestClient is a stub nodev1 client for the calls the endpoint makes.
type desktopTestClient struct {
	nodev1.NodeClient
	infoFn      func(context.Context) (*nodev1.InfoResponse, error)
	ensureFn    func(context.Context, string) (*nodev1.Desktop, error)
	ensureCalls int
	requests    []*nodev1.EnsureDesktopRequest
}

func (c *desktopTestClient) Info(ctx context.Context, _ *nodev1.InfoRequest, _ ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	if c.infoFn == nil {
		return &nodev1.InfoResponse{Desktop: true}, nil
	}
	return c.infoFn(ctx)
}

func (c *desktopTestClient) EnsureDesktop(ctx context.Context, req *nodev1.EnsureDesktopRequest, _ ...grpc.CallOption) (*nodev1.Desktop, error) {
	c.ensureCalls++
	c.requests = append(c.requests, req)
	if c.ensureFn == nil {
		return &nodev1.Desktop{Ready: true, Port: 6080}, nil
	}
	return c.ensureFn(ctx, req.GetSandboxId())
}

func desktopTestFactory(client nodev1.NodeClient) NodeClientFactory {
	return func(string) (nodev1.NodeClient, func() error, error) {
		return client, func() error { return nil }, nil
	}
}

// desktopHarness serves the desktop route over a fake store and validates
// every response against the API document.
type desktopHarness struct {
	store *desktopFakeStore
	mux   *http.ServeMux
	v1    *compat.Validator
}

func newDesktopHarness(t *testing.T, options DesktopOptions) *desktopHarness {
	t.Helper()
	store := newDesktopFakeStore()
	options.Store = store
	if options.Clients == nil {
		options.Clients = desktopTestFactory(&desktopTestClient{})
	}
	if options.TokenKey == nil {
		options.TokenKey = bytes.Repeat([]byte{7}, 32)
	}
	desktop, err := NewDesktop(options)
	if err != nil {
		t.Fatalf("NewDesktop: %v", err)
	}
	mux := http.NewServeMux()
	RegisterDesktop(mux, desktop)
	return &desktopHarness{store: store, mux: mux, v1: compat.Load(t)}
}

// do serves one request and validates the answer as the desktop operation's.
func (h *desktopHarness) do(t *testing.T, method, target, body string, owner uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, coreTestRequest(method, target, reader, owner))
	if err := h.v1.Response("desktop", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("compat: %v", err)
	}
	return recorder
}

func (h *desktopHarness) post(t *testing.T, query, body string) *httptest.ResponseRecorder {
	t.Helper()
	target := "/api/v1/sandboxes/" + desktopTestSandbox + "/desktop" + query
	return h.do(t, http.MethodPost, target, body, coreTestOwner)
}

// TestHostedOrigin pins the shared hosted-URL origin both Hosting and
// Desktop build on.
func TestHostedOrigin(t *testing.T) {
	for _, test := range []struct {
		name, label string
		urlPort     int
		want        string
	}{
		{name: "default port omitted", label: "3000", urlPort: 443,
			want: "https://brisk-amber-otter-3000.on.example.test"},
		{name: "url port kept", label: "3000", urlPort: 8443,
			want: "https://brisk-amber-otter-3000.on.example.test:8443"},
		{name: "desktop label", label: "desktop", urlPort: 443,
			want: "https://brisk-amber-otter-desktop.on.example.test"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := hostedOrigin(desktopTestSubdomain, test.label, desktopTestDomain, test.urlPort); got != test.want {
				t.Errorf("hostedOrigin = %q, want %q", got, test.want)
			}
		})
	}
}

func desktopURLToken(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal("desktop URL does not parse")
	}
	if u.Query().Has("_token") || u.RawQuery != "autoconnect=1&resize=remote" {
		t.Errorf("the desktop URL query = %q, want only autoconnect and resize", u.RawQuery)
	}
	token, _ := strings.CutPrefix(u.Fragment, "token=")
	return token
}

func TestDesktopProvisioningThenURL(t *testing.T) {
	var calls int
	client := &desktopTestClient{ensureFn: func(_ context.Context, id string) (*nodev1.Desktop, error) {
		if id != desktopTestSandbox {
			t.Errorf("EnsureDesktop sandbox id = %q", id)
		}
		calls++
		if calls == 1 {
			return &nodev1.Desktop{Message: "starting the desktop"}, nil
		}
		return &nodev1.Desktop{Ready: true, Port: nodefake.DesktopPort}, nil
	}}
	h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain, Clients: desktopTestFactory(client)})

	recorder := h.post(t, "?vnc=1", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("provisioning: status = %d", recorder.Code)
	}
	var prov DesktopProvisioningResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &prov); err != nil {
		t.Fatalf("decode provisioning: %v", err)
	}
	if prov.Type != TypeDesktopProvisioning || !prov.Provisioning || prov.Message != "starting the desktop" {
		t.Errorf("provisioning response = %+v", prov)
	}
	if strings.Contains(recorder.Body.String(), "desktopUrl") {
		t.Error("a provisioning answer carries a URL")
	}

	recorder = h.post(t, "?vnc=1", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("ready: status = %d", recorder.Code)
	}
	var ready DesktopURLResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &ready); err != nil {
		t.Fatalf("decode ready: %v", err)
	}
	token := desktopURLToken(t, ready.DesktopURL)
	if len(token) != 43 {
		t.Errorf("the open ticket in the fragment has %d characters, want 43 (32 bytes, base64url)", len(token))
	}
	want := "https://brisk-amber-otter-desktop.on.example.test/vnc.html?autoconnect=1&resize=remote#token=" + token
	if ready.DesktopURL != want {
		t.Errorf("desktopUrl = %q, want %q", ready.DesktopURL, want)
	}
	if !ready.Success || ready.Mode != "vnc" || ready.Provisioning || ready.PublicAccess {
		t.Errorf("ready response = %+v", ready)
	}
	if strings.Contains(recorder.Body.String(), `"ip"`) {
		t.Error("the response carries an ip member")
	}
	sum := sha256.Sum256([]byte(token))
	if len(h.store.tickets) != 1 || !bytes.Equal(h.store.tickets[0].sha, sum[:]) || h.store.tickets[0].kind != db.ViewDesktop {
		t.Errorf("stored tickets = %+v, want one desktop ticket holding the SHA-256 of the URL's", h.store.tickets)
	}
}

// TestDesktopTicketPerCall: every call mints its own ticket, so an old URL's
// ticket never becomes the new URL's.
func TestDesktopTicketPerCall(t *testing.T) {
	h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain})
	first := h.post(t, "", "")
	again := h.post(t, "?vnc=1", `{"publicAccess":false}`)
	var a, b DesktopURLResponse
	for rec, dst := range map[*httptest.ResponseRecorder]*DesktopURLResponse{first: &a, again: &b} {
		if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
			t.Fatalf("decode: %v", err)
		}
	}
	if a.DesktopURL == b.DesktopURL {
		t.Error("two protected calls returned the same URL")
	}
	if len(h.store.tickets) != 2 {
		t.Errorf("stored tickets = %d, want 2", len(h.store.tickets))
	}
}

func TestDesktopPublicThenProtectedMintsNewToken(t *testing.T) {
	h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain})
	protected := h.post(t, "", "")
	var first DesktopURLResponse
	if err := json.Unmarshal(protected.Body.Bytes(), &first); err != nil {
		t.Fatalf("decode: %v", err)
	}
	oldToken := desktopURLToken(t, first.DesktopURL)

	public := h.post(t, "", `{"publicAccess":true}`)
	var pub DesktopURLResponse
	if err := json.Unmarshal(public.Body.Bytes(), &pub); err != nil {
		t.Fatalf("decode public: %v", err)
	}
	if !pub.PublicAccess || pub.DesktopURL != "https://brisk-amber-otter-desktop.on.example.test/vnc.html?autoconnect=1&resize=remote" {
		t.Errorf("public response: url=%q publicAccess=%t", pub.DesktopURL, pub.PublicAccess)
	}
	if h.store.hashes[desktopTestSandbox] != nil || len(h.store.tickets) != 1 {
		t.Error("a public desktop kept a token hash or minted a ticket")
	}

	renewed := h.post(t, "", `{}`)
	var next DesktopURLResponse
	if err := json.Unmarshal(renewed.Body.Bytes(), &next); err != nil {
		t.Fatalf("decode renewed: %v", err)
	}
	if got := desktopURLToken(t, next.DesktopURL); got == "" || got == oldToken {
		t.Error("protecting the desktop after it was public did not mint a new ticket")
	}
	if got := h.store.tickets[len(h.store.tickets)-1]; got.epoch != 1 {
		t.Errorf("the new ticket's epoch = %d, want 1 (going public moved it)", got.epoch)
	}
}

func TestDesktopQueryValidation(t *testing.T) {
	h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain})
	for _, query := range []string{
		"?vnc=2", "?vnc=0", "?vnc=", "?vnc", "?vnc=yes", "?vnc=1&vnc=2",
		"?theme=neon", "?theme=", "?mode=vnc", "?vnc=1&extra=1",
	} {
		coreAssertError(t, h.post(t, query, ""), http.StatusBadRequest, apierr.CodeInvalidQuery)
	}
	for _, query := range []string{"", "?vnc=1", "?theme=dark", "?theme=light", "?vnc=1&theme=light"} {
		if recorder := h.post(t, query, ""); recorder.Code != http.StatusOK {
			t.Errorf("query %q: status = %d, want 200", query, recorder.Code)
		}
	}
}

func TestDesktopBodyValidation(t *testing.T) {
	h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain})
	for _, body := range []string{
		`{`, `null`, `[{}]`, `"vnc"`, `1`, `{"publicAccess":"yes"}`, `{"publicAccess":1}`, `{"publicAccess":null}`,
	} {
		coreAssertError(t, h.post(t, "", body), http.StatusBadRequest, apierr.CodeInvalidJSON)
	}
	// Unknown members are allowed, as the API specifies.
	if recorder := h.post(t, "", `{"futureMember":{"nested":true}}`); recorder.Code != http.StatusOK {
		t.Errorf("unknown member: status = %d, want 200", recorder.Code)
	}
}

func TestDesktopCheckOrder(t *testing.T) {
	stranger := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")
	tests := []struct {
		name   string
		target string
		owner  uuid.UUID
		state  db.SandboxState
		nodeID bool
		domain string
		status int
		code   string
	}{
		{name: "unknown sandbox", target: "/api/v1/sandboxes/bx_99999999/desktop", status: 404, code: apierr.CodeNotFound},
		{name: "foreign sandbox", owner: stranger, status: 404, code: apierr.CodeNotFound},
		{name: "archived", state: db.StateArchived, status: 409, code: apierr.CodeSandboxNotReady},
		{name: "provisioning", state: db.StateProvisioning, status: 409, code: apierr.CodeSandboxNotReady},
		{name: "ready without a node", nodeID: true, status: 409, code: apierr.CodeSandboxNotReady},
		{name: "no edge domain", domain: "-", status: 409, code: apierr.CodeHostingDisabled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			domain := desktopTestDomain
			if tt.domain == "-" {
				domain = ""
			}
			h := newDesktopHarness(t, DesktopOptions{Domain: domain})
			if tt.state != "" || tt.nodeID {
				sandbox := h.store.sandboxes[desktopTestSandbox]
				if tt.state != "" {
					sandbox.State = tt.state
				}
				if tt.nodeID {
					sandbox.NodeID = nil
				}
				h.store.sandboxes[desktopTestSandbox] = sandbox
			}
			target := tt.target
			if target == "" {
				target = "/api/v1/sandboxes/" + desktopTestSandbox + "/desktop"
			}
			owner := tt.owner
			if owner == uuid.Nil() {
				owner = coreTestOwner
			}
			coreAssertError(t, h.do(t, http.MethodPost, target, "", owner), tt.status, tt.code)
		})
	}
}

func TestDesktopUnavailable(t *testing.T) {
	t.Run("node feature off", func(t *testing.T) {
		called := 0
		client := &desktopTestClient{
			infoFn: func(context.Context) (*nodev1.InfoResponse, error) {
				return &nodev1.InfoResponse{Desktop: false}, nil
			},
			ensureFn: func(context.Context, string) (*nodev1.Desktop, error) {
				called++
				return &nodev1.Desktop{Ready: true}, nil
			},
		}
		h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain, Clients: desktopTestFactory(client)})
		coreAssertError(t, h.post(t, "", ""), http.StatusConflict, apierr.CodeDesktopUnavailable)
		if called != 0 {
			t.Error("EnsureDesktop ran although Info reported no desktop")
		}
	})
	t.Run("ensure unimplemented", func(t *testing.T) {
		client := &desktopTestClient{ensureFn: func(context.Context, string) (*nodev1.Desktop, error) {
			return nil, status.Error(codes.Unimplemented, "no desktop")
		}}
		h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain, Clients: desktopTestFactory(client)})
		coreAssertError(t, h.post(t, "", ""), http.StatusConflict, apierr.CodeDesktopUnavailable)
	})
}

func TestDesktopNodeFailures(t *testing.T) {
	tests := []struct {
		name    string
		factory NodeClientFactory
		status  int
		code    string
	}{
		{
			name: "dial fails", status: 502, code: apierr.CodeSandboxDirectFailed,
			factory: func(string) (nodev1.NodeClient, func() error, error) {
				return nil, nil, errors.New("dial failed")
			},
		},
		{
			name: "info fails", status: 502, code: apierr.CodeSandboxDirectFailed,
			factory: desktopTestFactory(&desktopTestClient{infoFn: func(context.Context) (*nodev1.InfoResponse, error) {
				return nil, status.Error(codes.Unavailable, "link lost")
			}}),
		},
		{
			name: "ensure stopped mid-call", status: 409, code: apierr.CodeSandboxNotReady,
			factory: desktopTestFactory(&desktopTestClient{ensureFn: func(context.Context, string) (*nodev1.Desktop, error) {
				return nil, status.Error(codes.FailedPrecondition, "vm stopped")
			}}),
		},
		{
			name: "ensure not found", status: 404, code: apierr.CodeNotFound,
			factory: desktopTestFactory(&desktopTestClient{ensureFn: func(context.Context, string) (*nodev1.Desktop, error) {
				return nil, status.Error(codes.NotFound, "no such vm")
			}}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain, Clients: tt.factory})
			coreAssertError(t, h.post(t, "", ""), tt.status, tt.code)
		})
	}
}

// TestDesktopNeverLogsURL drives the failure paths that log after a desktop
// URL existed and checks nothing secret reaches the log.
func TestDesktopNeverLogsURL(t *testing.T) {
	var logs bytes.Buffer
	key := []byte("0123456789abcdef0123456789abcdef")
	h := newDesktopHarness(t, DesktopOptions{
		Domain: desktopTestDomain, TokenKey: key,
		Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	recorder := h.post(t, "", "")
	var ready DesktopURLResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &ready); err != nil {
		t.Fatalf("decode: %v", err)
	}
	token := desktopURLToken(t, ready.DesktopURL)
	h.store.hostErr = errors.New("write failed near " + token)
	h.post(t, "", "")
	h.store.hostErr = nil
	h.store.subdomainErr = errors.New("read failed near " + token)
	h.post(t, "", "")
	if logs.Len() == 0 {
		t.Fatal("the failures were not logged")
	}
	for _, secret := range []string{token, string(key), "_token", "vnc.html"} {
		if strings.Contains(logs.String(), secret) {
			t.Errorf("the log carries %q", secret)
		}
	}
}

func TestNewDesktopRequiresDependencies(t *testing.T) {
	if _, err := NewDesktop(DesktopOptions{}); err == nil {
		t.Error("accepted a nil store")
	}
	store := newDesktopFakeStore()
	if _, err := NewDesktop(DesktopOptions{Store: store}); err == nil {
		t.Error("accepted a nil client factory")
	}
	factory := desktopTestFactory(&desktopTestClient{})
	if _, err := NewDesktop(DesktopOptions{Store: store, Clients: factory, Domain: desktopTestDomain, TokenKey: make([]byte, 16)}); err == nil {
		t.Error("accepted a short token key")
	}
	if _, err := NewDesktop(DesktopOptions{Store: store, Clients: factory, URLPort: 70000}); err == nil {
		t.Error("accepted a URL port out of range")
	}
	if _, err := NewDesktop(DesktopOptions{Store: store, Clients: factory}); err != nil {
		t.Errorf("refused a disabled desktop: %v", err)
	}
}

// desktopCoreStore adds node features to the core fake store.
type desktopCoreStore struct {
	*coreFakeStore
	features     map[string]bool
	featureErr   error
	featureCalls []string
}

func (s *desktopCoreStore) NodeHasFeature(_ context.Context, nodeID, feature string) (bool, error) {
	s.featureCalls = append(s.featureCalls, nodeID+":"+feature)
	return s.features[nodeID], s.featureErr
}

func desktopCoreHandlers(t *testing.T, store CoreStore) Handlers {
	t.Helper()
	handlers, err := NewCoreHandlers(CoreOptions{Store: store, Admission: &coreFakeAdmission{}})
	if err != nil {
		t.Fatalf("NewCoreHandlers: %v", err)
	}
	return handlers
}

func TestDesktopAvailableInGetAndList(t *testing.T) {
	nodeID := sshTestGatewayNodeID
	otherNode := "node-other"
	ready := db.Sandbox{
		ID: desktopTestSandbox, OwnerID: coreTestOwner, State: db.StateReady,
		NodeID: &nodeID, Subdomain: new(desktopTestSubdomain),
	}
	sibling := db.Sandbox{
		ID: "bx_3456789a", OwnerID: coreTestOwner, State: db.StateRunning,
		NodeID: &nodeID,
	}
	stopped := db.Sandbox{
		ID: "bx_456789ab", OwnerID: coreTestOwner, State: db.StateArchived,
		NodeID: &nodeID,
	}
	offNode := db.Sandbox{
		ID: "bx_56789abc", OwnerID: coreTestOwner, State: db.StateReady,
		NodeID: &otherNode,
	}
	store := &desktopCoreStore{
		coreFakeStore: &coreFakeStore{
			sandbox: func(_ context.Context, _ uuid.UUID, id string) (db.Sandbox, error) {
				for _, row := range []db.Sandbox{ready, sibling, stopped, offNode} {
					if row.ID == id {
						return row, nil
					}
				}
				return db.Sandbox{}, db.ErrNotFound
			},
			list: func(context.Context, db.SandboxListQuery) ([]db.Sandbox, *db.PageCursor, error) {
				return []db.Sandbox{ready, sibling, stopped, offNode}, nil, nil
			},
		},
		features: map[string]bool{nodeID: true},
	}
	handlers := desktopCoreHandlers(t, store)
	v1 := compat.Load(t)

	request := coreTestRequest(http.MethodGet,
		"/api/v1/sandboxes/"+desktopTestSandbox, nil, coreTestOwner)
	request.SetPathValue(ParamSandboxID, desktopTestSandbox)
	recorder := coreServe(handlers.GetSandbox, request)
	if err := v1.Response("get", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("compat get: %v", err)
	}
	var info SandboxInfoResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &info); err != nil {
		t.Fatalf("decode get: %v", err)
	}
	if !info.Sandbox.DesktopAvailable {
		t.Error("get: desktopAvailable = false, want true")
	}
	if info.Sandbox.DesktopURL != nil {
		t.Error("get: desktopUrl is not null")
	}
	// One probe for the get; a fresh probe object per request.
	if calls := store.featureCalls; len(calls) != 1 || calls[0] != nodeID+":"+nodeFeatureDesktop {
		t.Errorf("get probes = %v", calls)
	}

	recorder = coreServe(handlers.ListSandboxes, coreTestRequest(http.MethodGet, "/api/v1/sandboxes", nil, coreTestOwner))
	if err := v1.Response("sandboxes", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("compat list: %v", err)
	}
	var list SandboxListResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	available := map[string]bool{}
	for _, sandbox := range list.Sandboxes {
		available[sandbox.ID] = sandbox.DesktopAvailable
		if sandbox.DesktopURL != nil {
			t.Errorf("list: %s desktopUrl is not null", sandbox.ID)
		}
	}
	if !available[ready.ID] || !available[sibling.ID] {
		t.Error("ready-ish sandboxes on a desktop node are not marked")
	}
	if available[stopped.ID] || available[offNode.ID] {
		t.Error("a stopped sandbox or a desktop-less node was marked")
	}
	// The list probes each distinct node once: ready and sibling share one,
	// stopped never reaches the probe.
	if calls := store.featureCalls[1:]; len(calls) != 2 ||
		calls[0] != nodeID+":"+nodeFeatureDesktop || calls[1] != otherNode+":"+nodeFeatureDesktop {
		t.Errorf("list probes = %v, want one per distinct node", calls)
	}
}

// newDesktopEnv is the nodefake → nodelink → gateway → handler stack for the
// desktop flow, on the SSH tests' fixture.
func newDesktopEnv(t *testing.T) *desktopHarness {
	t.Helper()
	env := sshTestStartEnv(t)
	if _, err := env.node.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: desktopTestSandbox}); err != nil {
		t.Fatalf("create fake VM: %v", err)
	}
	factory := func(nodeID string) (nodev1.NodeClient, func() error, error) {
		if nodeID != sshTestGatewayNodeID {
			return nil, nil, errors.New("node is not connected")
		}
		client, err := env.serve.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return client, client.Close, nil
	}
	return newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain, Clients: factory})
}

// TestDesktopThroughTheGateway runs the provisioning → ready flow against
// nodefake over the real link: the first POST answers provisioning and the
// second the URL, and the guest's stub noVNC answers through the node's
// loopback listener.
func TestDesktopThroughTheGateway(t *testing.T) {
	h := newDesktopEnv(t)
	recorder := h.post(t, "?vnc=1", "")
	var prov DesktopProvisioningResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &prov); err != nil || recorder.Code != http.StatusOK {
		t.Fatalf("provisioning: status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if prov.Type != TypeDesktopProvisioning || !prov.Provisioning {
		t.Fatalf("provisioning response = %+v", prov)
	}

	recorder = h.post(t, "?vnc=1", "")
	var ready DesktopURLResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &ready); err != nil || recorder.Code != http.StatusOK {
		t.Fatalf("ready: status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if !ready.Success || ready.Mode != "vnc" || ready.DesktopURL == "" {
		t.Fatalf("ready response = %+v", ready)
	}
	u, err := url.Parse(ready.DesktopURL)
	if err != nil || u.Host != "brisk-amber-otter-desktop.on.example.test" || u.Query().Has("_token") || u.Fragment == "" {
		t.Fatalf("desktopUrl = %q", ready.DesktopURL)
	}
}
