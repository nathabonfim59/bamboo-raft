package api

// Tests of starting a view without hosting it. The harness is the desktop's
// fake store and node stub on a server without an edge domain, with answers
// validated against api/bbraft-ext.yaml.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const desktopStartTestPath = "/api/bbraft/sandboxes/" + desktopTestSandbox + "/desktop/start"

type desktopStartHarness struct {
	store  *desktopFakeStore
	client *desktopTestClient
	mux    *http.ServeMux
	ext    *compat.Validator
}

func newDesktopStartHarness(t *testing.T, client *desktopTestClient) *desktopStartHarness {
	t.Helper()
	if client.infoFn == nil {
		client.infoFn = func(context.Context) (*nodev1.InfoResponse, error) {
			return &nodev1.InfoResponse{Desktop: true, DesktopViews: true}, nil
		}
	}
	store := newDesktopFakeStore()
	desktop, err := NewDesktop(DesktopOptions{Store: store, Clients: desktopTestFactory(client)})
	if err != nil {
		t.Fatalf("NewDesktop: %v", err)
	}
	mux := http.NewServeMux()
	RegisterDesktopStart(mux, NewDesktopStart(desktop))
	return &desktopStartHarness{
		store: store, client: client, mux: mux,
		ext: compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml")),
	}
}

func (h *desktopStartHarness) post(t *testing.T, target, body string, owner uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	request := coreTestRequest(http.MethodPost, target, nil, owner)
	if body != "" {
		request = coreTestRequest(http.MethodPost, target, strings.NewReader(body), owner)
	}
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, request)
	if err := h.ext.Response("bbraftDesktopStart", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("compat: %v", err)
	}
	return recorder
}

// TestDesktopStartWithoutAnEdge: a server without an edge domain, which refuses
// the hosted desktop, starts both views and answers the node's port. Nothing is
// hosted and no ticket is issued.
func TestDesktopStartWithoutAnEdge(t *testing.T) {
	for _, tt := range []struct {
		name, body, view, profile string
		node                      nodev1.DesktopView
		port                      uint32
	}{
		{name: "no body", view: "desktop", port: 6080},
		{name: "desktop", body: `{"view":"desktop","future":1}`, view: "desktop", port: 6080},
		{
			name: "browser", body: `{"view":"browser","chromeProfileDir":"/home/user/p"}`, view: "browser", profile: "/home/user/p",
			node: nodev1.DesktopView_DESKTOP_VIEW_BROWSER, port: 6081,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			client := &desktopTestClient{ensureFn: func(context.Context, string) (*nodev1.Desktop, error) {
				if calls++; calls == 1 {
					return &nodev1.Desktop{Message: "starting"}, nil
				}
				return &nodev1.Desktop{Ready: true, Port: tt.port}, nil
			}}
			h := newDesktopStartHarness(t, client)
			var starting DesktopProvisioningResponse
			first := h.post(t, desktopStartTestPath, tt.body, coreTestOwner)
			if err := json.Unmarshal(first.Body.Bytes(), &starting); err != nil || first.Code != http.StatusOK ||
				starting.Type != TypeDesktopProvisioning || !starting.Provisioning || starting.Message != "starting" {
				t.Fatalf("first answer: %d %s", first.Code, first.Body)
			}
			var started DesktopStartedResponse
			second := h.post(t, desktopStartTestPath, tt.body, coreTestOwner)
			if err := json.Unmarshal(second.Body.Bytes(), &started); err != nil || second.Code != http.StatusOK ||
				started.Type != TypeDesktopStarted || started.Provisioning || started.View != tt.view || started.Port != int(tt.port) {
				t.Fatalf("second answer: %d %s", second.Code, second.Body)
			}
			for _, request := range client.requests {
				if request.GetSandboxId() != desktopTestSandbox || request.GetView() != tt.node || request.GetChromeProfileDir() != tt.profile {
					t.Errorf("EnsureDesktop request = %v", request)
				}
			}
			if len(h.store.tickets) != 0 || len(h.store.routes) != 0 || len(h.store.browsers) != 0 {
				t.Error("starting a view hosted it or issued a ticket")
			}
		})
	}
}

func TestDesktopStartRefusals(t *testing.T) {
	views := func(info *nodev1.InfoResponse) *desktopTestClient {
		return &desktopTestClient{infoFn: func(context.Context) (*nodev1.InfoResponse, error) { return info, nil }}
	}
	const browser = `{"view":"browser"}`
	for _, tt := range []struct {
		name, target, body string
		client             *desktopTestClient
		owner              uuid.UUID
		state              db.SandboxState
		status             int
		code               string
	}{
		{name: "bad JSON", body: `{`, status: http.StatusBadRequest, code: apierr.CodeInvalidJSON},
		{name: "not an object", body: `[]`, status: http.StatusBadRequest, code: apierr.CodeInvalidJSON},
		{name: "unknown view", body: `{"view":"all"}`, status: http.StatusBadRequest, code: apierr.CodeInvalidJSON},
		{name: "view is a number", body: `{"view":1}`, status: http.StatusBadRequest, code: apierr.CodeInvalidJSON},
		{name: "query", target: desktopStartTestPath + "?vnc=1", status: http.StatusBadRequest, code: apierr.CodeInvalidQuery},
		{name: "profile under /etc", body: `{"view":"browser","chromeProfileDir":"/etc/x"}`, status: http.StatusBadRequest, code: apierr.CodeInvalidChromeProfileDir},
		{name: "profile with the desktop", body: `{"chromeProfileDir":"/home/user/p"}`, status: http.StatusBadRequest, code: apierr.CodeInvalidChromeProfileDir},
		{name: "profile is a number", body: `{"view":"browser","chromeProfileDir":1}`, status: http.StatusBadRequest, code: apierr.CodeInvalidChromeProfileDir},
		{name: "another owner", owner: uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff"), status: http.StatusNotFound, code: apierr.CodeNotFound},
		{name: "archived", state: db.StateArchived, status: http.StatusConflict, code: apierr.CodeSandboxNotReady},
		{name: "node without a desktop", client: views(&nodev1.InfoResponse{}), status: http.StatusConflict, code: apierr.CodeDesktopUnavailable},
		{name: "node without views", body: browser, client: views(&nodev1.InfoResponse{Desktop: true}), status: http.StatusConflict, code: apierr.CodeBrowserViewUnsupported},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := tt.client
			if client == nil {
				client = &desktopTestClient{}
			}
			h := newDesktopStartHarness(t, client)
			if tt.state != "" {
				sandbox := h.store.sandboxes[desktopTestSandbox]
				sandbox.State = tt.state
				h.store.sandboxes[desktopTestSandbox] = sandbox
			}
			target, owner := desktopStartTestPath, coreTestOwner
			if tt.target != "" {
				target = tt.target
			}
			if tt.owner != (uuid.UUID{}) {
				owner = tt.owner
			}
			coreAssertError(t, h.post(t, target, tt.body, owner), tt.status, tt.code)
			if client.ensureCalls != 0 {
				t.Error("a refused call reached EnsureDesktop")
			}
		})
	}
}

// TestDesktopStartNodeAnswers: a node failure is the retryable 502, and a view
// that is ready without a port is an internal error, never a port 0.
func TestDesktopStartNodeAnswers(t *testing.T) {
	for _, tt := range []struct {
		name   string
		answer *nodev1.Desktop
		err    error
		status int
	}{
		{name: "unreachable", err: status.Error(codes.Unavailable, "gone"), status: http.StatusBadGateway},
		{name: "ready without a port", answer: &nodev1.Desktop{Ready: true}, status: http.StatusInternalServerError},
		{name: "nil", status: http.StatusInternalServerError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newDesktopStartHarness(t, &desktopTestClient{ensureFn: func(context.Context, string) (*nodev1.Desktop, error) {
				return tt.answer, tt.err
			}})
			if recorder := h.post(t, desktopStartTestPath, "", coreTestOwner); recorder.Code != tt.status {
				t.Errorf("status = %d, want %d: %s", recorder.Code, tt.status, recorder.Body)
			}
		})
	}
}
