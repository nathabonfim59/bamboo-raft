package api

// Handler tests of the browser-only view endpoint: the profile directory
// rules, the node's view capability, the gates it shares with the desktop and
// the open ticket in the URL's fragment. The harness is the desktop's fake
// store and node stub, with answers validated against api/bbraft-ext.yaml.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const browserTestPath = "/api/bbraft/sandboxes/" + desktopTestSandbox + "/browser"

// browserHarness serves the browser route next to the desktop's fake store.
type browserHarness struct {
	store  *desktopFakeStore
	client *desktopTestClient
	mux    *http.ServeMux
	ext    *compat.Validator
}

func newBrowserHarness(t *testing.T, client *desktopTestClient, logger *slog.Logger) *browserHarness {
	t.Helper()
	if client == nil {
		client = &desktopTestClient{infoFn: func(context.Context) (*nodev1.InfoResponse, error) {
			return &nodev1.InfoResponse{Desktop: true, DesktopViews: true}, nil
		}}
	}
	store := newDesktopFakeStore()
	desktop, err := NewDesktop(DesktopOptions{
		Store: store, Clients: desktopTestFactory(client), Domain: desktopTestDomain,
		TokenKey: bytes.Repeat([]byte{7}, 32), Logger: logger,
	})
	if err != nil {
		t.Fatalf("NewDesktop: %v", err)
	}
	mux := http.NewServeMux()
	RegisterBrowser(mux, NewBrowser(desktop))
	return &browserHarness{
		store: store, client: client, mux: mux,
		ext: compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml")),
	}
}

func (h *browserHarness) post(t *testing.T, target, body string, owner uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	var request *http.Request
	if reader == nil {
		request = coreTestRequest(http.MethodPost, target, nil, owner)
	} else {
		request = coreTestRequest(http.MethodPost, target, reader, owner)
	}
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, request)
	if err := h.ext.Response("bbraftBrowser", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("compat: %v", err)
	}
	return recorder
}

func (h *browserHarness) ready(t *testing.T, body string) BrowserURLResponse {
	t.Helper()
	recorder := h.post(t, browserTestPath, body, coreTestOwner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var out BrowserURLResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return out
}

func TestBrowserProvisioningThenURL(t *testing.T) {
	calls := 0
	client := &desktopTestClient{
		infoFn: func(context.Context) (*nodev1.InfoResponse, error) {
			return &nodev1.InfoResponse{Desktop: true, DesktopViews: true}, nil
		},
		ensureFn: func(context.Context, string) (*nodev1.Desktop, error) {
			calls++
			if calls == 1 {
				return &nodev1.Desktop{Message: "starting the browser view"}, nil
			}
			return &nodev1.Desktop{Ready: true, Port: 6081}, nil
		},
	}
	h := newBrowserHarness(t, client, nil)

	recorder := h.post(t, browserTestPath, `{"chromeProfileDir":"/home/user/profile"}`, coreTestOwner)
	var prov DesktopProvisioningResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &prov); err != nil || recorder.Code != http.StatusOK {
		t.Fatalf("provisioning: status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if prov.Type != TypeBrowserProvisioning || !prov.Provisioning || strings.Contains(recorder.Body.String(), "browserUrl") {
		t.Errorf("provisioning response = %+v", prov)
	}
	if len(h.store.tickets) != 0 {
		t.Error("a provisioning answer minted a ticket")
	}

	ready := h.ready(t, `{"chromeProfileDir":"/home/user/profile"}`)
	u, err := url.Parse(ready.BrowserURL)
	if err != nil {
		t.Fatalf("browserUrl does not parse")
	}
	ticket, _ := strings.CutPrefix(u.Fragment, "token=")
	if u.Host != "brisk-amber-otter-browser.on.example.test" || u.Path != "/vnc.html" ||
		u.RawQuery != "autoconnect=1&resize=remote" || len(ticket) != 43 {
		t.Errorf("browserUrl has the wrong shape (host %q, path %q, query %q, ticket length %d)",
			u.Host, u.Path, u.RawQuery, len(ticket))
	}
	if ready.Type != TypeBrowserURL || !ready.Success || ready.Provisioning || ready.PublicAccess {
		t.Errorf("ready response = %+v", ready)
	}
	for _, request := range h.client.requests {
		if request.GetView() != nodev1.DesktopView_DESKTOP_VIEW_BROWSER || request.GetChromeProfileDir() != "/home/user/profile" ||
			request.GetSandboxId() != desktopTestSandbox {
			t.Errorf("EnsureDesktop request = %v", request)
		}
	}
	sum := sha256.Sum256([]byte(ticket))
	if len(h.store.tickets) != 1 || h.store.tickets[0].kind != db.ViewBrowser || !bytes.Equal(h.store.tickets[0].sha, sum[:]) {
		t.Errorf("stored tickets = %+v, want one browser ticket for the URL's", h.store.tickets)
	}
}

func TestBrowserTicketPerCallAndPublic(t *testing.T) {
	h := newBrowserHarness(t, nil, nil)
	first, second := h.ready(t, ""), h.ready(t, `{"publicAccess":false}`)
	if first.BrowserURL == second.BrowserURL {
		t.Error("two protected calls returned the same URL")
	}
	public := h.ready(t, `{"publicAccess":true}`)
	if !public.PublicAccess || public.BrowserURL != "https://brisk-amber-otter-browser.on.example.test/vnc.html?autoconnect=1&resize=remote" {
		t.Errorf("public response = %+v", public)
	}
	if len(h.store.tickets) != 2 {
		t.Errorf("stored tickets = %d, want 2 (a public view has none)", len(h.store.tickets))
	}
	next := h.ready(t, "")
	if got := h.store.tickets[len(h.store.tickets)-1]; got.epoch != 1 || next.BrowserURL == "" {
		t.Errorf("the ticket after going public has epoch %d, want 1", got.epoch)
	}
}

func TestBrowserProfileDirValidation(t *testing.T) {
	tooLong := "/" + strings.Repeat("a", 4100)
	for _, tt := range []struct{ name, body string }{
		{"relative", `{"chromeProfileDir":"profile"}`},
		{"system dir", `{"chromeProfileDir":"/etc/chromium"}`},
		{"usr", `{"chromeProfileDir":"/usr"}`},
		{"dotdot", `{"chromeProfileDir":"/home/user/../root"}`},
		{"trailing slash", `{"chromeProfileDir":"/home/user/p/"}`},
		{"control", `{"chromeProfileDir":"/home/user/p\u0007"}`},
		{"too long", `{"chromeProfileDir":"` + tooLong + `"}`},
		{"not a string", `{"chromeProfileDir":5}`},
		{"null", `{"chromeProfileDir":null}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newBrowserHarness(t, nil, nil)
			body := coreAssertError(t, h.post(t, browserTestPath, tt.body, coreTestOwner), http.StatusBadRequest, apierr.CodeInvalidChromeProfileDir)
			if body.Error.Details["field"] != "chromeProfileDir" {
				t.Errorf("details = %v, want the field named", body.Error.Details)
			}
			if h.client.ensureCalls != 0 {
				t.Error("the node was asked with a refused profile directory")
			}
		})
	}
}

func TestBrowserBodyAndQuery(t *testing.T) {
	h := newBrowserHarness(t, nil, nil)
	for _, body := range []string{`{`, `[{}]`, `"x"`, `{"publicAccess":"yes"}`} {
		coreAssertError(t, h.post(t, browserTestPath, body, coreTestOwner), http.StatusBadRequest, apierr.CodeInvalidJSON)
	}
	coreAssertError(t, h.post(t, browserTestPath+"?vnc=1", "", coreTestOwner), http.StatusBadRequest, apierr.CodeInvalidQuery)
	if recorder := h.post(t, browserTestPath, `{"futureMember":1}`, coreTestOwner); recorder.Code != http.StatusOK {
		t.Errorf("unknown member: status = %d, want 200", recorder.Code)
	}
}

// TestBrowserNodeWithoutViews: a node that cannot run the browser view is a
// 409, and is never asked, because it would start the full desktop.
func TestBrowserNodeWithoutViews(t *testing.T) {
	client := &desktopTestClient{infoFn: func(context.Context) (*nodev1.InfoResponse, error) {
		return &nodev1.InfoResponse{Desktop: true, DesktopViews: false}, nil
	}}
	h := newBrowserHarness(t, client, nil)
	coreAssertError(t, h.post(t, browserTestPath, "", coreTestOwner), http.StatusConflict, apierr.CodeBrowserViewUnsupported)
	if client.ensureCalls != 0 {
		t.Error("EnsureDesktop was called on a node without desktop views")
	}
	noDesktop := &desktopTestClient{infoFn: func(context.Context) (*nodev1.InfoResponse, error) {
		return &nodev1.InfoResponse{}, nil
	}}
	h = newBrowserHarness(t, noDesktop, nil)
	coreAssertError(t, h.post(t, browserTestPath, "", coreTestOwner), http.StatusConflict, apierr.CodeDesktopUnavailable)
}

func TestBrowserOwnerAndState(t *testing.T) {
	stranger := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")
	h := newBrowserHarness(t, nil, nil)
	coreAssertError(t, h.post(t, browserTestPath, "", stranger), http.StatusNotFound, apierr.CodeNotFound)
	coreAssertError(t, h.post(t, "/api/bbraft/sandboxes/bx_99999999/browser", "", coreTestOwner), http.StatusNotFound, apierr.CodeNotFound)
	sandbox := h.store.sandboxes[desktopTestSandbox]
	sandbox.State = db.StateArchived
	h.store.sandboxes[desktopTestSandbox] = sandbox
	coreAssertError(t, h.post(t, browserTestPath, "", coreTestOwner), http.StatusConflict, apierr.CodeSandboxNotReady)
	if h.client.ensureCalls != 0 || len(h.store.tickets) != 0 {
		t.Error("a refused call reached the node or minted a ticket")
	}
}

func TestBrowserNeverLogsTicket(t *testing.T) {
	var logs bytes.Buffer
	h := newBrowserHarness(t, nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	ready := h.ready(t, "")
	u, _ := url.Parse(ready.BrowserURL)
	ticket, _ := strings.CutPrefix(u.Fragment, "token=")
	h.store.hostErr = context.DeadlineExceeded
	h.post(t, browserTestPath, "", coreTestOwner)
	h.store.hostErr = nil
	h.store.ticketErr = context.DeadlineExceeded
	h.post(t, browserTestPath, "", coreTestOwner)
	if logs.Len() == 0 {
		t.Fatal("the failures were not logged")
	}
	for _, secret := range []string{ticket, "token=", "vnc.html"} {
		if strings.Contains(logs.String(), secret) {
			t.Errorf("the log carries %q", secret)
		}
	}
}
