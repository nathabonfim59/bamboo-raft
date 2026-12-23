package api

// The v1 list and removal of hosted ports over the hosting fake store: the
// same rows and ownership as the extension routes, the v1 shapes and codes,
// every answer validated against the v1 API document.

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const hostingV1Prefix = "/api/v1/sandboxes/" + hostingTestSandbox + "/ports"

// newHostingV1Harness is the hosting harness with the v1 routes registered.
func newHostingV1Harness(t *testing.T, options HostingOptions) *hostingHarness {
	t.Helper()
	h := newHostingHarness(t, options)
	RegisterHostedPorts(h.mux, h.h)
	return h
}

// listV1 serves GET /api/v1/sandboxes/{id}/ports as owner.
func (h *hostingHarness) listV1(t *testing.T, owner uuid.UUID) (PortListResponse, string) {
	t.Helper()
	recorder := h.do(t, "listHostedPorts", http.MethodGet, hostingV1Prefix, "", owner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("list v1: status = %d, want 200 (%s)", recorder.Code, recorder.Body)
	}
	var response PortListResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode v1 list: %v", err)
	}
	return response, recorder.Body.String()
}

func TestListPortsV1(t *testing.T) {
	h := newHostingV1Harness(t, HostingOptions{Domain: hostingTestDomain})
	private := h.host(t, `{"port":3000,"title":"App preview"}`)
	public := h.host(t, `{"port":3001,"public":true,"localhost":true}`)
	h.host(t, `{"port":3002}`)
	if recorder := h.hide(t, "3002"); recorder.Code != http.StatusOK {
		t.Fatalf("hide: status = %d", recorder.Code)
	}
	// 3001 was hosted first: the list is oldest first, not by port.
	row := h.store.ports[hostingTestSandbox][3001]
	row.CreatedAt = coreFixedNow.Add(-time.Hour)
	h.store.ports[hostingTestSandbox][3001] = row

	response, _ := h.listV1(t, coreTestOwner)
	if !response.OK || response.Type != TypePortList {
		t.Fatalf("envelope = ok:%t type:%q, want ok and %q", response.OK, response.Type, TypePortList)
	}
	if len(response.Ports) != 2 {
		t.Fatalf("ports = %+v, want 3001 and 3000 (the hidden 3002 left out)", response.Ports)
	}
	first, second := response.Ports[0], response.Ports[1]
	if first.Port != 3001 || second.Port != 3000 {
		t.Fatalf("order = %d, %d, want 3001 then 3000 (oldest first)", first.Port, second.Port)
	}
	// The protected port's URL is the one POST /host answered, token included.
	if second.URL != private.URL || hostingToken(t, second.URL) == "" {
		t.Errorf("protected url = %q, want the host answer's %q with its token", second.URL, private.URL)
	}
	if !second.IsProtected || second.Access != "private" || second.Localhost {
		t.Errorf("protected entry = protected:%t access:%q localhost:%t", second.IsProtected, second.Access, second.Localhost)
	}
	if second.Title == nil || *second.Title != "App preview" {
		t.Errorf("title = %v, want App preview", second.Title)
	}
	if !second.CreatedAt.Equal(coreFixedNow) {
		t.Errorf("createdAt = %v, want %v", second.CreatedAt, coreFixedNow)
	}
	if first.URL != public.URL || first.IsProtected || first.Access != "public" || !first.Localhost {
		t.Errorf("public entry = url:%q protected:%t access:%q localhost:%t", first.URL, first.IsProtected, first.Access, first.Localhost)
	}
	if first.Title != nil {
		t.Errorf("a port without a title has title %q, want null", *first.Title)
	}
	if !first.CreatedAt.Equal(coreFixedNow.Add(-time.Hour)) {
		t.Errorf("createdAt = %v, want the earlier time", first.CreatedAt)
	}
	// The extension list keeps its own, token-free shape.
	if ext, _ := h.list(t); len(ext.Hosts) != 2 || hostingToken(t, ext.Hosts[0].URL) != "" {
		t.Errorf("extension list changed: %+v", ext.Hosts)
	}
}

// TestListPortsV1Empty: no ports, and a server without an edge domain, answer
// an empty array (never null), and assign no subdomain.
func TestListPortsV1Empty(t *testing.T) {
	for _, tt := range []struct {
		name    string
		options HostingOptions
	}{
		{"nothing hosted", HostingOptions{Domain: hostingTestDomain}},
		{"no edge domain", HostingOptions{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHostingV1Harness(t, tt.options)
			sandbox := h.store.sandboxes[hostingTestSandbox]
			sandbox.Subdomain = nil
			h.store.sandboxes[hostingTestSandbox] = sandbox
			_, raw := h.listV1(t, coreTestOwner)
			var body map[string]any
			if err := json.Unmarshal([]byte(raw), &body); err != nil {
				t.Fatal(err)
			}
			if ports, ok := body["ports"].([]any); !ok || len(ports) != 0 {
				t.Fatalf("ports = %v, want an empty array", body["ports"])
			}
			if h.store.sandboxes[hostingTestSandbox].Subdomain != nil {
				t.Error("listing assigned a subdomain")
			}
		})
	}
}

func TestPortsV1ForeignAndMissingSandbox(t *testing.T) {
	h := newHostingV1Harness(t, HostingOptions{Domain: hostingTestDomain})
	h.host(t, `{"port":3000}`)
	stranger := uuid.NewV7()
	missing := "/api/v1/sandboxes/bx_77777777/ports"
	tests := []struct {
		name      string
		operation string
		method    string
		target    string
		owner     uuid.UUID
	}{
		{"list, another account", "listHostedPorts", http.MethodGet, hostingV1Prefix, stranger},
		{"list, no such sandbox", "listHostedPorts", http.MethodGet, missing, coreTestOwner},
		{"delete, another account", "unhostPort", http.MethodDelete, hostingV1Prefix + "/3000", stranger},
		{"delete, no such sandbox", "unhostPort", http.MethodDelete, missing + "/3000", coreTestOwner},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := h.do(t, tt.operation, tt.method, tt.target, "", tt.owner)
			coreAssertError(t, recorder, http.StatusNotFound, apierr.CodeNotFound)
		})
	}
	// The other account's delete changed nothing.
	if row := h.store.ports[hostingTestSandbox][3000]; row.Hidden {
		t.Fatal("another account's DELETE hid the port")
	}
}

func TestUnhostPortV1(t *testing.T) {
	h := newHostingV1Harness(t, HostingOptions{Domain: hostingTestDomain})
	hosted := h.host(t, `{"port":3000}`)

	recorder := h.do(t, "unhostPort", http.MethodDelete, hostingV1Prefix+"/3000", "", coreTestOwner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("delete: status = %d, want 200 (%s)", recorder.Code, recorder.Body)
	}
	var response PortUnhostedResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if !response.OK || response.Type != TypePortUnhosted || !response.Success || response.Port != 3000 {
		t.Fatalf("answer = %+v, want ok port.unhosted success port 3000", response)
	}
	if listed, _ := h.listV1(t, coreTestOwner); len(listed.Ports) != 0 {
		t.Errorf("the unhosted port is still listed: %+v", listed.Ports)
	}
	// Hosting it again gives the same URL and token, as the extension's hide.
	if again := h.host(t, `{"port":3000}`); again.URL != hosted.URL {
		t.Error("hosting an unhosted port again changed its URL")
	}

	errorCases := []struct {
		name     string
		port     string
		status   int
		wantCode string
	}{
		{"never hosted", "3999", http.StatusNotFound, apierr.CodePortNotHosted},
		{"zero", "0", http.StatusBadRequest, apierr.CodeInvalidPort},
		{"too big", "65536", http.StatusBadRequest, apierr.CodeInvalidPort},
		{"not a number", "web", http.StatusBadRequest, apierr.CodeInvalidPort},
		{"signed", "+3000", http.StatusBadRequest, apierr.CodeInvalidPort},
	}
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			recorder := h.do(t, "unhostPort", http.MethodDelete, hostingV1Prefix+"/"+tt.port, "", coreTestOwner)
			coreAssertError(t, recorder, tt.status, tt.wantCode)
		})
	}
}

// TestUnhostPortV1NeedsNoEdgeDomain: taking a port down is a control-plane
// write; a server without an edge domain still does it.
func TestUnhostPortV1NeedsNoEdgeDomain(t *testing.T) {
	h := newHostingV1Harness(t, HostingOptions{})
	h.store.ports[hostingTestSandbox] = map[int]db.HostedPort{3000: {Port: 3000, CreatedAt: coreFixedNow}}
	recorder := h.do(t, "unhostPort", http.MethodDelete, hostingV1Prefix+"/3000", "", coreTestOwner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("delete without an edge domain: status = %d, want 200 (%s)", recorder.Code, recorder.Body)
	}
	if !h.store.ports[hostingTestSandbox][3000].Hidden {
		t.Error("the port is still routed")
	}
}

func TestListPortsV1StoreFailure(t *testing.T) {
	h := newHostingV1Harness(t, HostingOptions{Domain: hostingTestDomain})
	h.store.listErr = errors.New("read failed near secret-detail")
	recorder := h.do(t, "listHostedPorts", http.MethodGet, hostingV1Prefix, "", coreTestOwner)
	coreAssertError(t, recorder, http.StatusInternalServerError, apierr.CodeInternal)
	if strings.Contains(recorder.Body.String(), "secret-detail") {
		t.Errorf("the store error leaked into the answer: %s", recorder.Body)
	}
}
