package api

// The quick tunnel routes against the extension document, over an in-memory store
// and a fake node. The rules of the rows are tested in internal/db.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/quicktunnel/quicktunneltest"
)

// tunnelTestStore keeps the tunnels of one sandbox.
type tunnelTestStore struct {
	*rawPortFakeStore
	tunnels         map[int]string
	openErr, setErr error
}

func (s *tunnelTestStore) SandboxPolicy(context.Context, uuid.UUID, string, uuid.UUID, db.PolicyFeature) (db.PolicyDecision, error) {
	return db.PolicyDecision{Source: db.PolicyFromOrg}, nil
}

func (s *tunnelTestStore) OpenTunnel(_ context.Context, _ uuid.UUID, _ string, _ uuid.UUID, port int) error {
	if s.openErr == nil {
		s.tunnels[port] = ""
	}
	return s.openErr
}

func (s *tunnelTestStore) SetTunnelURL(_ context.Context, _ uuid.UUID, _ string, port int, url string) error {
	if s.setErr == nil {
		s.tunnels[port] = url
	}
	return s.setErr
}

func (s *tunnelTestStore) Tunnels(context.Context, uuid.UUID, string) (out []db.Tunnel, err error) {
	for port, url := range s.tunnels {
		out = append(out, db.Tunnel{Port: port, URL: url})
	}
	return out, nil
}

func (s *tunnelTestStore) CloseTunnel(_ context.Context, _ uuid.UUID, _ string, port int) error {
	delete(s.tunnels, port)
	return nil
}

func TestTunnelRoutes(t *testing.T) {
	const path = "/api/bbraft/sandboxes/" + rawPortTestSandbox + "/tunnels"
	ports := newRawPortHarness(t)
	store := &tunnelTestStore{rawPortFakeStore: ports.store, tunnels: map[int]string{}}
	node := quicktunneltest.Client(t, ports.node.fake)
	handlers, err := NewTunnelHandlers(TunnelOptions{
		Store:   store,
		Clients: func(string) (nodev1.NodeClient, func() error, error) { return node, nil, nil },
		Release: quicktunneltest.Release(t, quicktunneltest.Works),
	})
	if err != nil {
		t.Fatal(err)
	}
	quicktunneltest.StopAtEnd(t, node, rawPortTestSandbox, 3000)
	RegisterTunnels(ports.mux, handlers)
	want := func(operation, method, path, body string, status int, contains string) {
		t.Helper()
		recorder := httptest.NewRecorder()
		ports.mux.ServeHTTP(recorder, coreTestRequest(method, path, strings.NewReader(body), coreTestOwner))
		if err := ports.ext.Response(operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
			t.Errorf("compat: %v", err)
		}
		if recorder.Code != status || !strings.Contains(recorder.Body.String(), contains) {
			t.Errorf("%s %s %s = %d %s, want %d with %s", method, path, body, recorder.Code, recorder.Body, status, contains)
		}
	}
	const open, list, closing = "bbraftOpenTunnel", "bbraftListTunnels", "bbraftCloseTunnel"
	want(list, http.MethodGet, path, "", 200, `"tunnels":[]`)
	want(open, http.MethodPost, path, `{"port":0}`, 400, apierr.CodeInvalidPort)
	want(open, http.MethodPost, path, `[]`, 400, apierr.CodeInvalidJSON)
	want(open, http.MethodPost, path, `{"port":3000}`, 200, `"url":"https://port-3000-test.trycloudflare.com","running":true`)
	want(list, http.MethodGet, path, "", 200, `"port":3000,"url":"https://port-3000-test.trycloudflare.com","running":true`)

	// Denied while it was opened: the tunnel that runs by now is taken back.
	store.setErr = db.ErrTunnelDenied
	want(open, http.MethodPost, path, `{"port":3000}`, 403, "policy of the organization")
	store.setErr = nil
	want(list, http.MethodGet, path, "", 200, `"tunnels":[]`)
	store.tunnels[3000] = "https://port-3000-test.trycloudflare.com"
	want(list, http.MethodGet, path, "", 200, `"port":3000,"url":null,"running":false`)
	want(closing, http.MethodDelete, path+"/3000", "", 200, `"port":3000`)
	want(closing, http.MethodDelete, path+"/x", "", 400, apierr.CodeInvalidPort)

	store.openErr = db.ErrTooManyTunnels
	want(open, http.MethodPost, path, `{"port":3000}`, 400, apierr.CodeTooManyPorts)
	store.sandbox.State = db.StateArchived
	want(open, http.MethodPost, path, `{"port":3000}`, 409, apierr.CodeSandboxNotReady)
	want(closing, http.MethodDelete, path+"/3000", "", 409, apierr.CodeSandboxNotReady)
	want(list, http.MethodGet, path, "", 200, `"tunnels":[]`)
	store.sandbox.ID = "bx_other234"
	want(open, http.MethodPost, path, `{"port":3000}`, 404, apierr.CodeNotFound)
}
