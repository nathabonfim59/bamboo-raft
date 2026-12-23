package api

// Handler tests of the raw port routes over an in-memory store and a fake
// node. The row rules (order, the cap, boot fencing) belong to the database
// and are tested against PostgreSQL in internal/db.

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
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
	rawPortTestSandbox = "bx_23456789"
	rawPortTestNodeID  = "node-a"
	rawPortTestPath    = "/api/bbraft/sandboxes/" + rawPortTestSandbox + "/ports"
)

type rawPortTestKey struct {
	port     int
	protocol string
}

// rawPortFakeStore keeps one sandbox and its raw ports in memory.
type rawPortFakeStore struct {
	sandbox    db.Sandbox
	hasFeature bool
	ports      map[rawPortTestKey]db.RawPort
	// setErr is returned by SetRawPortPublished instead of writing.
	setErr  error
	listErr error
	// onOpen runs before OpenRawPort writes, as a concurrent writer would.
	onOpen func()
}

func (s *rawPortFakeStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	if id != s.sandbox.ID || owner != s.sandbox.OwnerID {
		return db.Sandbox{}, db.ErrNotFound
	}
	return s.sandbox, nil
}

func (s *rawPortFakeStore) NodeHasFeature(_ context.Context, nodeID, feature string) (bool, error) {
	return s.hasFeature && nodeID == rawPortTestNodeID && feature == db.FeatureRawPorts, nil
}

func (s *rawPortFakeStore) OpenRawPort(_ context.Context, _ uuid.UUID, _ string, port int, protocol string) (db.RawPort, bool, error) {
	if s.onOpen != nil {
		s.onOpen()
	}
	key := rawPortTestKey{port, protocol}
	if row, ok := s.ports[key]; ok {
		return row, false, nil
	}
	if len(s.ports) >= db.MaxRawPorts {
		return db.RawPort{}, false, db.ErrTooManyRawPorts
	}
	row := db.RawPort{GuestPort: port, Protocol: protocol}
	s.ports[key] = row
	return row, true, nil
}

func (s *rawPortFakeStore) RawPorts(context.Context, uuid.UUID, string) ([]db.RawPort, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return slices.SortedFunc(maps.Values(s.ports), func(a, b db.RawPort) int {
		return cmp.Or(cmp.Compare(a.GuestPort, b.GuestPort), cmp.Compare(a.Protocol, b.Protocol))
	}), nil
}

func (s *rawPortFakeStore) CloseRawPort(_ context.Context, _ uuid.UUID, _ string, port int, protocol string) error {
	delete(s.ports, rawPortTestKey{port, protocol})
	return nil
}

func (s *rawPortFakeStore) DiscardRawPort(_ context.Context, _ uuid.UUID, _ string, port int, protocol string) error {
	key := rawPortTestKey{port, protocol}
	if !s.ports[key].Published() {
		delete(s.ports, key)
	}
	return nil
}

func (s *rawPortFakeStore) SetRawPortPublished(_ context.Context, p db.RawPortPublication) (db.RawPort, error) {
	if s.setErr != nil {
		return db.RawPort{}, s.setErr
	}
	if p.NodeID != *s.sandbox.NodeID || p.Generation != s.sandbox.LifecycleGeneration {
		return db.RawPort{}, db.ErrRawPortStale
	}
	key := rawPortTestKey{p.GuestPort, p.Protocol}
	row, ok := s.ports[key]
	if !ok {
		return db.RawPort{}, db.ErrRawPortNotFound
	}
	row.Host, row.HostPort = new(p.Host), new(p.HostPort)
	s.ports[key] = row
	return row, nil
}

// rawPortTestNode is a node client over a fake node, counting the raw port
// calls. publishErr and unpublishErr replace the node's answer.
type rawPortTestNode struct {
	nodev1.NodeClient // the other methods are not used
	fake              *nodefake.Node

	publishes, unpublishes   int
	publishErr, unpublishErr error
}

func (n *rawPortTestNode) PublishPort(ctx context.Context, req *nodev1.PublishPortRequest, _ ...grpc.CallOption) (*nodev1.PublishedPort, error) {
	n.publishes++
	if n.publishErr != nil {
		return nil, n.publishErr
	}
	return n.fake.PublishPort(ctx, req)
}

func (n *rawPortTestNode) UnpublishPort(ctx context.Context, req *nodev1.UnpublishPortRequest, _ ...grpc.CallOption) (*nodev1.UnpublishPortResponse, error) {
	n.unpublishes++
	if n.unpublishErr != nil {
		return nil, n.unpublishErr
	}
	return n.fake.UnpublishPort(ctx, req)
}

type rawPortHarness struct {
	store *rawPortFakeStore
	node  *rawPortTestNode
	mux   *http.ServeMux
	ext   *compat.Validator
}

// newRawPortHarness serves the routes for one READY sandbox on a fake node.
func newRawPortHarness(t *testing.T) *rawPortHarness {
	t.Helper()
	fake := nodefake.New(rawPortTestNodeID, t.TempDir())
	if _, err := fake.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: rawPortTestSandbox,
		Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatalf("create fake VM: %v", err)
	}
	t.Cleanup(func() {
		_, _ = fake.DeleteVM(context.WithoutCancel(t.Context()), &nodev1.DeleteVMRequest{SandboxId: rawPortTestSandbox})
	})
	store := &rawPortFakeStore{
		sandbox: db.Sandbox{
			ID: rawPortTestSandbox, OwnerID: coreTestOwner,
			State: db.StateReady, NodeID: new(rawPortTestNodeID),
		},
		hasFeature: true,
		ports:      map[rawPortTestKey]db.RawPort{},
	}
	node := &rawPortTestNode{fake: fake}
	handlers, err := NewRawPortHandlers(RawPortOptions{
		Store: store,
		Clients: func(string) (nodev1.NodeClient, func() error, error) {
			return node, func() error { return nil }, nil
		},
	})
	if err != nil {
		t.Fatalf("NewRawPortHandlers: %v", err)
	}
	mux := http.NewServeMux()
	RegisterRawPorts(mux, handlers)
	return &rawPortHarness{
		store: store, node: node, mux: mux,
		ext: compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml")),
	}
}

// do serves one request and validates the answer against the extension
// document.
func (h *rawPortHarness) do(t *testing.T, operation, method, target, body string, owner uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, coreTestRequest(method, target, reader, owner))
	if err := h.ext.Response(operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("compat: %v", err)
	}
	return recorder
}

func (h *rawPortHarness) open(t *testing.T, body string) RawPort {
	t.Helper()
	recorder := h.do(t, "bbraftOpenRawPort", http.MethodPost, rawPortTestPath, body, coreTestOwner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("open %s: status = %d: %s", body, recorder.Code, recorder.Body)
	}
	var response RawPortResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode open response: %v", err)
	}
	if response.Type != TypePortPublished || response.SandboxID != rawPortTestSandbox {
		t.Fatalf("open envelope: %s", recorder.Body)
	}
	return response.Port
}

func (h *rawPortHarness) list(t *testing.T) []RawPort {
	t.Helper()
	recorder := h.do(t, "bbraftListRawPorts", http.MethodGet, rawPortTestPath, "", coreTestOwner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("list: status = %d: %s", recorder.Code, recorder.Body)
	}
	var response RawPortListResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode list response: %v", err)
	}
	return response.Ports
}

func (h *rawPortHarness) close(t *testing.T, target string) *httptest.ResponseRecorder {
	t.Helper()
	return h.do(t, "bbraftCloseRawPort", http.MethodDelete, rawPortTestPath+"/"+target, "", coreTestOwner)
}

// published returns the fake node's current publications.
func (h *rawPortHarness) published(t *testing.T) []*nodev1.PublishedPort {
	t.Helper()
	vm, err := h.node.fake.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: rawPortTestSandbox})
	if err != nil {
		t.Fatalf("GetVM: %v", err)
	}
	return vm.GetPublishedPorts()
}

// rawPortWantError checks an error envelope's status and code.
func rawPortWantError(t *testing.T, recorder *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var envelope struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if recorder.Code != status || envelope.Code != code {
		t.Errorf("answer = %d %q, want %d %q", recorder.Code, envelope.Code, status, code)
	}
}

func TestRawPortOpenPublishesAndLists(t *testing.T) {
	h := newRawPortHarness(t)

	port := h.open(t, `{"port":5432}`)
	if port.Port != 5432 || port.Protocol != "tcp" || !port.Published ||
		port.Host == nil || *port.Host != nodefake.IngressHost || port.HostPort == nil {
		t.Fatalf("published port: %+v", port)
	}
	if h.node.publishes != 1 || len(h.published(t)) != 1 {
		t.Fatalf("publish calls = %d, publications = %d, want 1 and 1", h.node.publishes, len(h.published(t)))
	}
	again := h.open(t, `{"port":5432,"protocol":"tcp"}`)
	if again.HostPort == nil || *again.HostPort != *port.HostPort {
		t.Errorf("opening again moved the port: %+v", again)
	}
	h.open(t, `{"port":53,"protocol":"udp"}`)

	ports := h.list(t)
	if len(ports) != 2 || ports[0].Port != 53 || ports[0].Protocol != "udp" || ports[1].Port != 5432 ||
		!ports[0].Published || !ports[1].Published {
		t.Fatalf("list: %+v", ports)
	}
}

func TestRawPortCloseUnpublishesAndIsIdempotent(t *testing.T) {
	h := newRawPortHarness(t)
	h.open(t, `{"port":5432}`)

	for range 2 {
		recorder := h.close(t, "tcp/5432")
		var response RawPortClosedResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if recorder.Code != http.StatusOK || response.Type != TypePortClosed ||
			response.Port != 5432 || response.Protocol != "tcp" {
			t.Fatalf("close: %d %s", recorder.Code, recorder.Body)
		}
	}
	// The second call reaches the node too: it is how a failed unpublish is
	// retried.
	if h.node.unpublishes != 2 || len(h.published(t)) != 0 || len(h.list(t)) != 0 {
		t.Fatalf("unpublish calls = %d, publications = %d", h.node.unpublishes, len(h.published(t)))
	}
}

func TestRawPortStoredWhileNotRunning(t *testing.T) {
	for _, state := range []db.SandboxState{db.StateProvisioning, db.StateArchiving, db.StateArchived, db.StateError} {
		t.Run(string(state), func(t *testing.T) {
			h := newRawPortHarness(t)
			h.store.sandbox.State = state
			// The machine's abilities do not matter until it runs.
			h.store.hasFeature = false

			port := h.open(t, `{"port":80}`)
			if port.Published || port.Host != nil || port.HostPort != nil {
				t.Errorf("port: %+v", port)
			}
			if recorder := h.close(t, "tcp/80"); recorder.Code != http.StatusOK {
				t.Errorf("close: %d", recorder.Code)
			}
			if h.node.publishes+h.node.unpublishes != 0 {
				t.Errorf("the node was called: %d publishes, %d unpublishes", h.node.publishes, h.node.unpublishes)
			}
		})
	}
}

func TestRawPortRefusals(t *testing.T) {
	stranger := uuid.NewV7()
	tests := []struct {
		name      string
		operation string
		method    string
		target    string
		body      string
		owner     uuid.UUID
		status    int
		code      string
	}{
		{name: "no body", body: "", status: 400, code: apierr.CodeInvalidJSON},
		{name: "not an object", body: `[80]`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "unknown member", body: `{"port":80,"public":true}`, status: 400, code: apierr.CodeInvalidJSON},
		{name: "no port", body: `{}`, status: 400, code: apierr.CodeInvalidPort},
		{name: "port zero", body: `{"port":0}`, status: 400, code: apierr.CodeInvalidPort},
		{name: "port too large", body: `{"port":65536}`, status: 400, code: apierr.CodeInvalidPort},
		{name: "port string", body: `{"port":"80"}`, status: 400, code: apierr.CodeInvalidPort},
		{name: "port fraction", body: `{"port":80.5}`, status: 400, code: apierr.CodeInvalidPort},
		{name: "protocol unknown", body: `{"port":80,"protocol":"sctp"}`, status: 400, code: apierr.CodeInvalidProtocol},
		{name: "protocol empty", body: `{"port":80,"protocol":""}`, status: 400, code: apierr.CodeInvalidProtocol},
		{name: "protocol null", body: `{"port":80,"protocol":null}`, status: 400, code: apierr.CodeInvalidProtocol},
		{name: "protocol number", body: `{"port":80,"protocol":6}`, status: 400, code: apierr.CodeInvalidProtocol},
		{name: "foreign open", body: `{"port":80}`, owner: stranger, status: 404, code: apierr.CodeNotFound},
		{name: "foreign list", operation: "bbraftListRawPorts", method: http.MethodGet, owner: stranger, status: 404, code: apierr.CodeNotFound},
		{name: "foreign close", operation: "bbraftCloseRawPort", method: http.MethodDelete, target: "/tcp/80", owner: stranger, status: 404, code: apierr.CodeNotFound},
		{name: "close bad protocol", operation: "bbraftCloseRawPort", method: http.MethodDelete, target: "/sctp/80", status: 400, code: apierr.CodeInvalidProtocol},
		{name: "close bad port", operation: "bbraftCloseRawPort", method: http.MethodDelete, target: "/tcp/0", status: 400, code: apierr.CodeInvalidPort},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newRawPortHarness(t)
			recorder := h.do(t,
				cmp.Or(test.operation, "bbraftOpenRawPort"), cmp.Or(test.method, http.MethodPost),
				rawPortTestPath+test.target, test.body, cmp.Or(test.owner, coreTestOwner))
			rawPortWantError(t, recorder, test.status, test.code)
			if len(h.store.ports) != 0 || h.node.publishes+h.node.unpublishes != 0 {
				t.Error("a refused request changed something")
			}
		})
	}
}

func TestRawPortCapRefusesThe33rd(t *testing.T) {
	h := newRawPortHarness(t)
	for port := 1; port <= db.MaxRawPorts; port++ {
		h.open(t, `{"port":`+strconv.Itoa(port)+`}`)
	}
	recorder := h.do(t, "bbraftOpenRawPort", http.MethodPost, rawPortTestPath, `{"port":33}`, coreTestOwner)
	rawPortWantError(t, recorder, http.StatusBadRequest, apierr.CodeTooManyPorts)
	h.open(t, `{"port":1}`) // an open port is not one more
}

func TestRawPortNodeWithoutRawPorts(t *testing.T) {
	h := newRawPortHarness(t)
	h.store.hasFeature = false
	recorder := h.do(t, "bbraftOpenRawPort", http.MethodPost, rawPortTestPath, `{"port":80}`, coreTestOwner)
	rawPortWantError(t, recorder, http.StatusConflict, apierr.CodeRawPortsUnavailable)
	if len(h.store.ports) != 0 || h.node.publishes != 0 {
		t.Errorf("rows = %d, publish calls = %d, want none", len(h.store.ports), h.node.publishes)
	}
}

func TestRawPortPublishFailures(t *testing.T) {
	tests := []struct {
		code   codes.Code
		status int
		want   string
	}{
		{codes.Unimplemented, 409, apierr.CodeRawPortsUnavailable},
		{codes.ResourceExhausted, 503, apierr.CodeOutOfCapacity},
		{codes.Unavailable, 502, apierr.CodeSandboxDirectFailed},
		{codes.Internal, 502, apierr.CodeSandboxDirectFailed},
	}
	for _, test := range tests {
		t.Run(test.code.String(), func(t *testing.T) {
			h := newRawPortHarness(t)
			h.open(t, `{"port":22}`)
			h.node.publishErr = status.Error(test.code, "node text")

			recorder := h.do(t, "bbraftOpenRawPort", http.MethodPost, rawPortTestPath, `{"port":80}`, coreTestOwner)
			rawPortWantError(t, recorder, test.status, test.want)
			if strings.Contains(recorder.Body.String(), "node text") {
				t.Error("the node's error text reached the client")
			}
			if ports := h.list(t); len(ports) != 1 || ports[0].Port != 22 {
				t.Errorf("a failed open kept its new port: %+v", ports)
			}

			// A port that was already open stays.
			recorder = h.do(t, "bbraftOpenRawPort", http.MethodPost, rawPortTestPath, `{"port":22}`, coreTestOwner)
			rawPortWantError(t, recorder, test.status, test.want)
			if ports := h.list(t); len(ports) != 1 || !ports[0].Published {
				t.Errorf("a failed re-open changed the existing port: %+v", ports)
			}
		})
	}
}

// A machine that stopped between the read and the call is not an error: the
// port is stored for the next boot.
func TestRawPortOpenRacingAStop(t *testing.T) {
	tests := []struct {
		name       string
		publishErr error
		setErr     error
	}{
		{name: "node says not ready", publishErr: status.Error(codes.FailedPrecondition, "stopped")},
		{name: "node lost the VM", publishErr: status.Error(codes.NotFound, "gone")},
		{name: "stale write refused", setErr: db.ErrRawPortStale},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newRawPortHarness(t)
			h.node.publishErr, h.store.setErr = test.publishErr, test.setErr
			port := h.open(t, `{"port":80}`)
			if port.Published || port.Host != nil {
				t.Errorf("port: %+v", port)
			}
			if len(h.store.ports) != 1 {
				t.Errorf("rows = %d, want 1", len(h.store.ports))
			}
		})
	}
}

// A boot that finishes between the first read and the stored port has already
// listed the ports without this one, so the request must publish it.
func TestRawPortOpenRacingABoot(t *testing.T) {
	h := newRawPortHarness(t)
	h.store.sandbox.State = db.StateProvisioning
	h.store.onOpen = func() { h.store.sandbox.State = db.StateReady }
	if port := h.open(t, `{"port":80}`); !port.Published {
		t.Errorf("port opened as the sandbox became ready is not published: %+v", port)
	}
}

func TestRawPortClosedWhilePublishingIsUnpublished(t *testing.T) {
	h := newRawPortHarness(t)
	h.store.setErr = db.ErrRawPortNotFound
	if port := h.open(t, `{"port":80}`); port.Published {
		t.Errorf("port: %+v", port)
	}
	if h.node.unpublishes != 1 || len(h.published(t)) != 0 {
		t.Errorf("unpublish calls = %d, publications = %d", h.node.unpublishes, len(h.published(t)))
	}
}

func TestRawPortCloseNodeFailures(t *testing.T) {
	tests := []struct {
		code   codes.Code
		status int
	}{
		{codes.NotFound, 200},
		{codes.FailedPrecondition, 200},
		{codes.Unimplemented, 200},
		{codes.Unavailable, 502},
		{codes.Internal, 502},
	}
	for _, test := range tests {
		t.Run(test.code.String(), func(t *testing.T) {
			h := newRawPortHarness(t)
			h.open(t, `{"port":80}`)
			h.node.unpublishErr = status.Error(test.code, "node text")
			if recorder := h.close(t, "tcp/80"); recorder.Code != test.status {
				t.Errorf("status = %d, want %d", recorder.Code, test.status)
			}
			if len(h.list(t)) != 0 {
				t.Error("the port was not removed")
			}
		})
	}
}

func TestRawPortStorageFailureIsSafe(t *testing.T) {
	h := newRawPortHarness(t)
	h.store.listErr = errors.New("driver text")
	recorder := h.do(t, "bbraftListRawPorts", http.MethodGet, rawPortTestPath, "", coreTestOwner)
	rawPortWantError(t, recorder, http.StatusInternalServerError, apierr.CodeInternal)
	if strings.Contains(recorder.Body.String(), "driver text") {
		t.Error("the storage error reached the client")
	}
}

func TestNewRawPortHandlersRequiresDependencies(t *testing.T) {
	clients := func(string) (nodev1.NodeClient, func() error, error) { return nil, nil, nil }
	for _, options := range []RawPortOptions{{Clients: clients}, {Store: &rawPortFakeStore{}}} {
		if _, err := NewRawPortHandlers(options); err == nil {
			t.Errorf("accepted %+v", options)
		}
	}
}
