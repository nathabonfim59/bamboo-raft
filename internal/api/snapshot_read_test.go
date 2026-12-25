package api_test

// The snapshot reads over a scripted node: what the handlers do with a stream
// that breaks, a node that is full or gone, a Range, a limit, and with signed
// URLs. A real HTTP server carries the answers, so a cut one is cut on the wire.
// The way through the server's roles to a fake node is in internal/server.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	m4aOwner      = "018f4b1c-7e2d-7a3b-9c4d-0000000000a1"
	m4aOtherOwner = "018f4b1c-7e2d-7a3b-9c4d-0000000000a2"
	m4aSnapshotID = "018f4b1c-7e2d-7a3b-9c4d-000000000123"
	m4aChainID    = "018f4b1c-7e2d-7a3b-9c4d-000000000456"
	m4aSandboxID  = "bx_23456789"
	m4aManifest   = "manifests/018f4b1c-7e2d-7a3b-9c4d-000000000456/2.json.zst"
	m4aImage      = "m4a-image"
	// m4aSignature marks every signed URL of m4aSigner.
	m4aSignature = "X-Amz-Signature=m4a-planted-signature"
	// m4aWait bounds what a test waits for.
	m4aWait = 10 * time.Second
	// m4aRequestLimit bounds one request. It is longer than m4aWait, so that a
	// request left open on purpose outlives the wait for what it holds up.
	m4aRequestLimit = 3 * m4aWait
)

// m4aStore holds one snapshot of m4aOwner.
type m4aStore struct {
	gen         db.Generation
	sandboxGone bool
}

func (s *m4aStore) ForkGeneration(_ context.Context, owner, id uuid.UUID) (db.Generation, error) {
	if owner != s.gen.OwnerID || id != s.gen.ID {
		return db.Generation{}, db.ErrNotFound
	}
	return s.gen, nil
}

func (s *m4aStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	if s.sandboxGone || owner != s.gen.OwnerID || id != s.gen.SandboxID {
		return db.Sandbox{}, db.ErrNotFound
	}
	return db.Sandbox{ID: id, OwnerID: owner}, nil
}

// m4aPlacer answers the nodes that are not excluded, or err.
type m4aPlacer struct {
	nodes []string
	err   error
}

func (p *m4aPlacer) InspectorNodes(_ context.Context, req scheduler.InspectorRequest) ([]scheduler.Candidate, error) {
	if p.err != nil {
		return nil, p.err
	}
	var out []scheduler.Candidate
	for _, id := range p.nodes {
		if !slices.Contains(req.Exclude, id) {
			out = append(out, scheduler.Candidate{Node: db.Node{ID: id}})
		}
	}
	if len(out) == 0 {
		return nil, scheduler.ErrNoCapacity
	}
	return out, nil
}

// m4aStream is a scripted server stream: its messages, then err (nil is a clean
// end). With hold it first waits there until hold is closed.
type m4aStream[T any] struct {
	grpc.ClientStream
	ctx      context.Context
	messages []*T
	err      error
	hold     <-chan struct{}
}

func (s *m4aStream[T]) Recv() (*T, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if len(s.messages) > 0 {
		message := s.messages[0]
		s.messages = s.messages[1:]
		return message, nil
	}
	if s.hold != nil {
		select {
		case <-s.hold:
		case <-s.ctx.Done():
			return nil, status.FromContextError(s.ctx.Err()).Err()
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return nil, io.EOF
}

// m4aOpen is one OpenInspector a node got.
type m4aOpen struct{ node, id string }

// m4aNodes are scripted nodes behind one client factory.
type m4aNodes struct {
	// openErr answers the n-th OpenInspector (from 1) of all nodes.
	openErr func(n int, node string) error
	// tree and read answer the streams. Their first result is what the stream
	// sends, the second how it ends.
	tree func(n int) ([]*nodev1.InspectTreeResponse, error)
	read func(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error)
	hold <-chan struct{} // streams wait at their end until it is closed; nil: they do not

	mu    sync.Mutex
	opens []m4aOpen
	trees int
	reads []*nodev1.InspectReadRequest
}

func (n *m4aNodes) client(node string) (nodev1.NodeClient, func() error, error) {
	return &m4aNodeClient{nodes: n, node: node}, func() error { return nil }, nil
}

func (n *m4aNodes) opened() []m4aOpen {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.opens)
}

type m4aNodeClient struct {
	nodev1.NodeClient
	nodes *m4aNodes
	node  string
}

func (c *m4aNodeClient) OpenInspector(_ context.Context, req *nodev1.OpenInspectorRequest, _ ...grpc.CallOption) (*nodev1.Inspector, error) {
	c.nodes.mu.Lock()
	c.nodes.opens = append(c.nodes.opens, m4aOpen{c.node, req.GetInspectorId()})
	n := len(c.nodes.opens)
	c.nodes.mu.Unlock()
	if c.nodes.openErr != nil {
		if err := c.nodes.openErr(n, c.node); err != nil {
			return nil, err
		}
	}
	return &nodev1.Inspector{InspectorId: req.GetInspectorId(), ManifestKey: req.GetManifestKey(), Image: m4aImage}, nil
}

func (c *m4aNodeClient) InspectTree(ctx context.Context, _ *nodev1.InspectTreeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.InspectTreeResponse], error) {
	c.nodes.mu.Lock()
	c.nodes.trees++
	n := c.nodes.trees
	c.nodes.mu.Unlock()
	messages, err := c.nodes.tree(n)
	return &m4aStream[nodev1.InspectTreeResponse]{ctx: ctx, messages: messages, err: err, hold: c.nodes.hold}, nil
}

func (c *m4aNodeClient) InspectRead(ctx context.Context, req *nodev1.InspectReadRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.InspectReadResponse], error) {
	c.nodes.mu.Lock()
	c.nodes.reads = append(c.nodes.reads, req)
	c.nodes.mu.Unlock()
	messages, err := c.nodes.read(req)
	return &m4aStream[nodev1.InspectReadResponse]{ctx: ctx, messages: messages, err: err, hold: c.nodes.hold}, nil
}

// m4aSigner is a memstore that signs, counts what it signed, and fails from the
// failAt-th URL on (0: never).
type m4aSigner struct {
	*memstore.Store
	failAt int

	mu     sync.Mutex
	signed []string
}

func (s *m4aSigner) Presign(_ context.Context, method, key string, expires time.Duration) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.signed = append(s.signed, key)
	signed := fmt.Sprintf("https://store.example/m4a-bucket/%s?method=%s&expires=%d&%s", key, method, int(expires.Seconds()), m4aSignature)
	if s.failAt > 0 && len(s.signed) >= s.failAt {
		return "", errors.New("cannot sign " + signed)
	}
	return signed, nil
}

func (s *m4aSigner) calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.signed)
}

// m4aAPI is a server with the three routes.
type m4aAPI struct {
	t     *testing.T
	v1    *compat.Validator
	store *m4aStore
	nodes *m4aNodes
	logs  *m4aLog
	url   string
	mux   *http.ServeMux
}

// m4aLog is a log that handlers may still write to while a test reads it.
type m4aLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *m4aLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *m4aLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// m4aOptions changes the handlers' options of a test.
type m4aOptions func(*api.SnapshotReadOptions)

func newM4aAPI(t *testing.T, nodes *m4aNodes, tweaks ...m4aOptions) *m4aAPI {
	t.Helper()
	cut := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	e := &m4aAPI{
		t: t, v1: compat.Load(t), nodes: nodes, logs: &m4aLog{},
		store: &m4aStore{gen: db.Generation{
			ID: uuid.MustParse(m4aSnapshotID), OwnerID: uuid.MustParse(m4aOwner), SandboxID: m4aSandboxID,
			ChainID: uuid.MustParse(m4aChainID), Number: 2, Status: db.GenerationCompleted,
			ManifestKey: m4aManifest, NodeID: "node-a", Image: m4aImage, CutAt: &cut, CompletedAt: &cut,
		}},
	}
	options := api.SnapshotReadOptions{
		Store: e.store, Nodes: &m4aPlacer{nodes: []string{"node-a", "node-b"}}, Clients: nodes.client,
		Logger: slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	for _, tweak := range tweaks {
		tweak(&options)
	}
	handlers, err := api.NewSnapshotReadHandlers(options)
	if err != nil {
		t.Fatal(err)
	}
	e.mux = http.NewServeMux()
	api.RegisterSnapshotReads(e.mux, handlers)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		owner := r.Header.Get("X-M4a-Owner")
		if owner == "" {
			owner = m4aOwner
		}
		e.mux.ServeHTTP(w, r.WithContext(auth.WithIdentity(r.Context(), auth.Identity{Owner: owner, KeyID: "key_m4a"})))
	}))
	server.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	server.Start()
	t.Cleanup(server.Close)
	e.url = server.URL
	return e
}

// m4aAnswer is an answer read to its end. cut is the error of its body, or of the
// request when the connection ended before any answer (status 0).
type m4aAnswer struct {
	status int
	header http.Header
	body   []byte
	cut    error
}

// errM4aLate is why the context of a request over m4aRequestLimit ended.
var errM4aLate = errors.New("m4a: the request is late")

// limited is the context of one request, and the function that says it is
// finished. A request that is not finished in time is ended and fails the test
// with a text of its own: a cut answer alone could be what the test wants to see.
func (e *m4aAPI) limited(route string) (context.Context, context.CancelFunc) {
	ctx, finished := context.WithTimeoutCause(e.t.Context(), m4aRequestLimit, errM4aLate)
	e.t.Cleanup(func() {
		if errors.Is(context.Cause(ctx), errM4aLate) {
			e.t.Errorf("GET %s: request did not finish within %v", route, m4aRequestLimit)
		}
		finished()
	})
	return ctx, finished
}

// m4aBody is an answer's body whose Close finishes the request.
type m4aBody struct {
	io.ReadCloser
	finished context.CancelFunc
}

func (b m4aBody) Close() error {
	defer b.finished()
	return b.ReadCloser.Close()
}

// send sends a GET of a snapshot route. Closing the body finishes the request.
func (e *m4aAPI) send(route string, headers map[string]string) (*http.Response, error) {
	e.t.Helper()
	ctx, finished := e.limited(route)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, e.url+"/api/v1/snapshots/"+m4aSnapshotID+route, nil)
	if err != nil {
		e.t.Fatal(err)
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		finished()
		return nil, err
	}
	response.Body = m4aBody{response.Body, finished}
	e.t.Cleanup(func() { response.Body.Close() })
	return response, nil
}

// open is send for a request that must get an answer.
func (e *m4aAPI) open(route string, headers map[string]string) *http.Response {
	e.t.Helper()
	response, err := e.send(route, headers)
	if err != nil {
		e.t.Fatalf("GET %s: %v", route, err)
	}
	return response
}

func (e *m4aAPI) get(route string, headers map[string]string) m4aAnswer {
	e.t.Helper()
	response, err := e.send(route, headers)
	if err != nil {
		return m4aAnswer{cut: err}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	return m4aAnswer{response.StatusCode, response.Header, body, err}
}

// check validates an answer against the v1 document.
func (e *m4aAPI) check(operation string, a m4aAnswer) {
	e.t.Helper()
	if err := e.v1.Response(operation, a.status, a.header, a.body); err != nil {
		e.t.Errorf("%s: %v (body %.300s)", operation, err, a.body)
	}
}

// m4aCode is the code and details of an error answer.
func m4aCode(t *testing.T, a m4aAnswer) (string, map[string]any) {
	t.Helper()
	var envelope struct {
		Error struct {
			Code    string         `json:"code"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(a.body, &envelope); err != nil {
		t.Fatalf("status %d: the body is no error envelope: %.300s", a.status, a.body)
	}
	return envelope.Error.Code, envelope.Error.Details
}

func m4aEntry(path string, kind nodev1.EntryKind, size uint64) *nodev1.InspectTreeResponse {
	return &nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Entry{Entry: &nodev1.InspectEntry{Path: path, Kind: kind, Size: size}}}
}

func m4aSummary(files, total uint64) *nodev1.InspectTreeResponse {
	return &nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Summary{
		Summary: &nodev1.InspectSummary{FileCount: files, TotalBytes: total},
	}}
}

func m4aHeader(path string, kind nodev1.FileType, files, total uint64) *nodev1.InspectReadResponse {
	return &nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Header{Header: &nodev1.InspectReadHeader{
		Info:      &nodev1.FileInfo{Path: path, Name: "x", Type: kind, Size: int64(total)},
		FileCount: files, TotalBytes: total, SkippedBase: 7,
	}}}
}

func m4aData(data string) *nodev1.InspectReadResponse {
	return &nodev1.InspectReadResponse{Part: &nodev1.InspectReadResponse_Data{Data: []byte(data)}}
}

// m4aDigits serves the ten bytes "0123456789" at every path.
func m4aDigits(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
	const digits = "0123456789"
	data := digits[req.GetOffset():]
	if n := req.GetLength(); n > 0 && n < uint64(len(data)) {
		data = data[:n]
	}
	return []*nodev1.InspectReadResponse{
		m4aHeader(req.GetPath(), nodev1.FileType_FILE_TYPE_REGULAR, 1, 10), m4aData(data),
	}, nil
}

// m4aInspectErr is a node's inspector error with its reason.
func m4aInspectErr(t *testing.T, code codes.Code, reason nodev1.InspectReason) error {
	t.Helper()
	st, err := status.New(code, "PLANTED-NODE-TEXT").WithDetails(&nodev1.InspectError{Reason: reason})
	if err != nil {
		t.Fatal(err)
	}
	return st.Err()
}

// TestM4aTree: the folders are made from the paths, each right before the first
// thing under it, and what is under /home/user is relative to it.
func TestM4aTree(t *testing.T) {
	const file, link = nodev1.EntryKind_ENTRY_KIND_FILE, nodev1.EntryKind_ENTRY_KIND_SYMLINK
	e := newM4aAPI(t, &m4aNodes{tree: func(int) ([]*nodev1.InspectTreeResponse, error) {
		return []*nodev1.InspectTreeResponse{
			m4aEntry("/etc/app/app.conf", file, 3),
			m4aEntry("/home/user/link", link, 11),
			m4aEntry("/home/user/src/a/main.ts", file, 5),
			m4aEntry("/home/user/src/b.ts", file, 0),
			m4aEntry("/home/user2/x", file, 2),
			m4aSummary(5, 10),
		}, nil
	}})
	answer := e.get("/tree", nil)
	if answer.status != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", answer.status, answer.body)
	}
	e.check("getSnapshotTree", answer)
	const want = `{"entries":[` +
		`{"path":"/etc","kind":"dir"},{"path":"/etc/app","kind":"dir"},{"path":"/etc/app/app.conf","kind":"file","size":3},` +
		`{"path":"link","kind":"symlink","size":11},` +
		`{"path":"src","kind":"dir"},{"path":"src/a","kind":"dir"},{"path":"src/a/main.ts","kind":"file","size":5},` +
		`{"path":"src/b.ts","kind":"file","size":0},` +
		`{"path":"/home","kind":"dir"},{"path":"/home/user2","kind":"dir"},{"path":"/home/user2/x","kind":"file","size":2}],` +
		`"fileCount":5,"generation":2,"ok":true,"sandboxId":"bx_23456789","snapshotId":"018f4b1c-7e2d-7a3b-9c4d-000000000123",` +
		`"totalSizeBytes":10,"treeAvailable":true,"truncated":false,"type":"snapshot.tree"}`
	if got := m4aSorted(t, answer.body); got != want {
		t.Errorf("tree =\n%s\nwant\n%s", got, want)
	}
	if got := answer.header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
}

// m4aSorted is a JSON object with its top-level members in name order.
func m4aSorted(t *testing.T, raw []byte) string {
	t.Helper()
	var members map[string]any
	if err := json.Unmarshal(raw, &members); err != nil {
		t.Fatal(err)
	}
	// Entries keep the order path, kind, size, which a map would lose.
	var typed struct {
		Entries []api.SnapshotTreeEntry `json:"entries"`
	}
	if err := json.Unmarshal(raw, &typed); err != nil {
		t.Fatal(err)
	}
	members["entries"] = typed.Entries
	out, err := json.Marshal(members, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// TestM4aTreeLimits: a list over a limit ends before the first entry that does
// not fit with its folders, says so, and counts what it lists.
func TestM4aTreeLimits(t *testing.T) {
	const file = nodev1.EntryKind_ENTRY_KIND_FILE
	tree := func(int) ([]*nodev1.InspectTreeResponse, error) {
		return []*nodev1.InspectTreeResponse{
			m4aEntry("/home/user/a", file, 1), m4aEntry("/home/user/b", file, 2),
			m4aEntry("/home/user/dir/c", file, 4), m4aSummary(3, 7),
		}, nil
	}
	for _, tt := range []struct {
		name      string
		tweak     m4aOptions
		entries   int
		files     int
		bytes     uint64
		truncated bool
	}{
		{"exactly full", func(o *api.SnapshotReadOptions) { o.MaxTreeEntries = 4 }, 4, 3, 7, false},
		{"a folder and its file do not fit", func(o *api.SnapshotReadOptions) { o.MaxTreeEntries = 3 }, 2, 2, 3, true},
		{"path bytes", func(o *api.SnapshotReadOptions) { o.MaxTreePathBytes = 1 }, 1, 1, 1, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newM4aAPI(t, &m4aNodes{tree: tree}, tt.tweak)
			answer := e.get("/tree", nil)
			e.check("getSnapshotTree", answer)
			var got api.SnapshotTreeResponse
			if err := json.Unmarshal(answer.body, &got); err != nil || answer.status != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", answer.status, answer.body)
			}
			if len(got.Entries) != tt.entries || got.FileCount != tt.files || got.TotalSizeBytes != tt.bytes || got.Truncated != tt.truncated {
				t.Errorf("entries %d, files %d, bytes %d, truncated %v; want %d, %d, %d, %v",
					len(got.Entries), got.FileCount, got.TotalSizeBytes, got.Truncated, tt.entries, tt.files, tt.bytes, tt.truncated)
			}
		})
	}
}

// TestM4aTreeBroken: a list that did not end well is an error, never a short
// list.
func TestM4aTreeBroken(t *testing.T) {
	const file = nodev1.EntryKind_ENTRY_KIND_FILE
	a := m4aEntry("/home/user/a", file, 1)
	for _, tt := range []struct {
		name     string
		messages []*nodev1.InspectTreeResponse
		err      error
	}{
		{"no summary", []*nodev1.InspectTreeResponse{a}, nil},
		{"wrong count", []*nodev1.InspectTreeResponse{a, m4aSummary(2, 1)}, nil},
		{"fails halfway", []*nodev1.InspectTreeResponse{a}, status.Error(codes.Internal, "PLANTED-NODE-TEXT")},
		{"a path that is not clean", []*nodev1.InspectTreeResponse{m4aEntry("/home/user/../x", file, 1), m4aSummary(1, 1)}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newM4aAPI(t, &m4aNodes{tree: func(int) ([]*nodev1.InspectTreeResponse, error) { return slices.Clone(tt.messages), tt.err }})
			answer := e.get("/tree", nil)
			if answer.status != http.StatusBadGateway {
				t.Fatalf("status = %d, want 502: %s", answer.status, answer.body)
			}
			e.check("getSnapshotTree", answer)
			if strings.Contains(string(answer.body)+e.logs.String(), "PLANTED") {
				t.Error("the node's text escaped")
			}
		})
	}
}

// TestM4aSnapshotVisible: only a snapshot that the listings show is read. Each
// case is a 200 until its one change.
func TestM4aSnapshotVisible(t *testing.T) {
	past := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name   string
		change func(*m4aStore)
		owner  string
	}{
		{name: "deleted", change: func(s *m4aStore) { s.gen.DeletedAt = &past }},
		{name: "purged", change: func(s *m4aStore) { s.gen.PurgedAt = &past }},
		{name: "failed", change: func(s *m4aStore) { s.gen.Status = db.GenerationFailed }},
		{name: "sandbox deleted", change: func(s *m4aStore) { s.sandboxGone = true }},
		{name: "foreign", change: func(*m4aStore) {}, owner: m4aOtherOwner},
	} {
		t.Run(tt.name, func(t *testing.T) {
			signer := m4aStoreWith(t, nil)
			e := newM4aAPI(t, &m4aNodes{read: m4aDigits, tree: func(int) ([]*nodev1.InspectTreeResponse, error) {
				return []*nodev1.InspectTreeResponse{m4aSummary(0, 0)}, nil
			}}, func(o *api.SnapshotReadOptions) { o.Objects, o.DownloadURLs = signer, true })
			routes := map[string]string{"/tree": "getSnapshotTree", "/files?path=a": "getSnapshotFile", "/download": "getSnapshotDownload"}
			for route := range routes {
				if answer := e.get(route, nil); answer.status != http.StatusOK {
					t.Fatalf("live snapshot %s: status = %d, want 200: %s", route, answer.status, answer.body)
				}
			}
			tt.change(e.store)
			for route, operation := range routes {
				answer := e.get(route, map[string]string{"X-M4a-Owner": tt.owner})
				if answer.status != http.StatusNotFound {
					t.Errorf("%s snapshot %s: status = %d, want 404", tt.name, route, answer.status)
					continue
				}
				e.check(operation, answer)
			}
		})
	}
}

// TestM4aSnapshotTarCut: an archive whose stream breaks after the headers is cut
// on the wire, so that a client never takes it for a whole one.
func TestM4aSnapshotTarCut(t *testing.T) {
	e := newM4aAPI(t, &m4aNodes{read: func(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
		return []*nodev1.InspectReadResponse{
			m4aHeader(req.GetPath(), nodev1.FileType_FILE_TYPE_DIRECTORY, 2, 20), m4aData("half an archive"),
		}, status.Error(codes.Unavailable, "gone")
	}})
	answer := e.get("/files?path=src", nil)
	if answer.status != http.StatusOK {
		t.Fatalf("status = %d, want 200", answer.status)
	}
	if answer.cut == nil {
		t.Errorf("cut tar read without an error: %q", answer.body)
	}
}

// TestM4aSnapshotFileShort: a file whose stream ends cleanly with another number
// of bytes than its header said aborts the answer. The handler is called
// directly: net/http would cut a short answer by itself.
func TestM4aSnapshotFileShort(t *testing.T) {
	for name, data := range map[string]string{"short": "0123", "long": "0123456789ab"} {
		t.Run(name, func(t *testing.T) {
			e := newM4aAPI(t, &m4aNodes{read: func(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
				return []*nodev1.InspectReadResponse{m4aHeader(req.GetPath(), nodev1.FileType_FILE_TYPE_REGULAR, 1, 10), m4aData(data)}, nil
			}})
			ctx, finished := e.limited("/files?path=a")
			defer finished()
			request := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/snapshots/"+m4aSnapshotID+"/files?path=a", nil)
			request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{Owner: m4aOwner}))
			var aborted any
			func() {
				defer func() { aborted = recover() }()
				e.mux.ServeHTTP(httptest.NewRecorder(), request)
			}()
			if aborted != http.ErrAbortHandler {
				t.Errorf("%s file read without an error: handler ended with %v, want http.ErrAbortHandler", name, aborted)
			}
		})
	}
}

// TestM4aSnapshotRange covers a single Range of a ten byte file, and every form
// that is answered with the whole file.
func TestM4aSnapshotRange(t *testing.T) {
	for _, tt := range []struct {
		name, value, ifRange string
		status               int
		body, contentRange   string
	}{
		{name: "middle", value: "bytes=2-4", status: 206, body: "234", contentRange: "bytes 2-4/10"},
		{name: "open end", value: "bytes=7-", status: 206, body: "789", contentRange: "bytes 7-9/10"},
		{name: "end past the file", value: "bytes=8-99", status: 206, body: "89", contentRange: "bytes 8-9/10"},
		{name: "suffix", value: "bytes=-3", status: 206, body: "789", contentRange: "bytes 7-9/10"},
		{name: "suffix longer than the file", value: "bytes=-99", status: 206, body: "0123456789", contentRange: "bytes 0-9/10"},
		{name: "everything", value: "bytes=0-", status: 206, body: "0123456789", contentRange: "bytes 0-9/10"},
		{name: "past the end", value: "bytes=10-", status: 416, contentRange: "bytes */10"},
		{name: "empty suffix", value: "bytes=-0", status: 416, contentRange: "bytes */10"},
		{name: "two ranges", value: "bytes=0-1,3-4", status: 200, body: "0123456789"},
		{name: "backwards", value: "bytes=4-2", status: 200, body: "0123456789"},
		{name: "another unit", value: "lines=0-1", status: 200, body: "0123456789"},
		{name: "signed", value: "bytes=+1-2", status: 200, body: "0123456789"},
		{name: "if-range", value: "bytes=2-4", ifRange: `"etag"`, status: 200, body: "0123456789"},
		{name: "none", status: 200, body: "0123456789"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newM4aAPI(t, &m4aNodes{read: m4aDigits})
			headers := map[string]string{}
			if tt.value != "" {
				headers["Range"] = tt.value
			}
			if tt.ifRange != "" {
				headers["If-Range"] = tt.ifRange
			}
			answer := e.get("/files?path=a.bin", headers)
			if answer.status != tt.status {
				t.Fatalf("status = %d, want %d", answer.status, tt.status)
			}
			e.check("getSnapshotFile", answer)
			if got := answer.header.Get("Content-Range"); got != tt.contentRange {
				t.Errorf("Content-Range = %q, want %q", got, tt.contentRange)
			}
			if tt.status == http.StatusRequestedRangeNotSatisfiable {
				if code, _ := m4aCode(t, answer); code != "range_not_satisfiable" {
					t.Errorf("code = %q, want range_not_satisfiable", code)
				}
				return
			}
			if answer.cut != nil || string(answer.body) != tt.body {
				t.Errorf("body = %q, %v; want %q", answer.body, answer.cut, tt.body)
			}
			for name, want := range map[string]string{
				"Content-Length": fmt.Sprint(len(tt.body)), "Content-Type": "application/octet-stream",
				"X-Snapshot-Entry-Kind": "file", "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store",
				"Content-Disposition": "attachment; filename=a.bin", "X-Snapshot-File-Count": "",
			} {
				if got := answer.header.Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}
		})
	}
}

// TestM4aSnapshotFolderLimit: a folder over the limit is refused before any byte,
// one at the limit is served with its counts.
func TestM4aSnapshotFolderLimit(t *testing.T) {
	for total, want := range map[uint64]int{100: http.StatusOK, 101: http.StatusRequestEntityTooLarge} {
		t.Run(fmt.Sprint(total), func(t *testing.T) {
			e := newM4aAPI(t, &m4aNodes{read: func(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
				return []*nodev1.InspectReadResponse{m4aHeader(req.GetPath(), nodev1.FileType_FILE_TYPE_DIRECTORY, 3, total), m4aData("tar")}, nil
			}}, func(o *api.SnapshotReadOptions) { o.MaxFolderBytes = 100 })
			answer := e.get("/files?path=src", nil)
			if answer.status != want {
				t.Fatalf("status = %d, want %d", answer.status, want)
			}
			e.check("getSnapshotFile", answer)
			if want != http.StatusOK {
				if code, details := m4aCode(t, answer); code != "file_too_large" || details["maxBytes"] != 100.0 || details["sizeBytes"] != 101.0 {
					t.Errorf("code %q, details %v; want file_too_large of 101 over 100", code, details)
				}
				return
			}
			for name, want := range map[string]string{
				"Content-Type": "application/x-tar", "X-Snapshot-Entry-Kind": "dir", "X-Snapshot-File-Count": "3",
				"X-Snapshot-Total-Size-Bytes": "100", "X-Snapshot-Skipped-Base-Image-Files": "7",
				"Content-Disposition": "attachment; filename=src.tar", "Accept-Ranges": "",
			} {
				if got := answer.header.Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}
		})
	}
}

// TestM4aSnapshotPaths: which path of the disk a request's path is, and which
// are refused without asking a node.
func TestM4aSnapshotPaths(t *testing.T) {
	for _, tt := range []struct{ name, query, want string }{
		{"relative", "?path=src/main.ts", "/home/user/src/main.ts"},
		{"relative, not clean", "?path=./src//x/../main.ts", "/home/user/src/main.ts"},
		{"home", "?path=.", "/home/user"},
		{"absolute", "?path=/etc/hosts", "/etc/hosts"},
		{"absolute, not clean", "?path=/etc/../var/./x/", "/var/x"},
		{"root", "?path=/", "/"},
		{"empty", "?path=", "/"},
		{"none", "", "/"},
		{"out of home", "?path=../other", ""},
		{"out of home and back", "?path=../user2/x", ""},
		{"NUL", "?path=a%00b", ""},
		{"not UTF-8", "?path=a%ff", ""},
		{"too long", "?path=/" + strings.Repeat("a", 4096), ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			nodes := &m4aNodes{read: m4aDigits}
			e := newM4aAPI(t, nodes)
			answer := e.get("/files"+tt.query, nil)
			if tt.want == "" {
				if code, _ := m4aCode(t, answer); answer.status != http.StatusBadRequest || code != "invalid_path" {
					t.Errorf("status %d, code %q; want 400 invalid_path", answer.status, code)
				}
				e.check("getSnapshotFile", answer)
				if len(nodes.opened()) != 0 {
					t.Error("a refused path reached a node")
				}
				return
			}
			if answer.status != http.StatusOK || len(nodes.reads) != 1 || nodes.reads[0].GetPath() != tt.want {
				t.Errorf("status %d, node read %v; want 200 and %s", answer.status, nodes.reads, tt.want)
			}
		})
	}
}

// TestM4aSnapshotQueries: each route refuses what it does not know.
func TestM4aSnapshotQueries(t *testing.T) {
	e := newM4aAPI(t, &m4aNodes{read: m4aDigits})
	for route, operation := range map[string]string{
		"/tree?path=a": "getSnapshotTree", "/files?path=a&encoding=base64": "getSnapshotFile",
		"/files?path=a&path=b": "getSnapshotFile", "/download?expires=9": "getSnapshotDownload",
	} {
		answer := e.get(route, nil)
		if code, _ := m4aCode(t, answer); answer.status != http.StatusBadRequest || code != "invalid_query" {
			t.Errorf("GET %s: status %d, code %q; want 400 invalid_query", route, answer.status, code)
		}
		e.check(operation, answer)
	}
}

// TestM4aSnapshotNodesFull: nodes without room are a 503 that says when to ask
// again, for the tree and the files.
func TestM4aSnapshotNodesFull(t *testing.T) {
	nodes := &m4aNodes{openErr: func(int, string) error { return status.Error(codes.ResourceExhausted, "PLANTED-NODE-TEXT") }}
	e := newM4aAPI(t, nodes)
	for route, operation := range map[string]string{"/tree": "getSnapshotTree", "/files?path=a": "getSnapshotFile"} {
		answer := e.get(route, nil)
		if answer.status != http.StatusServiceUnavailable {
			t.Errorf("GET %s: status = %d, want 503", route, answer.status)
			continue
		}
		e.check(operation, answer)
		if code, _ := m4aCode(t, answer); code != "out_of_capacity" || answer.header.Get("Retry-After") != "5" {
			t.Errorf("GET %s: code %q, Retry-After %q; want out_of_capacity, 5", route, code, answer.header.Get("Retry-After"))
		}
	}
	if got := len(nodes.opened()); got != 4 {
		t.Errorf("%d nodes were asked, want both nodes for each request", got)
	}
}

// TestM4aSnapshotNodeErrors maps what the placer and the nodes answer to what
// the client gets. The tree and the files differ only where no node can read the
// snapshot.
func TestM4aSnapshotNodeErrors(t *testing.T) {
	always := func(err error) func(int, string) error { return func(int, string) error { return err } }
	refuse := func(err error) func(*nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
		return func(*nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) { return nil, err }
	}
	for _, tt := range []struct {
		name   string
		nodes  *m4aNodes
		place  error
		status int
		code   string
		reason string // details.reason of the files, and the tree's reason
		opens  int
	}{
		{name: "no inspector", nodes: &m4aNodes{}, place: scheduler.ErrNoInspector, status: 409, code: "snapshot_unreadable", reason: "inspector_unavailable"},
		{name: "no image", nodes: &m4aNodes{}, place: scheduler.ErrNoInspectorImage, status: 409, code: "snapshot_unreadable", reason: "image_unavailable"},
		{name: "no answer", nodes: &m4aNodes{}, place: scheduler.ErrNoCapacity, status: 503, code: "out_of_capacity"},
		{name: "store fault", nodes: &m4aNodes{}, place: errors.New("PLANTED-STORE-TEXT"), status: 500, code: "http_500"},
		{name: "image gone from the nodes", nodes: &m4aNodes{openErr: always(status.Error(codes.FailedPrecondition, "x"))}, status: 409, code: "snapshot_unreadable", reason: "image_unavailable", opens: 2},
		{name: "manifest gone", nodes: &m4aNodes{openErr: always(status.Error(codes.NotFound, "x"))}, status: 404, code: "not_found", opens: 1},
		{name: "nodes fail", nodes: &m4aNodes{openErr: always(status.Error(codes.Internal, "PLANTED-NODE-TEXT"))}, status: 502, code: "sandbox_direct_failed", opens: 2},
		{name: "no such path", nodes: &m4aNodes{read: refuse(m4aInspectErr(t, codes.NotFound, nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH))}, status: 404, code: "not_found", opens: 1},
		{name: "base image file", nodes: &m4aNodes{read: refuse(m4aInspectErr(t, codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE))}, status: 409, code: "base_image_file", opens: 1},
		{name: "symlink", nodes: &m4aNodes{read: refuse(m4aInspectErr(t, codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK))}, status: 409, code: "is_symlink", opens: 1},
		{name: "a device", nodes: &m4aNodes{read: refuse(status.Error(codes.InvalidArgument, "PLANTED-NODE-TEXT"))}, status: 400, code: "invalid_path", opens: 1},
		{name: "node gone twice", nodes: &m4aNodes{read: refuse(status.Error(codes.Unavailable, "PLANTED-NODE-TEXT"))}, status: 502, code: "sandbox_direct_failed", opens: 2},
		{name: "inspector gone twice", nodes: &m4aNodes{read: refuse(m4aInspectErr(t, codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR))}, status: 502, code: "sandbox_direct_failed", opens: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newM4aAPI(t, tt.nodes, func(o *api.SnapshotReadOptions) {
				if tt.place != nil {
					o.Nodes = &m4aPlacer{err: tt.place}
				}
			})
			answer := e.get("/files?path=a", nil)
			code, details := m4aCode(t, answer)
			if answer.status != tt.status || code != tt.code {
				t.Fatalf("files: status %d, code %q; want %d %q", answer.status, code, tt.status, tt.code)
			}
			e.check("getSnapshotFile", answer)
			if got := len(tt.nodes.opened()); got != tt.opens {
				t.Errorf("%d inspectors were opened, want %d", got, tt.opens)
			}
			if strings.Contains(string(answer.body)+e.logs.String(), "PLANTED") {
				t.Error("text of a node or the store escaped")
			}
			if tt.reason == "" {
				return
			}
			if details["reason"] != tt.reason {
				t.Errorf("details.reason = %v, want %q", details["reason"], tt.reason)
			}
			tree := e.get("/tree", nil)
			e.check("getSnapshotTree", tree)
			var got api.SnapshotTreeResponse
			if err := json.Unmarshal(tree.body, &got); err != nil || tree.status != http.StatusOK || got.TreeAvailable || got.Reason != tt.reason || len(got.Entries) != 0 {
				t.Errorf("tree: status %d, %s; want 200, treeAvailable false and reason %q", tree.status, tree.body, tt.reason)
			}
		})
	}
}

// TestM4aSnapshotSecondTry: before the first byte an inspector or a node that
// went away is replaced once, without the client noticing.
func TestM4aSnapshotSecondTry(t *testing.T) {
	for _, tt := range []struct {
		name  string
		err   error
		nodes []string
	}{
		{"inspector gone", m4aInspectErr(t, codes.NotFound, nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR), []string{"node-a", "node-a"}},
		{"node gone", status.Error(codes.Unavailable, "x"), []string{"node-a", "node-b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tries := 0
			nodes := &m4aNodes{read: func(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
				if tries++; tries == 1 {
					return nil, tt.err
				}
				return m4aDigits(req)
			}}
			e := newM4aAPI(t, nodes)
			if answer := e.get("/files?path=a", nil); answer.status != http.StatusOK || string(answer.body) != "0123456789" {
				t.Fatalf("status = %d, want 200: %s", answer.status, answer.body)
			}
			var asked []string
			for _, open := range nodes.opened() {
				asked = append(asked, open.node)
			}
			if !slices.Equal(asked, tt.nodes) {
				t.Errorf("nodes asked: %v, want %v", asked, tt.nodes)
			}
		})
	}
}

// TestM4aInspectorWindow: requests share an inspector within a window of 15
// minutes and never use an older one, which the node could end under them.
func TestM4aInspectorWindow(t *testing.T) {
	var mu sync.Mutex
	now := time.Unix(1_800_000_000, 0) // the start of a window
	set := func(at time.Time) {
		mu.Lock()
		defer mu.Unlock()
		now = at
	}
	nodes := &m4aNodes{read: m4aDigits}
	e := newM4aAPI(t, nodes, func(o *api.SnapshotReadOptions) {
		o.Now = func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
	})
	start := now
	for _, after := range []time.Duration{0, 15*time.Minute - time.Second, 15 * time.Minute} {
		set(start.Add(after))
		if answer := e.get("/files?path=a", nil); answer.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", answer.status)
		}
	}
	opens := nodes.opened()
	if len(opens) != 3 {
		t.Fatalf("%d opens, want 3", len(opens))
	}
	if want := "018f4b1c7e2d7a3b9c4d000000000123-2000000"; opens[0].id != want {
		t.Errorf("inspector id = %q, want %q", opens[0].id, want)
	}
	if opens[1].id != opens[0].id {
		t.Errorf("inspector id %q within the window of %q", opens[1].id, opens[0].id)
	}
	if opens[2].id == opens[0].id {
		t.Error("same inspector id 15 minutes later")
	}
}

// TestM4aSnapshotReadLimit: an account has a bounded number of reads open, and a
// read gives its place back both ways it can end: its client leaves, or its
// stream ends.
func TestM4aSnapshotReadLimit(t *testing.T) {
	for _, tt := range []struct {
		name string
		read func(*nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error)
		// end ends the first read. Closing stream ends the node's streams.
		end func(t *testing.T, first *http.Response, stream chan struct{})
	}{
		{
			// An archive has no length, so closing its body before the end closes the
			// connection. The body of a file whose bytes all arrived would be read
			// to its end and the connection kept, and the server would see no one
			// leave.
			name: "the client leaves a folder",
			read: func(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
				return []*nodev1.InspectReadResponse{m4aHeader(req.GetPath(), nodev1.FileType_FILE_TYPE_DIRECTORY, 1, 5), m4aData("tar")}, nil
			},
			end: func(_ *testing.T, first *http.Response, _ chan struct{}) {
				first.Body.Close()
			},
		},
		{
			name: "the stream of a file ends",
			read: m4aDigits,
			end: func(t *testing.T, first *http.Response, stream chan struct{}) {
				close(stream)
				if body, err := io.ReadAll(first.Body); err != nil || string(body) != "0123456789" {
					t.Errorf("first read = %q, %v; want the whole file", body, err)
				}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stream := make(chan struct{})
			e := newM4aAPI(t, &m4aNodes{read: tt.read, hold: stream}, func(o *api.SnapshotReadOptions) { o.PerAccount = 1 })
			first := e.open("/files?path=a", nil)
			if first.StatusCode != http.StatusOK {
				t.Fatalf("first read: status = %d, want 200", first.StatusCode)
			}
			second := e.get("/files?path=a", nil)
			if second.status != http.StatusTooManyRequests {
				t.Fatalf("second read: status = %d, want 429", second.status)
			}
			if code, _ := m4aCode(t, second); code != "rate_limited" || second.header.Get("Retry-After") != "5" {
				t.Errorf("second read: code %q, Retry-After %q; want rate_limited, 5", code, second.header.Get("Retry-After"))
			}
			e.check("getSnapshotFile", second)

			tt.end(t, first, stream)
			deadline := time.Now().Add(m4aWait)
			for {
				third := e.open("/files?path=a", nil)
				third.Body.Close()
				if third.StatusCode == http.StatusOK {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("status = %d after the first read ended, want 200", third.StatusCode)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// m4aRevoked is a key check that answers revoked once told so.
type m4aRevoked chan struct{}

func (c m4aRevoked) CheckKey(context.Context, string, string) error {
	select {
	case <-c:
		return auth.ErrKeyRevoked
	default:
		return nil
	}
}

// TestM4aSnapshotKeyRevoked: revoking the key cuts a read that is open.
func TestM4aSnapshotKeyRevoked(t *testing.T) {
	e := newM4aAPI(t, &m4aNodes{read: func(req *nodev1.InspectReadRequest) ([]*nodev1.InspectReadResponse, error) {
		return []*nodev1.InspectReadResponse{m4aHeader(req.GetPath(), nodev1.FileType_FILE_TYPE_DIRECTORY, 1, 5), m4aData("tar")}, nil
	}, hold: make(chan struct{})})
	revoked := make(m4aRevoked)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := auth.WithIdentity(r.Context(), auth.Identity{Owner: m4aOwner, KeyID: "key_m4a"})
		ctx = auth.WithKeyWatch(ctx, &auth.KeyWatch{Checker: revoked, Every: time.Millisecond, Timeout: time.Second, Log: slog.New(slog.DiscardHandler)})
		e.mux.ServeHTTP(w, r.WithContext(ctx))
	}))
	server.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	server.Start()
	t.Cleanup(server.Close)
	e.url = server.URL

	response := e.open("/files?path=src", nil)
	if head := make([]byte, 3); response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.StatusCode)
	} else if _, err := io.ReadFull(response.Body, head); err != nil || string(head) != "tar" {
		t.Fatalf("read before the revocation = %q, %v", head, err)
	}
	close(revoked)
	ended := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(response.Body)
		ended <- err
	}()
	select {
	case err := <-ended:
		if err == nil {
			t.Error("a read of a revoked key ended like a whole one")
		}
	case <-time.After(m4aWait):
		t.Error("a read of a revoked key goes on")
	}
}

// m4aStoreWith is a signing store with the manifest of the test snapshot over
// chunks.
func m4aStoreWith(t *testing.T, chunks []snapformat.Entry) *m4aSigner {
	t.Helper()
	raw, err := snapformat.EncodeManifest(&snapformat.Manifest{
		Version: snapformat.Version, ChainID: m4aChainID, Generation: 2, SandboxID: m4aSandboxID, Image: m4aImage,
		DiskBytes: 32 << 20, ChunkSize: snapformat.ChunkSize, CreatedAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), Chunks: chunks,
	})
	if err != nil {
		t.Fatal(err)
	}
	signer := &m4aSigner{Store: memstore.New()}
	if err := signer.PutIfAbsent(t.Context(), m4aManifest, bytes.NewReader(raw), int64(len(raw))); err != nil {
		t.Fatal(err)
	}
	return signer
}

// m4aChunks are a chunk of zeroes at 0 and data at 1, 3 (the same) and 4.
func m4aChunks() []snapformat.Entry {
	a, b := sha256.Sum256([]byte("chunk a")), sha256.Sum256([]byte("chunk b"))
	return []snapformat.Entry{{Index: 0, Zero: true}, {Index: 1, Hash: a}, {Index: 3, Hash: a}, {Index: 4, Hash: b}}
}

// TestM4aDownload: every stored chunk at its position with a signed GET, the
// manifest as the inventory, and how to put them together.
func TestM4aDownload(t *testing.T) {
	signer := m4aStoreWith(t, m4aChunks())
	e := newM4aAPI(t, &m4aNodes{}, func(o *api.SnapshotReadOptions) { o.Objects, o.DownloadURLs = signer, true })
	answer := e.get("/download", nil)
	if answer.status != http.StatusOK || answer.cut != nil {
		t.Fatalf("status = %d, want 200 (body error %v)", answer.status, answer.cut)
	}
	e.check("getSnapshotDownload", answer)
	var got api.SnapshotDownloadResponse
	if err := json.Unmarshal(answer.body, &got); err != nil {
		t.Fatal(err)
	}
	if !got.OK || got.Type != "snapshot.download" || got.SnapshotID != m4aSnapshotID || got.SandboxID != m4aSandboxID ||
		got.Kind != "incremental" || got.Generation != 2 || got.ExpiresInSeconds != 3600 {
		t.Errorf("answer = ok %v, %s, snapshot %s of %s, %s %d, expires in %d", got.OK, got.Type, got.SnapshotID, got.SandboxID, got.Kind, got.Generation, got.ExpiresInSeconds)
	}
	for _, part := range []string{"33554432 bytes", `"m4a-image"`, "zstd", "chunkIndex * 4194304"} {
		if !strings.Contains(got.Reconstruct, part) {
			t.Errorf("reconstruct does not say %q: %s", part, got.Reconstruct)
		}
	}
	signed := func(key string) string {
		return "https://store.example/m4a-bucket/" + key + "?method=GET&expires=3600&" + m4aSignature
	}
	if got.Inventory == nil || got.Inventory.Key != m4aManifest || got.Inventory.SignedURL != signed(m4aManifest) {
		t.Error("the inventory is not the signed manifest")
	}
	sumA, sumB := sha256.Sum256([]byte("chunk a")), sha256.Sum256([]byte("chunk b"))
	hashA, hashB := hex.EncodeToString(sumA[:]), hex.EncodeToString(sumB[:])
	want := []api.SnapshotChunk{
		{SnapshotID: m4aSnapshotID, Generation: 2, ChunkIndex: 1, Key: "chunks/" + hashA, SHA256: hashA, SignedURL: signed("chunks/" + hashA)},
		{SnapshotID: m4aSnapshotID, Generation: 2, ChunkIndex: 3, Key: "chunks/" + hashA, SHA256: hashA, SignedURL: signed("chunks/" + hashA)},
		{SnapshotID: m4aSnapshotID, Generation: 2, ChunkIndex: 4, Key: "chunks/" + hashB, SHA256: hashB, SignedURL: signed("chunks/" + hashB)},
	}
	if !slices.Equal(got.Chunks, want) {
		t.Errorf("the %d chunks are not the 3 stored ones in order", len(got.Chunks))
	}
	if opened := e.nodes.opened(); len(opened) != 0 {
		t.Errorf("the download asked %d nodes, want none", len(opened))
	}
}

// TestM4aDownloadUnavailable: without a store, with one that cannot sign, and
// with the operator's switch off the answer is one 409. Switched off, nothing is
// signed.
func TestM4aDownloadUnavailable(t *testing.T) {
	signer := m4aStoreWith(t, m4aChunks())
	for _, tt := range []struct {
		name    string
		objects objstore.Store
		on      bool
		status  int
	}{
		{"no object store", nil, true, http.StatusConflict},
		{"cannot sign", m4aStoreWith(t, m4aChunks()).Store, true, http.StatusConflict},
		{"switch off", signer, false, http.StatusConflict},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newM4aAPI(t, &m4aNodes{}, func(o *api.SnapshotReadOptions) { o.Objects, o.DownloadURLs = tt.objects, tt.on })
			answer := e.get("/download", nil)
			if answer.status != tt.status {
				t.Fatalf("%s: status = %d, want %d", tt.name, answer.status, tt.status)
			}
			e.check("getSnapshotDownload", answer)
			if code, _ := m4aCode(t, answer); code != "download_unavailable" {
				t.Errorf("code = %q, want download_unavailable", code)
			}
		})
	}
	if calls := signer.calls(); len(calls) != 0 {
		t.Errorf("the switch is off and %d URLs were signed, want none", len(calls))
	}
	// The same store answers with the switch on.
	e := newM4aAPI(t, &m4aNodes{}, func(o *api.SnapshotReadOptions) { o.Objects, o.DownloadURLs = signer, true })
	if answer := e.get("/download", nil); answer.status != http.StatusOK || len(signer.calls()) == 0 {
		t.Errorf("switch on: status = %d with %d URLs signed, want 200", answer.status, len(signer.calls()))
	}
}

// TestM4aDownloadCut: a store that stops signing halfway cuts the answer.
func TestM4aDownloadCut(t *testing.T) {
	signer := m4aStoreWith(t, m4aChunks())
	signer.failAt = 3 // the manifest, one chunk, then no more
	e := newM4aAPI(t, &m4aNodes{}, func(o *api.SnapshotReadOptions) { o.Objects, o.DownloadURLs = signer, true })
	answer := e.get("/download", nil)
	if answer.cut == nil {
		t.Errorf("a half list of URLs read without an error (status %d)", answer.status)
	}
}

// TestM4aNoSecretsInLogs: signed URLs are secrets until they expire. Neither a
// download that works nor one whose store fails with a URL in its error logs one.
func TestM4aNoSecretsInLogs(t *testing.T) {
	for name, failAt := range map[string]int{"works": 0, "first URL fails": 1, "a later URL fails": 3} {
		t.Run(name, func(t *testing.T) {
			signer := m4aStoreWith(t, m4aChunks())
			signer.failAt = failAt
			e := newM4aAPI(t, &m4aNodes{}, func(o *api.SnapshotReadOptions) { o.Objects, o.DownloadURLs = signer, true })
			answer := e.get("/download", nil)
			if len(signer.calls()) == 0 {
				t.Fatal("nothing was signed")
			}
			if failAt == 1 {
				if answer.status != http.StatusInternalServerError || strings.Contains(string(answer.body), "Signature") {
					t.Errorf("status = %d, want a 500 without the URL", answer.status)
				}
				e.check("getSnapshotDownload", answer)
			}
			if logs := e.logs.String(); strings.Contains(logs, m4aSignature) || strings.Contains(logs, "store.example") {
				t.Error("log holds a signed URL")
			}
			if failAt != 0 && e.logs.String() == "" {
				t.Error("the failure left no log line")
			}
		})
	}
}
