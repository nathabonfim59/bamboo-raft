package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/node/nbd"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// inspectorGuest dials every CID to one scripted inspector guest.
type inspectorGuest struct {
	t *testing.T

	mu sync.Mutex
	// ping, when set, holds every Ping until it is closed.
	ping chan struct{}
	// tree answers Tree; nil sends an empty summary.
	tree func(*guestv1.TreeRequest, grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error
	// read answers Read; nil is a guest without it.
	read    func(*guestv1.ReadRequest, grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error
	dialErr error
	dialed  []uint32
}

type inspectorGuestPing struct {
	guestv1.UnimplementedGuestServer
	g *inspectorGuest
}

func (p inspectorGuestPing) Ping(ctx context.Context, _ *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	p.g.mu.Lock()
	gate := p.g.ping
	p.g.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	return &guestv1.PingResponse{Version: "inspector"}, nil
}

type inspectorGuestTree struct {
	guestv1.UnimplementedInspectorServer
	g *inspectorGuest
}

func (s inspectorGuestTree) Tree(req *guestv1.TreeRequest, stream grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
	s.g.mu.Lock()
	tree := s.g.tree
	s.g.mu.Unlock()
	if tree == nil {
		return stream.Send(inspectorSummary(&nodev1.InspectSummary{}))
	}
	return tree(req, stream)
}

func (s inspectorGuestTree) Read(req *guestv1.ReadRequest, stream grpc.ServerStreamingServer[nodev1.InspectReadResponse]) error {
	s.g.mu.Lock()
	read := s.g.read
	s.g.mu.Unlock()
	if read == nil {
		return s.UnimplementedInspectorServer.Read(req, stream)
	}
	return read(req, stream)
}

func (g *inspectorGuest) Dial(_ context.Context, cid uint32) (*grpc.ClientConn, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.dialed = append(g.dialed, cid)
	if g.dialErr != nil {
		return nil, g.dialErr
	}
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	guestv1.RegisterGuestServer(srv, inspectorGuestPing{g: g})
	guestv1.RegisterInspectorServer(srv, inspectorGuestTree{g: g})
	go func() { _ = srv.Serve(ln) }()
	g.t.Cleanup(srv.Stop)
	return guestConn(func(ctx context.Context) (net.Conn, error) { return ln.DialContext(ctx) })
}

func (g *inspectorGuest) setTree(f func(*guestv1.TreeRequest, grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error) {
	g.mu.Lock()
	g.tree = f
	g.mu.Unlock()
}

// holdPing makes every boot wait until the returned function runs.
func (g *inspectorGuest) holdPing() (release func()) {
	gate := make(chan struct{})
	g.mu.Lock()
	g.ping = gate
	g.mu.Unlock()
	return sync.OnceFunc(func() { close(gate) })
}

// inspectorConsole is the consoleConnect of an env whose guests write to their
// consoles: each attach is a pipe with the test at the guest's end. Like
// QEMU's socket it ends when the process does.
type inspectorConsole struct {
	mu      sync.Mutex
	targets []consoleTarget
	guests  []net.Conn
	// left is set when the node closes a console whose QEMU still runs.
	left atomic.Bool
}

type inspectorConsoleEnd struct {
	net.Conn
	gone <-chan struct{}
	left *atomic.Bool
}

func (e *inspectorConsoleEnd) Close() error {
	select {
	case <-e.gone:
	default:
		e.left.Store(true)
	}
	return e.Conn.Close()
}

func (c *inspectorConsole) connect(_ context.Context, target consoleTarget) (io.ReadCloser, error) {
	guest, node := net.Pipe()
	go func() {
		<-target.gone
		guest.Close()
	}()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.targets, c.guests = append(c.targets, target), append(c.guests, guest)
	return &inspectorConsoleEnd{Conn: node, gone: target.gone, left: &c.left}, nil
}

// attached waits for the one attach and returns it.
func (c *inspectorConsole) attached(t *testing.T) (consoleTarget, net.Conn) {
	t.Helper()
	consoleTestUntil(t, "the attach of the inspector's console", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.targets) > 0
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.targets) != 1 {
		t.Fatalf("%d attaches, want 1", len(c.targets))
	}
	return c.targets[0], c.guests[0]
}

func inspectorSummary(s *nodev1.InspectSummary) *nodev1.InspectTreeResponse {
	return &nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Summary{Summary: s}}
}

func inspectorEntry(e *nodev1.InspectEntry) *nodev1.InspectTreeResponse {
	return &nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Entry{Entry: e}}
}

func inspectorFile(path string, size uint64) *nodev1.InspectEntry {
	return &nodev1.InspectEntry{Path: path, Kind: nodev1.EntryKind_ENTRY_KIND_FILE, Size: size, Mode: 0o644, MtimeUnixNs: 1, CtimeUnixNs: 2}
}

func inspectorLink(path, target string) *nodev1.InspectEntry {
	return &nodev1.InspectEntry{Path: path, Kind: nodev1.EntryKind_ENTRY_KIND_SYMLINK, Size: uint64(len(target)), Mode: 0o777, LinkTarget: target}
}

// inspectorAddArtifact gives a written test image the inspector's initramfs.
func inspectorAddArtifact(t *testing.T, imageDir, id string) {
	t.Helper()
	dir := filepath.Join(imageDir, id)
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var man map[string]any
	if err := json.Unmarshal(raw, &man); err != nil {
		t.Fatal(err)
	}
	data := []byte("initramfs of " + id)
	if err := os.WriteFile(filepath.Join(dir, storage.InspectorArtifact), data, 0o444); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	man["artifacts"].(map[string]any)[storage.InspectorArtifact] = map[string]any{"sha256": hex.EncodeToString(sum[:]), "size": len(data)}
	if raw, err = json.Marshal(man); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// inspectorEnv is a jailed manager that can hold inspectors, over the
// fake jail (real children, the real reclaimer), a counting object store and a
// scripted guest.
type inspectorEnv struct {
	*jailedHarness
	*restoreEnv
	guest *inspectorGuest
	rc    *JailReclaimer
	// ahead moves the manager's clock.
	ahead atomic.Int64
	// key is a manifest with data chunk 5 on the default image; man is it.
	key string
	man *snapformat.Manifest
}

type inspectorOptions struct {
	prepare   func(t *testing.T, imageDir string)
	configure func(*Config)
}

func newInspectorEnv(t *testing.T, opts inspectorOptions) *inspectorEnv {
	t.Helper()
	e := &inspectorEnv{guest: &inspectorGuest{t: t}}
	store := &restoreTestStore{Store: memstore.New()}
	fj := newFakeJail(t)
	e.jailedHarness = newJailedHarness(t, jailedOptions{
		jail: fj,
		boot: 10 * time.Second,
		prepare: func(t *testing.T, _, imageDir string) {
			if opts.prepare != nil {
				opts.prepare(t, imageDir)
				return
			}
			inspectorAddArtifact(t, imageDir, testImageID)
		},
		configure: func(cfg *Config) {
			cfg.DataDir = jailShortDir(t) // lazy.sock must fit a socket address
			if err := os.Chmod(cfg.DataDir, 0o700); err != nil {
				t.Fatal(err)
			}
			// The reclaimer refuses an image root others can write, which
			// t.TempDir makes under umask 002.
			if err := os.Chmod(cfg.ImageDir, 0o755); err != nil {
				t.Fatal(err)
			}
			rc, err := NewJailReclaimer(t.Context(), cfg.DataDir, cfg.ImageDir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { rc.Close() })
			e.rc, fj.reclaim = rc, rc.Reclaim
			cfg.JailScratch = rc
			cfg.Store = store
			cfg.ChunkCacheBytes = MinLazyChunkCacheBytes
			cfg.Phase2 = &qemu.Phase2Support{QEMUVersion: "test"}
			cfg.GuestDialer = e.guest
			cfg.InspectorsMax = DefaultInspectorsMax
			cfg.inspectorTick = 5 * time.Millisecond
			cfg.snapshotNow = func() time.Time { return time.Now().Add(time.Duration(e.ahead.Load())) }
			if opts.configure != nil {
				opts.configure(cfg)
			}
		},
	})
	e.restoreEnv = &restoreEnv{h: e.jailedHarness.harness, store: store}
	e.key, e.man = e.manifest(t, 1, map[uint64][]byte{5: restoreChunkData(6)}, nil, nil)
	return e
}

func (e *inspectorEnv) mgr() *Manager { return e.jailedHarness.mg }

func (e *inspectorEnv) open(ctx context.Context, id string) (*nodev1.Inspector, error) {
	return e.mgr().OpenInspector(ctx, &nodev1.OpenInspectorRequest{InspectorId: id, ManifestKey: e.key})
}

func (e *inspectorEnv) mustOpen(t *testing.T, id string) *nodev1.Inspector {
	t.Helper()
	ins, err := e.open(t.Context(), id)
	if err != nil {
		t.Fatalf("OpenInspector(%s): %v", id, err)
	}
	return ins
}

func (e *inspectorEnv) shut(ctx context.Context, id string) error {
	_, err := e.mgr().CloseInspector(ctx, &nodev1.CloseInspectorRequest{InspectorId: id})
	return err
}

// tree runs InspectTree and returns what the node forwarded.
func (e *inspectorEnv) tree(ctx context.Context, id string, limit uint32) ([]*nodev1.InspectTreeResponse, error) {
	s := &inspectorStream{ctx: ctx}
	err := e.mgr().InspectTree(&nodev1.InspectTreeRequest{InspectorId: id, MaxEntries: limit}, s)
	return s.messages(), err
}

func (e *inspectorEnv) specs() []jailer.InspectorSpec {
	e.jail.mu.Lock()
	defer e.jail.mu.Unlock()
	return slices.Clone(e.jail.inspectorSpecs)
}

// held is how many inspectors the manager holds.
func (e *inspectorEnv) held() int {
	e.mgr().mu.Lock()
	defer e.mgr().mu.Unlock()
	return len(e.mgr().inspectors)
}

// wantNothingLeft requires that no inspector left capacity, a jail record or
// scratch behind.
func (e *inspectorEnv) wantNothingLeft(t *testing.T) {
	t.Helper()
	if n := e.held(); n != 0 {
		t.Errorf("the node still holds %d inspectors", n)
	}
	if got := e.reserved(); got != (resources{}) {
		t.Errorf("capacity still held: %+v", got)
	}
	if recs := e.jail.Records(); len(recs) != 0 {
		t.Errorf("jail records left: %+v", recs)
	}
	entries, err := os.ReadDir(filepath.Join(e.rc.dataDirForTest(), InspectorDirName))
	if err != nil || len(entries) != 0 {
		t.Errorf("scratch left: %v, %v", entries, err)
	}
}

type inspectorStream struct {
	grpc.ServerStream
	ctx context.Context

	mu   sync.Mutex
	sent []*nodev1.InspectTreeResponse
}

func (s *inspectorStream) Context() context.Context { return s.ctx }

func (s *inspectorStream) Send(m *nodev1.InspectTreeResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}

func (s *inspectorStream) messages() []*nodev1.InspectTreeResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

// wantUnknownInspector requires NOT_FOUND with the UNKNOWN_INSPECTOR detail.
func wantUnknownInspector(t *testing.T, err error) {
	t.Helper()
	st := status.Convert(err)
	details := st.Details()
	if st.Code() != codes.NotFound || len(details) != 1 {
		t.Fatalf("error %v (details %v), want NOT_FOUND with one detail", err, details)
	}
	if d, ok := details[0].(*nodev1.InspectError); !ok || d.GetReason() != nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR {
		t.Fatalf("detail %v, want UNKNOWN_INSPECTOR", details[0])
	}
}

// TestInspectorOff: without any one thing an inspector needs, its RPCs are
// UNIMPLEMENTED and Info does not report the capability; with all of them it
// does, with the limit.
func TestInspectorOff(t *testing.T) {
	for name, configure := range map[string]func(*Config){
		"max 0":          func(cfg *Config) { cfg.InspectorsMax = 0 },
		"no reclaimer":   func(cfg *Config) { cfg.JailScratch = nil },
		"no lazy layer":  func(cfg *Config) { cfg.Phase2 = &qemu.Phase2Support{QEMUVersion: "test", Missing: []string{"x"}} },
		"no chunk cache": func(cfg *Config) { cfg.ChunkCacheBytes = MinLazyChunkCacheBytes / 2 },
	} {
		t.Run(name, func(t *testing.T) {
			e := newInspectorEnv(t, inspectorOptions{configure: configure})
			if _, err := e.open(t.Context(), "i1"); status.Code(err) != codes.Unimplemented {
				t.Errorf("OpenInspector: %v", err)
			}
			if err := e.shut(t.Context(), "i1"); status.Code(err) != codes.Unimplemented {
				t.Errorf("CloseInspector: %v", err)
			}
			if _, err := e.tree(t.Context(), "i1", 0); status.Code(err) != codes.Unimplemented {
				t.Errorf("InspectTree: %v", err)
			}
			if _, err := e.read(t.Context(), &nodev1.InspectReadRequest{InspectorId: "i1", Path: "/"}); status.Code(err) != codes.Unimplemented {
				t.Errorf("InspectRead: %v", err)
			}
			e.wantInfo(t, false, 0)
		})
	}
	t.Run("no image with the initramfs", func(t *testing.T) {
		e := newInspectorEnv(t, inspectorOptions{prepare: func(*testing.T, string) {}})
		if _, err := e.open(t.Context(), "i1"); status.Code(err) != codes.Unimplemented {
			t.Errorf("OpenInspector: %v", err)
		}
		e.wantInfo(t, false, 0)
	})
	t.Run("on", func(t *testing.T) {
		e := newInspectorEnv(t, inspectorOptions{configure: func(cfg *Config) { cfg.InspectorsMax = 3 }})
		e.wantInfo(t, true, 3)
	})
}

// wantInfo requires what Info says about inspectors.
func (e *inspectorEnv) wantInfo(t *testing.T, on bool, limit uint32) {
	t.Helper()
	info, err := e.mgr().Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetInspector() != on || info.GetInspectorsMax() != limit {
		t.Errorf("Info: inspector %t, inspectors_max %d; want %t, %d", info.GetInspector(), info.GetInspectorsMax(), on, limit)
	}
}

// TestInspectorRequests: every refusal of node.proto, each leaving nothing.
func TestInspectorRequests(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	missing := snapformat.ManifestKey(uuid.NewV7().String(), 1)
	foreign, _ := e.manifest(t, 1, nil, []uint64{1}, func(m *snapformat.Manifest) { m.Image = "not-here" })
	rebuilt, _ := e.manifest(t, 1, nil, []uint64{1}, func(m *snapformat.Manifest) { m.ImageSHA256 = strings.Repeat("ab", 32) })
	for _, tt := range []struct {
		name string
		req  *nodev1.OpenInspectorRequest
		want codes.Code
	}{
		{"no id", &nodev1.OpenInspectorRequest{ManifestKey: e.key}, codes.InvalidArgument},
		{"id with a slash", &nodev1.OpenInspectorRequest{InspectorId: "a/b", ManifestKey: e.key}, codes.InvalidArgument},
		{"id of 65", &nodev1.OpenInspectorRequest{InspectorId: strings.Repeat("a", 65), ManifestKey: e.key}, codes.InvalidArgument},
		{"no key", &nodev1.OpenInspectorRequest{InspectorId: "i"}, codes.InvalidArgument},
		{"bad key", &nodev1.OpenInspectorRequest{InspectorId: "i", ManifestKey: "../x"}, codes.InvalidArgument},
		{"idle too long", &nodev1.OpenInspectorRequest{InspectorId: "i", ManifestKey: e.key, IdleSeconds: 1801}, codes.InvalidArgument},
		{"another image", &nodev1.OpenInspectorRequest{InspectorId: "i", ManifestKey: e.key, Image: "other"}, codes.InvalidArgument},
		{"prefetch of no entry", &nodev1.OpenInspectorRequest{InspectorId: "i", ManifestKey: e.key, PrefetchChunks: []uint32{6}}, codes.InvalidArgument},
		{"no manifest", &nodev1.OpenInspectorRequest{InspectorId: "i", ManifestKey: missing}, codes.NotFound},
		{"image not here", &nodev1.OpenInspectorRequest{InspectorId: "i", ManifestKey: foreign}, codes.FailedPrecondition},
		{"image of another build", &nodev1.OpenInspectorRequest{InspectorId: "i", ManifestKey: rebuilt}, codes.FailedPrecondition},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := e.mgr().OpenInspector(t.Context(), tt.req); status.Code(err) != tt.want {
				t.Errorf("OpenInspector: %v, want %s", err, tt.want)
			}
			e.wantNothingLeft(t)
		})
	}
	if n := len(e.specs()); n != 0 {
		t.Errorf("refused requests launched %d inspectors", n)
	}
	if err := e.shut(t.Context(), "a/b"); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CloseInspector of a bad id: %v", err)
	}
	if err := e.shut(t.Context(), "never-opened"); err != nil {
		t.Errorf("CloseInspector of an unknown id: %v", err)
	}
	_, err := e.tree(t.Context(), "never-opened", 0)
	wantUnknownInspector(t, err)
	if _, err := e.tree(t.Context(), "never-opened", 1_000_001); status.Code(err) != codes.InvalidArgument {
		t.Errorf("InspectTree above the limit: %v", err)
	}
}

// TestInspectorOpenView: what a ready inspector says and holds, that opening
// it again returns the same one with a new idle time, and that it is no
// sandbox.
func TestInspectorOpenView(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	before := time.Now()
	ins := e.mustOpen(t, "i1")
	if ins.GetInspectorId() != "i1" || ins.GetManifestKey() != e.key || ins.GetImage() != testImageID {
		t.Errorf("inspector %v", ins)
	}
	near := func(ms int64, want time.Duration) bool {
		d := time.UnixMilli(ms).Sub(before) - want
		return d > -time.Second && d < 30*time.Second
	}
	if !near(ins.GetIdleExpiresAtUnixMs(), 5*time.Minute) || !near(ins.GetExpiresAtUnixMs(), 30*time.Minute) {
		t.Errorf("expiries %v", ins)
	}
	if got := e.reserved(); got != (resources{vcpus: 1, memoryMib: 512}) {
		t.Errorf("held capacity %+v", got)
	}
	vms, err := e.mgr().ListVMs(t.Context(), &nodev1.ListVMsRequest{})
	if err != nil || len(vms.GetVms()) != 0 {
		t.Errorf("ListVMs = %v, %v", vms, err)
	}

	e.ahead.Store(int64(100 * time.Second))
	again := e.mustOpen(t, "i1")
	if moved := again.GetIdleExpiresAtUnixMs() - ins.GetIdleExpiresAtUnixMs(); moved < 99_000 {
		t.Errorf("a second open moved the idle expiry by %d ms", moved)
	}
	if again.GetExpiresAtUnixMs() != ins.GetExpiresAtUnixMs() {
		t.Error("a second open moved the lifetime")
	}
	other, _ := e.manifest(t, 1, nil, []uint64{1}, nil)
	if _, err := e.mgr().OpenInspector(t.Context(), &nodev1.OpenInspectorRequest{InspectorId: "i1", ManifestKey: other}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("the id with another manifest: %v", err)
	}
	if n := len(e.specs()); n != 1 {
		t.Errorf("%d launches, want 1", n)
	}
	if err := e.shut(t.Context(), "i1"); err != nil {
		t.Fatal(err)
	}
	e.wantNothingLeft(t)
	_, err = e.tree(t.Context(), "i1", 0)
	wantUnknownInspector(t, err)
}

// TestInspectorServesItsDisk: the jailed process reads the manifest's chunks
// over lazy.sock, and nothing else of the store is copied.
func TestInspectorServesItsDisk(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	e.mustOpen(t, "i1")
	if n := e.store.chunkGets.Load(); n != 0 {
		t.Errorf("an open without reads fetched %d chunks", n)
	}
	got, err := e.readChunk(t.Context(), 5)
	if err != nil || !bytes.Equal(got, restoreChunkData(6)) {
		t.Fatalf("chunk 5: %d bytes, %v", len(got), err)
	}
}

// TestInspectorPrefetch: prefetch_chunks go into the chunk cache.
func TestInspectorPrefetch(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	if _, err := e.mgr().OpenInspector(t.Context(), &nodev1.OpenInspectorRequest{InspectorId: "i1", ManifestKey: e.key, PrefetchChunks: []uint32{5}}); err != nil {
		t.Fatal(err)
	}
	lazyWait(t, "the prefetched chunk", func() bool { return e.store.chunkGets.Load() == 1 })
}

// readChunk reads data chunk idx of the last launched inspector's disk as its
// QEMU does.
func (e *inspectorEnv) readChunk(ctx context.Context, idx uint64) ([]byte, error) {
	specs := e.specs()
	fetcher, err := lazy.NewFetcher(lazy.FetcherOptions{Manifest: e.man, Getter: lazyChunkGetter{e.mgr()}, Readahead: 1})
	if err != nil {
		return nil, err
	}
	defer fetcher.Close()
	img, err := lazy.NewImage(e.man, fetcher)
	if err != nil {
		return nil, err
	}
	c, err := nbd.Dial(ctx, filepath.Join(specs[len(specs)-1].ControlDir.Name(), storage.LazySocketName), nbd.Options{Export: lazyExportName})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	p := make([]byte, e.man.ChunkLen(idx))
	return p, c.Read(ctx, img.DataStart()+idx*snapformat.ChunkSize, p)
}

// TestInspectorJoinedBoot: two opens of one id during its boot share it.
func TestInspectorJoinedBoot(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	release := e.guest.holdPing()
	defer release()
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := e.open(t.Context(), "i1")
			errs <- err
		}()
	}
	lazyWait(t, "the launch", func() bool { return len(e.specs()) == 1 })
	release()
	for range 2 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	if n := len(e.specs()); n != 1 {
		t.Errorf("%d launches, want 1", n)
	}
}

// TestInspectorCallerGivesUp: the boot goes on without its caller, and a later
// open finds it.
func TestInspectorCallerGivesUp(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	release := e.guest.holdPing()
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := e.open(ctx, "i1"); done <- err }()
	lazyWait(t, "the launch", func() bool { return len(e.specs()) == 1 })
	cancel()
	if err := <-done; status.Code(err) != codes.Canceled {
		t.Errorf("the canceled open: %v", err)
	}
	release()
	e.mustOpen(t, "i1")
	if n := len(e.specs()); n != 1 {
		t.Errorf("%d launches, want 1", n)
	}
}

// TestInspectorLimit: the open past inspectors_max is RESOURCE_EXHAUSTED; a
// close and an idle expiry each make room again.
func TestInspectorLimit(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{configure: func(cfg *Config) { cfg.InspectorsMax = 2 }})
	e.mustOpen(t, "i1")
	e.mustOpen(t, "i2")
	if _, err := e.open(t.Context(), "i3"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("open past the limit: %v", err)
	}
	e.mustOpen(t, "i1") // an existing one is not a new one
	if err := e.shut(t.Context(), "i1"); err != nil {
		t.Fatal(err)
	}
	e.mustOpen(t, "i3")
	e.ahead.Add(int64(6 * time.Minute))
	lazyWait(t, "the idle expiry", func() bool { return e.held() == 0 })
	e.wantNothingLeft(t)
	e.mustOpen(t, "i4")
	e.mustOpen(t, "i5")
}

// TestInspectorNoRoom: an inspector needs a vCPU, 512 MiB and a CID of the
// node, and gives each back.
func TestInspectorNoRoom(t *testing.T) {
	for name, configure := range map[string]func(*Config){
		"vcpus":  func(cfg *Config) { cfg.Capacity = &nodev1.Resources{Vcpus: 1, MemoryMib: 4096, DiskGib: 100} },
		"memory": func(cfg *Config) { cfg.Capacity = &nodev1.Resources{Vcpus: 8, MemoryMib: 1000, DiskGib: 100} },
		"cids":   func(cfg *Config) { cfg.MinCID, cfg.MaxCID = 7, 7 },
	} {
		t.Run(name, func(t *testing.T) {
			e := newInspectorEnv(t, inspectorOptions{configure: configure})
			e.mustOpen(t, "i1")
			if _, err := e.open(t.Context(), "i2"); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("open without room: %v", err)
			}
			if err := e.shut(t.Context(), "i1"); err != nil {
				t.Fatal(err)
			}
			e.mustOpen(t, "i2")
		})
	}
}

// TestInspectorExpiry: a call in flight keeps an inspector past its idle time;
// the lifetime ends it whatever its calls, which get UNAVAILABLE.
func TestInspectorExpiry(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	started := make(chan struct{})
	e.guest.setTree(func(_ *guestv1.TreeRequest, s grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
		close(started)
		<-s.Context().Done()
		return s.Context().Err()
	})
	e.mustOpen(t, "i1")
	done := make(chan error, 1)
	go func() { _, err := e.tree(t.Context(), "i1", 0); done <- err }()
	<-started
	e.ahead.Store(int64(20 * time.Minute))
	select {
	case err := <-done:
		t.Fatalf("the call ended with the idle time: %v", err)
	case <-time.After(100 * time.Millisecond): // 20 ticks
	}
	if e.held() != 1 {
		t.Fatal("the idle time ended an inspector with a call in flight")
	}
	e.ahead.Store(int64(31 * time.Minute))
	if err := <-done; status.Code(err) != codes.Unavailable {
		t.Errorf("a call past the lifetime: %v, want UNAVAILABLE", err)
	}
	lazyWait(t, "the lifetime's end", func() bool { return e.held() == 0 })
	e.wantNothingLeft(t)
}

// TestInspectorCloseEndsCalls: calls in flight end with UNAVAILABLE.
func TestInspectorCloseEndsCalls(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	started := make(chan struct{})
	e.guest.setTree(func(_ *guestv1.TreeRequest, s grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
		close(started)
		<-s.Context().Done()
		return s.Context().Err()
	})
	e.mustOpen(t, "i1")
	done := make(chan error, 1)
	go func() { _, err := e.tree(t.Context(), "i1", 0); done <- err }()
	<-started
	if err := e.shut(t.Context(), "i1"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; status.Code(err) != codes.Unavailable {
		t.Errorf("the call: %v, want UNAVAILABLE", err)
	}
	e.wantNothingLeft(t)
}

// TestInspectorCloseFencesBoot: the open in flight is ABORTED and leaves
// nothing, and the id is free again.
func TestInspectorCloseFencesBoot(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	release := e.guest.holdPing()
	defer release()
	done := make(chan error, 1)
	go func() { _, err := e.open(t.Context(), "i1"); done <- err }()
	lazyWait(t, "the launch", func() bool { return len(e.specs()) == 1 })
	if err := e.shut(t.Context(), "i1"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; status.Code(err) != codes.Aborted {
		t.Errorf("the fenced open: %v, want ABORTED", err)
	}
	e.wantNothingLeft(t)
	release()
	e.mustOpen(t, "i1")
}

// TestInspectorBootFailures: every step that can fail gives everything back.
func TestInspectorBootFailures(t *testing.T) {
	boom := errors.New("boom")
	for _, tt := range []struct {
		name      string
		configure func(*Config)
		setup     func(e *inspectorEnv)
		want      codes.Code
	}{
		{name: "no launch", setup: func(e *inspectorEnv) { e.jail.noRunErr = boom }, want: codes.Internal},
		{name: "no launch, record kept", setup: func(e *inspectorEnv) { e.jail.noRunErr, e.jail.retainOnNoRun = boom, true }, want: codes.Internal},
		{name: "error with a child", setup: func(e *inspectorEnv) { e.jail.postErr = boom }, want: codes.Internal},
		{name: "vsock", configure: func(cfg *Config) { cfg.jailVsock = func() (*os.File, error) { return nil, boom } }, want: codes.Internal},
		{name: "guest dial", setup: func(e *inspectorEnv) { e.guest.dialErr = boom }, want: codes.Internal},
		{name: "console", configure: func(cfg *Config) {
			cfg.consoleConnect = func(context.Context, consoleTarget) (io.ReadCloser, error) { return nil, boom }
		}, want: codes.Internal},
		{name: "silent guest", configure: func(cfg *Config) { cfg.BootTimeout = 300 * time.Millisecond },
			setup: func(e *inspectorEnv) { e.guest.holdPing() }, want: codes.DeadlineExceeded},
		{name: "QEMU dies", setup: func(e *inspectorEnv) {
			e.guest.holdPing()
			e.jail.onStartInspector = func(jailer.InspectorSpec) { _ = e.jail.lastRun().cmd.Process.Kill() }
		}, want: codes.Internal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newInspectorEnv(t, inspectorOptions{configure: tt.configure})
			if tt.setup != nil {
				tt.setup(e)
			}
			if _, err := e.open(t.Context(), "i1"); status.Code(err) != tt.want {
				t.Errorf("OpenInspector: %v, want %s", err, tt.want)
			}
			e.wantNothingLeft(t)
		})
	}
}

// TestInspectorLostChunk: a chunk the store cannot deliver ends the inspector.
// The read behind it is never answered with an error the guest could take for
// a damaged disk.
func TestInspectorLostChunk(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{configure: func(cfg *Config) { cfg.LazyFetchTimeout = 200 * time.Millisecond }})
	e.store.mu.Lock()
	e.store.failPrefix = "chunks/"
	e.store.mu.Unlock()
	e.mustOpen(t, "i1")
	_, err := e.readChunk(t.Context(), 5)
	if err == nil {
		t.Fatal("a lost chunk was read")
	}
	if remote, ok := errors.AsType[*nbd.Error](err); ok {
		t.Fatalf("the read was answered with %v; want the connection to end", remote)
	}
	lazyWait(t, "the inspector's end", func() bool { return e.held() == 0 })
	e.wantNothingLeft(t)
}

// TestInspectorExit: a QEMU that dies ends its inspector.
func TestInspectorExit(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	e.mustOpen(t, "i1")
	if err := e.jail.lastRun().cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	lazyWait(t, "the inspector's end", func() bool { return e.held() == 0 })
	e.wantNothingLeft(t)
}

// TestInspectorConsole: the node drains the console of the attempt's own QEMU,
// which it names by pid and by the uid of the jail record, into the attempt's
// serial log.
func TestInspectorConsole(t *testing.T) {
	con := &inspectorConsole{}
	e := newInspectorEnv(t, inspectorOptions{configure: func(cfg *Config) { cfg.consoleConnect = con.connect }})
	e.mustOpen(t, "i1")
	target, guest := con.attached(t)
	spec := e.specs()[0]
	rec, ok := e.jail.Record(jailer.InspectorID(spec.Attempt))
	if !ok {
		t.Fatal("no jail record")
	}
	if want := filepath.Join(spec.ControlDir.Name(), "tty.sock"); target.path != want || target.pid != rec.PID || target.uid != rec.UID {
		t.Errorf("attached to %s of pid %d uid %d, want %s of pid %d uid %d", target.path, target.pid, target.uid, want, rec.PID, rec.UID)
	}
	const text = "a line of the guest\n"
	if _, err := io.WriteString(guest, text); err != nil {
		t.Fatal(err)
	}
	log := spec.SerialLog.Name()
	consoleTestUntil(t, "the guest's line in the log", func() bool { return string(consoleTestRead(t, log)) == text })
	if err := e.shut(t.Context(), "i1"); err != nil {
		t.Fatal(err)
	}
	e.wantNothingLeft(t)
}

// TestInspectorFullLog: a guest that writes more than its serial log holds is
// ended, also while it boots. The log keeps the first 256 KiB, nothing of it
// reaches the node's own log, and the node drains the console until QEMU is
// gone, however long that takes: the guest never waits.
func TestInspectorFullLog(t *testing.T) {
	const bound = 256 << 10
	for _, tt := range []struct {
		name              string
		booting, survives bool
	}{
		{name: "ready"},
		{name: "booting", booting: true},
		{name: "kill does nothing", survives: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			con, logs := &inspectorConsole{}, &lazyKVMLog{}
			e := newInspectorEnv(t, inspectorOptions{configure: func(cfg *Config) {
				cfg.consoleConnect = con.connect
				cfg.Log = slog.New(slog.NewJSONHandler(logs, nil))
				if tt.survives {
					cfg.jailCleanup = 50 * time.Millisecond
				}
			}})
			e.jail.mu.Lock()
			e.jail.killNoop = tt.survives
			e.jail.mu.Unlock()
			opened := make(chan error, 1)
			if tt.booting {
				defer e.guest.holdPing()()
				go func() { _, err := e.open(t.Context(), "i1"); opened <- err }()
			} else {
				e.mustOpen(t, "i1")
			}
			_, guest := con.attached(t)
			// Held open, the log can still be read once it is removed.
			log, err := os.Open(e.specs()[0].SerialLog.Name())
			if err != nil {
				t.Fatal(err)
			}
			defer log.Close()

			sent := append([]byte(consoleMarker), consoleTestBytes(8*bound)...)
			if err := guest.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
				t.Fatal(err)
			}
			n, err := guest.Write(sent)
			switch {
			case errors.Is(err, os.ErrDeadlineExceeded):
				t.Fatalf("the guest waited for the node after %d bytes", n)
			case tt.survives && err != nil:
				t.Errorf("the node left the console of a running QEMU after %d bytes: %v", n, err)
			case !tt.survives && err != nil && !errors.Is(err, io.ErrClosedPipe): // its QEMU was killed
				t.Error(err)
			}
			if tt.survives {
				e.jail.mu.Lock()
				run := e.jail.runs[len(e.jail.runs)-1]
				e.jail.mu.Unlock()
				run.mu.Lock()
				run.killNoop = false
				run.mu.Unlock()
			}
			if tt.booting {
				if err := <-opened; status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "its serial log is full") {
					t.Errorf("the open: %v", err)
				}
			}
			lazyWait(t, "the inspector's end", func() bool { return e.held() == 0 })
			e.wantNothingLeft(t)
			if con.left.Load() {
				t.Error("the node left the console before its QEMU was gone")
			}
			if got, err := io.ReadAll(log); err != nil || !bytes.Equal(got, sent[:bound]) {
				t.Errorf("the log has %d bytes, the start of the output: %t (%v); want its first %d", len(got), bytes.HasPrefix(sent, got), err, bound)
			}
			for _, want := range []string{`"reason":"its serial log is full"`, `"msg":"node: console output dropped","inspector":"i1",`} {
				consoleTestUntil(t, "the node to log "+want, func() bool { return strings.Contains(logs.tail(1<<22), want) })
			}
			if strings.Contains(logs.tail(1<<22), consoleMarker) {
				t.Error("a log line of the node carries the guest's output")
			}
		})
	}
}

// TestInspectorUncleanable: whatever cannot be proven gone keeps its capacity,
// its CID and its jail record, and Close says so. The node tries again and
// frees them once it can; if it stops first, the record is what the next start
// settles or refuses over (TestNewSettlesInspectors).
func TestInspectorUncleanable(t *testing.T) {
	stuck := errors.New("release refused")
	for _, tt := range []struct {
		name        string
		stick, free func(e *inspectorEnv)
		boot        bool // it fails in a boot, not in a close
	}{
		{name: "release fails",
			stick: func(e *inspectorEnv) { e.jail.releaseErr = stuck },
			free:  func(e *inspectorEnv) { e.jail.releaseErr = nil }},
		{name: "kill does nothing",
			stick: func(e *inspectorEnv) { e.jail.killNoop = true },
			free: func(e *inspectorEnv) {
				run := e.jail.runs[len(e.jail.runs)-1]
				run.mu.Lock()
				run.killNoop = false
				run.mu.Unlock()
			}},
		{name: "failed launch, record kept, release fails", boot: true,
			stick: func(e *inspectorEnv) { e.jail.noRunErr, e.jail.retainOnNoRun, e.jail.releaseErr = stuck, true, stuck },
			free:  func(e *inspectorEnv) { e.jail.noRunErr, e.jail.releaseErr = nil, nil }},
		{name: "launch error with a child, release fails", boot: true,
			stick: func(e *inspectorEnv) { e.jail.postErr, e.jail.releaseErr = stuck, stuck },
			free:  func(e *inspectorEnv) { e.jail.postErr, e.jail.releaseErr = nil, nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newInspectorEnv(t, inspectorOptions{configure: func(cfg *Config) { cfg.jailCleanup = 50 * time.Millisecond }})
			set := func(f func(*inspectorEnv)) {
				e.jail.mu.Lock()
				defer e.jail.mu.Unlock()
				f(e)
			}
			set(tt.stick)
			if _, err := e.open(t.Context(), "i1"); tt.boot != (err != nil) {
				t.Fatalf("OpenInspector: %v", err)
			}
			if err := e.shut(t.Context(), "i1"); status.Code(err) != codes.Internal {
				t.Errorf("CloseInspector: %v, want INTERNAL", err)
			}
			if got := e.reserved(); got != (resources{vcpus: 1, memoryMib: 512}) || e.held() != 1 || len(e.jail.Records()) != 1 {
				t.Errorf("held capacity %+v, %d inspectors, %d records; want all kept", got, e.held(), len(e.jail.Records()))
			}
			if _, err := e.open(t.Context(), "i1"); err == nil {
				t.Error("a stuck inspector's id was opened again")
			}
			set(tt.free)
			lazyWait(t, "a later try", func() bool { return e.held() == 0 })
			e.wantNothingLeft(t)
		})
	}
}

// TestInspectorShutdown: a clean stop of the node leaves no inspector.
func TestInspectorShutdown(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	e.mustOpen(t, "i1")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := e.mgr().Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	e.wantNothingLeft(t)
	if _, err := e.open(t.Context(), "i2"); status.Code(err) != codes.Unavailable {
		t.Errorf("open after the shutdown: %v", err)
	}
}

// TestInspectorImages: the base disk is always the manifest's image; kernel
// and initramfs are its own when it has them, else the default image's, else
// those of the first image that has them.
func TestInspectorImages(t *testing.T) {
	const older, newer = "a-old", "b-new"
	for _, tt := range []struct {
		name string
		with []string // the images with the initramfs
		boot string
	}{
		{"its own", []string{older, newer, testImageID}, older},
		{"the default image's", []string{newer, testImageID}, testImageID},
		{"the first that has it", []string{newer}, newer},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newInspectorEnv(t, inspectorOptions{prepare: func(t *testing.T, imageDir string) {
				jailWriteImage(t, imageDir, older)
				jailWriteImage(t, imageDir, newer)
				for _, id := range tt.with {
					inspectorAddArtifact(t, imageDir, id)
				}
			}})
			images := e.mgr().images
			e.key, e.man = e.manifest(t, 1, nil, []uint64{1}, func(m *snapformat.Manifest) {
				m.Image, m.ImageSHA256 = older, images[older].RootSHA256
			})
			if ins := e.mustOpen(t, "i1"); ins.GetImage() != older {
				t.Errorf("image %q, want %q", ins.GetImage(), older)
			}
			spec := e.specs()[0]
			for _, f := range []struct {
				file        *os.File
				image, name string
			}{{spec.Base, older, "root.qcow2"}, {spec.Kernel, tt.boot, "kernel"}, {spec.Initramfs, tt.boot, storage.InspectorArtifact}} {
				if want := filepath.Join(images[f.image].Dir, f.name); f.file.Name() != want {
					t.Errorf("%s opened from %s, want %s", f.name, f.file.Name(), want)
				}
			}
		})
	}
}

// TestInspectorTree: the node forwards the guest's entries in order, marks the
// system files itself and sends the summary last.
func TestInspectorTree(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	var limit atomic.Uint32
	in := []*nodev1.InspectEntry{
		inspectorFile("/a/z", 3), inspectorFile("/a-b", 0), inspectorFile("/etc/ld.so.cache", 7), inspectorFile("/etc/machine-id", 33),
		inspectorLink("/home/user/l", "../x"), inspectorFile("/var/.updated", 1),
	}
	in[1].System = true // the guest's word counts for nothing
	e.guest.setTree(func(req *guestv1.TreeRequest, s grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
		limit.Store(req.GetMaxEntries())
		for _, entry := range in {
			if err := s.Send(inspectorEntry(entry)); err != nil {
				return err
			}
		}
		return s.Send(inspectorSummary(&nodev1.InspectSummary{FileCount: 6, TotalBytes: 44, SkippedBase: 5, SkippedOther: 2, Unreadable: 1}))
	})
	e.mustOpen(t, "i1")
	got, err := e.tree(t.Context(), "i1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if limit.Load() != 1_000_000 {
		t.Errorf("max_entries 0 reached the guest as %d", limit.Load())
	}
	if len(got) != 7 {
		t.Fatalf("%d messages, want 7", len(got))
	}
	for i, entry := range in {
		want := proto.CloneOf(entry)
		want.System = i == 2 || i == 3 || i == 5
		if !proto.Equal(got[i].GetEntry(), want) {
			t.Errorf("message %d = %v, want %v", i, got[i], want)
		}
	}
	if s := got[6].GetSummary(); s.GetFileCount() != 6 || s.GetTotalBytes() != 44 || s.GetSkippedBase() != 5 || s.GetSkippedOther() != 2 || s.GetUnreadable() != 1 || s.GetTruncated() {
		t.Errorf("summary %v", s)
	}
}

// TestInspectorHostileTree: the first message that breaks the contract ends
// the call with INTERNAL and is not forwarded; what came before it was.
func TestInspectorHostileTree(t *testing.T) {
	e := newInspectorEnv(t, inspectorOptions{})
	e.mustOpen(t, "i1")
	good := inspectorEntry(inspectorFile("/b", 1))
	done := inspectorSummary(&nodev1.InspectSummary{FileCount: 1, TotalBytes: 1})
	change := func(f func(*nodev1.InspectEntry)) *nodev1.InspectTreeResponse {
		entry := inspectorFile("/c", 1)
		f(entry)
		return inspectorEntry(entry)
	}
	path := func(p string) *nodev1.InspectTreeResponse {
		return change(func(e *nodev1.InspectEntry) { e.Path = p })
	}
	const badPath, badTarget = "an entry with a bad path", "a symlink with a bad target"
	for _, tt := range []struct {
		name string
		msgs []*nodev1.InspectTreeResponse // after the good entry
		want string
	}{
		{"relative path", []*nodev1.InspectTreeResponse{path("c")}, badPath},
		{"empty path", []*nodev1.InspectTreeResponse{path("")}, badPath},
		{"the root", []*nodev1.InspectTreeResponse{path("/")}, badPath},
		{"dot dot", []*nodev1.InspectTreeResponse{path("/c/../../etc")}, badPath},
		{"double slash", []*nodev1.InspectTreeResponse{path("/c//d")}, badPath},
		{"trailing slash", []*nodev1.InspectTreeResponse{path("/c/")}, badPath},
		{"NUL in a path", []*nodev1.InspectTreeResponse{path("/c\x00d")}, badPath},
		{"long path", []*nodev1.InspectTreeResponse{path("/" + strings.Repeat("c", 4096))}, badPath},
		{"same path again", []*nodev1.InspectTreeResponse{good}, "entries out of order or repeated"},
		{"earlier path", []*nodev1.InspectTreeResponse{path("/a")}, "entries out of order or repeated"},
		{"below a file", []*nodev1.InspectTreeResponse{path("/b/c")}, "an entry below another entry"},
		{"mode", []*nodev1.InspectTreeResponse{change(func(e *nodev1.InspectEntry) { e.Mode = 0o100644 })}, "an entry with a bad mode"},
		{"size", []*nodev1.InspectTreeResponse{change(func(e *nodev1.InspectEntry) { e.Size = math.MaxInt64 + 1 })}, "an entry with a bad size"},
		{"no kind", []*nodev1.InspectTreeResponse{change(func(e *nodev1.InspectEntry) { e.Kind = 0 })}, "an entry of an unknown kind"},
		{"new kind", []*nodev1.InspectTreeResponse{change(func(e *nodev1.InspectEntry) { e.Kind = 3 })}, "an entry of an unknown kind"},
		{"file with a target", []*nodev1.InspectTreeResponse{change(func(e *nodev1.InspectEntry) { e.LinkTarget = "x" })}, "a regular file with a link target"},
		{"no target", []*nodev1.InspectTreeResponse{inspectorEntry(inspectorLink("/c", ""))}, badTarget},
		{"long target", []*nodev1.InspectTreeResponse{inspectorEntry(inspectorLink("/c", strings.Repeat("x", 4097)))}, badTarget},
		{"NUL in a target", []*nodev1.InspectTreeResponse{inspectorEntry(inspectorLink("/c", "x\x00"))}, badTarget},
		{"target size", []*nodev1.InspectTreeResponse{change(func(e *nodev1.InspectEntry) {
			e.Kind, e.LinkTarget, e.Size = nodev1.EntryKind_ENTRY_KIND_SYMLINK, "xyz", 4
		})}, "a symlink whose size is not its target's"},
		{"more than asked", []*nodev1.InspectTreeResponse{path("/c"), path("/d")}, "more than 2 entries"},
		{"empty message", []*nodev1.InspectTreeResponse{{}}, "neither an entry nor a summary"},
		{"no summary", nil, "the tree ended without a summary"},
		{"file count", []*nodev1.InspectTreeResponse{inspectorSummary(&nodev1.InspectSummary{FileCount: 2, TotalBytes: 1})}, "another number of entries"},
		{"total bytes", []*nodev1.InspectTreeResponse{inspectorSummary(&nodev1.InspectSummary{FileCount: 1, TotalBytes: 2})}, "another number of bytes"},
		{"truncated early", []*nodev1.InspectTreeResponse{inspectorSummary(&nodev1.InspectSummary{FileCount: 1, TotalBytes: 1, Truncated: true})}, "truncated before max_entries"},
		{"entry after the summary", []*nodev1.InspectTreeResponse{done, path("/c")}, "a message after the summary"},
		{"two summaries", []*nodev1.InspectTreeResponse{done, done}, "a message after the summary"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e.guest.setTree(func(_ *guestv1.TreeRequest, s grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
				for _, m := range append([]*nodev1.InspectTreeResponse{good}, tt.msgs...) {
					if err := s.Send(m); err != nil {
						return err
					}
				}
				return nil
			})
			got, err := e.tree(t.Context(), "i1", 2)
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("InspectTree: %v, want INTERNAL with %q", err, tt.want)
			}
			forwarded := 1
			if tt.name == "more than asked" {
				forwarded = 2
			}
			if len(got) != forwarded || got[0].GetEntry().GetPath() != "/b" {
				t.Errorf("forwarded %v, want the %d good entries alone", got, forwarded)
			}
		})
	}
	t.Run("guest status", func(t *testing.T) {
		// Nothing of a hostile status goes through: not its code, its message
		// or its details.
		e.guest.setTree(func(*guestv1.TreeRequest, grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
			st, err := status.New(codes.NotFound, "secret of the guest").
				WithDetails(&nodev1.InspectError{Reason: nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR})
			if err != nil {
				return err
			}
			return st.Err()
		})
		_, err := e.tree(t.Context(), "i1", 2)
		if st := status.Convert(err); st.Code() != codes.Internal || strings.Contains(st.Message(), "secret") || len(st.Details()) != 0 {
			t.Errorf("InspectTree: %v", err)
		}
	})
	if n := e.held(); n != 1 {
		t.Errorf("%d inspectors after the bad answers, want 1", n)
	}
}

// TestTreeCheckText: protobuf refuses text that is not UTF-8 on the way in;
// the check does not count on it. Unknown fields are not forwarded either.
func TestTreeCheckText(t *testing.T) {
	for _, entry := range []*nodev1.InspectEntry{inspectorFile("/\xff", 1), inspectorLink("/l", "\xff")} {
		if got, err := (&treeCheck{limit: 1}).next(inspectorEntry(entry)); err == nil {
			t.Errorf("entry %q accepted as %v", entry.GetPath(), got)
		}
	}
	entry := inspectorFile("/f", 1)
	entry.ProtoReflect().SetUnknown([]byte{0xf8, 0x3f, 0x01}) // field 1023, varint 1
	got, err := (&treeCheck{limit: 1}).next(inspectorEntry(entry))
	if err != nil || len(got.ProtoReflect().GetUnknown()) != 0 {
		t.Errorf("entry %v, %v; want it without unknown fields", got, err)
	}
	big := treeCheck{limit: 3}
	for _, p := range []string{"/a", "/b", "/c"} {
		if _, err := big.next(inspectorEntry(inspectorFile(p, math.MaxInt64))); err != nil {
			t.Fatal(err)
		}
	}
	if big.bytes != math.MaxUint64 {
		t.Errorf("total of three huge files = %d, want it to stop at the top", big.bytes)
	}
}

// TestCompareWalk: the order of a depth-first walk by name.
func TestCompareWalk(t *testing.T) {
	want := []string{"/a", "/a/a", "/a/b/c", "/a/b.c", "/a!", "/a-b", "/a.txt", "/a0", "/b"}
	if got := slices.SortedFunc(slices.Values([]string{"/b", "/a0", "/a.txt", "/a-b", "/a!", "/a/b.c", "/a/b/c", "/a/a", "/a"}), compareWalk); !slices.Equal(got, want) {
		t.Errorf("order %q, want %q", got, want)
	}
}

// TestNewSettlesInspectors: a start deletes what an earlier process left. What
// cannot be proven gone, or is not the node's, refuses the start.
func TestNewSettlesInspectors(t *testing.T) {
	attempt := uuid.NewV7().String()
	ref := jailer.Ref{SandboxID: jailer.InspectorID(attempt), Attempt: attempt}
	scratch := func(t *testing.T, cfg *Config) *JailReclaimer {
		t.Helper()
		if err := os.Chmod(cfg.DataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(cfg.ImageDir, 0o755); err != nil { // see newInspectorEnv
			t.Fatal(err)
		}
		rc, err := NewJailReclaimer(t.Context(), cfg.DataDir, cfg.ImageDir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { rc.Close() })
		cfg.JailScratch = rc
		return rc
	}
	t.Run("clean", func(t *testing.T) {
		fj := newFakeJail(t)
		var settled atomic.Int64
		fj.settleInspectors = func(context.Context) (jailer.ToolReport, error) {
			settled.Add(1)
			return jailer.ToolReport{Settled: []jailer.Ref{ref}}, nil
		}
		var dir string
		newJailedHarness(t, jailedOptions{jail: fj, configure: func(cfg *Config) {
			rc := scratch(t, cfg)
			// A node that died before the jailer had a record.
			control, serial, err := rc.InspectorScratch(t.Context(), attempt)
			if err != nil {
				t.Fatal(err)
			}
			control.Close()
			serial.Close()
			dir = filepath.Join(cfg.DataDir, InspectorDirName)
		}})
		if settled.Load() != 1 {
			t.Errorf("SettleInspectors ran %d times", settled.Load())
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("scratch left: %v, %v", entries, err)
		}
	})
	t.Run("retained", func(t *testing.T) {
		fj := newFakeJail(t)
		fj.settleInspectors = func(context.Context) (jailer.ToolReport, error) {
			return jailer.ToolReport{Retained: []jailer.Ref{ref}}, nil
		}
		jailNewFails(t, fj, "", nil, "retained inspector jail reservation "+ref.SandboxID+" attempt "+attempt)
	})
	t.Run("settle error", func(t *testing.T) {
		fj := newFakeJail(t)
		fj.settleInspectors = func(context.Context) (jailer.ToolReport, error) {
			return jailer.ToolReport{}, errors.New("no cgroup")
		}
		jailNewFails(t, fj, "", nil, "settle inspectors: no cgroup")
	})
	t.Run("foreign scratch", func(t *testing.T) {
		jailNewFails(t, newFakeJail(t), "", nil, `foreign entry "notes"`, func(cfg *Config) {
			scratch(t, cfg)
			if err := os.WriteFile(filepath.Join(cfg.DataDir, InspectorDirName, "notes"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("too many allowed", func(t *testing.T) {
		jailNewFails(t, newFakeJail(t), "", nil, "InspectorsMax 65 is above 64", func(cfg *Config) { cfg.InspectorsMax = MaxInspectors + 1 })
	})
}

// TestInspectorReclaim: the inspector kind's reclaim removes exactly the
// attempt's own scratch, tty.sock and lazy.sock included, and refuses anything
// else.
func TestInspectorReclaim(t *testing.T) {
	setup := func(t *testing.T) (*JailReclaimer, jailer.Record, string) {
		t.Helper()
		data := jailShortDir(t)
		if err := os.Chmod(data, 0o700); err != nil {
			t.Fatal(err)
		}
		rc, err := NewJailReclaimer(t.Context(), data, jailImagesDir(t))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { rc.Close() })
		attempt := uuid.NewV7().String()
		control, serial, err := rc.InspectorScratch(t.Context(), attempt)
		if err != nil {
			t.Fatal(err)
		}
		defer control.Close()
		defer serial.Close()
		ci, _ := identityFile(control)
		si, _ := identityFile(serial)
		return rc, jailer.Record{SandboxID: jailer.InspectorID(attempt), Attempt: attempt, Kind: jailer.KindInspector, UID: uint32(os.Getuid()),
			ControlDev: ci.Dev, ControlIno: ci.Ino, LogDev: si.Dev, LogIno: si.Ino}, filepath.Join(data, InspectorDirName)
	}
	socket := func(t *testing.T, path string) {
		t.Helper()
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		ln.SetUnlinkOnClose(false)
		ln.Close()
	}
	t.Run("own scratch", func(t *testing.T) {
		rc, rec, dir := setup(t)
		for _, name := range []string{qemu.QMPFilename, qemu.SerialSocketFilename, storage.LazySocketName} {
			socket(t, filepath.Join(dir, rec.Attempt+probeControlSuffix, name))
		}
		for range 2 { // a second reclaim finds nothing to do
			if err := rc.Reclaim(t.Context(), rec); err != nil {
				t.Fatal(err)
			}
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("left %v, %v", entries, err)
		}
	})
	for name, spoil := range map[string]func(t *testing.T, rec *jailer.Record, control string){
		"another id":   func(_ *testing.T, rec *jailer.Record, _ string) { rec.SandboxID = jailer.ProbeID },
		"replaced log": func(_ *testing.T, rec *jailer.Record, _ string) { rec.LogIno++ },
		"foreign socket": func(t *testing.T, _ *jailer.Record, control string) {
			socket(t, filepath.Join(control, storage.NBDSocketName))
		},
	} {
		t.Run(name, func(t *testing.T) {
			rc, rec, dir := setup(t)
			spoil(t, &rec, filepath.Join(dir, rec.Attempt+probeControlSuffix))
			before := jailTree(t, dir)
			if err := rc.Reclaim(t.Context(), rec); err == nil {
				t.Fatal("reclaimed")
			}
			if after := jailTree(t, dir); len(after) != len(before) {
				t.Errorf("a refused reclaim changed the directory: %v, then %v", before, after)
			}
		})
	}
}
