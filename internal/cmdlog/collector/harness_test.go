package collector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const testNode = "node-a"

// syncBuffer collects log lines from many goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// env is one fake node, one index and one object store. Collectors are
// processes started on it.
type env struct {
	t    *testing.T
	ix   index
	mem  *memstore.Store
	fake *nodefake.Node
	root string // the fake's directory
	node func() (nodev1.NodeClient, error)
	logs *syncBuffer
}

// newEnv starts a fake node served directly over a local connection.
func newEnv(t *testing.T, ix index) *env {
	t.Helper()
	e := &env{t: t, ix: ix, mem: memstore.New(), root: t.TempDir(), logs: &syncBuffer{}}
	e.fake = nodefake.New(testNode, e.root)
	e.fake.OutputFlushAge = 10 * time.Millisecond
	e.serve(e.fake)
	return e
}

// serve makes node the one that everything in the test talks to: the fake, or the
// fake with some calls changed.
func (e *env) serve(node nodev1.NodeServer) {
	e.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		e.t.Fatal(err)
	}
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, node)
	go srv.Serve(ln)
	e.t.Cleanup(srv.Stop)
	cc, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { cc.Close() })
	client := nodev1.NewNodeClient(cc)
	e.node = func() (nodev1.NodeClient, error) { return client, nil }
}

// overLink puts the fake behind a real node link instead.
func (e *env) overLink() {
	e.t.Helper()
	quiet := slog.New(slog.DiscardHandler)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		e.t.Fatal(err)
	}
	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, quiet)
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	e.fake.Register(srv)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { hub.Serve(ctx, ln) })
	wg.Go(func() {
		nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: ln.Addr().String(), NodeID: testNode, Token: "t", Log: quiet,
			MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}, srv)
	})
	e.t.Cleanup(func() { cancel(); wg.Wait() })
	e.node = func() (nodev1.NodeClient, error) {
		l, ok := hub.Get(testNode)
		if !ok {
			return nil, errors.New("no link")
		}
		return l.Client, nil
	}
	waitUntil(e.t, "the node link", func() bool { _, ok := hub.Get(testNode); return ok })
}

// --- The collector's process --------------------------------------------------------

// process is one collector with everything it talks to wrapped, so that a test
// can watch, delay or fail a call, and can kill the process: after kill no call
// of it has any effect any more, as after kill -9. The collector itself has no
// code for this.
type process struct {
	e    *env
	c    *Collector
	stop context.CancelFunc
	done chan struct{}
	dead atomic.Bool

	// Hooks, set before start. The before hooks may block or fail the call,
	// the after hooks run once it took effect.
	beforePut    func(ctx context.Context, key string) error
	afterPut     func(key string)
	beforeAppend func(ctx context.Context, p db.AppendSegmentParams) error
	afterAppend  func(p db.AppendSegmentParams) error
	beforeLease  func() error                   // acquire and renew
	beforeAck    func(a *nodev1.OutputAck) bool // false: lost on the way
	afterAck     func(a *nodev1.OutputAck)
	read         func(req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error)
	listErr      error
	event        func(ev *nodev1.OutputEvent) // may change it

	// lostPut runs in PutIfAbsent once the object is written, after afterPut;
	// its error is what the caller gets: a commit whose answer was lost.
	lostPut       func(key string) error
	beforeLookup  func(sandbox string) error // in OutputCommand, before the store
	beforeUnspool func() error               // in UnspoolSegment, before the store
	onSpooled     func()                     // in SpooledAfter: the mover reads the spool

	puts, lookups atomic.Int64
}

// fast are options with short times and no budget; mod changes them.
func (e *env) process(mod func(*Options)) *process {
	e.t.Helper()
	p := &process{e: e, done: make(chan struct{})}
	o := Options{
		Nodes: func(context.Context) ([]string, error) { return []string{testNode}, nil },
		Dial: func(string) (NodeClient, error) {
			client, err := e.node()
			if err != nil {
				return nil, err
			}
			return &procClient{NodeClient: client, p: p}, nil
		},
		Store: &procStore{Store: e.ix, p: p}, Objects: &procObjects{Store: e.mem, p: p},
		Logger:       slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		HourlyBudget: -1,
		FlushDelay:   5 * time.Millisecond, NodeRefresh: 20 * time.Millisecond,
		LeaseTTL: 2 * time.Second, LeaseRenew: 100 * time.Millisecond,
		MinBackoff: 5 * time.Millisecond, MaxBackoff: 50 * time.Millisecond, AbortedDelay: 20 * time.Millisecond,
		UnimplementedRetry: 50 * time.Millisecond,
		PutTimeout:         time.Second, PutRetryDelay: 2 * time.Millisecond, StoreProbe: 50 * time.Millisecond,
		RetryDelay: 5 * time.Millisecond, MaxRetryDelay: 20 * time.Millisecond,
		DrainTimeout: time.Second, MoveInterval: 20 * time.Millisecond, MoveSkip: 100 * time.Millisecond,
	}
	if mod != nil {
		mod(&o)
	}
	c, err := New(o)
	if err != nil {
		e.t.Fatal(err)
	}
	p.c = c
	return p
}

// start runs the process until the test ends, stop or kill.
func (p *process) start() *process {
	ctx, cancel := context.WithCancel(context.Background())
	p.stop = cancel
	go func() {
		defer close(p.done)
		p.c.Run(ctx)
	}()
	p.e.t.Cleanup(func() { cancel(); <-p.done })
	return p
}

// end stops the process the ordinary way and waits for it.
func (p *process) end() {
	p.stop()
	<-p.done
}

// kill is kill -9. Safe to call from a hook.
func (p *process) kill() {
	p.dead.Store(true)
	p.stop()
}

var errDead = errors.New("the process is dead")

type procStore struct {
	Store
	p *process
}

func (s *procStore) AcquireCollector(ctx context.Context, node, holder string, ttl time.Duration) (db.CollectorLease, error) {
	if s.p.dead.Load() {
		return db.CollectorLease{}, errDead
	}
	if f := s.p.beforeLease; f != nil {
		if err := f(); err != nil {
			return db.CollectorLease{}, err
		}
	}
	return s.Store.AcquireCollector(ctx, node, holder, ttl)
}

func (s *procStore) RenewCollector(ctx context.Context, node string, token uuid.UUID, ttl time.Duration) (time.Time, error) {
	if s.p.dead.Load() {
		return time.Time{}, errDead
	}
	if f := s.p.beforeLease; f != nil {
		if err := f(); err != nil {
			return time.Time{}, err
		}
	}
	return s.Store.RenewCollector(ctx, node, token, ttl)
}

func (s *procStore) ReleaseCollector(ctx context.Context, node string, token uuid.UUID) error {
	if s.p.dead.Load() {
		return errDead
	}
	return s.Store.ReleaseCollector(ctx, node, token)
}

func (s *procStore) OutputCommand(ctx context.Context, sandbox, command string) (db.OutputCommandState, error) {
	if s.p.dead.Load() {
		return db.OutputCommandState{}, errDead
	}
	s.p.lookups.Add(1)
	if f := s.p.beforeLookup; f != nil {
		if err := f(sandbox); err != nil {
			return db.OutputCommandState{}, err
		}
	}
	return s.Store.OutputCommand(ctx, sandbox, command)
}

func (s *procStore) SpooledAfter(ctx context.Context, after *db.SpoolCursor, limit int) ([]db.OutputSegment, error) {
	if f := s.p.onSpooled; f != nil {
		f()
	}
	return s.Store.SpooledAfter(ctx, after, limit)
}

func (s *procStore) AppendSegment(ctx context.Context, a db.AppendSegmentParams) (int64, error) {
	if s.p.dead.Load() {
		return 0, errDead
	}
	if f := s.p.beforeAppend; f != nil {
		if err := f(ctx, a); err != nil {
			return 0, err
		}
	}
	stored, err := s.Store.AppendSegment(ctx, a)
	if f := s.p.afterAppend; f != nil && err == nil {
		if err := f(a); err != nil {
			return 0, err
		}
	}
	return stored, err
}

func (s *procStore) FinishOutput(ctx context.Context, p db.FinishOutputParams) (db.CommandRecord, error) {
	if s.p.dead.Load() {
		return db.CommandRecord{}, errDead
	}
	return s.Store.FinishOutput(ctx, p)
}

func (s *procStore) UnspoolSegment(ctx context.Context, command string, stream db.OutputStream, start int64, key string) (bool, error) {
	if s.p.dead.Load() {
		return false, errDead
	}
	if f := s.p.beforeUnspool; f != nil {
		if err := f(); err != nil {
			return false, err
		}
	}
	return s.Store.UnspoolSegment(ctx, command, stream, start, key)
}

type procObjects struct {
	objstore.Store
	p *process
}

func (o *procObjects) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) error {
	if o.p.dead.Load() {
		return errDead
	}
	o.p.puts.Add(1)
	if f := o.p.beforePut; f != nil {
		if err := f(ctx, key); err != nil {
			return err
		}
	}
	err := o.Store.PutIfAbsent(ctx, key, r, size)
	if f := o.p.afterPut; f != nil && err == nil {
		f(key)
	}
	if f := o.p.lostPut; f != nil && err == nil {
		return f(key)
	}
	return err
}

func (o *procObjects) Delete(ctx context.Context, key string) error {
	if o.p.dead.Load() {
		return errDead
	}
	return o.Store.Delete(ctx, key)
}

// List yields everything and then listErr, if set: a listing that breaks late.
func (o *procObjects) List(ctx context.Context, prefix string) iter.Seq2[objstore.Info, error] {
	return func(yield func(objstore.Info, error) bool) {
		for info, err := range o.Store.List(ctx, prefix) {
			if !yield(info, err) {
				return
			}
		}
		if o.p.listErr != nil {
			yield(objstore.Info{}, o.p.listErr)
		}
	}
}

type procClient struct {
	nodev1.NodeClient
	p *process
}

func (c *procClient) Close() error { return nil }

func (c *procClient) ReadCommandOutput(ctx context.Context, req *nodev1.ReadCommandOutputRequest, opts ...grpc.CallOption) (*nodev1.ReadCommandOutputResponse, error) {
	if c.p.read != nil {
		return c.p.read(req)
	}
	return c.NodeClient.ReadCommandOutput(ctx, req, opts...)
}

func (c *procClient) CollectOutput(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.OutputAck, nodev1.OutputEvent], error) {
	st, err := c.NodeClient.CollectOutput(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &procStream{BidiStreamingClient: st, p: c.p}, nil
}

type procStream struct {
	grpc.BidiStreamingClient[nodev1.OutputAck, nodev1.OutputEvent]
	p *process
}

func (s *procStream) Recv() (*nodev1.OutputEvent, error) {
	ev, err := s.BidiStreamingClient.Recv()
	if f := s.p.event; f != nil && err == nil {
		f(ev)
	}
	return ev, err
}

func (s *procStream) Send(a *nodev1.OutputAck) error {
	if s.p.dead.Load() {
		return errDead
	}
	if f := s.p.beforeAck; f != nil && !f(a) {
		return nil
	}
	err := s.BidiStreamingClient.Send(a)
	if f := s.p.afterAck; f != nil && err == nil {
		f(a)
	}
	return err
}

// --- Commands on the fake -------------------------------------------------------------

// vm creates a sandbox in the index and its VM on the fake.
func (e *env) vm(owner uuid.UUID) string {
	e.t.Helper()
	id := e.ix.sandbox(owner)
	e.bootVM(id)
	return id
}

func (e *env) bootVM(id string) {
	e.t.Helper()
	client, err := e.node()
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := client.CreateVM(e.t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id, Image: nodefake.Image, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		e.t.Fatalf("CreateVM: %v", err)
	}
}

// file puts data into the VM's home directory.
func (e *env) file(sandbox, name string, data []byte) {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.root, "vms", sandbox, "home", "user", name), data, 0o600); err != nil {
		e.t.Fatal(err)
	}
}

// exec runs a captured command to its end.
func (e *env) exec(sandbox, commandID, command string) {
	e.t.Helper()
	client, err := e.node()
	if err != nil {
		e.t.Fatal(err)
	}
	st, err := client.Exec(e.t.Context(), &nodev1.ExecRequest{
		SandboxId: sandbox, Command: command, TimeoutSeconds: 60, CommandId: commandID,
		Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		e.t.Fatalf("Exec: %v", err)
	}
	for {
		if _, err := st.Recv(); errors.Is(err, io.EOF) {
			return
		} else if err != nil {
			e.t.Fatalf("Exec: %v", err)
		}
	}
}

// detach starts a captured detached process.
func (e *env) detach(sandbox string, pid uint32, commandID, command string) {
	e.t.Helper()
	client, err := e.node()
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := client.StartProcess(e.t.Context(), &nodev1.StartProcessRequest{
		SandboxId: sandbox, ProcessId: pid, Command: command, CommandId: commandID,
		Capture: &nodev1.Capture{Enabled: true},
	}); err != nil {
		e.t.Fatalf("StartProcess: %v", err)
	}
}

// output runs `cat` of data as a new captured command and returns its id.
func (e *env) output(owner uuid.UUID, sandbox string, data []byte) string {
	e.t.Helper()
	id := e.ix.command(owner, sandbox, true)
	e.file(sandbox, id, data)
	e.exec(sandbox, id, "cat "+id)
	return id
}

// --- Results -------------------------------------------------------------------------

// read puts a stream together from its segments and checks that they are
// contiguous from 0. Gaps are returned, and leave zero bytes in the data.
func (e *env) read(command string, stream db.OutputStream) (data []byte, gaps []db.OutputSegment) {
	e.t.Helper()
	for _, s := range e.ix.segments(command) {
		if s.Stream != stream {
			continue
		}
		if s.Start != int64(len(data)) {
			e.t.Fatalf("segment at %d, expected %d", s.Start, len(data))
		}
		if s.Kind == db.SegmentGap {
			gaps = append(gaps, s)
			data = append(data, make([]byte, s.End-s.Start)...)
			continue
		}
		encoded := s.Inline
		if s.ObjectKey != "" {
			r, err := e.mem.Get(e.t.Context(), s.ObjectKey, 0, -1)
			if err != nil {
				e.t.Fatalf("object of the segment at %d: %v", s.Start, err)
			}
			encoded, err = io.ReadAll(r)
			r.Close()
			if err != nil {
				e.t.Fatal(err)
			}
		}
		raw, err := outsegment.Decode(encoded)
		if err != nil {
			e.t.Fatalf("segment at %d: %v", s.Start, err)
		}
		if int64(len(raw)) != s.End-s.Start {
			e.t.Fatalf("segment [%d, %d) holds %d bytes", s.Start, s.End, len(raw))
		}
		data = append(data, raw...)
	}
	return data, gaps
}

// wantStream checks that a stream is stored exactly, without a gap.
func (e *env) wantStream(command string, stream db.OutputStream, want []byte) {
	e.t.Helper()
	got, gaps := e.read(command, stream)
	if len(gaps) > 0 {
		e.t.Fatalf("stream %d has %d gaps, the first %s at %d", stream, len(gaps), gaps[0].GapReason, gaps[0].Start)
	}
	if len(got) != len(want) || sha256.Sum256(got) != sha256.Sum256(want) {
		e.t.Fatalf("stream %d: %d bytes stored, want %d, or other ones", stream, len(got), len(want))
	}
}

// complete waits for the end of a command's output.
func (e *env) complete(command string) db.CommandRecord {
	e.t.Helper()
	waitUntil(e.t, "the output of "+command, func() bool { return e.ix.record(command).OutputCompleteAt != nil })
	return e.ix.record(command)
}

// drained waits until the node holds no journal bytes and no journal: it saw
// the acks.
func (e *env) drained() {
	e.t.Helper()
	waitUntil(e.t, "the node's journals to be released", func() bool { return e.journal() == 0 })
}

func (e *env) journal() uint64 {
	e.t.Helper()
	info, err := e.fake.Info(e.t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		e.t.Fatal(err)
	}
	return info.JournalBytes
}

// holds reports whether the node still has a command's journal.
func (e *env) holds(sandbox, command string) bool {
	_, err := e.fake.ReadCommandOutput(e.t.Context(), &nodev1.ReadCommandOutputRequest{
		SandboxId: sandbox, CommandId: command, Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT, Offset: 1 << 40,
	})
	return err == nil
}

// objects lists the stored keys.
func (e *env) objects() []string {
	e.t.Helper()
	return e.under("")
}

// under lists the stored keys under prefix. Hooks may call it.
func (e *env) under(prefix string) []string {
	e.t.Helper()
	var keys []string
	for info, err := range e.mem.List(context.Background(), prefix) {
		if err != nil {
			e.t.Error(err)
			break
		}
		keys = append(keys, info.Key)
	}
	return keys
}

// noStrays waits until every object has a row.
func (e *env) noStrays(commands ...string) {
	e.t.Helper()
	waitUntil(e.t, "objects without a row to go", func() bool {
		named := map[string]bool{}
		for _, id := range commands {
			for _, s := range e.ix.segments(id) {
				named[s.ObjectKey] = true
			}
		}
		for _, key := range e.objects() {
			if !named[key] {
				return false
			}
		}
		return true
	})
}

func waitUntil(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitOn fails the test when c is not closed or sent on soon.
func waitOn[T any](t *testing.T, what string, c <-chan T) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// noise returns n reproducible bytes that do not compress.
func noise(seed byte, n int) []byte {
	out := make([]byte, 0, n+32)
	sum := sha256.Sum256([]byte{seed})
	for len(out) < n {
		sum = sha256.Sum256(sum[:])
		out = append(out, sum[:]...)
	}
	return out[:n]
}

// forCommand reports whether an object key belongs to the command.
func forCommand(key, command string) bool { return strings.Contains(key, "/"+command+"/") }

func describe(segs []db.OutputSegment) string {
	var b strings.Builder
	for _, s := range segs {
		fmt.Fprintf(&b, " %d[%d,%d)%s%s spooled=%t object=%t", s.Stream, s.Start, s.End, s.Kind, s.GapReason, s.Spooled, s.ObjectKey != "")
	}
	return b.String()
}
