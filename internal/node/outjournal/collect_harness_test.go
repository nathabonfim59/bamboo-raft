package outjournal

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// collServer serves the two RPCs of the collector over a real gRPC server.
type collServer struct {
	nodev1.UnimplementedNodeServer
	s *Store
}

func (c collServer) CollectOutput(stream nodev1.Node_CollectOutputServer) error {
	return c.s.Collect(stream)
}

func (c collServer) ReadCommandOutput(ctx context.Context, req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error) {
	return c.s.ReadCommand(ctx, req)
}

// collPipes is a listener over net.Pipe, which works inside a synctest
// bubble (bufconn does not).
type collPipes struct {
	ch   chan net.Conn
	done chan struct{}
	once sync.Once
}

func (l *collPipes) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *collPipes) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *collPipes) Addr() net.Addr { return &net.UnixAddr{Name: "coll", Net: "pipe"} }
func (l *collPipes) dial(ctx context.Context, _ string) (net.Conn, error) {
	cl, sv := net.Pipe()
	select {
	case l.ch <- sv:
		return cl, nil
	case <-l.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// collEnv is a store served over gRPC. Build it inside a synctest bubble.
type collEnv struct {
	t   *testing.T
	s   *Store
	cli nodev1.NodeClient
}

func newCollEnv(t *testing.T, s *Store) *collEnv {
	t.Helper()
	l := &collPipes{ch: make(chan net.Conn), done: make(chan struct{})}
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, collServer{s: s})
	served := make(chan struct{})
	go func() { defer close(served); _ = srv.Serve(l) }()
	conn, err := grpc.NewClient("passthrough:///coll",
		grpc.WithContextDialer(l.dial), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close()
		srv.Stop()
		<-served
	})
	return &collEnv{t: t, s: s, cli: nodev1.NewNodeClient(conn)}
}

// collClient is one CollectOutput stream seen from the server's side. A
// goroutine reads its events into ev, which ends with err.
type collClient struct {
	t      *testing.T
	st     nodev1.Node_CollectOutputClient
	cancel context.CancelFunc
	ev     chan *nodev1.OutputEvent
	done   chan struct{}
	err    error // after done
}

// open starts a stream and reads it. With read false nothing is received: a
// client that never reads.
func (e *collEnv) open(read bool) *collClient {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	st, err := e.cli.CollectOutput(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	c := &collClient{t: e.t, st: st, cancel: cancel, ev: make(chan *nodev1.OutputEvent, 1<<16), done: make(chan struct{})}
	e.t.Cleanup(cancel)
	if !read {
		return c
	}
	go func() {
		defer close(c.done)
		for {
			ev, err := st.Recv()
			if err != nil {
				c.err = err
				return
			}
			c.ev <- ev
		}
	}()
	return c
}

// take returns the events that arrived once everything is idle.
func (c *collClient) take() []*nodev1.OutputEvent {
	synctest.Wait()
	var out []*nodev1.OutputEvent
	for {
		select {
		case ev := <-c.ev:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func (c *collClient) ack(sandbox, command string, stdout, stderr int64) {
	c.t.Helper()
	c.send(&nodev1.OutputAck{SandboxId: sandbox, CommandId: command, StdoutOffset: stdout, StderrOffset: stderr})
}

func (c *collClient) send(a *nodev1.OutputAck) {
	c.t.Helper()
	if err := c.st.Send(a); err != nil {
		c.t.Fatal(err)
	}
}

// finished reports whether the stream ended, and how.
func (c *collClient) finished() (error, bool) {
	synctest.Wait()
	select {
	case <-c.done:
		return c.err, true
	default:
		return nil, false
	}
}

// collModel is a server that stores output by offset and checks every rule of
// the stream while it does. Its bytes are what the server would hold.
type collModel struct {
	t        testing.TB
	started  map[string]bool // per command, on the current stream
	finished map[string]*nodev1.OutputFinished
	next     map[string]int64  // where the stream goes on; for contiguity
	held     map[string]int64  // stored up to here, by command/stream
	data     map[string][]byte // stored bytes by command/stream
	kept     map[string][]bool // which offsets hold data (not gaps)
	stamps   map[string][2]int64
	ackSent  map[string]int64 // highest offset acknowledged, by command/stream
	errs     []string
}

func newCollModel(t testing.TB) *collModel {
	return &collModel{t: t, started: map[string]bool{}, finished: map[string]*nodev1.OutputFinished{},
		next: map[string]int64{}, held: map[string]int64{}, data: map[string][]byte{}, kept: map[string][]bool{},
		stamps: map[string][2]int64{}, ackSent: map[string]int64{}}
}

// newStream resets the per-stream expectations, as a new CollectOutput does.
func (m *collModel) newStream() {
	m.started = map[string]bool{}
	m.next = map[string]int64{}
	m.finished = map[string]*nodev1.OutputFinished{}
}

func (m *collModel) fail(format string, args ...any) {
	m.errs = append(m.errs, fmt.Sprintf(format, args...))
}

// apply checks one event and stores its bytes. It returns the offsets to
// acknowledge for the command: everything the server holds.
func (m *collModel) apply(ev *nodev1.OutputEvent) (ack [2]int64) {
	cmd := ev.GetCommandId()
	switch e := ev.GetEvent().(type) {
	case *nodev1.OutputEvent_Started:
		if m.started[cmd] {
			m.fail("%s: second started", cmd)
		}
		m.started[cmd] = true
		m.next[key(cmd, 1)], m.next[key(cmd, 2)] = e.Started.GetStdoutOffset(), e.Started.GetStderrOffset()
		for i, off := range []int64{e.Started.GetStdoutOffset(), e.Started.GetStderrOffset()} {
			k := key(cmd, nodev1.OutputStream(i+1))
			if off > m.held[k] {
				m.fail("%s: started at %d above what the server holds (%d)", k, off, m.held[k])
			}
		}
	case *nodev1.OutputEvent_Chunk:
		c := e.Chunk
		k := key(cmd, c.GetStream())
		if !m.started[cmd] || m.finished[cmd] != nil {
			m.fail("%s: chunk outside started..finished", k)
		}
		if !m.at(k, c.GetOffset()) || len(c.GetData()) == 0 || len(c.GetData()) > MaxChunk {
			m.fail("%s: chunk at %d with %d bytes, expected offset %d", k, c.GetOffset(), len(c.GetData()), m.next[k])
		}
		m.next[k] = c.GetOffset() + int64(len(c.GetData()))
		m.store(k, c.GetOffset(), c.GetData())
		m.stamp(k, c)
	case *nodev1.OutputEvent_Gap:
		g := e.Gap
		k := key(cmd, g.GetStream())
		if !m.started[cmd] || m.finished[cmd] != nil || !m.at(k, g.GetFrom()) || g.GetTo() <= g.GetFrom() {
			m.fail("%s: bad gap [%d,%d), expected from %d", k, g.GetFrom(), g.GetTo(), m.next[k])
		}
		m.next[k] = g.GetTo()
		m.store(k, g.GetFrom(), make([]byte, g.GetTo()-g.GetFrom()), true)
	case *nodev1.OutputEvent_Finished:
		f := e.Finished
		if !m.started[cmd] || m.finished[cmd] != nil {
			m.fail("%s: bad finished", cmd)
		}
		n1, n2 := max(m.next[key(cmd, 1)], m.ackSent[key(cmd, 1)]), max(m.next[key(cmd, 2)], m.ackSent[key(cmd, 2)])
		if n1 != f.GetStdoutBytes() || n2 != f.GetStderrBytes() {
			m.fail("%s: finished at %d/%d but streams are at %d/%d", cmd, f.GetStdoutBytes(), f.GetStderrBytes(), n1, n2)
		}
		m.finished[cmd] = f
	}
	return [2]int64{m.held[key(cmd, 1)], m.held[key(cmd, 2)]}
}

// store keeps data at an offset, never changing what is there: a repeat must
// be identical. Its stored end only grows.
func (m *collModel) store(k string, off int64, b []byte, gap ...bool) {
	buf, kept := m.data[k], m.kept[k]
	for int64(len(buf)) < off+int64(len(b)) {
		buf, kept = append(buf, 0), append(kept, false)
	}
	for i, c := range b {
		at := off + int64(i)
		isGap := len(gap) > 0
		if kept[at] && !isGap && buf[at] != c {
			m.fail("%s: byte %d differs on delivery", k, at)
		}
		if !isGap {
			buf[at], kept[at] = c, true
		}
	}
	m.data[k], m.kept[k] = buf, kept
	m.held[k] = max(m.held[k], off+int64(len(b)))
}

// stamp checks that seq and time of an offset never differ between two
// deliveries that start a chunk there.
func (m *collModel) stamp(k string, c *nodev1.OutputChunk) {
	sk := fmt.Sprintf("%s@%d", k, c.GetOffset())
	got := [2]int64{int64(c.GetSeq()), c.GetAtUnixMs()}
	if old, ok := m.stamps[sk]; ok && old != got {
		m.fail("%s: seq/time %v then %v", sk, old, got)
	}
	m.stamps[sk] = got
}

func collWait(t testing.TB, d time.Duration) { t.Helper(); time.Sleep(d); synctest.Wait() }

func key(cmd string, stream nodev1.OutputStream) string { return fmt.Sprintf("%s/%d", cmd, stream) }

// at reports whether a piece of a stream may begin at offset: where the
// stream is, or further when an ack skipped ahead.
func (m *collModel) at(k string, offset int64) bool {
	return offset == m.next[k] || offset > m.next[k] && offset <= m.ackSent[k]
}

// acked tells the model what the server acknowledged.
func (m *collModel) acked(cmd string, stdout, stderr int64) {
	m.ackSent[key(cmd, 1)] = max(m.ackSent[key(cmd, 1)], stdout)
	m.ackSent[key(cmd, 2)] = max(m.ackSent[key(cmd, 2)], stderr)
}
