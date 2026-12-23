package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/logsink"
)

// sinkCopies records what the collector hands to its sink, and passes it on
// to then when set.
type sinkCopies struct {
	mu   sync.Mutex
	outs []StoredOutput
	then func(StoredOutput)
}

func (s *sinkCopies) PushOutput(o StoredOutput) {
	s.mu.Lock()
	s.outs = append(s.outs, o)
	s.mu.Unlock()
	if s.then != nil {
		s.then(o)
	}
}

// stream puts one stream of a command together from the copies, which must
// be contiguous from 0 and never repeat.
func (s *sinkCopies) stream(t *testing.T, command string, stream db.OutputStream) []byte {
	t.Helper()
	s.mu.Lock()
	var outs []StoredOutput
	for _, o := range s.outs {
		if o.CommandID == command && o.Stream == stream {
			outs = append(outs, o)
		}
	}
	s.mu.Unlock()
	slices.SortFunc(outs, func(a, b StoredOutput) int { return int(a.Offset - b.Offset) })
	var data []byte
	for _, o := range outs {
		if o.Offset != int64(len(data)) {
			t.Fatalf("copy of %s stream %d at %d, want %d (a gap or a repeat)", command, stream, o.Offset, len(data))
		}
		data = append(data, o.Data...)
	}
	return data
}

func (s *sinkCopies) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.outs)
}

// sinkShipStore gives the process's store the sink decision: the real one on
// Postgres, "ship" on the memory index (which knows no monitoring or
// retention; the decision itself is tested in package db).
type sinkShipStore struct {
	Store
	ix index
}

func (s sinkShipStore) AppendSegmentShip(ctx context.Context, p db.AppendSegmentParams) (db.AppendResult, error) {
	if real, ok := s.ix.(shipAppender); ok {
		return real.AppendSegmentShip(ctx, p)
	}
	stored, err := s.Store.AppendSegment(ctx, p)
	if err != nil || p.Kind != db.SegmentData || p.SinkWindow <= 0 {
		return db.AppendResult{Stored: stored}, err
	}
	return db.AppendResult{Stored: stored, Sink: db.SinkShip{Ship: true, Mode: db.CommandModeSync}}, nil
}

// sinkProcess is a collector process with an output sink.
func (e *env) sinkProcess(sink OutputSink, mod func(*Options)) *process {
	return e.process(func(o *Options) {
		o.Store = sinkShipStore{Store: o.Store, ix: e.ix}
		o.Sink, o.SinkWindow = sink, 2*time.Minute
		if mod != nil {
			mod(o)
		}
	})
}

// sinkBound reads a sandbox's shipped-until bound on Postgres; ok is false on
// the memory index.
func sinkBound(t *testing.T, ix index, sandbox string) (until *time.Time, ok bool) {
	t.Helper()
	pg, isPG := ix.(*pgIndex)
	if !isPG {
		return nil, false
	}
	if err := pg.Pool().QueryRow(t.Context(), `SELECT sink_output_until FROM sandboxes WHERE id = $1`, sandbox).Scan(&until); err != nil {
		t.Fatal(err)
	}
	return until, true
}

// TestSinkCopiesStoredOutput: with a sink, every stored data segment is handed
// to it once, after its commit, and the copies put together are the stored
// streams byte for byte; on Postgres the sandbox's bound is ahead of the
// commits.
func TestSinkCopiesStoredOutput(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		copies := &sinkCopies{}
		e.sinkProcess(copies, nil).start()
		own := ix.account()
		sb := e.vm(own)
		before := time.Now()

		data := append(bytes.Repeat([]byte("line of output\n"), 2000), everyByte()...)
		one := e.output(own, sb, data)
		both := ix.command(own, sb, true)
		e.exec(sb, both, `for i in $(seq 1 500); do echo "out $i"; echo "err $i" >&2; done`)
		var stdout, stderr bytes.Buffer
		for i := range 500 {
			fmt.Fprintf(&stdout, "out %d\n", i+1)
			fmt.Fprintf(&stderr, "err %d\n", i+1)
		}
		e.complete(one)
		e.complete(both)
		e.wantStream(one, db.StreamStdout, data)
		for _, c := range []struct {
			id     string
			stream db.OutputStream
			want   []byte
		}{{one, db.StreamStdout, data}, {both, db.StreamStdout, stdout.Bytes()}, {both, db.StreamStderr, stderr.Bytes()}} {
			stored, _ := e.read(c.id, c.stream)
			if got := copies.stream(t, c.id, c.stream); !bytes.Equal(got, stored) || !bytes.Equal(got, c.want) {
				t.Errorf("%s stream %d: the copies hold %d bytes, stored %d, written %d", c.id, c.stream, len(got), len(stored), len(c.want))
			}
		}
		if until, ok := sinkBound(t, ix, sb); ok {
			if until == nil || until.Before(before.Add(time.Minute)) {
				t.Errorf("bound %v, want at least a half window after the first commit (%s)", until, before)
			}
		}
		e.drained()
	})
}

// TestSinkOffWritesNothing: without a sink nothing is handed over and, on
// Postgres, no bound is written.
func TestSinkOffWritesNothing(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		e.process(nil).start()
		own := ix.account()
		sb := e.vm(own)
		id := e.output(own, sb, []byte("hello\n"))
		e.complete(id)
		if until, ok := sinkBound(t, ix, sb); ok && until != nil {
			t.Fatalf("a bound was written without a sink: %v", until)
		}
	})
}

// TestSinkDownKeepsAcks: with the store down (it answers 503, or nothing
// listens), commands complete, acknowledgements reach the node and the stored
// output is exact, on time; the copies wait in the sink's queue.
func TestSinkDownKeepsAcks(t *testing.T) {
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer down.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := "http://" + ln.Addr().String()
	ln.Close()
	for _, target := range []struct{ name, url string }{{"503", down.URL}, {"closed port", closed}} {
		t.Run(target.name, func(t *testing.T) {
			sink, err := logsink.New(logsink.Config{URL: target.url, Timeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); _ = sink.Run(ctx) }()
			defer func() { cancel(); <-done }()
			copies := &sinkCopies{then: func(o StoredOutput) {
				sink.Push(logsink.OutputEntries(logsink.OutputChunk{
					Labels: map[string]string{"service_name": "bbraft-server"}, CommandID: o.CommandID,
					Stream: "stdout", Offset: uint64(o.Offset), Data: o.Data, At: o.At,
				})...)
			}}
			e := newEnv(t, newMemIndex())
			e.sinkProcess(copies, nil).start()
			own := e.ix.account()
			sb := e.vm(own)
			start := time.Now()
			var ids []string
			want := map[string][]byte{}
			for i := range 5 {
				data := bytes.Repeat([]byte(fmt.Sprintf("command %d line\n", i)), 1000)
				id := e.output(own, sb, data)
				ids, want[id] = append(ids, id), data
			}
			for _, id := range ids {
				e.complete(id)
				e.wantStream(id, db.StreamStdout, want[id])
			}
			e.drained()
			if took := time.Since(start); took > 8*time.Second {
				t.Errorf("five commands took %s with the sink down", took)
			}
			if copies.count() == 0 {
				t.Fatal("nothing was handed to the sink")
			}
			st := sink.Stats()
			if st.Sent != 0 || st.QueuedEntries == 0 {
				t.Errorf("sink stats %+v: want nothing sent and entries queued", st)
			}
		})
	}
}

// TestNewRefusesSinkOptions: a sink needs a store that decides what may be
// shipped and a window.
func TestNewRefusesSinkOptions(t *testing.T) {
	e := newEnv(t, newMemIndex())
	base := Options{
		Nodes: func(context.Context) ([]string, error) { return nil, nil },
		Dial:  func(string) (NodeClient, error) { return nil, errors.New("no") },
		Store: &procStore{Store: e.ix}, Sink: &sinkCopies{}, SinkWindow: time.Minute,
	}
	if _, err := New(base); !errors.Is(err, errSinkStore) {
		t.Fatalf("a store without AppendSegmentShip: %v", err)
	}
	base.Store = sinkShipStore{Store: base.Store, ix: e.ix}
	base.SinkWindow = 0
	if _, err := New(base); err == nil {
		t.Fatal("a sink without a window was accepted")
	}
	base.SinkWindow = time.Minute
	if _, err := New(base); err != nil {
		t.Fatalf("valid sink options: %v", err)
	}
}
