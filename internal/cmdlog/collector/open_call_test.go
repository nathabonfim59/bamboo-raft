package collector

// What nobody may take for the end of a command's output while it can still come:
//
//   - NOT_FOUND while our own Exec or StartProcess is open: the read overtook the
//     call, and the node has made no journal yet;
//   - UNAVAILABLE: the node can't read the output now, or doesn't know yet whether
//     the command started.
//
// The node is the fake, the reader is the one of the logs route, and the sweep is
// the one of the logs role.

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// openLimit is when the sweep takes an open sync or stream command, and endLimit
// when it takes one that ended, with the default limits.
const (
	openLimit = cmdlog.DefaultSweepMaxTimeout + cmdlog.DefaultSweepCapturedGrace
	endLimit  = cmdlog.DefaultSweepCapturedGrace
)

// gateNode is the fake with starts that wait.
type gateNode struct {
	*nodefake.Node
	// hold keeps every Exec and StartProcess from going on until it is closed.
	hold chan struct{}
	// entered gets one value per call that waits.
	entered chan struct{}
	// late makes a StartProcess start its process first and then wait with the answer.
	late bool

	mu      sync.Mutex
	answers map[codes.Code]int // of ReadCommandOutput
}

// gate puts a gateNode between the test and its fake.
func (e *env) gate(late bool) *gateNode {
	g := &gateNode{Node: e.fake, hold: make(chan struct{}), entered: make(chan struct{}, 4), late: late, answers: map[codes.Code]int{}}
	e.serve(g)
	return g
}

func (g *gateNode) wait(ctx context.Context) error {
	g.entered <- struct{}{}
	select {
	case <-g.hold:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (g *gateNode) Exec(req *nodev1.ExecRequest, st grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
	if err := g.wait(st.Context()); err != nil {
		return err
	}
	return g.Node.Exec(req, st)
}

func (g *gateNode) StartProcess(ctx context.Context, req *nodev1.StartProcessRequest) (*nodev1.Process, error) {
	if !g.late {
		if err := g.wait(ctx); err != nil {
			return nil, err
		}
		return g.Node.StartProcess(ctx, req)
	}
	p, err := g.Node.StartProcess(ctx, req)
	if err != nil {
		return nil, err
	}
	return p, g.wait(ctx)
}

func (g *gateNode) ReadCommandOutput(ctx context.Context, req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error) {
	res, err := g.Node.ReadCommandOutput(ctx, req)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.answers[status.Code(err)]++
	return res, err
}

// answered returns how often the node gave each answer since the last call.
func (g *gateNode) answered() map[codes.Code]int {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := g.answers
	g.answers = map[codes.Code]int{}
	return out
}

// envNodes is the node as the reader dials it.
type envNodes struct{ e *env }

func (n envNodes) Client(_ context.Context, node string) (nodev1.NodeClient, func(), error) {
	if node != testNode {
		return nil, nil, reader.ErrNoNode
	}
	client, err := n.e.node()
	return client, nil, err
}

// open starts a captured command and leaves the call open; the channel gets the
// call's error.
func (e *env) open(sandbox, command string, mode db.CommandMode, text string) <-chan error {
	e.t.Helper()
	client, err := e.node()
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, done := e.t.Context(), make(chan error, 1)
	capture := &nodev1.Capture{Enabled: true}
	go func() {
		if mode == db.CommandModeDetached {
			_, err := client.StartProcess(ctx, &nodev1.StartProcessRequest{
				SandboxId: sandbox, ProcessId: 1, Command: text, CommandId: command, Capture: capture,
			})
			done <- err
			return
		}
		st, err := client.Exec(ctx, &nodev1.ExecRequest{
			SandboxId: sandbox, Command: text, TimeoutSeconds: 60, CommandId: command, Capture: capture,
		})
		for err == nil {
			_, err = st.Recv()
		}
		if errors.Is(err, io.EOF) {
			err = nil
		}
		done <- err
	}()
	return done
}

// wantNothingYet reads both streams as the logs route does. No read may fail, say
// done or return something.
func (e *env) wantNothingYet(owner uuid.UUID, sandbox, command string, when string) {
	e.t.Helper()
	rd, err := reader.New(reader.Config{Store: e.ix, Objects: e.mem, Nodes: envNodes{e}})
	if err != nil {
		e.t.Fatal(err)
	}
	for _, stream := range []db.OutputStream{db.StreamStdout, db.StreamStderr} {
		res, err := rd.Read(e.t.Context(), owner, sandbox, command, stream, 0, reader.MaxRead)
		if err != nil || res.Done || len(res.Data) != 0 || res.Offset != 0 {
			e.t.Errorf("%s, stream %d: %d bytes at %d, done %t, %v; want nothing yet", when, stream, len(res.Data), res.Offset, res.Done, err)
		}
	}
}

// wantKept is one round of the sweep that must leave the command as it is.
func (e *env) wantKept(command, when string) cmdlog.GiveUpResult {
	e.t.Helper()
	before := e.ix.record(command)
	res := e.sweepNow()
	after := e.ix.record(command)
	if res.Ended != 0 || after.OutputCompleteAt != nil || after.Status != before.Status || after.OutputTruncated {
		e.t.Fatalf("%s: round %+v left %s, complete %t, truncated %t; want %s, untouched",
			when, res, after.Status, after.OutputCompleteAt != nil, after.OutputTruncated, before.Status)
	}
	return res
}

// TestNotFoundWhileTheCallIsOpen: a node that has not come to make the journal
// answers NOT_FOUND. Up to the limit of its kind the command stays as it is, no
// read says done, and the output is whole once the call went on. Past the limit an
// Exec is given up, which shows that the limit kept it.
func TestNotFoundWhileTheCallIsOpen(t *testing.T) {
	const command = "printf out; printf err >&2"
	for _, tc := range []struct {
		mode db.CommandMode
		ages []time.Duration // since the row was written
		past bool            // the sweep takes it after the last one
	}{
		{db.CommandModeSync, []time.Duration{0, time.Minute, cmdlog.DefaultSweepMaxTimeout, endLimit + time.Minute, openLimit - time.Minute}, true},
		{db.CommandModeStream, []time.Duration{0, time.Minute, cmdlog.DefaultSweepMaxTimeout, endLimit + time.Minute, openLimit - time.Minute}, true},
		{db.CommandModeDetached, []time.Duration{0, time.Minute, endLimit + time.Minute, openLimit + time.Minute, 10 * old}, false},
	} {
		// waits brings a command with an open call through all ages.
		waits := func(t *testing.T, ix index) (e *env, g *gateNode, own uuid.UUID, sb, id string, call <-chan error) {
			e = newEnv(t, ix)
			g = e.gate(false)
			own = ix.account()
			sb = e.vm(own)
			id = ix.start(own, sb, tc.mode)
			call = e.open(sb, id, tc.mode, command)
			waitOn(t, "the call to reach the node", g.entered)
			age := time.Duration(0)
			for _, at := range tc.ages {
				ix.age(id, at-age)
				age = at
				e.wantKept(id, at.String())
				if n := g.answered(); len(n) != 0 {
					t.Errorf("%s: the sweep asked the node: %v", at, n)
				}
				e.wantNothingYet(own, sb, id, at.String())
				if n := g.answered(); n[codes.NotFound] == 0 || len(n) != 1 {
					t.Errorf("%s: the node answered the reads with %v, want NOT_FOUND only", at, n)
				}
			}
			select {
			case err := <-call:
				t.Fatalf("the call is over: %v", err)
			default:
			}
			return e, g, own, sb, id, call
		}
		t.Run(string(tc.mode), func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e, g, own, sb, id, call := waits(t, ix)
				e.process(nil).start()
				close(g.hold)
				if err := <-call; err != nil {
					t.Fatalf("the call: %v", err)
				}
				if rec := e.complete(id); rec.Status != db.CommandExited || rec.OutputTruncated {
					t.Errorf("record: %s, truncated %t", rec.Status, rec.OutputTruncated)
				}
				for stream, want := range map[db.OutputStream]string{db.StreamStdout: "out", db.StreamStderr: "err"} {
					if data, skipped := e.logsOf(own, sb, id, stream); string(data) != want || skipped != 0 {
						t.Errorf("stream %d: %q and %d bytes missing, want %q", stream, data, skipped, want)
					}
				}
			})
		})
		if !tc.past {
			continue
		}
		t.Run(string(tc.mode)+" past the limit", func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e, _, _, _, id, _ := waits(t, ix)
				ix.age(id, 2*time.Minute)
				if res := e.sweepNow(); res.Ended != 1 || ix.record(id).Status != db.CommandLost {
					t.Errorf("round %+v, record %s: the ages above show nothing", res, ix.record(id).Status)
				}
			})
		})
	}
}

// TestStoppedWhileTheStartIsOpen: a detached command gets its final status while
// its StartProcess is still open. The status alone never ends the output.
func TestStoppedWhileTheStartIsOpen(t *testing.T) {
	// No journal yet. The node can't have stopped a process it did not start, so
	// this is the worst that another writer of the status could do.
	t.Run("before the journal", func(t *testing.T) {
		eachIndex(t, func(t *testing.T, ix index) {
			e := newEnv(t, ix)
			g := e.gate(false)
			own := ix.account()
			sb := e.vm(own)
			id := ix.start(own, sb, db.CommandModeDetached)
			call := e.open(sb, id, db.CommandModeDetached, "printf out")
			waitOn(t, "the call to reach the node", g.entered)
			ix.observe(id, db.CommandObservation{Status: db.CommandKilled})
			age := time.Duration(0)
			for _, at := range []time.Duration{0, time.Minute, time.Hour, endLimit - time.Minute} {
				ix.age(id, at-age)
				age = at
				e.wantKept(id, at.String())
				e.wantNothingYet(own, sb, id, at.String())
				if n := g.answered(); n[codes.NotFound] == 0 || len(n) != 1 {
					t.Errorf("%s: the node answered the reads with %v, want NOT_FOUND only", at, n)
				}
			}
			e.process(nil).start()
			close(g.hold)
			if err := <-call; err != nil {
				t.Fatalf("the call: %v", err)
			}
			if rec := e.complete(id); rec.Status != db.CommandKilled || rec.OutputTruncated {
				t.Errorf("record: %s, truncated %t", rec.Status, rec.OutputTruncated)
			}
			e.wantStream(id, db.StreamStdout, []byte("out"))
		})
	})

	// The process runs and the answer is under way: the stop finds it.
	t.Run("before the answer", func(t *testing.T) {
		eachIndex(t, func(t *testing.T, ix index) {
			e := newEnv(t, ix)
			g := e.gate(true)
			own := ix.account()
			sb := e.vm(own)
			id := ix.start(own, sb, db.CommandModeDetached)
			call := e.open(sb, id, db.CommandModeDetached, "printf out; exec sleep 60")
			waitOn(t, "the process", g.entered)
			waitUntil(t, "its output", func() bool { return e.journal() == 3 })
			client, err := e.node()
			if err != nil {
				t.Fatal(err)
			}
			res, err := client.KillProcess(t.Context(), &nodev1.KillProcessRequest{SandboxId: sb, ProcessId: 1})
			if err != nil || !res.GetSignaled() {
				t.Fatalf("stop: %v, %v", res, err)
			}
			ix.observe(id, db.CommandObservation{Status: db.CommandKilled, StdoutBytes: 3})
			ix.age(id, old) // the node is asked now, and holds the journal
			e.wantKept(id, "stopped")
			if n := g.answered(); n[codes.OK] != 1 || len(n) != 1 {
				t.Errorf("the node answered the sweep with %v, want its journal", n)
			}
			close(g.hold)
			if err := <-call; err != nil {
				t.Fatalf("the call: %v", err)
			}
			ix.observe(id, db.CommandObservation{Status: db.CommandRunning}) // what the open call brought
			e.process(nil).start()
			if rec := e.complete(id); rec.Status != db.CommandKilled || rec.OutputTruncated {
				t.Errorf("record: %s, truncated %t", rec.Status, rec.OutputTruncated)
			}
			e.wantStream(id, db.StreamStdout, []byte("out"))
		})
	})
}

// TestUnavailableIsNotFinal: a node answers UNAVAILABLE for as long as it does not
// know whether a detached process started, about 11 minutes at the most, and for a
// journal it could not read. Until it answers something else no read fails or says
// done, and the sweep leaves the command, also one past every limit.
func TestUnavailableIsNotFinal(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode db.CommandMode
		ages []time.Duration
		// asked: the sweep asks the node at this age.
		asked func(at time.Duration) bool
		// restart ends the UNAVAILABLE.
		restart func(e *env)
		status  db.CommandStatus
		lost    bool
	}{
		{"detached, then its output", db.CommandModeDetached, []time.Duration{0, time.Minute, 11 * time.Minute, 10 * old},
			func(time.Duration) bool { return false }, func(e *env) { e.fake.RestartNode() }, db.CommandExited, false},
		{"detached, then lost", db.CommandModeDetached, []time.Duration{0, time.Minute, 11 * time.Minute, 10 * old},
			func(time.Duration) bool { return false }, func(e *env) { e.fake.CrashNode() }, db.CommandLost, true},
		{"sync", db.CommandModeSync, []time.Duration{0, time.Minute, 11 * time.Minute, openLimit + time.Minute, 10 * old},
			func(at time.Duration) bool { return at > openLimit }, func(e *env) { e.fake.RestartNode() }, db.CommandExited, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				g := e.gate(false)
				close(g.hold)
				own := ix.account()
				sb := e.vm(own)
				id := ix.start(own, sb, tc.mode)
				text := "printf out"
				if tc.lost {
					text = "printf out; exec sleep 60"
				}
				if err := <-e.open(sb, id, tc.mode, text); err != nil {
					t.Fatalf("the call: %v", err)
				}
				waitUntil(t, "its output", func() bool { return e.journal() == 3 })
				e.fake.UnreadJournal(sb, id)
				age := time.Duration(0)
				for _, at := range tc.ages {
					ix.age(id, at-age)
					age = at
					res := e.wantKept(id, at.String())
					if asked := res.Unanswered == 1; asked != tc.asked(at) {
						t.Errorf("%s: round %+v, want the node asked: %t", at, res, tc.asked(at))
					}
					g.answered()
					e.wantNothingYet(own, sb, id, at.String())
					if n := g.answered(); n[codes.Unavailable] == 0 || len(n) != 1 {
						t.Errorf("%s: the node answered the reads with %v, want UNAVAILABLE only", at, n)
					}
				}
				tc.restart(e)
				e.process(nil).start()
				if rec := e.complete(id); rec.Status != tc.status || rec.OutputTruncated != tc.lost {
					t.Errorf("record: %s, truncated %t, want %s", rec.Status, rec.OutputTruncated, tc.status)
				}
				if tc.lost {
					return // a crash may lose the last second
				}
				e.wantStream(id, db.StreamStdout, []byte("out"))
			})
		})
	}
}
