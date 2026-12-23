package collector

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// leaseStepStore counts the lookups and appends a session begins. The first
// one closes the session, as collect does soon after the lease ended, so that a
// step loop that does not stop by itself still ends.
type leaseStepStore struct {
	Store
	lookups, appends atomic.Int64
	first            sync.Once
	stop             func()
}

func (s *leaseStepStore) OutputCommand(ctx context.Context, sandbox, command string) (db.OutputCommandState, error) {
	s.lookups.Add(1)
	s.first.Do(s.stop)
	return s.Store.OutputCommand(ctx, sandbox, command)
}

func (s *leaseStepStore) AppendSegment(ctx context.Context, p db.AppendSegmentParams) (int64, error) {
	s.appends.Add(1)
	s.first.Do(s.stop)
	return s.Store.AppendSegment(ctx, p)
}

// leaseStepSession is a session of p whose context has ended, as after the
// lease was lost, while it is not closed yet: collect has not got to close.
func leaseStepSession(t *testing.T, p *process) (*session, *leaseStepStore) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errLeaseLost)
	st := &leaseStepStore{Store: p.c.o.Store}
	p.c.o.Store = st
	s := &session{
		c: p.c, nodeID: testNode, ctx: ctx,
		commands:  map[cmdKey]*command{},
		idle:      make(chan struct{}),
		lookups:   lane{limit: p.c.o.Lookups},
		appends:   lane{limit: p.c.o.Appends},
		transfers: lane{limit: p.c.o.Transfers},
		turns:     map[string][]*command{},
		acks:      map[cmdKey]*nodev1.OutputAck{},
		ackWake:   make(chan struct{}, 1),
	}
	st.stop = s.close
	return s, st
}

// leaseStepStop closes s, as collect does in the end, and waits for its steps.
func leaseStepStop(s *session) {
	s.workers.Wait()
	s.close()
	s.workers.Wait()
}

// TestNoStepAfterLeaseEnds: once the session's context has ended (the lease is
// lost), no step of a command calls the store or the object store any more,
// even before the session is closed, and a segment that wanted a PUT keeps its
// place: a context that ended is not a deleted sandbox.
func TestNoStepAfterLeaseEnds(t *testing.T) {
	data := noise(11, 100_000)
	encoded, err := outsegment.Encode(data)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		loaded bool
		state  segState // of a segment; segNew for none
		queued bool     // the step was queued before the context ended
	}{
		"lookup":         {},
		"put":            {loaded: true, state: segPut},
		"spooled append": {loaded: true, state: segSpool},
		"uploaded row":   {loaded: true, state: segUploaded},
		"queued append":  {loaded: true, state: segSpool, queued: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, newMemIndex())
			own := e.ix.account()
			sb := e.ix.sandbox(own)
			id := e.ix.command(own, sb, true)
			p := e.process(nil)
			s, st := leaseStepSession(t, p)

			cmd := &command{key: cmdKey{sb, id}, loaded: tc.loaded, owner: own}
			if tc.state != segNew {
				cmd.seg = &segment{stream: 0, from: 0, to: int64(len(data)), encoded: encoded, state: tc.state}
				if tc.state == segUploaded {
					cmd.seg.key, cmd.seg.putAt = "logs/uploaded", time.Now()
				}
			}
			s.commands[cmd.key] = cmd
			if tc.queued {
				// As pop hands it to a lane's worker after the context ended.
				s.mu.Lock()
				cmd.op, cmd.active = opAppend, true
				s.active++
				s.turns[sb] = nil
				s.mu.Unlock()
				s.step(cmd)
			} else {
				s.mu.Lock()
				s.schedule(cmd)
				s.mu.Unlock()
			}
			leaseStepStop(s)

			if n := st.lookups.Load(); n != 0 {
				t.Errorf("%d lookups after the lease ended", n)
			}
			if n := p.puts.Load(); n != 0 {
				t.Errorf("%d PUTs after the lease ended", n)
			}
			if n := st.appends.Load(); n != 0 {
				t.Errorf("%d appends after the lease ended", n)
			}
			if tc.state != segNew {
				if cmd.seg == nil {
					t.Error("the segment is gone")
				} else if cmd.seg.state != tc.state {
					t.Errorf("segment state %d, want %d", cmd.seg.state, tc.state)
				}
			}
		})
	}
}

// TestPutAfterLeaseEnds: a put whose context ends before its fence check
// leaves the segment as it was, for the next collector, instead of reading the
// failed check as a deleted sandbox and sending the segment to the spool.
func TestPutAfterLeaseEnds(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.ix.sandbox(own)
	id := e.ix.command(own, sb, true)
	p := e.process(nil)
	s, _ := leaseStepSession(t, p)
	encoded, err := outsegment.Encode(noise(12, 100_000))
	if err != nil {
		t.Fatal(err)
	}
	cmd := &command{key: cmdKey{sb, id}, loaded: true, owner: own}
	cmd.seg = &segment{stream: 0, from: 0, to: 100_000, encoded: encoded, state: segPut}
	s.put(cmd)
	if cmd.seg.state != segPut || cmd.seg.key == "" {
		t.Errorf("segment after the put: state %d, key %q; want a PUT still, with its key", cmd.seg.state, cmd.seg.key)
	}
	if n := p.puts.Load(); n != 0 {
		t.Errorf("%d PUTs after the lease ended", n)
	}
}
