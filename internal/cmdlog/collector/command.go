package collector

import (
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// cmdKey names a command as the node does.
type cmdKey struct{ sandbox, command string }

// span is a run of received bytes of one stream, or a gap the node reported.
type span struct {
	from, to int64
	data     []byte // nil for a gap
	at       time.Time
}

// streamState is stdout or stderr of a command on one CollectOutput stream.
// Its spans are contiguous and end at received.
type streamState struct {
	spans []span
	// stored is the offset the index holds the stream up to, as the store said
	// last. It can be above received (another stream delivered more) and, when
	// the database was restored, fall below the first span.
	stored   int64
	received int64 // where the node's next event begins
	acked    int64 // the highest offset acknowledged on this stream
}

// first is the lowest offset that is in memory, received when nothing is.
func (st *streamState) first() int64 {
	if len(st.spans) > 0 {
		return st.spans[0].from
	}
	return st.received
}

// trim drops what is stored and returns how many bytes that freed.
func (st *streamState) trim() (freed int64) {
	for len(st.spans) > 0 && st.spans[0].to <= st.stored {
		freed += int64(len(st.spans[0].data))
		st.spans[0] = span{}
		st.spans = st.spans[1:]
	}
	if len(st.spans) == 0 {
		st.spans = nil
		return freed
	}
	if sp := &st.spans[0]; sp.from < st.stored {
		if sp.data != nil {
			freed += st.stored - sp.from
			sp.data = sp.data[st.stored-sp.from:]
		}
		sp.from = st.stored
	}
	return freed
}

// run is how many bytes of data follow each other from the first span on, at
// most limit. closed says that waiting can't make it longer.
func (st *streamState) run(limit int) (n int, closed bool) {
	for _, sp := range st.spans {
		if sp.data == nil {
			return n, true
		}
		if n += len(sp.data); n >= limit {
			return limit, true
		}
	}
	return n, false
}

// segState says what a data segment still needs.
type segState int

const (
	segNew      segState = iota // its place is not decided
	segPut                      // wants a PUT
	segUploaded                 // its object is up, the row is missing
	segSpool                    // goes to the spool
)

// segment is the piece of a command that is being stored. It stays until the
// store has given a final answer, so a repeated step uses the same bytes and
// the same object.
type segment struct {
	stream   int
	from, to int64
	gap      db.GapReason // "" for data
	encoded  []byte
	state    segState
	key      string // of its object; set before the first PUT
	putAt    time.Time
	// unsure: an append ended without an answer, so its row may exist and name
	// the object. Such an object is never deleted here; the sweep takes it when
	// no row names it.
	unsure bool
}

// toGap turns the segment into a gap over the same range.
func (seg *segment) toGap(reason db.GapReason) {
	*seg = segment{stream: seg.stream, from: seg.from, to: seg.to, gap: reason, unsure: seg.unsure}
}

// op is what a command needs next.
type op int

const (
	opNone op = iota
	opLookup
	opAppend  // build the next segment if there is none, and store it
	opPut     // upload the segment's object
	opRecover // read a missing range back from the node's journal
	opFinish
)

// command is the state of one command on one CollectOutput stream. Fields are
// guarded by session.mu, except seg, owner, fails and reads, which belong to
// the running step while active is set.
type command struct {
	key       cmdKey
	startedAt int64 // unix ms
	streams   [2]streamState
	finished  *nodev1.OutputFinished

	loaded   bool // the store's state is known
	complete bool // the store takes no more of it
	stuck    bool // its end can't be recorded (unknown status)
	gone     bool // discarded or acknowledged to the end
	owner    uuid.UUID
	seg      *segment
	fails    int // steps in a row that failed, for the retry delay
	reads    int // journal reads in a row that failed

	op     op
	active bool        // in a lane, waiting for its turn or running
	timer  *time.Timer // pending wake-up
	rest   bool        // the timer is a retry delay: nothing else wakes it
	turn   int         // the stream looked at first next time

	recovering  bool // holds a recovery slot
	recoverWait bool // queued for one
}

// plan says what the command needs at now, or how long until it may need
// something; neither when only an event can change that. It changes nothing.
func (cmd *command) plan(now time.Time, segmentMax int, flush time.Duration) (next op, stream int, wait time.Duration) {
	if !cmd.loaded {
		return opLookup, 0, 0
	}
	if cmd.seg != nil {
		if cmd.seg.state == segPut {
			return opPut, cmd.seg.stream, 0
		}
		return opAppend, cmd.seg.stream, 0
	}
	done := true
	for k := range cmd.streams {
		i := (cmd.turn + k) % len(cmd.streams)
		st := &cmd.streams[i]
		if st.stored < st.first() {
			return opRecover, i, 0
		}
		if len(st.spans) == 0 {
			continue
		}
		done = false
		due := st.spans[0].at.Add(flush)
		if _, closed := st.run(segmentMax); closed || cmd.finished != nil || !now.Before(due) {
			return opAppend, i, 0
		}
		if left := due.Sub(now); wait == 0 || left < wait {
			wait = left
		}
	}
	if done && cmd.finished != nil && !cmd.stuck {
		return opFinish, 0, 0
	}
	return opNone, 0, wait
}

// retryDelay is the doubling wait after the cmd.fails-th failure in a row.
func (o *Options) retryDelay(fails int) time.Duration {
	d := o.RetryDelay
	for range fails - 1 {
		if d >= o.MaxRetryDelay {
			break
		}
		d *= 2
	}
	return min(d, o.MaxRetryDelay)
}

// validID accepts the ids that can be in the store, so nothing else reaches a
// query or an object key.
func validID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for i := range len(id) {
		switch c := id[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}
