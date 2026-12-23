package agentrunner

import (
	"bufio"
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Names inside the outbox directory.
const (
	outboxHeadName = "head.json"
	segmentPrefix  = "seg-"
	segmentSuffix  = ".jsonl"
	// segmentLimit is the size at which a new segment starts, so that
	// acknowledged items leave the disk in pieces.
	segmentLimit = 4 << 20
	// quarantinePrefix renames a segment that cannot be read any more; it
	// no longer matches the segment pattern.
	quarantinePrefix = "quarantine-"
	// maxReadFailures is how often reading a segment may fail before it is
	// quarantined.
	maxReadFailures = 3
	// maxNameTries bounds the search for a free segment name.
	maxNameTries = 1000
)

// outboxHead is the outbox's head file: the sandbox the items were made
// for, the highest seq the control plane acknowledged, and the next seq to
// give (as of the head's last write; segments may hold higher ones).
type outboxHead struct {
	SandboxID string `json:"sandboxId,omitempty"`
	AckedSeq  uint64 `json:"ackedSeq"`
	NextSeq   uint64 `json:"nextSeq"`
}

// outboxLineHead is what [outbox.load] reads of an item's line.
type outboxLineHead struct {
	Seq   uint64             `json:"seq"`
	Kind  agentwire.ItemKind `json:"kind"`
	Event *outboxLineEvent   `json:"event"`
}

// outboxLineEvent is the part of an event item that [outboxLineHead] reads.
type outboxLineEvent struct {
	Type agentwire.EventType `json:"type"`
}

// outboxEntry locates one item in a segment file.
type outboxEntry struct {
	seq    uint64
	off    int64
	n      int // bytes of the JSON line without its newline
	urgent bool
}

// segment is one append-only file of items, one JSON line each. Its name
// carries the seq of its first item.
type segment struct {
	name    string
	f       *os.File
	size    int64
	entries []outboxEntry
	// failures counts the failed reads in a row of the item failSeq: a good
	// read of an item before it does not reset it, so a segment that fails
	// part way is quarantined too.
	failures int
	failSeq  uint64
}

// outbox is the durable queue of items on their way to the control plane
// (see agentwire's doc on events). Items are JSON lines in append-only
// segment files under one directory, headed by [outboxHeadName]. An item is
// written at once and fsynced before it is handed to the sender; it leaves
// the disk once an acknowledgement covers its whole segment.
//
// Seqs rise strictly for as long as the directory exists: after a restart
// the next seq is above every seq on disk and above the acknowledged one.
type outbox struct {
	root *os.Root
	log  *slog.Logger

	// notify gets a value (without blocking) whenever items are appended.
	notify chan struct{}

	mu         sync.Mutex
	head       outboxHead
	next       uint64
	segs       []*segment // oldest first; the last one may be active
	active     *segment   // the segment appends go to, nil before the first
	dirty      bool       // active holds writes not yet fsynced
	lastUrgent uint64     // highest seq of an urgent item

	// standIns replace, in memory, items the control plane refused (see
	// [outbox.setStandIn]), by seq.
	standIns map[uint64][]byte

	// lost counts the items of quarantined segments.
	lost atomic.Uint64
}

// openOutbox opens (making it when missing) the outbox in dir and reads the
// items still on disk.
func openOutbox(dir string, log *slog.Logger) (*outbox, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("outbox: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("outbox: %w", err)
	}
	o := &outbox{root: root, log: log, notify: make(chan struct{}, 1), standIns: make(map[uint64][]byte)}
	if err := o.load(); err != nil {
		root.Close()
		return nil, err
	}
	return o, nil
}

// load reads the head and every segment. A line that cannot be read ends its
// segment: it is what a crash left of the last write, and nothing is ever
// appended after it (appends go to a new segment after a start).
func (o *outbox) load() error {
	data, err := o.root.ReadFile(outboxHeadName)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return fmt.Errorf("outbox: read head: %w", err)
	default:
		if err := json.Unmarshal(data, &o.head); err != nil {
			// A head that cannot be read loses only the sandbox id and
			// the acknowledged seq: the next hello brings both back.
			o.log.Warn("agent outbox: head unreadable, starting from the segments")
			o.head = outboxHead{}
		}
	}
	names, err := fs.Glob(o.root.FS(), segmentPrefix+"*"+segmentSuffix)
	if err != nil {
		return fmt.Errorf("outbox: list segments: %w", err)
	}
	// By first seq; for one first seq the newest name (highest try) first,
	// so the items of a retried segment win over a leftover of a failed
	// write (later lines with a seq already seen are skipped).
	slices.SortFunc(names, func(a, b string) int {
		sa, ta := segmentKey(a)
		sb, tb := segmentKey(b)
		return cmp.Or(cmp.Compare(sa, sb), cmp.Compare(tb, ta))
	})
	var last uint64
	for _, name := range names {
		seg, err := o.readSegment(name, &last)
		if err != nil {
			return err
		}
		if len(seg.entries) == 0 {
			seg.f.Close()
			if err := o.root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("outbox: remove %s: %w", name, err)
			}
			continue
		}
		o.segs = append(o.segs, seg)
	}
	o.next = max(o.head.NextSeq, o.head.AckedSeq+1, last+1, 1)
	return nil
}

// readSegment reads the entries of one segment that are not acknowledged
// yet. last is the highest seq seen so far, across segments; an entry not
// above it is skipped (seqs never repeat).
func (o *outbox) readSegment(name string, last *uint64) (*segment, error) {
	f, err := o.root.Open(name)
	if err != nil {
		return nil, fmt.Errorf("outbox: open %s: %w", name, err)
	}
	seg := &segment{name: name, f: f}
	r := bufio.NewReader(f)
	var off int64
	for {
		line, err := r.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				o.log.Warn("agent outbox: dropped a partly written item", "segment", name)
			}
			break
		}
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("outbox: read %s: %w", name, err)
		}
		n := len(line) - 1
		var head outboxLineHead
		if json.Unmarshal(line[:n], &head) != nil || head.Seq == 0 {
			o.log.Warn("agent outbox: dropped an unreadable item", "segment", name)
			break
		}
		if head.Seq > *last {
			*last = head.Seq
			if head.Seq > o.head.AckedSeq {
				var ev agentwire.EventType
				if head.Event != nil {
					ev = head.Event.Type
				}
				urgent := urgentItem(head.Kind, ev)
				seg.entries = append(seg.entries, outboxEntry{seq: head.Seq, off: off, n: n, urgent: urgent})
				if urgent {
					o.lastUrgent = head.Seq
				}
			}
		}
		off += int64(len(line))
	}
	seg.size = off
	return seg, nil
}

// urgentItem reports whether an item should leave at once: anything but
// streamed text and response events, which leave with the next text batch.
func urgentItem(kind agentwire.ItemKind, ev agentwire.EventType) bool {
	switch kind {
	case agentwire.ItemDelta:
		return false
	case agentwire.ItemEvent:
		return ev != agentwire.EventResponse
	}
	return true
}

// close closes every file of the outbox.
func (o *outbox) close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	var errs []error
	if o.active != nil && o.dirty {
		errs = append(errs, o.active.f.Sync())
	}
	for _, s := range o.segs {
		errs = append(errs, s.f.Close())
	}
	o.segs, o.active = nil, nil
	errs = append(errs, o.root.Close())
	return errors.Join(errs...)
}

// append gives each item the next seq, checks it and writes it. It stops at
// the first item that fails [agentwire.Item.Validate] (no seq is used for
// it) or cannot be written, and returns that error; the items before it are
// in the outbox.
func (o *outbox) append(items ...agentwire.Item) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i := range items {
		it := items[i]
		it.Seq = o.next
		if err := it.Validate(); err != nil {
			return err
		}
		line, err := json.Marshal(&it)
		if err != nil {
			return fmt.Errorf("outbox: encode item: %w", err)
		}
		line = append(line, '\n')
		if err := o.write(it.Seq, line, urgentOf(&it)); err != nil {
			return err
		}
		o.next++
	}
	if len(items) > 0 {
		select {
		case o.notify <- struct{}{}:
		default:
		}
	}
	return nil
}

// urgentOf is [urgentItem] of an item.
func urgentOf(it *agentwire.Item) bool {
	var ev agentwire.EventType
	if it.Event != nil {
		ev = it.Event.Type
	}
	return urgentItem(it.Kind, ev)
}

// write appends one line to the active segment, starting a new one when
// there is none or it is full. A failed write is cut off again, so a later
// line never follows a partial one.
func (o *outbox) write(seq uint64, line []byte, urgent bool) error {
	if o.active == nil || o.active.size+int64(len(line)) > segmentLimit {
		if err := o.rotate(seq); err != nil {
			return err
		}
	}
	s := o.active
	if _, err := s.f.Write(line); err != nil {
		if s.f.Truncate(s.size) != nil {
			// The segment's end is unknown now: leave it, so the next
			// item starts a new segment.
			o.closeActive()
		}
		return fmt.Errorf("outbox: write: %w", err)
	}
	s.entries = append(s.entries, outboxEntry{seq: seq, off: s.size, n: len(line) - 1, urgent: urgent})
	s.size += int64(len(line))
	o.dirty = true
	if urgent {
		o.lastUrgent = seq
	}
	return nil
}

// segmentKey parses a segment name ("seg-<first seq>[-<try>].jsonl") into
// its first seq and try; a name it cannot parse sorts first.
func segmentKey(name string) (seq uint64, try int) {
	base := strings.TrimSuffix(strings.TrimPrefix(name, segmentPrefix), segmentSuffix)
	num, t, found := strings.Cut(base, "-")
	seq, _ = strconv.ParseUint(num, 10, 64)
	if found {
		try, _ = strconv.Atoi(t)
	}
	return seq, try
}

// rotate ends the active segment (fsynced) and starts a new one whose first
// item is seq.
func (o *outbox) rotate(seq uint64) error {
	if o.active != nil {
		if o.dirty {
			if err := o.active.f.Sync(); err != nil {
				return fmt.Errorf("outbox: sync: %w", err)
			}
			o.dirty = false
		}
		o.closeActive()
	}
	// A name is never used twice: a segment whose first write failed may
	// still be there with the name of the same first seq.
	var name string
	var f *os.File
	var err error
	for try := range maxNameTries {
		name = segmentPrefix + fmt.Sprintf("%020d", seq) + segmentSuffix
		if try > 0 {
			name = segmentPrefix + fmt.Sprintf("%020d-%d", seq, try) + segmentSuffix
		}
		f, err = o.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o600)
		if !errors.Is(err, fs.ErrExist) {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("outbox: new segment: %w", err)
	}
	if err := o.syncDir(); err != nil {
		f.Close()
		o.root.Remove(name)
		return err
	}
	s := &segment{name: name, f: f}
	o.segs = append(o.segs, s)
	o.active = s
	return nil
}

// closeActive stops appending to the active segment, fsynced; it stays
// readable.
func (o *outbox) closeActive() {
	if o.active != nil && o.dirty {
		if err := o.active.f.Sync(); err != nil {
			o.log.Warn("agent outbox: sync of a closed segment failed", "segment", o.active.name, "err", err)
		}
	}
	o.active = nil
	o.dirty = false
}

// syncDir fsyncs the directory, so that a new or removed file survives a
// crash.
func (o *outbox) syncDir() error {
	d, err := o.root.Open(".")
	if err != nil {
		return fmt.Errorf("outbox: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("outbox: sync dir: %w", err)
	}
	return nil
}

// pendingState is what the sender needs to pace itself.
type pendingState struct {
	count  int
	urgent bool
}

// state reports how many items wait and whether one of them is urgent.
func (o *outbox) state() pendingState {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, s := range o.segs {
		n += len(s.entries)
	}
	return pendingState{count: n, urgent: n > 0 && o.lastUrgent > o.head.AckedSeq}
}

// pending returns the oldest unacknowledged items as JSON, at most maxItems
// of them and at most maxBytes of JSON with a comma between items (at least
// one item when any waits, whatever its size). It fsyncs the active segment
// first: an item is sent only once it is on disk.
func (o *outbox) pending(maxItems, maxBytes int) ([][]byte, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.active != nil && o.dirty {
		if err := o.active.f.Sync(); err != nil {
			return nil, fmt.Errorf("outbox: sync: %w", err)
		}
		o.dirty = false
	}
	return o.pendingLocked(maxItems, maxBytes, nil, 0)
}

// pendingLocked is pending after the fsync, going on from out (size bytes
// so far), past the entries already in out.
func (o *outbox) pendingLocked(maxItems, maxBytes int, out [][]byte, size int) ([][]byte, error) {
	skip := len(out)
	for _, s := range o.segs {
		for _, e := range s.entries {
			if skip > 0 {
				skip--
				continue
			}
			stand, replaced := o.standIns[e.seq]
			add := e.n
			if replaced {
				add = len(stand)
			}
			if len(out) > 0 {
				add++ // the comma
			}
			if len(out) == maxItems || (len(out) > 0 && size+add > maxBytes) {
				return out, nil
			}
			line := stand
			if !replaced {
				line = make([]byte, e.n)
				if _, err := s.f.ReadAt(line, e.off); err != nil {
					if s.failSeq != e.seq {
						s.failSeq, s.failures = e.seq, 0
					}
					s.failures++
					if s.failures < maxReadFailures {
						return nil, fmt.Errorf("outbox: read %s: %w", s.name, err)
					}
					o.quarantineLocked(s, err)
					// out may hold items of s, now given up, and the
					// entries left are no longer those it skipped over:
					// start the batch again.
					return o.pendingLocked(maxItems, maxBytes, nil, 0)
				}
				if s.failSeq == e.seq {
					s.failSeq, s.failures = 0, 0
				}
			}
			out = append(out, line)
			size += add
		}
	}
	return out, nil
}

// quarantineLocked gives up a segment that cannot be read: it is renamed
// aside (kept for a person to look at), its items are counted as lost, and
// sending goes on with the next segment.
func (o *outbox) quarantineLocked(s *segment, cause error) {
	first, last := s.entries[0].seq, s.entries[len(s.entries)-1].seq
	o.log.Error("agent outbox: a segment cannot be read; its items are given up",
		"segment", s.name, "first_seq", first, "last_seq", last, "err", cause)
	o.lost.Add(uint64(len(s.entries)))
	if s == o.active {
		o.active, o.dirty = nil, false
	}
	s.f.Close()
	if err := o.root.Rename(s.name, quarantinePrefix+s.name); err != nil {
		o.log.Warn("agent outbox: quarantine rename failed", "segment", s.name, "err", err)
	}
	for _, e := range s.entries {
		delete(o.standIns, e.seq)
	}
	o.segs = slices.DeleteFunc(o.segs, func(x *segment) bool { return x == s })
}

// ack drops every item up to seq and records seq as acknowledged. A seq at
// or above the next one moves the next one above it (the control plane has
// applied items this disk never made: the disk is older than its state).
func (o *outbox) ack(seq uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ackLocked(seq)
}

func (o *outbox) ackLocked(seq uint64) error {
	if seq <= o.head.AckedSeq {
		return nil
	}
	o.head.AckedSeq = seq
	o.next = max(o.next, seq+1)
	o.head.NextSeq = o.next
	// The head first: a crash before the segments go only leaves items
	// that the next start skips as acknowledged.
	if err := o.writeHead(); err != nil {
		return err
	}
	return o.dropThrough(seq)
}

// dropThrough forgets the entries up to seq and removes the segments left
// empty.
func (o *outbox) dropThrough(seq uint64) error {
	maps.DeleteFunc(o.standIns, func(s uint64, _ []byte) bool { return s <= seq })
	var errs []error
	kept := o.segs[:0]
	for _, s := range o.segs {
		i := 0
		for i < len(s.entries) && s.entries[i].seq <= seq {
			i++
		}
		s.entries = s.entries[i:]
		if len(s.entries) > 0 {
			kept = append(kept, s)
			continue
		}
		if s == o.active {
			o.closeActive()
		}
		s.f.Close()
		if err := o.root.Remove(s.name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, fmt.Errorf("outbox: remove %s: %w", s.name, err))
		}
	}
	clear(o.segs[len(kept):])
	o.segs = kept
	return errors.Join(errs...)
}

// writeHead replaces the head file atomically.
func (o *outbox) writeHead() error {
	data, err := json.Marshal(&o.head)
	if err != nil {
		return fmt.Errorf("outbox: encode head: %w", err)
	}
	return writeFileAtomic(o.root, outboxHeadName, data)
}

// adopt applies a hello answer: the sandbox the outbox now belongs to and
// the control plane's acknowledged seq. It reports whether the outbox was
// dropped because it was made for another sandbox (the disk is a copy).
func (o *outbox) adopt(sandboxID string, acked uint64) (dropped bool, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.head.SandboxID != "" && o.head.SandboxID != sandboxID {
		dropped = true
		var errs []error
		for _, s := range o.segs {
			s.f.Close()
			if err := o.root.Remove(s.name); err != nil && !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, err)
			}
		}
		o.segs, o.active, o.dirty = nil, nil, false
		clear(o.standIns)
		o.head = outboxHead{SandboxID: sandboxID, AckedSeq: acked, NextSeq: max(o.next, acked+1)}
		o.next = o.head.NextSeq
		errs = append(errs, o.writeHead())
		return dropped, errors.Join(errs...)
	}
	if o.head.SandboxID != sandboxID {
		o.head.SandboxID = sandboxID
		if acked <= o.head.AckedSeq {
			o.head.NextSeq = o.next
			return false, o.writeHead()
		}
	}
	return false, o.ackLocked(acked)
}

// setStandIn makes line (the JSON of an item with the same seq) go out in
// place of the waiting item seq. It lives in memory only: after a restart the
// item is sent as it was, refused again and replaced again.
func (o *outbox) setStandIn(seq uint64, line []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.standIns[seq] = line
}

// isStandIn reports whether the item seq goes out as a stand-in.
func (o *outbox) isStandIn(seq uint64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	_, ok := o.standIns[seq]
	return ok
}

// outboxRange is the range a hello states: the lowest and the highest seq of
// the items held (read from disk at start, or appended since), so it covers
// exactly what the agent server will send. It is not derived from the next seq:
// that one counts items that were never synced and are gone after a reset, and
// items of a quarantined segment, and the control plane would wait for seqs that
// never come. Seqs between the two ends may be missing. A stand-in replaces an
// item that is held, so it never lies above the highest one. An empty outbox
// states the zero range.
func (o *outbox) outboxRange() agentwire.OutboxRange {
	o.mu.Lock()
	defer o.mu.Unlock()
	var r agentwire.OutboxRange
	for _, s := range o.segs {
		if len(s.entries) == 0 {
			continue
		}
		first, last := s.entries[0].seq, s.entries[len(s.entries)-1].seq
		if r.FirstSeq == 0 || first < r.FirstSeq {
			r.FirstSeq = first
		}
		r.LastSeq = max(r.LastSeq, last)
	}
	return r
}

// nextSeq is the seq the next item gets.
func (o *outbox) nextSeq() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.next
}

// ackedSeq is the highest acknowledged seq.
func (o *outbox) ackedSeq() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.head.AckedSeq
}

// writeFileAtomic writes name under root, mode 0600, through a temporary
// file, fsynced and renamed over it, then fsyncs the directory of name.
func writeFileAtomic(root *os.Root, name string, data []byte) error {
	return writeFileAtomicPerm(root, name, data, 0o600)
}

// writeFileAtomicPerm is [writeFileAtomic] with the file's mode perm, set
// whatever the umask.
func writeFileAtomicPerm(root *os.Root, name string, data []byte, perm os.FileMode) error {
	tmp := name + ".tmp-" + strconv.Itoa(os.Getpid())
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	_, werr := f.Write(data)
	if werr == nil {
		werr = f.Chmod(perm)
	}
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		root.Remove(tmp)
		return fmt.Errorf("write %s: %w", name, err)
	}
	if err := root.Rename(tmp, name); err != nil {
		root.Remove(tmp)
		return fmt.Errorf("write %s: %w", name, err)
	}
	dir := "."
	if before, _, ok := strings.CutLast(name, "/"); ok {
		dir = before
	}
	d, err := root.Open(dir)
	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("write %s: sync dir: %w", name, err)
	}
	return nil
}
