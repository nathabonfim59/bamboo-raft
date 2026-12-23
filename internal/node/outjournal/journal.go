package outjournal

import (
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	metaName = "meta.json"
	metaTemp = "meta.tmp"
	// markEvery is the distance of index entries in a segment file. It
	// bounds what a read scans before the first byte it wants.
	markEvery = 64 << 10
	// rollBelow is the room in a segment that is not worth splitting a
	// longer write for.
	rollBelow = 1 << 10
	// roomMax bounds the answer of Room.
	roomMax = 1 << 20
	// maxSignal bounds the one text in a command's end.
	maxSignal = 64
)

// meta is meta.json. The command's text is only there as a hash.
type meta struct {
	Version         int    `json:"version"`
	Sandbox         string `json:"sandbox"`
	Command         string `json:"command"`
	ProcessID       uint32 `json:"process_id"`
	MaxStreamBytes  uint64 `json:"max_stream_bytes"`
	TextSHA256      string `json:"text_sha256"`
	BootID          string `json:"boot_id"`
	CreatedAtUnixMs int64  `json:"created_at_unix_ms"`
}

// segment is one file of a journal.
type segment struct {
	num  uint32
	size int64 // the part that counts; the file can be longer
	// Where the streams are at the segment's start and after its last
	// record. A start above the previous segment's end is a gap.
	start, end [2]int64
	marks      []mark
	f          file  // open from its creation until it is synced and full
	blocks     int64 // counted
	linked     bool  // its directory entry is synced
	finished   bool  // holds the command's end
}

// mark is an index entry: a record begins at pos, with the streams at off.
type mark struct {
	pos int64
	off [2]int64
}

// Journal is the output of one command. Its methods are safe for concurrent
// use and never wait for a sync.
type Journal struct {
	s     *Store
	spec  Spec
	dir   string
	seed  uint32
	other bool // recovered from another boot

	// Guarded by s.mu.
	sb       *sandbox
	order    uint64
	creating bool

	created int64  // unix ms
	bootID  string // of its creation

	mu      sync.Mutex
	started int64 // unix ms, with running
	running bool  // Start was called
	ended   *nodev1.OutputFinished
	dropped bool
	closed  bool
	// suspended: the journal carries the suspended mark (suspend.go).
	suspended bool

	seq   uint64
	end   [2]int64 // what the command wrote so far
	rec   [2]int64 // what the segments say of it; the rest is an open gap
	acked [2]int64
	cut   [2]bool
	// truncated: output is missing.
	truncated bool

	segs    []*segment // oldest first; a successor exists before one goes
	next    uint32     // number of the next segment
	active  bool       // the last segment takes more records
	broken  bool       // a write failed; the next segment's head repairs it
	garbage []*segment // void segments, deleted once a new one exists
	blocks  int64      // counted for all files of output
	prepaid int64      // counted but not yet in a segment

	// What is synced: everything up to syncPos of segment syncSeg.
	syncSeg    uint32
	syncPos    int64
	syncOff    [2]int64
	syncEnd    bool // the command's end too
	metaSynced bool
	gen        uint64 // of the last state written
	dirty      bool   // queued for the syncer

	logged map[string]time.Time // when each repeating complaint was last logged
}

func newJournal(s *Store, spec Spec) *Journal {
	return &Journal{
		s: s, spec: spec, dir: spec.Sandbox + "/" + spec.Command, seed: seedOf(spec.Sandbox, spec.Command),
		bootID: s.opts.BootID, next: 1,
	}
}

// writeMeta writes j's meta.json to a new file.
func (j *Journal) writeMeta(name string) error {
	b, err := json.Marshal(meta{
		Version: 1, Sandbox: j.spec.Sandbox, Command: j.spec.Command, ProcessID: j.spec.ProcessID,
		MaxStreamBytes: j.spec.MaxStreamBytes, TextSHA256: hex.EncodeToString(j.spec.TextSum[:]),
		BootID: j.bootID, CreatedAtUnixMs: j.created,
	})
	if err != nil {
		return err
	}
	f, err := j.s.fs.create(j.dir + "/" + name)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	return errors.Join(err, f.Close())
}

func (j *Journal) segPath(num uint32) string { return fmt.Sprintf("%s/%08d.seg", j.dir, num) }

// Spec returns what Create was given.
func (j *Journal) Spec() Spec { return j.spec }

// Created is when Create made the journal.
func (j *Journal) Created() time.Time { return time.UnixMilli(j.created) }

// OtherBoot reports whether the journal was made in another boot of the
// host than the store runs in. Unstarted, it then only means that a start was
// not synced: the command may have run.
func (j *Journal) OtherBoot() bool { return j.other }

// Started returns when the command started, and false while it has not.
func (j *Journal) Started() (time.Time, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.running {
		return time.Time{}, false
	}
	return time.UnixMilli(j.started), true
}

// Ended reports whether the command's end is recorded, or its journal gone.
func (j *Journal) Ended() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.ended != nil || j.dropped
}

// End is where a stream ends so far, gaps included: the offset of the next
// byte. A follower goes on from here, also after a restart of the node.
func (j *Journal) End(stream Stream) int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !stream.valid() {
		return 0
	}
	return j.end[stream]
}

// IsCut reports whether CutStream stopped a stream, also before a restart.
func (j *Journal) IsCut(stream Stream) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return stream.valid() && j.cut[stream]
}

func (s Stream) valid() bool { return s == Stdout || s == Stderr }

// Start records that the command runs. Later calls change nothing.
func (j *Journal) Start(at time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.closed && !j.dropped {
		j.startLocked(at.UnixMilli())
	}
}

func (j *Journal) startLocked(at int64) {
	if j.running {
		return
	}
	j.running, j.started = true, at
	j.tryRollLocked() // the head of the first segment says it
	j.touchLocked(false)
}

// Abandon removes the journal of a command that did not start. It does
// nothing to one that did.
func (j *Journal) Abandon() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.running {
		j.dropLocked()
	}
}

// takesLocked reports whether the stream still takes output.
func (j *Journal) takesLocked(stream Stream) bool {
	return stream.valid() && !j.closed && !j.dropped && j.ended == nil && !j.cut[stream]
}

// Append adds what the command wrote to a stream. It returns once the bytes
// are written to the file, so they may be shown to anyone; they are synced
// later. What does not fit (the cap, a bound, a failed write) becomes a gap.
// After the end, a cut or a drop it does nothing. It keeps no reference to p.
func (j *Journal) Append(stream Stream, p []byte) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.takesLocked(stream) || len(p) == 0 {
		return
	}
	j.seq++
	kept := j.keepLocked(stream, p, j.seq)
	j.gapLocked(stream, j.end[stream]+int64(len(p)-kept))
}

// Offer adds as much of p as can be kept now and returns how much that was,
// without ever making a gap: for a follower that can read the rest again.
// With n < len(p) and not capped, it calls WaitRoom and offers the rest.
//
// capped means that the stream takes no more, ever: it is at MaxStreamBytes,
// was cut, or the command ended. No room will change that, so the follower
// stops offering; when the process ends it calls Gap with the size of the
// log, which makes everything above the cap one gap.
func (j *Journal) Offer(stream Stream, p []byte) (n int, capped bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.takesLocked(stream) {
		return 0, true
	}
	if len(p) > 0 {
		if n = j.keepLocked(stream, p, j.seq+1); n > 0 {
			j.seq++
		}
	}
	return n, j.leftLocked(stream) == 0
}

// Gap says that the stream goes on at offset to and that the bytes before it
// are not kept. An offset at or below the stream's end does nothing.
func (j *Journal) Gap(stream Stream, to int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.takesLocked(stream) {
		j.gapLocked(stream, to)
	}
}

// gapLocked extends the open gap. It is recorded when it closes, with the
// next kept byte or the command's end, so refused output costs no disk.
func (j *Journal) gapLocked(stream Stream, to int64) {
	if to = min(to, maxOffset); to > j.end[stream] {
		j.end[stream] = to
		j.truncated = true
	}
}

// CutStream stops the capture of a stream for good at its end: its log was
// shortened. The command's end is then marked truncated.
func (j *Journal) CutStream(stream Stream) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.takesLocked(stream) {
		return
	}
	now := j.s.opts.Now().UnixMilli()
	j.startLocked(now)
	j.cut[stream], j.truncated = true, true
	j.controlLocked(func(b []byte, seg *segment) []byte {
		return appendRecord(b, j.seed, seg.num, record{kind: kindCut, stream: stream, offset: j.rec[stream], seq: j.seq, at: now})
	})
	j.touchLocked(false)
}

// Finish records how the command ended and reports whether this call did:
// only the first one counts. It works at every bound, and on a journal that
// was never started, which it starts. It is false too after a drop or Close.
func (j *Journal) Finish(e End) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return false
	}
	return j.finishLocked(e)
}

func (j *Journal) finishLocked(e End) bool {
	if j.dropped || j.ended != nil {
		return false
	}
	at := e.At
	if at.IsZero() {
		at = j.s.opts.Now()
	}
	j.startLocked(at.UnixMilli())
	j.truncated = j.truncated || e.Truncated
	fin := &nodev1.OutputFinished{
		Status:      e.Status,
		StdoutBytes: j.end[Stdout], StderrBytes: j.end[Stderr],
		Truncated:        j.truncated,
		FinishedAtUnixMs: at.UnixMilli(),
	}
	if e.Status == nodev1.CommandStatus_COMMAND_STATUS_EXITED && e.Exit != nil {
		fin.Exit = proto.CloneOf(e.Exit)
		// It comes from the guest: it must neither be long nor fail to
		// encode.
		sig := fin.Exit.Signal
		fin.Exit.Signal = strings.ToValidUTF8(sig[:min(len(sig), maxSignal)], "")
	}
	j.ended = fin
	j.controlLocked(j.appendEndLocked)
	j.touchLocked(true)
	j.s.wakeJournal(j)
	return true
}

// appendEndLocked encodes the records that end the journal.
func (j *Journal) appendEndLocked(b []byte, seg *segment) []byte {
	at := j.ended.FinishedAtUnixMs
	for i := range j.rec {
		if j.rec[i] < j.end[i] {
			b = appendRecord(b, j.seed, seg.num, gapRecord(Stream(i), j.rec[i], j.end[i], j.seq, at))
		}
	}
	// Marshal fails only on invalid UTF-8, which finishLocked removed.
	p, err := proto.Marshal(j.ended)
	if err != nil {
		j.s.log.Error("output journal: encode the end", "journal", j.dir, "error", err)
	}
	return appendRecord(b, j.seed, seg.num, record{kind: kindFinished, seq: j.seq, at: at, payload: p})
}

// controlLocked writes records that must not be refused. If that fails, the
// head of the next segment says the same.
func (j *Journal) controlLocked(encode func([]byte, *segment) []byte) {
	if j.broken {
		return
	}
	if !j.active {
		j.tryRollLocked()
		return
	}
	seg := j.segs[len(j.segs)-1]
	buf := encode(nil, seg)
	if j.writeLocked(seg, buf) && j.ended != nil {
		seg.end, j.rec, seg.finished = j.end, j.end, true
	}
}

// leftLocked is how many bytes the cap still allows.
func (j *Journal) leftLocked(stream Stream) int64 {
	limit := int64(maxOffset)
	if m := j.spec.MaxStreamBytes; m > 0 && m < maxOffset {
		limit = int64(m)
	}
	return max(0, limit-j.end[stream])
}

// keepLocked writes as much of p as the cap and the bounds allow, as write
// number seq, and returns how much.
func (j *Journal) keepLocked(stream Stream, p []byte, seq uint64) int {
	now := j.s.opts.Now().UnixMilli()
	j.startLocked(now)
	p = p[:min(int64(len(p)), j.leftLocked(stream))]
	kept := 0
	for kept < len(p) {
		n := j.recordLocked(stream, p[kept:], seq, now)
		if n == 0 {
			break
		}
		kept += n
	}
	return kept
}

// recordLocked writes one record with the beginning of p, after the open gap
// if there is one. It returns the number of bytes it kept.
func (j *Journal) recordLocked(stream Stream, p []byte, seq uint64, now int64) int {
	if j.broken {
		return 0
	}
	n, roll := j.reserveLocked(stream, len(p))
	defer j.refundLocked()
	if n == 0 || roll && !j.tryRollLocked() {
		return 0
	}
	seg := j.segs[len(j.segs)-1]
	before := mark{seg.size, seg.end}
	bp := j.s.bufs.Get().(*[]byte)
	defer j.s.bufs.Put(bp)
	b := (*bp)[:0]
	if from, to := j.rec[stream], j.end[stream]; from < to {
		b = appendRecord(b, j.seed, seg.num, gapRecord(stream, from, to, seq, now))
	}
	b = appendRecord(b, j.seed, seg.num, record{
		kind: kindData, stream: stream, offset: j.end[stream], seq: seq, at: now, payload: p[:n]})
	if !j.writeLocked(seg, b) {
		return 0
	}
	seg.addMark(before)
	j.end[stream] += int64(n)
	j.rec[stream] = j.end[stream]
	seg.end = j.rec
	j.touchLocked(false)
	return n
}

// addMark indexes the record at m if the last entry is far enough away.
func (seg *segment) addMark(m mark) {
	last := int64(headLen)
	if k := len(seg.marks); k > 0 {
		last = seg.marks[k-1].pos
	}
	if m.pos-last >= markEvery {
		seg.marks = append(seg.marks, m)
	}
}

// plan decides how to write the next record of a stream: n of want bytes
// with pre bytes of other records before them, in the segment of the given
// size (0: there is none) or, with roll, in a new one, for cost more blocks
// of the free ones. n is 0 only if not one byte fits.
func plan(size, segMax, free int64, pre, want int) (n int, roll bool, cost int64) {
	fit := func(size, blocks int64) int {
		room := min(segMax, blocks*block) - size - int64(pre) - headerLen
		return int(max(0, min(room, int64(want), maxPayload)))
	}
	if size > 0 {
		n = fit(size, blocksOf(size)+free)
	}
	if n < min(want, rollBelow) {
		if m := fit(headLen, free); m > n {
			return m, true, blocksOf(headLen + int64(pre+headerLen+m))
		}
	}
	if n == 0 {
		return 0, false, 0
	}
	return n, false, max(0, blocksOf(size+int64(pre+headerLen+n))-blocksOf(size))
}

// sizeLocked is the size of the segment that takes records, 0 for none.
func (j *Journal) sizeLocked() int64 {
	if !j.active {
		return 0
	}
	return j.segs[len(j.segs)-1].size
}

// preLocked is the length of the gap record the stream's next byte needs.
func (j *Journal) preLocked(stream Stream) int {
	if j.rec[stream] < j.end[stream] {
		return gapLen
	}
	return 0
}

// reserveLocked plans a record and counts its blocks at once, so journals
// that write at the same time can't pass a bound together.
func (j *Journal) reserveLocked(stream Stream, want int) (n int, roll bool) {
	pre, size := j.preLocked(stream), j.sizeLocked()
	// Most writes stay in their block and need nothing from the store.
	if l := size + int64(pre+headerLen+want); size > 0 && want <= maxPayload && l <= j.s.segMax && blocksOf(l) == blocksOf(size) {
		return want, false
	}
	j.s.mu.Lock()
	defer j.s.mu.Unlock()
	n, roll, cost := plan(size, j.s.segMax, j.freeLocked(), pre, want)
	j.countLocked(cost)
	j.prepaid = cost
	return n, roll
}

// freeLocked is how many blocks j may take. Callers hold j.mu and s.mu.
func (j *Journal) freeLocked() int64 {
	free := j.s.freeLocked(j.sb)
	if j.blocks == 0 {
		free++ // its first block is part of the fixed cost
	}
	return free
}

// countLocked adds n blocks to what j takes. Callers hold j.mu and s.mu.
func (j *Journal) countLocked(n int64) {
	old := max(0, j.blocks-1)
	j.blocks += n
	if d := max(0, j.blocks-1) - old; d != 0 {
		j.s.chargeLocked(j.sb, d*block)
	}
}

func (j *Journal) addBlocksLocked(n int64) {
	if n == 0 {
		return
	}
	j.s.mu.Lock()
	defer j.s.mu.Unlock()
	j.countLocked(n)
}

// refundLocked gives back what a reservation did not use.
func (j *Journal) refundLocked() {
	j.addBlocksLocked(-j.prepaid)
	j.prepaid = 0
}

// growLocked counts a segment's blocks up to size, from the reservation
// first. It is never refused: ends and gaps must always find room.
func (j *Journal) growLocked(seg *segment, size int64) {
	need := blocksOf(size) - seg.blocks
	if need <= 0 {
		return
	}
	seg.blocks += need
	paid := min(need, j.prepaid)
	j.prepaid -= paid
	j.addBlocksLocked(need - paid)
}

// writeLocked appends encoded records to the active segment. After an error
// nothing more goes into that file: how much of b it holds is unknown.
func (j *Journal) writeLocked(seg *segment, b []byte) bool {
	j.growLocked(seg, seg.size+int64(len(b)))
	if _, err := seg.f.Write(b); err != nil {
		j.breakLocked(whatWrite, err)
		return false
	}
	seg.size += int64(len(b))
	return true
}

// breakLocked stops writing until the syncer repaired the journal, which it
// tries at once and then with every tick. Output meanwhile becomes a gap.
func (j *Journal) breakLocked(what string, err error) {
	j.active = false
	j.broken = true
	j.complainLocked(what, err)
	j.touchLocked(true)
}

// Complaints about losing output or not getting it to the disk. After a sync
// that worked the next one is news again.
const (
	whatWrite   = "write"
	whatSegment = "new segment"
	whatMeta    = "write meta"
	whatOpen    = "open for sync"
	whatSync    = "sync failed, unsynced output is given up"
)

// complainLocked logs an error that can repeat with every write or tick, at
// most once a minute.
func (j *Journal) complainLocked(what string, err error) {
	if at, ok := j.logged[what]; ok && time.Since(at) < time.Minute {
		return
	}
	if j.logged == nil {
		j.logged = map[string]time.Time{}
	}
	j.logged[what] = time.Now()
	j.s.log.Error("output journal: "+what, "journal", j.dir, "error", err)
}

// recoveredLocked makes the next of those complaints appear.
func (j *Journal) recoveredLocked() {
	for _, what := range []string{whatWrite, whatSegment, whatMeta, whatOpen, whatSync} {
		delete(j.logged, what)
	}
}

// tryRollLocked starts a new segment. If that fails the journal is broken.
func (j *Journal) tryRollLocked() bool {
	if j.broken {
		return false
	}
	if err := j.rollLocked(); err != nil {
		j.breakLocked(whatSegment, err)
		return false
	}
	return true
}

// rollLocked starts a new segment after the last one. Its head carries
// everything that earlier records said, the command's end included, so it
// also repairs a journal whose last write failed.
func (j *Journal) rollLocked() error {
	if j.next > 99999999 {
		return errors.New("out of segment numbers")
	}
	seg := &segment{num: j.next, start: j.rec, end: j.rec}
	j.next++
	h := head{start: j.rec, started: j.started}
	var last *segment
	if k := len(j.segs); k > 0 {
		last = j.segs[k-1]
		h.prev, h.prevLen = last.num, last.size
	}
	if j.truncated {
		h.flags |= headTruncated
	}
	for i, cut := range j.cut {
		if cut {
			h.flags |= cutFlag(Stream(i))
		}
	}
	b := appendRecord(nil, j.seed, seg.num, record{kind: kindHead, seq: j.seq, at: j.started, payload: h.encode()})
	if j.ended != nil {
		b = j.appendEndLocked(b, seg)
		seg.end, seg.finished = j.end, true
	}
	path := j.segPath(seg.num)
	f, err := j.s.fs.create(path)
	if err != nil {
		return err
	}
	j.growLocked(seg, int64(len(b)))
	if _, err := f.Write(b); err != nil {
		err = errors.Join(err, f.Close())
		// A file that stays is void, as it is not the last one's successor
		// any more once the next attempt works.
		if rerr := j.s.fs.remove(path); rerr != nil {
			j.garbage = append(j.garbage, seg)
			return errors.Join(err, rerr)
		}
		j.addBlocksLocked(-seg.blocks)
		return err
	}
	seg.f, seg.size = f, int64(len(b))
	j.segs = append(j.segs, seg)
	j.rec = seg.end
	j.active = true
	if last != nil && last.f != nil && j.syncedLocked(last) {
		j.closeSegLocked(last)
	}
	return nil
}

// syncedLocked reports whether all of seg is synced.
func (j *Journal) syncedLocked(seg *segment) bool {
	return seg.num < j.syncSeg || seg.num == j.syncSeg && seg.size <= j.syncPos
}

func (j *Journal) closeSegLocked(seg *segment) {
	if seg.f == nil {
		return
	}
	// Everything in it is synced or given up, so an error loses nothing.
	if err := seg.f.Close(); err != nil {
		j.complainLocked("close segment", err)
	}
	seg.f = nil
}

// Room is how many bytes of the stream would be kept now, at least: room
// changes with every journal that shares the bound, so a follower uses Offer
// and not Room to decide what to keep. The answer is at most 1 MiB. capped
// means that the cap and not the disk is the limit.
func (j *Journal) Room(stream Stream) (n int64, capped bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.takesLocked(stream) {
		return 0, true
	}
	left := j.leftLocked(stream)
	if j.broken {
		return 0, left == 0
	}
	j.s.mu.Lock()
	free := j.freeLocked()
	j.s.mu.Unlock()
	size, pre := j.sizeLocked(), j.preLocked(stream)
	for n < roomMax {
		k, roll, cost := plan(size, j.s.segMax, free, pre, maxPayload)
		if k == 0 {
			break
		}
		if roll {
			size = headLen
		}
		size += int64(pre + headerLen + k)
		n, free, pre = n+int64(k), free-cost, 0
	}
	n = min(n, roomMax)
	if left <= n {
		return left, true
	}
	return n, false
}

// WaitRoom waits until the journal can take at least one byte more on the
// disk, which is at once when it can now. It knows nothing of MaxStreamBytes:
// it never blocks for a stream that is capped, and returning does not mean
// that a capped stream takes something. The error is ErrEnded, ErrClosed or
// the context's.
func (j *Journal) WaitRoom(ctx context.Context) error {
	for {
		w, err := j.roomOrWaiter()
		if w == nil {
			return err
		}
		select {
		case <-w.ch:
		case <-ctx.Done():
			j.s.mu.Lock()
			delete(j.s.waiters, w)
			j.s.mu.Unlock()
			return context.Cause(ctx)
		}
	}
}

// roomOrWaiter returns no waiter if there is room or never will be.
func (j *Journal) roomOrWaiter() (*waiter, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	switch {
	case j.dropped || j.ended != nil:
		return nil, ErrEnded
	case j.closed:
		return nil, ErrClosed
	}
	j.s.mu.Lock()
	defer j.s.mu.Unlock()
	if !j.broken {
		// The stream that needs more: then Offer works for both.
		pre := max(j.preLocked(Stdout), j.preLocked(Stderr))
		if n, _, _ := plan(j.sizeLocked(), j.s.segMax, j.freeLocked(), pre, 1); n > 0 {
			return nil, nil
		}
	}
	w := &waiter{j: j, ch: make(chan struct{})}
	j.s.waiters[w] = struct{}{}
	return w, nil
}

// Ack takes the server's acknowledgement: it holds, or gave up, everything
// below the offsets. They only move forward; one above the end means the
// end. With finished the server has the command's end too: if the command
// ended and both offsets reached their ends, the journal is dropped. Room is
// freed soon after, not before Ack returns.
func (j *Journal) Ack(stdout, stderr int64, finished bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dropped || j.closed {
		return
	}
	moved := false
	for i, off := range [2]int64{stdout, stderr} {
		if off = min(off, j.end[i]); off > j.acked[i] {
			j.acked[i] = off
			moved = true
		}
	}
	if finished && j.ended != nil && j.acked == j.end {
		j.dropLocked()
		return
	}
	if !moved {
		return
	}
	j.saveLocked()
	if j.releasableLocked() {
		j.touchLocked(true)
	}
	j.notifyLocked()
}

// doneLocked reports whether everything up to the end of the oldest segment
// is acknowledged, a gap between it and the next one included: that gap is
// nowhere else.
func (j *Journal) doneLocked() bool {
	end := j.rec
	if len(j.segs) > 1 {
		end = j.segs[1].start
	}
	return end[0] <= j.acked[0] && end[1] <= j.acked[1]
}

// releasableLocked reports whether the syncer can free something: the oldest
// segment is acknowledged and not just the nearly empty last one.
func (j *Journal) releasableLocked() bool {
	return len(j.segs) > 0 && j.doneLocked() && (len(j.segs) > 1 || j.segs[0].blocks > 1)
}

// saveLocked writes the state file. An error costs no output: an older state
// only makes the node repeat itself after a restart.
func (j *Journal) saveLocked() {
	st := state{
		gen: j.gen + 1, acked: j.acked, truncated: j.truncated,
		syncSeg: j.syncSeg, syncPos: j.syncPos, syncOff: j.syncOff,
	}
	if err := writeState(j.s.fs, j.dir, j.seed, st); err != nil {
		j.complainLocked("write state", err)
		return
	}
	j.gen = st.gen
}

// Discard drops the journal, whether the command runs or not. Nothing is
// captured any more; all its output is lost.
func (j *Journal) Discard() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.dropLocked()
}

// dropLocked makes the journal disappear: from the store at once, from the
// disk with one rename, after which Open never takes it for a journal. The
// syncer deletes the files.
func (j *Journal) dropLocked() {
	if j.dropped || j.closed {
		return
	}
	j.dropped = true
	j.active = false
	for _, seg := range j.segs {
		j.closeSegLocked(seg)
	}
	path, err := j.s.moveAside(j.dir, j.spec.Sandbox, droppedPrefix, j.spec.Command)
	if err != nil {
		// Without meta.json it is no journal either.
		j.s.log.Error("output journal: can't rename a dropped journal", "journal", j.dir, "error", err)
		path = j.dir
		if err := j.s.fs.remove(j.dir + "/" + metaName); err != nil {
			j.s.log.Error("output journal: can't remove a dropped journal", "journal", j.dir, "error", err)
		}
	}
	j.segs, j.garbage = nil, nil
	j.notifyLocked()
	s := j.s
	s.mu.Lock()
	if s.sandboxes[j.sb.id] == j.sb && j.sb.journals[j.spec.Command] == j {
		delete(j.sb.journals, j.spec.Command)
	}
	s.trash = append(s.trash, trash{sb: j.sb, path: path, used: max(0, j.blocks-1) * block})
	s.kickLocked()
	s.mu.Unlock()
	s.wakeJournal(j)
}

// closeFiles closes what Close left open and reports output that is not
// synced.
func (j *Journal) closeFiles() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dropped {
		return nil
	}
	for _, seg := range j.segs {
		j.closeSegLocked(seg)
	}
	if k := len(j.segs); j.broken || k > 0 && !j.syncedLocked(j.segs[k-1]) {
		return fmt.Errorf("outjournal: output of %s is not synced", j.dir)
	}
	return nil
}

// validTime keeps hostile times out of time.UnixMilli's overflow.
func validTime(ms int64) bool { return ms > math.MinInt64/4 && ms < math.MaxInt64/4 }
