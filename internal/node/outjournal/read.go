package outjournal

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"
)

// Read returns up to limit bytes of a stream from offset, synced or not. It
// never waits for output and its data never spans a gap: over one it starts
// behind it. At or past the end it returns no data, at the end. ErrNotFound:
// there is no journal of a started command, or the bytes at offset were
// acknowledged and released. ErrUnreadable: Open could not read the journal
// of the command, or the journals of its sandbox, and has none for it; it may
// still be on the disk. ErrUnstarted: the journal is there but the start of its
// command is not confirmed, see ErrUnstarted. Damaged output is a gap, see Journal.Next.
func (s *Store) Read(sandbox, command string, stream Stream, offset int64, limit int) (ReadResult, error) {
	if err := checkIDs(sandbox, command); err != nil {
		return ReadResult{}, err
	}
	if !stream.valid() || offset < 0 || limit < 1 {
		return ReadResult{}, fmt.Errorf("outjournal: bad read: stream %d, offset %d, limit %d", stream, offset, limit)
	}
	j, ok := s.Get(sandbox, command)
	if !ok {
		s.mu.Lock()
		unread := s.unreadLocked(sandbox, command)
		s.mu.Unlock()
		if unread {
			return ReadResult{}, ErrUnreadable
		}
		return ReadResult{}, ErrNotFound
	}
	if j.unconfirmed() {
		return ReadResult{}, ErrUnstarted
	}
	out := ReadResult{Offset: offset}
	for {
		at := out.Offset + int64(len(out.Data))
		p, size, done, err := j.read(stream, at, limit-len(out.Data), false)
		if err != nil {
			if len(out.Data) > 0 {
				return out, nil // the next read meets the error
			}
			return ReadResult{}, err
		}
		out.Size = size
		switch {
		case p.To == 0: // nothing more
			if len(out.Data) == 0 {
				out.Offset = size
			}
		case len(p.Data) == 0: // a gap
			if len(out.Data) == 0 {
				out.Offset = p.To
				continue
			}
		case p.From != at:
			return ReadResult{}, fmt.Errorf("outjournal: read of %s at %d got %d", j.dir, at, p.From)
		default:
			out.Data = append(out.Data, p.Data...)
			if len(out.Data) < limit {
				continue
			}
		}
		out.Done = done && out.Offset+int64(len(out.Data)) == size
		return out, nil
	}
}

// unconfirmed reports whether the journal waits for Start, Finish or Abandon.
func (j *Journal) unconfirmed() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return !j.running && !j.dropped && !j.closed
}

// Status returns what the collector may know now.
func (j *Journal) Status() Status {
	j.mu.Lock()
	defer j.mu.Unlock()
	st := Status{Dropped: j.dropped, Acked: j.acked}
	if j.syncSeg == 0 {
		return st
	}
	st.Started = time.UnixMilli(j.started)
	for i := range st.Synced {
		st.Synced[i] = max(j.syncOff[i], j.acked[i])
	}
	if j.syncEnd && j.ended != nil {
		st.End = proto.CloneOf(j.ended)
	}
	return st
}

// Next returns the next synced output of a stream at offset from, which the
// collector takes from Status.Acked first and then from the last Piece.To: a
// run of at most limit kept bytes, or a gap whose end is known. ok is false
// when nothing is synced there yet; Watch tells when that changes. With limit
// 1 it tells cheaply how long the first waiting byte has waited.
//
// Every record is checked again when it is read. One that is bad twice in a
// row is lost, and so is what follows it in the same segment file, of both
// streams: from then on that is a gap like any other, here, in Read and after
// the next Open. The command is truncated, also if it ended before, and it is
// logged. Such a gap at the end of what is written takes a sync until it is
// offered.
//
// ErrNotFound: from is below what was released, or the journal was dropped.
// Any other error, such as too many open files or a failed read, is of the
// moment and says nothing about the output: try again a little later.
func (j *Journal) Next(stream Stream, from int64, limit int) (p Piece, ok bool, err error) {
	if !stream.valid() || from < 0 || limit < 1 {
		return Piece{}, false, fmt.Errorf("outjournal: bad Next: stream %d, offset %d, limit %d", stream, from, limit)
	}
	p, _, _, err = j.read(stream, from, limit, true)
	return p, err == nil && p.To != 0, err
}

// place is where a read begins.
type place struct {
	num  uint32
	from mark
	end  int64 // of the segment's readable part
	stop int64 // of the stream in it
}

// read returns the run of bytes or the gap at offset pos, within one
// segment, or a zero Piece when there is none (yet). size and ended describe
// the stream at that moment.
func (j *Journal) read(stream Stream, pos int64, limit int, synced bool) (p Piece, size int64, ended bool, err error) {
	var seen *badRecord
	for range 100 {
		pl, gapTo, err := j.locate(stream, pos, synced, &size, &ended)
		if err != nil {
			return Piece{}, 0, false, err
		}
		if gapTo > pos {
			return Piece{From: pos, To: gapTo}, size, ended, nil
		}
		if pl.num == 0 {
			return Piece{}, size, ended, nil
		}
		p, err = j.scan(stream, pos, limit, pl)
		if err == nil {
			return p, size, ended, nil
		}
		if bad, ok := errors.AsType[*badRecord](err); ok && (seen == nil || seen.num != bad.num || seen.at.pos != bad.at.pos) {
			seen = bad // read it once more
			continue
		}
		if err := j.readFailed(pl.num, err); err != nil {
			return Piece{}, 0, false, err
		}
	}
	return Piece{}, 0, false, fmt.Errorf("outjournal: read of %s: its files keep changing", j.dir)
}

// badRecord is a record in the valid part of a segment that is not one.
type badRecord struct {
	num uint32
	at  mark // where it is, and where the streams are before it
	err error
}

func (b *badRecord) Error() string {
	return fmt.Sprintf("segment %d at %d: %v", b.num, b.at.pos, b.err)
}
func (b *badRecord) Unwrap() error { return b.err }

// locate finds the segment that holds offset pos, or the gap between two
// segments that does. Neither: nothing is recorded there.
func (j *Journal) locate(stream Stream, pos int64, synced bool, size *int64, ended *bool) (pl place, gapTo int64, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dropped || !j.running {
		return place{}, 0, ErrNotFound
	}
	*size, *ended = j.end[stream], j.ended != nil
	segs := j.segs
	if synced {
		n := sort.Search(len(segs), func(i int) bool { return segs[i].num > j.syncSeg })
		segs = segs[:n]
	}
	if len(segs) == 0 {
		return place{}, 0, nil
	}
	if pos < segs[0].start[stream] {
		return place{}, 0, ErrNotFound
	}
	// The last segment that starts at or before pos.
	i := sort.Search(len(segs), func(i int) bool { return segs[i].start[stream] > pos }) - 1
	seg := segs[i]
	pl = place{num: seg.num, from: mark{headLen, seg.start}, end: seg.size, stop: seg.end[stream]}
	if synced && seg.num == j.syncSeg {
		pl.end, pl.stop = min(pl.end, j.syncPos), min(pl.stop, j.syncOff[stream])
	}
	if pos >= pl.stop {
		if i+1 < len(segs) {
			return place{}, segs[i+1].start[stream], nil
		}
		return place{}, 0, nil
	}
	if k := sort.Search(len(seg.marks), func(k int) bool { return seg.marks[k].off[stream] > pos }); k > 0 {
		pl.from = seg.marks[k-1]
	}
	return pl, 0, nil
}

// scan reads from a segment file, without any lock: the part it reads never
// changes.
func (j *Journal) scan(stream Stream, pos int64, limit int, pl place) (p Piece, err error) {
	f, err := j.s.fs.open(j.segPath(pl.num))
	if err != nil {
		return Piece{}, err
	}
	defer f.Close() // read-only
	bp := j.s.bufs.Get().(*[]byte)
	defer j.s.bufs.Put(bp)
	sc := scanner{r: f, seed: j.seed, num: pl.num, pos: pl.from.pos, end: pl.end, buf: *bp}
	at := pl.from.off
	for at[stream] < pl.stop {
		start := mark{sc.pos, at}
		// An error after some bytes is met again by the next read.
		fail := func(err error) (Piece, error) {
			if len(p.Data) > 0 {
				return p, nil
			}
			if errors.Is(err, errBad) {
				err = &badRecord{pl.num, start, err}
			}
			return Piece{}, err
		}
		r, err := sc.next()
		if errors.Is(err, io.EOF) {
			err = fmt.Errorf("%w: output is missing", errBad)
		}
		if err != nil {
			return fail(err)
		}
		if r.kind != kindData && r.kind != kindGap {
			continue
		}
		from, to := r.offset, r.offset+int64(len(r.payload))
		if r.kind == kindGap {
			if to, err = r.gapEnd(); err != nil {
				return fail(err)
			}
		}
		if from != at[r.stream] {
			return fail(fmt.Errorf("%w: offset", errBad))
		}
		at[r.stream] = to
		if r.stream != stream || to <= pos {
			continue
		}
		if r.kind == kindGap {
			if len(p.Data) > 0 {
				return p, nil
			}
			return Piece{From: pos, To: to}, nil
		}
		if len(p.Data) == 0 {
			p = Piece{From: pos, To: pos, Seq: r.seq, At: time.UnixMilli(r.at)}
		}
		b := r.payload[pos-from:]
		b = b[:min(len(b), limit-len(p.Data))]
		p.Data = append(p.Data, b...)
		pos += int64(len(b))
		p.To = pos
		if len(p.Data) == limit {
			return p, nil
		}
	}
	return p, nil
}

// segment returns the index of a segment in j.segs, or -1. Callers hold j.mu.
func (j *Journal) segment(num uint32) int {
	return slices.IndexFunc(j.segs, func(seg *segment) bool { return seg.num == num })
}

// readFailed handles a failed read of a segment. Without an error the
// caller looks again: the file went away because it was acknowledged or given
// up, or its damaged part is a gap now.
func (j *Journal) readFailed(num uint32, err error) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dropped {
		return ErrNotFound
	}
	if j.closed {
		return ErrClosed
	}
	k := j.segment(num)
	if k < 0 {
		return nil
	}
	bad, ok := errors.AsType[*badRecord](err)
	if !ok {
		j.complainLocked("read", err)
		return fmt.Errorf("outjournal: read of %s: %w", j.dir, err)
	}
	if bad.at.pos < j.segs[k].size {
		j.damagedLocked(k, bad)
	}
	return nil
}

// damagedLocked gives up a segment from a bad record on, as Open would. The
// next segment begins behind what is lost, which makes that a gap.
func (j *Journal) damagedLocked(k int, bad *badRecord) {
	seg := j.segs[k]
	j.s.log.Error("output journal: damaged output becomes a gap", "journal", j.dir, "segment", seg.num, "at", bad.at.pos, "error", bad.err)
	j.truncated = true
	if j.ended != nil && !j.ended.Truncated {
		j.ended = proto.CloneOf(j.ended) // readers may hold the old one
		j.ended.Truncated = true
	}
	seg.size, seg.end, seg.finished = bad.at.pos, bad.at.off, false
	seg.marks = slices.DeleteFunc(seg.marks, func(m mark) bool { return m.pos >= seg.size })
	if seg.num == j.syncSeg {
		// syncOff stays: the server may know the streams up to there.
		j.syncPos = min(j.syncPos, seg.size)
	}
	if k == len(j.segs)-1 {
		j.syncEnd = false
		j.active = false
		j.tryRollLocked()
	}
	// Should the disk give the bytes back some day, they stay a gap.
	if err := j.s.fs.truncate(j.segPath(seg.num), seg.size); err != nil {
		j.complainLocked("cut damaged segment", err)
	} else if d := seg.blocks - blocksOf(seg.size); d > 0 {
		seg.blocks -= d
		j.addBlocksLocked(-d)
	}
	j.saveLocked()
	j.touchLocked(true)
	j.notifyLocked()
}
