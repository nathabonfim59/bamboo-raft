package outjournal

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
)

// errOpen marks a sync that did not happen because the file could not be
// opened. Nothing is known to be lost then, so it can be tried again.
var errOpen = errors.New("open for sync")

// syncPath syncs a file or directory by name.
func (s *Store) syncPath(name string) error {
	f, err := s.fs.open(name)
	if err != nil {
		return fmt.Errorf("%w: %w", errOpen, err)
	}
	return errors.Join(f.Sync(), f.Close())
}

// run is the syncer: it serves urgent journals and deletes dropped ones at
// once, the other dirty ones every second, until Close.
func (s *Store) run() {
	defer close(s.done)
	var tick <-chan time.Time
	for {
		s.serveUrgent()
		s.mu.Lock()
		if tick == nil && len(s.dirty) > 0 {
			tick = time.After(syncEvery)
		}
		s.mu.Unlock()
		select {
		case <-s.wake:
		case <-tick:
			tick = nil
			s.serveDirty()
		case <-s.quit:
			s.serveUrgent()
			s.serveDirty()
			return
		}
	}
}

// serveDirty syncs every journal that is dirty now.
func (s *Store) serveDirty() {
	s.mu.Lock()
	batch := make([]*Journal, 0, len(s.dirty))
	for j := range s.dirty {
		batch = append(batch, j)
	}
	clear(s.dirty)
	s.mu.Unlock()
	for _, j := range batch {
		j.service()
		s.serveUrgent()
	}
}

func (s *Store) serveUrgent() {
	for {
		s.mu.Lock()
		if len(s.urgent) == 0 {
			s.mu.Unlock()
			break
		}
		j := s.urgent[0]
		s.urgent = slices.Delete(s.urgent, 0, 1)
		delete(s.dirty, j)
		s.mu.Unlock()
		j.service()
	}
	for s.deleteDropped() {
	}
}

// deleteDropped deletes one dropped journal and reports whether there was one.
func (s *Store) deleteDropped() bool {
	s.trashMu.Lock()
	defer s.trashMu.Unlock()
	s.mu.Lock()
	if len(s.trash) == 0 {
		s.mu.Unlock()
		return false
	}
	t := s.trash[0]
	s.trash = slices.Delete(s.trash, 0, 1)
	s.mu.Unlock()
	// The rename first, else a host crash could leave a journal without its
	// beginning.
	err := s.syncPath(t.sb.id)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		err = s.fs.removeAll(t.path)
	}
	if err != nil {
		// It stays counted. Open and Erase try again.
		s.log.Error("output journal: can't delete a dropped journal", "path", t.path, "error", err)
		return true
	}
	s.mu.Lock()
	t.sb.meta -= journalCost
	s.meta -= journalCost
	s.chargeLocked(t.sb, -t.used)
	last := len(t.sb.journals) == 0 && t.sb.used == 0 && t.sb.meta == 0
	s.forgetLocked(t.sb)
	s.mu.Unlock()
	if last {
		// Create copes with the directory going away. It stays when it is
		// not empty.
		if err := s.fs.remove(t.sb.id); err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, fs.ErrExist) {
			s.log.Warn("output journal: can't remove an empty directory", "path", t.sb.id, "error", err)
		}
	}
	return true
}

// kickLocked makes the syncer look for work. Callers hold s.mu.
func (s *Store) kickLocked() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// enqueueLocked queues j for the next tick or for now. Callers hold s.mu.
func (s *Store) enqueueLocked(j *Journal, urgent bool) {
	if urgent {
		if !slices.Contains(s.urgent, j) {
			s.urgent = append(s.urgent, j)
		}
		s.kickLocked()
		return
	}
	s.dirty[j] = struct{}{}
	if len(s.dirty) == 1 {
		s.kickLocked() // to start the tick
	}
}

// touchLocked queues j for the syncer.
func (j *Journal) touchLocked(urgent bool) {
	if j.dirty && !urgent {
		return
	}
	j.dirty = true
	j.s.mu.Lock()
	defer j.s.mu.Unlock()
	j.s.enqueueLocked(j, urgent)
}

// retryLocked queues j for the next tick after a failure.
func (j *Journal) retryLocked() {
	j.dirty = false
	j.touchLocked(false)
}

// service brings a journal's disk up to date: it repairs a failed write,
// syncs what was written, then frees what was acknowledged. Only the syncer
// calls it.
func (j *Journal) service() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.dirty = false
	for failed := false; !j.dropped; {
		if j.broken && !j.repairLocked() {
			j.retryLocked()
			return
		}
		done, err := j.syncLocked()
		switch {
		case j.dropped:
			return
		case errors.Is(err, errOpen):
			j.complainLocked(whatOpen, err)
			j.retryLocked()
			return
		case err != nil:
			j.giveUpLocked(err)
			if failed {
				j.retryLocked()
				return
			}
			failed = true
		case done:
			if !j.releaseLocked() {
				return
			}
		}
	}
}

// repairLocked goes on in a new segment after a failure.
func (j *Journal) repairLocked() bool {
	if j.running {
		if err := j.rollLocked(); err != nil {
			j.complainLocked(whatSegment, err)
			return false
		}
	}
	j.broken = false
	j.sweepLocked()
	j.s.wakeJournal(j)
	return true
}

// sweepLocked deletes void segments.
func (j *Journal) sweepLocked() {
	j.garbage = slices.DeleteFunc(j.garbage, func(seg *segment) bool { return j.unlinkLocked(seg) })
}

func (j *Journal) unlinkLocked(seg *segment) bool {
	if err := j.s.fs.remove(j.segPath(seg.num)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		j.complainLocked("delete segment", err)
		return false
	}
	j.addBlocksLocked(-seg.blocks)
	return true
}

// syncLocked syncs the oldest segment that needs it, and with the first one
// what makes the journal findable. It lets go of j.mu meanwhile. done means
// that everything written before the call is synced.
func (j *Journal) syncLocked() (done bool, err error) {
	k := slices.IndexFunc(j.segs, func(seg *segment) bool { return !j.syncedLocked(seg) })
	if k < 0 && j.metaSynced {
		return true, nil
	}
	var (
		f       file
		path    string
		pos     int64
		off     [2]int64
		num     uint32
		linked  = true
		fin     bool
		newMeta = !j.metaSynced
		last    = k == len(j.segs)-1 || k < 0
	)
	if k >= 0 {
		seg := j.segs[k]
		f, path, num, pos, off, linked, fin = seg.f, j.segPath(seg.num), seg.num, seg.size, seg.end, seg.linked, seg.finished
	}
	if last {
		j.dirty = false // what is written from here on is for the next time
	}
	s := j.s
	j.mu.Unlock()
	err = func() error {
		if newMeta {
			if err := s.syncPath(j.dir + "/" + metaName); err != nil {
				return err
			}
		}
		if f != nil {
			if err := f.Sync(); err != nil {
				return err
			}
		} else if num != 0 {
			if err := s.syncPath(path); err != nil {
				return err
			}
		}
		if !linked || newMeta {
			if err := s.syncPath(j.dir); err != nil {
				return err
			}
		}
		if newMeta {
			if err := s.syncPath(j.spec.Sandbox); err != nil {
				return err
			}
			return s.syncPath(".")
		}
		return nil
	}()
	j.mu.Lock()
	if j.dropped || err != nil {
		return false, err
	}
	j.metaSynced = true
	j.recoveredLocked()
	if num != 0 {
		j.syncSeg, j.syncPos, j.syncOff, j.syncEnd = num, pos, off, fin
		if k := j.segment(num); k >= 0 && pos > j.segs[k].size { // damaged meanwhile
			j.syncPos, j.syncEnd = j.segs[k].size, false
		}
		for i, seg := range j.segs {
			if !j.syncedLocked(seg) {
				break
			}
			seg.linked = true
			if i == len(j.segs)-1 && j.ended != nil {
				j.active = false
			}
			if i < len(j.segs)-1 || !j.active {
				j.closeSegLocked(seg)
			}
		}
		j.saveLocked()
		j.notifyLocked()
	}
	return last, nil
}

// giveUpLocked handles a failed sync. The kernel may have dropped what was
// not yet on the disk and may say yes the next time, so nothing after the
// synced position is trusted: it becomes a gap, in a new file.
func (j *Journal) giveUpLocked(cause error) {
	j.complainLocked(whatSync, cause)
	if !j.metaSynced {
		if err := j.renewMeta(); err != nil {
			j.complainLocked(whatMeta, err)
		}
	}
	if !j.running {
		return
	}
	off := j.syncOff
	if j.syncSeg == 0 && len(j.segs) > 0 {
		off = j.segs[0].start
	}
	var kept []*segment
	for _, seg := range j.segs {
		j.closeSegLocked(seg)
		if seg.num > j.syncSeg {
			j.garbage = append(j.garbage, seg)
			continue
		}
		if seg.num == j.syncSeg && seg.size > j.syncPos {
			seg.size, seg.end, seg.finished = j.syncPos, j.syncOff, j.syncEnd
			seg.marks = slices.DeleteFunc(seg.marks, func(m mark) bool { return m.pos >= seg.size })
		}
		kept = append(kept, seg)
	}
	if off != j.end {
		j.truncated = true
		if j.ended != nil {
			j.ended = proto.CloneOf(j.ended) // readers may hold the old one
			j.ended.Truncated = true
		}
	}
	j.segs, j.rec = kept, off
	j.active, j.broken = false, true
}

// renewMeta writes meta.json again, into a new file.
func (j *Journal) renewMeta() error {
	if err := j.s.fs.remove(j.dir + "/" + metaTemp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := j.writeMeta(metaTemp); err != nil {
		return err
	}
	return j.s.fs.rename(j.dir+"/"+metaTemp, j.dir+"/"+metaName)
}

// releaseLocked frees acknowledged segments. The last one can only go after
// another took its place: then it starts that and returns true, and the
// caller syncs it and comes back.
func (j *Journal) releaseLocked() bool {
	j.sweepLocked()
	for len(j.segs) > 1 && j.doneLocked() && j.syncSeg >= j.segs[1].num {
		if !j.unlinkLocked(j.segs[0]) {
			j.retryLocked()
			return false
		}
		j.segs = slices.Delete(j.segs, 0, 1)
	}
	if len(j.segs) == 1 && j.releasableLocked() {
		return j.tryRollLocked()
	}
	return false
}
