package collector

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
)

const (
	movePage = 4 // spooled segments read at once, up to 4 MiB each
	// sweepPage is how many objects are checked in one query, maxOrphans how
	// many one sweep deletes; the next sweep goes on.
	sweepPage  = 500
	maxOrphans = 10000
	// unspoolTries is how often the mover repeats an UnspoolSegment that failed
	// before it leaves the segment for its next round.
	unspoolTries = 3
)

// --- Mover --------------------------------------------------------------------------

// runMover uploads spooled segments every MoveInterval until ctx ends.
func (c *Collector) runMover(ctx context.Context) {
	m := &mover{c: c, skip: map[segmentID]time.Time{}}
	for ctx.Err() == nil {
		if err := m.round(ctx); err != nil && ctx.Err() == nil && c.notice("mover") {
			c.log.WarnContext(ctx, "output collector: the spool was not moved; trying again", "error", err)
		}
		sleep(ctx, c.o.MoveInterval)
	}
}

// mover moves the spool to the object store.
type mover struct {
	c *Collector
	// skip holds the segments whose upload failed, until when they are passed
	// over. Without it a segment the store never takes would keep everything
	// behind it in the spool, and a full spool stops every account.
	skip       map[segmentID]time.Time
	recoveries uint64
}

// round moves what it can, oldest first. While the object store is failing the
// first failure ends the round, so a dead store costs one PUT per round.
func (m *mover) round(ctx context.Context) error {
	// Almost always there is nothing, which needs no lock.
	if segs, err := m.c.o.Store.SpooledAfter(ctx, nil, 1); err != nil || len(segs) == 0 {
		return err
	}
	release, locked, err := m.c.o.Store.TryLockOutputJob(ctx, db.OutputMover)
	if err != nil || !locked {
		return err
	}
	defer release()

	now := time.Now()
	maps.DeleteFunc(m.skip, func(_ segmentID, until time.Time) bool { return !now.Before(until) })
	if n := m.c.health.recoveries(); n != m.recoveries {
		m.recoveries = n
		clear(m.skip) // most of them failed only because the store was down
	}
	var after *db.SpoolCursor
	for {
		segs, err := m.c.o.Store.SpooledAfter(ctx, after, movePage)
		if err != nil || len(segs) == 0 {
			return err
		}
		for _, seg := range segs {
			after = &db.SpoolCursor{CreatedAt: seg.CreatedAt, CommandID: seg.CommandID, Stream: seg.Stream, Start: seg.Start}
			id := segmentID{seg.CommandID, seg.Stream, seg.Start}
			if _, ok := m.skip[id]; ok {
				continue
			}
			if err := m.move(ctx, seg); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				m.skip[id] = time.Now().Add(m.c.o.MoveSkip)
				if errors.Is(err, errFenced) {
					continue // the deletion's output step removes the row
				}
				if m.c.health.failing() {
					return nil // logged when it began
				}
				if m.c.notice("move") {
					m.c.log.WarnContext(ctx, "output collector: a spooled segment was not moved; trying it again later",
						"command_id", seg.CommandID, "error", err)
				}
			}
		}
	}
}

// move uploads one segment and has its row name the object.
func (m *mover) move(ctx context.Context, seg db.OutputSegment) error {
	key, err := newObjectKey(seg.OwnerID, seg.SandboxID, seg.CommandID, seg.Stream, seg.Start)
	if err != nil {
		return err
	}
	if !m.c.unfenced(ctx, seg.SandboxID, seg.CommandID) {
		// Its sandbox is deleted: the deletion removes the row; uploading it
		// now would leave an object behind the deletion's listing.
		return errFenced
	}
	err = m.c.putObject(ctx, key, seg.Inline)
	// Deleted while the PUT ran: its object goes here, however the PUT ended.
	fenced := m.c.dropIfFenced(ctx, seg.SandboxID, seg.CommandID, key)
	if err != nil {
		if ctx.Err() == nil {
			m.c.storeRefused(segmentID{seg.CommandID, seg.Stream, seg.Start}, err)
		}
		m.c.dropObject(key) // no row ever heard of it
		return err
	}
	m.c.storeWorks()
	if fenced {
		return errFenced
	}
	unsure := false
	for try := range unspoolTries {
		if try > 0 {
			sleep(ctx, m.c.o.RetryDelay)
		}
		var moved bool
		moved, err = m.c.o.Store.UnspoolSegment(ctx, seg.CommandID, seg.Stream, seg.Start, key)
		if err == nil {
			if !moved {
				m.c.dropObject(key) // its output was erased, or another mover was first
			}
			return nil
		}
		// Anything but a lock timeout may have been committed; then the row
		// names the object already.
		unsure = unsure || !db.IsLockTimeout(err)
	}
	if !unsure {
		m.c.dropObject(key)
	}
	return err
}

// --- Sweep --------------------------------------------------------------------------

// runSweep deletes objects without a row every SweepInterval until ctx ends.
func (c *Collector) runSweep(ctx context.Context) {
	sleep(ctx, min(firstSweep, c.o.SweepInterval))
	for ctx.Err() == nil {
		if err := c.sweep(ctx); err != nil && ctx.Err() == nil && c.notice("sweep") {
			c.log.WarnContext(ctx, "output collector: sweep stopped early", "error", err)
		}
		sleep(ctx, c.o.SweepInterval)
	}
}

// sweep deletes the objects under logs/ that are older than SweepAge and that
// no row names: what a crash between a PUT and its append left, and what the
// retention of command records leaves. Nothing is deleted before the listing
// ended without an error, and each object is checked once more right before
// its delete; a check that fails ends the sweep. A key that is not of our form
// is never deleted, only counted.
func (c *Collector) sweep(ctx context.Context) error {
	release, locked, err := c.o.Store.TryLockOutputJob(ctx, db.OutputSweep)
	if err != nil || !locked {
		return err
	}
	defer release()

	cutoff := time.Now().Add(-c.o.SweepAge)
	var page, orphans []db.OutputObject
	check := func() error {
		stored, err := c.o.Store.StoredOutputObjects(ctx, page)
		if err != nil {
			return err
		}
		for _, o := range page {
			if !stored[o.Key] {
				orphans = append(orphans, o)
			}
		}
		page = page[:0]
		return nil
	}
	unknown := 0
	for info, err := range c.o.Objects.List(ctx, objectPrefix) {
		if err != nil {
			return fmt.Errorf("list output objects: %w", err)
		}
		// A store that gives no time gives no age.
		if info.Modified.IsZero() || !info.Modified.Before(cutoff) {
			continue
		}
		o, ok := parseObjectKey(info.Key)
		if !ok {
			unknown++
			continue
		}
		if page = append(page, o); len(page) == sweepPage {
			if err := check(); err != nil {
				return err
			}
		}
		if len(orphans) >= maxOrphans {
			break
		}
	}
	if err := check(); err != nil {
		return err
	}
	if unknown > 0 {
		c.log.WarnContext(ctx, "output collector: objects under logs/ with a key of another form; left alone", "objects", unknown)
	}
	deleted := 0
	defer func() {
		if deleted > 0 {
			c.log.InfoContext(ctx, "output collector: deleted objects without a row", "objects", deleted)
		}
	}()
	for _, o := range orphans {
		stored, err := c.o.Store.StoredOutputObjects(ctx, []db.OutputObject{o})
		if err != nil {
			return err
		}
		if stored[o.Key] {
			continue
		}
		if err := c.o.Objects.Delete(ctx, o.Key); err != nil && !errors.Is(err, objstore.ErrNotFound) {
			return fmt.Errorf("delete an output object: %w", err)
		}
		deleted++
	}
	return nil
}
