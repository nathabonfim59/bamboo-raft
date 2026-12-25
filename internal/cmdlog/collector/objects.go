package collector

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
)

// --- Keys --------------------------------------------------------------------------

// objectPrefix holds every output object.
const objectPrefix = "logs/"

var streamNames = [...]string{"stdout", "stderr"}

// newObjectKey returns logs/<owner>/<sandbox>/<command>/<stream>-<offset>-<rand>.
// The random part makes a key belong to one upload: nobody else writes it, so
// who made it may delete it as long as no row can name it.
func newObjectKey(owner uuid.UUID, sandbox, command string, stream db.OutputStream, from int64) (string, error) {
	if stream != db.StreamStdout && stream != db.StreamStderr {
		return "", fmt.Errorf("collector: object key of stream %d", stream)
	}
	key := fmt.Sprintf("%s%s/%s/%s/%s-%d-%s", objectPrefix, owner, sandbox, command, streamNames[stream-1], from, rand.Text())
	if !objstore.ValidKey(key) {
		return "", errors.New("collector: invalid object key")
	}
	return key, nil
}

func objectKey(cmd *command, seg *segment) (string, error) {
	return newObjectKey(cmd.owner, cmd.key.sandbox, cmd.key.command, db.OutputStream(seg.stream+1), seg.from)
}

// parseObjectKey returns the segment a key of newObjectKey names; false for any
// other key.
func parseObjectKey(key string) (db.OutputObject, bool) {
	rest, ok := strings.CutPrefix(key, objectPrefix)
	if !ok {
		return db.OutputObject{}, false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 4 || !validID(parts[0]) || !validID(parts[1]) || !validID(parts[2]) {
		return db.OutputObject{}, false
	}
	name := strings.Split(parts[3], "-")
	if len(name) != 3 || name[2] == "" {
		return db.OutputObject{}, false
	}
	o := db.OutputObject{Key: key, CommandID: parts[2]}
	switch name[0] {
	case streamNames[0]:
		o.Stream = db.StreamStdout
	case streamNames[1]:
		o.Stream = db.StreamStderr
	default:
		return db.OutputObject{}, false
	}
	var err error
	if o.Start, err = strconv.ParseInt(name[1], 10, 64); err != nil || strconv.FormatInt(o.Start, 10) != name[1] || o.Start < 0 {
		return db.OutputObject{}, false
	}
	return o, true
}

// --- PUTs --------------------------------------------------------------------------

// errOtherObject: the key holds something that is not the segment.
var errOtherObject = errors.New("collector: the key holds another object")

// putObject writes one object within PutTimeout.
func (c *Collector) putObject(ctx context.Context, key string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, c.o.PutTimeout)
	defer cancel()
	err := c.o.Objects.PutIfAbsent(ctx, key, bytes.NewReader(data), int64(len(data)))
	if !errors.Is(err, objstore.ErrExists) {
		return err
	}
	// Only an earlier try for the same segment can have written the key. A
	// service may also say so while that try is still under way, so look.
	info, err := c.o.Objects.Head(ctx, key)
	if err != nil {
		return err
	}
	if info.Size != int64(len(data)) {
		return fmt.Errorf("%w: %d bytes, want %d", errOtherObject, info.Size, len(data))
	}
	return nil
}

// segmentID names a segment, whatever object it is uploaded as.
type segmentID struct {
	command string
	stream  db.OutputStream
	start   int64
}

// health is what the process knows of the object store, shared by every node's
// sessions and the mover, and so by all accounts. While it is failing, new
// segments go straight to the spool instead of each waiting for its own PUT to
// time out.
//
// One segment that can't be put must not do that to everybody, so the store
// counts as failing only after PUTs of two different segments failed with no
// successful PUT in between. These errors count: no answer within PutTimeout,
// a connection that can't be made or breaks, and an answer that refuses the
// PUT (a server error, too many requests, denied credentials, a missing
// bucket). objstore.Store does not say whether a refusal was about the one
// object or about all, which is what the second segment is for. Not counted:
// a PUT that ended with the lease, the stream or the process, an invalid key,
// and an object that exists with another size.
type health struct {
	probe time.Duration // how often one segment may be put while failing

	mu        sync.Mutex
	open      bool // failing
	last      segmentID
	failed    bool // last is set
	probeAt   time.Time
	recovered uint64 // times it worked again
}

// allow reports whether a segment may be put. While the store is failing that
// is one segment per probe interval.
func (h *health) allow() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.open && now.Before(h.probeAt) {
		return false
	}
	if h.open {
		h.probeAt = now.Add(h.probe)
	}
	return true
}

func (h *health) failing() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.open
}

// recoveries counts how often the store came back.
func (h *health) recoveries() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.recovered
}

// works records a successful PUT and reports whether the store was failing.
func (h *health) works() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	was := h.open
	if was {
		h.recovered++
	}
	h.open, h.failed = false, false
	return was
}

// refused records a failed PUT of a segment and reports whether the store
// counts as failing since now.
func (h *health) refused(id segmentID) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	another := h.failed && h.last != id
	h.last, h.failed = id, true
	if h.open || !another {
		return false
	}
	// Later failures don't move the probe: the mover's, with segments the store
	// never takes, would put it off for ever.
	h.open, h.probeAt = true, time.Now().Add(h.probe)
	return true
}

// storeWorks records a successful PUT.
func (c *Collector) storeWorks() {
	if !c.health.works() {
		return
	}
	c.mu.Lock()
	clear(c.spoolFull) // the outage is over
	c.mu.Unlock()
	if c.notice("store-works") {
		c.log.Info("output collector: the object store works again")
	}
}

// storeRefused records a failed PUT.
func (c *Collector) storeRefused(id segmentID, err error) {
	if _, ok := errors.AsType[*objstore.KeyError](err); ok || errors.Is(err, errOtherObject) {
		return
	}
	if c.health.refused(id) && c.notice("store-fails") {
		c.log.Warn("output collector: the object store is failing; output goes to the spool", "error", err)
	}
}

// spoolIsFull logs, once per account and outage, that its output is dropped.
func (c *Collector) spoolIsFull(owner uuid.UUID) {
	c.mu.Lock()
	_, known := c.spoolFull[owner]
	log := !known && len(c.spoolFull) < maxSpoolNotices
	if log {
		c.spoolFull[owner] = struct{}{}
	}
	c.mu.Unlock()
	if log {
		c.log.Warn("output collector: the spool is more than half full and the account over its cap; its output is dropped until the object store works",
			"account_id", owner.String(), "spool_account_cap", c.o.SpoolAccountCap)
	}
}

// --- Budget ------------------------------------------------------------------------

// budgets remembers which segments the hourly budget would refuse, so that an
// account over its budget costs no PUT and DELETE for every segment. An
// account's usage only grows within an hour: what is at least as large as a
// refused segment is refused too. Smaller ones are still tried. An entry ends
// with the hour, or after a minute in case the clocks differ.
type budgets struct {
	mu   sync.Mutex
	over map[uuid.UUID]overBudget
}

type overBudget struct {
	size  int64
	until time.Time
}

func (b *budgets) refused(owner uuid.UUID, size int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	until := now.Add(time.Minute)
	if hour := now.UTC().Truncate(time.Hour).Add(time.Hour); hour.Before(until) {
		until = hour
	}
	if b.over == nil || len(b.over) >= maxNotices {
		b.over = map[uuid.UUID]overBudget{}
	}
	if o, ok := b.over[owner]; ok && now.Before(o.until) {
		size = min(size, o.size)
	}
	b.over[owner] = overBudget{size: size, until: until}
}

func (b *budgets) spent(owner uuid.UUID, size int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.over[owner]
	if ok && !time.Now().Before(o.until) {
		delete(b.over, owner)
		return false
	}
	return ok && size >= o.size
}

// --- Objects nobody names ------------------------------------------------------------

// drop has the object of a segment deleted, if it may exist and no row can name
// it. An append without an answer may have written that row, so its object is
// left to the sweep.
func (c *Collector) drop(seg *segment) {
	if seg.key != "" && !seg.unsure {
		c.dropObject(seg.key)
	}
}

// dropObject queues a key for deletion. What finds no place, or comes while the
// store is failing, is left to the sweep.
func (c *Collector) dropObject(key string) {
	if c.health.failing() {
		return
	}
	select {
	case c.garbage <- key:
	default:
	}
}

// removeObject deletes an object that no row will name, within PutTimeout. One
// it can't delete is left to the sweep.
func (c *Collector) removeObject(ctx context.Context, key string) {
	ctx, cancel := context.WithTimeout(ctx, c.o.PutTimeout)
	defer cancel()
	if err := c.o.Objects.Delete(ctx, key); err != nil && c.notice("delete") {
		c.log.Warn("output collector: an unused object was not deleted; the sweep will", "error", err)
	}
}

// runJanitor deletes dropped objects until stop is closed, then what is queued,
// for closeTimeout at most. It is apart from the sessions so that a slow
// DELETE holds up no output.
func (c *Collector) runJanitor(stop <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-stop:
			sleep(ctx, closeTimeout)
			cancel()
		case <-ctx.Done():
		}
	}()
	for {
		select {
		case key := <-c.garbage:
			c.removeObject(ctx, key)
			continue
		default:
		}
		select {
		case key := <-c.garbage:
			c.removeObject(ctx, key)
		case <-stop:
			if len(c.garbage) == 0 || ctx.Err() != nil {
				return
			}
		}
	}
}
