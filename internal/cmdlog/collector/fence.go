package collector

import (
	"context"
	"errors"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// fenceCheckTimeout bounds a read of the fence. Before a PUT
// ([Collector.unfenced]) that makes the PUT begin at most this long after the
// state it read.
const fenceCheckTimeout = 5 * time.Second

// errFenced: the segment's sandbox is deleted, so it is not uploaded.
var errFenced = errors.New("collector: sandbox deleted; not uploaded")

// unfenced reports whether an object of the command's output may be uploaded
// now: the store still takes output of the command (its sandbox is not
// deleted). Collector and mover ask right before every PUT try, and make the
// try only on true; a failed read counts as false.
//
// This is what bounds the objects a deletion's output step can meet late
// (db.DeletionQuiet). The read takes no lock, and that is enough: a read that
// found the sandbox not deleted began before the deletion's fence (deleted_at)
// committed, and it returns within fenceCheckTimeout, so the PUT that follows
// begins at most fenceCheckTimeout after the fence and gives up PutTimeout
// later. A store that still commits an upload the client gave up on is what
// the collector's lease TTL is added for: the step lists only after the fence
// plus LeaseTTL plus PutTimeout. Without the check a segment could wait behind
// busy uploads or retry, and its PUT start long after the fence.
//
// No deadline covers a process that stands still between this read and its
// PUT; [Collector.dropIfFenced] is for that.
func (c *Collector) unfenced(ctx context.Context, sandboxID, commandID string) bool {
	ctx, cancel := context.WithTimeout(ctx, fenceCheckTimeout)
	defer cancel()
	_, err := c.o.Store.OutputCommand(ctx, sandboxID, commandID)
	return err == nil
}

// dropIfFenced reads the fence again after a PUT try for key, however the try
// ended, and deletes the object when the store refuses the command's output by
// now, so that no row will ever name the key. It reports whether the store
// refused. Collector and mover ask after every PUT try.
//
// This needs no bound on how long the try took. A try that succeeded had
// written the object before this read began: if the read finds the fence open,
// the object is older than the fence and the deletion's listing meets it;
// otherwise the writer removes it here. So an object that landed after the
// listing is taken back by whoever wrote it. The delete is left neither to the
// janitor's queue, which drops keys while the store counts as failing, nor to
// the answer of the append or unspool that follows, which may be unknown.
//
// A read that failed says nothing and deletes nothing: the row may still come
// to name the object. Left to the sweep is the object of a writer that died or
// could not read or delete here, and of a store that commits an upload after
// the client gave up on it and after this read.
func (c *Collector) dropIfFenced(ctx context.Context, sandboxID, commandID, key string) bool {
	ctx, cancel := outlive(ctx)
	defer cancel()
	readCtx, cancelRead := context.WithTimeout(ctx, fenceCheckTimeout)
	defer cancelRead()
	if _, err := c.o.Store.OutputCommand(readCtx, sandboxID, commandID); !errors.Is(err, db.ErrOutputRefused) {
		return false
	}
	c.removeObject(ctx, key)
	return true
}

// outlive returns a context that ends closeTimeout after ctx does: what a
// writer whose lease ran out, or that is shutting down, still has to clean up
// after itself.
func outlive(ctx context.Context) (context.Context, context.CancelFunc) {
	after, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		sleep(after, closeTimeout)
		cancel()
	})
	return after, func() {
		stop()
		cancel()
	}
}

// SandboxPrefix is the object-store prefix under which every output object of
// one sandbox lives (logs/<owner>/<sandbox>/), the listing a deletion's output
// step proves empty.
func SandboxPrefix(owner uuid.UUID, sandboxID string) string {
	return objectPrefix + owner.String() + "/" + sandboxID + "/"
}
