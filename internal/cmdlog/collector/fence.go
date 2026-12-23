package collector

import (
	"context"
	"errors"
	"time"

	"uuid"
)

// fenceCheckTimeout bounds the read that [Collector.unfenced] makes before a
// PUT, so that a PUT begins at most this long after the state it read.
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
func (c *Collector) unfenced(ctx context.Context, sandboxID, commandID string) bool {
	ctx, cancel := context.WithTimeout(ctx, fenceCheckTimeout)
	defer cancel()
	_, err := c.o.Store.OutputCommand(ctx, sandboxID, commandID)
	return err == nil
}

// SandboxPrefix is the object-store prefix under which every output object of
// one sandbox lives (logs/<owner>/<sandbox>/), the listing a deletion's output
// step proves empty.
func SandboxPrefix(owner uuid.UUID, sandboxID string) string {
	return objectPrefix + owner.String() + "/" + sandboxID + "/"
}
