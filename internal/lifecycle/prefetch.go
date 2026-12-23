package lifecycle

// Prefetch on restore. Before a boot restores a manifest, the job resolves the
// read order learned by earlier restores (db.Store.PrefetchFor), keeps only
// the indexes that are DATA entries of the manifest being restored (a later
// generation, or a re-saved name, may hold a different set; the node answers
// INVALID_ARGUMENT to anything else) and sends them as prefetch_chunks. A
// prefetch is a hint: it never fails a restore. A manifest that cannot be read
// sends no list, and a node that refuses a list gets the same CreateVM once
// more without it. The job never sets eager.

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	// maxPrefetchChunks is the contract's bound of CreateVMRequest.prefetch_chunks.
	maxPrefetchChunks = 65536
	// prefetchCacheManifests bounds the decoded data-entry sets one Worker
	// keeps, oldest evicted first.
	prefetchCacheManifests = 64
	// prefetchManifestTimeout bounds one manifest read before a boot.
	prefetchManifestTimeout = 30 * time.Second
)

// prefetchCache holds, per manifest key, the sorted data-entry indexes of that
// manifest. Manifest keys are immutable, so an entry never goes stale; only
// its size is bounded. The zero value is ready to use.
type prefetchCache struct {
	mu   sync.Mutex
	sets map[string][]uint32
	fifo []string // keys of sets, oldest first
	warn warnOnce // manifest read failures, once per key
}

// get returns the cached set of key.
func (c *prefetchCache) get(key string) ([]uint32, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	set, ok := c.sets[key]
	return set, ok
}

// put stores key's set, evicting the oldest manifest at the bound.
func (c *prefetchCache) put(key string, set []uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.sets[key]; ok {
		return
	}
	if c.sets == nil {
		c.sets = make(map[string][]uint32)
	}
	for len(c.fifo) >= prefetchCacheManifests {
		delete(c.sets, c.fifo[0])
		c.fifo = c.fifo[1:]
	}
	c.sets[key] = set
	c.fifo = append(c.fifo, key)
}

// dataEntries returns the sorted indexes of the manifest's data (non-zero)
// entries, from the cache or the object store.
func (w *Worker) dataEntries(ctx context.Context, key string) ([]uint32, error) {
	if set, ok := w.prefetch.get(key); ok {
		return set, nil
	}
	ctx, cancel := context.WithTimeout(ctx, prefetchManifestTimeout)
	defer cancel()
	rc, err := w.objectStore.Get(ctx, key, 0, -1)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	raw, err := io.ReadAll(io.LimitReader(rc, snapformat.MaxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	m, err := snapformat.DecodeManifest(raw)
	if err != nil {
		return nil, err
	}
	set := make([]uint32, 0, len(m.Chunks))
	for _, e := range m.Chunks {
		// The contract's indexes are uint32; a manifest past that cannot
		// be prefetched at those positions.
		if !e.Zero && e.Index <= 1<<32-1 {
			set = append(set, uint32(e.Index))
		}
	}
	slices.Sort(set) // Validate sorts entries already; the lookup relies on it
	w.prefetch.put(key, set)
	return set, nil
}

// filterPrefetch keeps the entries of order that are in the sorted set, in
// order and without repeats, at most [maxPrefetchChunks].
func filterPrefetch(order, set []uint32) []uint32 {
	out := make([]uint32, 0, min(len(order), maxPrefetchChunks))
	seen := make(map[uint32]struct{}, cap(out))
	for _, i := range order {
		if len(out) == maxPrefetchChunks {
			break
		}
		if _, dup := seen[i]; dup {
			continue
		}
		if _, ok := slices.BinarySearch(set, i); !ok {
			continue
		}
		seen[i] = struct{}{}
		out = append(out, i)
	}
	return out
}

// restorePrefetch resolves the prefetch list for restoring manifestKey (the
// manifest of generation generationID) as sandboxID: the stored list, filtered
// to the manifest's data entries. It returns nil, and sends nothing, when
// there is no generation, no object store, no stored list, or any read fails:
// a prefetch never fails a restore.
func (w *Worker) restorePrefetch(ctx context.Context, owner uuid.UUID, sandboxID, manifestKey string, generationID *uuid.UUID) []uint32 {
	if generationID == nil || manifestKey == "" || w.objectStore == nil {
		return nil
	}
	order, err := w.store.PrefetchFor(ctx, owner, sandboxID, *generationID)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("restore prefetch list unavailable", "sandbox", sandboxID, "reason", classify(err))
		}
		return nil
	}
	if len(order) == 0 {
		return nil
	}
	set, err := w.dataEntries(ctx, manifestKey)
	if err != nil {
		if ctx.Err() == nil && w.prefetch.warn.mark(manifestKey, "") {
			w.log.Warn("restore prefetch skipped: manifest unreadable",
				"sandbox", sandboxID, "manifest", manifestKey, "reason", classify(err))
		}
		return nil
	}
	list := filterPrefetch(order, set)
	if len(list) == 0 {
		return nil
	}
	w.log.Info("restore prefetch", "sandbox", sandboxID, "entries", len(list))
	return list
}

// createVMPrefetch is CreateVM with a prefetch list: when the node refuses a
// request that carried one as INVALID_ARGUMENT (it would not have created
// anything), it asks once more at once without the list, so a hint never fails
// a restore. Every other outcome is returned as it came.
func (w *Worker) createVMPrefetch(ctx context.Context, client NodeClient, req *nodev1.CreateVMRequest, prefetch []uint32) (*nodev1.VM, error) {
	req.PrefetchChunks = prefetch
	vm, err := client.CreateVM(ctx, req)
	if err == nil || len(prefetch) == 0 || status.Code(err) != codes.InvalidArgument || ctx.Err() != nil {
		return vm, err
	}
	w.log.Warn("node refused the prefetch list; restoring without it",
		"sandbox", req.GetSandboxId(), "entries", len(prefetch))
	req.PrefetchChunks = nil
	return client.CreateVM(ctx, req)
}

// learnReadOrder is the hydration watcher's hook: once the VM of a pending
// restore reports its final read order, it is learned (db.Store.LearnReadOrder)
// into the generation's, the sandbox's and, for the owner's own restore of a
// saved snapshot, that snapshot's list. A failure is logged once per sandbox
// and never stops the hydration record. A list outside the contract (a repeat,
// more than the bound) is dropped with one warning.
func (w *Worker) learnReadOrder(ctx context.Context, c db.HydrationCandidate, vm *nodev1.VM) {
	h := vm.GetHydration()
	order := h.GetReadOrder()
	if !h.GetReadOrderFinal() || len(order) == 0 {
		return
	}
	learned, err := w.store.LearnReadOrder(ctx, db.LearnReadOrderParams{
		Owner:               c.Owner,
		SandboxID:           c.SandboxID,
		NodeID:              c.NodeID,
		LifecycleGeneration: c.LifecycleGeneration,
		SourceGenerationID:  c.SourceGenerationID,
		ReadOrder:           order,
	})
	switch {
	case errors.Is(err, db.ErrBadReadOrder):
		if w.readOrderWarned.mark(c.SandboxID, c.NodeID) {
			w.log.Warn("node reported an invalid read order; not learned",
				"node", c.NodeID, "sandbox", c.SandboxID)
		}
	case err != nil:
		if ctx.Err() == nil && w.readOrderWarned.mark(c.SandboxID, c.NodeID) {
			w.log.Warn("read order not learned", "node", c.NodeID, "sandbox", c.SandboxID, "reason", classify(err))
		}
	case learned:
		w.readOrderWarned.forget(c.SandboxID)
		w.log.Debug("read order learned", "node", c.NodeID, "sandbox", c.SandboxID, "entries", len(order))
	}
}
