package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/chunkcache"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// maxDropHashes is the contract's bound of DropChunksRequest.hashes.
const maxDropHashes = 65536

// chunkDrops serves DropChunks. The epoch moves only after the removal it
// stands for is durable, so it never claims a removal that did not happen.
type chunkDrops struct {
	cache *chunkcache.Cache
	store *storage.Store
	// turn holds one token: calls run one at a time.
	turn  chan struct{}
	epoch atomic.Uint64
}

// openChunkDrops reads the recorded epoch. If that is not possible, nobody
// knows which chunks should be gone. The whole cache goes then and the epoch
// starts at 0 again, which claims nothing: the server answers an epoch that is
// behind its own with a drop of everything.
func openChunkDrops(ctx context.Context, cache *chunkcache.Cache, store *storage.Store, log *slog.Logger) (*chunkDrops, error) {
	d := &chunkDrops{cache: cache, store: store, turn: make(chan struct{}, 1)}
	epoch, err := store.ReadChunkEpoch()
	if err != nil {
		log.Error("node: the chunk cache's epoch is unreadable; dropping the whole cache and starting at 0", "error", err)
		if derr := cache.DropAll(ctx); derr != nil {
			return nil, fmt.Errorf("node: drop the chunk cache after an unreadable epoch (%w): %w", err, derr)
		}
		if werr := store.WriteChunkEpoch(0); werr != nil {
			return nil, fmt.Errorf("node: replace the unreadable chunk cache epoch (%w): %w", err, werr)
		}
		epoch = 0
	}
	d.epoch.Store(epoch)
	return d, nil
}

// recorded returns the last epoch whose removal is done.
func (d *chunkDrops) recorded() uint64 {
	if d == nil {
		return 0
	}
	return d.epoch.Load()
}

// run does one valid request and returns the epoch afterwards.
func (d *chunkDrops) run(ctx context.Context, epoch uint64, hashes []snapformat.Hash, all bool) (uint64, error) {
	select {
	case d.turn <- struct{}{}:
	case <-ctx.Done():
		return 0, context.Cause(ctx)
	}
	defer func() { <-d.turn }()
	now := d.epoch.Load()
	var err error
	switch {
	case epoch <= now:
		return now, nil
	case all:
		err = d.cache.DropAll(ctx)
	case epoch == now+1:
		err = d.cache.Drop(ctx, hashes)
	default: // an epoch was missed: only a drop of everything closes the gap
		return now, nil
	}
	if err != nil {
		return 0, err
	}
	// The removal is done, so a caller that left meanwhile changes nothing.
	if err := d.store.WriteChunkEpoch(epoch); err != nil {
		return 0, err
	}
	d.epoch.Store(epoch)
	return epoch, nil
}

// DropChunks removes chunks from the node's cache and records the epoch
// (node.proto: DropChunks). Shutdown waits for a call that runs.
func (m *Manager) DropChunks(ctx context.Context, req *nodev1.DropChunksRequest) (*nodev1.DropChunksResponse, error) {
	switch {
	case req.GetEpoch() == 0:
		return nil, status.Error(codes.InvalidArgument, "epoch is required")
	case len(req.GetHashes()) > maxDropHashes:
		return nil, status.Errorf(codes.InvalidArgument, "%d hashes, at most %d", len(req.GetHashes()), maxDropHashes)
	case req.GetAll() && len(req.GetHashes()) > 0:
		return nil, status.Error(codes.InvalidArgument, "hashes and all exclude each other")
	}
	hashes := make([]snapformat.Hash, 0, len(req.GetHashes()))
	for i, b := range req.GetHashes() {
		if len(b) != len(snapformat.Hash{}) {
			return nil, status.Errorf(codes.InvalidArgument, "hash %d has %d bytes, want %d", i, len(b), len(snapformat.Hash{}))
		}
		hashes = append(hashes, snapformat.Hash(b))
	}
	if err := m.beginNodeOperation(); err != nil {
		return nil, err
	}
	defer m.wg.Done()
	epoch, err := m.drops.run(ctx, req.GetEpoch(), hashes, req.GetAll())
	switch {
	case err == nil:
		return &nodev1.DropChunksResponse{Epoch: epoch}, nil
	case ctx.Err() != nil && errors.Is(err, context.Cause(ctx)):
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	m.log.Error("node: drop chunks", "epoch", req.GetEpoch(), "hashes", len(hashes), "all", req.GetAll(), "error", err)
	return nil, status.Errorf(codes.Internal, "drop chunks: %v", err)
}
