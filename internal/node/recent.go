package node

import (
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// recentManifests is the node-wide most-recently-used list of manifest keys
// this node restored or wrote (D14), most recent first: note moves a key to
// the front, dedups and keeps at most [storage.MaxRecentManifests]; the list
// is persisted through the store after every note. list returns a copy. A
// persist failure is logged and never fails the caller's RPC: the list is
// advisory and correct on disk again with the next note. Each key belongs to
// the sandbox that noted it last; erase takes that sandbox's keys out.
type recentManifests struct {
	mu      sync.Mutex
	log     *slog.Logger
	keys    []storage.RecentManifest
	persist func([]storage.RecentManifest) error
}

// newRecentManifests loads the node's recent manifests from the store and
// returns the MRU around it. A file that cannot be trusted (or cannot be
// read) is logged and treated as an empty list: the node keeps running and
// overwrites it on the next note.
func newRecentManifests(store *storage.Store, log *slog.Logger) *recentManifests {
	r := &recentManifests{
		log:     log,
		persist: store.WriteRecentManifests,
	}
	keys, err := store.ReadRecentManifests()
	if err != nil {
		log.Warn("node: recent manifests unreadable; starting with an empty list", "error", err)
		return r
	}
	r.keys = keys
	return r
}

// note puts key first in the recent manifests as sandbox's, dedups it and
// keeps the list at most [storage.MaxRecentManifests] long, then persists
// it. A nil MRU is a no-op (managers built without New in tests).
func (r *recentManifests) note(key, sandbox string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keys = slices.DeleteFunc(r.keys, func(e storage.RecentManifest) bool { return e.Key == key })
	r.keys = slices.Insert(r.keys, 0, storage.RecentManifest{Key: key, Sandbox: sandbox})
	r.keys = r.keys[:min(len(r.keys), storage.MaxRecentManifests)]
	if err := r.persist(r.keys); err != nil {
		r.log.Warn("node: persist recent manifests", "error", err)
	}
}

// list returns a copy of the recent manifests, most recent first.
func (r *recentManifests) list() []string {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := make([]string, len(r.keys))
	for i, e := range r.keys {
		keys[i] = e.Key
	}
	return keys
}

// erase takes sandbox's keys out of the list and persists it, also when none
// was there: the write replaces a temporary file a crashed write left, which
// may name the sandbox. Unlike note, a failed write is the caller's error.
func (r *recentManifests) erase(sandbox string) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := slices.DeleteFunc(slices.Clone(r.keys), func(e storage.RecentManifest) bool { return e.Sandbox == sandbox })
	if err := r.persist(keys); err != nil {
		return fmt.Errorf("recent manifests: %w", err)
	}
	r.keys = keys
	return nil
}
