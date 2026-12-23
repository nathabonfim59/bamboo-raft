package server

import (
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// memorySettings is the memory snapshot setting a suspend is accepted with.
// A snapshot never outlives the data of its stopped sandbox: its Retention is
// the shortest positive of the stopped-retention (the sandbox is deleted
// then) and, with an object store, the data retention (its data expires
// then). Zero means neither applies: the memory expiry alone counts.
func memorySettings(l config.Lifecycle, objectStore bool) db.MemorySettings {
	var retention time.Duration
	shortest := func(seconds int) {
		d := time.Duration(seconds) * time.Second
		if d > 0 && (retention == 0 || d < retention) {
			retention = d
		}
	}
	shortest(l.StoppedRetentionSeconds)
	if objectStore {
		shortest(l.DataRetentionSeconds)
	}
	return db.MemorySettings{Enabled: l.MemorySnapshots, Expiry: l.MemoryExpiry, Retention: retention}
}
