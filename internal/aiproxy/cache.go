package aiproxy

import (
	"sync"
	"time"
)

// cacheTTL is how long a placeholder lookup and an opened key are kept: a
// revocation, a block or a switch of the active account takes effect within
// it.
const cacheTTL = 5 * time.Second

// knownGoodTTL is how long a placeholder seen valid is exempt from the
// failure limit of its address (it is still looked up as usual).
const knownGoodTTL = 10 * time.Minute

// maxCacheEntries bounds each cache.
const maxCacheEntries = 1 << 16

// ttlCache is a small map whose entries expire. When full it drops the
// expired entries, and everything when none has expired: a cache, never a
// store.
type ttlCache[K comparable, V any] struct {
	ttl time.Duration
	mu  sync.Mutex
	m   map[K]ttlEntry[V]
}

type ttlEntry[V any] struct {
	v       V
	expires time.Time
}

func newTTLCache[K comparable, V any](ttl time.Duration) *ttlCache[K, V] {
	return &ttlCache[K, V]{ttl: ttl, m: map[K]ttlEntry[V]{}}
}

// get returns the entry of k unless it has expired at now.
func (c *ttlCache[K, V]) get(k K, now time.Time) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	if !ok || !now.Before(e.expires) {
		var zero V
		return zero, false
	}
	return e.v, true
}

// put keeps v under k until now plus the TTL.
func (c *ttlCache[K, V]) put(k K, v V, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[k]; !ok && len(c.m) >= maxCacheEntries {
		for k, e := range c.m {
			if !now.Before(e.expires) {
				delete(c.m, k)
			}
		}
		if len(c.m) >= maxCacheEntries {
			clear(c.m)
		}
	}
	c.m[k] = ttlEntry[V]{v: v, expires: now.Add(c.ttl)}
}
