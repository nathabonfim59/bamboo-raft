package edge

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	// routeLookupTimeout bounds one route query.
	routeLookupTimeout = 5 * time.Second
	// maxCachedRoutes bounds the cache: anyone can ask for names that do not
	// exist, and those answers are cached too.
	maxCachedRoutes = 10_000
)

// desktopRouteKey is the port under which a subdomain's desktop route is
// cached. No hosted port is 0.
const desktopRouteKey = 0

// browserRouteKey is the key of a subdomain's browser-only view route.
const browserRouteKey = -1

// cachedRoute is one cached answer, found or not found.
type cachedRoute struct {
	route   db.EdgeRoute
	err     error
	expires time.Time
}

// lookup is one query in progress that later requests for the same route wait
// for. route and err are set before done is closed.
type lookup struct {
	done  chan struct{}
	route db.EdgeRoute
	err   error
}

// routeCache answers route lookups from memory for ttl, found or not, and runs
// one query at a time per route. Both maps are keyed by subdomain, then port,
// so that a change can drop everything of one subdomain.
type routeCache struct {
	store RouteStore
	ttl   time.Duration
	now   func() time.Time

	mu      sync.Mutex
	entries map[string]map[int]cachedRoute
	size    int
	lookups map[string]map[int]*lookup
}

func newRouteCache(store RouteStore, ttl time.Duration, now func() time.Time) *routeCache {
	return &routeCache{
		store:   store,
		ttl:     ttl,
		now:     now,
		entries: map[string]map[int]cachedRoute{},
		lookups: map[string]map[int]*lookup{},
	}
}

// get returns the route of subdomain's port, or of its desktop or browser
// view for [desktopRouteKey] or [browserRouteKey]. An unknown route is [db.ErrNotFound].
func (c *routeCache) get(ctx context.Context, subdomain string, port int) (db.EdgeRoute, error) {
	c.mu.Lock()
	if entry, ok := c.entries[subdomain][port]; ok && c.now().Before(entry.expires) {
		c.mu.Unlock()
		return entry.route, entry.err
	}
	if running := c.lookups[subdomain][port]; running != nil {
		c.mu.Unlock()
		select {
		case <-running.done:
			return running.route, running.err
		case <-ctx.Done():
			return db.EdgeRoute{}, ctx.Err()
		}
	}
	mine := &lookup{done: make(chan struct{})}
	if c.lookups[subdomain] == nil {
		c.lookups[subdomain] = map[int]*lookup{}
	}
	c.lookups[subdomain][port] = mine
	c.mu.Unlock()

	// The age of an answer counts from before the query: that is how old the
	// data may be.
	asked := c.now()
	// Others wait for this query, so one client going away must not fail it.
	queryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), routeLookupTimeout)
	defer cancel()
	switch port {
	case desktopRouteKey:
		mine.route, mine.err = c.store.EdgeDesktopRoute(queryCtx, subdomain)
	case browserRouteKey:
		mine.route, mine.err = c.store.EdgeBrowserRoute(queryCtx, subdomain)
	default:
		mine.route, mine.err = c.store.EdgeRoute(queryCtx, subdomain, port)
	}
	if mine.err != nil && !errors.Is(mine.err, db.ErrNotFound) {
		mine.err = fmt.Errorf("edge: look up route: %w", mine.err)
	}
	c.finish(subdomain, port, mine, asked)
	return mine.route, mine.err
}

// finish caches the answer of a lookup and releases those waiting for it. An
// answer is not cached when the route was dropped while the query ran, because
// it may predate the change; nor is a failed query.
func (c *routeCache) finish(subdomain string, port int, done *lookup, asked time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer close(done.done)
	if c.lookups[subdomain][port] != done {
		return
	}
	delete(c.lookups[subdomain], port)
	if len(c.lookups[subdomain]) == 0 {
		delete(c.lookups, subdomain)
	}
	if done.err != nil && !errors.Is(done.err, db.ErrNotFound) {
		return
	}
	if c.size >= maxCachedRoutes {
		c.evictLocked()
	}
	if c.entries[subdomain] == nil {
		c.entries[subdomain] = map[int]cachedRoute{}
	}
	if _, ok := c.entries[subdomain][port]; !ok {
		c.size++
	}
	c.entries[subdomain][port] = cachedRoute{route: done.route, err: done.err, expires: asked.Add(c.ttl)}
}

// evictLocked makes room: expired entries go, and everything when that was not
// enough.
func (c *routeCache) evictLocked() {
	now := c.now()
	for subdomain, ports := range c.entries {
		for port, entry := range ports {
			if !now.Before(entry.expires) {
				delete(ports, port)
				c.size--
			}
		}
		if len(ports) == 0 {
			delete(c.entries, subdomain)
		}
	}
	if c.size >= maxCachedRoutes {
		clear(c.entries)
		c.size = 0
	}
}

// drop forgets every route of subdomain, including answers still being
// queried. An empty subdomain names nothing.
func (c *routeCache) drop(subdomain string) {
	if subdomain == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.size -= len(c.entries[subdomain])
	delete(c.entries, subdomain)
	delete(c.lookups, subdomain)
}

// clear forgets everything.
func (c *routeCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.entries)
	c.size = 0
	clear(c.lookups)
}
