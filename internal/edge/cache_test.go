package edge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestCacheTTL(t *testing.T) {
	h := newHarness(t, nil)
	h.serve("bx_a")
	status := func() int { return h.get(testHost, "/", nil).status }

	// An unknown route is cached as unknown.
	if got := status(); got != http.StatusNotFound {
		t.Fatalf("before hosting: %d", got)
	}
	h.store.set("my-app", 3000, publicRoute("bx_a"))
	h.clock.Advance(DefaultCacheTTL - time.Millisecond)
	if got := status(); got != http.StatusNotFound || h.store.queryCount() != 1 {
		t.Fatalf("inside the TTL: %d after %d queries, want the cached 404", got, h.store.queryCount())
	}
	h.clock.Advance(time.Millisecond)
	if got := status(); got != http.StatusOK || h.store.queryCount() != 2 {
		t.Fatalf("after the TTL: %d after %d queries, want 200", got, h.store.queryCount())
	}

	// And a found one is cached too.
	h.store.remove("my-app", 3000)
	h.clock.Advance(DefaultCacheTTL - time.Millisecond)
	if got := status(); got != http.StatusOK || h.store.queryCount() != 2 {
		t.Fatalf("inside the TTL: %d after %d queries, want the cached route", got, h.store.queryCount())
	}
	h.clock.Advance(time.Millisecond)
	if got := status(); got != http.StatusNotFound || h.store.queryCount() != 3 {
		t.Fatalf("after the TTL: %d after %d queries, want 404", got, h.store.queryCount())
	}
}

func TestCacheKeysPortsAndDesktopApart(t *testing.T) {
	store := newFakeStore()
	store.set("my-app", 80, publicRoute("bx_80"))
	store.set("my-app", 81, publicRoute("bx_81"))
	store.set("my-app", desktopRouteKey, publicRoute("bx_desktop"))
	cache := newRouteCache(store, time.Hour, time.Now)
	for range 2 {
		for port, want := range map[int]string{80: "bx_80", 81: "bx_81", desktopRouteKey: "bx_desktop"} {
			route, err := cache.get(t.Context(), "my-app", port)
			if err != nil || route.SandboxID != want {
				t.Errorf("port %d = %q, %v, want %q", port, route.SandboxID, err, want)
			}
		}
	}
	if n := store.queryCount(); n != 3 {
		t.Errorf("%d queries, want 3", n)
	}
}

func TestCacheOneQueryForConcurrentMisses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFakeStore()
		store.set("my-app", 80, publicRoute("bx_a"))
		store.gate = make(chan struct{})
		cache := newRouteCache(store, time.Second, time.Now)
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				route, err := cache.get(t.Context(), "my-app", 80)
				if err != nil || route.SandboxID != "bx_a" {
					t.Errorf("get = %q, %v", route.SandboxID, err)
				}
			})
		}
		synctest.Wait() // one is querying, the others wait for it
		close(store.gate)
		wg.Wait()
		if n := store.queryCount(); n != 1 {
			t.Errorf("%d queries for 20 concurrent misses, want 1", n)
		}
	})
}

// TestCacheDropDuringLookup checks that an answer read before a change is not
// cached after it.
func TestCacheDropDuringLookup(t *testing.T) {
	for name, forget := range map[string]func(*routeCache){
		"drop":  func(c *routeCache) { c.drop("my-app") },
		"clear": (*routeCache).clear,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := newFakeStore()
				store.set("my-app", 80, publicRoute("bx_old"))
				oldGate, newGate := make(chan struct{}), make(chan struct{})
				store.gate = oldGate
				cache := newRouteCache(store, time.Hour, time.Now)
				var oldQuery, newQuery sync.WaitGroup
				var before, after db.EdgeRoute
				oldQuery.Go(func() { before, _ = cache.get(t.Context(), "my-app", 80) })
				synctest.Wait() // the old answer is read and held

				store.set("my-app", 80, publicRoute("bx_new"))
				store.hold(newGate)
				forget(cache)
				// A request after the change must not join the old query.
				newQuery.Go(func() { after, _ = cache.get(t.Context(), "my-app", 80) })
				synctest.Wait()
				if n := store.queryCount(); n != 2 {
					t.Errorf("%d queries after the change, want 2", n)
				}
				close(newGate)
				newQuery.Wait()
				// The stale query finishes last.
				close(oldGate)
				oldQuery.Wait()

				if before.SandboxID != "bx_old" || after.SandboxID != "bx_new" {
					t.Errorf("before, after = %q, %q", before.SandboxID, after.SandboxID)
				}
				cached, err := cache.get(t.Context(), "my-app", 80)
				if err != nil || cached.SandboxID != "bx_new" {
					t.Errorf("cached = %q, %v, want bx_new", cached.SandboxID, err)
				}
				if n := store.queryCount(); n != 2 {
					t.Errorf("%d queries, want 2", n)
				}
			})
		})
	}
}

func TestCacheCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFakeStore()
		store.set("my-app", 80, publicRoute("bx_a"))
		store.gate = make(chan struct{})
		cache := newRouteCache(store, time.Hour, time.Now)

		leaderCtx, cancelLeader := context.WithCancel(t.Context())
		waiterCtx, cancelWaiter := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		var leaderErr, waiterErr, otherErr error
		wg.Go(func() { _, leaderErr = cache.get(leaderCtx, "my-app", 80) })
		synctest.Wait()
		waited := make(chan struct{})
		go func() {
			defer close(waited)
			_, waiterErr = cache.get(waiterCtx, "my-app", 80)
		}()
		wg.Go(func() { _, otherErr = cache.get(t.Context(), "my-app", 80) })
		synctest.Wait()

		// A waiter that gives up leaves at once.
		cancelWaiter()
		<-waited
		if !errors.Is(waiterErr, context.Canceled) {
			t.Errorf("waiter = %v, want canceled", waiterErr)
		}
		// The client that started the query going away does not fail it.
		cancelLeader()
		close(store.gate)
		wg.Wait()
		if leaderErr != nil || otherErr != nil || store.queryErr != nil {
			t.Errorf("leader, other, query context = %v, %v, %v", leaderErr, otherErr, store.queryErr)
		}
	})
}

func TestCacheDoesNotKeepFailures(t *testing.T) {
	store := newFakeStore()
	store.set("my-app", 80, publicRoute("bx_a"))
	store.fail(errors.New("connection lost"))
	cache := newRouteCache(store, time.Hour, time.Now)
	if _, err := cache.get(t.Context(), "my-app", 80); err == nil || errors.Is(err, db.ErrNotFound) {
		t.Fatalf("get = %v, want the failure", err)
	}
	store.fail(nil)
	if _, err := cache.get(t.Context(), "my-app", 80); err != nil {
		t.Errorf("after recovery: %v", err)
	}
}

func TestCacheIsBounded(t *testing.T) {
	cache := newRouteCache(newFakeStore(), time.Hour, time.Now)
	for i := range maxCachedRoutes + 50 {
		_, _ = cache.get(t.Context(), fmt.Sprintf("guess-%d-x", i), 80)
	}
	held := 0
	for _, ports := range cache.entries {
		held += len(ports)
	}
	if held != cache.size || held > maxCachedRoutes {
		t.Errorf("%d entries held, size %d, want at most %d", held, cache.size, maxCachedRoutes)
	}
	cache.drop(fmt.Sprintf("guess-%d-x", maxCachedRoutes+49))
	if cache.size != held-1 {
		t.Errorf("size after drop = %d, want %d", cache.size, held-1)
	}
}

// fakeChanges is a RouteChanges the test drives.
type fakeChanges struct {
	subscribed chan struct{}
	notify     chan string
	handled    chan struct{}
	lose       chan struct{}
}

func newFakeChanges() *fakeChanges {
	return &fakeChanges{
		subscribed: make(chan struct{}),
		notify:     make(chan string),
		handled:    make(chan struct{}),
		lose:       make(chan struct{}),
	}
}

func (f *fakeChanges) ListenEdgeRoutes(ctx context.Context, listening func(), changed func(string)) error {
	listening()
	select {
	case f.subscribed <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	for {
		select {
		case subdomain := <-f.notify:
			changed(subdomain)
			f.handled <- struct{}{}
		case <-f.lose:
			return errors.New("connection lost: database-detail-marker")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// send delivers one notification and waits until the cache has acted on it.
func (f *fakeChanges) send(subdomain string) {
	f.notify <- subdomain
	<-f.handled
}

// startRun runs the cache listener for the duration of the test.
func startRun(t *testing.T, s *Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("Run did not return")
		}
	})
}

// TestRename checks that a notification drops a subdomain's routes before
// their TTL, so a renamed sandbox moves at once.
func TestRename(t *testing.T) {
	changes := newFakeChanges()
	h := newHarness(t, func(o *Options) { o.Changes, o.CacheTTL = changes, time.Hour })
	startRun(t, h.server)
	<-changes.subscribed
	h.serve("bx_a")
	h.store.set("old-name", 3000, publicRoute("bx_a"))
	h.store.set("old-name", desktopRouteKey, publicRoute("bx_a"))
	h.store.set("bystander", 3000, publicRoute("bx_a"))
	status := func(label string) int { return h.get(label+"."+testDomain, "/", nil).status }
	expect := func(when string, want map[string]int) {
		t.Helper()
		for label, code := range want {
			if got := status(label); got != code {
				t.Errorf("%s: %s = %d, want %d", when, label, got, code)
			}
		}
	}
	expect("before", map[string]int{"old-name-3000": 200, "old-name-desktop": 200, "new-name-3000": 404, "bystander-3000": 200})

	for _, key := range []int{3000, desktopRouteKey} {
		h.store.remove("old-name", key)
		h.store.set("new-name", key, publicRoute("bx_a"))
	}
	h.store.remove("bystander", 3000)
	expect("not yet notified", map[string]int{"old-name-3000": 200, "new-name-3000": 404})

	changes.send("")
	changes.send("new-name")
	changes.send("old-name")
	expect("notified", map[string]int{
		"old-name-3000": 404, "old-name-desktop": 404, "new-name-3000": 200, "new-name-desktop": 200,
		// Nothing was said about this one, so it is still cached.
		"bystander-3000": 200,
	})
}

// TestLostSubscriptionClearsCache checks that nothing cached survives a gap in
// which a notification may have been missed.
func TestLostSubscriptionClearsCache(t *testing.T) {
	changes := newFakeChanges()
	h := newHarness(t, func(o *Options) { o.Changes, o.CacheTTL = changes, time.Hour })
	startRun(t, h.server)
	<-changes.subscribed
	h.serve("bx_a")
	h.store.set("my-app", 3000, publicRoute("bx_a"))
	if got := h.get(testHost, "/", nil); got.status != 200 {
		t.Fatalf("status = %d", got.status)
	}
	h.store.remove("my-app", 3000)

	changes.lose <- struct{}{}
	select {
	case <-changes.subscribed:
	case <-time.After(10 * time.Second):
		t.Fatal("did not subscribe again")
	}
	if got := h.get(testHost, "/", nil); got.status != 404 {
		t.Errorf("after resubscribing: %d, want 404", got.status)
	}
	if logs := h.logs.String(); !strings.Contains(logs, "lost the route change subscription") || strings.Contains(logs, "database-detail-marker") {
		t.Errorf("log:\n%s", logs)
	}
}
