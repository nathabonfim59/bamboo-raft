package edge

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"log/slog"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// The re-check of open requests.
//
// A request that a ticket or a hosted token admitted may stay open for hours: a
// desktop's WebSocket, a hosted app's. While it is open the edge asks again,
// every [accessWatchEvery], whether what admitted it still would, and ends it
// when not: the request's context is canceled, which makes the proxy close the
// upgraded connection and its way into the sandbox. A ticket's person who lost
// the use of the sandbox (they left or were removed, were suspended, the
// sandbox was made private or got its creator's logins) and a hosted token that
// a loss of access retired end that way, within two intervals: each check is
// bounded by one. So does a request a public route let in, once the route is
// protected again (or hidden, or gone): whoever may still use it comes back
// through a ticket or a token.
//
// A failed check is logged and the next tick tries again: only a definite
// answer ends a request. The requests that one check decides share it: every
// stream of one person on one view of a sandbox is one query per tick, and every
// stream of one hosted token, or of one public route, is one look at the route
// cache.

// accessWatchEvery is the time between two checks of an open request.
const accessWatchEvery = 5 * time.Second

// errAccessEnded is the cancellation cause of a request whose access ended.
var errAccessEnded = errors.New("edge: access ended")

// watchKey names what one check decides. A view's checks are by person, a
// hosted port's by token hash, and a public route's by the route alone (port is
// then the route's cache key, [desktopRouteKey] or [browserRouteKey] for a
// view).
type watchKey struct {
	kind      routeKind
	public    bool
	sandboxID string
	person    uuid.UUID
	epoch     uint
	subdomain string
	port      int
	tokenSHA  [sha256.Size]byte
}

// watchSpec is how to re-check the request that an admission let in. A zero
// spec (nil check) needs no watch: the request was not let in.
type watchSpec struct {
	key   watchKey
	check func(context.Context) (bool, error)
}

// accessWatches runs the checks of the open requests of one [Server].
type accessWatches struct {
	every  time.Duration
	logger *slog.Logger

	mu     sync.Mutex
	next   uint64
	groups map[watchKey]*watchGroup
}

// watchGroup is the requests one check decides, and its goroutine.
type watchGroup struct {
	members map[uint64]context.CancelCauseFunc
	// stop is closed by the last request to leave; done when the goroutine
	// returned.
	stop chan struct{}
	done chan struct{}
}

func newAccessWatches(every time.Duration, logger *slog.Logger) *accessWatches {
	return &accessWatches{every: every, logger: logger, groups: map[watchKey]*watchGroup{}}
}

// join returns a child of ctx that is canceled with [errAccessEnded] once
// spec's check says no, and the function that ends the watch of it (and cancels
// the child). Call it when the request returns.
func (w *accessWatches) join(ctx context.Context, spec watchSpec) (context.Context, func()) {
	child, cancel := context.WithCancelCause(ctx)
	if spec.check == nil {
		return child, func() { cancel(nil) }
	}
	w.mu.Lock()
	g, ok := w.groups[spec.key]
	if !ok {
		g = &watchGroup{
			members: map[uint64]context.CancelCauseFunc{},
			stop:    make(chan struct{}),
			done:    make(chan struct{}),
		}
		w.groups[spec.key] = g
		go func() {
			defer close(g.done)
			w.run(spec, g)
		}()
	}
	w.next++
	id := w.next
	g.members[id] = cancel
	w.mu.Unlock()
	return child, func() {
		w.mu.Lock()
		delete(g.members, id)
		last := len(g.members) == 0 && w.groups[spec.key] == g
		if last {
			delete(w.groups, spec.key)
			close(g.stop)
		}
		w.mu.Unlock()
		cancel(nil)
		if last {
			<-g.done
		}
	}
}

// run checks spec every w.every until the last request leaves or the check
// says no, which ends every request of the group.
func (w *accessWatches) run(spec watchSpec, g *watchGroup) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The last request to leave also ends a check that is under way.
	go func() {
		select {
		case <-g.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	ticker := time.NewTicker(w.every)
	defer ticker.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-ticker.C:
		}
		checkCtx, done := context.WithTimeout(ctx, w.every)
		ok, err := spec.check(checkCtx)
		done()
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			// Not the error: database errors can carry connection details.
			w.logger.Warn("edge: access re-check failed; trying again", "sandbox_id", spec.key.sandboxID,
				"subdomain", spec.key.subdomain)
		case !ok:
			w.mu.Lock()
			if w.groups[spec.key] == g {
				delete(w.groups, spec.key)
			}
			for _, end := range g.members {
				end(errAccessEnded)
			}
			clear(g.members)
			w.mu.Unlock()
			return
		}
	}
}

// viewWatch re-checks a request a view ticket admitted: its person may still use
// the view at the ticket's epoch.
func (s *Server) viewWatch(kind routeKind, ticket db.OpenTicket) watchSpec {
	return watchSpec{
		key: watchKey{kind: kind, sandboxID: ticket.SandboxID, person: ticket.Person, epoch: ticket.Epoch},
		check: func(ctx context.Context) (bool, error) {
			return s.routes.EdgeViewAccess(ctx, ticket.SandboxID, ticket.Person, viewKindOf(kind), ticket.Epoch)
		},
	}
}

// portWatch re-checks a request a hosted port's token admitted, by the token's
// hash: the route still exists, is not hidden, and is public or still has that
// token. It reads the route cache, so the check costs no query while the cache
// is fresh, and a retired token is seen as soon as its change is announced.
func (s *Server) portWatch(subdomain string, port int, token string) watchSpec {
	key := watchKey{kind: kindPort, subdomain: subdomain, port: port, tokenSHA: sha256.Sum256([]byte(token))}
	return watchSpec{
		key: key,
		check: func(ctx context.Context) (bool, error) {
			route, err := s.cache.get(ctx, subdomain, port)
			switch {
			case errors.Is(err, db.ErrNotFound):
				return false, nil
			case err != nil:
				return false, err
			case route.Hidden:
				return false, nil
			case route.Public:
				return true, nil
			}
			return subtle.ConstantTimeCompare(key.tokenSHA[:], route.TokenSHA256) == 1, nil
		},
	}
}

// publicWatch re-checks a request a public route admitted without a ticket or a
// token: the route of subdomain under key (a port, or a view's route key) still
// exists, is not hidden, and is still public. Making it private again ends the
// request, whoever made it. It reads the route cache, like [Server.portWatch].
func (s *Server) publicWatch(kind routeKind, subdomain string, key int) watchSpec {
	return watchSpec{
		key: watchKey{kind: kind, public: true, subdomain: subdomain, port: key},
		check: func(ctx context.Context) (bool, error) {
			route, err := s.cache.get(ctx, subdomain, key)
			switch {
			case errors.Is(err, db.ErrNotFound):
				return false, nil
			case err != nil:
				return false, err
			}
			return route.Public && !route.Hidden, nil
		},
	}
}
