package api

// Named snapshots (/api/v1/named-snapshots) are the v1 API's older spelling of
// saved snapshots. Each operation is the saved-snapshot operation it maps to:
// the same handler, so the same status, body and errors, the same store and
// the same rows. A snapshot saved through one spelling is read, replaced and
// deleted through the other.

import (
	"net/http"

	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// Named-snapshot route patterns. The wildcard keeps the name [ParamSnapshotName]
// ("name"), which is what the saved-snapshot handlers read.
const (
	PathNamedSnapshots = "/api/v1/named-snapshots"
	PathNamedSnapshot  = "/api/v1/named-snapshots/{name}"
)

// RegisterNamedSnapshots maps the named-snapshot routes on mux to the
// saved-snapshot handlers. A nil handler leaves its route unregistered, as
// with [RegisterSavedSnapshots].
func RegisterNamedSnapshots(mux authz.Mux, handlers SavedSnapshotHandlers) {
	handle := func(pattern string, handler http.HandlerFunc) {
		if handler != nil {
			mux.HandleFunc(pattern, handler)
		}
	}
	handle("GET "+PathNamedSnapshots, handlers.List)
	handle("POST "+PathNamedSnapshots, handlers.Save)
	handle("GET "+PathNamedSnapshot, handlers.Get)
	handle("DELETE "+PathNamedSnapshot, handlers.Delete)
}
