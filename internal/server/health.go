package server

import (
	"net/http"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// HealthPath is the unauthenticated liveness endpoint of the api role. It is
// deliberately minimal: it says the HTTP process is serving, never reveals
// build, database, host or node details, and does not gate traffic. The
// route table (api.AuthzRoutes) holds it as a public route.
const HealthPath = api.PathHealth

// health answers liveness without touching a database or a node.
func health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}
