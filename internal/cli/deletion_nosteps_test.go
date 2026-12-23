package cli

import (
	"net/http"
	"strings"
)

// delCLINoSteps wraps a handler of a server that has no deletion steps route:
// the route answers a plain 404, so a wait falls back to the v1 operation.
func delCLINoSteps(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/bbraft/deletion-operations/") {
			http.NotFound(w, r)
			return
		}
		next(w, r)
	}
}
