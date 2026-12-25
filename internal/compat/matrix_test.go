package compat

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestV1DocumentIsServed: the v1 document and the routes of the api role are the
// same list, in both directions. The server refuses to start when api.AuthzRoutes
// and its registered routes differ, so an operation in that table is served.
func TestV1DocumentIsServed(t *testing.T) {
	const base = "/api/v1"
	documented := map[string]bool{}
	for _, op := range Load(t).Operations() {
		documented[op.Method+" "+base+op.Path] = true
	}
	if len(documented) == 0 {
		t.Fatal("the document has no operations")
	}
	routes := api.AuthzRoutes()
	for pattern := range documented {
		if _, ok := routes[pattern]; !ok {
			t.Errorf("%s is in the v1 document and not served", pattern)
		}
	}
	for pattern := range routes {
		if _, path, _ := strings.Cut(pattern, " "); strings.HasPrefix(path, base+"/") && !documented[pattern] {
			t.Errorf("%s is served and not in the v1 document", pattern)
		}
	}
}
