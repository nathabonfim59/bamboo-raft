package compat

import (
	"net/http"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestAIUsageRoutesMatchSubset keeps the five AI proxy route constants present
// in api/bbraft-v1.yaml.
func TestAIUsageRoutesMatchSubset(t *testing.T) {
	subset := Load(t)
	routes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, api.PathAIProxy},
		{http.MethodPut, api.PathAIProxy},
		{http.MethodGet, api.PathAIUsage},
		{http.MethodGet, api.PathSandboxAIUsage},
		{http.MethodPut, api.PathSandboxAIAccess},
	}
	for _, route := range routes {
		if !subset.HasOperation(route.method, route.path) {
			t.Errorf("%s %s is registered but absent from api/bbraft-v1.yaml", route.method, route.path)
		}
	}
}
