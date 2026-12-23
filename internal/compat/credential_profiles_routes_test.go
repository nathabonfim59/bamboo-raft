package compat

import (
	"net/http"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestCredentialProfileRoutesMatchSubset keeps the twelve credential profile
// route constants present in api/bbraft-v1.yaml.
func TestCredentialProfileRoutesMatchSubset(t *testing.T) {
	subset := Load(t)
	routes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, api.PathCredentialProfiles},
		{http.MethodPost, api.PathCredentialProfiles},
		{http.MethodPut, api.PathCredentialProfile},
		{http.MethodDelete, api.PathCredentialProfile},
		{http.MethodPut, api.PathCredentialProfileKey},
		{http.MethodDelete, api.PathCredentialProfileKey},
		{http.MethodGet, api.PathCredentialAccounts},
		{http.MethodPost, api.PathCredentialAccounts},
		{http.MethodPut, api.PathCredentialAccountActive},
		{http.MethodDelete, api.PathCredentialAccount},
		{http.MethodPut, api.PathCredentialCustomAPI},
		{http.MethodDelete, api.PathCredentialCustomAPI},
	}
	for _, route := range routes {
		if !subset.HasOperation(route.method, route.path) {
			t.Errorf("%s %s is registered but absent from api/bbraft-v1.yaml", route.method, route.path)
		}
	}
}
