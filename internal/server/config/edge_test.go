package config

import (
	"strings"
	"testing"
)

func TestLoadEdge(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want Edge
	}{
		{name: "defaults", want: Edge{URLPort: 443, Listen: "127.0.0.1:8443"}},
		{
			name: "flags",
			args: []string{
				"-edge.domain", "on.example.com", "-edge.url-port", "8443",
				"-edge.listen", "203.0.113.10:443",
				"-edge.api-host", "api.example.com", "-edge.api-upstream", "127.0.0.1:7700",
			},
			want: Edge{
				Domain: "on.example.com", URLPort: 8443, Listen: "203.0.113.10:443",
				APIHost: "api.example.com", APIUpstream: "127.0.0.1:7700",
			},
		},
		{
			name: "environment",
			env: map[string]string{
				"BBRAFT_EDGE_DOMAIN": "on.example.test", "BBRAFT_EDGE_URL_PORT": "9443",
				"BBRAFT_EDGE_LISTEN": "[::1]:9443", "BBRAFT_EDGE_TLS_MODE": "off",
				"BBRAFT_EDGE_API_HOST": "api.example.test", "BBRAFT_EDGE_API_UPSTREAM": "localhost:7700",
			},
			want: Edge{
				Domain: "on.example.test", URLPort: 9443, Listen: "[::1]:9443", TLSMode: "off",
				APIHost: "api.example.test", APIUpstream: "localhost:7700",
			},
		},
		{
			name: "flag wins",
			args: []string{"-edge.domain", "on.example.com"},
			env:  map[string]string{"BBRAFT_EDGE_DOMAIN": "on.example.test"},
			want: Edge{Domain: "on.example.com", URLPort: 443, Listen: "127.0.0.1:8443"},
		},
		{
			name: "plain HTTP on localhost",
			args: []string{"-edge.tls-mode", "off", "-edge.listen", "localhost:8080"},
			want: Edge{URLPort: 443, Listen: "localhost:8080", TLSMode: "off"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if err != nil {
				t.Fatal(err)
			}
			if c.Edge != tt.want {
				t.Errorf("Edge = %+v, want %+v", c.Edge, tt.want)
			}
		})
	}
}

// TestLoadEdgeRole checks when the edge role runs: "all" includes it only with
// a domain to serve.
func TestLoadEdgeRole(t *testing.T) {
	f := newFixture(t)
	domain := []string{"-edge.domain", "on.example.com"}
	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		edge    bool
		skipped bool
		roles   string
	}{
		{name: "default without domain", skipped: true, roles: "api,lifecycle,logs,nodehub,webhooks"},
		{name: "all without domain", args: []string{"-roles", "all"}, skipped: true, roles: "api,lifecycle,logs,nodehub,webhooks"},
		{name: "all from the environment", env: map[string]string{"BBRAFT_ROLES": "all"}, skipped: true, roles: "api,lifecycle,logs,nodehub,webhooks"},
		{name: "default with domain", args: domain, edge: true, roles: "api,edge,lifecycle,logs,nodehub,webhooks"},
		{name: "edge alone", args: append([]string{"-roles", "edge"}, domain...), edge: true, roles: "edge"},
		{name: "roles without edge", args: append([]string{"-roles", "api"}, domain...), roles: "api"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if err != nil {
				t.Fatal(err)
			}
			if c.Roles.Has(RoleEdge) != tt.edge || c.EdgeSkipped != tt.skipped || c.Roles.String() != tt.roles {
				t.Errorf("roles = %q, skipped = %v, want %q, %v", c.Roles, c.EdgeSkipped, tt.roles, tt.skipped)
			}
		})
	}
}

func TestParseRolesEdge(t *testing.T) {
	for _, value := range []string{"all", "edge", "api, edge"} {
		if roles, err := ParseRoles(value); err != nil || !roles.Has(RoleEdge) {
			t.Errorf("ParseRoles(%q) = %v, %v, want the edge role", value, roles, err)
		}
	}
	if _, err := ParseRoles("edge,edge"); err == nil {
		t.Error("a duplicate edge role was accepted")
	}
	if _, err := ParseRoles("bogus"); err == nil || !strings.Contains(err.Error(), "edge") {
		t.Errorf("unknown role error %v does not list edge", err)
	}
}

func TestLoadEdgeRefusals(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "uppercase", args: []string{"-edge.domain", "On.example.com"}, want: "edge.domain"},
		{name: "scheme", args: []string{"-edge.domain", "https://on.example.com"}, want: "edge.domain"},
		{name: "port", args: []string{"-edge.domain", "on.example.com:443"}, want: "edge.domain"},
		{name: "wildcard", args: []string{"-edge.domain", "*.example.com"}, want: "edge.domain"},
		{name: "trailing dot", args: []string{"-edge.domain", "on.example.com."}, want: "edge.domain"},
		{name: "leading dot", args: []string{"-edge.domain", ".example.com"}, want: "edge.domain"},
		{name: "single label", args: []string{"-edge.domain", "localhost"}, want: "edge.domain"},
		{name: "IP address", args: []string{"-edge.domain", "203.0.113.10"}, want: "edge.domain"},
		{name: "hyphen edge", args: []string{"-edge.domain", "-on.example.com"}, want: "edge.domain"},
		{name: "underscore", args: []string{"-edge.domain", "on_x.example.com"}, want: "edge.domain"},
		{name: "long label", args: []string{"-edge.domain", strings.Repeat("a", 64) + ".example.com"}, want: "edge.domain"},
		{name: "long name", args: []string{"-edge.domain", strings.Repeat("abcdefgh.", 22) + "com"}, want: "edge.domain"},
		{name: "port zero", args: []string{"-edge.url-port", "0", "-edge.domain", "on.example.com"}, want: "edge.url-port"},
		{name: "port too large", args: []string{"-edge.url-port", "65536"}, want: "edge.url-port"},
		{name: "listen without port", args: []string{"-edge.listen", "127.0.0.1"}, want: "edge.listen"},
		{name: "listen host name", args: []string{"-edge.listen", "edge.example.com:443"}, want: "edge.listen"},
		{name: "listen port zero", args: []string{"-edge.listen", "127.0.0.1:0"}, want: "edge.listen"},
		{name: "API host without upstream", args: []string{"-edge.api-host", "api.example.com"}, want: "edge.api-upstream"},
		{
			name: "API host uppercase",
			args: []string{"-edge.api-host", "API.example.com", "-edge.api-upstream", "127.0.0.1:7700"},
			want: "edge.api-host",
		},
		{
			name: "API host with port",
			args: []string{"-edge.api-host", "api.example.com:443", "-edge.api-upstream", "127.0.0.1:7700"},
			want: "edge.api-host",
		},
		{
			name: "API upstream off loopback",
			args: []string{"-edge.api-host", "api.example.com", "-edge.api-upstream", "203.0.113.10:7700"},
			want: "loopback",
		},
		{
			name: "API upstream wildcard",
			args: []string{"-edge.api-upstream", "0.0.0.0:7700"},
			want: "loopback",
		},
		{name: "API upstream without port", args: []string{"-edge.api-upstream", "127.0.0.1"}, want: "edge.api-upstream"},
		{
			name: "plain HTTP off loopback",
			args: []string{"-edge.tls-mode", "off", "-edge.listen", "203.0.113.10:80"},
			want: "loopback",
		},
		{
			name: "plain HTTP on every interface",
			args: []string{"-edge.tls-mode", "off", "-edge.listen", ":8080"},
			want: "edge.",
		},
		{name: "unknown TLS mode", args: []string{"-edge.tls-mode", "none"}, want: "edge.tls-mode"},
		{name: "edge role without domain", args: []string{"-roles", "edge"}, want: "edge.domain"},
		{name: "edge among roles without domain", args: []string{"-roles", "api,edge"}, want: "edge.domain"},
		{
			name: "edge role with an empty listen",
			args: []string{"-roles", "edge", "-edge.domain", "on.example.com", "-edge.listen", ""},
			want: "edge.listen",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(t.Context(), append(f.baseArgs(), tt.args...), noEnv)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Load = %v, want an error naming %s", err, tt.want)
			}
		})
	}
}
