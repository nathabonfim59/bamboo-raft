package config

import (
	"fmt"
	"slices"
	"strings"
)

// Role is one of the server's separable duties. Roles
// share nothing in-process: they talk through Postgres, the object store,
// gRPC and HTTP only.
type Role string

// The server roles. "all" (RolesAll) selects every one in the same process,
// using the same network clients as separate processes; [Load] leaves the edge
// out of "all" when no -edge.domain is configured.
const (
	RoleAPI       Role = "api"       // public /api/v1 + /api/bbraft
	RoleLifecycle Role = "lifecycle" // job queue workers, placement, reaper
	RoleNodeHub   Role = "nodehub"   // nodelink listener + internal node gateway
	RoleEdge      Role = "edge"      // public HTTPS names of hosted ports
	RoleWebhooks  Role = "webhooks"  // webhook fan-out and delivery
	RoleLogs      Role = "logs"      // command output collector, spool mover, sweeps, retention
	RoleAIProxy   Role = "aiproxy"   // AI credentials proxy listener
)

// RolesAll is the -roles value that selects every role. [ParseRoles] leaves
// the aiproxy role out of it; [Load] adds it when -aiproxy.listen is set.
const RolesAll = "all"

// Roles is the set of roles this process runs.
type Roles map[Role]bool

// ParseRoles parses the -roles value: "all", or a comma-separated list of
// role names without duplicates.
func ParseRoles(s string) (Roles, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("config: roles must not be empty")
	}
	if s == RolesAll {
		return Roles{RoleAPI: true, RoleLifecycle: true, RoleNodeHub: true, RoleEdge: true, RoleWebhooks: true, RoleLogs: true}, nil
	}
	roles := Roles{}
	for _, name := range strings.Split(s, ",") {
		role := Role(strings.TrimSpace(name))
		switch role {
		case RoleAPI, RoleLifecycle, RoleNodeHub, RoleEdge, RoleWebhooks, RoleLogs, RoleAIProxy:
			if roles[role] {
				return nil, fmt.Errorf("config: duplicate role %q", name)
			}
			roles[role] = true
		case RolesAll:
			return nil, fmt.Errorf("config: %q cannot mix with other roles", RolesAll)
		default:
			return nil, fmt.Errorf("config: unknown role %q (want %s, %s, %s, %s, %s, %s, %s or %s)",
				name, RoleAPI, RoleLifecycle, RoleNodeHub, RoleEdge, RoleWebhooks, RoleLogs, RoleAIProxy, RolesAll)
		}
	}
	return roles, nil
}

// Has reports whether r runs role.
func (r Roles) Has(role Role) bool { return r[role] }

// String lists the roles sorted, for logs and flag help.
func (r Roles) String() string {
	names := make([]string, 0, len(r))
	for role := range r {
		names = append(names, string(role))
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}
