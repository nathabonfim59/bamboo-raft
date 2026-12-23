package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadPool(t *testing.T) {
	f := newFixture(t)
	for _, tt := range []struct {
		name    string
		args    []string
		env     map[string]string
		size    map[string]int
		enabled bool
		maxAge  time.Duration
		every   time.Duration
		err     string
	}{
		{name: "off by default", size: map[string]int{"small": 0, "default": 0, "large": 0, "xlarge": 0}, maxAge: 24 * time.Hour, every: 10 * time.Second},
		{name: "flag", args: []string{"-pool.size", "default=2,small=1"}, size: map[string]int{"small": 1, "default": 2, "large": 0, "xlarge": 0}, enabled: true, maxAge: 24 * time.Hour, every: 10 * time.Second},
		{name: "environment", env: map[string]string{"BBRAFT_POOL_SIZE": "large=1", "BBRAFT_POOL_MAX_AGE": "2h", "BBRAFT_POOL_INTERVAL": "30s"},
			size: map[string]int{"small": 0, "default": 0, "large": 1, "xlarge": 0}, enabled: true, maxAge: 2 * time.Hour, every: 30 * time.Second},
		{name: "all zero is off", args: []string{"-pool.size", "small=0,default=0"}, size: map[string]int{"small": 0, "default": 0, "large": 0, "xlarge": 0}, maxAge: 24 * time.Hour, every: 10 * time.Second},
		{name: "unknown type", args: []string{"-pool.size", "huge=1"}, err: "huge"},
		{name: "negative", args: []string{"-pool.size", "default=-1"}, err: "negative"},
		{name: "not a number", args: []string{"-pool.size", "default=x"}, err: "whole number"},
		{name: "no equals", args: []string{"-pool.size", "default"}, err: "type=count"},
		{name: "twice", args: []string{"-pool.size", "default=1,default=2"}, err: "twice"},
		{name: "too large", args: []string{"-pool.size", "default=100000"}, err: "at most"},
		{name: "bad max age", args: []string{"-pool.max-age", "soon"}, err: "pool.max-age"},
		{name: "max age too short", args: []string{"-pool.max-age", "1s"}, err: "pool.max-age"},
		{name: "bad interval", args: []string{"-pool.interval", "0s"}, err: "pool.interval"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Load error = %v, want it to mention %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Pool.Enabled() != tt.enabled || c.Pool.MaxAge != tt.maxAge || c.Pool.Interval != tt.every {
				t.Fatalf("pool = %+v, want enabled %v, max age %v, interval %v", c.Pool, tt.enabled, tt.maxAge, tt.every)
			}
			for name, n := range tt.size {
				if c.Pool.Target(name) != n {
					t.Fatalf("size of %s = %d, want %d", name, c.Pool.Target(name), n)
				}
			}
		})
	}
}

func TestPoolValidate(t *testing.T) {
	for _, tt := range []struct {
		name string
		pool Pool
		err  string
	}{
		{name: "zero value is off", pool: Pool{}},
		{name: "unknown type", pool: Pool{Size: map[string]int{"huge": 1}, MaxAge: time.Hour, Interval: time.Second}, err: "huge"},
		{name: "negative", pool: Pool{Size: map[string]int{"default": -1}, MaxAge: time.Hour, Interval: time.Second}, err: "negative"},
		{name: "good", pool: Pool{Size: map[string]int{"default": 2}, MaxAge: time.Hour, Interval: time.Second}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.pool.Validate()
			if (err == nil) != (tt.err == "") || (err != nil && !strings.Contains(err.Error(), tt.err)) {
				t.Fatalf("Validate = %v, want %q", err, tt.err)
			}
		})
	}
}

// TestLoadPoolAgents: -pool.agents is empty by default, takes aliases and any
// case, is canonical (sorted, no repeats) once loaded, refuses an unknown
// provider, and refuses to start when the server's own BBRAFT_AGENTS_DENY
// names one of them (in any spelling); the deny list does not matter while
// the set is empty or does not include it.
func TestLoadPoolAgents(t *testing.T) {
	f := newFixture(t)
	for _, tt := range []struct {
		name    string
		args    []string
		env     map[string]string
		agents  string
		timeout time.Duration
		err     string
	}{
		{name: "empty by default", timeout: DefaultPoolAgentsTimeout},
		{name: "flag", args: []string{"-pool.agents", "pi,opencode"}, agents: "opencode,pi", timeout: DefaultPoolAgentsTimeout},
		{name: "environment", env: map[string]string{"BBRAFT_POOL_AGENTS": "Prime, PI,pi", "BBRAFT_POOL_AGENTS_TIMEOUT": "20m"}, agents: "pi,prime-agent", timeout: 20 * time.Minute},
		{name: "claude is not refused by the product", args: []string{"-pool.agents", "claude-code"}, agents: "claude", timeout: DefaultPoolAgentsTimeout},
		{name: "denied elsewhere is fine", args: []string{"-pool.agents", "pi"}, env: map[string]string{"BBRAFT_AGENTS_DENY": "claude"}, agents: "pi", timeout: DefaultPoolAgentsTimeout},
		{name: "unknown provider", args: []string{"-pool.agents", "pi,nope"}, err: "nope"},
		{name: "no installer", args: []string{"-pool.agents", "pi,agy"}, err: "antigravity"},
		{name: "denied provider", args: []string{"-pool.agents", "claude"}, env: map[string]string{"BBRAFT_AGENTS_DENY": "claude"}, err: "BBRAFT_AGENTS_DENY"},
		{name: "denied by alias and case", args: []string{"-pool.agents", "pi,claude"}, env: map[string]string{"BBRAFT_AGENTS_DENY": " Claude-Code "}, err: "claude"},
		{name: "alias in the pool, name in the deny list", args: []string{"-pool.agents", "prime"}, env: map[string]string{"BBRAFT_AGENTS_DENY": "kimi,prime-agent"}, err: "prime-agent"},
		{name: "bad timeout", args: []string{"-pool.agents-timeout", "soon"}, err: "pool.agents-timeout"},
		{name: "timeout too short", args: []string{"-pool.agents-timeout", "1s"}, err: "pool.agents-timeout"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Load error = %v, want it to mention %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Pool.Agents != tt.agents || c.Pool.AgentsTimeout != tt.timeout {
				t.Fatalf("pool agents = %q timeout %v, want %q and %v", c.Pool.Agents, c.Pool.AgentsTimeout, tt.agents, tt.timeout)
			}
			if got := c.Pool.AgentsDeny; got != tt.env["BBRAFT_AGENTS_DENY"] {
				t.Fatalf("AgentsDeny = %q, want the server's own %q", got, tt.env["BBRAFT_AGENTS_DENY"])
			}
		})
	}
}

// TestPoolAgentsGuardIsPerRole: the deny guard is for the roles that run the
// pool (the reader is told which), not for a diagnostic or other roles.
func TestPoolAgentsGuardIsPerRole(t *testing.T) {
	str := func(name, def string) *string { return &def }
	// Every flag at its default but the agents.
	read := poolFlags(func(name, def string) *string {
		if name == PoolAgentsFlag {
			v := "claude"
			return &v
		}
		return str(name, def)
	}, func(k string) (string, bool) {
		return map[string]string{"BBRAFT_AGENTS_DENY": "claude"}[k], k == "BBRAFT_AGENTS_DENY"
	})
	if _, err := read(true); err == nil || !strings.Contains(err.Error(), "BBRAFT_AGENTS_DENY") {
		t.Fatalf("guarded read = %v, want the deny error", err)
	}
	if p, err := read(false); err != nil || p.Agents != "claude" || p.AgentsDeny != "" {
		t.Fatalf("unguarded read = %+v, %v, want the set with no guard", p, err)
	}
}
