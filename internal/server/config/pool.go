package config

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/machinetype"
)

// Defaults of the warm pool.
const (
	// DefaultPoolMaxAge is how long a ready pool VM is kept before it is
	// replaced by a fresh one (-pool.max-age).
	DefaultPoolMaxAge = 24 * time.Hour
	// DefaultPoolInterval is how often the pool is filled and replaced
	// (-pool.interval).
	DefaultPoolInterval = 10 * time.Second
	// DefaultPoolAgentsTimeout bounds the installs of one pool VM
	// (-pool.agents-timeout); see [agentwire.DefaultPoolAgentsTimeout].
	DefaultPoolAgentsTimeout = agentwire.DefaultPoolAgentsTimeout
	minPoolAgentsTimeout     = time.Minute
	maxPoolAgentsTimeout     = 2 * time.Hour
	// PoolAgentsFlag and PoolAgentsTimeoutFlag name the settings of the
	// harnesses installed in pool VMs, in one place. The server's own deny
	// list ([agentwire.DenyEnv]) may not name a provider of -pool.agents.
	PoolAgentsFlag        = "pool.agents"
	PoolAgentsTimeoutFlag = "pool.agents-timeout"
	// maxPoolSize bounds one type's target, so a typo cannot ask for a
	// thousand VMs.
	maxPoolSize = 1000
	// minPoolInterval and minPoolMaxAge keep the loop from spinning and
	// from replacing a VM as soon as it is ready.
	minPoolInterval = time.Second
	minPoolMaxAge   = time.Minute
	maxPoolDuration = 100 * 365 * 24 * time.Hour
)

// Pool holds the warm pool settings (the -pool.* flags). The pool is off
// while every size is 0.
type Pool struct {
	// Size is the number of pool VMs kept per machine type name
	// (-pool.size, "small=0,default=2"). A type that is absent has size 0.
	Size map[string]int
	// MaxAge is how old a ready pool VM may get before it is replaced
	// (-pool.max-age, a Go duration; default 24h).
	MaxAge time.Duration
	// Interval is the pause between two rounds of the pool's loop
	// (-pool.interval, a Go duration; default 10s).
	Interval time.Duration
	// Agents is the set of agent harnesses installed in every new pool VM
	// before it is ready (-pool.agents, a comma list of providers, aliases
	// and any case allowed; default none): canonical provider names, sorted,
	// without repeats, joined by commas. See [CanonicalAgents].
	Agents string
	// AgentsTimeout bounds all the installs of one pool VM
	// (-pool.agents-timeout, default 10m, 1m to 2h).
	AgentsTimeout time.Duration
	// AgentsDeny is the server's own BBRAFT_AGENTS_DENY as read at start
	// (empty when unset): passed into the install commands as a second guard.
	AgentsDeny string
}

// AgentList returns the providers of [Pool.Agents], in its order.
func (p Pool) AgentList() []string {
	if p.Agents == "" {
		return nil
	}
	return strings.Split(p.Agents, ",")
}

// CanonicalAgents reads a -pool.agents value: names are canonical providers
// or aliases in any case ("claude-code" is claude). It answers the canonical
// form ([agentwire.PoolAgentKey]): sorted, no repeats, joined by commas. An
// unknown provider, and one with no installer, are errors.
func CanonicalAgents(s string) (string, error) {
	var names []string
	for name := range strings.SplitSeq(s, ",") {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	set, err := agentwire.PoolAgentSet(names)
	if err != nil {
		return "", fmt.Errorf("config: %s: %w", PoolAgentsFlag, err)
	}
	return agentwire.PoolAgentKey(set), nil
}

// Enabled reports whether any type has a pool.
func (p Pool) Enabled() bool {
	for _, n := range p.Size {
		if n > 0 {
			return true
		}
	}
	return false
}

// Target returns the pool size of machine type name (0 when none).
func (p Pool) Target(name string) int { return p.Size[name] }

// poolFlags registers the -pool.* flags through Load's helper and returns the
// reader of their parsed values, which also checks them. The reader's guard says
// whether it refuses an agent set the server's own deny list names: the roles
// that run the pool do (api, lifecycle); `pool status` and a server with other
// roles do not.
func poolFlags(str func(name, def string) *string, env func(string) (string, bool)) func(guard bool) (Pool, error) {
	size := str("pool.size", "")
	maxAge := str("pool.max-age", DefaultPoolMaxAge.String())
	interval := str("pool.interval", DefaultPoolInterval.String())
	agents := str(PoolAgentsFlag, "")
	agentsTimeout := str(PoolAgentsTimeoutFlag, DefaultPoolAgentsTimeout.String())
	return func(guard bool) (Pool, error) {
		sizes, err := parsePoolSize(*size)
		if err != nil {
			return Pool{}, err
		}
		p := Pool{Size: sizes}
		if p.MaxAge, err = time.ParseDuration(*maxAge); err != nil {
			return Pool{}, fmt.Errorf("config: pool.max-age: %q is not a duration such as 24h", *maxAge)
		}
		if p.Interval, err = time.ParseDuration(*interval); err != nil {
			return Pool{}, fmt.Errorf("config: pool.interval: %q is not a duration such as 10s", *interval)
		}
		if p.AgentsTimeout, err = time.ParseDuration(*agentsTimeout); err != nil {
			return Pool{}, fmt.Errorf("config: %s: %q is not a duration such as 10m", PoolAgentsTimeoutFlag, *agentsTimeout)
		}
		if p.Agents, err = CanonicalAgents(*agents); err != nil {
			return Pool{}, err
		}
		if guard {
			p.AgentsDeny, _ = env(agentwire.DenyEnv)
			if err := checkPoolAgentsDeny(p.Agents, p.AgentsDeny); err != nil {
				return Pool{}, err
			}
		}
		if err := p.Validate(); err != nil {
			return Pool{}, err
		}
		return p, nil
	}
}

// checkPoolAgentsDeny refuses to start when the server's own deny list (the
// value of BBRAFT_AGENTS_DENY) names a provider of the pool's agent set: such a
// harness must never be installed on this machine's VMs.
func checkPoolAgentsDeny(agents, deny string) error {
	denied, _ := agentwire.ParseProviderList(deny)
	for name := range strings.SplitSeq(agents, ",") {
		if name != "" && slices.Contains(denied, agentwire.Provider(name)) {
			return fmt.Errorf("config: %s names %s, which %s in the server's environment denies", PoolAgentsFlag, name, agentwire.DenyEnv)
		}
	}
	return nil
}

// parsePoolSize reads "small=0,default=2" into a map. Every machine type is
// present in the result (0 for those not named); an unknown type, a repeated
// one or a size that is not a whole number is an error. Negative sizes are
// kept for [Pool.Validate] to refuse.
func parsePoolSize(s string) (map[string]int, error) {
	out := make(map[string]int, len(machinetype.All))
	for _, t := range machinetype.All {
		out[t.Name] = 0
	}
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	seen := map[string]bool{}
	for part := range strings.SplitSeq(s, ",") {
		name, num, ok := strings.Cut(strings.TrimSpace(part), "=")
		name, num = strings.TrimSpace(name), strings.TrimSpace(num)
		if !ok || name == "" {
			return nil, fmt.Errorf("config: pool.size: %q is not type=count", part)
		}
		if _, known := out[name]; !known {
			return nil, fmt.Errorf("config: pool.size: unknown machine type %q", name)
		}
		if seen[name] {
			return nil, fmt.Errorf("config: pool.size: machine type %q is given twice", name)
		}
		seen[name] = true
		n, err := strconv.Atoi(num)
		if err != nil {
			return nil, fmt.Errorf("config: pool.size: %q is not a whole number", num)
		}
		out[name] = n
	}
	return out, nil
}

// Validate checks the pool settings. A Pool from Load is already valid; the
// zero Pool (no pool) is too.
func (p Pool) Validate() error {
	for name, n := range p.Size {
		if _, ok := machinetype.Lookup(name); !ok {
			return fmt.Errorf("config: pool.size: unknown machine type %q", name)
		}
		if n < 0 {
			return fmt.Errorf("config: pool.size: %s must not be negative", name)
		}
		if n > maxPoolSize {
			return fmt.Errorf("config: pool.size: %s is at most %d", name, maxPoolSize)
		}
	}
	if canon, err := CanonicalAgents(p.Agents); err != nil || canon != p.Agents {
		return fmt.Errorf("config: %s must be canonical provider names, sorted and without repeats", PoolAgentsFlag)
	}
	if p.Size == nil && p.MaxAge == 0 && p.Interval == 0 {
		return nil
	}
	if p.AgentsTimeout != 0 && (p.AgentsTimeout < minPoolAgentsTimeout || p.AgentsTimeout > maxPoolAgentsTimeout) {
		return fmt.Errorf("config: %s must be between 1m and 2h", PoolAgentsTimeoutFlag)
	}
	if p.MaxAge < minPoolMaxAge || p.MaxAge > maxPoolDuration {
		return errors.New("config: pool.max-age must be between 1m and 100 years")
	}
	if p.Interval < minPoolInterval || p.Interval > maxPoolDuration {
		return errors.New("config: pool.interval must be between 1s and 100 years")
	}
	return nil
}
