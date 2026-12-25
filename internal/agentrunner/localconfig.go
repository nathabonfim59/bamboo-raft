package agentrunner

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"maps"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// localEvery is how often the agent server looks again at whether each
// harness is signed in or configured inside the sandbox. A look stats a few
// small files (and reads one only when its size or time changed), so it is
// cheap.
const localEvery = 30 * time.Second

// localMinGap is the least time between two hellos asked for by a change of
// the local answer, so that a file or variable that flips back and forth
// cannot make a storm of hellos.
const localMinGap = 10 * time.Second

// maxLocalConfig is the largest config file the detector reads; a larger one
// counts as holding nothing.
const maxLocalConfig = 1 << 20

// This file answers one question for the hello's `localLogin` of each
// harness: has the user signed in or configured the harness inside the
// sandbox, so that it can work without a credential from the platform? It is
// true when any of these holds:
//
//   - the harness's login file exists;
//   - the environment the harness starts with has one of its standard key
//     variables, set and not empty;
//   - its own config file names a key variable that is set and not empty in
//     that environment (entries our config merge wrote count like any other);
//   - its own config file holds a key inline (a non-empty key field).
//
// Only names and presence are read: a key's value is never kept, logged or
// sent. The detector is separate from the adapters' Detect (which also runs
// the harness for its version, and has no environment), and the hello ORs the
// two.

// cfgFacts is what a config file says about keys: the names of the
// variables it points at, and whether it holds a key itself.
type cfgFacts struct {
	vars   []string
	inline bool
}

// localSpec is where one harness keeps its sign-in and its config.
type localSpec struct {
	loginFiles []string // relative to the home directory
	configs    []localConfigFile
	keyVars    []string // the harness's standard key variables
}

// localConfigFile is a config file and how to read it.
type localConfigFile struct {
	path  string // relative to the home directory
	parse func([]byte) cfgFacts
}

// localSpecOf returns the spec of a harness; the zero spec detects nothing.
func localSpecOf(p agentwire.Provider) localSpec {
	switch p {
	case agentwire.ProviderClaude:
		return localSpec{
			loginFiles: []string{".claude/.credentials.json"},
			keyVars:    []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"},
		}
	case agentwire.ProviderCodex:
		return localSpec{
			loginFiles: []string{".codex/auth.json"},
			configs: []localConfigFile{{".codex/config.toml", func(b []byte) cfgFacts {
				return tomlFacts(b, "env_key", "experimental_bearer_token")
			}}},
			keyVars: []string{"OPENAI_API_KEY", "CODEX_API_KEY"},
		}
	case agentwire.ProviderPi:
		return localSpec{
			loginFiles: []string{".pi/agent/auth.json"},
			configs:    []localConfigFile{{".pi/agent/models.json", piFacts}},
			keyVars:    providerKeyVars(),
		}
	case agentwire.ProviderPrimeAgent:
		return localSpec{
			loginFiles: []string{".prime/agent/auth.json"},
			configs:    []localConfigFile{{".prime/agent/models.json", primeFacts}},
			keyVars:    providerKeyVars(),
		}
	case agentwire.ProviderOpenCode:
		// auth.json is the file of OpenCode 1.x. OpenCode 2.x keeps its logins
		// in a database that only [OpenCode.SignedIn] can look into.
		return localSpec{
			loginFiles: []string{".local/share/opencode/auth.json"},
			configs:    []localConfigFile{{".config/opencode/opencode.json", openCodeFacts}},
			keyVars:    providerKeyVars(),
		}
	case agentwire.ProviderKimi:
		// No login file is recorded for the pinned version.
		return localSpec{
			configs: []localConfigFile{{".kimi-code/config.toml", func(b []byte) cfgFacts {
				return tomlFacts(b, "api_key_env", "api_key")
			}}},
			keyVars: []string{"MOONSHOT_API_KEY", "KIMI_API_KEY"},
		}
	case agentwire.ProviderMistral:
		// No login file is recorded for the pinned version.
		return localSpec{
			configs: []localConfigFile{{".vibe/config.toml", func(b []byte) cfgFacts {
				return tomlFacts(b, "api_key_env_var", "")
			}}},
			keyVars: []string{"MISTRAL_API_KEY"},
		}
	}
	return localSpec{}
}

// providerKeyVars are the key variables of the table the config merge uses
// (pi, prime-agent and opencode read them by themselves).
func providerKeyVars() []string {
	out := make([]string, 0, len(provRows))
	for _, r := range provRows {
		out = append(out, r.keyVar)
	}
	return out
}

var (
	varNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	// piRefRe is a variable reference of pi's config values: $NAME or ${NAME}.
	// primeNameRe is a value prime-agent may resolve as a variable's name.
	primeNameRe = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	piRefRe     = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)`)
	envRefRe    = regexp.MustCompile(`\{env:([A-Za-z_][A-Za-z0-9_]*)\}`)
	tomlLineRe  = regexp.MustCompile(`^([A-Za-z0-9_-]+)\s*=(.*)$`)
)

// tomlFacts reads the lines `varKey = "NAME"` and `inlineKey = "value"` of a
// TOML file, in any table. An empty key name reads none of that kind. A line
// that is a comment, a value that is not a one-line string and an empty
// string say nothing.
func tomlFacts(data []byte, varKey, inlineKey string) cfgFacts {
	var f cfgFacts
	for line := range strings.Lines(string(data)) {
		m := tomlLineRe.FindStringSubmatch(strings.TrimSpace(line))
		if m == nil {
			continue
		}
		v, ok := tomlString(m[2])
		if !ok || v == "" {
			continue
		}
		switch m[1] {
		case varKey:
			if varNameRe.MatchString(v) {
				f.vars = append(f.vars, v)
			}
		case inlineKey:
			f.inline = true
		}
	}
	return f
}

// tomlString returns the one-line string a TOML value starts with.
func tomlString(rest string) (string, bool) {
	rest = strings.TrimSpace(rest)
	if rest == "" || (rest[0] != '"' && rest[0] != '\'') {
		return "", false
	}
	q := rest[0]
	if strings.HasPrefix(rest, strings.Repeat(string(q), 3)) {
		return "", false // multi-line: not read
	}
	for i := 1; i < len(rest); i++ {
		switch {
		case q == '"' && rest[i] == '\\':
			i++
		case rest[i] == q:
			return rest[1:i], true
		}
	}
	return "", false
}

// jsonString returns v as a string when it is a JSON string.
func jsonString(v jsontext.Value) (string, bool) {
	if len(v) == 0 {
		return "", false
	}
	var s string
	if err := json.Unmarshal(v, &s); err != nil {
		return "", false
	}
	return s, true
}

// piFacts reads providers.<id>.apiKey of pi's models.json
// the way pi 1.10.0 resolves it (dist/core/resolve-config-value.js): a value
// starting with `!` is a command whose output is the key; `$NAME` and
// `${NAME}` inside the value are variables, which count only when SET and not
// empty in the environment (a value naming only unset variables is not
// configured); anything else, a bare name in capitals included, is the key
// itself, held inline.
func piFacts(data []byte) cfgFacts {
	var doc struct {
		Providers map[string]struct {
			APIKey jsontext.Value `json:"apiKey"`
		} `json:"providers"`
	}
	var f cfgFacts
	if json.Unmarshal(data, &doc) != nil {
		return f
	}
	for _, p := range doc.Providers {
		s, ok := jsonString(p.APIKey)
		s = strings.TrimSpace(s)
		if !ok || s == "" {
			continue
		}
		if strings.HasPrefix(s, "!") {
			f.inline = true // a command gives the key
			continue
		}
		refs := piRefRe.FindAllStringSubmatch(s, -1)
		if len(refs) == 0 {
			f.inline = true
			continue
		}
		for _, m := range refs {
			f.vars = append(f.vars, m[1]+m[2])
		}
	}
	return f
}

// primeFacts reads providers.<id>.apiKey of prime-agent's models.json the
// way prime-agent 0.10.8 resolves it (pa_core::auth::resolve_config_value,
// read from the binary's disassembly; no run has proved it yet): a value
// starting with `!` is a command whose output is the key; any other value is
// looked up whole as a variable and used when that variable is set, else the
// value itself is the key. A name in capitals and underscores is read as a
// variable and counts only when SET and not empty; anything else is a key held
// inline. prime-agent has no `$NAME` form.
func primeFacts(data []byte) cfgFacts {
	var doc struct {
		Providers map[string]struct {
			APIKey jsontext.Value `json:"apiKey"`
		} `json:"providers"`
	}
	var f cfgFacts
	if json.Unmarshal(data, &doc) != nil {
		return f
	}
	for _, p := range doc.Providers {
		s, ok := jsonString(p.APIKey)
		s = strings.TrimSpace(s)
		switch {
		case !ok || s == "":
		case primeNameRe.MatchString(s):
			f.vars = append(f.vars, s)
		default:
			f.inline = true // a literal key, or a command that gives one
		}
	}
	return f
}

// openCodeFacts reads provider.<id>.options.apiKey of opencode.json: a
// string with `{env:VAR}` references names those variables; any other
// non-empty string (a literal or a `{file:...}` reference) is a key held
// inline.
func openCodeFacts(data []byte) cfgFacts {
	var doc struct {
		Provider map[string]struct {
			Options struct {
				APIKey jsontext.Value `json:"apiKey"`
			} `json:"options"`
		} `json:"provider"`
	}
	var f cfgFacts
	if json.Unmarshal(data, &doc) != nil {
		return f
	}
	for _, p := range doc.Provider {
		s, ok := jsonString(p.Options.APIKey)
		s = strings.TrimSpace(s)
		if !ok || s == "" {
			continue
		}
		refs := envRefRe.FindAllStringSubmatch(s, -1)
		if len(refs) == 0 {
			f.inline = true
			continue
		}
		for _, m := range refs {
			f.vars = append(f.vars, m[1])
		}
	}
	return f
}

// localDetector answers the question above for the home directory. It keeps
// what it read of each config file until the file's size or time changes.
type localDetector struct {
	home string

	mu    sync.Mutex
	cache map[string]cachedFacts
}

type cachedFacts struct {
	mod   time.Time
	size  int64
	facts cfgFacts
}

func newLocalDetector(home string) *localDetector {
	return &localDetector{home: home, cache: make(map[string]cachedFacts)}
}

// configured reports whether harness p is signed in or configured inside the
// sandbox, for the environment env.
func (d *localDetector) configured(p agentwire.Provider, env cfgEnv) bool {
	spec := localSpecOf(p)
	for _, name := range spec.keyVars {
		if env.has(name) {
			return true
		}
	}
	if d.home == "" {
		return false
	}
	root, err := os.OpenRoot(d.home)
	if err != nil {
		return false
	}
	defer root.Close()
	for _, name := range spec.loginFiles {
		if fi, err := root.Stat(name); err == nil && fi.Mode().IsRegular() {
			return true
		}
	}
	for _, c := range spec.configs {
		f := d.facts(root, c)
		if f.inline {
			return true
		}
		for _, v := range f.vars {
			if env.has(v) {
				return true
			}
		}
	}
	return false
}

// facts returns what a config file says, reading it only when its size or
// modification time is not what the last read saw.
func (d *localDetector) facts(root *os.Root, c localConfigFile) cfgFacts {
	d.mu.Lock()
	defer d.mu.Unlock()
	fi, err := root.Stat(c.path)
	if err != nil || !fi.Mode().IsRegular() || fi.Size() > maxLocalConfig {
		delete(d.cache, c.path)
		return cfgFacts{}
	}
	if e, ok := d.cache[c.path]; ok && e.size == fi.Size() && e.mod.Equal(fi.ModTime()) {
		return e.facts
	}
	data, err := root.ReadFile(c.path)
	if err != nil {
		delete(d.cache, c.path)
		return cfgFacts{}
	}
	f := c.parse(data)
	d.cache[c.path] = cachedFacts{mod: fi.ModTime(), size: fi.Size(), facts: f}
	return f
}

// loginProber is implemented by a harness whose sign-in is not a file the
// detector can see: it keeps its logins in a database, and only the harness's
// own program can tell whether one is stored (OpenCode 2.x: see
// [OpenCode.SignedIn]). The hello, the recheck and the start-of-run look all
// ask it through [Runner.probedLogin], so they agree.
type loginProber interface {
	// SignedIn reports whether the harness holds a stored login for the
	// environment env. It reads no value, and an answer it cannot get is false.
	SignedIn(ctx context.Context, env []string) bool
}

// probedLogin is the answer of harness p's [loginProber]; a harness with none
// has no login the detector cannot see, so false.
func (r *Runner) probedLogin(ctx context.Context, p agentwire.Provider, env []string) bool {
	pr, ok := r.harnesses[p].(loginProber)
	return ok && pr.SignedIn(ctx, env)
}

// localLogins is, for each harness the agent server has an adapter for, the
// detector's answer for env, and the harness's own when the detector says no
// ([loginProber]); a harness the sandbox disables is false.
func (r *Runner) localLogins(ctx context.Context, env []string) map[agentwire.Provider]bool {
	e := newCfgEnv(env)
	deny := r.denied(env)
	out := make(map[agentwire.Provider]bool, len(r.harnesses))
	for _, p := range agentwire.Providers() {
		if r.harnesses[p] == nil {
			continue
		}
		out[p] = !deny[p] && (r.local.configured(p, e) || r.probedLogin(ctx, p, env))
	}
	return out
}

// configuredNow reports whether harness p has a credential for a start with
// env, looked at now: a sign-in or a config the detector finds, or a key
// variable of env (delivered from the profile or the sandbox's own) that the
// control plane counts too ([credprofiles.Configured] with no profile key: the
// delivered ones are in env under the same names), or a login only the
// harness's own program can see ([loginProber]). It reads no value.
func (r *Runner) configuredNow(ctx context.Context, p agentwire.Provider, env []string) bool {
	if r.skipConfigCheck {
		return true
	}
	e := newCfgEnv(env)
	return r.local.configured(p, e) || credprofiles.Configured(p, nil, e.has) || r.probedLogin(ctx, p, env)
}

// setLocalSeen records the answer the last hello was built with.
func (r *Runner) setLocalSeen(m map[agentwire.Provider]bool) {
	r.localMu.Lock()
	r.localSeen = m
	r.localMu.Unlock()
}

// recheckLocal looks again at the sign-ins and configs for env. When the
// answer for any harness is not the one the last hello was built with, it
// asks for a new hello. It reads no value and logs only the harness and its
// answer.
func (r *Runner) recheckLocal(ctx context.Context, env []string) {
	now := r.localLogins(ctx, env)
	r.localMu.Lock()
	prev := r.localSeen
	changed := prev != nil && !maps.Equal(prev, now)
	if changed {
		// A change within localMinGap of the last new hello waits: the
		// answer is not recorded, so the next look finds it again.
		at := r.now()
		if !r.localHelloAt.IsZero() && at.Sub(r.localHelloAt) < localMinGap {
			r.localMu.Unlock()
			return
		}
		r.localHelloAt = at
	}
	r.localSeen = now
	r.localMu.Unlock()
	if !changed {
		return
	}
	for p, v := range now {
		if prev[p] != v {
			r.log.Info("agent server: a harness's local sign-in or config changed", "provider", p, "configured", v)
		}
	}
	r.snd.rehello()
}

// watchLocal rechecks every [localEvery] until ctx ends.
func (r *Runner) watchLocal(ctx context.Context) {
	every := r.localEvery
	if every <= 0 {
		every = localEvery
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		env, err := r.loadEnv()
		if err != nil {
			continue // the hello says nothing is detected then; keep the last answer
		}
		r.recheckLocal(ctx, env)
	}
}
