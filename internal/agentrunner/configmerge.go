package agentrunner

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// The config merge writes each harness's configuration so that the harness
// finds the keys and the base URLs the sandbox's environment provides. It
// NAMES the variables and never holds a key: a file gets `env_key`,
// `{env:VAR}`, `api_key_env_var`, `api_key_env` or the harness's equivalent,
// and the keys stay in the environment of the harness process. A base URL is
// not a secret; where the harness cannot name a variable for it, the URL value
// is written (an http or https URL without user, query or fragment: anything
// else is left out).
//
// What each harness gets (docs/integrated-agents.md has the table):
//
//   - claude: nothing; it reads ANTHROPIC_API_KEY, ANTHROPIC_AUTH_TOKEN and
//     ANTHROPIC_BASE_URL by itself.
//   - codex: ~/.codex/config.toml, a top-level block (openai_base_url; in proxy
//     mode a custom provider without WebSockets and a [features] table).
//   - pi and prime-agent: ~/.pi/agent/models.json and
//     ~/.prime/agent/models.json, providers.<id>.{baseUrl,apiKey}; apiKey
//     refers to the key variable in each one's own form ($NAME for pi, the
//     bare NAME for prime-agent).
//   - opencode: ~/.config/opencode/opencode.json,
//     provider.<id>.options.{apiKey,baseURL} as {env:VAR}.
//   - kimi: ~/.kimi-code/config.toml, a provider with api_key_env.
//   - mistral (vibe): ~/.vibe/config.toml, a provider with api_key_env_var.
//
// The computer-use MCP server (`bbraft-guest mcp computer`, package
// computeruse) is registered as `computer` in every harness when the image
// has the desktop (its unit file exists):
//
//   - claude: ~/.claude.json mcpServers.computer;
//   - codex: [mcp_servers.computer] in the managed block of config.toml;
//   - pi: ~/.pi/agent/mcp.json mcpServers.computer, with exposure "direct"
//     (see [piComputer]);
//   - prime-agent: ~/.prime/agent/settings.json mcpServers.computer;
//   - opencode: opencode.json mcp.computer (type local, codemode false: see
//     [openCodeComputer]);
//   - kimi: ~/.kimi-code/mcp.json mcpServers.computer (the ACP sessions the
//     Kimi adapter opens get it in session/new as well);
//   - mistral (vibe): a [[mcp_servers]] named computer in the managed block.
//
// A `computer` entry of the user's own wins, in every format.
//
// User entries are kept. A JSON file is edited member by member (the members
// we do not touch keep their bytes); a TOML file gets two marked blocks
// (everything outside them is the user's, byte for byte). What we wrote in a
// JSON file is recorded in a state file, so that an entry is replaced or
// removed only while it still holds what we wrote: a value the user changed
// is theirs. A file that does not parse is left alone and logged (never its
// content).
type configMerger struct {
	log  *slog.Logger
	home string
	// desktopUnit is the image's desktop unit file: the computer entries are
	// written only while it exists. Empty: never.
	desktopUnit string

	mu sync.Mutex
}

// newConfigMerger returns a merger for the user's home directory.
func newConfigMerger(home string, log *slog.Logger) *configMerger {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &configMerger{log: log, home: home, desktopUnit: DesktopUnitFile}
}

// DesktopUnitFile is the desktop's unit file in the guest image; the
// computer-use server is registered only on an image that has it.
const DesktopUnitFile = "/usr/lib/systemd/system/bbraft-desktop.service"

// ComputerCommand and ComputerArgs start the computer-use MCP server.
const ComputerCommand = "/usr/local/bin/bbraft-guest"

// ComputerArgs are the arguments of [ComputerCommand].
var ComputerArgs = []string{"mcp", "computer"}

// computerName is the server's name in every harness.
const computerName = "computer"

// hasDesktop reports whether the image has the desktop.
func hasDesktop(unit string) bool {
	if unit == "" {
		return false
	}
	fi, err := os.Stat(unit)
	return err == nil && fi.Mode().IsRegular()
}

// computerStdio is the usual stdio entry: {"command": ..., "args": [...]},
// plus the members of extra first.
func computerStdio(extra ...string) jsontext.Value {
	b := []byte("{")
	for i := 0; i+1 < len(extra); i += 2 {
		b, _ = jsontext.AppendQuote(b, extra[i])
		b = append(b, ':')
		b, _ = jsontext.AppendQuote(b, extra[i+1])
		b = append(b, ',')
	}
	b = append(b, `"command":`...)
	b, _ = jsontext.AppendQuote(b, ComputerCommand)
	b = append(b, `,"args":`...)
	b = appendQuotedList(b, ComputerArgs)
	return append(b, '}')
}

func appendQuotedList(b []byte, list []string) []byte {
	b = append(b, '[')
	for i, a := range list {
		if i > 0 {
			b = append(b, ',')
		}
		b, _ = jsontext.AppendQuote(b, a)
	}
	return append(b, ']')
}

// piComputer is pi's mcp.json entry. pi (1.10.0, docs/mcp.md "Control tool
// exposure") declares a server's tools to the model only with exposure
// "direct"; its default, codemode, makes them callable from codemode scripts
// alone, and the model is offered only read, bash, edit, write and codemode.
// direct tools are also callable from codemode, and the first prompt waits
// up to 10 s for a server with direct tools to connect.
func piComputer() jsontext.Value { return computerStdio("exposure", "direct") }

// openCodeComputer is opencode's local MCP entry: the command and its
// arguments in one array, and codemode false. opencode (2.6.0, the
// McpLocalConfig schema in the release binary: "Expose this server's tools
// through Code Mode. Defaults to true.") otherwise makes a server's tools
// callable only from scripts of its `execute` tool and declares none of them
// to the model. codemode false declares this server's tools directly and
// keeps Code Mode for every other tool (a run against the mock offered the
// 12 built-in tools, execute among them, and computer_get_screen_size and
// computer_zoom); the global switch, tools.execute false, would also declare
// some 20 other tools of the harness, so it is not used.
func openCodeComputer() jsontext.Value {
	b := []byte(`{"type":"local","command":`)
	b = appendQuotedList(b, append([]string{ComputerCommand}, ComputerArgs...))
	return append(b, `,"enabled":true,"codemode":false}`...)
}

// tomlList is list as a TOML array of basic strings.
func tomlList(list []string) string {
	q := make([]string, len(list))
	for i, a := range list {
		q[i] = strconv.Quote(a)
	}
	return "[" + strings.Join(q, ", ") + "]"
}

// KimiACPServer is the computer server as an ACP session/new or
// session/load mcpServers entry (stdio form).
func KimiACPServer() map[string]any {
	return map[string]any{
		"name": computerName, "command": ComputerCommand,
		"args": slices.Clone(ComputerArgs), "env": []any{},
	}
}

// configStateFile is the record of what the merge wrote into JSON files,
// relative to the home directory.
const configStateFile = ".bbraft/agents/configmerge.json"

// Default model names the merge gives the providers it declares in TOML
// files that need a model entry.
const (
	kimiMoonshotModel = "kimi-k2-turbo-preview"
	vibeMistralModel  = "mistral-vibe-cli-latest"
)

// Markers of the managed TOML blocks. The top-level block sits at the start
// of the file (keys before the first table), the other at its end.
const (
	tomlTopBegin = "# >>> bbraft (managed, top level) >>>"
	tomlBegin    = "# >>> bbraft (managed) >>>"
	tomlEnd      = "# <<< bbraft <<<"
)

// configHarnesses are the harnesses whose files the merge writes (claude
// only for the computer entry).
var configHarnesses = []agentwire.Provider{
	agentwire.ProviderClaude,
	agentwire.ProviderCodex, agentwire.ProviderPi, agentwire.ProviderPrimeAgent,
	agentwire.ProviderOpenCode, agentwire.ProviderKimi, agentwire.ProviderMistral,
}

// MergeAll merges the files of every harness for env, except the harnesses
// in skip (those [DenyEnv] disables) and Claude Code. A disabled harness's
// files are never written or changed, not even its computer entry. Claude
// Code's file is written only by a run of Claude Code, after the run's deny
// check: the agent server merges for every harness at its start, at boot,
// and the sandbox environment, with its deny list, may reach the guest only
// after that, so a merge made then cannot know Claude Code is disabled.
func (m *configMerger) MergeAll(env []string, skip map[agentwire.Provider]bool) {
	for _, p := range configHarnesses {
		if p != agentwire.ProviderClaude && !skip[p] {
			m.Merge(p, env)
		}
	}
}

// Merge makes the files of harness p name the variables env provides. It
// never fails the caller: a problem is logged, and the harness starts with
// the file as it is.
func (m *configMerger) Merge(p agentwire.Provider, env []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !slices.Contains(configHarnesses, p) {
		return // no config for this harness
	}
	root, err := os.OpenRoot(m.home)
	if err != nil {
		m.log.Warn("config merge: the home directory cannot be opened", "provider", string(p))
		return
	}
	defer root.Close()
	st := m.loadState(root)
	before := stateSnapshot(st)
	e := newCfgEnv(env)
	desktop := hasDesktop(m.desktopUnit)
	// computer is the entry at path in a JSON file, or nothing without the
	// desktop (an entry written earlier then goes, while it is ours).
	computer := func(val jsontext.Value, path ...string) []jsonEntry {
		if !desktop {
			return nil
		}
		return []jsonEntry{{path, val}}
	}
	switch p {
	case agentwire.ProviderClaude:
		m.mergeJSON(root, st, ".claude.json", computer(computerStdio("type", "stdio"), "mcpServers", computerName))
	case agentwire.ProviderPi:
		m.mergeJSON(root, st, ".pi/agent/models.json", piEntries(e, piKeyRef))
		m.mergeJSON(root, st, ".pi/agent/mcp.json", computer(piComputer(), "mcpServers", computerName))
	case agentwire.ProviderPrimeAgent:
		m.mergeJSON(root, st, ".prime/agent/models.json", piEntries(e, primeKeyRef))
		m.mergeJSON(root, st, ".prime/agent/settings.json", computer(computerStdio(), "mcpServers", computerName))
	case agentwire.ProviderOpenCode:
		m.mergeJSON(root, st, ".config/opencode/opencode.json",
			append(openCodeEntries(e), computer(openCodeComputer(), "mcp", computerName)...))
	case agentwire.ProviderCodex:
		m.mergeTOML(root, ".codex/config.toml", codexWant(e).withComputer(desktop, codexComputer()))
	case agentwire.ProviderKimi:
		m.mergeTOML(root, ".kimi-code/config.toml", kimiWant(e))
		m.mergeJSON(root, st, ".kimi-code/mcp.json", computer(computerStdio(), "mcpServers", computerName))
	case agentwire.ProviderMistral:
		m.mergeTOML(root, ".vibe/config.toml", vibeWant(e).withComputer(desktop, vibeComputer()))
	}
	if !stateEqual(before, st) {
		m.saveState(root, st)
	}
}

// ---- the environment ----

// cfgEnv is the environment as the merge reads it.
type cfgEnv map[string]string

func newCfgEnv(env []string) cfgEnv {
	e := make(cfgEnv, len(env))
	for _, kv := range env {
		if name, v, ok := strings.Cut(kv, "="); ok {
			e[name] = v
		}
	}
	return e
}

// has reports whether the variable is set and not empty.
func (e cfgEnv) has(name string) bool { return e[name] != "" }

// baseURL returns the value of a base-URL variable when it is one the merge
// may write: http or https, a host, no user, query or fragment, and only
// printable ASCII without quote or backslash.
func (e cfgEnv) baseURL(name string) (string, bool) {
	v := e[name]
	if v == "" {
		return "", false
	}
	for _, c := range []byte(v) {
		if c <= 0x20 || c >= 0x7f || c == '"' || c == '\\' {
			return "", false
		}
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", false
	}
	return v, true
}

// provRow ties a key variable and its base-URL variable to the provider ids
// pi (and prime-agent) and opencode know it by; an empty id means the
// harness has no such built-in provider and gets nothing for it.
type provRow struct {
	keyVar, baseVar string
	pi, opencode    string
}

// provRows is the fixed table of variables of pi, opencode and prime-agent.
// A harness reads a key variable by itself; an entry is written only for a
// provider whose base-URL variable is set. LLMGATEWAY has no built-in
// provider in any of them: nothing is written for it.
var provRows = []provRow{
	{"ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL", "anthropic", "anthropic"},
	{"OPENAI_API_KEY", "OPENAI_BASE_URL", "openai", "openai"},
	{"OPENROUTER_API_KEY", "OPENROUTER_BASE_URL", "openrouter", "openrouter"},
	{"MISTRAL_API_KEY", "MISTRAL_BASE_URL", "mistral", "mistral"},
	{"XAI_API_KEY", "XAI_BASE_URL", "xai", "xai"},
	{"OPENCODE_API_KEY", "OPENCODE_BASE_URL", "opencode", "opencode"},
	{"DEEPSEEK_API_KEY", "DEEPSEEK_BASE_URL", "deepseek", "deepseek"},
	{"GEMINI_API_KEY", "GEMINI_BASE_URL", "google", "google"},
	{"GOOGLE_GENERATIVE_AI_API_KEY", "GOOGLE_GENERATIVE_AI_BASE_URL", "", "google"},
	{"LLMGATEWAY_API_KEY", "LLMGATEWAY_BASE_URL", "", ""},
}

// jsonEntry is one value of a JSON file the merge owns.
type jsonEntry struct {
	path []string
	val  jsontext.Value
}

// quoteJSON returns s as a JSON string.
func quoteJSON(s string) jsontext.Value {
	v, err := jsontext.AppendQuote(nil, s)
	if err != nil {
		return jsontext.Value(`""`) // s is ours or validated ASCII
	}
	return v
}

// piKeyRef is how pi's models.json refers to a key variable. pi (1.10.0,
// dist/core/resolve-config-value.js) reads an apiKey as a template: only
// $NAME and ${NAME} are variables, a leading ! runs a command, and any other
// text is the key itself, used before the provider's own variables. A bare
// NAME would be sent as the key. The variable is read at request time, so a
// changed key needs no rewrite.
func piKeyRef(name string) string { return "$" + name }

// primeKeyRef is how prime-agent's models.json refers to a key variable.
// prime-agent (0.10.8, pa_core::auth::resolve_config_value, read from the
// release binary: there is no published source) runs a value with a leading !
// as a command and otherwise looks the whole value up as a variable name,
// falling back to the value itself; it has no $ syntax, so $NAME would be
// sent as the key.
//
// TODO(prime): unproven by a run: read from the disassembly of the pinned
// binary only; an e2e prompt through prime-agent with a delivered key would
// prove it.
func primeKeyRef(name string) string { return name }

// piEntries are the entries of pi's and prime-agent's models.json: for each
// provider whose base-URL variable is set, its baseUrl (the value) and its
// apiKey (keyRef of the key variable's NAME, which the harness resolves from
// its environment), when that variable is set too.
func piEntries(e cfgEnv, keyRef func(string) string) []jsonEntry {
	var out []jsonEntry
	seen := map[string]bool{}
	for _, r := range provRows {
		if r.pi == "" || seen[r.pi] {
			continue
		}
		u, ok := e.baseURL(r.baseVar)
		if !ok {
			continue
		}
		seen[r.pi] = true
		out = append(out, jsonEntry{[]string{"providers", r.pi, "baseUrl"}, quoteJSON(u)})
		if e.has(r.keyVar) {
			out = append(out, jsonEntry{[]string{"providers", r.pi, "apiKey"}, quoteJSON(keyRef(r.keyVar))})
		}
	}
	return out
}

// openCodeEntries are the entries of opencode.json: for each provider whose
// base-URL variable is set, options.baseURL and options.apiKey as
// {env:VAR} references (opencode expands them in any string), so that no
// value is written at all.
func openCodeEntries(e cfgEnv) []jsonEntry {
	var out []jsonEntry
	seen := map[string]bool{}
	for _, r := range provRows {
		if r.opencode == "" || seen[r.opencode] || !e.has(r.baseVar) {
			continue
		}
		seen[r.opencode] = true
		out = append(out, jsonEntry{[]string{"provider", r.opencode, "options", "baseURL"}, quoteJSON("{env:" + r.baseVar + "}")})
		if e.has(r.keyVar) {
			out = append(out, jsonEntry{[]string{"provider", r.opencode, "options", "apiKey"}, quoteJSON("{env:" + r.keyVar + "}")})
		}
	}
	return out
}

// ---- state: what we wrote into JSON files ----

// mergeState maps a file to the entries written in it: the path (joined by
// \x1f) to the raw JSON value written.
type mergeState struct {
	Files map[string]map[string]string `json:"files"`
}

func (m *configMerger) loadState(root *os.Root) *mergeState {
	st := &mergeState{Files: map[string]map[string]string{}}
	data, err := root.ReadFile(configStateFile)
	if err != nil {
		return st
	}
	if err := json.Unmarshal(data, st); err != nil || st.Files == nil {
		// Unreadable: nothing is recorded as ours, so nothing is removed.
		return &mergeState{Files: map[string]map[string]string{}}
	}
	return st
}

func stateSnapshot(st *mergeState) map[string]map[string]string {
	out := make(map[string]map[string]string, len(st.Files))
	for k, v := range st.Files {
		out[k] = maps.Clone(v)
	}
	return out
}

func stateEqual(a map[string]map[string]string, b *mergeState) bool {
	if len(a) != len(b.Files) {
		return false
	}
	for k, v := range a {
		if !maps.Equal(v, b.Files[k]) {
			return false
		}
	}
	return true
}

func (m *configMerger) saveState(root *os.Root, st *mergeState) {
	for k, v := range st.Files {
		if len(v) == 0 {
			delete(st.Files, k)
		}
	}
	data, err := json.Marshal(st)
	if err != nil {
		return
	}
	if err := cfgWrite(root, configStateFile, data); err != nil {
		m.log.Warn("config merge: the state file was not written", "err", err)
	}
}

// cfgWrite writes name under root atomically (temp file, rename, same
// directory), creating its directories (0700). A file that is a link
// (a dotfiles checkout) stays one: its target, under root, is written. An
// existing file keeps its mode; a new one is 0600.
func cfgWrite(root *os.Root, name string, data []byte) error {
	target, err := cfgTarget(root, name)
	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	perm := os.FileMode(0o600)
	if fi, err := root.Stat(target); err == nil && fi.Mode().IsRegular() {
		perm = fi.Mode().Perm()
	}
	if dir := filepath.Dir(target); dir != "." {
		if err := root.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("write %s: %w", name, err)
		}
	}
	return writeFileAtomicPerm(root, target, data, perm)
}

// maxCfgLinks bounds the links [cfgTarget] follows.
const maxCfgLinks = 8

// cfgTarget is the file that name, under root, leads to through relative
// links: name itself when it is no link (or missing). A link that is
// absolute or leads out of root is an error, as is a chain over
// maxCfgLinks.
func cfgTarget(root *os.Root, name string) (string, error) {
	for range maxCfgLinks {
		fi, err := root.Lstat(name)
		if err != nil || fi.Mode()&fs.ModeSymlink == 0 {
			return name, nil
		}
		dest, err := root.Readlink(name)
		if err != nil {
			return "", err
		}
		if filepath.IsAbs(dest) {
			return "", errors.New("an absolute link is not followed")
		}
		name = filepath.Join(filepath.Dir(name), dest)
		if !filepath.IsLocal(name) {
			return "", errors.New("the link leads out of the home directory")
		}
	}
	return "", errors.New("too many links")
}

// cfgRead returns the file, or nil for a missing file.
func cfgRead(root *os.Root, name string) ([]byte, error) {
	data, err := root.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

// ---- JSON files ----

var errCfgNotObject = errors.New("not a JSON object")

// member is one member of a JSON object; raw is its value as written.
type member struct {
	name string
	raw  jsontext.Value
}

// jobj is a JSON object that keeps the raw bytes of its values.
type jobj []member

// parseObj parses data (one JSON object, nothing after it). Blank data is an
// empty object. Duplicate names are an error.
func parseObj(data []byte) (jobj, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, nil
	}
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, err
	}
	if tok.Kind() != '{' {
		return nil, errCfgNotObject
	}
	var o jobj
	for dec.PeekKind() != '}' {
		nt, err := dec.ReadToken()
		if err != nil {
			return nil, err
		}
		name := nt.String() // before the next read voids the token
		v, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		o = append(o, member{name, bytes.Clone(v)})
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); err != io.EOF {
		return nil, errors.New("data after the object")
	}
	return o, nil
}

// encode writes the object, two spaces per level; values keep their bytes.
func (o jobj) encode(depth int) []byte {
	if len(o) == 0 {
		return []byte("{}")
	}
	ind := strings.Repeat("  ", depth+1)
	b := []byte("{\n")
	for i, mem := range o {
		b = append(b, ind...)
		b, _ = jsontext.AppendQuote(b, mem.name)
		b = append(b, ": "...)
		b = append(b, mem.raw...)
		if i < len(o)-1 {
			b = append(b, ',')
		}
		b = append(b, '\n')
	}
	b = append(b, strings.Repeat("  ", depth)...)
	return append(b, '}')
}

func (o jobj) index(name string) int {
	return slices.IndexFunc(o, func(m member) bool { return m.name == name })
}

// get returns the raw value at path.
func (o jobj) get(path []string) (jsontext.Value, bool) {
	i := o.index(path[0])
	if i < 0 {
		return nil, false
	}
	if len(path) == 1 {
		return o[i].raw, true
	}
	sub, err := parseObj(o[i].raw)
	if err != nil {
		return nil, false
	}
	return sub.get(path[1:])
}

// set puts val at path, creating the objects on the way; it reports whether
// anything changed. A value on the way that is not an object is an error.
func (o *jobj) set(path []string, val jsontext.Value, depth int) (bool, error) {
	i := o.index(path[0])
	if len(path) == 1 {
		switch {
		case i < 0:
			*o = append(*o, member{path[0], val})
		case bytes.Equal((*o)[i].raw, val):
			return false, nil
		default:
			(*o)[i].raw = val
		}
		return true, nil
	}
	var sub jobj
	if i >= 0 {
		var err error
		if sub, err = parseObj((*o)[i].raw); err != nil {
			return false, errCfgNotObject
		}
	}
	changed, err := sub.set(path[1:], val, depth+1)
	if err != nil || !changed {
		return false, err
	}
	raw := jsontext.Value(sub.encode(depth + 1))
	if i >= 0 {
		(*o)[i].raw = raw
	} else {
		*o = append(*o, member{path[0], raw})
	}
	return true, nil
}

// del removes the value at path, and the objects it leaves empty; it
// reports whether anything changed.
func (o *jobj) del(path []string, depth int) bool {
	i := o.index(path[0])
	if i < 0 {
		return false
	}
	if len(path) == 1 {
		*o = slices.Delete(*o, i, i+1)
		return true
	}
	sub, err := parseObj((*o)[i].raw)
	if err != nil || !sub.del(path[1:], depth+1) {
		return false
	}
	if len(sub) == 0 {
		*o = slices.Delete(*o, i, i+1)
	} else {
		(*o)[i].raw = sub.encode(depth + 1)
	}
	return true
}

const pathSep = "\x1f"

// sameJSON reports whether two JSON values are the same value: equal in
// their canonical form (RFC 8785: no insignificant whitespace, object members
// sorted, numbers and strings in one spelling). A harness that rewrites its
// own file (Claude Code rewrites ~/.claude.json), with other indentation or
// another member order, does not turn our entry into the user's.
func sameJSON(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	ca, cb := jsontext.Value(bytes.Clone(a)), jsontext.Value(bytes.Clone(b))
	if ca.Canonicalize() != nil || cb.Canonicalize() != nil {
		return bytes.Equal(a, b)
	}
	return bytes.Equal(ca, cb)
}

// mergeJSON applies want to the JSON file name: entries we wrote earlier
// that are no longer wanted go while they hold what we wrote; wanted
// entries are set unless the user's own value sits there.
func (m *configMerger) mergeJSON(root *os.Root, st *mergeState, name string, want []jsonEntry) {
	data, err := cfgRead(root, name)
	if err != nil {
		m.log.Warn("config merge: a file cannot be read", "file", name)
		return
	}
	obj, err := parseObj(data)
	if err != nil {
		m.log.Warn("config merge: a file is not valid JSON and is left alone", "file", name)
		return
	}
	mine := st.Files[name]
	if mine == nil {
		mine = map[string]string{}
	}
	wanted := make(map[string]bool, len(want))
	for _, w := range want {
		wanted[strings.Join(w.path, pathSep)] = true
	}
	changed := false
	for _, key := range slices.Sorted(maps.Keys(mine)) {
		if wanted[key] {
			continue
		}
		path := strings.Split(key, pathSep)
		if cur, ok := obj.get(path); ok && sameJSON(cur, []byte(mine[key])) {
			if obj.del(path, 0) {
				changed = true
			}
		}
		delete(mine, key)
	}
	for _, w := range want {
		key := strings.Join(w.path, pathSep)
		cur, ok := obj.get(w.path)
		switch {
		case !ok:
		case sameJSON(cur, w.val):
			continue // already there (ours, or the user wrote the same)
		case sameJSON(cur, []byte(mine[key])):
			// ours, from before: replaced below
		default:
			m.log.Warn("config merge: an entry of the user is kept", "file", name, "entry", strings.Join(w.path, "."))
			delete(mine, key)
			continue
		}
		c, err := obj.set(w.path, w.val, 0)
		if err != nil {
			m.log.Warn("config merge: an entry cannot be set in a file", "file", name, "entry", strings.Join(w.path, "."))
			continue
		}
		changed = changed || c
		mine[key] = string(w.val)
	}
	if len(mine) == 0 {
		delete(st.Files, name)
	} else {
		st.Files[name] = mine
	}
	if !changed {
		return
	}
	if data == nil && len(obj) == 0 {
		return // nothing to create
	}
	out := append(obj.encode(0), '\n')
	if err := cfgWrite(root, name, out); err != nil {
		m.log.Warn("config merge: a file was not written", "file", name, "err", err)
	}
}

// ---- TOML files ----

// tomlTop is a top-level key of a TOML file: key and the full line.
type tomlTop struct{ key, line string }

// tomlTable is a table of a TOML file. key is its dotted name ("a.b"); an
// array table ([[a]]) never conflicts with the user's.
type tomlTable struct {
	key   string
	array bool
	// name is the `name` an array table's entry has: an entry of the user's
	// with the same name in the same array wins over ours.
	name string
	body []string // the lines under the header
}

// tomlWant is what the merge wants in a TOML file.
type tomlWant struct {
	top    []tomlTop
	tables []tomlTable
	// yield lists top-level keys: when the user defines one of them, the
	// merge writes nothing of this want (the user chose their own setup).
	yield []string
}

func tkv(k, v string) string { return k + " = " + strconv.Quote(v) }

// withComputer adds the computer table when desktop is true.
func (w tomlWant) withComputer(desktop bool, t tomlTable) tomlWant {
	if desktop {
		w.tables = append(w.tables, t)
	}
	return w
}

// codexComputer is codex's [mcp_servers.computer].
func codexComputer() tomlTable {
	return tomlTable{key: "mcp_servers." + computerName, body: []string{
		tkv("command", ComputerCommand), "args = " + tomlList(ComputerArgs),
	}}
}

// vibeComputer is vibe's [[mcp_servers]] entry named computer.
func vibeComputer() tomlTable {
	return tomlTable{key: "mcp_servers", array: true, name: computerName, body: []string{
		tkv("name", computerName), tkv("transport", "stdio"),
		tkv("command", ComputerCommand), "args = " + tomlList(ComputerArgs),
	}}
}

// codexWant: when OPENAI_BASE_URL is set, point codex at it. OPENAI_API_KEY
// is read by codex itself. Codex gets OpenAI only: codex 0.178 has no chat
// wire_api ("no longer supported; set responses") and DeepSeek offers chat
// completions only.
//
// With a real key, openai_base_url (the built-in provider). With a
// placeholder (proxy mode) the built-in provider would speak the Responses
// WebSocket, which the AI proxy refuses, so codex gets a custom provider with
// supports_websockets = false: plain POST /responses over HTTPS. A
// model_provider of the user wins over all of it. A [features] table of the
// user is kept whole (the merge never edits a table the user defines).
func codexWant(e cfgEnv) tomlWant {
	var w tomlWant
	u, ok := e.baseURL("OPENAI_BASE_URL")
	if !ok {
		return w
	}
	if !strings.HasPrefix(e["OPENAI_API_KEY"], credprofiles.PlaceholderPrefix) {
		w.top = append(w.top, tomlTop{"openai_base_url", tkv("openai_base_url", u)})
		return w
	}
	w.yield = []string{"model_provider"}
	w.top = append(w.top, tomlTop{"model_provider", tkv("model_provider", codexProvider)})
	w.tables = append(w.tables,
		tomlTable{key: "model_providers." + codexProvider, body: []string{
			tkv("name", codexProvider), tkv("base_url", u),
			tkv("env_key", "OPENAI_API_KEY"), tkv("wire_api", "responses"),
			"supports_websockets = false",
		}},
		tomlTable{key: "features", body: []string{
			"responses_websockets = false", "responses_websockets_v2 = false",
		}},
	)
	return w
}

// codexProvider names the custom provider codex gets in proxy mode.
const codexProvider = "bbraft-openai"

// kimiWant: a provider that names MOONSHOT_API_KEY (api_key_env; kimi reads
// no key variable by itself) with its model, when the key is there.
func kimiWant(e cfgEnv) tomlWant {
	var w tomlWant
	if !e.has("MOONSHOT_API_KEY") {
		return w
	}
	base := "https://api.moonshot.ai/v1"
	if u, ok := e.baseURL("MOONSHOT_BASE_URL"); ok {
		base = u
	}
	w.top = append(w.top, tomlTop{"default_model", tkv("default_model", "bbraft-moonshot")})
	w.tables = append(w.tables,
		tomlTable{key: "providers.bbraft-moonshot", body: []string{
			tkv("type", "kimi"), tkv("base_url", base), tkv("api_key_env", "MOONSHOT_API_KEY"),
		}},
		tomlTable{key: "models.bbraft-moonshot", body: []string{
			tkv("provider", "bbraft-moonshot"), tkv("model", kimiMoonshotModel), "max_context_size = 262144",
		}})
	return w
}

// vibeWant: when MISTRAL_BASE_URL is set (a proxy), a provider with that
// api_base that names MISTRAL_API_KEY. Without it vibe's own provider reads
// MISTRAL_API_KEY by itself and nothing is written.
func vibeWant(e cfgEnv) tomlWant {
	var w tomlWant
	u, ok := e.baseURL("MISTRAL_BASE_URL")
	if !ok || !e.has("MISTRAL_API_KEY") {
		return w
	}
	w.top = append(w.top, tomlTop{"active_model", tkv("active_model", "bbraft-mistral")})
	w.tables = append(w.tables,
		tomlTable{key: "providers", array: true, body: []string{
			tkv("name", "bbraft-mistral"), tkv("api_base", u), tkv("api_key_env_var", "MISTRAL_API_KEY"),
			tkv("api_style", "openai"), tkv("backend", "generic"),
		}},
		tomlTable{key: "models", array: true, body: []string{
			tkv("name", vibeMistralModel), tkv("provider", "bbraft-mistral"), tkv("alias", "bbraft-mistral"),
		}})
	return w
}

const tomlKeyPat = `(?:[A-Za-z0-9_-]+|"[^"]*"|'[^']*')`

var (
	tomlKeyRe    = regexp.MustCompile(`^(` + tomlKeyPat + `(?:\s*\.\s*` + tomlKeyPat + `)*)\s*=`)
	tomlHeaderRe = regexp.MustCompile(`^(\[\[?)\s*(` + tomlKeyPat + `(?:\s*\.\s*` + tomlKeyPat + `)*)\s*\]\]?\s*(?:#.*)?$`)
)

// tomlName normalizes a dotted key: spaces and quotes dropped.
func tomlName(k string) string {
	parts := strings.Split(k, ".")
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if len(p) >= 2 && (p[0] == '"' || p[0] == '\'') {
			p = p[1 : len(p)-1]
		}
		parts[i] = p
	}
	return strings.Join(parts, ".")
}

// tomlInfo is what tomlScan found in a file.
type tomlInfo struct {
	top    map[string]bool // keys before the first table
	tables map[string]bool // [table] names
	arrays map[string]bool // [[array]] names
	// keys are the full dotted paths of every key assigned outside array
	// tables (table name and key): [a] b.c = 1 gives "a.b.c".
	keys map[string]bool
	// names are the `name` strings of the entries of each array table.
	names map[string][]string
}

// conflicts reports whether our table t cannot be written beside the user's
// text: the user defines it (a table, a key under it, or a value that it
// would extend), or, for an array entry with a name, has an entry of that
// name in the same array.
func (u tomlInfo) conflicts(t tomlTable) bool {
	if t.array {
		if t.name != "" && slices.Contains(u.names[t.key], t.name) {
			return true
		}
		// A table or a value of the same name cannot take an array entry.
		if u.tables[t.key] || u.keys[t.key] {
			return true
		}
	} else if u.tables[t.key] || u.arrays[t.key] {
		return true
	}
	for k := range u.keys {
		if strings.HasPrefix(k, t.key+".") || (!t.array && k == t.key) || strings.HasPrefix(t.key, k+".") {
			return true
		}
	}
	for a := range u.arrays {
		if strings.HasPrefix(t.key, a+".") {
			return true
		}
	}
	return false
}

// tomlScan checks that text is plausibly TOML (lines are headers, key =
// value lines, or the continuation of a multi-line value) and returns what
// it defines. It is not a full parser: it exists so that a file that is
// plainly broken is left alone.
func tomlScan(text string) (info tomlInfo, ok bool) {
	info = tomlInfo{top: map[string]bool{}, tables: map[string]bool{}, arrays: map[string]bool{},
		keys: map[string]bool{}, names: map[string][]string{}}
	top, tables := info.top, info.tables
	var multi string // the closing delimiter of a multi-line string
	depth := 0
	seenHeader := false
	cur, curArray := "", false // the table the lines belong to
	for line := range strings.Lines(text) {
		line = strings.TrimRight(line, "\r\n")
		if multi == "" && depth == 0 {
			t := strings.TrimSpace(line)
			if t == "" || t[0] == '#' {
				continue
			}
			if t[0] == '[' {
				h := tomlHeaderRe.FindStringSubmatch(t)
				if h == nil {
					return tomlInfo{}, false
				}
				seenHeader = true
				cur, curArray = tomlName(h[2]), h[1] == "[["
				if curArray {
					info.arrays[cur] = true
				} else {
					tables[cur] = true
				}
				continue
			}
			k := tomlKeyRe.FindStringSubmatch(t)
			if k == nil {
				return tomlInfo{}, false
			}
			key := tomlName(k[1])
			switch {
			case !seenHeader:
				top[key] = true
				info.keys[key] = true
			case !curArray:
				// The keys of an array entry belong to that entry: other
				// entries of the same array never conflict with them.
				info.keys[cur+"."+key] = true
			}
			line = t[len(k[0]):]
			if curArray && key == "name" {
				if v, ok := tomlString(line); ok {
					info.names[cur] = append(info.names[cur], v)
				}
			}
		}
		var good bool
		if multi, depth, good = scanTOMLValue(line, multi, depth); !good {
			return tomlInfo{}, false
		}
	}
	if multi != "" || depth != 0 {
		return tomlInfo{}, false
	}
	return info, true
}

// scanTOMLValue scans part of a value, tracking multi-line strings and
// brackets; it reports a plainly broken value.
func scanTOMLValue(s, multi string, depth int) (string, int, bool) {
	for i := 0; i < len(s); {
		if multi != "" {
			j := strings.Index(s[i:], multi)
			if j < 0 {
				return multi, depth, true
			}
			i += j + 3
			multi = ""
			continue
		}
		switch c := s[i]; c {
		case '#':
			return "", depth, depth >= 0
		case '"', '\'':
			if strings.HasPrefix(s[i:], strings.Repeat(string(c), 3)) {
				multi = strings.Repeat(string(c), 3)
				i += 3
				continue
			}
			j := i + 1
			for ; j < len(s) && s[j] != c; j++ {
				if c == '"' && s[j] == '\\' {
					j++
				}
			}
			if j >= len(s) {
				return "", depth, false
			}
			i = j + 1
		case '[', '{':
			depth++
			i++
		case ']', '}':
			depth--
			if depth < 0 {
				return "", depth, false
			}
			i++
		default:
			i++
		}
	}
	return multi, depth, true
}

var errCfgUnterminated = errors.New("a managed block has no end")

// stripBlock removes the block that starts at the line begin, with the one
// blank line that separates it from the user's text.
func stripBlock(lines []string, begin string, top bool) ([]string, error) {
	b := slices.IndexFunc(lines, func(l string) bool { return strings.TrimRight(l, "\r\n ") == begin })
	if b < 0 {
		return lines, nil
	}
	e := -1
	for i := b + 1; i < len(lines); i++ {
		if strings.TrimRight(lines[i], "\r\n ") == tomlEnd {
			e = i
			break
		}
	}
	if e < 0 {
		return nil, errCfgUnterminated
	}
	lo, hi := b, e+1
	if top {
		if hi < len(lines) && strings.TrimSpace(lines[hi]) == "" {
			hi++
		}
	} else if lo > 0 && strings.TrimSpace(lines[lo-1]) == "" {
		lo--
	}
	return slices.Concat(lines[:lo], lines[hi:]), nil
}

// mergeTOML rewrites the two managed blocks of the TOML file name: what the
// user wrote outside them is never touched, and an entry the user defines
// (the same top-level key, the same table) wins over ours.
func (m *configMerger) mergeTOML(root *os.Root, name string, want tomlWant) {
	data, err := cfgRead(root, name)
	if err != nil {
		m.log.Warn("config merge: a file cannot be read", "file", name)
		return
	}
	lines := slices.Collect(strings.SplitAfterSeq(string(data), "\n"))
	if n := len(lines); n > 0 && lines[n-1] == "" {
		lines = lines[:n-1]
	}
	lines, err1 := stripBlock(lines, tomlTopBegin, true)
	if err1 == nil {
		lines, err1 = stripBlock(lines, tomlBegin, false)
	}
	rest := strings.Join(lines, "")
	user, ok := tomlScan(rest)
	userTop := user.top
	if err1 != nil || !ok {
		m.log.Warn("config merge: a file is not valid TOML and is left alone", "file", name)
		return
	}
	for _, k := range want.yield {
		if userTop[k] {
			m.log.Warn("config merge: an entry of the user is kept", "file", name, "entry", k)
			want = tomlWant{}
		}
	}
	var topLines, tableLines []string
	for _, t := range want.top {
		if userTop[t.key] {
			m.log.Warn("config merge: an entry of the user is kept", "file", name, "entry", t.key)
			continue
		}
		topLines = append(topLines, t.line)
	}
	for _, t := range want.tables {
		if user.conflicts(t) {
			m.log.Warn("config merge: an entry of the user is kept", "file", name, "entry", t.key)
			continue
		}
		h := "[" + t.key + "]"
		if t.array {
			h = "[[" + t.key + "]]"
		}
		if len(tableLines) > 0 {
			tableLines = append(tableLines, "")
		}
		tableLines = append(tableLines, h)
		tableLines = append(tableLines, t.body...)
	}
	var out strings.Builder
	if len(topLines) > 0 {
		out.WriteString(tomlTopBegin + "\n" + strings.Join(topLines, "\n") + "\n" + tomlEnd + "\n")
		if strings.TrimSpace(rest) != "" {
			out.WriteString("\n")
		}
	}
	out.WriteString(rest)
	if len(tableLines) > 0 {
		if rest != "" && !strings.HasSuffix(rest, "\n") {
			out.WriteString("\n")
		}
		if strings.TrimSpace(rest) != "" || len(topLines) > 0 {
			out.WriteString("\n")
		}
		out.WriteString(tomlBegin + "\n" + strings.Join(tableLines, "\n") + "\n" + tomlEnd + "\n")
	}
	if out.String() == string(data) {
		return
	}
	if out.Len() == 0 {
		if err := root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			m.log.Warn("config merge: a file was not removed", "file", name)
		}
		return
	}
	if err := cfgWrite(root, name, []byte(out.String())); err != nil {
		m.log.Warn("config merge: a file was not written", "file", name, "err", err)
	}
}

// mergeConfigAll merges the files of every harness for the current
// environment (at the start of the agent server).
func (r *Runner) mergeConfigAll() {
	if env, err := r.loadEnv(); err == nil {
		r.cfg.MergeAll(env, r.denied(env))
	}
}
