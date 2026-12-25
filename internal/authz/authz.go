// Package authz is the authorization route registry of the api role: one
// table says, for every route the server registers, which API-key action a
// request needs and which sandbox access level it needs.
//
// The table is keyed by the exact [http.ServeMux] pattern as registered (for
// example "GET /api/v1/sandboxes/{sandboxId}"). Routes are registered through
// a [Recorder], and [Check] refuses a server whose registered patterns and
// table differ in either direction, so a new route cannot ship without a
// rule. [Enforce] refuses a request whose principal lacks the route's action
// with 403 api_key_action_forbidden; a registered route without a rule is
// refused the same way (deny by default), except for a principal holding
// [All].
//
// [Enforce] checks actions. [Recorder.Wrap] lets the api role put its wallet
// and sandbox access step around the handlers selected by those levels, without
// copying a route list into the handlers; [Recorder.Unwrapped] names the routes
// that escaped it, so the server can refuse to start.
package authz

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
)

// Action is one API-key action of the catalog. A key holds a set of them;
// a route needs exactly one.
type Action string

// The action catalog. network.write and billing.write unlock no route yet.
const (
	SandboxCreate    Action = "sandbox.create"
	SandboxRead      Action = "sandbox.read"
	SandboxUpdate    Action = "sandbox.update"
	SandboxStop      Action = "sandbox.stop"
	SandboxResume    Action = "sandbox.resume"
	SandboxFork      Action = "sandbox.fork"
	SandboxDelete    Action = "sandbox.delete"
	SandboxDeleteOwn Action = "sandbox.delete-own"
	AgentPrompt      Action = "agent.prompt"
	Exec             Action = "exec"
	FileRead         Action = "file.read"
	FileWrite        Action = "file.write"
	SSH              Action = "ssh"
	Desktop          Action = "desktop"
	Host             Action = "host"
	NetworkWrite     Action = "network.write"
	SnapshotRead     Action = "snapshot.read"
	SnapshotWrite    Action = "snapshot.write"
	EnvironmentRead  Action = "environment.read"
	EnvironmentWrite Action = "environment.write"
	AccountRead      Action = "account.read"
	AccountAdmin     Action = "account.admin"
	BillingWrite     Action = "billing.write"
	// All grants every action, present and future.
	All Action = auth.ActionAll
)

// Actions returns the whole catalog, [All] included, in catalog order.
func Actions() []Action {
	return []Action{
		SandboxCreate, SandboxRead, SandboxUpdate, SandboxStop, SandboxResume,
		SandboxFork, SandboxDelete, SandboxDeleteOwn, AgentPrompt, Exec,
		FileRead, FileWrite, SSH, Desktop, Host, NetworkWrite, SnapshotRead,
		SnapshotWrite, EnvironmentRead, EnvironmentWrite, AccountRead,
		AccountAdmin, BillingWrite, All,
	}
}

// Level is the access a route needs: to the account, or to the one sandbox it
// names (view, use or owner). The wrapper of [Recorder.Wrap] enforces it.
type Level string

// The levels.
const (
	// Public routes run without the bearer stack: liveness and the
	// token-authenticated upload and download receivers. Their rule has no
	// action.
	Public Level = "public"
	// Account routes act on the account (its settings, environments, saved
	// snapshots, or a new sandbox), not on one existing sandbox.
	Account Level = "account"
	// SandboxView routes read a sandbox: get, list, events, history,
	// snapshots, and stop.
	SandboxView Level = "sandbox-view"
	// SandboxUse routes work inside a sandbox: commands, files, ssh, hosted
	// and raw ports, desktop, resume and recover.
	SandboxUse Level = "sandbox-use"
	// SandboxOwner routes change what a sandbox is or lose its data: fork,
	// delete, update, erasing its memory, saving it.
	SandboxOwner Level = "sandbox-owner"
	// GuestOnly routes are reached only through guest calls, which keep
	// their own allowlist; no bearer mount reaches them.
	GuestOnly Level = "guest-only"
	// InstallAdmin routes administer the install itself. Only a key of an
	// install admin that is not limited to sandboxes or environments reaches
	// them; an org key never does.
	InstallAdmin Level = "install-admin"
)

// Levels returns every level.
func Levels() []Level {
	return []Level{Public, Account, SandboxView, SandboxUse, SandboxOwner, GuestOnly, InstallAdmin}
}

// SandboxIDSource says where a sandbox-level route names its sandbox. The zero
// value is the ordinary {sandboxId} path member.
type SandboxIDSource string

// The sandbox id sources the api access step resolves.
const (
	// SandboxIDPath is the {sandboxId} path member.
	SandboxIDPath SandboxIDSource = ""
	// SandboxIDBody is the sandboxId member of a JSON request body.
	SandboxIDBody SandboxIDSource = "body"
	// SandboxIDSnapshot is a {snapshotId} path member whose generation belongs
	// to the sandbox.
	SandboxIDSnapshot SandboxIDSource = "snapshot"
)

// Rule is what one route needs. A [Public] rule has no action; every other
// rule has exactly one action of the catalog.
type Rule struct {
	Action Action
	Level  Level
	// SandboxID locates the sandbox for a sandbox-level rule. It must be
	// [SandboxIDPath] on every other level.
	SandboxID SandboxIDSource
	// OrgKey opens an [Account] route to an org key (a key bound to one org).
	// It is off by default: an org key is refused on every Account route
	// (403 api_key_org_forbidden) unless the rule opts in, so no route can act
	// on the person's own wallet or settings with a key meant for an org.
	//
	// A route opts in only in the change that makes it use the org's wallet
	// (the wallet resolution of internal/api) or that only reads what an org
	// key may know (the person's identity, the limits of its wallet, the
	// address it calls from, its own org). [Check] refuses the field on any
	// other level: a sandbox route is reached by its sandbox's tenant, not by
	// the account.
	OrgKey bool
}

// Table maps an exact ServeMux pattern, as registered, to its rule.
type Table map[string]Rule

// Mux is where routes are registered. *http.ServeMux and *Recorder satisfy
// it.
type Mux interface {
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}

// Wrapper wraps the handler of one registered route. Pattern and rule are the
// route table entry, so a wrapper can apply a level without another route list.
type Wrapper func(pattern string, rule Rule, next http.Handler) http.Handler

// Recorder registers routes on a ServeMux and keeps their patterns for
// [Check]. It is used only while the server is built, from one goroutine.
type Recorder struct {
	mux      *http.ServeMux
	patterns []string
	table    Table
	wrapper  Wrapper
	// wrapped are the patterns whose handler went through wrapper.
	wrapped map[string]bool
}

// NewRecorder returns a Recorder that registers on mux.
func NewRecorder(mux *http.ServeMux) *Recorder {
	return &Recorder{mux: mux, wrapped: map[string]bool{}}
}

// Wrap makes subsequently registered handlers pass through wrapper with their
// route rule. Call it before registering routes; Mount stays unwrapped, as the
// routes behind it are wrapped where they are registered. Path matching still
// belongs to the ServeMux, so the wrapper sees the request's PathValue members.
func (r *Recorder) Wrap(table Table, wrapper Wrapper) {
	r.table, r.wrapper = table, wrapper
}

// Handle registers handler for pattern and records the pattern.
func (r *Recorder) Handle(pattern string, handler http.Handler) {
	if r.wrapper != nil {
		handler = r.wrapper(pattern, r.table[pattern], handler)
		r.wrapped[pattern] = true
	}
	r.mux.Handle(pattern, handler)
	r.patterns = append(r.patterns, pattern)
}

// HandleFunc registers handler for pattern and records the pattern.
func (r *Recorder) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	r.Handle(pattern, http.HandlerFunc(handler))
}

// Mount registers handler for pattern without recording it. It is only for
// a pattern whose handler hands every request to another mux whose own
// routes are recorded and enforced: the mount is not a route and has no
// rule. Anything else goes through Handle or HandleFunc.
func (r *Recorder) Mount(pattern string, handler http.Handler) {
	r.mux.Handle(pattern, handler)
}

// Patterns returns the recorded patterns, in registration order.
func (r *Recorder) Patterns() []string {
	return slices.Clone(r.patterns)
}

// Unwrapped returns the recorded patterns whose handler never went through the
// wrapper of [Recorder.Wrap], in registration order. It compares the two
// records, so a way to register that skips the wrapper shows up here.
func (r *Recorder) Unwrapped() []string {
	return slices.DeleteFunc(r.Patterns(), func(pattern string) bool { return r.wrapped[pattern] })
}

// MismatchError is the error of [Check]. It holds only route patterns and
// rule values, never request data, so it can be logged whole.
type MismatchError struct {
	// Problems are sorted, one per pattern and kind of problem.
	Problems []string
}

// Error implements error.
func (e *MismatchError) Error() string {
	return "authz: route table does not match the registered routes: " + strings.Join(e.Problems, "; ")
}

// Check compares the registered patterns with table. Its error, a
// *[MismatchError], names every registered pattern without a rule, every
// rule whose pattern is not registered (a stale entry) and every malformed
// rule, sorted. It returns nil when they match exactly.
func Check(table Table, patterns []string) error {
	var problems []string
	registered := make(map[string]bool, len(patterns))
	for _, pattern := range patterns {
		registered[pattern] = true
	}
	for pattern := range registered {
		if _, ok := table[pattern]; !ok {
			problems = append(problems, fmt.Sprintf("no rule for registered route %q", pattern))
		}
	}
	for pattern, rule := range table {
		if !registered[pattern] {
			problems = append(problems, fmt.Sprintf("rule for unregistered route %q", pattern))
		}
		if err := rule.validate(); err != nil {
			problems = append(problems, fmt.Sprintf("rule for %q: %v", pattern, err))
		}
	}
	if len(problems) == 0 {
		return nil
	}
	slices.Sort(problems)
	return &MismatchError{Problems: problems}
}

// validate reports a rule whose level or action is outside the catalog, a
// public rule with an action, a non-public rule without one, or an org-key
// opt-in on a level other than [Account].
func (r Rule) validate() error {
	if !slices.Contains(Levels(), r.Level) {
		return fmt.Errorf("unknown level %q", r.Level)
	}
	sandboxLevel := r.Level == SandboxView || r.Level == SandboxUse || r.Level == SandboxOwner
	if sandboxLevel && r.SandboxID != SandboxIDPath && r.SandboxID != SandboxIDBody && r.SandboxID != SandboxIDSnapshot {
		return fmt.Errorf("unknown sandbox id source %q", r.SandboxID)
	}
	if !sandboxLevel && r.SandboxID != SandboxIDPath {
		return errors.New("only a sandbox-level route has a sandbox id source")
	}
	if r.OrgKey && r.Level != Account {
		return fmt.Errorf("only an account-level route opts in to org keys, not level %q", r.Level)
	}
	if r.Level == Public {
		if r.Action != "" {
			return errors.New("a public route needs no action")
		}
		return nil
	}
	if !slices.Contains(Actions(), r.Action) {
		return fmt.Errorf("unknown action %q", r.Action)
	}
	return nil
}

// Enforce refuses a request whose principal may not use the route it
// matches on mux, and passes every other request to next. The route is the
// pattern mux.Handler reports; a principal holding [All] passes, as does one
// holding the rule's action. A route without a rule, or with a public rule,
// is refused unless the principal holds [All]. A request that matches no
// route passes, so that mux answers its 404 or 405.
//
// A principal bound to an org (a non-empty OrgID) that holds the action is
// still refused, with 403 api_key_org_forbidden, on an account-level route
// whose rule does not opt in to org keys, and on every [InstallAdmin] route (see
// orgKeyRefused).
//
// The refusal is 403 api_key_action_forbidden in the v1 error envelope. A
// request without an identity is 401: Enforce belongs inside the bearer
// stack, after the identity mapping.
func Enforce(mux *http.ServeMux, table Table, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, pattern := mux.Handler(r)
		if pattern == "" {
			next.ServeHTTP(w, r)
			return
		}
		identity, ok := auth.IdentityFrom(r.Context())
		if !ok {
			apierr.WriteError(w, r, apierr.New(http.StatusUnauthorized, apierr.CodeUnauthorized, "unauthorized"))
			return
		}
		if allowed(identity.Actions, table, pattern) {
			if identity.OrgID != "" && orgKeyRefused(table[pattern]) {
				apierr.WriteError(w, r, OrgForbiddenError())
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		apierr.WriteError(w, r, apierr.New(http.StatusForbidden, apierr.CodeAPIKeyActionForbidden,
			"this API key may not perform this action"))
	})
}

// orgKeyRefused reports whether an org key may not use a route with rule: every
// account-level route that does not opt in with [Rule.OrgKey]. Deny by
// default, so a new account route (webhooks, keys, AI credentials, settings
// and the rest of the account's own) is closed to org keys until its package
// makes it act for the org's wallet, and the set is derived from the table
// without a second list. An [InstallAdmin] route is always refused: an org key
// acts for an org, and administering the install is a person's.
func orgKeyRefused(rule Rule) bool {
	return rule.Level == Account && !rule.OrgKey || rule.Level == InstallAdmin
}

// OrgForbiddenError is the 403 api_key_org_forbidden of an org key on an
// account-level route that is not open to org keys. Handlers that the table
// cannot classify answer it too.
func OrgForbiddenError() *apierr.Error {
	return apierr.New(http.StatusForbidden, apierr.CodeAPIKeyOrgForbidden,
		"an organization API key cannot use the account's own settings or keys")
}

// allowed reports whether actions reach the route registered as pattern.
func allowed(actions []string, table Table, pattern string) bool {
	if slices.Contains(actions, string(All)) {
		return true
	}
	rule, ok := table[pattern]
	if !ok || rule.Action == "" {
		return false
	}
	return slices.Contains(actions, string(rule.Action))
}
