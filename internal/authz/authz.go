// Package authz is the authorization route registry of the api role: one
// table says, for every route the server registers, which API-key action a
// request needs and which sandbox access level it will need.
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
// Levels are recorded but not enforced yet: today only actions are.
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

// Level is the access a route will need: to the account, or to the one
// sandbox it names (view, use or owner). It is recorded now and enforced
// once sandboxes can be shared.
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
)

// Levels returns every level.
func Levels() []Level {
	return []Level{Public, Account, SandboxView, SandboxUse, SandboxOwner, GuestOnly}
}

// Rule is what one route needs. A [Public] rule has no action; every other
// rule has exactly one action of the catalog.
type Rule struct {
	Action Action
	Level  Level
}

// Table maps an exact ServeMux pattern, as registered, to its rule.
type Table map[string]Rule

// Mux is where routes are registered. *http.ServeMux and *Recorder satisfy
// it.
type Mux interface {
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}

// Recorder registers routes on a ServeMux and keeps their patterns for
// [Check]. It is used only while the server is built, from one goroutine.
type Recorder struct {
	mux      *http.ServeMux
	patterns []string
}

// NewRecorder returns a Recorder that registers on mux.
func NewRecorder(mux *http.ServeMux) *Recorder {
	return &Recorder{mux: mux}
}

// Handle registers handler for pattern and records the pattern.
func (r *Recorder) Handle(pattern string, handler http.Handler) {
	r.mux.Handle(pattern, handler)
	r.patterns = append(r.patterns, pattern)
}

// HandleFunc registers handler for pattern and records the pattern.
func (r *Recorder) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	r.mux.HandleFunc(pattern, handler)
	r.patterns = append(r.patterns, pattern)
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
// public rule with an action, or a non-public rule without one.
func (r Rule) validate() error {
	if !slices.Contains(Levels(), r.Level) {
		return fmt.Errorf("unknown level %q", r.Level)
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
// still refused, with 403 api_key_org_forbidden, on a route that administers
// the account itself (see orgKeyRefused).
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

// orgKeyRefused reports whether an org key may not use a route with rule: the
// routes that administer the account itself (an account-level rule whose
// action is account.admin: webhooks, telemetry, data retention, git
// credentials, repositories and the keys). The routes that only read the
// account (account.read) stay open, as org discovery needs them. The set is
// derived from the table, so a new account.admin route is covered without a
// second list.
func orgKeyRefused(rule Rule) bool {
	return rule.Level == Account && rule.Action == AccountAdmin
}

// OrgForbiddenError is the 403 api_key_org_forbidden of an org key on a route
// of the account itself. Handlers that the table cannot classify (the key
// routes that only read) answer it too.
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
