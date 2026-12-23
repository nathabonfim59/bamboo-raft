package api

// The scope of an API key: the preset table the catalog and the create route
// share, the TTL grammar and the subset rule that bounds what a key can hand
// out. Nothing here touches the database or logs.

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// Key lifetimes.
const (
	// DefaultAPIKeyTTL is the lifetime of a key created without ttl.
	DefaultAPIKeyTTL = 30 * 24 * time.Hour
	// MaxAPIKeyTTL is the longest lifetime a key can be created with.
	MaxAPIKeyTTL = 365 * 24 * time.Hour
	// apiKeyExpiringSoon is how close to its expiry a key is labelled
	// expiringSoon.
	apiKeyExpiringSoon = 7 * 24 * time.Hour
	// apiKeyTTLNever is the ttl that makes a key without an expiry.
	apiKeyTTLNever = "never"
)

// Catalog names shown to clients: the TTLs as the ttl member spells them.
const (
	catalogDefaultTTL = "30d"
	catalogMaxTTL     = "365d"
)

// APIKeyPresetNames lists the presets in catalog order.
func APIKeyPresetNames() []string {
	return []string{"read-only", "full-sandbox", "ci", "evals", "admin"}
}

// apiKeyPresets is the one table of presets. The catalog and the create route
// both read it; docs/api-keys.md lists the same sets. full-sandbox and ci are
// this server's reading of the preset descriptions: only read-only is fully
// spelled out.
//
// It is built by a function so that no package-level value can be changed.
func apiKeyPresets() map[string][]string {
	readOnly := []string{
		string(authz.SandboxRead), string(authz.FileRead), string(authz.SnapshotRead),
		string(authz.EnvironmentRead), string(authz.AccountRead),
	}
	fullSandbox := slices.Concat(readOnly, []string{
		string(authz.SandboxUpdate), string(authz.SandboxStop), string(authz.AgentPrompt),
		string(authz.Exec), string(authz.FileWrite), string(authz.Desktop), string(authz.Host),
		string(authz.SnapshotWrite),
	})
	ci := slices.Concat(fullSandbox, []string{
		string(authz.SandboxCreate), string(authz.SandboxResume), string(authz.SandboxFork),
		string(authz.SandboxDeleteOwn), string(authz.SSH),
	})
	evals := slices.Concat(ci, []string{string(authz.NetworkWrite)})
	return map[string][]string{
		"read-only":    readOnly,
		"full-sandbox": fullSandbox,
		"ci":           ci,
		"evals":        evals,
		"admin":        {string(authz.All)},
	}
}

// APIKeyPreset returns the actions of preset, or false for an unknown name.
func APIKeyPreset(name string) ([]string, bool) {
	actions, ok := apiKeyPresets()[name]
	return actions, ok
}

// ScopeDimension names what a scope's subset check found too wide.
type ScopeDimension string

// The dimensions of a key's scope.
const (
	// ScopeActions: an action the parent key does not hold.
	ScopeActions ScopeDimension = "actions"
	// ScopeSandboxes: a sandbox outside the parent key's sandboxes.
	ScopeSandboxes ScopeDimension = "sandboxes"
	// ScopeEnvironments: an environment outside the parent key's environments.
	ScopeEnvironments ScopeDimension = "environments"
	// ScopeExpiry: an expiry later than the parent's, or none under a parent
	// that expires.
	ScopeExpiry ScopeDimension = "expiry"
)

// KeyScope is what a key may do and until when, in the terms of the subset
// rule. A nil SandboxIDs or EnvironmentIDs is all of them; a nil ExpiresAt is
// never.
type KeyScope struct {
	Actions        []string
	SandboxIDs     []string
	EnvironmentIDs []string
	ExpiresAt      *time.Time
}

// IdentityScope is the scope of the key that authenticated a request.
func IdentityScope(identity auth.Identity) KeyScope {
	scope := KeyScope{
		Actions:        identity.Actions,
		SandboxIDs:     identity.SandboxIDs,
		EnvironmentIDs: identity.EnvironmentIDs,
	}
	if !identity.ExpiresAt.IsZero() {
		expires := identity.ExpiresAt
		scope.ExpiresAt = &expires
	}
	return scope
}

// ScopeWithin is the subset rule: it reports the first dimension in which
// child reaches further than parent, in the order actions, sandboxes,
// environments, expiry, and false when child is a subset. A parent holding the
// action "*" covers every action, and only it can hold "*" in a child. A nil
// list is all of them, so a limited parent never covers an unlimited child; a
// parent that expires never covers a child that does not.
func ScopeWithin(parent, child KeyScope) (ScopeDimension, bool) {
	if !slices.Contains(parent.Actions, string(authz.All)) {
		for _, action := range child.Actions {
			if !slices.Contains(parent.Actions, action) {
				return ScopeActions, false
			}
		}
	}
	if !listWithin(parent.SandboxIDs, child.SandboxIDs) {
		return ScopeSandboxes, false
	}
	if !listWithin(parent.EnvironmentIDs, child.EnvironmentIDs) {
		return ScopeEnvironments, false
	}
	if parent.ExpiresAt != nil && (child.ExpiresAt == nil || child.ExpiresAt.After(*parent.ExpiresAt)) {
		return ScopeExpiry, false
	}
	return "", true
}

// listWithin reports whether child's list of ids stays inside parent's. A nil
// list is every id.
func listWithin(parent, child []string) bool {
	if parent == nil {
		return true
	}
	if child == nil {
		return false
	}
	for _, id := range child {
		if !slices.Contains(parent, id) {
			return false
		}
	}
	return true
}

// errTTLSyntax is the refusal of a ttl member that is not a duration.
var errTTLSyntax = errors.New("ttl must be a number of seconds, a number with the unit d, h, m or s, or never")

// errTTLRange is the refusal of a ttl member that is zero or too long.
var errTTLRange = errors.New("ttl must be positive and at most 365d")

// ParseAPIKeyTTL reads a ttl member: "never" (a nil result), a whole number of
// seconds, or a whole number with the unit d, h, m or s. The result is the
// lifetime; it is positive and at most [MaxAPIKeyTTL].
func ParseAPIKeyTTL(text string) (*time.Duration, error) {
	if text == apiKeyTTLNever {
		return nil, nil
	}
	unit := time.Second
	digits := text
	if last, ok := strings.CutSuffix(text, "d"); ok {
		digits, unit = last, 24*time.Hour
	} else if last, ok := strings.CutSuffix(text, "h"); ok {
		digits, unit = last, time.Hour
	} else if last, ok := strings.CutSuffix(text, "m"); ok {
		digits, unit = last, time.Minute
	} else if last, ok := strings.CutSuffix(text, "s"); ok {
		digits = last
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return nil, errTTLSyntax
		}
	}
	if digits == "" {
		return nil, errTTLSyntax
	}
	n, err := strconv.ParseUint(digits, 10, 63)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return nil, errTTLRange
		}
		return nil, errTTLSyntax
	}
	// Compared in units, so that no product can overflow.
	if n == 0 || n > uint64(MaxAPIKeyTTL/unit) {
		return nil, errTTLRange
	}
	ttl := time.Duration(n) * unit
	return &ttl, nil
}
