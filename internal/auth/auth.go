// Package auth holds tenant identity and the credential checks of the
// control plane. Bearer API keys arrive configured raw and
// are kept only as SHA-256 digests; node tokens are configured as digests.
// All comparisons are fixed-length and constant time, and raw credentials
// never appear in errors or logs.
package auth

import (
	"context"
	"time"
)

// ActionAll is the API-key action that grants every action. Configured
// (file) keys hold it.
const ActionAll = "*"

// Identity is the authenticated tenant of a request: the principal. Owner is
// the account id that scopes every sandbox, snapshot and key row; the rest is
// the scope of the key that authenticated, loaded from its api_keys row on
// every request.
//
// The route table enforces Actions (internal/authz) and the api role's access
// step the rest: a key with SandboxIDs reaches those sandboxes only; one with
// EnvironmentIDs and no SandboxIDs reaches the sandboxes of those environments.
type Identity struct {
	// Owner is the account id the request acts for: the person, until the
	// access step puts the wallet of the route's sandbox or request here.
	Owner string
	// KeyID is the id of the api_keys row that authenticated.
	KeyID string
	// KeyPublicID is that key's public id (sak_...), safe to log.
	KeyPublicID string
	// Actions are the API-key actions the key holds, by their names in the
	// internal/authz catalog; ActionAll holds every action. Guest-call
	// identities hold none: their own allowlist decides what they reach.
	Actions []string
	// SandboxIDs are the sandboxes the key is limited to; nil is all.
	SandboxIDs []string
	// EnvironmentIDs are the environments the key is limited to; nil is
	// all.
	EnvironmentIDs []string
	// OrgID is the org an org key is bound to; empty for a personal key.
	OrgID string
	// ExpiresAt is when the key expires; zero for a key that never does.
	ExpiresAt time.Time
}

type identityKey struct{}

// WithIdentity returns a context carrying id.
func WithIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, id)
}

// IdentityFrom returns the identity Middleware stored, or false.
func IdentityFrom(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityKey{}).(Identity)
	return id, ok
}
