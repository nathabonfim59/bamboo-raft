package db

// Account agent settings (migration 00041): the provider and model a prompt
// uses when the request names none, and which models run in the fast tier.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Limits of [AgentSettings].
const (
	// MaxAgentFastModels is the most models a settings row lists in Fast.
	MaxAgentFastModels = 256
	// MaxAgentModelLen is the longest model id, in bytes.
	MaxAgentModelLen = agentwire.MaxModelLen
)

// ErrInvalidAgentSettings means [Store.PutAgentSettings] was given a provider
// that is not known, or a model id or a fast map that breaks a limit.
var ErrInvalidAgentSettings = errors.New("db: invalid agent settings")

// AgentSettings is an account's agent defaults. The zero value of a field is
// "not set": the server then falls back to its own default.
type AgentSettings struct {
	Owner uuid.UUID
	// DefaultProvider is the harness a prompt without a provider uses; empty
	// when not set.
	DefaultProvider agentwire.Provider
	// DefaultModel is the model such a prompt uses; empty: the harness's own.
	DefaultModel string
	// Fast says, per model id, whether the account wants the fast tier. A
	// model that is not listed has no choice recorded. Never nil in a value
	// read from the store.
	Fast map[string]bool
}

// agentLabelOK reports whether s is a model id the store keeps: at most
// [MaxAgentModelLen] bytes, valid UTF-8, no control character (the rule of
// agentwire's labels, which a model id is later sent as).
func agentLabelOK(s string) bool {
	return len(s) <= MaxAgentModelLen && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
}

// validate checks the limits the schema repeats.
func (a *AgentSettings) validate() error {
	if a.DefaultProvider != "" && !a.DefaultProvider.Valid() {
		return fmt.Errorf("%w: the provider is not known", ErrInvalidAgentSettings)
	}
	if !agentLabelOK(a.DefaultModel) {
		return fmt.Errorf("%w: the default model is too long, not UTF-8 or has control characters", ErrInvalidAgentSettings)
	}
	if len(a.Fast) > MaxAgentFastModels {
		return fmt.Errorf("%w: more than %d fast models", ErrInvalidAgentSettings, MaxAgentFastModels)
	}
	for model := range a.Fast {
		if model == "" || !agentLabelOK(model) {
			return fmt.Errorf("%w: a fast model id is empty, too long, not UTF-8 or has control characters", ErrInvalidAgentSettings)
		}
	}
	return nil
}

// AgentSettingsOf returns the owner's agent settings; an account that never set
// any gets the zero settings (not an error).
func (s *Store) AgentSettingsOf(ctx context.Context, owner uuid.UUID) (AgentSettings, error) {
	out := AgentSettings{Owner: owner, Fast: map[string]bool{}}
	var (
		provider string
		fast     string
	)
	err := s.pool.QueryRow(ctx, `
		SELECT default_provider, default_model, fast::text
		FROM agent_settings WHERE owner_id = $1`, owner).Scan(&provider, &out.DefaultModel, &fast)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return AgentSettings{}, fmtError("read agent settings", err)
	}
	out.DefaultProvider = agentwire.Provider(provider)
	if err := jsonUnmarshal([]byte(fast), &out.Fast); err != nil {
		return AgentSettings{}, fmtError("decode agent fast settings", err)
	}
	if out.Fast == nil {
		out.Fast = map[string]bool{}
	}
	return out, nil
}

// PutAgentSettings replaces the owner's agent settings. It is [ErrNotFound]
// for an owner that is not an account, and [ErrInvalidAgentSettings] for a
// value that breaks a limit.
func (s *Store) PutAgentSettings(ctx context.Context, in AgentSettings) error {
	if err := in.validate(); err != nil {
		return err
	}
	fast, err := jsonMarshal(in.Fast)
	if err != nil {
		return err
	}
	if len(in.Fast) == 0 {
		fast = []byte("{}")
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO agent_settings (owner_id, default_provider, default_model, fast, updated_at)
		VALUES ($1, $2, $3, $4::jsonb, now())
		ON CONFLICT (owner_id) DO UPDATE
		SET default_provider = EXCLUDED.default_provider, default_model = EXCLUDED.default_model,
		    fast = EXCLUDED.fast, updated_at = now()`,
		in.Owner, string(in.DefaultProvider), in.DefaultModel, string(fast))
	if agentPGCode(err) == pgForeignKeyViolation {
		return ErrNotFound
	}
	if err != nil {
		return fmtError("write agent settings", err)
	}
	return nil
}
