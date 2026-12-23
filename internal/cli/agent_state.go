package cli

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// agentStateFile remembers, per sandbox id, the conversation `bbraft prompt`
// last used. It is per user and is the fallback outside a shell set up with
// `bbraft shell-init`; in such a shell the conversation lives in the shell's
// own state file instead (see shell_state.go) and this file is neither read nor
// written.
const agentStateFile = "agent-state.json"

// maxAgentStateBytes bounds the file when reading; real ones are tiny.
const maxAgentStateBytes = 256 << 10

// maxAgentStateEntries bounds the sandboxes remembered. When a new one does
// not fit, the others are forgotten: a lost entry only means `current` has to
// be given as an id once.
const maxAgentStateEntries = 500

// agentState is the content of agent-state.json.
type agentState struct {
	// Conversations maps a sandbox id to its remembered conversation id.
	Conversations map[string]string `json:"conversations"`
}

// loadAgentState reads the state. A missing or unreadable file is an empty
// state: it is a convenience, never a reason to fail a command.
func (a *App) loadAgentState(ctx context.Context) agentState {
	state := agentState{Conversations: map[string]string{}}
	dir, err := a.configDir()
	if err != nil || ctx.Err() != nil {
		return state
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return state
	}
	defer root.Close()
	file, err := root.Open(agentStateFile)
	if err != nil {
		return state
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxAgentStateBytes+1))
	if err != nil || len(raw) > maxAgentStateBytes {
		return state
	}
	var read agentState
	if err := json.Unmarshal(raw, &read); err != nil || read.Conversations == nil {
		return state
	}
	return read
}

// rememberedConversation returns the conversation remembered for sandbox, or
// "" when there is none.
func (a *App) rememberedConversation(ctx context.Context, sandbox string) string {
	if id := a.shellID(); id != "" {
		return a.loadShellState(ctx, id).Conversations[sandbox]
	}
	return a.loadAgentState(ctx).Conversations[sandbox]
}

// rememberConversation records conversation for sandbox, replacing any earlier
// one. The file is written atomically (temporary file, then rename) with mode
// 0600 in a directory only the user can access.
func (a *App) rememberConversation(ctx context.Context, sandbox, conversation string) error {
	if id := a.shellID(); id != "" {
		return a.updateShellState(ctx, id, func(s *shellState) {
			if _, known := s.Conversations[sandbox]; !known && len(s.Conversations) >= maxShellConversations {
				clear(s.Conversations)
			}
			if s.Conversations == nil {
				s.Conversations = map[string]string{}
			}
			s.Conversations[sandbox] = conversation
		})
	}
	dir, err := a.configDir()
	if err != nil {
		return err
	}
	state := a.loadAgentState(ctx)
	if _, known := state.Conversations[sandbox]; !known && len(state.Conversations) >= maxAgentStateEntries {
		clear(state.Conversations)
	}
	state.Conversations[sandbox] = conversation
	raw, err := json.Marshal(state)
	if err != nil {
		return errors.New("encode agent state failed")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open config directory: %w", err)
	}
	defer root.Close()
	if err := atomicWriteIn(root, agentStateFile, raw); err != nil {
		return fmt.Errorf("write agent state: %w", err)
	}
	return nil
}

// resolveConversation turns a --convo or --resume value into a conversation
// id: "current" is the one remembered for sandbox and an error when none is.
func (a *App) resolveConversation(ctx context.Context, sandbox, value string) (string, error) {
	if strings.TrimSpace(value) == "" {
		return "", &UsageError{Err: errors.New("conversation id is empty")}
	}
	if value != "current" {
		return value, nil
	}
	if id := a.rememberedConversation(ctx, sandbox); id != "" {
		return id, nil
	}
	return "", &CLIError{
		Code:    "no_current_conversation",
		Message: "no conversation is remembered for " + sandbox + ": run bbraft prompt first or give a conversation id (see bbraft conversations)",
	}
}
