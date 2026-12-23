package db

// Agent store, part 3: the commands the control plane delivers to the agent
// server of a sandbox (migration 00042), and the prompt runs they create.
//
// A command is a row in state pending until the dispatcher delivers it. The
// dispatcher reads [Store.PendingAgentCommands] in order, takes the runner
// from [Store.AgentRunnerForDelivery], sends the command and records the
// outcome with [Store.MarkAgentCommandDelivered], [Store.MarkAgentCommandRetry]
// or [Store.MarkAgentCommandFailed]. A prompt command keeps its text only in
// prompt_runs.prompt: the stored payload holds the rest, and the text is put
// back when the command is read for delivery. The runner token is not part of
// a command. Prompt text and steer messages are never logged.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// AgentCommandState is where a command is in its life.
type AgentCommandState string

// The command states.
const (
	// AgentCommandPending: not delivered yet.
	AgentCommandPending AgentCommandState = "pending"
	// AgentCommandDelivered: the agent server accepted it and the work is not
	// over: a prompt until its run ends.
	AgentCommandDelivered AgentCommandState = "delivered"
	// AgentCommandDone: over. An interrupt, an install or a steer is done as
	// soon as the agent server answered; a prompt when its run ended.
	AgentCommandDone AgentCommandState = "done"
	// AgentCommandFailed: it will not run: it could not be delivered, or the
	// sandbox restarted while the agent server held it.
	AgentCommandFailed AgentCommandState = "failed"
)

// AgentCommand is a command row. For a prompt read by
// [Store.PendingAgentCommands] the command holds the prompt text: never log it.
type AgentCommand struct {
	Owner     uuid.UUID
	SandboxID string
	// Command is what the agent server is sent.
	Command         agentwire.Command
	State           AgentCommandState
	Attempts        int
	NextAttemptAt   time.Time
	DeliveredBootID string
	// Answer is what the agent server answered, for a steer or an interrupt:
	// the JSON of an agentwire.SteerResult, SteerRefused or InterruptResult.
	Answer jsontext.Value
	// Error is why the command failed or the last delivery attempt failed.
	Error     string
	CreatedAt time.Time
	// Due says whether NextAttemptAt has passed, by the database's clock.
	Due bool
}

// AgentPromptRun is a prompt run without its text.
type AgentPromptRun struct {
	ID              string
	Owner           uuid.UUID
	SandboxID       string
	ConversationID  string
	Status          agentwire.PromptStatus
	Provider        agentwire.Provider
	Model           string
	ReasoningEffort string
	Speed           agentwire.Speed
	Error           string
	CreatedAt       time.Time
	StartedAt       *time.Time
	EndedAt         *time.Time
	// BootID is the agent server boot the prompt was delivered in or went
	// running in; empty until then.
	BootID string
}

// AgentPromptInput is a prompt to queue.
type AgentPromptInput struct {
	Owner     uuid.UUID
	SandboxID string
	// ConversationID continues that conversation; NewConversation starts one;
	// with neither, the sandbox's most recently prompted conversation is
	// continued, or a new one is made when it has none. Both set is
	// [ErrAgentConversation].
	ConversationID  string
	NewConversation bool
	// AllowUnknownConversation accepts a ConversationID the sandbox has no row
	// for (a copy before its first hello): the agent server checks it at
	// delivery and fails the prompt on a miss. Otherwise it is [ErrNotFound].
	AllowUnknownConversation bool
	Provider                 agentwire.Provider
	Model                    string
	ReasoningEffort          string
	Speed                    agentwire.Speed
	Prompt                   string
	// Cwd is the working directory, absolute; empty: the home directory.
	Cwd string
	// WriteEvent also writes the prompt's event (type prompt, id and task id
	// the prompt id, data {prompt, status: queued}) in the same transaction, so
	// that the events API shows the prompt before it is delivered. The agent
	// server's event of that id replaces it and keeps its place.
	WriteEvent bool
	// Now is the time the event counts as written at; zero is time.Now().
	Now time.Time
}

// AgentPromptQueued is the result of queueing a prompt.
type AgentPromptQueued struct {
	Run AgentPromptRun
	// NewConversation is true when the prompt starts a conversation the agent
	// server must make.
	NewConversation bool
	// Event is the prompt event that was written, when WriteEvent was set.
	Event *AgentEventRef
}

// agentPreview returns the first [agentwire.PreviewChars] characters of s.
func agentPreview(s string) string {
	n := 0
	for i := range s {
		if n == agentwire.PreviewChars {
			return s[:i]
		}
		n++
	}
	return s
}

// agentPromptEventMax is the size the prompt event is cut to: a margin under
// [agentwire.MaxEventBytes] for the difference between how the event was
// measured and how it is stored and read back.
const agentPromptEventMax = agentwire.MaxEventBytes - 1024

// agentPromptCutMarker ends a prompt that was cut to fit the event that shows it.
const agentPromptCutMarker = "… [prompt cut]"

// agentPromptEvent builds the prompt event of a queued prompt. A prompt of up to
// [agentwire.MaxPromptBytes] bytes can encode (JSON escapes) to more than
// [agentwire.MaxEventBytes]; the event then carries the longest start of the
// prompt, whole characters, that fits [agentPromptEventMax] with
// [agentPromptCutMarker] after it. The run keeps the prompt whole.
func agentPromptEvent(promptID, convID, prompt string) (agentwire.SandboxEvent, error) {
	build := func(p string) (agentwire.SandboxEvent, int, error) {
		data, err := jsonMarshal(map[string]string{"prompt": p, "status": string(agentwire.PromptQueued)})
		if err != nil {
			return agentwire.SandboxEvent{}, 0, err
		}
		ev := agentwire.SandboxEvent{
			ID: promptID, Type: agentwire.EventPrompt, TaskID: promptID, ConversationID: convID, Data: data,
		}
		n, err := ev.EncodedSize()
		return ev, n, err
	}
	ev, n, err := build(prompt)
	if err != nil || n <= agentPromptEventMax {
		return ev, err
	}
	// The size grows with the length kept, so the longest that fits is found by
	// halving.
	cut := func(n int) string {
		for n > 0 && !utf8.RuneStart(prompt[n]) {
			n--
		}
		return prompt[:n] + agentPromptCutMarker
	}
	lo, hi := 0, len(prompt)-1
	for lo < hi {
		mid := (lo + hi + 1) / 2
		_, size, err := build(cut(mid))
		if err != nil {
			return agentwire.SandboxEvent{}, err
		}
		if size <= agentPromptEventMax {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	ev, _, err = build(cut(lo))
	return ev, err
}

// agentErrorText makes a caller's reason fit an error column: no NUL, valid
// UTF-8, at most [agentwire.MaxErrorBytes] bytes.
func agentErrorText(s string) string {
	s = strings.ReplaceAll(s, "\x00", "")
	if len(s) > agentwire.MaxErrorBytes {
		s = s[:agentwire.MaxErrorBytes]
	}
	return strings.ToValidUTF8(s, "")
}

// agentLockRunner takes the sandbox's runner row, which the writers of agent
// state take right after the sandbox row (see [agentLockLiveSandbox]) so that
// they cannot deadlock one another. found is false when there is none.
func agentLockRunner(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (bootID string, found bool, err error) {
	err = tx.QueryRow(ctx, `
		SELECT boot_id FROM agent_runners WHERE sandbox_id = $1 AND owner_id = $2 FOR UPDATE`,
		sandboxID, owner).Scan(&bootID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmtError("lock agent runner", err)
	}
	return bootID, true, nil
}

// agentEnqueueTx writes a command row and announces it. A command with the same
// id in the sandbox is [ErrConflict]. A prompt command is stored without its
// text.
func agentEnqueueTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, cmd agentwire.Command) error {
	if cmd.Kind == agentwire.CommandPrompt && cmd.Prompt != nil {
		stripped := *cmd.Prompt
		stripped.Prompt = ""
		cmd.Prompt = &stripped
	}
	payload, err := jsonMarshal(cmd)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO agent_commands (sandbox_id, id, owner_id, kind, payload)
		VALUES ($1, $2, $3, $4, $5::jsonb)`, sandboxID, cmd.ID, owner, string(cmd.Kind), string(payload))
	if isUniqueViolation(err, "") {
		return ErrConflict
	}
	if err != nil {
		return fmtError("insert agent command", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, AgentCommandsChannel, sandboxID); err != nil {
		return fmtError("notify agent command", err)
	}
	return nil
}

// EnqueueAgentPrompt queues a prompt: the conversation it continues or starts,
// the prompt run (queued) and its command, in one transaction, and announces
// the command on [AgentCommandsChannel]. The conversation's counters rise at
// once (prompts, last prompt time, harness, model and preview). A command that
// breaks an agentwire rule fails with the *agentwire.FieldError of Validate and
// writes nothing. A sandbox that is not the owner's, or is deleted, is
// [ErrNotFound]. Admission (the sandbox's state, the provider default) is the
// caller's.
func (s *Store) EnqueueAgentPrompt(ctx context.Context, in AgentPromptInput) (AgentPromptQueued, error) {
	if in.NewConversation && in.ConversationID != "" {
		return AgentPromptQueued{}, ErrAgentConversation
	}
	var out AgentPromptQueued
	err := s.runTx(ctx, "enqueue agent prompt", func(ctx context.Context, tx pgx.Tx) error {
		out = AgentPromptQueued{}
		if err := agentLockLiveSandbox(ctx, tx, in.Owner, in.SandboxID); err != nil {
			return err
		}
		// The clock row first (see agent_event_write.go), then the rest.
		// Taken whether or not the prompt writes an event: the retention sweep
		// of tool results (agent_retention.go) checks for a queued prompt under
		// this lock, so it must not miss a run inserted beside it. The order
		// (sandbox, then clock) is the one WriteEvent always had.
		clock, err := agentClockTx(ctx, tx, in.Owner, in.SandboxID)
		if err != nil {
			return err
		}
		convID := in.ConversationID
		switch {
		case in.NewConversation:
			convID = uuid.NewV7().String()
			out.NewConversation = true
		case convID == "":
			err := tx.QueryRow(ctx, `
				SELECT id FROM agent_conversations WHERE sandbox_id = $1 AND owner_id = $2
				ORDER BY last_prompt_at DESC NULLS LAST, created_at DESC, id DESC LIMIT 1`,
				in.SandboxID, in.Owner).Scan(&convID)
			if errors.Is(err, pgx.ErrNoRows) {
				convID = uuid.NewV7().String()
				out.NewConversation = true
			} else if err != nil {
				return fmtError("choose agent conversation", err)
			}
		case !in.AllowUnknownConversation:
			ok, err := agentExists(ctx, tx,
				`SELECT 1 FROM agent_conversations WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3`,
				in.SandboxID, in.Owner, convID)
			if err != nil {
				return err
			}
			if !ok {
				return ErrNotFound
			}
		}

		promptID := uuid.NewV7().String()
		cmd := agentwire.Command{
			ID:   promptID,
			Kind: agentwire.CommandPrompt,
			Prompt: &agentwire.PromptCommand{
				ConversationID:  convID,
				NewConversation: out.NewConversation,
				Provider:        in.Provider,
				Model:           in.Model,
				ReasoningEffort: in.ReasoningEffort,
				Speed:           in.Speed,
				Prompt:          in.Prompt,
				Cwd:             in.Cwd,
			},
		}
		if err := cmd.Validate(); err != nil {
			return err
		}

		tag, err := tx.Exec(ctx, `
			INSERT INTO agent_conversations AS c (sandbox_id, id, owner_id, created_at, last_prompt_at, prompts,
				last_harness, last_model, last_prompt_preview)
			VALUES ($1, $2, $3, now(), now(), 1, $4, $5, $6)
			ON CONFLICT (sandbox_id, id) DO UPDATE SET
				prompts = c.prompts + 1, last_prompt_at = now(), last_harness = EXCLUDED.last_harness,
				last_model = COALESCE(NULLIF(EXCLUDED.last_model, ''), c.last_model),
				last_prompt_preview = EXCLUDED.last_prompt_preview
			WHERE c.owner_id = EXCLUDED.owner_id`,
			in.SandboxID, convID, in.Owner, string(in.Provider), in.Model, agentPreview(in.Prompt))
		if err != nil {
			return fmtError("write agent conversation", err)
		}
		if tag.RowsAffected() != 1 {
			return ErrNotFound
		}

		out.Run = AgentPromptRun{
			ID: promptID, Owner: in.Owner, SandboxID: in.SandboxID, ConversationID: convID,
			Status: agentwire.PromptQueued, Provider: in.Provider, Model: in.Model,
			ReasoningEffort: in.ReasoningEffort, Speed: in.Speed,
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO prompt_runs (id, owner_id, sandbox_id, conversation_id, status, prompt, provider, model,
				reasoning_effort, speed)
			VALUES ($1, $2, $3, $4, 'queued', $5, $6, $7, $8, $9)
			RETURNING created_at`,
			promptID, in.Owner, in.SandboxID, convID, in.Prompt, string(in.Provider), in.Model,
			in.ReasoningEffort, string(in.Speed)).Scan(&out.Run.CreatedAt); err != nil {
			return fmtError("insert prompt run", err)
		}
		if err := agentEnqueueTx(ctx, tx, in.Owner, in.SandboxID, cmd); err != nil {
			return err
		}
		if !in.WriteEvent {
			return nil
		}
		ev, err := agentPromptEvent(promptID, convID, in.Prompt)
		if err != nil {
			return err
		}
		if err := ev.Validate(); err != nil {
			return err
		}
		now := in.Now
		if now.IsZero() {
			now = time.Now()
		}
		ref, _, _, err := agentUpsertEventTx(ctx, tx, in.Owner, in.SandboxID, &ev, now, &clock)
		if err != nil {
			return err
		}
		out.Event = &ref
		if err := agentStreamNotifyTx(ctx, tx, in.SandboxID); err != nil {
			return err
		}
		return agentSaveClockTx(ctx, tx, in.Owner, in.SandboxID, clock)
	})
	if err != nil {
		return AgentPromptQueued{}, err
	}
	return out, nil
}

// EnqueueAgentSteer queues a message for the running turn of a conversation and
// returns the steer id (the command id). The conversation must be the owner's
// sandbox's ([ErrNotFound]); that a turn runs is the caller's check.
func (s *Store) EnqueueAgentSteer(ctx context.Context, owner uuid.UUID, sandboxID, conversationID, message string) (string, error) {
	cmd := agentwire.Command{
		ID:    uuid.NewV7().String(),
		Kind:  agentwire.CommandSteer,
		Steer: &agentwire.SteerCommand{ConversationID: conversationID, Message: message},
	}
	if err := cmd.Validate(); err != nil {
		return "", err
	}
	err := s.runTx(ctx, "enqueue agent steer", func(ctx context.Context, tx pgx.Tx) error {
		if err := agentLockLiveSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		ok, err := agentExists(ctx, tx,
			`SELECT 1 FROM agent_conversations WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3`,
			sandboxID, owner, conversationID)
		if err != nil {
			return err
		}
		if !ok {
			return ErrNotFound
		}
		return agentEnqueueTx(ctx, tx, owner, sandboxID, cmd)
	})
	if err != nil {
		return "", err
	}
	return cmd.ID, nil
}

// EnqueueAgentInterrupt queues an interrupt of one conversation, or of every
// one when conversationID is empty, and returns the command id.
func (s *Store) EnqueueAgentInterrupt(ctx context.Context, owner uuid.UUID, sandboxID, conversationID string) (string, error) {
	cmd := agentwire.Command{
		ID:        uuid.NewV7().String(),
		Kind:      agentwire.CommandInterrupt,
		Interrupt: &agentwire.InterruptCommand{ConversationID: conversationID},
	}
	if err := cmd.Validate(); err != nil {
		return "", err
	}
	err := s.runTx(ctx, "enqueue agent interrupt", func(ctx context.Context, tx pgx.Tx) error {
		if err := agentLockLiveSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if conversationID != "" {
			ok, err := agentExists(ctx, tx,
				`SELECT 1 FROM agent_conversations WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3`,
				sandboxID, owner, conversationID)
			if err != nil {
				return err
			}
			if !ok {
				return ErrNotFound
			}
		}
		return agentEnqueueTx(ctx, tx, owner, sandboxID, cmd)
	})
	if err != nil {
		return "", err
	}
	return cmd.ID, nil
}

// EnqueueAgentInstall queues the install of a harness and returns the command
// id.
func (s *Store) EnqueueAgentInstall(ctx context.Context, owner uuid.UUID, sandboxID string, provider agentwire.Provider) (string, error) {
	cmd := agentwire.Command{
		ID:      uuid.NewV7().String(),
		Kind:    agentwire.CommandInstall,
		Install: &agentwire.InstallCommand{Provider: provider},
	}
	if err := cmd.Validate(); err != nil {
		return "", err
	}
	err := s.runTx(ctx, "enqueue agent install", func(ctx context.Context, tx pgx.Tx) error {
		if err := agentLockLiveSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		return agentEnqueueTx(ctx, tx, owner, sandboxID, cmd)
	})
	if err != nil {
		return "", err
	}
	return cmd.ID, nil
}

// agentCommandCols are the columns [scanAgentCommand] reads; the last is the
// prompt text of a prompt command, NULL for the others.
const agentCommandCols = `c.owner_id, c.sandbox_id, c.payload::text, c.state, c.attempts, c.next_attempt_at,
	COALESCE(c.delivered_boot_id, ''), c.answer::text, c.error, c.created_at, c.next_attempt_at <= now(),
	r.prompt`

// agentCommandFrom is the FROM clause that goes with [agentCommandCols].
const agentCommandFrom = `FROM agent_commands c
	LEFT JOIN prompt_runs r ON c.kind = 'prompt' AND r.id = c.id AND r.sandbox_id = c.sandbox_id`

func scanAgentCommand(row scanner) (AgentCommand, error) {
	var (
		c       AgentCommand
		payload string
		state   string
		answer  *string
		prompt  *string
	)
	err := row.Scan(&c.Owner, &c.SandboxID, &payload, &state, &c.Attempts, &c.NextAttemptAt,
		&c.DeliveredBootID, &answer, &c.Error, &c.CreatedAt, &c.Due, &prompt)
	if err != nil {
		return AgentCommand{}, err
	}
	c.State = AgentCommandState(state)
	if err := json.Unmarshal([]byte(payload), &c.Command); err != nil {
		return AgentCommand{}, errors.New("db: agent command payload is malformed")
	}
	if answer != nil {
		c.Answer = jsontext.Value(*answer)
	}
	if c.Command.Kind == agentwire.CommandPrompt && c.Command.Prompt != nil && prompt != nil {
		c.Command.Prompt.Prompt = *prompt
	}
	return c, nil
}

// PendingAgentCommands returns the sandbox's commands not yet delivered, oldest
// first, at most limit (50 when limit is not positive). A command whose
// NextAttemptAt has not passed (Due false) holds back the ones after it: the
// dispatcher sends in order. A prompt command holds its text: never log it.
func (s *Store) PendingAgentCommands(ctx context.Context, owner uuid.UUID, sandboxID string, limit int) ([]AgentCommand, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+agentCommandCols+` `+agentCommandFrom+`
		WHERE c.sandbox_id = $1 AND c.owner_id = $2 AND c.state = 'pending'
		ORDER BY c.seq LIMIT $3`, sandboxID, owner, limit)
	if err != nil {
		return nil, fmtError("list pending agent commands", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentCommand, error) { return scanAgentCommand(row) })
	if err != nil {
		return nil, fmtError("read pending agent commands", err)
	}
	return out, nil
}

// AgentCommandOf returns one command of the owner's sandbox, without a prompt's
// text; [ErrNotFound] when there is none.
func (s *Store) AgentCommandOf(ctx context.Context, owner uuid.UUID, sandboxID, id string) (AgentCommand, error) {
	c, err := scanAgentCommand(s.pool.QueryRow(ctx, `
		SELECT `+agentCommandCols+` `+agentCommandFrom+`
		WHERE c.sandbox_id = $1 AND c.owner_id = $2 AND c.id = $3`, sandboxID, owner, id))
	if err != nil {
		return AgentCommand{}, errNoRows("read agent command", err)
	}
	c.Command.Prompt = stripPrompt(c.Command.Prompt)
	return c, nil
}

// stripPrompt returns a copy of p without its text, so that a read that is not
// for delivery never carries it.
func stripPrompt(p *agentwire.PromptCommand) *agentwire.PromptCommand {
	if p == nil {
		return nil
	}
	cp := *p
	cp.Prompt = ""
	return &cp
}

// AgentPendingSandbox is a sandbox with a command waiting.
type AgentPendingSandbox struct {
	Owner     uuid.UUID
	SandboxID string
	// NextAttemptAt is the earliest time a pending command of it is due.
	NextAttemptAt time.Time
}

// AgentSandboxesWithPending lists sandboxes that have a pending command,
// earliest due first, at most limit (100 when limit is not positive): the
// dispatcher's fallback to the notification.
func (s *Store) AgentSandboxesWithPending(ctx context.Context, limit int) ([]AgentPendingSandbox, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT owner_id, sandbox_id, min(next_attempt_at) AS due FROM agent_commands
		WHERE state = 'pending' GROUP BY owner_id, sandbox_id ORDER BY due, sandbox_id LIMIT $1`, limit)
	if err != nil {
		return nil, fmtError("list agent sandboxes with pending commands", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentPendingSandbox, error) {
		var p AgentPendingSandbox
		err := row.Scan(&p.Owner, &p.SandboxID, &p.NextAttemptAt)
		return p, err
	})
	if err != nil {
		return nil, fmtError("read agent sandboxes with pending commands", err)
	}
	return out, nil
}

// MarkAgentCommandDelivered records that the agent server of boot bootID
// accepted the command, with its answer (JSON, may be empty). It is
// [ErrConflict] when the command already failed or the sandbox's runner is not
// in that boot any more; nothing when it was marked before.
//
// A prompt becomes delivered, and done when its run has already ended; its run
// remembers the boot. A steer, an interrupt or an install is done at once.
//
// When the runner is in another boot, the agent server that accepted a prompt
// is gone, and its prompt is closed here instead of being left pending to go out
// a second time: the command is done when its run is no longer queued (the run
// has its own end), and otherwise failed and its run interrupted
// ([AgentErrRestarted], correctable like the runs a hello interrupts). That
// interrupted run is the change returned next to the [ErrConflict]; a steer, an
// interrupt or an install stays pending and goes to the new boot.
func (s *Store) MarkAgentCommandDelivered(ctx context.Context, owner uuid.UUID, sandboxID, id, bootID string, answer jsontext.Value) (*AgentRunChange, error) {
	var answerText *string
	if len(answer) > 0 {
		text := string(answer)
		answerText = &text
	}
	var (
		change *AgentRunChange
		stale  bool
	)
	err := s.runTx(ctx, "mark agent command delivered", func(ctx context.Context, tx pgx.Tx) error {
		change, stale = nil, false
		if err := agentLockSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		boot, found, err := agentLockRunner(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		if !found {
			return ErrConflict
		}
		var kind, state string
		err = tx.QueryRow(ctx, `
			SELECT kind, state FROM agent_commands
			WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3 FOR UPDATE`, sandboxID, owner, id).Scan(&kind, &state)
		if err != nil {
			return errNoRows("lock agent command", err)
		}
		if boot != bootID {
			stale = true
			if AgentCommandState(state) != AgentCommandPending || kind != string(agentwire.CommandPrompt) {
				return nil
			}
			change, err = agentCloseStalePromptTx(ctx, tx, owner, sandboxID, id)
			if err != nil || change == nil {
				return err
			}
			return agentSyncRunsTx(ctx, tx, owner, sandboxID, *change) // B2: state in the same transaction
		}
		switch AgentCommandState(state) {
		case AgentCommandDelivered, AgentCommandDone:
			return nil
		case AgentCommandFailed:
			stale = true
			return nil
		}
		next := AgentCommandDone
		if kind == string(agentwire.CommandPrompt) {
			next = AgentCommandDelivered
			var status string
			err := tx.QueryRow(ctx, `
				SELECT status FROM prompt_runs WHERE id = $1 AND sandbox_id = $2 AND owner_id = $3 FOR UPDATE`,
				id, sandboxID, owner).Scan(&status)
			if err != nil {
				return errNoRows("lock prompt run", err)
			}
			if agentwire.PromptStatus(status).Done() {
				next = AgentCommandDone
			} else if _, err := tx.Exec(ctx, `UPDATE prompt_runs SET boot_id = $2 WHERE id = $1`, id, bootID); err != nil {
				return fmtError("record prompt boot", err)
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE agent_commands SET state = $3, delivered_boot_id = $4, answer = $5::jsonb, held_at = NULL, held_seq = NULL, updated_at = now()
			WHERE sandbox_id = $1 AND id = $2`, sandboxID, id, string(next), bootID, answerText); err != nil {
			return fmtError("mark agent command delivered", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if stale {
		return change, ErrConflict
	}
	return nil, nil
}

// agentCloseStalePromptTx closes a pending prompt command whose delivery was
// recorded after the agent server it went to was replaced: done when its run
// is no longer queued, else failed with its run interrupted. A prompt the newer
// boot's hello holds for re-delivery is left to the hold (agent_redeliver.go).
// The caller holds the sandbox, runner and command rows.
func agentCloseStalePromptTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID, id string) (*AgentRunChange, error) {
	var held bool
	if err := tx.QueryRow(ctx, `
		SELECT held_at IS NOT NULL FROM agent_commands WHERE sandbox_id = $1 AND id = $2`,
		sandboxID, id).Scan(&held); err != nil {
		return nil, errNoRows("read agent prompt hold", err)
	}
	if held {
		return nil, nil
	}
	var status string
	err := tx.QueryRow(ctx, `
		SELECT status FROM prompt_runs WHERE id = $1 AND sandbox_id = $2 AND owner_id = $3 FOR UPDATE`,
		id, sandboxID, owner).Scan(&status)
	if err != nil {
		return nil, errNoRows("lock prompt run", err)
	}
	if st := agentwire.PromptStatus(status); st != agentwire.PromptQueued && st != agentwire.PromptSending {
		if _, err := tx.Exec(ctx, `
			UPDATE agent_commands SET state = 'done', held_at = NULL, held_seq = NULL, updated_at = now() WHERE sandbox_id = $1 AND id = $2`,
			sandboxID, id); err != nil {
			return nil, fmtError("finish agent prompt command", err)
		}
		return nil, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands SET state = 'failed', error = $3, held_at = NULL, held_seq = NULL, updated_at = now()
		WHERE sandbox_id = $1 AND id = $2`, sandboxID, id, AgentErrRestarted); err != nil {
		return nil, fmtError("fail agent prompt command", err)
	}
	changes, err := agentEndRunsTx(ctx, tx, sandboxID, agentwire.PromptInterrupted, AgentErrRestarted,
		`AND id = $4 AND owner_id = $5`, id, owner)
	if err != nil || len(changes) != 1 {
		return nil, err
	}
	var lastSeq int64
	if err := tx.QueryRow(ctx, `SELECT outbox_last_seq FROM agent_runners WHERE sandbox_id = $1`, sandboxID).Scan(&lastSeq); err != nil {
		return nil, fmtError("read agent outbox seq", err)
	}
	if err := agentMarkRestartTx(ctx, tx, sandboxID, changes, lastSeq); err != nil {
		return nil, err
	}
	return &changes[0], nil
}

// MarkAgentCommandRetry records a failed delivery attempt of a pending command:
// one more attempt, and not due before next. reason is stored (at most 8 KiB)
// and must hold no secret. [ErrConflict] when the command is not pending.
func (s *Store) MarkAgentCommandRetry(ctx context.Context, owner uuid.UUID, sandboxID, id string, next time.Time, reason string) error {
	reason = agentErrorText(reason)
	tag, err := s.pool.Exec(ctx, `
		UPDATE agent_commands SET attempts = attempts + 1, next_attempt_at = $4, error = $5, updated_at = now()
		WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3 AND state = 'pending'`,
		sandboxID, owner, id, next, reason)
	if err != nil {
		return fmtError("retry agent command", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrConflict
	}
	return nil
}

// MarkAgentCommandFailed gives a command up: it will not be delivered. A
// prompt's run fails with the same reason; the change is returned (nil for
// other kinds or when the run had ended). A command that is done or failed
// already is left as it is. reason is stored (at most 8 KiB) and must hold no
// secret.
func (s *Store) MarkAgentCommandFailed(ctx context.Context, owner uuid.UUID, sandboxID, id, reason string) (*AgentRunChange, error) {
	reason = agentErrorText(reason)
	var change *AgentRunChange
	err := s.runTx(ctx, "fail agent command", func(ctx context.Context, tx pgx.Tx) error {
		change = nil
		if err := agentLockSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if _, _, err := agentLockRunner(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var kind, state string
		err := tx.QueryRow(ctx, `
			SELECT kind, state FROM agent_commands
			WHERE sandbox_id = $1 AND owner_id = $2 AND id = $3 FOR UPDATE`, sandboxID, owner, id).Scan(&kind, &state)
		if err != nil {
			return errNoRows("lock agent command", err)
		}
		if st := AgentCommandState(state); st != AgentCommandPending && st != AgentCommandDelivered {
			return nil
		}
		if _, err := tx.Exec(ctx, `
			UPDATE agent_commands SET state = 'failed', error = $3, held_at = NULL, held_seq = NULL, updated_at = now()
			WHERE sandbox_id = $1 AND id = $2`, sandboxID, id, reason); err != nil {
			return fmtError("fail agent command", err)
		}
		if kind != string(agentwire.CommandPrompt) {
			return nil
		}
		changes, err := agentEndRunsTx(ctx, tx, sandboxID, agentwire.PromptFailed, reason,
			`AND id = $4 AND owner_id = $5`, id, owner)
		if err != nil {
			return err
		}
		if len(changes) == 1 {
			change = &changes[0]
		}
		return agentSyncRunsTx(ctx, tx, owner, sandboxID, changes...) // B2: state in the same transaction
	})
	if err != nil {
		return nil, err
	}
	return change, nil
}

// InterruptRunningAgentRuns ends the sandbox's running prompt runs as
// interrupted with reason as their error, for a disk stop, a reset, a node loss
// or a delete: the processes are gone. Queued runs stay queued: one never
// delivered goes out after the next boot, and one delivered but not yet running
// goes to the next boot after its hello (agent_redeliver.go). It returns the
// runs it ended.
func (s *Store) InterruptRunningAgentRuns(ctx context.Context, owner uuid.UUID, sandboxID, reason string) ([]AgentRunChange, error) {
	reason = agentErrorText(reason)
	var changes []AgentRunChange
	err := s.runTx(ctx, "interrupt agent runs", func(ctx context.Context, tx pgx.Tx) error {
		if err := agentLockSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if _, _, err := agentLockRunner(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var err error
		changes, err = agentEndRunsTx(ctx, tx, sandboxID, agentwire.PromptInterrupted, reason,
			`AND status = 'running' AND owner_id = $4`, owner)
		if err != nil {
			return err
		}
		// Their replies are not written on (agent_stream_orphans.go).
		if _, err := agentFinalizeStreamingTx(ctx, tx, owner, sandboxID, false, agentRunIDs(changes), time.Now()); err != nil {
			return err
		}
		return agentSyncRunsTx(ctx, tx, owner, sandboxID, changes...) // B2: state in the same transaction
	})
	if err != nil {
		return nil, err
	}
	return changes, nil
}
