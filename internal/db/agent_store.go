package db

// Agent store, part 1: the runner row of a sandbox (migration 00042), its
// sealed bearer token, and the hello of the agent server that runs inside the
// sandbox. Part 2 applies event batches (agent_apply.go), part 3 holds the
// commands (agent_commands.go) and part 4 the reads (agent_read.go).
//
// The agent server runs in the sandbox, where any process can reach the guest
// socket, so everything it states is checked here again and nothing it says
// becomes anything but display data. The runner token never leaves this file's
// [Store.AgentRunnerForDelivery]: it is stored sealed and is never logged,
// printed or part of an error. Prompt text is never logged either.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// AgentCommandsChannel is the NOTIFY channel that announces a new command for a
// sandbox's agent server; the payload is the sandbox id. The dispatcher also
// polls, so a lost notification only delays a command.
const AgentCommandsChannel = "bbraft_agent_commands"

// Error texts the store writes into runs and commands it ends itself.
const (
	// AgentErrRestarted is the error of a run or command that was in the agent
	// server when its sandbox started again.
	AgentErrRestarted = "sandbox restarted"
)

// Errors of the agent store, besides [ErrNotFound] and [ErrConflict].
var (
	// ErrAgentStaleBoot means an events batch names a boot id that is not the
	// one of the sandbox's last hello. The handler answers 409; the agent
	// server then says hello again.
	ErrAgentStaleBoot = errors.New("db: agent boot id is not the current one")

	// ErrAgentNoRunner means the sandbox's agent server has not said hello yet.
	// The handler answers like for [ErrAgentStaleBoot].
	ErrAgentNoRunner = errors.New("db: agent server has not said hello")

	// ErrAgentTokenUnusable means a runner's sealed token does not open (another
	// install key, a row copied to another sandbox, a damaged value). The agent
	// server's next hello replaces it.
	ErrAgentTokenUnusable = errors.New("db: agent runner token unusable")

	// ErrAgentConversation means a prompt names both a new conversation and an
	// existing one.
	ErrAgentConversation = errors.New("db: invalid conversation choice")
)

// pgForeignKeyViolation is the SQLSTATE of a foreign key violation.
const pgForeignKeyViolation = "23503"

// agentPGCode returns the SQLSTATE of err, or "" when it is not a database
// error.
func agentPGCode(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code
	}
	return ""
}

// agentTokenAAD binds a sealed runner token to its owner, sandbox and field,
// so a row copied to another sandbox does not open.
func agentTokenAAD(owner uuid.UUID, sandboxID string) []byte {
	return aad(owner, sandboxID, "agent_runner_token")
}

// AgentRunChange is a prompt run that moved to another status because of an
// apply, so that the caller can announce it and set the sandbox's state.
type AgentRunChange struct {
	PromptID       string
	ConversationID string
	From           agentwire.PromptStatus
	To             agentwire.PromptStatus
}

// Started reports whether the change starts a run.
func (c AgentRunChange) Started() bool { return c.To == agentwire.PromptRunning }

// Ended reports whether the change ends a run.
func (c AgentRunChange) Ended() bool { return c.To.Done() }

// AgentRunner is a sandbox's runner row without its token.
type AgentRunner struct {
	Owner     uuid.UUID
	SandboxID string
	// BootID is the boot id of the agent server's last hello.
	BootID  string
	Version string
	Port    int
	// AckedSeq is the highest outbox seq applied.
	AckedSeq uint64
	// Harnesses is what the last hello said about the harnesses.
	Harnesses []agentwire.HarnessState
	HelloAt   time.Time
}

// AgentRunnerAccess is what the dispatcher needs to deliver a command: where
// the agent server is and its token. It prints and logs without the token.
type AgentRunnerAccess struct {
	AgentRunner
	token string
}

// Token returns the runner token. The caller puts it in one Authorization
// header and never logs or stores it.
func (a AgentRunnerAccess) Token() string { return a.token }

// String implements fmt.Stringer without the token.
func (a AgentRunnerAccess) String() string {
	return fmt.Sprintf("agent runner of %s (boot %s, port %d, token redacted)", a.SandboxID, a.BootID, a.Port)
}

// GoString implements fmt.GoStringer without the token.
func (a AgentRunnerAccess) GoString() string { return a.String() }

// LogValue implements slog.LogValuer without the token.
func (a AgentRunnerAccess) LogValue() slog.Value {
	return slog.GroupValue(slog.String("sandbox", a.SandboxID), slog.String("boot", a.BootID), slog.Int("port", a.Port))
}

// AgentHelloResult is what a hello changed.
type AgentHelloResult struct {
	// AckedSeq is the highest outbox seq applied so far.
	AckedSeq uint64
	// First is true when the sandbox had no runner row before this hello.
	First bool
	// NewBoot is true when the sandbox had a runner row with another boot id.
	NewBoot bool
	// InterruptedRuns are the runs that were delivered in an earlier boot and
	// had not ended; they are now interrupted.
	InterruptedRuns []AgentRunChange
	// FailedCommands are the ids of the commands delivered in an earlier boot
	// and not done; they are now failed.
	FailedCommands []string
	// RequeuedCommands are the prompts delivered in an earlier boot whose run
	// never started: pending again, sent once the old boot's outbox is
	// applied (agent_redeliver.go).
	RequeuedCommands []string
	// CreatedConversations are the ids of the conversations this hello made.
	CreatedConversations []string
}

// agentLockLiveSandbox locks the sandbox row FOR NO KEY UPDATE and checks that
// the sandbox belongs to owner and is not deleted; anything else is
// [ErrNotFound]. Every writer of agent state takes it first, the order of the
// stored command output (command_output.go): an accepted or erased deletion
// holds the row FOR UPDATE, so once it committed no agent row can be written for
// that sandbox, and once a writer holds the row the deletion waits for it.
// After it a writer takes the runner row, then the clock row, then the rest.
func agentLockLiveSandbox(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	var one int
	err := tx.QueryRow(ctx,
		`SELECT 1 FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL FOR NO KEY UPDATE`,
		sandboxID, owner).Scan(&one)
	if err != nil {
		return errNoRows("agent sandbox", err)
	}
	return nil
}

// agentLockSandbox is [agentLockLiveSandbox] for the writers that must still
// work on a sandbox being deleted (they end or close what is left): the
// sandbox must exist and be the owner's, deleted or not.
func agentLockSandbox(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	var one int
	err := tx.QueryRow(ctx,
		`SELECT 1 FROM sandboxes WHERE id = $1 AND owner_id = $2 FOR NO KEY UPDATE`,
		sandboxID, owner).Scan(&one)
	if err != nil {
		return errNoRows("agent sandbox", err)
	}
	return nil
}

// agentSeqField refuses an outbox seq the database cannot hold (acked_seq is a
// bigint): a seq above math.MaxInt64 would make the stored seq negative and
// jam every later batch.
func agentSeqField(field string, seq uint64) error {
	if seq > math.MaxInt64 {
		return &agentwire.FieldError{Field: field, Reason: "must be at most 9223372036854775807"}
	}
	return nil
}

// ApplyAgentHello records the hello of the agent server of a sandbox, in one
// transaction. req must have passed Validate.
//
// It upserts the runner row with the token sealed. When the boot id differs
// from the one stored, a prompt delivered in an earlier boot whose run never
// started goes back to pending, held until the old boot's outbox is applied
// (agent_redeliver.go), and the steers and interrupts still pending close;
// every other command delivered in an earlier boot and not done goes failed
// and every other run delivered in an earlier boot and not ended goes
// interrupted ([AgentErrRestarted]); runs and commands never delivered stay.
// Conversations the hello lists and the sandbox has no row for are made (a copy
// of a sandbox finds its conversations this way); existing ones are left as
// they are. The stored acknowledged seq is kept: the agent server's outbox
// outlives its restarts.
//
// A run a restart interrupted is marked with the hello's outbox.lastSeq: the old
// boot's items up to it are still in the outbox and may arrive after this hello,
// and one that says how the run really ended corrects it (see ApplyAgentEvents).
// The hello stores that seq too, for a delivery of the old boot recorded late.
//
// An owner that does not own the live sandbox gets [ErrNotFound]; an outbox seq
// above math.MaxInt64 is a *agentwire.FieldError and writes nothing.
func (s *Store) ApplyAgentHello(ctx context.Context, owner uuid.UUID, sandboxID string, req *agentwire.HelloRequest, now time.Time) (AgentHelloResult, error) {
	if s.env.gcm == nil {
		return AgentHelloResult{}, errStoreNotMigrated
	}
	if err := agentSeqField("outbox.lastSeq", req.Outbox.LastSeq); err != nil {
		return AgentHelloResult{}, err
	}
	if err := agentSeqField("outbox.firstSeq", req.Outbox.FirstSeq); err != nil {
		return AgentHelloResult{}, err
	}
	sealed, err := s.env.seal([]byte(req.Token), agentTokenAAD(owner, sandboxID))
	if err != nil {
		return AgentHelloResult{}, errors.New("db: seal agent runner token failed")
	}
	harnesses := req.Harnesses
	if harnesses == nil {
		harnesses = []agentwire.HarnessState{}
	}
	harnessJSON, err := jsonMarshal(harnesses)
	if err != nil {
		return AgentHelloResult{}, err
	}

	var res AgentHelloResult
	err = s.runTx(ctx, "apply agent hello", func(ctx context.Context, tx pgx.Tx) error {
		res = AgentHelloResult{}
		if err := agentLockLiveSandbox(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var (
			prevBoot string
			acked    int64
		)
		err := tx.QueryRow(ctx, `
			SELECT boot_id, acked_seq FROM agent_runners
			WHERE sandbox_id = $1 AND owner_id = $2 FOR UPDATE`, sandboxID, owner).Scan(&prevBoot, &acked)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			res.First = true
		case err != nil:
			return fmtError("lock agent runner", err)
		default:
			res.NewBoot = prevBoot != req.BootID
		}
		res.AckedSeq = uint64(acked)

		tag, err := tx.Exec(ctx, `
			INSERT INTO agent_runners (sandbox_id, owner_id, boot_id, version, port, token_sealed,
				harnesses, hello_at, outbox_last_seq)
			VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9)
			ON CONFLICT (sandbox_id) DO UPDATE
			SET boot_id = EXCLUDED.boot_id, version = EXCLUDED.version, port = EXCLUDED.port,
			    token_sealed = EXCLUDED.token_sealed, harnesses = EXCLUDED.harnesses,
			    hello_at = EXCLUDED.hello_at, outbox_last_seq = EXCLUDED.outbox_last_seq
			WHERE agent_runners.owner_id = EXCLUDED.owner_id`,
			sandboxID, owner, req.BootID, req.Version, req.Port, sealed, string(harnessJSON), now,
			int64(req.Outbox.LastSeq))
		if err != nil {
			return fmtError("upsert agent runner", err)
		}
		if tag.RowsAffected() != 1 {
			return ErrNotFound
		}

		// B2: prompts an earlier boot took but never started go to this boot
		// once its outbox is applied; pending steers and interrupts of the
		// old boot close (agent_redeliver.go).
		if res.NewBoot {
			if res.RequeuedCommands, err = agentRequeueEarlierBootTx(ctx, tx, sandboxID, req.BootID, int64(req.Outbox.LastSeq)); err != nil {
				return err
			}
		}
		// Whatever else an earlier boot of the agent server held is gone with
		// it. A same-boot hello matches nothing here.
		failed, err := tx.Query(ctx, `
			UPDATE agent_commands SET state = 'failed', error = $3, updated_at = now()
			WHERE sandbox_id = $1 AND state = 'delivered' AND delivered_boot_id <> $2
			RETURNING id`, sandboxID, req.BootID, AgentErrRestarted)
		if err != nil {
			return fmtError("fail old-boot agent commands", err)
		}
		res.FailedCommands, err = pgx.CollectRows(failed, pgx.RowTo[string])
		if err != nil {
			return fmtError("read failed agent commands", err)
		}
		res.InterruptedRuns, err = agentEndRunsTx(ctx, tx, sandboxID, agentwire.PromptInterrupted,
			AgentErrRestarted, `AND boot_id <> '' AND boot_id <> $4`, req.BootID)
		if err != nil {
			return err
		}
		if err := agentMarkRestartTx(ctx, tx, sandboxID, res.InterruptedRuns, int64(req.Outbox.LastSeq)); err != nil {
			return err
		}
		res.CreatedConversations, err = agentInsertConversationsTx(ctx, tx, owner, sandboxID, req.Conversations)
		if err != nil {
			return err
		}
		// B2: a new start of the agent server is a new boot: nothing of the old
		// one runs, so the sandbox is ready (agent_state.go).
		if _, _, err = agentSyncSandboxTx(ctx, tx, owner, sandboxID, AgentSandboxSync{Boot: res.First || res.NewBoot}); err != nil {
			return err
		}
		// Nor does any reply of the old boot go on being written; the new boot
		// has sent nothing yet (agent_stream_orphans.go).
		finalized := 0
		if res.First || res.NewBoot {
			if finalized, err = agentFinalizeStreamingTx(ctx, tx, owner, sandboxID, true, nil, now); err != nil {
				return err
			}
		}
		if len(res.InterruptedRuns) > 0 || finalized > 0 {
			// The streams that follow those runs end with done.
			return agentStreamNotifyTx(ctx, tx, sandboxID)
		}
		return nil
	})
	if err != nil {
		return AgentHelloResult{}, err
	}
	return res, nil
}

// agentMarkRestartTx marks the runs a restart interrupted with the outbox seq up
// to which items of the old boot may still correct them.
func agentMarkRestartTx(ctx context.Context, tx pgx.Tx, sandboxID string, runs []AgentRunChange, lastSeq int64) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]string, len(runs))
	for i, c := range runs {
		ids[i] = c.PromptID
	}
	if _, err := tx.Exec(ctx, `
		UPDATE prompt_runs SET restart_seq = $3 WHERE sandbox_id = $1 AND id = ANY($2)`,
		sandboxID, ids, lastSeq); err != nil {
		return fmtError("mark restarted agent runs", err)
	}
	return nil
}

// agentActiveStatuses lists the statuses of a run that has not ended.
const agentActiveStatuses = `('sending', 'queued', 'running')`

// agentEndRunsTx moves the active runs of a sandbox that match extra to the end
// status to, with errText as their error when it is not empty, and marks their
// commands done. extra is a fixed SQL condition that starts with AND and may
// use the parameters from $4 on, given in args; $1 is the sandbox, $2 the end
// status and $3 the error text. It returns what changed.
func agentEndRunsTx(ctx context.Context, tx pgx.Tx, sandboxID string, to agentwire.PromptStatus, errText, extra string, args ...any) ([]AgentRunChange, error) {
	query := `
		WITH old AS (
			SELECT id, status FROM prompt_runs
			WHERE sandbox_id = $1 AND status IN ` + agentActiveStatuses + ` ` + extra + `
			ORDER BY created_at, id FOR UPDATE)
		UPDATE prompt_runs r
		SET status = $2, error = CASE WHEN $3 = '' THEN r.error ELSE $3 END, ended_at = now()
		FROM old WHERE r.id = old.id
		RETURNING r.id, r.conversation_id, old.status`
	rows, err := tx.Query(ctx, query, append([]any{sandboxID, string(to), errText}, args...)...)
	if err != nil {
		return nil, fmtError("end agent runs", err)
	}
	changes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (AgentRunChange, error) {
		c := AgentRunChange{To: to}
		var from string
		err := row.Scan(&c.PromptID, &c.ConversationID, &from)
		c.From = agentwire.PromptStatus(from)
		return c, err
	})
	if err != nil {
		return nil, fmtError("read ended agent runs", err)
	}
	if len(changes) == 0 {
		return nil, nil
	}
	ids := make([]string, len(changes))
	for i, c := range changes {
		ids[i] = c.PromptID
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands SET state = 'done', held_at = NULL, held_seq = NULL, updated_at = now()
		WHERE sandbox_id = $1 AND id = ANY($2) AND kind = 'prompt' AND state IN ('pending', 'delivered')`,
		sandboxID, ids); err != nil {
		return nil, fmtError("finish agent prompt commands", err)
	}
	return changes, nil
}

// agentInsertConversationsTx makes the conversations of list the sandbox has no
// row for and returns their ids.
func agentInsertConversationsTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, list []agentwire.ConversationSummary) ([]string, error) {
	if len(list) == 0 {
		return nil, nil
	}
	var (
		ids        = make([]string, len(list))
		createdAt  = make([]time.Time, len(list))
		lastPrompt = make([]*time.Time, len(list))
		prompts    = make([]int32, len(list))
		harness    = make([]string, len(list))
		model      = make([]string, len(list))
		preview    = make([]string, len(list))
	)
	for i := range list {
		c := &list[i]
		ids[i], createdAt[i], prompts[i] = c.ID, c.CreatedAt, int32(min(c.Prompts, 1<<30))
		if !c.LastPromptAt.IsZero() {
			lastPrompt[i] = &c.LastPromptAt
		}
		harness[i], model[i], preview[i] = string(c.LastHarness), c.LastModel, c.LastPromptPreview
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO agent_conversations (sandbox_id, id, owner_id, created_at, last_prompt_at, prompts,
			last_harness, last_model, last_prompt_preview)
		SELECT $1, u.id, $2, u.created_at, u.last_prompt_at, u.prompts, u.last_harness, u.last_model, u.preview
		FROM unnest($3::text[], $4::timestamptz[], $5::timestamptz[], $6::int[], $7::text[], $8::text[], $9::text[])
			AS u (id, created_at, last_prompt_at, prompts, last_harness, last_model, preview)
		ON CONFLICT (sandbox_id, id) DO NOTHING
		RETURNING id`,
		sandboxID, owner, ids, createdAt, lastPrompt, prompts, harness, model, preview)
	if err != nil {
		return nil, fmtError("insert agent conversations", err)
	}
	created, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmtError("read inserted agent conversations", err)
	}
	return created, nil
}

// AgentRunnerOf returns the owner's runner row of a sandbox without its token;
// false when the agent server has not said hello.
func (s *Store) AgentRunnerOf(ctx context.Context, owner uuid.UUID, sandboxID string) (AgentRunner, bool, error) {
	r, _, err := s.agentRunner(ctx, s.pool, owner, sandboxID, false)
	if errors.Is(err, ErrNotFound) {
		return AgentRunner{}, false, nil
	}
	if err != nil {
		return AgentRunner{}, false, err
	}
	return r, true, nil
}

// AgentRunnerForDelivery returns where the agent server of a sandbox listens
// and the token its commands carry: the only method that opens the token, for
// the dispatcher. [ErrNotFound] when the agent server has not said hello;
// [ErrAgentTokenUnusable] when the sealed token does not open.
func (s *Store) AgentRunnerForDelivery(ctx context.Context, owner uuid.UUID, sandboxID string) (AgentRunnerAccess, error) {
	if s.env.gcm == nil {
		return AgentRunnerAccess{}, errStoreNotMigrated
	}
	r, sealed, err := s.agentRunner(ctx, s.pool, owner, sandboxID, true)
	if err != nil {
		return AgentRunnerAccess{}, err
	}
	plain, err := s.env.open(sealed, agentTokenAAD(owner, sandboxID))
	if err != nil {
		return AgentRunnerAccess{}, fmt.Errorf("%w: the runner of %s does not open", ErrAgentTokenUnusable, sandboxID)
	}
	defer clear(plain)
	return AgentRunnerAccess{AgentRunner: r, token: string(plain)}, nil
}

// agentRunner reads a runner row; the sealed token is returned only when
// withToken is set.
func (s *Store) agentRunner(ctx context.Context, q rowQuerier, owner uuid.UUID, sandboxID string, withToken bool) (AgentRunner, []byte, error) {
	var (
		r         = AgentRunner{Owner: owner, SandboxID: sandboxID}
		acked     int64
		sealed    []byte
		harnesses string
	)
	err := q.QueryRow(ctx, `
		SELECT boot_id, version, port, acked_seq, harnesses::text, hello_at,
			CASE WHEN $3 THEN token_sealed END
		FROM agent_runners WHERE sandbox_id = $1 AND owner_id = $2`, sandboxID, owner, withToken).
		Scan(&r.BootID, &r.Version, &r.Port, &acked, &harnesses, &r.HelloAt, &sealed)
	if err != nil {
		return AgentRunner{}, nil, errNoRows("read agent runner", err)
	}
	r.AckedSeq = uint64(acked)
	if err := jsonUnmarshal([]byte(harnesses), &r.Harnesses); err != nil {
		return AgentRunner{}, nil, fmtError("decode agent harnesses", err)
	}
	return r, sealed, nil
}
