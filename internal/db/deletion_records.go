package db

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// ErrDeletionWaits means a step can't run yet because other work of the
// sandbox must end first; nothing was written.
var ErrDeletionWaits = errors.New("db: deletion step waits for other work")

// RecordCounts are the rows of a sandbox the records step removes or clears,
// one number per kind. As evidence they say how many went; read back
// afterwards ([Store.SandboxRecordsLeft]) every one must be 0.
type RecordCounts struct {
	CommandRecords  int64 `json:"commandRecords"`
	ProcessCounters int64 `json:"processCounters"`
	// The agent rows (migrations 00041-00043), erased in this order: open
	// message texts, events, commands, prompt runs, conversations and the
	// runner row with its sealed token.
	AgentTexts         int64 `json:"agentTexts"`
	AgentEvents        int64 `json:"agentEvents"`
	AgentEventClocks   int64 `json:"agentEventClocks"`
	AgentCommands      int64 `json:"agentCommands"`
	PromptRuns         int64 `json:"promptRuns"`
	AgentConversations int64 `json:"agentConversations"`
	AgentRunners       int64 `json:"agentRunners"`
	// AIPlaceholders are the rows of its AI proxy placeholders (migration
	// 00050): hashes and nonces, revoked when the delete was accepted.
	AIPlaceholders    int64 `json:"aiPlaceholders"`
	Events            int64 `json:"events"`
	WebhookDeliveries int64 `json:"webhookDeliveries"`
	ProcessSamples    int64 `json:"processSamples"`
	Setup             int64 `json:"setup"`
	// SetupRepositories are the rows of the repositories of its last start:
	// their directories, clone and script results (migration 00029).
	SetupRepositories int64 `json:"setupRepositories"`
	// TelemetryDeliveries are its events queued for the owner's telemetry
	// destination (migration 00030); each holds the sandbox's name.
	TelemetryDeliveries  int64 `json:"telemetryDeliveries"`
	HostedPorts          int64 `json:"hostedPorts"`
	RawPorts             int64 `json:"rawPorts"`
	SSHKeys              int64 `json:"sshKeys"`
	IdempotencyResponses int64 `json:"idempotencyResponses"`
	JobPayloads          int64 `json:"jobPayloads"`
	// StopErrors are stop operations whose error text (node and guest
	// messages) was cleared.
	StopErrors int64 `json:"stopErrors"`
	// Tombstone is 1 while the sandbox row still holds a name, labels,
	// variables, a subdomain or a desktop token, else 0.
	Tombstone int64 `json:"tombstone"`
}

// Zero reports whether every count is 0.
func (c RecordCounts) Zero() bool { return c == RecordCounts{} }

// EraseRecordsParams names the sandbox and its deletion.
type EraseRecordsParams struct {
	Owner       uuid.UUID
	SandboxID   string
	OperationID string
	// WebhookWait is how long after the deletion fence the step waits for
	// the sandbox's events to be fanned out to webhooks and their deliveries
	// to settle (delivered or failed). After it they go regardless: an
	// install without a webhooks role must not keep the deletion open.
	WebhookWait time.Duration
}

// recordsStepSkipKinds are the job kinds of a deleted sandbox that the records
// step neither waits for nor clears the payload of, nor counts in its proof:
// the deletion's own delete_vm (its payload names only the node, the sizes and
// the operation) and memory_drop (its payload names only the node and a memory
// id whose key the memory step erased). Neither writes a record or an event,
// and both may still run, or retry with backoff against an away node, long
// after the records are gone: the node step deletes a memory file with the VM
// anyway. One list for the wait, the clear and the recount, so they agree.
func recordsStepSkipKinds() []string {
	return kindsToStrings([]JobKind{JobDeleteVM, JobMemoryDrop})
}

// EraseSandboxRecords removes what the database keeps of a deleted sandbox
// besides its output and snapshots, in one transaction, and returns the
// counts: command records and process counters, the agent rows (open texts,
// events, commands, prompt runs, conversations, the runner row), the AI proxy
// placeholders, events and the webhook
// deliveries made of them, the last process sample, setup rows, hosted and
// raw ports, who added which SSH key; it clears idempotency responses and the payloads of the
// sandbox's finished jobs (not of the kinds of [recordsStepSkipKinds]); the
// sandbox row stays as a tombstone (id, owner, times, state) without name,
// labels, variables, subdomain or desktop token.
//
// It answers [ErrDeletionWaits] while the operation's output step is not done
// (output segments reference the command records), while a job of the
// sandbox other than those kinds is queued or running, or, within WebhookWait of
// the fence, while an event of it is not fanned out (only when the owner has
// a webhook: without one nothing would be delivered) or a delivery of one is
// pending. [ErrNotFound]: no such deleted sandbox.
func (s *Store) EraseSandboxRecords(ctx context.Context, p EraseRecordsParams) (RecordCounts, error) {
	var c RecordCounts
	err := s.runTx(ctx, "erase sandbox records", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		var webhooksPending bool
		err := tx.QueryRow(ctx, `
			SELECT deleted_at > now() - $3 * interval '1 microsecond'
			FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NOT NULL
			FOR UPDATE`, p.SandboxID, p.Owner, p.WebhookWait.Microseconds()).Scan(&webhooksPending)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("lock deleted sandbox", err)
		}
		var waits bool
		err = tx.QueryRow(ctx, `
			SELECT NOT EXISTS (SELECT 1 FROM deletion_steps
			                   WHERE operation_id = $3 AND step = 'output' AND status = 'done')
			    OR EXISTS (SELECT 1 FROM jobs WHERE sandbox_id = $1 AND owner_id = $2
			               AND state IN ('queued', 'running') AND kind <> ALL ($4::text[]))
			    OR ($5 AND (
			        (EXISTS (SELECT 1 FROM webhooks WHERE owner_id = $2)
			         AND EXISTS (SELECT 1 FROM sandbox_events WHERE sandbox_id = $1 AND webhook_fanout_at IS NULL))
			        OR EXISTS (SELECT 1 FROM webhook_deliveries d
			                   WHERE d.owner_id = $2 AND d.status = 'pending'
			                     AND d.event_id IN (SELECT id FROM sandbox_events WHERE sandbox_id = $1))))`,
			p.SandboxID, p.Owner, p.OperationID, recordsStepSkipKinds(), webhooksPending).Scan(&waits)
		if err != nil {
			return fmtError("check deletion dependencies", err)
		}
		if waits {
			return ErrDeletionWaits
		}
		del := func(label, sql string, n *int64) error {
			if sql == "" { // the telemetry deliveries: P16's own delete
				var err error
				*n, err = deleteTelemetryDeliveriesTx(ctx, tx, p.Owner, p.SandboxID)
				return err
			}
			args := []any{p.SandboxID, p.Owner}
			if strings.Contains(sql, "$3") {
				args = append(args, recordsStepSkipKinds())
			}
			tag, err := tx.Exec(ctx, sql, args...)
			if err != nil {
				return fmtError("erase "+label, err)
			}
			*n = tag.RowsAffected()
			return nil
		}
		for _, d := range []struct {
			label, sql string
			n          *int64
		}{
			{"webhook deliveries", `DELETE FROM webhook_deliveries WHERE owner_id = $2
				AND event_id IN (SELECT id FROM sandbox_events WHERE sandbox_id = $1)`, &c.WebhookDeliveries},
			{"events", `DELETE FROM sandbox_events WHERE sandbox_id = $1 AND owner_id = $2`, &c.Events},
			// After the events: a telemetry fan-out that read the sandbox as
			// live holds its events' rows locked until it commits, so the
			// statement above waits for it and this one sees what it queued.
			{"telemetry deliveries", "", &c.TelemetryDeliveries},
			{"command records", `DELETE FROM command_records WHERE sandbox_id = $1 AND owner_id = $2`, &c.CommandRecords},
			{"agent texts", `DELETE FROM agent_texts WHERE sandbox_id = $1 AND owner_id = $2`, &c.AgentTexts},
			{"agent events", `DELETE FROM agent_events WHERE sandbox_id = $1 AND owner_id = $2`, &c.AgentEvents},
			{"agent event clocks", `DELETE FROM agent_event_clocks WHERE sandbox_id = $1 AND owner_id = $2`,
				&c.AgentEventClocks},
			{"agent commands", `DELETE FROM agent_commands WHERE sandbox_id = $1 AND owner_id = $2`, &c.AgentCommands},
			{"prompt runs", `DELETE FROM prompt_runs WHERE sandbox_id = $1 AND owner_id = $2`, &c.PromptRuns},
			{"agent conversations", `DELETE FROM agent_conversations WHERE sandbox_id = $1 AND owner_id = $2`,
				&c.AgentConversations},
			{"agent runner", `DELETE FROM agent_runners WHERE sandbox_id = $1 AND owner_id = $2`, &c.AgentRunners},
			{"ai placeholders", `DELETE FROM ai_placeholders WHERE sandbox_id = $1 AND owner_id = $2`, &c.AIPlaceholders},
			{"process counters", `DELETE FROM command_process_counters WHERE sandbox_id = $1
				AND EXISTS (SELECT 1 FROM sandboxes WHERE id = $1 AND owner_id = $2)`, &c.ProcessCounters},
			{"process samples", `DELETE FROM process_samples WHERE sandbox_id = $1 AND owner_id = $2`, &c.ProcessSamples},
			{"setup repositories", `DELETE FROM sandbox_setup_repositories WHERE sandbox_id = $1 AND owner_id = $2`,
				&c.SetupRepositories},
			{"setup", `DELETE FROM sandbox_setup WHERE sandbox_id = $1 AND owner_id = $2`, &c.Setup},
			{"hosted ports", `DELETE FROM hosted_ports WHERE sandbox_id = $1 AND owner_id = $2`, &c.HostedPorts},
			// Not counted: the edge cannot reach a deleted sandbox's tickets.
			{"view open tickets", `DELETE FROM view_open_tickets WHERE sandbox_id = $1 AND owner_id = $2`, new(int64)},
			{"raw ports", `DELETE FROM raw_ports WHERE sandbox_id = $1 AND owner_id = $2`, &c.RawPorts},
			{"ssh keys", `DELETE FROM sandbox_ssh_keys WHERE sandbox_id = $1 AND owner_id = $2`, &c.SSHKeys},
			{"idempotency responses", `UPDATE idempotency_keys SET response = NULL
				WHERE owner_id = $2 AND (sandbox_id = $1 OR $1 = ANY (batch_sandbox_ids)) AND response IS NOT NULL`,
				&c.IdempotencyResponses},
			{"job payloads", `UPDATE jobs SET payload = '{}'::jsonb, updated_at = now()
				WHERE sandbox_id = $1 AND owner_id = $2 AND state IN ('done', 'failed', 'cancelled')
				  AND kind <> ALL ($3::text[]) AND payload <> '{}'::jsonb`, &c.JobPayloads},
			{"stop errors", `UPDATE stop_operations SET error = '', updated_at = now()
				WHERE sandbox_id = $1 AND owner_id = $2 AND error <> ''`, &c.StopErrors},
			{"tombstone", `UPDATE sandboxes SET name = '', labels = '{}'::jsonb, env_sealed = NULL,
				subdomain = NULL, desktop_token_sha256 = NULL, read_order = NULL, updated_at = now()
				WHERE id = $1 AND owner_id = $2
				  AND (name <> '' OR labels <> '{}'::jsonb OR env_sealed IS NOT NULL OR subdomain IS NOT NULL
				       OR desktop_token_sha256 IS NOT NULL OR read_order IS NOT NULL)`, &c.Tombstone},
		} {
			if err := del(d.label, d.sql, d.n); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return RecordCounts{}, err
	}
	return c, nil
}

// SandboxRecordsLeft counts, in one statement, what [Store.EraseSandboxRecords]
// removes and finds still there: the read back that proves the records step.
func (s *Store) SandboxRecordsLeft(ctx context.Context, owner uuid.UUID, sandboxID string) (RecordCounts, error) {
	var c RecordCounts
	err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM command_records WHERE sandbox_id = $1),
			(SELECT count(*) FROM command_process_counters WHERE sandbox_id = $1),
			(SELECT count(*) FROM agent_texts WHERE sandbox_id = $1),
			(SELECT count(*) FROM agent_events WHERE sandbox_id = $1),
			(SELECT count(*) FROM agent_event_clocks WHERE sandbox_id = $1),
			(SELECT count(*) FROM agent_commands WHERE sandbox_id = $1),
			(SELECT count(*) FROM prompt_runs WHERE sandbox_id = $1),
			(SELECT count(*) FROM agent_conversations WHERE sandbox_id = $1),
			(SELECT count(*) FROM agent_runners WHERE sandbox_id = $1),
			(SELECT count(*) FROM ai_placeholders WHERE sandbox_id = $1),
			(SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1),
			(SELECT count(*) FROM webhook_deliveries WHERE owner_id = $2
			   AND event_id IN (SELECT id FROM sandbox_events WHERE sandbox_id = $1)),
			(SELECT count(*) FROM process_samples WHERE sandbox_id = $1),
			(SELECT count(*) FROM sandbox_setup WHERE sandbox_id = $1),
			(SELECT count(*) FROM sandbox_setup_repositories WHERE sandbox_id = $1),
			(SELECT count(*) FROM telemetry_deliveries WHERE sandbox_id = $1),
			(SELECT count(*) FROM hosted_ports WHERE sandbox_id = $1),
			(SELECT count(*) FROM raw_ports WHERE sandbox_id = $1),
			(SELECT count(*) FROM sandbox_ssh_keys WHERE sandbox_id = $1),
			(SELECT count(*) FROM idempotency_keys WHERE owner_id = $2
			   AND (sandbox_id = $1 OR $1 = ANY (batch_sandbox_ids)) AND response IS NOT NULL),
			(SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND state IN ('done', 'failed', 'cancelled')
			   AND kind <> ALL ($3::text[]) AND payload <> '{}'::jsonb),
			(SELECT count(*) FROM stop_operations WHERE sandbox_id = $1 AND error <> ''),
			(SELECT count(*) FROM sandboxes WHERE id = $1
			   AND (name <> '' OR labels <> '{}'::jsonb OR env_sealed IS NOT NULL OR subdomain IS NOT NULL
			        OR desktop_token_sha256 IS NOT NULL OR read_order IS NOT NULL))`,
		sandboxID, owner, recordsStepSkipKinds()).Scan(&c.CommandRecords, &c.ProcessCounters,
		&c.AgentTexts, &c.AgentEvents, &c.AgentEventClocks, &c.AgentCommands, &c.PromptRuns, &c.AgentConversations, &c.AgentRunners,
		&c.AIPlaceholders, &c.Events, &c.WebhookDeliveries,
		&c.ProcessSamples, &c.Setup, &c.SetupRepositories, &c.TelemetryDeliveries, &c.HostedPorts, &c.RawPorts, &c.SSHKeys, &c.IdempotencyResponses, &c.JobPayloads,
		&c.StopErrors, &c.Tombstone)
	if err != nil {
		return RecordCounts{}, fmtError("count sandbox records", err)
	}
	return c, nil
}
