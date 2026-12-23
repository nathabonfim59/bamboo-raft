package db

// Telemetry: an account's one OTLP/HTTP destination (telemetry_targets), the
// queue of lifecycle events that go to it (telemetry_deliveries) and what the
// sender reads to build the gauges. Migration 00030.
//
// The header values are secrets. They are sealed as one blob with the install
// data key and opened in exactly one place, [Store.ClaimTelemetry], for the
// sender that holds the target's lease. Nothing here returns them to an API
// caller, and no value is in an error, a log line or a column but the blob.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"uuid"

	"github.com/jackc/pgx/v5"
)

// ErrTelemetryLeaseLost is what a write of a send's result answers when the
// target's lease is not the caller's any more (it expired and another sender
// took it, or the destination was replaced or removed): nothing was written.
var ErrTelemetryLeaseLost = errors.New("db: telemetry lease lost")

// The kinds of a destination's last error: which of the two sends failed.
const (
	TelemetryMetrics = "metrics"
	TelemetryEvents  = "events"
)

// TelemetryHeader is one header sent with every export. The value is a secret:
// every way of printing it shows the name only.
type TelemetryHeader struct {
	Name  string
	Value string
}

// String implements [fmt.Stringer] without the value.
func (h TelemetryHeader) String() string { return h.Name + ": ***" }

// GoString implements [fmt.GoStringer] without the value.
func (h TelemetryHeader) GoString() string { return "db.TelemetryHeader{" + h.Name + ": ***}" }

// LogValue implements [slog.LogValuer] without the value.
func (h TelemetryHeader) LogValue() slog.Value { return slog.StringValue(h.String()) }

// MarshalJSON refuses: the value is a secret and a copy that is not the value
// (a summary) would be stored or answered as if it were.
func (TelemetryHeader) MarshalJSON() ([]byte, error) {
	return nil, errors.New("db: a telemetry header has no JSON form")
}

// TelemetryError is the last error a destination's sends had. Message is one of
// a few fixed texts; nothing the receiver wrote is kept.
type TelemetryError struct {
	// Kind is [TelemetryMetrics] or [TelemetryEvents].
	Kind    string
	Message string
	// Status is the HTTP status, nil when there was no answer.
	Status *int
	At     time.Time
}

// TelemetryTarget is an account's destination as GET shows it: header names,
// never values.
type TelemetryTarget struct {
	Owner       uuid.UUID
	Endpoint    string
	HeaderNames []string
	Generation  int64
	CreatedAt   time.Time
	// LastExportAt is the last metrics export the receiver accepted.
	LastExportAt *time.Time
	LastError    *TelemetryError
}

const telemetryColumns = `owner_id, endpoint, header_names, generation, created_at, last_export_at,
	last_error_kind, last_error_message, last_error_status, last_error_at`

func scanTelemetryTarget(row pgx.Row) (TelemetryTarget, error) {
	var (
		t             TelemetryTarget
		kind, message *string
		status        *int
		errorAt       *time.Time
	)
	if err := row.Scan(&t.Owner, &t.Endpoint, &t.HeaderNames, &t.Generation, &t.CreatedAt, &t.LastExportAt,
		&kind, &message, &status, &errorAt); err != nil {
		return TelemetryTarget{}, err
	}
	if t.HeaderNames == nil {
		t.HeaderNames = []string{}
	}
	if kind != nil && message != nil && errorAt != nil {
		t.LastError = &TelemetryError{Kind: *kind, Message: *message, Status: status, At: *errorAt}
	}
	return t, nil
}

// Telemetry returns the account's destination, or [ErrNotFound]. The sealed
// headers are not read.
func (s *Store) Telemetry(ctx context.Context, owner uuid.UUID) (TelemetryTarget, error) {
	t, err := scanTelemetryTarget(s.pool.QueryRow(ctx,
		`SELECT `+telemetryColumns+` FROM telemetry_targets WHERE owner_id = $1`, owner))
	if errors.Is(err, pgx.ErrNoRows) {
		return TelemetryTarget{}, ErrNotFound
	}
	if err != nil {
		return TelemetryTarget{}, fmtError("read telemetry", err)
	}
	return t, nil
}

// telemetryAAD binds a sealed header blob to its account and generation.
func telemetryAAD(owner uuid.UUID, generation int64) []byte {
	return fmt.Appendf(nil, `{"field":"telemetry_headers","generation":%d,"owner":%q}`, generation, owner.String())
}

// SetTelemetry makes (endpoint, headers) the account's destination, replacing
// the one it had. The headers are sealed (an empty list stores none). A new
// generation is written, the pacing and the last error start over, and the first
// metrics export is due in a minute (the caller sends one test export now). When
// the endpoint differs from the old one the queued events are removed: they were
// made for another receiver. The same endpoint (a changed key) keeps them. The
// returned target is what GET shows.
func (s *Store) SetTelemetry(ctx context.Context, owner uuid.UUID, endpoint string, headers []TelemetryHeader) (TelemetryTarget, error) {
	if owner == uuid.Nil() {
		return TelemetryTarget{}, ErrNoOwner
	}
	if s.env.gcm == nil {
		return TelemetryTarget{}, errStoreNotMigrated
	}
	names := make([]string, 0, len(headers))
	values := make(map[string]string, len(headers))
	for _, h := range headers {
		names = append(names, h.Name)
		values[h.Name] = h.Value
	}
	slices.Sort(names)
	var out TelemetryTarget
	err := s.runTx(ctx, "set telemetry", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		// Two first PUTs of one account find no row to lock, so the row that
		// serializes them is the account's. FOR NO KEY UPDATE conflicts with
		// itself and not with the key share that every insert referring to the
		// account takes, so a PUT never holds up the creation of a sandbox.
		var locked int
		if err := tx.QueryRow(ctx, `SELECT 1 FROM accounts WHERE id = $1 FOR NO KEY UPDATE`, owner).Scan(&locked); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNoOwner
			}
			return fmtError("lock account for telemetry", err)
		}
		var (
			old        string
			generation int64
		)
		err := tx.QueryRow(ctx, `SELECT endpoint, generation FROM telemetry_targets WHERE owner_id = $1 FOR UPDATE`, owner).
			Scan(&old, &generation)
		exists := err == nil
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmtError("lock telemetry", err)
		}
		generation++
		var sealed []byte
		if len(values) > 0 {
			plain, err := jsonMarshal(values)
			if err != nil {
				return errEnvEncode
			}
			sealed, err = s.env.seal(plain, telemetryAAD(owner, generation))
			if err != nil {
				return fmt.Errorf("db: seal telemetry headers: %w", err)
			}
		}
		if exists {
			if old != endpoint {
				if _, err := tx.Exec(ctx, `DELETE FROM telemetry_deliveries WHERE owner_id = $1`, owner); err != nil {
					return fmtError("clear telemetry queue", err)
				}
			}
			_, err = tx.Exec(ctx, `
				UPDATE telemetry_targets SET
					endpoint = $2, header_names = $3, headers_sealed = $4, generation = $5, updated_at = now(),
					last_export_at = NULL, last_error_kind = NULL, last_error_message = NULL,
					last_error_status = NULL, last_error_at = NULL,
					metrics_due_at = now() + interval '60 seconds', metrics_failures = 0,
					events_next_at = now(), events_failures = 0,
					lease_owner = NULL, lease_expires_at = NULL
				WHERE owner_id = $1`, owner, endpoint, names, sealed, generation)
		} else {
			_, err = tx.Exec(ctx, `
				INSERT INTO telemetry_targets (owner_id, endpoint, header_names, headers_sealed, generation, metrics_due_at)
				VALUES ($1, $2, $3, $4, $5, now() + interval '60 seconds')`, owner, endpoint, names, sealed, generation)
		}
		if err != nil {
			return fmtError("write telemetry", err)
		}
		out, err = scanTelemetryTarget(tx.QueryRow(ctx,
			`SELECT `+telemetryColumns+` FROM telemetry_targets WHERE owner_id = $1`, owner))
		if err != nil {
			return fmtError("read telemetry", err)
		}
		return nil
	})
	if err != nil {
		return TelemetryTarget{}, err
	}
	return out, nil
}

// DeleteTelemetry removes the account's destination and, with it (the foreign key
// cascades), every queued event, in one statement. [ErrNotFound] when there is
// none. A send that is on its way cannot be recalled, and its result is fenced:
// it writes nothing.
func (s *Store) DeleteTelemetry(ctx context.Context, owner uuid.UUID) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	return s.runTx(ctx, "delete telemetry", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM telemetry_targets WHERE owner_id = $1`, owner)
		if err != nil {
			return fmtError("delete telemetry", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// DeleteTelemetryDeliveries removes the queued events of one sandbox and
// returns how many there were. It is idempotent. The deletion's records step
// runs its transaction form ([Store.EraseSandboxRecords]); the count is evidence.
func (s *Store) DeleteTelemetryDeliveries(ctx context.Context, owner uuid.UUID, sandboxID string) (int64, error) {
	var n int64
	err := s.runTx(ctx, "delete telemetry deliveries", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		n, err = deleteTelemetryDeliveriesTx(ctx, tx, owner, sandboxID)
		return err
	})
	return n, err
}

// deleteTelemetryDeliveriesTx is [Store.DeleteTelemetryDeliveries] inside a
// transaction of the caller's.
func deleteTelemetryDeliveriesTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (int64, error) {
	tag, err := tx.Exec(ctx, `DELETE FROM telemetry_deliveries WHERE owner_id = $1 AND sandbox_id = $2`, owner, sandboxID)
	if err != nil {
		return 0, fmtError("delete telemetry deliveries", err)
	}
	return tag.RowsAffected(), nil
}

// TelemetryRecord is one queued event: the OTLP log record, as JSON.
type TelemetryRecord struct {
	Type string
	JSON []byte
}

// TelemetryFanOutLimits are the bounds of the queue.
type TelemetryFanOutLimits struct {
	// MaxQueued is how many events one account may have queued; an event over
	// it is dropped and counted.
	MaxQueued int
}

// FanOutTelemetryEvents turns up to limit of the oldest sandbox events that
// telemetry has not seen into queued records, in one transaction, and marks them.
// record says what an event sends, and false for one that sends nothing. An
// account without a destination gets nothing (the mark is set all the same, so
// a destination never replays history); an event of a sandbox that is deleted
// is marked and not queued. A destination that goes away between the read and
// the insert is not an error: the insert reads it under a lock that its removal
// waits for, so it finds none and queues nothing, and the other accounts' events
// of the batch are queued.
func (s *Store) FanOutTelemetryEvents(ctx context.Context, limit int, limits TelemetryFanOutLimits,
	record func(WebhookSourceEvent) (TelemetryRecord, bool)) (FanOutResult, error) {
	var result FanOutResult
	err := s.runTx(ctx, "fan out telemetry events", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		result = FanOutResult{}
		rows, err := tx.Query(ctx, `
			SELECT e.id, e.sandbox_id, e.owner_id, e.type, e.data::text, e.created_at, s.name, s.deleted_at IS NOT NULL
			FROM sandbox_events e
			JOIN sandboxes s ON s.id = e.sandbox_id
			WHERE e.telemetry_fanout_at IS NULL
			ORDER BY e.id
			LIMIT $1
			FOR UPDATE OF e SKIP LOCKED`, limit)
		if err != nil {
			return fmtError("claim telemetry events", err)
		}
		type claimed struct {
			WebhookSourceEvent
			gone bool
		}
		events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (claimed, error) {
			var c claimed
			err := row.Scan(&c.ID, &c.SandboxID, &c.OwnerID, &c.Type, &c.Data, &c.CreatedAt, &c.SandboxName, &c.gone)
			return c, err
		})
		if err != nil {
			return fmtError("claim telemetry events", err)
		}
		if len(events) == 0 {
			return nil
		}
		owners := make([]uuid.UUID, 0, len(events))
		ids := make([]int64, 0, len(events))
		for _, e := range events {
			owners = append(owners, e.OwnerID)
			ids = append(ids, e.ID)
		}
		withTarget, err := telemetryOwnersTx(ctx, tx, owners)
		if err != nil {
			return err
		}
		for _, e := range events {
			if e.gone || !withTarget[e.OwnerID] {
				continue
			}
			rec, ok := record(e.WebhookSourceEvent)
			if !ok {
				continue
			}
			n, err := queueTelemetryTx(ctx, tx, e.WebhookSourceEvent, rec, limits.MaxQueued)
			if err != nil {
				return err
			}
			result.Deliveries += n
		}
		if _, err := tx.Exec(ctx, `UPDATE sandbox_events SET telemetry_fanout_at = now() WHERE id = ANY($1)`, ids); err != nil {
			return fmtError("mark telemetry events", err)
		}
		result.Events = len(ids)
		return nil
	})
	if err != nil {
		return FanOutResult{}, err
	}
	return result, nil
}

// telemetryOwnersTx says which of the accounts have a destination.
func telemetryOwnersTx(ctx context.Context, tx pgx.Tx, owners []uuid.UUID) (map[uuid.UUID]bool, error) {
	rows, err := tx.Query(ctx, `SELECT owner_id FROM telemetry_targets WHERE owner_id = ANY($1::uuid[])`, uuidTexts(owners))
	if err != nil {
		return nil, fmtError("read telemetry owners", err)
	}
	list, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmtError("read telemetry owners", err)
	}
	out := make(map[uuid.UUID]bool, len(list))
	for _, o := range list {
		out[o] = true
	}
	return out, nil
}

// queueTelemetryTx queues one record for the account's destination, while its
// sandbox is not deleted: the deletion's fence, read again by this statement,
// so a deletion that committed after the batch was read queues nothing. (One
// that commits later still finds the record: the records step deletes the
// sandbox's events first, which waits for this transaction's locks on them.)
// The sandbox row is read, not locked: the records step locks it before the
// events, so a lock here would invert that order. The select
// locks the destination's row FOR KEY SHARE, so a DELETE of it waits until this
// transaction ends, and one that committed before leaves nothing to select: no
// foreign key error, no failed batch. At the cap the event is dropped and counted.
func queueTelemetryTx(ctx context.Context, tx pgx.Tx, e WebhookSourceEvent, rec TelemetryRecord, maxQueued int) (int, error) {
	var queued, dropped int
	err := tx.QueryRow(ctx, `
		WITH t AS (
			SELECT owner_id FROM telemetry_targets WHERE owner_id = $1 FOR KEY SHARE
		), room AS (
			SELECT count(*) < $6 AS ok FROM (SELECT 1 FROM telemetry_deliveries WHERE owner_id = $1 LIMIT $6) q
		), ins AS (
			INSERT INTO telemetry_deliveries (owner_id, sandbox_id, event_id, event_type, record)
			SELECT t.owner_id, $2, $3, $4, $5::jsonb FROM t, room
			WHERE room.ok AND EXISTS (SELECT 1 FROM sandboxes WHERE id = $2 AND deleted_at IS NULL)
			ON CONFLICT (owner_id, event_id) DO NOTHING
			RETURNING 1
		), shed AS (
			UPDATE telemetry_targets SET events_dropped = events_dropped + 1
			WHERE owner_id = $1 AND EXISTS (SELECT 1 FROM t) AND NOT (SELECT ok FROM room)
			RETURNING 1
		)
		SELECT (SELECT count(*) FROM ins), (SELECT count(*) FROM shed)`,
		e.OwnerID, e.SandboxID, e.ID, rec.Type, string(rec.JSON), maxQueued).Scan(&queued, &dropped)
	if err != nil {
		return 0, fmtError("queue telemetry event", err)
	}
	return queued, nil
}

// TelemetryAuth holds the headers of a destination as the sender needs them. It
// prints nothing.
type TelemetryAuth struct {
	headers []TelemetryHeader
}

// String implements [fmt.Stringer] without the values.
func (a TelemetryAuth) String() string { return "telemetry headers: ***" }

// GoString implements [fmt.GoStringer] without the values.
func (a TelemetryAuth) GoString() string { return "db.TelemetryAuth{***}" }

// LogValue implements [slog.LogValuer] without the values.
func (a TelemetryAuth) LogValue() slog.Value { return slog.StringValue(a.String()) }

// MarshalJSON refuses.
func (TelemetryAuth) MarshalJSON() ([]byte, error) {
	return nil, errors.New("db: telemetry headers have no JSON form")
}

// Len is how many headers there are.
func (a TelemetryAuth) Len() int { return len(a.headers) }

// Each calls fn for every header, in name order.
func (a TelemetryAuth) Each(fn func(name, value string)) {
	for _, h := range a.headers {
		fn(h.Name, h.Value)
	}
}

// NewTelemetryAuth builds the headers of a request from a list; the PUT handler
// uses it for the test export with the values it has just received.
func NewTelemetryAuth(headers []TelemetryHeader) TelemetryAuth {
	list := slices.Clone(headers)
	slices.SortFunc(list, func(a, b TelemetryHeader) int { return strings.Compare(a.Name, b.Name) })
	return TelemetryAuth{headers: list}
}

// TelemetryClaim is a destination a sender holds the lease of, with what it
// has to send.
type TelemetryClaim struct {
	Owner      uuid.UUID
	Endpoint   string
	Generation int64
	// Headers are the opened headers; Unreadable is set instead when the blob
	// does not open (the master key was replaced): nothing may be sent then,
	// not even without headers.
	Headers    TelemetryAuth
	Unreadable bool
	// MetricsDue and EventsDue say what is due.
	MetricsDue, EventsDue bool
	MetricsFailures       int
	EventsFailures        int
	// Lease names the claiming sender.
	Lease string
}

// ClaimTelemetry leases up to limit destinations that have something due to
// lease (for the given time) and returns them with their headers opened. A
// destination another sender holds is skipped. This is the only place a
// header value is read.
func (s *Store) ClaimTelemetry(ctx context.Context, lease string, limit int, leaseFor time.Duration) ([]TelemetryClaim, error) {
	if lease == "" {
		return nil, errors.New("db: claim telemetry requires a lease owner")
	}
	rows, err := s.pool.Query(ctx, `
		WITH c AS (
			SELECT t.owner_id FROM telemetry_targets t
			WHERE (t.lease_expires_at IS NULL OR t.lease_expires_at <= now())
			  AND (t.metrics_due_at <= now()
			       OR (t.events_next_at <= now()
			           AND EXISTS (SELECT 1 FROM telemetry_deliveries d WHERE d.owner_id = t.owner_id)))
			ORDER BY LEAST(t.metrics_due_at, t.events_next_at)
			LIMIT $1
			FOR UPDATE OF t SKIP LOCKED
		)
		UPDATE telemetry_targets t SET lease_owner = $2, lease_expires_at = now() + make_interval(secs => $3)
		FROM c WHERE t.owner_id = c.owner_id
		RETURNING t.owner_id, t.endpoint, t.generation, t.headers_sealed,
			t.metrics_due_at <= now(),
			t.events_next_at <= now() AND EXISTS (SELECT 1 FROM telemetry_deliveries d WHERE d.owner_id = t.owner_id),
			t.metrics_failures, t.events_failures`,
		limit, lease, secondsOf(leaseFor))
	if err != nil {
		return nil, fmtError("claim telemetry", err)
	}
	type raw struct {
		TelemetryClaim
		sealed []byte
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (raw, error) {
		var r raw
		err := row.Scan(&r.Owner, &r.Endpoint, &r.Generation, &r.sealed, &r.MetricsDue, &r.EventsDue,
			&r.MetricsFailures, &r.EventsFailures)
		return r, err
	})
	if err != nil {
		return nil, fmtError("claim telemetry", err)
	}
	out := make([]TelemetryClaim, 0, len(list))
	for _, r := range list {
		c := r.TelemetryClaim
		c.Lease = lease
		if len(r.sealed) > 0 {
			opened, ok := s.openTelemetryHeaders(r.sealed, c.Owner, c.Generation)
			if !ok {
				c.Unreadable = true
			}
			c.Headers = opened
		}
		out = append(out, c)
	}
	return out, nil
}

// openTelemetryHeaders opens a sealed header blob. It reports false, and
// nothing about why, when it does not open.
func (s *Store) openTelemetryHeaders(sealed []byte, owner uuid.UUID, generation int64) (TelemetryAuth, bool) {
	if s.env.gcm == nil {
		return TelemetryAuth{}, false
	}
	plain, err := s.env.open(sealed, telemetryAAD(owner, generation))
	if err != nil {
		return TelemetryAuth{}, false
	}
	values := map[string]string{}
	if err := json.Unmarshal(plain, &values); err != nil {
		return TelemetryAuth{}, false
	}
	list := make([]TelemetryHeader, 0, len(values))
	for name, value := range values {
		list = append(list, TelemetryHeader{Name: name, Value: value})
	}
	return NewTelemetryAuth(list), true
}

// TelemetryEvent is one queued event the sender has loaded.
type TelemetryEvent struct {
	ID      int64
	Record  []byte
	Attempt int
}

// TelemetryQueueLimits are the bounds the sender applies to what is queued.
type TelemetryQueueLimits struct {
	// MaxAttempts is how many batches an event may be in before it is dropped.
	MaxAttempts int
	// MaxAge is how old an event may get before it is dropped.
	MaxAge time.Duration
}

// LoadTelemetryEvents reads up to limit of the claim's oldest queued events.
// Events that used their tries or are too old are first removed and counted as
// dropped. A claim whose lease is not the caller's any more reads nothing and
// answers [ErrTelemetryLeaseLost].
func (s *Store) LoadTelemetryEvents(ctx context.Context, c TelemetryClaim, limit int, lim TelemetryQueueLimits) ([]TelemetryEvent, error) {
	var out []TelemetryEvent
	err := s.runTx(ctx, "load telemetry events", func(ctx context.Context, tx pgx.Tx) error {
		if err := telemetryFenceTx(ctx, tx, c, ""); err != nil {
			return err
		}
		if err := pruneTelemetryTx(ctx, tx, c.Owner, lim); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT id, record::text, attempt FROM telemetry_deliveries
			WHERE owner_id = $1 ORDER BY id LIMIT $2`, c.Owner, limit)
		if err != nil {
			return fmtError("load telemetry events", err)
		}
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (TelemetryEvent, error) {
			var e TelemetryEvent
			var rec string
			err := row.Scan(&e.ID, &rec, &e.Attempt)
			e.Record = []byte(rec)
			return e, err
		})
		if err != nil {
			return fmtError("load telemetry events", err)
		}
		return nil
	})
	return out, err
}

// pruneTelemetryTx removes the events that are out of tries or too old, and
// counts them as dropped.
func pruneTelemetryTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, lim TelemetryQueueLimits) error {
	_, err := tx.Exec(ctx, `
		WITH gone AS (
			DELETE FROM telemetry_deliveries
			WHERE owner_id = $1 AND (attempt >= $2 OR created_at < now() - make_interval(secs => $3))
			RETURNING 1
		)
		UPDATE telemetry_targets SET events_dropped = events_dropped + (SELECT count(*) FROM gone)
		WHERE owner_id = $1 AND EXISTS (SELECT 1 FROM gone)`,
		owner, lim.MaxAttempts, secondsOf(lim.MaxAge))
	if err != nil {
		return fmtError("prune telemetry events", err)
	}
	return nil
}

// telemetryFenceTx checks, and locks, that the claim's lease is still the
// caller's. set is extra assignments for the target row (it may be empty).
func telemetryFenceTx(ctx context.Context, tx pgx.Tx, c TelemetryClaim, set string, args ...any) error {
	query := `UPDATE telemetry_targets SET lease_owner = lease_owner` + set + `
		WHERE owner_id = $1 AND generation = $2 AND lease_owner = $3`
	tag, err := tx.Exec(ctx, query, append([]any{c.Owner, c.Generation, c.Lease}, args...)...)
	if err != nil {
		return fmtError("fence telemetry", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrTelemetryLeaseLost
	}
	return nil
}

// TelemetryFailure describes a send that did not work, for the record.
type TelemetryFailure struct {
	Message string
	// Status is the HTTP status, nil when there was no answer.
	Status *int
}

// TelemetryEventsResult is what became of the events of one batch.
//
// With Failure nil the events were taken (Rejected of them were refused by the
// receiver, which only the record says): they are removed and the pacing starts
// over. With Failure set and Drop set they are removed and counted as dropped (a
// receiver that will not take them as they are). Otherwise they stay, with one
// try more, and the destination's events wait Delay; those that used their last
// try are removed and counted.
type TelemetryEventsResult struct {
	IDs      []int64
	Failure  *TelemetryFailure
	Drop     bool
	Delay    time.Duration
	Rejected int
}

// FinishTelemetryEvents applies a [TelemetryEventsResult]. The write is fenced by
// the lease: a lost one writes nothing and answers [ErrTelemetryLeaseLost].
func (s *Store) FinishTelemetryEvents(ctx context.Context, c TelemetryClaim, r TelemetryEventsResult, lim TelemetryQueueLimits) error {
	return s.runTx(ctx, "finish telemetry events", func(ctx context.Context, tx pgx.Tx) error {
		switch {
		case r.Failure == nil && r.Rejected == 0:
			if err := telemetryFenceTx(ctx, tx, c, `, events_failures = 0, events_next_at = now(),
				last_error_kind = CASE WHEN last_error_kind = 'events' THEN NULL ELSE last_error_kind END,
				last_error_message = CASE WHEN last_error_kind = 'events' THEN NULL ELSE last_error_message END,
				last_error_status = CASE WHEN last_error_kind = 'events' THEN NULL ELSE last_error_status END,
				last_error_at = CASE WHEN last_error_kind = 'events' THEN NULL ELSE last_error_at END`); err != nil {
				return err
			}
		case r.Failure == nil:
			if err := telemetryFenceTx(ctx, tx, c, `, events_failures = 0, events_next_at = now(),
				last_error_kind = 'events', last_error_message = $4, last_error_status = NULL, last_error_at = now()`,
				fmt.Sprintf("the receiver rejected %d records", r.Rejected)); err != nil {
				return err
			}
		case r.Drop:
			if err := telemetryFenceTx(ctx, tx, c, `, events_dropped = events_dropped + $4,
				events_failures = 0, events_next_at = now(),
				last_error_kind = 'events', last_error_message = $5, last_error_status = $6, last_error_at = now()`,
				len(r.IDs), r.Failure.Message, r.Failure.Status); err != nil {
				return err
			}
		default:
			if err := telemetryFenceTx(ctx, tx, c, `, events_failures = events_failures + 1,
				events_next_at = now() + make_interval(secs => $4),
				last_error_kind = 'events', last_error_message = $5, last_error_status = $6, last_error_at = now()`,
				secondsOf(r.Delay), r.Failure.Message, r.Failure.Status); err != nil {
				return err
			}
		}
		switch {
		case r.Failure == nil || r.Drop:
			if _, err := tx.Exec(ctx, `DELETE FROM telemetry_deliveries WHERE owner_id = $1 AND id = ANY($2::bigint[])`,
				c.Owner, r.IDs); err != nil {
				return fmtError("remove telemetry events", err)
			}
		default:
			if _, err := tx.Exec(ctx, `UPDATE telemetry_deliveries SET attempt = attempt + 1
				WHERE owner_id = $1 AND id = ANY($2::bigint[])`, c.Owner, r.IDs); err != nil {
				return fmtError("count telemetry tries", err)
			}
			return pruneTelemetryTx(ctx, tx, c.Owner, lim)
		}
		return nil
	})
}

// FinishTelemetryMetrics records one metrics send. With Failure nil the receiver
// took it: last_export_at is now and the failures start over. Next is when the
// next export is due, from now. Fenced by the lease.
func (s *Store) FinishTelemetryMetrics(ctx context.Context, c TelemetryClaim, failure *TelemetryFailure, next time.Duration) error {
	return s.runTx(ctx, "finish telemetry metrics", func(ctx context.Context, tx pgx.Tx) error {
		if failure == nil {
			return telemetryFenceTx(ctx, tx, c, `, last_export_at = now(), metrics_failures = 0,
				metrics_due_at = now() + make_interval(secs => $4),
				last_error_kind = CASE WHEN last_error_kind = 'metrics' THEN NULL ELSE last_error_kind END,
				last_error_message = CASE WHEN last_error_kind = 'metrics' THEN NULL ELSE last_error_message END,
				last_error_status = CASE WHEN last_error_kind = 'metrics' THEN NULL ELSE last_error_status END,
				last_error_at = CASE WHEN last_error_kind = 'metrics' THEN NULL ELSE last_error_at END`, secondsOf(next))
		}
		return telemetryFenceTx(ctx, tx, c, `, metrics_failures = metrics_failures + 1,
			metrics_due_at = now() + make_interval(secs => $4),
			last_error_kind = 'metrics', last_error_message = $5, last_error_status = $6, last_error_at = now()`,
			secondsOf(next), failure.Message, failure.Status)
	})
}

// ReleaseTelemetry gives the claim's lease back. A lease that is not the caller's
// is left alone.
func (s *Store) ReleaseTelemetry(ctx context.Context, c TelemetryClaim) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE telemetry_targets SET lease_owner = NULL, lease_expires_at = NULL
		WHERE owner_id = $1 AND generation = $2 AND lease_owner = $3`, c.Owner, c.Generation, c.Lease)
	if err != nil {
		return fmtError("release telemetry", err)
	}
	return nil
}

// RecordTelemetryTest records the test export of a PUT: the receiver's answer
// as last_export_at or as the last error, for the generation the PUT wrote (a
// PUT that came after leaves it alone).
func (s *Store) RecordTelemetryTest(ctx context.Context, owner uuid.UUID, generation int64, failure *TelemetryFailure) error {
	var err error
	if failure == nil {
		_, err = s.pool.Exec(ctx, `UPDATE telemetry_targets SET last_export_at = now()
			WHERE owner_id = $1 AND generation = $2`, owner, generation)
	} else {
		_, err = s.pool.Exec(ctx, `UPDATE telemetry_targets SET
				last_error_kind = 'metrics', last_error_message = $3, last_error_status = $4, last_error_at = now(),
				metrics_failures = 1
			WHERE owner_id = $1 AND generation = $2`, owner, generation, failure.Message, failure.Status)
	}
	if err != nil {
		return fmtError("record telemetry test", err)
	}
	return nil
}

// TelemetrySandbox is the last sample of one monitored, running sandbox.
type TelemetrySandbox struct {
	ID, Name                string
	SampledAt               time.Time
	VCPUs, Processes        int
	CPUPercent, IOPressure  float64
	MemoryUsed, MemoryTotal int64
	DiskUsed, DiskTotal     int64
}

// TelemetrySnapshot is what a metrics export is built from.
type TelemetrySnapshot struct {
	Sandboxes []TelemetrySandbox
	// Truncated is set when there were more sandboxes than the limit.
	Truncated bool
	// States counts the account's sandboxes by state.
	States map[string]int
}

// TelemetryMetrics reads the gauges of the account's sandboxes: those that are
// running, have monitoring on, are not deleted and have a sample taken at
// notBefore or later, up to limit by id. The process list of a sample (which
// holds command lines) is not read, only its count. It also counts the account's
// sandboxes by state.
func (s *Store) TelemetryMetrics(ctx context.Context, owner uuid.UUID, notBefore time.Time, limit int) (TelemetrySnapshot, error) {
	var snap TelemetrySnapshot
	rows, err := s.pool.Query(ctx, `
		SELECT s.id, coalesce(s.name, ''), p.sampled_at, p.vcpus, p.processes_total, p.cpu_percent, p.io_pressure_percent,
		       p.memory_used_bytes, p.memory_total_bytes, p.disk_used_bytes, p.disk_total_bytes
		FROM process_samples p
		JOIN sandboxes s ON s.id = p.sandbox_id AND s.owner_id = p.owner_id
		WHERE p.owner_id = $1 AND s.deleted_at IS NULL AND s.monitoring
		  AND s.state = ANY ($2::text[]) AND p.sampled_at >= $3
		ORDER BY s.id LIMIT $4`,
		owner, statesToStrings(upgradeLiveStates), notBefore, limit+1)
	if err != nil {
		return TelemetrySnapshot{}, fmtError("read telemetry gauges", err)
	}
	snap.Sandboxes, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (TelemetrySandbox, error) {
		var g TelemetrySandbox
		err := row.Scan(&g.ID, &g.Name, &g.SampledAt, &g.VCPUs, &g.Processes, &g.CPUPercent, &g.IOPressure,
			&g.MemoryUsed, &g.MemoryTotal, &g.DiskUsed, &g.DiskTotal)
		return g, err
	})
	if err != nil {
		return TelemetrySnapshot{}, fmtError("read telemetry gauges", err)
	}
	if len(snap.Sandboxes) > limit {
		snap.Sandboxes, snap.Truncated = snap.Sandboxes[:limit], true
	}
	counts, err := s.pool.Query(ctx, `SELECT state, count(*) FROM sandboxes
		WHERE owner_id = $1 AND deleted_at IS NULL GROUP BY state`, owner)
	if err != nil {
		return TelemetrySnapshot{}, fmtError("count sandboxes by state", err)
	}
	snap.States = map[string]int{}
	defer counts.Close()
	for counts.Next() {
		var state string
		var n int
		if err := counts.Scan(&state, &n); err != nil {
			return TelemetrySnapshot{}, fmtError("count sandboxes by state", err)
		}
		snap.States[state] = n
	}
	if err := counts.Err(); err != nil {
		return TelemetrySnapshot{}, fmtError("count sandboxes by state", err)
	}
	return snap, nil
}
