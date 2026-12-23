// Package telemetry exports an account's sandbox gauges and lifecycle events to
// the one OTLP/HTTP receiver the account set (PUT /api/v1/telemetry).
//
// Two things leave the server: gauges every 60 seconds to <endpoint>/v1/metrics
// (CPU, memory, disk, I/O pressure and the number of processes of each running
// sandbox that has monitoring on, and the account's sandboxes by state), and one
// log record per sandbox lifecycle event to <endpoint>/v1/logs. Command output,
// command lines, environment values, file names and the process lists are never
// read, so they cannot be sent: the queries that feed an export do not select
// them.
//
// The header values the account set are secrets (see [db.TelemetryAuth]).
// Nothing the receiver writes is stored, logged or answered: a failed send is
// described by a fixed text for its class and the HTTP status ([Class]).
//
// Metrics are never queued: a failed export is replaced by the next tick's fresh
// gauges, and the ticks are paced by the receiver's Retry-After and by a backoff.
// Events are queued in Postgres and sent in batches, at least once, until the
// receiver takes them, answers with something that will not change, or they ran
// out of tries (8) or time (24 h). The sender runs in the webhooks role; any
// number of processes can run it against one database, the lease of a target
// keeps them from sending for it at once.
package telemetry
