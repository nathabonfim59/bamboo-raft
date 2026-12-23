package api_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// commandTestRecords is an in-memory api.CommandRecords. It keeps the rules
// the handler depends on (the first final status wins, byte counts and
// truncation only grow); the real rules are tested against Postgres.
type commandTestRecords struct {
	mu         sync.Mutex
	monitoring bool
	// features maps a node id to the features it reports.
	features map[string][]string

	startErr, finalizeErr, monitoringErr, featureErr error
	// onFinalize runs inside every FinalizeCommand, before it is applied.
	onFinalize func()

	rows []*commandTestRow
	// writeCtxErrs is ctx.Err() of every FinalizeCommand call: nil means the
	// write ran under a live context.
	writeCtxErrs []error
}

// commandTestRow is one stored record and every observation applied to it.
type commandTestRow struct {
	db.CommandRecord
	observations []db.CommandObservation
}

// newCommandTestRecords is a store with monitoring on and no node feature.
func newCommandTestRecords() *commandTestRecords {
	return &commandTestRecords{monitoring: true, features: map[string][]string{}}
}

// withOutputNode makes node report the command_output feature.
func (f *commandTestRecords) withOutputNode(node string) *commandTestRecords {
	f.features[node] = append(f.features[node], db.FeatureCommandOutput)
	return f
}

func (f *commandTestRecords) SandboxMonitoring(_ context.Context, _ uuid.UUID, _ string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.monitoring, f.monitoringErr
}

func (f *commandTestRecords) NodeHasFeature(_ context.Context, nodeID, feature string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.featureErr != nil {
		return false, f.featureErr
	}
	return slices.Contains(f.features[nodeID], feature), nil
}

func (f *commandTestRecords) StartCommand(_ context.Context, owner uuid.UUID, p db.StartCommandParams) (db.CommandRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.startErr != nil {
		return db.CommandRecord{}, f.startErr
	}
	row := &commandTestRow{CommandRecord: db.CommandRecord{
		CommandID: fmt.Sprintf("cmd_test%04d", len(f.rows)+1),
		OwnerID:   owner,
		SandboxID: p.SandboxID,
		Mode:      p.Mode,
		Command:   p.Command,
		Cwd:       p.Cwd,
		Status:    db.CommandStarting,
		Captured:  p.Captured,
		StartedAt: time.Now(),
	}}
	f.rows = append(f.rows, row)
	return row.CommandRecord, nil
}

func (f *commandTestRecords) FinalizeCommand(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, obs db.CommandObservation) (db.CommandRecord, error) {
	if f.onFinalize != nil {
		f.onFinalize()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writeCtxErrs = append(f.writeCtxErrs, ctx.Err())
	if f.finalizeErr != nil {
		return db.CommandRecord{}, f.finalizeErr
	}
	for _, row := range f.rows {
		if row.CommandID != commandID || row.OwnerID != owner || row.SandboxID != sandboxID {
			continue
		}
		row.observations = append(row.observations, obs)
		row.StdoutBytes = max(row.StdoutBytes, obs.StdoutBytes)
		row.StderrBytes = max(row.StderrBytes, obs.StderrBytes)
		row.OutputTruncated = row.OutputTruncated || obs.OutputTruncated
		if row.Status == db.CommandStarting || row.Status == db.CommandRunning {
			row.Status = obs.Status
			row.ExitCode = obs.ExitCode
			row.Signal = obs.Signal
			row.FinishedAt = obs.FinishedAt
		}
		return row.CommandRecord, nil
	}
	return db.CommandRecord{}, db.ErrNotFound
}

// snapshot returns copies of the rows.
func (f *commandTestRecords) snapshot() []db.CommandRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]db.CommandRecord, len(f.rows))
	for i, row := range f.rows {
		out[i] = row.CommandRecord
	}
	return out
}

// only returns the single row, failing the test when there is not exactly one.
func (f *commandTestRecords) only(t *testing.T) db.CommandRecord {
	t.Helper()
	rows := f.snapshot()
	if len(rows) != 1 {
		t.Fatalf("records = %d rows, want 1: %+v", len(rows), rows)
	}
	return rows[0]
}

// statuses returns the status of every observation applied to row i.
func (f *commandTestRecords) statuses(i int) []db.CommandStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []db.CommandStatus
	for _, obs := range f.rows[i].observations {
		out = append(out, obs.Status)
	}
	return out
}

var _ api.CommandRecords = (*commandTestRecords)(nil)

// commandTestWithRecords sets the records of a handler under test.
func commandTestWithRecords(records api.CommandRecords) func(*api.CommandsOptions) {
	return func(o *api.CommandsOptions) { o.Records = records }
}
