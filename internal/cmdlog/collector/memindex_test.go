package collector

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// index is a store under test: what the collector uses plus what a test needs
// to set the scene and look at the result. The same scenarios run on memIndex
// (always) and on pgIndex (with BBRAFT_TEST_DATABASE_URL).
type index interface {
	Store
	account() uuid.UUID
	sandbox(owner uuid.UUID) string
	command(owner uuid.UUID, sandbox string, captured bool) string
	erase(sandbox string) // deletes the sandbox, as the API does
	segments(command string) []db.OutputSegment
	record(command string) db.CommandRecord
	// restore sets the command back to nothing stored, as a database restored
	// from an older backup would.
	restore(command string)
	resetUsage()

	// What the sweep that ends undelivered output and the reader use.
	cmdlog.GiveUpStore
	reader.Store
	// start is command with a mode; its output is captured.
	start(owner uuid.UUID, sandbox string, mode db.CommandMode) string
	// observe records what the API learned of a command.
	observe(command string, obs db.CommandObservation)
	// age moves all times of a command back.
	age(command string, by time.Duration)
	// setNode says how long ago a node could last deliver output (0: it can now),
	// because it is not connected or, when output is false, because it is
	// connected without command_output.
	setNode(node string, away time.Duration, output bool)
	deleteNode(node string)
	// move puts a sandbox on another node.
	move(sandbox, node string)
}

// eachIndex runs a scenario on both stores.
func eachIndex(t *testing.T, run func(t *testing.T, ix index)) {
	t.Run("memory", func(t *testing.T) { run(t, newMemIndex()) })
	t.Run("postgres", func(t *testing.T) { run(t, newPGIndex(t)) })
}

// --- Memory -----------------------------------------------------------------------

// memIndex follows the documented rules of db.Store in memory.
type memIndex struct {
	mu        sync.Mutex
	sandboxes map[string]*memSandbox
	commands  map[string]*memCommand
	usage     map[uuid.UUID]int64
	leases    map[string]db.CollectorLease
	jobs      map[db.OutputJob]bool
	nodes     map[string]db.UndeliveredNode
	clock     time.Time // created_at of the last segment; strictly increasing
}

type memSandbox struct {
	owner   uuid.UUID
	node    string
	deleted bool
}

type memCommand struct {
	rec  db.CommandRecord
	segs []db.OutputSegment
}

func newMemIndex() *memIndex {
	m := &memIndex{
		sandboxes: map[string]*memSandbox{}, commands: map[string]*memCommand{}, usage: map[uuid.UUID]int64{},
		leases: map[string]db.CollectorLease{}, jobs: map[db.OutputJob]bool{}, nodes: map[string]db.UndeliveredNode{},
		clock: time.Now(),
	}
	m.setNode(testNode, 0, true)
	return m
}

func (m *memIndex) account() uuid.UUID { return uuid.NewV7() }

func (m *memIndex) sandbox(owner uuid.UUID) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := ids.Sandbox()
	m.sandboxes[id] = &memSandbox{owner: owner, node: testNode}
	return id
}

func (m *memIndex) command(owner uuid.UUID, sandbox string, captured bool) string {
	return m.add(owner, sandbox, db.CommandModeSync, captured)
}

func (m *memIndex) add(owner uuid.UUID, sandbox string, mode db.CommandMode, captured bool) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, now := ids.New("cmd_", 12), time.Now()
	m.commands[id] = &memCommand{rec: db.CommandRecord{
		CommandID: id, OwnerID: owner, SandboxID: sandbox, Mode: mode, Status: db.CommandStarting, Captured: captured,
		StartedAt: now, CreatedAt: now, UpdatedAt: now, NodeID: m.sandboxes[sandbox].node,
	}}
	return id
}

func (m *memIndex) erase(sandbox string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sandboxes[sandbox].deleted = true
}

func (m *memIndex) segments(command string) []db.OutputSegment {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.SortedFunc(slices.Values(m.commands[command].segs), func(a, b db.OutputSegment) int {
		if a.Stream != b.Stream {
			return int(a.Stream) - int(b.Stream)
		}
		return int(a.Start - b.Start)
	})
}

func (m *memIndex) record(command string) db.CommandRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.commands[command].rec
}

func (m *memIndex) restore(command string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd := m.commands[command]
	cmd.segs = nil
	cmd.rec.StoredStdout, cmd.rec.StoredStderr, cmd.rec.OutputCompleteAt = 0, 0, nil
	cmd.rec.Status = db.CommandRunning
}

func (m *memIndex) resetUsage() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.usage)
}

// lookup returns a command that takes output. Callers hold m.mu.
func (m *memIndex) lookup(sandbox, command string) (*memCommand, uuid.UUID, error) {
	sb, cmd := m.sandboxes[sandbox], m.commands[command]
	if sb == nil || sb.deleted || cmd == nil || cmd.rec.SandboxID != sandbox || !cmd.rec.Captured {
		return nil, uuid.UUID{}, db.ErrOutputRefused
	}
	return cmd, sb.owner, nil
}

func (m *memIndex) OutputCommand(ctx context.Context, sandbox, command string) (db.OutputCommandState, error) {
	if err := ctx.Err(); err != nil {
		return db.OutputCommandState{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd, owner, err := m.lookup(sandbox, command)
	if err != nil {
		return db.OutputCommandState{}, err
	}
	return db.OutputCommandState{
		OwnerID: owner, StoredStdout: cmd.rec.StoredStdout, StoredStderr: cmd.rec.StoredStderr,
		Complete: cmd.rec.OutputCompleteAt != nil,
		HasGap:   slices.ContainsFunc(cmd.segs, func(s db.OutputSegment) bool { return s.Kind == db.SegmentGap }),
	}, nil
}

func (m *memIndex) AppendSegment(ctx context.Context, p db.AppendSegmentParams) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if p.End <= p.Start || (p.Kind == db.SegmentData) != (p.GapReason == "") ||
		p.Kind == db.SegmentData && (p.ObjectKey == "") == (p.Inline == nil) {
		return 0, db.ErrInvalidOutput
	}
	if p.Inline != nil {
		p.EncodedBytes = int64(len(p.Inline))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd, owner, err := m.lookup(p.SandboxID, p.CommandID)
	if err != nil {
		return 0, err
	}
	stored := &cmd.rec.StoredStdout
	if p.Stream == db.StreamStderr {
		stored = &cmd.rec.StoredStderr
	}
	if cmd.rec.OutputCompleteAt != nil || p.Start != *stored {
		return *stored, db.ErrOutputOffset
	}
	if p.Kind == db.SegmentData {
		n := p.EncodedBytes
		if p.Limits.HourlyBudget >= 0 && m.usage[owner]+n > p.Limits.HourlyBudget {
			return 0, db.ErrOutputBudget
		}
		if p.Spooled {
			install, account := m.spool(owner)
			switch {
			case install+n > p.Limits.SpoolInstallCap:
				return 0, db.ErrSpoolCapped
			case 2*(install+n) > p.Limits.SpoolInstallCap && account+n > p.Limits.SpoolAccountCap:
				return 0, db.ErrSpoolFull
			}
		}
		m.usage[owner] += n
	}
	m.clock = m.clock.Add(time.Microsecond)
	cmd.segs = append(cmd.segs, db.OutputSegment{
		OwnerID: owner, SandboxID: p.SandboxID, CommandID: p.CommandID, Stream: p.Stream, Start: p.Start, End: p.End,
		Kind: p.Kind, GapReason: p.GapReason, ObjectKey: p.ObjectKey, Inline: p.Inline, EncodedBytes: p.EncodedBytes,
		Spooled: p.Spooled, CreatedAt: m.clock,
	})
	*stored = p.End
	return p.End, nil
}

// spool is the size of the spool and the owner's part. Callers hold m.mu.
func (m *memIndex) spool(owner uuid.UUID) (install, account int64) {
	for _, cmd := range m.commands {
		for _, s := range cmd.segs {
			if s.Spooled {
				install += s.EncodedBytes
				if s.OwnerID == owner {
					account += s.EncodedBytes
				}
			}
		}
	}
	return install, account
}

func (m *memIndex) FinishOutput(ctx context.Context, p db.FinishOutputParams) (db.CommandRecord, error) {
	if err := ctx.Err(); err != nil {
		return db.CommandRecord{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd, _, err := m.lookup(p.SandboxID, p.CommandID)
	if err != nil {
		return db.CommandRecord{}, err
	}
	obs := p.Observation.Cleaned()
	switch {
	case cmd.rec.OutputCompleteAt != nil:
		return cmd.rec, nil
	case cmd.rec.StoredStdout != obs.StdoutBytes || cmd.rec.StoredStderr != obs.StderrBytes:
		return cmd.rec, db.ErrOutputOffset
	}
	if err := postgresRefuses(obs); err != nil {
		return db.CommandRecord{}, err
	}
	m.merge(&cmd.rec, obs)
	cmd.rec.NodeStatus, cmd.rec.OutputCompleteAt = p.NodeStatus, new(time.Now())
	return cmd.rec, nil
}

// postgresRefuses is the error of an UPDATE with values the columns can't hold:
// text has no NUL, and timestamptz ends in the year 294276.
func postgresRefuses(obs db.CommandObservation) error {
	if obs.Signal != nil && strings.Contains(*obs.Signal, "\x00") {
		return errors.New("invalid byte sequence for encoding \"UTF8\": 0x00")
	}
	for _, at := range []*time.Time{obs.StartedAt, obs.FinishedAt} {
		if at != nil && at.Year() > 294276 {
			return errors.New("timestamp out of range")
		}
	}
	return nil
}

func (m *memIndex) start(owner uuid.UUID, sandbox string, mode db.CommandMode) string {
	return m.add(owner, sandbox, mode, true)
}

// merge follows db.mergeCommandObservation: the first final status stays, sizes
// and truncation only grow, and a refused start has no output to wait for.
func (m *memIndex) merge(rec *db.CommandRecord, obs db.CommandObservation) {
	obs, now := obs.Cleaned(), time.Now()
	rec.StdoutBytes, rec.StderrBytes = max(rec.StdoutBytes, obs.StdoutBytes), max(rec.StderrBytes, obs.StderrBytes)
	rec.OutputTruncated = rec.OutputTruncated || obs.OutputTruncated
	rec.UpdatedAt = now
	if !open(rec.Status) {
		return
	}
	if obs.StartedAt != nil {
		rec.StartedAt = *obs.StartedAt
	}
	rec.Status = obs.Status
	if open(obs.Status) {
		return
	}
	rec.ExitCode, rec.Signal, rec.FinishedAt = obs.ExitCode, obs.Signal, obs.FinishedAt
	if obs.FinishedAt == nil && obs.Status != db.CommandLost {
		rec.FinishedAt = &now
	}
	if obs.Status == db.CommandLost || obs.Status == db.CommandFailed {
		rec.ExitCode, rec.Signal = nil, nil
	}
	if obs.Status == db.CommandFailed && rec.Captured && rec.OutputCompleteAt == nil &&
		max(rec.StdoutBytes, rec.StderrBytes, rec.StoredStdout, rec.StoredStderr) == 0 {
		rec.OutputCompleteAt = &now
	}
}

func open(s db.CommandStatus) bool { return s == db.CommandStarting || s == db.CommandRunning }

func (m *memIndex) observe(command string, obs db.CommandObservation) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.merge(&m.commands[command].rec, obs)
}

func (m *memIndex) age(command string, by time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec := &m.commands[command].rec
	rec.CreatedAt, rec.UpdatedAt, rec.StartedAt = rec.CreatedAt.Add(-by), rec.UpdatedAt.Add(-by), rec.StartedAt.Add(-by)
	if rec.FinishedAt != nil {
		rec.FinishedAt = new(rec.FinishedAt.Add(-by))
	}
}

func (m *memIndex) setNode(node string, away time.Duration, output bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	n := db.UndeliveredNode{NodeID: node, Registered: true, LastSeenAt: now, LastDelivery: now.Add(-away), CommandOutput: output}
	if away > 0 && output {
		n.LastSeenAt = time.Unix(0, 0)
	}
	m.nodes[node] = n
}

func (m *memIndex) deleteNode(node string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.nodes, node)
}

func (m *memIndex) move(sandbox, node string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sandboxes[sandbox].node = node
}

// undelivered reports whether a command of a sandbox that is not deleted waits
// for output. Callers hold m.mu.
func (m *memIndex) undelivered(cmd *memCommand) bool {
	return cmd.rec.Captured && cmd.rec.OutputCompleteAt == nil && !m.sandboxes[cmd.rec.SandboxID].deleted
}

func (m *memIndex) UndeliveredNodes(ctx context.Context) ([]db.UndeliveredNode, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	owing := map[string]db.UndeliveredNode{}
	for _, cmd := range m.commands {
		if id := cmd.rec.NodeID; m.undelivered(cmd) {
			owing[id] = m.nodes[id]
			if !owing[id].Registered {
				owing[id] = db.UndeliveredNode{NodeID: id}
			}
		}
	}
	return slices.SortedFunc(maps.Values(owing), func(a, b db.UndeliveredNode) int {
		return strings.Compare(a.NodeID, b.NodeID)
	}), nil
}

func (m *memIndex) UndeliveredCommands(ctx context.Context, p db.UndeliveredParams) ([]db.UndeliveredCommand, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []db.UndeliveredCommand
	for _, id := range slices.Sorted(maps.Keys(m.commands)) {
		cmd := m.commands[id]
		rec := cmd.rec
		if !m.undelivered(cmd) || rec.NodeID != p.NodeID || id <= p.After || len(out) == p.Limit {
			continue
		}
		due := !rec.CreatedAt.After(p.CreatedBefore) && (rec.Mode != db.CommandModeDetached || p.OpenDetached)
		if !open(rec.Status) {
			ended := rec.UpdatedAt
			if rec.FinishedAt != nil && rec.FinishedAt.Before(ended) {
				ended = *rec.FinishedAt
			}
			due = !ended.After(p.EndedBefore) && !rec.CreatedAt.After(p.EndedBefore)
		}
		if due {
			out = append(out, db.UndeliveredCommand{
				CommandID: id, SandboxID: rec.SandboxID, Status: rec.Status,
				StoredStdout: rec.StoredStdout, StoredStderr: rec.StoredStderr,
			})
		}
	}
	return out, nil
}

func (m *memIndex) GiveUpOutput(ctx context.Context, p db.GiveUpParams) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd, owner, err := m.lookup(p.Command.SandboxID, p.Command.CommandID)
	if errors.Is(err, db.ErrOutputRefused) {
		return false, nil
	}
	rec := &cmd.rec
	node := m.nodes[rec.NodeID]
	switch {
	case rec.OutputCompleteAt != nil || rec.Status != p.Command.Status ||
		rec.StoredStdout != p.Command.StoredStdout || rec.StoredStderr != p.Command.StoredStderr:
		return false, nil
	case p.Reason < db.GiveUpNoJournal || p.Reason > db.GiveUpNodeGone:
		return false, db.ErrInvalidOutput
	case p.Reason != db.GiveUpNodeGone && open(rec.Status) && rec.Mode == db.CommandModeDetached:
		return false, nil
	case p.Reason == db.GiveUpNodeGone && node.Registered:
		return false, nil
	case p.Reason == db.GiveUpNodeAway && (!node.Registered || node.LastDelivery.After(p.DeliveredBefore)):
		return false, nil
	}
	now := time.Now()
	if open(rec.Status) {
		rec.Status, rec.UpdatedAt = db.CommandLost, now
	}
	rec.OutputTruncated = rec.OutputTruncated || rec.Status == db.CommandLost
	for _, s := range []struct {
		stream        db.OutputStream
		stored, total *int64
	}{
		{db.StreamStdout, &rec.StoredStdout, &rec.StdoutBytes},
		{db.StreamStderr, &rec.StoredStderr, &rec.StderrBytes},
	} {
		if *s.stored < *s.total {
			m.clock = m.clock.Add(time.Microsecond)
			cmd.segs = append(cmd.segs, db.OutputSegment{
				OwnerID: owner, SandboxID: rec.SandboxID, CommandID: rec.CommandID, Stream: s.stream,
				Start: *s.stored, End: *s.total, Kind: db.SegmentGap, GapReason: db.GapLost, CreatedAt: m.clock,
			})
			rec.OutputTruncated = true
		}
		*s.stored = max(*s.stored, *s.total)
		*s.total = *s.stored
	}
	rec.OutputCompleteAt = &now
	return true, nil
}

func (m *memIndex) CommandByID(ctx context.Context, owner uuid.UUID, sandbox, command string) (db.CommandRecord, error) {
	if err := ctx.Err(); err != nil {
		return db.CommandRecord{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	sb, cmd := m.sandboxes[sandbox], m.commands[command]
	if sb == nil || sb.deleted || sb.owner != owner || cmd == nil || cmd.rec.SandboxID != sandbox {
		return db.CommandRecord{}, db.ErrNotFound
	}
	return cmd.rec, nil
}

func (m *memIndex) SegmentsFrom(ctx context.Context, owner uuid.UUID, sandbox, command string, stream db.OutputStream, offset, before int64, limit int) ([]db.OutputSegment, error) {
	if _, err := m.CommandByID(ctx, owner, sandbox, command); err != nil {
		return nil, err
	}
	var out []db.OutputSegment
	for _, s := range m.segments(command) {
		if s.Stream == stream && s.End > offset && (before <= offset || s.Start < before) && len(out) < limit {
			out = append(out, s)
		}
	}
	return out, nil
}

func (m *memIndex) AcquireCollector(ctx context.Context, node, holder string, ttl time.Duration) (db.CollectorLease, error) {
	if err := ctx.Err(); err != nil {
		return db.CollectorLease{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if l, ok := m.leases[node]; ok && time.Now().Before(l.ExpiresAt) {
		return db.CollectorLease{}, db.ErrLeaseHeld
	}
	l := db.CollectorLease{NodeID: node, Holder: holder, Token: uuid.NewV7(), ExpiresAt: time.Now().Add(ttl)}
	m.leases[node] = l
	return l, nil
}

func (m *memIndex) RenewCollector(ctx context.Context, node string, token uuid.UUID, ttl time.Duration) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.leases[node]
	if l.Token != token || !time.Now().Before(l.ExpiresAt) {
		return time.Time{}, db.ErrLeaseLost
	}
	l.ExpiresAt = time.Now().Add(ttl)
	m.leases[node] = l
	return l.ExpiresAt, nil
}

func (m *memIndex) ReleaseCollector(_ context.Context, node string, token uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l := m.leases[node]; l.Token == token {
		l.ExpiresAt = time.Now()
		m.leases[node] = l
	}
	return nil
}

func (m *memIndex) SpooledAfter(ctx context.Context, after *db.SpoolCursor, limit int) ([]db.OutputSegment, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []db.OutputSegment
	for _, cmd := range m.commands {
		for _, s := range cmd.segs {
			if s.Spooled && (after == nil || s.CreatedAt.After(after.CreatedAt)) {
				out = append(out, s)
			}
		}
	}
	slices.SortFunc(out, func(a, b db.OutputSegment) int { return a.CreatedAt.Compare(b.CreatedAt) })
	return out[:min(len(out), limit)], nil
}

func (m *memIndex) UnspoolSegment(ctx context.Context, command string, stream db.OutputStream, start int64, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd := m.commands[command]
	if cmd == nil {
		return false, nil
	}
	if sb := m.sandboxes[cmd.rec.SandboxID]; sb == nil || sb.deleted {
		return false, nil // the deletion fence, as db.Store checks it
	}
	for i := range cmd.segs {
		if s := &cmd.segs[i]; s.Stream == stream && s.Start == start {
			if s.Spooled {
				s.Spooled, s.ObjectKey, s.Inline = false, key, nil
			}
			return s.ObjectKey == key, nil
		}
	}
	return false, nil
}

func (m *memIndex) StoredOutputObjects(ctx context.Context, objs []db.OutputObject) (map[string]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	stored := map[string]bool{}
	for _, o := range objs {
		if cmd := m.commands[o.CommandID]; cmd != nil {
			for _, s := range cmd.segs {
				if s.Stream == o.Stream && s.Start == o.Start && s.ObjectKey == o.Key {
					stored[o.Key] = true
				}
			}
		}
	}
	return stored, nil
}

func (m *memIndex) TryLockOutputJob(_ context.Context, job db.OutputJob) (func(), bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.jobs[job] {
		return nil, false, nil
	}
	m.jobs[job] = true
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.jobs[job] = false
	}, true, nil
}

// --- Postgres ---------------------------------------------------------------------

// pgIndex is the real store in a schema of its own.
type pgIndex struct {
	*db.Store
	t *testing.T
}

func newPGIndex(t *testing.T) *pgIndex {
	t.Helper()
	ix := &pgIndex{Store: dbtest.Open(t), t: t}
	if err := ix.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: testNode, CPUModel: "cpu", QEMUVersion: "9", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 65536}, DiskFreeGiB: 1000, SeenAt: time.Now(),
		Features: []string{db.FeatureCommandOutput},
	}); err != nil {
		t.Fatalf("node: %v", err)
	}
	return ix
}

func (ix *pgIndex) exec(sql string, args ...any) {
	ix.t.Helper()
	if _, err := ix.Pool().Exec(ix.t.Context(), sql, args...); err != nil {
		ix.t.Fatalf("exec %q: %v", sql, err)
	}
}

func (ix *pgIndex) account() uuid.UUID {
	ix.t.Helper()
	a, err := ix.EnsureAccount(ix.t.Context(), "acct-"+uuid.NewV7().String())
	if err != nil {
		ix.t.Fatalf("account: %v", err)
	}
	return a.ID
}

func (ix *pgIndex) sandbox(owner uuid.UUID) string {
	ix.t.Helper()
	res, err := ix.CreateSandbox(ix.t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: owner, NodeID: testNode,
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	})
	if err != nil {
		ix.t.Fatalf("create sandbox: %v", err)
	}
	ix.exec(`UPDATE sandboxes SET state = 'ready' WHERE id = $1`, res.Sandbox.ID)
	return res.Sandbox.ID
}

func (ix *pgIndex) command(owner uuid.UUID, sandbox string, captured bool) string {
	ix.t.Helper()
	rec, err := ix.StartCommand(ix.t.Context(), owner, db.StartCommandParams{
		SandboxID: sandbox, Mode: db.CommandModeSync, Command: "test", Captured: captured,
	})
	if err != nil {
		ix.t.Fatalf("start command: %v", err)
	}
	return rec.CommandID
}

func (ix *pgIndex) erase(sandbox string) {
	ix.t.Helper()
	ix.exec(`UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sandbox)
}

// segments reads the rows itself: the reader's query is another package's.
func (ix *pgIndex) segments(command string) []db.OutputSegment {
	ix.t.Helper()
	rows, err := ix.Pool().Query(ix.t.Context(), `
		SELECT stream, start_offset, end_offset, kind, coalesce(gap_reason, ''), coalesce(object_key, ''),
		       inline_data, encoded_bytes, spooled
		FROM command_output_segments WHERE command_id = $1 ORDER BY stream, start_offset`, command)
	if err != nil {
		ix.t.Fatalf("segments: %v", err)
	}
	defer rows.Close()
	var out []db.OutputSegment
	for rows.Next() {
		s := db.OutputSegment{CommandID: command}
		if err := rows.Scan(&s.Stream, &s.Start, &s.End, &s.Kind, &s.GapReason, &s.ObjectKey,
			&s.Inline, &s.EncodedBytes, &s.Spooled); err != nil {
			ix.t.Fatalf("scan segment: %v", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		ix.t.Fatalf("segments: %v", err)
	}
	return out
}

func (ix *pgIndex) record(command string) db.CommandRecord {
	ix.t.Helper()
	var (
		rec    db.CommandRecord
		status *string
	)
	err := ix.Pool().QueryRow(ix.t.Context(), `
		SELECT status, node_status, exit_code, signal, stdout_bytes, stderr_bytes, output_truncated,
		       stored_stdout, stored_stderr, output_complete_at, started_at, finished_at
		FROM command_records WHERE id = $1`, command).
		Scan(&rec.Status, &status, &rec.ExitCode, &rec.Signal, &rec.StdoutBytes, &rec.StderrBytes, &rec.OutputTruncated,
			&rec.StoredStdout, &rec.StoredStderr, &rec.OutputCompleteAt, &rec.StartedAt, &rec.FinishedAt)
	if err != nil {
		ix.t.Fatalf("record: %v", err)
	}
	if status != nil {
		rec.NodeStatus = *status
	}
	return rec
}

func (ix *pgIndex) restore(command string) {
	ix.t.Helper()
	ix.exec(`DELETE FROM command_output_segments WHERE command_id = $1`, command)
	ix.exec(`UPDATE command_records SET stored_stdout = 0, stored_stderr = 0, output_complete_at = NULL,
		node_status = NULL, status = 'running', finished_at = NULL, exit_code = NULL,
		stdout_bytes = 0, stderr_bytes = 0 WHERE id = $1`, command)
}

func (ix *pgIndex) resetUsage() {
	ix.t.Helper()
	ix.exec(`DELETE FROM output_usage`)
}

func (ix *pgIndex) start(owner uuid.UUID, sandbox string, mode db.CommandMode) string {
	ix.t.Helper()
	if mode == db.CommandModeDetached {
		rec, err := ix.AllocateCommand(ix.t.Context(), owner, db.AllocateCommandParams{
			SandboxID: sandbox, Command: "test", Captured: true,
		})
		if err != nil {
			ix.t.Fatalf("allocate command: %v", err)
		}
		return rec.CommandID
	}
	rec, err := ix.StartCommand(ix.t.Context(), owner, db.StartCommandParams{
		SandboxID: sandbox, Mode: mode, Command: "test", Captured: true,
	})
	if err != nil {
		ix.t.Fatalf("start command: %v", err)
	}
	return rec.CommandID
}

func (ix *pgIndex) observe(command string, obs db.CommandObservation) {
	ix.t.Helper()
	var (
		owner   uuid.UUID
		sandbox string
	)
	if err := ix.Pool().QueryRow(ix.t.Context(), `SELECT owner_id, sandbox_id FROM command_records WHERE id = $1`,
		command).Scan(&owner, &sandbox); err != nil {
		ix.t.Fatalf("read command: %v", err)
	}
	if _, err := ix.FinalizeCommand(ix.t.Context(), owner, sandbox, command, obs); err != nil {
		ix.t.Fatalf("observe command: %v", err)
	}
}

func (ix *pgIndex) age(command string, by time.Duration) {
	ix.t.Helper()
	ix.exec(`UPDATE command_records SET created_at = created_at - $2::interval, updated_at = updated_at - $2::interval,
		started_at = started_at - $2::interval, finished_at = finished_at - $2::interval WHERE id = $1`, command, by)
}

func (ix *pgIndex) setNode(node string, away time.Duration, output bool) {
	ix.t.Helper()
	info := db.NodeInfo{
		ID: node, CPUModel: "cpu", QEMUVersion: "9", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 65536}, DiskFreeGiB: 1000, SeenAt: time.Now(),
	}
	if output {
		info.Features = []string{db.FeatureCommandOutput}
	}
	if err := ix.UpsertNodeInfo(ix.t.Context(), info); err != nil {
		ix.t.Fatalf("node: %v", err)
	}
	switch {
	case !output:
		ix.exec(`UPDATE nodes SET command_output_until = now() - $2::interval WHERE id = $1`, node, away)
	case away > 0: // what the inventory writer leaves after a disconnect that long ago
		ix.exec(`UPDATE nodes SET last_seen_at = 'epoch', last_up_at = last_up_at - $2::interval WHERE id = $1`, node, away)
	}
}

func (ix *pgIndex) deleteNode(node string) {
	ix.t.Helper()
	ix.exec(`UPDATE sandboxes SET node_id = NULL WHERE node_id = $1`, node)
	ix.exec(`DELETE FROM nodes WHERE id = $1`, node)
}

func (ix *pgIndex) move(sandbox, node string) {
	ix.t.Helper()
	ix.exec(`UPDATE sandboxes SET node_id = $2 WHERE id = $1`, sandbox, node)
}

var errInjected = errors.New("injected failure")
