package db_test

// Real-Postgres tests of the memory snapshot store (migration 00038):
// the sealed key, the single erase function with every selector, the node
// inventory columns, and the migration's up/down/up and upgrade. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry the memory
// prefix. Plain keys are never printed: failures report lengths and names.

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// memoryMigration is the version of this migration.
const memoryMigration = 38

// memoryStore is a store with two nodes and an account that has its base
// environment, the default its sandboxes start in. It is made first, so an
// environment a test adds by hand is never the account's only one: an account
// whose environments include no default cannot create a sandbox.
func memoryStore(t *testing.T) (*db.Store, uuid.UUID) {
	t.Helper()
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	node(t, s, "node-b", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	own := owner(t, s)
	if _, err := s.DefaultEnvironment(t.Context(), own); err != nil {
		t.Fatalf("base environment: %v", err)
	}
	return s, own
}

// memoryRowSpec says how a snapshot row is made; the zero value is a plain one
// on node-a, expiring in a day.
type memoryRowSpec struct {
	owner     uuid.UUID
	node      string
	env       *uuid.UUID
	git       bool
	expiresIn time.Duration
}

// memoryMake creates a sandbox for the spec's owner and a snapshot row for it.
func memoryMake(t *testing.T, s *db.Store, spec memoryRowSpec) (sandboxID, memoryID string) {
	t.Helper()
	spec.node = cmp.Or(spec.node, "node-a")
	if spec.expiresIn == 0 {
		spec.expiresIn = 24 * time.Hour
	}
	sbx := create(t, s, db.CreateSandboxParams{Owner: spec.owner, NodeID: spec.node}).Sandbox
	id, err := s.InsertMemory(t.Context(), db.MemoryInsert{
		Owner: spec.owner, SandboxID: sbx.ID, NodeID: spec.node, NodeKeyID: "key-1",
		EnvironmentID: spec.env, GitAccess: spec.git, ExpiresAt: time.Now().Add(spec.expiresIn),
	})
	if err != nil {
		t.Fatalf("insert memory snapshot: %v", err)
	}
	return sbx.ID, id
}

// memoryLeaks reports whether text holds the key raw, as hex or as base64.
func memoryLeaks(text string, key []byte) bool {
	for _, form := range []string{
		string(key), hex.EncodeToString(key),
		base64.StdEncoding.EncodeToString(key), base64.RawStdEncoding.EncodeToString(key),
		base64.URLEncoding.EncodeToString(key), base64.RawURLEncoding.EncodeToString(key),
	} {
		if strings.Contains(text, form) {
			return true
		}
	}
	return false
}

// memoryRowsLeft lists the memory ids still stored.
func memoryRowsLeft(t *testing.T, s *db.Store) []string {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `SELECT memory_id FROM memory_snapshots ORDER BY memory_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// memoryDropJobs reads the queued sandbox.memory_drop jobs: memory id → payload
// and sandbox id.
func memoryDropJobs(t *testing.T, s *db.Store) map[string]db.MemoryDropPayload {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(),
		`SELECT payload::text FROM jobs WHERE kind = $1 AND state = 'queued'`, db.JobMemoryDrop)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]db.MemoryDropPayload{}
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var p db.MemoryDropPayload
		if err := json.Unmarshal([]byte(raw), &p); err != nil {
			t.Fatal(err)
		}
		out[p.MemoryID] = p
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestMemoryInsertSealsKey: the stored key is sealed (no run of the plain key
// in it), opens only with the owner, sandbox and memory id it was made for,
// and the snapshot reads back in state pending without any key.
func TestMemoryInsertSealsKey(t *testing.T) {
	s, own := memoryStore(t)
	sbx, mid := memoryMake(t, s, memoryRowSpec{owner: own})

	key, err := s.OpenMemoryKey(t.Context(), own, sbx, mid)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if len(key) != 32 || bytes.Equal(key, make([]byte, 32)) {
		t.Fatalf("key of %d bytes (all zero: %v)", len(key), bytes.Equal(key, make([]byte, 32)))
	}
	var sealed []byte
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT key_sealed FROM memory_snapshots WHERE memory_id = $1`, mid).Scan(&sealed); err != nil {
		t.Fatal(err)
	}
	for i := 0; i+8 <= len(key); i++ {
		if bytes.Contains(sealed, key[i:i+8]) {
			t.Fatalf("key_sealed holds bytes %d..%d of the plain key", i, i+8)
		}
	}
	// A second key of another snapshot is another key.
	sbx2, mid2 := memoryMake(t, s, memoryRowSpec{owner: own})
	key2, err := s.OpenMemoryKey(t.Context(), own, sbx2, mid2)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(key, key2) {
		t.Fatal("two snapshots share a key")
	}

	m, ok, err := s.MemoryOf(t.Context(), own, sbx)
	if err != nil || !ok {
		t.Fatalf("MemoryOf: %v %v", ok, err)
	}
	if m.MemoryID != mid || m.State != db.MemoryPending || m.NodeID != "node-a" || m.NodeKeyID != "key-1" || m.SizeBytes != nil {
		t.Fatalf("snapshot = %+v", m)
	}
	if _, ok, err := s.MemoryOf(t.Context(), owner(t, s), sbx); err != nil || ok {
		t.Fatalf("another account sees the snapshot: %v %v", ok, err)
	}
}

// TestMemoryKeyBindsRow: the sealed bytes copied onto another snapshot's row
// (same account) do not open there; a wrong owner, sandbox or memory id is an
// error that holds no key bytes.
func TestMemoryKeyBindsRow(t *testing.T) {
	s, own := memoryStore(t)
	sbxA, midA := memoryMake(t, s, memoryRowSpec{owner: own})
	sbxB, midB := memoryMake(t, s, memoryRowSpec{owner: own})
	keyA, err := s.OpenMemoryKey(t.Context(), own, sbxA, midA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE memory_snapshots
		SET key_sealed = (SELECT key_sealed FROM memory_snapshots WHERE memory_id = $1) WHERE memory_id = $2`,
		midA, midB); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name         string
		owner        uuid.UUID
		sandbox, mem string
		notFound     bool
	}{
		{"the copied key on the other row", own, sbxB, midB, false},
		{"another owner", owner(t, s), sbxA, midA, true},
		{"another sandbox", own, sbxB, midA, true},
		{"another memory id", own, sbxA, midB, true},
		{"an unknown memory id", own, sbxA, "no-such-memory", true},
	}
	for _, tc := range cases {
		key, err := s.OpenMemoryKey(t.Context(), tc.owner, tc.sandbox, tc.mem)
		if err == nil {
			t.Errorf("%s: opened (%d bytes)", tc.name, len(key))
			continue
		}
		if tc.notFound != errors.Is(err, db.ErrNotFound) {
			t.Errorf("%s: error %v, not-found = %v wanted", tc.name, err, tc.notFound)
		}
		if memoryLeaks(err.Error(), keyA) {
			t.Errorf("%s: the error holds the key", tc.name)
		}
	}
}

// memoryLogs collects what the process logs through slog's default logger.
type memoryLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *memoryLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *memoryLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// TestMemoryPlantedKeySearch: a snapshot's key is read back through the one
// door that returns it, then every place it could have leaked to is searched
// for it raw, hex and base64: the log output of the store's whole life, every
// error of the test (wrong opens, conflicts, erase), the rows of the tables a
// snapshot touches (jobs and sandboxes included) as the database prints them,
// and the sealed column. Zero hits.
func TestMemoryPlantedKeySearch(t *testing.T) {
	s := dbtest.OpenAlone(t, "swaps slog's process-wide default logger to capture what the store logs")
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	own := owner(t, s)

	logs := &memoryLogs{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })

	var errs []string
	note := func(err error) {
		if err != nil {
			errs = append(errs, err.Error()+" | "+fmt.Sprintf("%+v", err))
		}
	}
	sbx, mid := memoryMake(t, s, memoryRowSpec{owner: own})
	key, err := s.OpenMemoryKey(t.Context(), own, sbx, mid)
	if err != nil {
		t.Fatal(err)
	}
	planted := bytes.Clone(key)
	clear(key)

	_, err = s.InsertMemory(t.Context(), db.MemoryInsert{Owner: own, SandboxID: sbx, NodeID: "node-a", NodeKeyID: "key-1",
		ExpiresAt: time.Now().Add(time.Hour)})
	note(err)
	_, err = s.OpenMemoryKey(t.Context(), owner(t, s), sbx, mid)
	note(err)
	_, err = s.OpenMemoryKey(t.Context(), own, sbx, "other")
	note(err)
	note(s.MarkMemoryKept(t.Context(), "other", 1, time.Now()))
	if err := s.MarkMemoryKept(t.Context(), mid, 4096, time.Now()); err != nil {
		t.Fatal(err)
	}
	// A resume of the sandbox, which is not stopped, is refused.
	_, err = s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx, MemorySnapshots: true})
	note(err)
	// The erase records the reason and queues a job; neither holds the key.
	if n, err := s.EraseMemory(t.Context(), db.MemoryOfSandbox(own, sbx), "expired"); err != nil || n != 1 {
		t.Fatalf("erase: %d %v", n, err)
	}
	_, err = s.EraseMemory(t.Context(), db.MemorySelector{}, "expired")
	note(err)
	if len(errs) < 5 {
		t.Fatalf("only %d errors collected, the test lost its inputs", len(errs))
	}

	var dump strings.Builder
	for _, table := range []string{"memory_snapshots", "jobs", "sandboxes", "stop_operations", "sandbox_events", "nodes"} {
		var rows string
		if err := s.Pool().QueryRow(t.Context(),
			`SELECT COALESCE(string_agg(row_to_json(t)::text, E'\n'), '') FROM `+table+` t`).Scan(&rows); err != nil {
			t.Fatalf("dump %s: %v", table, err)
		}
		dump.WriteString(rows)
	}
	for name, text := range map[string]string{
		"the log output": logs.String(), "the errors": strings.Join(errs, "\n"), "the tables": dump.String(),
	} {
		if memoryLeaks(text, planted) {
			t.Errorf("%s hold the planted key (%d bytes of text searched)", name, len(text))
		}
	}
	// The control: the search does find the key when it is there.
	if !memoryLeaks("x"+hex.EncodeToString(planted)+"y", planted) || !memoryLeaks(base64.StdEncoding.EncodeToString(planted), planted) ||
		!memoryLeaks("a"+string(planted), planted) {
		t.Fatal("the search misses a key it is given: it proves nothing")
	}
}

// TestMemoryOnePerSandbox: a second snapshot for a sandbox is refused, and the
// first one is untouched.
func TestMemoryOnePerSandbox(t *testing.T) {
	s, own := memoryStore(t)
	sbx, mid := memoryMake(t, s, memoryRowSpec{owner: own})
	_, err := s.InsertMemory(t.Context(), db.MemoryInsert{Owner: own, SandboxID: sbx, NodeID: "node-a", NodeKeyID: "key-1",
		ExpiresAt: time.Now().Add(time.Hour)})
	if !errors.Is(err, db.ErrConflict) {
		t.Fatalf("second insert: %v, want ErrConflict", err)
	}
	if left := memoryRowsLeft(t, s); !slices.Equal(left, []string{mid}) {
		t.Fatalf("rows after the refused insert = %v, want only %s", left, mid)
	}
}

// TestMemoryMarkTransitions: pending → kept, only from pending; a gone row or
// another state is ErrConflict. The take (kept → resuming) is the resume
// accept's: TestMemSRResumeTakesOnlyAKeptRow.
func TestMemoryMarkTransitions(t *testing.T) {
	s, own := memoryStore(t)
	sbx, mid := memoryMake(t, s, memoryRowSpec{owner: own})
	ctx := t.Context()

	keptAt := time.Now().UTC().Truncate(time.Microsecond)
	if err := s.MarkMemoryKept(ctx, mid, 8<<20, keptAt); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkMemoryKept(ctx, mid, 1, keptAt); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("keeping twice: %v", err)
	}
	m, _, err := s.MemoryOf(ctx, own, sbx)
	if err != nil {
		t.Fatal(err)
	}
	if m.State != db.MemoryKept || m.SizeBytes == nil || *m.SizeBytes != 8<<20 || m.KeptAt == nil || !m.KeptAt.Equal(keptAt) {
		t.Fatalf("kept snapshot = %+v", m)
	}
	if _, err := s.EraseMemory(ctx, db.MemoryByID(mid), "expired"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkMemoryKept(ctx, mid, 1, keptAt); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("keeping an erased snapshot: %v", err)
	}
}

// TestMemoryEraseSelectors: each selector erases exactly its rows, queues one
// drop job per erased row (node and memory id in the payload), records the
// reason as an "erase" refusal on the erased sandboxes only, and leaves every
// other row, job and sandbox alone. The rows are gone as soon as the call
// returns, while the jobs are still queued.
func TestMemoryEraseSelectors(t *testing.T) {
	const reason = "environment"
	cases := []struct {
		name string
		sel  func(f *memoryFixture) db.MemorySelector
		want []string // rows erased, by label
	}{
		{"sandbox", func(f *memoryFixture) db.MemorySelector { return db.MemoryOfSandbox(f.ownerA, f.sbx["a"]) }, []string{"a"}},
		{"sandbox of another owner", func(f *memoryFixture) db.MemorySelector { return db.MemoryOfSandbox(f.ownerB, f.sbx["a"]) }, nil},
		{"creator", func(f *memoryFixture) db.MemorySelector { return db.MemoryOfCreator(f.ownerA) }, []string{"a", "b"}},
		{"environment", func(f *memoryFixture) db.MemorySelector { return db.MemoryOfEnvironment(f.env) }, []string{"a"}},
		{"owner with git access", func(f *memoryFixture) db.MemorySelector { return db.MemoryOfOwnerWithGitAccess(f.ownerA) }, []string{"a"}},
		{"other owner with git access", func(f *memoryFixture) db.MemorySelector { return db.MemoryOfOwnerWithGitAccess(f.ownerB) }, []string{"c"}},
		{"node", func(f *memoryFixture) db.MemorySelector { return db.MemoryOfNode("node-a") }, []string{"a", "c"}},
		{"memory id", func(f *memoryFixture) db.MemorySelector { return db.MemoryByID(f.mem["b"]) }, []string{"b"}},
		{"expired", func(f *memoryFixture) db.MemorySelector { return db.MemoryExpiredBefore(time.Now()) }, []string{"b"}},
		{"nothing selected", func(f *memoryFixture) db.MemorySelector { return db.MemoryByID("no-such-memory") }, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newMemoryFixture(t)
			want := map[string]bool{}
			for _, l := range tc.want {
				want[f.mem[l]] = true
			}
			n, err := f.s.EraseMemory(t.Context(), tc.sel(f), reason)
			if err != nil {
				t.Fatalf("erase: %v", err)
			}
			if n != len(tc.want) {
				t.Fatalf("erased %d rows, want %d", n, len(tc.want))
			}
			left := memoryRowsLeft(t, f.s)
			if len(left) != 3-len(tc.want) {
				t.Fatalf("%d rows left, want %d", len(left), 3-len(tc.want))
			}
			jobs := memoryDropJobs(t, f.s)
			if len(jobs) != len(tc.want) {
				t.Fatalf("%d drop jobs, want %d", len(jobs), len(tc.want))
			}
			for label, mid := range f.mem {
				_, queued := jobs[mid]
				stored := slices.Contains(left, mid)
				if want[mid] && (stored || !queued || jobs[mid].NodeID != f.node[label]) {
					t.Errorf("row %s: stored %v, job %v (%+v), node %s", label, stored, queued, jobs[mid], f.node[label])
				}
				if !want[mid] && (!stored || queued) {
					t.Errorf("row %s was touched: stored %v, job %v", label, stored, queued)
				}
				var refused, during *string
				if err := f.s.Pool().QueryRow(t.Context(),
					`SELECT memory_refused, memory_refused_during FROM sandboxes WHERE id = $1`, f.sbx[label]).
					Scan(&refused, &during); err != nil {
					t.Fatal(err)
				}
				switch {
				case want[mid] && (refused == nil || *refused != reason || during == nil || *during != "erase"):
					t.Errorf("sandbox of %s: refused %v during %v, want %s during erase", label, refused, during, reason)
				case !want[mid] && (refused != nil || during != nil):
					t.Errorf("sandbox of %s has an outcome it should not", label)
				}
				if want[mid] {
					ownerID := f.ownerA
					if label == "c" {
						ownerID = f.ownerB
					}
					if _, err := f.s.OpenMemoryKey(t.Context(), ownerID, f.sbx[label], mid); !errors.Is(err, db.ErrNotFound) {
						t.Errorf("the key of erased %s still opens: %v", label, err)
					}
				}
			}
		})
	}
}

// memoryFixture is three snapshots: a (owner A, node-a, environment, git
// access), b (owner A, node-b, expired) and c (owner B, node-a, git access).
type memoryFixture struct {
	s              *db.Store
	ownerA, ownerB uuid.UUID
	env            uuid.UUID
	sbx, mem, node map[string]string
}

func newMemoryFixture(t *testing.T) *memoryFixture {
	t.Helper()
	s, a := memoryStore(t)
	f := &memoryFixture{s: s, ownerA: a, ownerB: owner(t, s), env: uuid.NewV7(),
		sbx: map[string]string{}, mem: map[string]string{}, node: map[string]string{}}
	if _, err := s.Pool().Exec(t.Context(),
		`INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, 'memory-env')`, f.env, a); err != nil {
		t.Fatalf("environment: %v", err)
	}
	for _, r := range []struct {
		label string
		spec  memoryRowSpec
	}{
		{"a", memoryRowSpec{owner: a, node: "node-a", env: &f.env, git: true}},
		{"b", memoryRowSpec{owner: a, node: "node-b", expiresIn: -time.Hour}},
		{"c", memoryRowSpec{owner: f.ownerB, node: "node-a", git: true}},
	} {
		f.sbx[r.label], f.mem[r.label] = memoryMake(t, s, r.spec)
		f.node[r.label] = r.spec.node
	}
	return f
}

// TestMemoryEraseRefusesEmptySelector: a selector with no field set erases
// nothing and fails, so a forgotten argument can never wipe every key.
func TestMemoryEraseRefusesEmptySelector(t *testing.T) {
	f := newMemoryFixture(t)
	if n, err := f.s.EraseMemory(t.Context(), db.MemorySelector{}, "expired"); err == nil || n != 0 {
		t.Fatalf("empty selector: %d rows, %v", n, err)
	}
	if left := memoryRowsLeft(t, f.s); len(left) != 3 {
		t.Fatalf("%d rows left after the refused erase, want 3", len(left))
	}
}

// TestMemoryNodeKeyStored: UpsertNodeInfo stores the node's memory key and its
// id as reported, replaces them, and clears both when the report has none.
func TestMemoryNodeKeyStored(t *testing.T) {
	s := dbtestOpen(t)
	report := func(public []byte, id string) {
		t.Helper()
		if err := s.UpsertNodeInfo(t.Context(), db.NodeInfo{
			ID: "node-k", CPUModel: "c", QEMUVersion: "9", DefaultImage: "img",
			Capacity: db.Resources{VCPUs: 4, MemoryMiB: 4096}, DiskFreeGiB: 100, SeenAt: time.Now(),
			Features: []string{db.FeatureMemorySnapshots}, MemoryKeyPublic: public, MemoryKeyID: id,
		}); err != nil {
			t.Fatal(err)
		}
	}
	read := func() db.Node {
		t.Helper()
		n, err := s.Node(t.Context(), "node-k")
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	pub1 := bytes.Repeat([]byte{1}, 32)
	report(pub1, "id-1")
	if n := read(); !bytes.Equal(n.MemoryKeyPublic, pub1) || n.MemoryKeyID != "id-1" || !n.Has(db.FeatureMemorySnapshots) {
		t.Fatalf("stored key id %q (%d bytes), feature %v", n.MemoryKeyID, len(n.MemoryKeyPublic), n.Has(db.FeatureMemorySnapshots))
	}
	pub2 := bytes.Repeat([]byte{2}, 32)
	report(pub2, "id-2")
	if n := read(); !bytes.Equal(n.MemoryKeyPublic, pub2) || n.MemoryKeyID != "id-2" {
		t.Fatalf("replaced key id %q", n.MemoryKeyID)
	}
	report(nil, "")
	if n := read(); n.MemoryKeyPublic != nil || n.MemoryKeyID != "" {
		t.Fatalf("cleared key id %q (%d bytes)", n.MemoryKeyID, len(n.MemoryKeyPublic))
	}
	var nulls int
	if err := s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM nodes
		WHERE id = 'node-k' AND memory_key_public IS NULL AND memory_key_id IS NULL`).Scan(&nulls); err != nil || nulls != 1 {
		t.Fatalf("columns are not NULL after an empty report: %d %v", nulls, err)
	}
}

const memoryTablesQuery = `SELECT count(*) FROM information_schema.tables
	WHERE table_schema = current_schema() AND table_name = 'memory_snapshots'`

// TestMemoryMigrationUpDownUp: Down drops the table and the columns, refuses
// while a snapshot row exists (its key cannot be rebuilt), and the next Up
// brings everything back.
func TestMemoryMigrationUpDownUp(t *testing.T) {
	s, own := memoryStore(t)
	_, mid := memoryMake(t, s, memoryRowSpec{owner: own})
	provider := phase1Provider(t, s)

	if _, err := provider.DownTo(t.Context(), memoryMigration-1); err == nil {
		t.Fatal("the down migration ran with a snapshot row in place")
	}
	if n := count(t, s, memoryTablesQuery); n != 1 {
		t.Fatal("the refused down migration dropped the table")
	}
	if left := memoryRowsLeft(t, s); !slices.Equal(left, []string{mid}) {
		t.Fatalf("rows after the refused down = %v", left)
	}
	// The refused down rolled the later migrations back: only plain SQL until
	// the next up, and the store's erase writes their columns.
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up after the refused down: %v", err)
	}
	if _, err := s.EraseMemory(t.Context(), db.MemoryByID(mid), "expired"); err != nil {
		t.Fatal(err)
	}
	// The erase queued a job and set a refusal; neither blocks a rollback.
	if _, err := provider.DownTo(t.Context(), memoryMigration-1); err != nil {
		t.Fatalf("down with no rows: %v", err)
	}
	for _, q := range []string{
		memoryTablesQuery,
		`SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()
			AND ((table_name = 'nodes' AND column_name LIKE 'memory_key%')
			  OR (table_name = 'sandboxes' AND column_name LIKE 'memory_%')
			  OR (table_name = 'stop_operations' AND column_name = 'memory'))`,
	} {
		if n := count(t, s, q); n != 0 {
			t.Fatalf("something of the migration survived the down: %q = %d", q, n)
		}
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if n := count(t, s, memoryTablesQuery); n != 1 {
		t.Fatal("the table is missing after up again")
	}
	sbx, mid2 := memoryMake(t, s, memoryRowSpec{owner: own})
	if _, err := s.OpenMemoryKey(t.Context(), own, sbx, mid2); err != nil {
		t.Fatalf("a snapshot after the second up: %v", err)
	}
}

// TestMemoryUpgradePopulated upgrades the populated fixture: nothing is lost,
// no snapshot exists, every old sandbox has no memory outcome, no stop asked
// for memory, and the store works on the upgraded database.
func TestMemoryUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version < memoryMigration {
		t.Fatalf("schema version %d after the upgrade", version)
	}
	for _, q := range []string{
		`SELECT count(*) FROM memory_snapshots`,
		`SELECT count(*) FROM sandboxes WHERE memory_restored_from IS NOT NULL OR memory_refused IS NOT NULL
			OR memory_refused_during IS NOT NULL OR memory_refused_at IS NOT NULL`,
		`SELECT count(*) FROM stop_operations WHERE memory`,
		`SELECT count(*) FROM nodes WHERE memory_key_public IS NOT NULL OR memory_key_id IS NOT NULL`,
	} {
		if n := count(t, s, q); n != 0 {
			t.Errorf("%q = %d after the upgrade, want 0", q, n)
		}
	}
	after := populatedCounts(t, s)
	for table, n := range before {
		if after[table] != n {
			t.Errorf("%s: %d rows before the upgrade, %d after", table, n, after[table])
		}
	}
	fx.verifyThroughStore(t, s)
}

// TestMemorySentAndRenew (B12): MarkMemorySent marks a pending row only;
// RenewMemoryKey replaces a pending row by one with a new id and a new key,
// every other column kept and suspend_sent_at unset, deletes the old row with
// a drop job for its id, and records no refusal. A row in another state, an
// unknown id or another owner is ErrNotFound and changes nothing.
func TestMemorySentAndRenew(t *testing.T) {
	s, own := memoryStore(t)
	env := uuid.NewV7()
	genExec(t, s, `INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, 'renew-env')`, env, own)
	sbx, mid := memoryMake(t, s, memoryRowSpec{owner: own, env: &env, git: true})
	ctx := t.Context()

	if err := s.MarkMemorySent(ctx, "no-such-id"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("MarkMemorySent of an unknown id: %v, want ErrNotFound", err)
	}
	if err := s.MarkMemorySent(ctx, mid); err != nil {
		t.Fatalf("MarkMemorySent: %v", err)
	}
	old, ok, err := s.MemoryOf(ctx, own, sbx)
	if err != nil || !ok || old.SuspendSentAt == nil {
		t.Fatalf("row after MarkMemorySent: sent %v (present %v, %v)", old.SuspendSentAt != nil, ok, err)
	}
	oldKey, err := s.OpenMemoryKey(ctx, own, sbx, mid)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(oldKey)

	for name, call := range map[string]func() error{
		"unknown id": func() error { _, err := s.RenewMemoryKey(ctx, own, sbx, "no-such-id"); return err },
		"other owner": func() error {
			_, err := s.RenewMemoryKey(ctx, owner(t, s), sbx, mid)
			return err
		},
	} {
		if err := call(); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("RenewMemoryKey, %s: %v, want ErrNotFound", name, err)
		}
	}

	renewed, err := s.RenewMemoryKey(ctx, own, sbx, mid)
	if err != nil {
		t.Fatalf("RenewMemoryKey: %v", err)
	}
	if renewed.MemoryID == mid || renewed.State != db.MemoryPending || renewed.SuspendSentAt != nil {
		t.Fatalf("renewed row: id renewed %v, state %s, sent %v", renewed.MemoryID != mid, renewed.State, renewed.SuspendSentAt != nil)
	}
	want := old
	want.MemoryID, want.SuspendSentAt = renewed.MemoryID, nil
	if !memoryRowsEqual(renewed, want) {
		t.Fatalf("renewed row %+v, want the old columns %+v", renewed, want)
	}
	if left := memoryRowsLeft(t, s); !slices.Equal(left, []string{renewed.MemoryID}) {
		t.Fatalf("rows %v, want only the renewed one", left)
	}
	newKey, err := s.OpenMemoryKey(ctx, own, sbx, renewed.MemoryID)
	if err != nil {
		t.Fatalf("the renewed key does not open: %v", err)
	}
	defer clear(newKey)
	if bytes.Equal(oldKey, newKey) {
		t.Fatal("the renewed row has the old key")
	}
	if _, err := s.OpenMemoryKey(ctx, own, sbx, mid); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("the old id: %v, want ErrNotFound", err)
	}
	// The new key is bound to the new id: the same sealed bytes under another
	// id do not open.
	genExec(t, s, `UPDATE memory_snapshots SET memory_id = $2 WHERE memory_id = $1`, renewed.MemoryID, "renamed")
	if _, err := s.OpenMemoryKey(ctx, own, sbx, "renamed"); !errors.Is(err, db.ErrMemoryKeyUnusable) {
		t.Fatalf("the renewed key under another id: %v, want ErrMemoryKeyUnusable", err)
	}
	genExec(t, s, `UPDATE memory_snapshots SET memory_id = $2 WHERE memory_id = $1`, "renamed", renewed.MemoryID)

	drops := memoryDropJobs(t, s)
	if len(drops) != 1 || drops[mid] != (db.MemoryDropPayload{NodeID: "node-a", MemoryID: mid}) {
		t.Fatalf("drop jobs %+v, want one for %s on node-a", drops, mid)
	}
	var refused *string
	if err := s.Pool().QueryRow(ctx, `SELECT memory_refused FROM sandboxes WHERE id = $1`, sbx).Scan(&refused); err != nil {
		t.Fatal(err)
	}
	if refused != nil {
		t.Fatalf("refusal %q recorded, want none", *refused)
	}

	// Renewing again needs the current id; a kept row is not renewed nor
	// marked sent.
	if _, err := s.RenewMemoryKey(ctx, own, sbx, mid); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("RenewMemoryKey of the old id: %v, want ErrNotFound", err)
	}
	if err := s.MarkMemoryKept(ctx, renewed.MemoryID, 4096, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkMemorySent(ctx, renewed.MemoryID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("MarkMemorySent of a kept row: %v, want ErrNotFound", err)
	}
	if _, err := s.RenewMemoryKey(ctx, own, sbx, renewed.MemoryID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("RenewMemoryKey of a kept row: %v, want ErrNotFound", err)
	}
	if left := memoryRowsLeft(t, s); !slices.Equal(left, []string{renewed.MemoryID}) {
		t.Fatalf("rows %v after the refused calls", left)
	}
}

// memoryRowsEqual compares two rows, times by their instant.
func memoryRowsEqual(a, b db.MemorySnapshot) bool {
	eqTime := func(x, y *time.Time) bool { return x == nil && y == nil || x != nil && y != nil && x.Equal(*y) }
	eqUUID := func(x, y *uuid.UUID) bool { return x == nil && y == nil || x != nil && y != nil && *x == *y }
	eqInt := func(x, y *int64) bool { return x == nil && y == nil || x != nil && y != nil && *x == *y }
	return a.MemoryID == b.MemoryID && a.OwnerID == b.OwnerID && a.SandboxID == b.SandboxID &&
		a.NodeID == b.NodeID && a.NodeKeyID == b.NodeKeyID && a.State == b.State &&
		eqInt(a.SizeBytes, b.SizeBytes) && a.CreatedAt.Equal(b.CreatedAt) && eqTime(a.KeptAt, b.KeptAt) &&
		a.ExpiresAt.Equal(b.ExpiresAt) && eqUUID(a.EnvironmentID, b.EnvironmentID) &&
		eqUUID(a.EnvironmentVersionID, b.EnvironmentVersionID) && a.GitAccess == b.GitAccess &&
		a.StopOperationID == b.StopOperationID && eqTime(a.SuspendSentAt, b.SuspendSentAt)
}

// TestMemorySentMigration (00040): up, down, up; the down drops
// suspend_sent_at and keeps the rows.
func TestMemorySentMigration(t *testing.T) {
	s, own := memoryStore(t)
	_, mid := memoryMake(t, s, memoryRowSpec{owner: own})
	if err := s.MarkMemorySent(t.Context(), mid); err != nil {
		t.Fatal(err)
	}
	version := hydrMigrationVersion(t, "_phase5_memory_sent.sql")
	column := `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()
		AND table_name = 'memory_snapshots' AND column_name = 'suspend_sent_at'`
	if count(t, s, column) != 1 {
		t.Fatal("no suspend_sent_at after up")
	}
	if _, err := phase1Provider(t, s).DownTo(t.Context(), version-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	if count(t, s, column) != 0 {
		t.Fatal("the down left suspend_sent_at")
	}
	if left := memoryRowsLeft(t, s); !slices.Equal(left, []string{mid}) {
		t.Fatalf("rows after the down: %v", left)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	row, ok, err := s.MemoryOf(t.Context(), own, memorySandboxOf(t, s, mid))
	if err != nil || !ok || row.SuspendSentAt != nil {
		t.Fatalf("row after up again: sent %v (present %v, %v), want unsent", row.SuspendSentAt != nil, ok, err)
	}
}

// memorySandboxOf is the sandbox of a snapshot row.
func memorySandboxOf(t *testing.T, s *db.Store, memoryID string) string {
	t.Helper()
	var id string
	if err := s.Pool().QueryRow(t.Context(), `SELECT sandbox_id FROM memory_snapshots WHERE memory_id = $1`, memoryID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}
