package lifecycle_test

// Prefetch end to end: a lazy restore's read order is learned once into the
// generation's, the sandbox's and (for the owner's own restore) the saved
// snapshot's list, and the next restore sends it, filtered to the manifest
// being restored, as prefetch_chunks. PostgreSQL plus nodefakes sharing one
// memstore, reached through nodelink and the gateway; they skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).
//
// The fake node reports the prefetch list first and then the remaining data
// entries in index order, so a restore that sent no list learns index order;
// the tests seed a different stored list (what guest reads would have taught)
// with SQL to tell "sent exactly the list" from "sent nothing".

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// pfBoot boots a sandbox on nodeID whose disk holds a 1 MiB file, nine MiB of
// zeroes and a 5 MiB file: its tar covers several data chunks and a zero
// chunk between them.
func pfBoot(t *testing.T, r *rsmEnv, nodeID string) db.Sandbox {
	t.Helper()
	sbx := r.bootWithNote(t, nodeID, "prefetch source")
	dir := filepath.Dir(rsmNotePath(r.nodes[nodeID], sbx.ID))
	fill := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(i%251) + 1
		}
		return b
	}
	for name, content := range map[string][]byte{
		"a.bin": fill(1 << 20), "b.bin": make([]byte, 9<<20), "c.bin": fill(5 << 20),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return sbx
}

// pfEntries reads the manifest and returns its data and zero entry indexes.
func pfEntries(t *testing.T, mem objstore.Store, key string) (data, zero []uint32) {
	t.Helper()
	rc, err := mem.Get(t.Context(), key, 0, -1)
	if err != nil {
		t.Fatalf("read manifest %s: %v", key, err)
	}
	defer rc.Close()
	raw, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	m, err := snapformat.DecodeManifest(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range m.Chunks {
		if e.Zero {
			zero = append(zero, uint32(e.Index))
		} else {
			data = append(data, uint32(e.Index))
		}
	}
	return data, zero
}

// pfSave inserts the ready, generation-backed saved snapshot name for gen and
// returns its row id. It is what a finished save leaves.
func pfSave(t *testing.T, r *rsmEnv, name string, sbx db.Sandbox, gen db.Generation) uuid.UUID {
	t.Helper()
	id := uuid.NewV7()
	if _, err := r.store.Pool().Exec(t.Context(), `
		INSERT INTO saved_snapshots (id, owner_id, name, sandbox_id, status, artifact_id, generation,
			machine_type, disk_gib, node_id, is_current, ready_at, generation_id, size_bytes)
		VALUES ($1, $2, $3, $4, 'ready', $5, 1, 'small', 1, NULL, true, now(), $6, $7)`,
		id, r.own, name, sbx.ID, "snap-"+strings.ReplaceAll(uuid.NewV7().String(), "-", ""),
		gen.ID, int64(gen.DiskBytes)); err != nil {
		t.Fatalf("insert saved snapshot: %v", err)
	}
	return id
}

// pfList reads a stored read order: the query returns one bytea.
func pfList(t *testing.T, r *rsmEnv, query string, args ...any) []uint32 {
	t.Helper()
	var b []byte
	if err := r.store.Pool().QueryRow(t.Context(), query, args...).Scan(&b); err != nil {
		t.Fatalf("read stored list (%s): %v", query, err)
	}
	order, err := db.DecodeReadOrder(b)
	if err != nil {
		t.Fatalf("stored list is not a valid read order: %v", err)
	}
	return order
}

func pfGenList(t *testing.T, r *rsmEnv, id uuid.UUID) []uint32 {
	return pfList(t, r, `SELECT read_order FROM snapshots WHERE id = $1`, id)
}

func pfSavedList(t *testing.T, r *rsmEnv, id uuid.UUID) []uint32 {
	return pfList(t, r, `SELECT read_order FROM saved_snapshots WHERE id = $1`, id)
}

func pfSandboxList(t *testing.T, r *rsmEnv, id string) []uint32 {
	return pfList(t, r, `SELECT read_order FROM sandboxes WHERE id = $1`, id)
}

func pfSetList(t *testing.T, r *rsmEnv, query string, order []uint32, id any) {
	t.Helper()
	b, err := db.EncodeReadOrder(order)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.store.Pool().Exec(t.Context(), query, b, id); err != nil {
		t.Fatalf("seed list: %v", err)
	}
}

func pfLearnedAt(t *testing.T, r *rsmEnv, id string) *time.Time {
	t.Helper()
	var at *time.Time
	if err := r.store.Pool().QueryRow(t.Context(),
		`SELECT read_order_learned_at FROM sandboxes WHERE id = $1`, id).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

// pfCreate creates one sandbox on nodeID restoring gen as the saved snapshot
// savedID (share is the share code row for a deploy by another account).
func pfCreate(t *testing.T, r *rsmEnv, owner uuid.UUID, nodeID string, gen db.Generation, savedID uuid.UUID, share string) db.Sandbox {
	t.Helper()
	res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: owner, MachineType: "small", Name: "from-saved", NodeID: nodeID,
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 3,
		FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID, SavedSnapshotID: &savedID, ShareID: share,
	})
	if err != nil {
		t.Fatalf("create from saved snapshot: %v", err)
	}
	return res.Sandbox
}

// pfProvision runs one provision job and returns the sandbox, which must be
// READY.
func pfProvision(t *testing.T, r *rsmEnv, owner uuid.UUID, id string) db.Sandbox {
	t.Helper()
	if !mustProcess(t, r.w) {
		t.Fatal("provision job not claimed")
	}
	sbx := r.sandbox(t, owner, id)
	if sbx.State != db.StateReady {
		t.Fatalf("restored sandbox state = %s (%s), want ready", sbx.State, sbx.ErrorReason)
	}
	return sbx
}

// pfSent returns the prefetch lists of the manifest CreateVM calls for
// sandboxID on n, in call order.
func pfSent(n *rsmNode, sandboxID string) [][]uint32 {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out [][]uint32
	for _, c := range n.creates {
		if c.GetSandboxId() == sandboxID && c.GetFromManifest() != "" {
			out = append(out, slices.Clone(c.GetPrefetchChunks()))
		}
	}
	return out
}

// pfHydrate waits for the sandbox's VM on n to hydrate and runs the watcher,
// which learns the final read order before it records the hydration.
func pfHydrate(t *testing.T, r *rsmEnv, n *rsmNode, owner uuid.UUID, id string) {
	t.Helper()
	hydrWaitHydrated(t, n, id)
	hydrWatch(t, r, 1)
	if got := r.sandbox(t, owner, id); got.HydrationPending {
		t.Fatalf("%s still pending after the watcher", id)
	}
}

// TestPrefetchLearnAndSend covers learning and sending end to end:
//   - the first restore of a saved snapshot sends nothing and teaches its
//     read order to the generation G, the sandbox S and the saved snapshot V,
//     once (a second learn of the same restore is a no-op);
//   - the second create from V sends exactly V's list, and the node's read
//     order starts with it;
//   - a batch of five sends it on every sandbox (count: 5);
//   - a share-code deploy by another account sends V's list but never changes
//     V, while it still teaches G and its own sandbox.
func TestPrefetchLearnAndSend(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": 300 * time.Millisecond}, "node-a", "node-b")
	b := r.nodes["node-b"]
	src := pfBoot(t, r, "node-a")
	gen := hydrSnapshot(t, r, src)
	data, zero := pfEntries(t, r.mem, gen.ManifestKey)
	if len(data) < 3 || len(zero) < 1 {
		t.Fatalf("source manifest data=%v zero=%v: want at least 3 data entries and a zero entry", data, zero)
	}
	saved := pfSave(t, r, "web", src, gen)

	// First restore: no stored list, nothing sent.
	s1 := pfCreate(t, r, r.own, "node-b", gen, saved, "")
	pfProvision(t, r, r.own, s1.ID)
	if sent := pfSent(b, s1.ID); len(sent) != 1 || len(sent[0]) != 0 {
		t.Fatalf("first restore sent %v, want a CreateVM without a prefetch list", sent)
	}
	if at := pfLearnedAt(t, r, s1.ID); at != nil {
		t.Fatalf("read_order_learned_at = %v before hydration", at)
	}
	pfHydrate(t, r, b, r.own, s1.ID)
	if got := pfGenList(t, r, gen.ID); !slices.Equal(got, data) {
		t.Fatalf("generation list = %v, want the data entries %v", got, data)
	}
	if got := pfSandboxList(t, r, s1.ID); !slices.Equal(got, data) {
		t.Fatalf("sandbox list = %v, want %v", got, data)
	}
	if got := pfSavedList(t, r, saved); !slices.Equal(got, data) {
		t.Fatalf("saved snapshot list = %v, want %v", got, data)
	}
	if pfLearnedAt(t, r, s1.ID) == nil {
		t.Fatal("read_order_learned_at not set after learning")
	}

	// Learning twice for the same restore is a no-op.
	s1row := r.sandbox(t, r.own, s1.ID)
	learned, err := r.store.LearnReadOrder(t.Context(), db.LearnReadOrderParams{
		Owner: r.own, SandboxID: s1.ID, NodeID: "node-b", LifecycleGeneration: s1row.LifecycleGeneration,
		SourceGenerationID: gen.ID, ReadOrder: []uint32{data[len(data)-1], 99},
	})
	if err != nil || learned {
		t.Fatalf("second learn = %v, %v; want a no-op", learned, err)
	}
	if got := pfGenList(t, r, gen.ID); !slices.Equal(got, data) {
		t.Fatalf("generation list after a second learn = %v, want %v", got, data)
	}

	// What guest reads would have taught: the last data entry first.
	taught := slices.Clone(data)
	slices.Reverse(taught)
	pfSetList(t, r, `UPDATE saved_snapshots SET read_order = $1 WHERE id = $2`, taught, saved)

	// (c) The second create from V sends exactly V's list.
	s2 := pfCreate(t, r, r.own, "node-b", gen, saved, "")
	pfProvision(t, r, r.own, s2.ID)
	if sent := pfSent(b, s2.ID); len(sent) != 1 || !slices.Equal(sent[0], taught) {
		t.Fatalf("second restore sent %v, want exactly %v", sent, taught)
	}
	if r.logs.count(`msg="restore prefetch"`) == 0 {
		t.Fatal("no 'restore prefetch' log line")
	}
	if got := hydrVM(t, b, s2.ID).GetHydration().GetReadOrder(); len(got) > 0 && !slices.Equal(got[:min(len(got), len(taught))], taught[:min(len(got), len(taught))]) {
		t.Fatalf("node read order %v does not start with the sent list %v", got, taught)
	}
	pfHydrate(t, r, b, r.own, s2.ID)
	if got := pfSandboxList(t, r, s2.ID); !slices.Equal(got, taught) {
		t.Fatalf("second sandbox list = %v, want %v (the sent list first)", got, taught)
	}
	if got := pfGenList(t, r, gen.ID); !slices.Equal(got, taught) {
		t.Fatalf("generation list = %v, want the newer order %v first", got, taught)
	}

	// (g) count: 5 sends the list on all five.
	ps := make([]db.CreateSandboxParams, 5)
	for i := range ps {
		ps[i] = db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "batch", NodeID: "node-b",
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 3,
			FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID, SavedSnapshotID: &saved,
		}
	}
	batch, err := r.store.CreateSandboxes(t.Context(), ps)
	if err != nil {
		t.Fatalf("create batch: %v", err)
	}
	for _, res := range batch {
		pfProvision(t, r, r.own, res.Sandbox.ID)
		if sent := pfSent(b, res.Sandbox.ID); len(sent) != 1 || !slices.Equal(sent[0], taught) {
			t.Fatalf("batch sandbox %s sent %v, want %v", res.Sandbox.ID, sent, taught)
		}
	}
	// Let the batch hydrate and teach before V is seeded again: the owner's
	// own restores of V teach V.
	for _, res := range batch {
		hydrWaitHydrated(t, b, res.Sandbox.ID)
	}
	hydrWatch(t, r, len(batch))

	// A share-code deploy uses V's list and does not teach it.
	pfSetList(t, r, `UPDATE saved_snapshots SET read_order = $1 WHERE id = $2`, taught[:1], saved)
	share, _, err := r.store.CreateSnapshotShare(t.Context(), r.own, "web")
	if err != nil {
		t.Fatalf("create share: %v", err)
	}
	guest := r.owner(t)
	s3 := pfCreate(t, r, guest, "node-b", gen, saved, share.ID)
	pfProvision(t, r, guest, s3.ID)
	if sent := pfSent(b, s3.ID); len(sent) != 1 || !slices.Equal(sent[0], taught[:1]) {
		t.Fatalf("share deploy sent %v, want V's list %v", sent, taught[:1])
	}
	hydrWaitHydrated(t, b, s3.ID)
	hydrWatch(t, r, 1)
	if got := pfSavedList(t, r, saved); !slices.Equal(got, taught[:1]) {
		t.Fatalf("saved snapshot list after a share deploy = %v, want it unchanged %v", got, taught[:1])
	}
	own3 := pfSandboxList(t, r, s3.ID)
	if len(own3) != len(data) || own3[0] != taught[0] {
		t.Fatalf("share deployer's own list = %v, want the full order starting %d", own3, taught[0])
	}
}

// TestPrefetchResumeElsewhereFiltersLineage: a stopped sandbox resumes on
// another node from its final generation. Its lineage list holds an index of a
// zero entry, an index that is no entry of that manifest and a repeat-free
// order of the data entries; the node receives only the data entries, in
// order, and the restore is READY (a forged list never fails a restore).
func TestPrefetchResumeElsewhereFiltersLineage(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": time.Hour}, "node-a", "node-b")
	b := r.nodes["node-b"]
	sbx := pfBoot(t, r, "node-a")
	r.stop(t, sbx.ID)
	final, ok, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("final generation: %v, %v", ok, err)
	}
	data, zero := pfEntries(t, r.mem, final.ManifestKey)
	if len(data) < 3 || len(zero) < 1 {
		t.Fatalf("final manifest data=%v zero=%v: want at least 3 data entries and a zero entry", data, zero)
	}
	forged := []uint32{data[2], zero[0], 99999, data[0], data[1]}
	pfSetList(t, r, `UPDATE sandboxes SET read_order = $1 WHERE id = $2`, forged, sbx.ID)

	// The sandbox taught an earlier restore: the admission resets the marker.
	if _, err := r.store.Pool().Exec(t.Context(),
		`UPDATE sandboxes SET read_order_learned_at = now() WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	r.fill(t, "node-a")
	if p := r.payload(t, r.resume(t, sbx.ID).Job); p.NodeID != "node-b" || p.FromManifest != final.ManifestKey {
		t.Fatalf("resume payload = %+v, want node-b from %s", p, final.ManifestKey)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateReady || derefString(got.NodeID) != "node-b" {
		t.Fatalf("after resume elsewhere: state=%s (%s) node=%v, want ready on node-b", got.State, got.ErrorReason, got.NodeID)
	}
	want := []uint32{data[2], data[0], data[1]}
	if sent := pfSent(b, sbx.ID); len(sent) != 1 || !slices.Equal(sent[0], want) {
		t.Fatalf("resume elsewhere sent %v, want the lineage list filtered to data entries: %v", sent, want)
	}
	if got.HydratedAt != nil || !got.HydrationPending {
		t.Fatalf("pending=%v hydrated_at=%v after a lazy resume", got.HydrationPending, got.HydratedAt)
	}
	if at := pfLearnedAt(t, r, sbx.ID); at != nil {
		t.Fatalf("read_order_learned_at = %v after a new restore admission, want it reset", at)
	}
}

// pfFailingManifests is an object store whose manifest reads fail, so the
// lifecycle role cannot filter a prefetch list. The node's own store is the
// plain one.
type pfFailingManifests struct{ objstore.Store }

func (s pfFailingManifests) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if strings.HasPrefix(key, snapformat.ManifestPrefix) {
		return nil, io.ErrUnexpectedEOF
	}
	return s.Store.Get(ctx, key, off, n)
}

// TestPrefetchManifestReadFailureRestoresWithoutList: when the lifecycle role
// cannot read the manifest, the restore still succeeds, without a prefetch
// list, and the failure is logged once.
func TestPrefetchManifestReadFailureRestoresWithoutList(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": time.Hour}, "node-a", "node-b")
	b := r.nodes["node-b"]
	src := pfBoot(t, r, "node-a")
	gen := hydrSnapshot(t, r, src)
	saved := pfSave(t, r, "web", src, gen)
	pfSetList(t, r, `UPDATE saved_snapshots SET read_order = $1 WHERE id = $2`, []uint32{0, 1}, saved)

	logs := &genLogBuffer{}
	blind := genWorker(t, r.lifecycleEnv, r.store, pfFailingManifests{r.mem}, lifecycle.Options{
		Placer: r.sched,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	s := pfCreate(t, r, r.own, "node-b", gen, saved, "")
	if !mustProcess(t, blind) {
		t.Fatal("provision job not claimed")
	}
	if got := r.sandbox(t, r.own, s.ID); got.State != db.StateReady {
		t.Fatalf("state = %s (%s), want ready: a prefetch never fails a restore", got.State, got.ErrorReason)
	}
	if sent := pfSent(b, s.ID); len(sent) != 1 || len(sent[0]) != 0 {
		t.Fatalf("sent %v, want a CreateVM without a list", sent)
	}
	if n := logs.count("manifest unreadable"); n != 1 {
		t.Fatalf("%d manifest warnings, want 1", n)
	}
}
