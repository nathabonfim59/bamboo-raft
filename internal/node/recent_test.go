package node

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// recentTestKeys returns n distinct valid manifest keys.
func recentTestKeys(t *testing.T, n int) []string {
	t.Helper()
	keys := make([]string, n)
	for i := range n {
		keys[i] = snapformat.ManifestKey(uuid.NewV7().String(), uint32(i))
	}
	return keys
}

// recentTestSandbox notes every key of these tests.
const recentTestSandbox = "bx_23456789"

// recentTestKeysOf returns the keys of entries.
func recentTestKeysOf(entries []storage.RecentManifest) []string {
	keys := make([]string, len(entries))
	for i, e := range entries {
		keys[i] = e.Key
	}
	return keys
}

// recentTestOpenStore opens a store over dataDir; the caller closes it.
func recentTestOpenStore(t *testing.T, dataDir string) *storage.Store {
	t.Helper()
	s, err := storage.Open(storage.Config{DataDir: dataDir, ImageDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// recentTestStore opens a store that the test's cleanup closes.
func recentTestStore(t *testing.T) *storage.Store {
	t.Helper()
	s := recentTestOpenStore(t, t.TempDir())
	t.Cleanup(func() { s.Close() })
	return s
}

// TestRecentManifestsNoteOrder: note puts every key first, most recent last.
func TestRecentManifestsNoteOrder(t *testing.T) {
	s := recentTestStore(t)
	r := newRecentManifests(s, quietLog())
	if got := r.list(); len(got) != 0 {
		t.Fatalf("a fresh MRU lists %v", got)
	}
	keys := recentTestKeys(t, 3)
	r.note(keys[0], recentTestSandbox)
	r.note(keys[1], recentTestSandbox)
	r.note(keys[2], recentTestSandbox)
	if got := r.list(); !slices.Equal(got, []string{keys[2], keys[1], keys[0]}) {
		t.Fatalf("list = %v, want %v", got, []string{keys[2], keys[1], keys[0]})
	}
}

// TestRecentManifestsDedupMovesToFront: noting a listed key moves it to the
// front instead of repeating it.
func TestRecentManifestsDedupMovesToFront(t *testing.T) {
	r := newRecentManifests(recentTestStore(t), quietLog())
	keys := recentTestKeys(t, 3)
	for _, k := range []string{keys[0], keys[1], keys[2], keys[1]} {
		r.note(k, recentTestSandbox)
	}
	if got := r.list(); !slices.Equal(got, []string{keys[1], keys[2], keys[0]}) {
		t.Fatalf("list = %v, want %v", got, []string{keys[1], keys[2], keys[0]})
	}
}

// TestRecentManifestsCapKeepsNewest: the list keeps at most 64 keys,
// dropping the oldest.
func TestRecentManifestsCapKeepsNewest(t *testing.T) {
	r := newRecentManifests(recentTestStore(t), quietLog())
	keys := recentTestKeys(t, storage.MaxRecentManifests+6)
	for _, k := range keys {
		r.note(k, recentTestSandbox)
	}
	got := r.list()
	if len(got) != storage.MaxRecentManifests {
		t.Fatalf("list has %d keys, want %d", len(got), storage.MaxRecentManifests)
	}
	want := slices.Clone(keys[len(keys)-storage.MaxRecentManifests:])
	slices.Reverse(want)
	if !slices.Equal(got, want) {
		t.Fatalf("list = %v, want the %d newest, most recent first", got, storage.MaxRecentManifests)
	}
}

// TestRecentManifestsPersistAcrossReload: a new MRU over the reopened store
// loads what the previous one noted.
func TestRecentManifestsPersistAcrossReload(t *testing.T) {
	dataDir := t.TempDir()
	keys := recentTestKeys(t, 2)
	s1 := recentTestOpenStore(t, dataDir)
	r1 := newRecentManifests(s1, quietLog())
	r1.note(keys[0], recentTestSandbox)
	r1.note(keys[1], recentTestSandbox)
	if err := s1.Close(); err != nil {
		t.Fatalf("close the first store: %v", err)
	}

	s2 := recentTestOpenStore(t, dataDir)
	t.Cleanup(func() { s2.Close() })
	r2 := newRecentManifests(s2, quietLog())
	if got := r2.list(); !slices.Equal(got, []string{keys[1], keys[0]}) {
		t.Fatalf("reloaded list = %v, want %v", got, []string{keys[1], keys[0]})
	}
}

// TestRecentManifestsCorruptFileStartsEmpty: an unreadable file is logged
// and treated as empty, and the next note replaces it.
func TestRecentManifestsCorruptFileStartsEmpty(t *testing.T) {
	s := recentTestStore(t)
	file := filepath.Join(s.DataDir(), "phase2", "recent-manifests.json")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	r := newRecentManifests(s, slog.New(slog.NewTextHandler(&logs, nil)))
	if got := r.list(); len(got) != 0 {
		t.Fatalf("a corrupt file gave the list %v", got)
	}
	if !strings.Contains(logs.String(), "recent manifests") {
		t.Errorf("logs = %q, want the unreadable-file warning", logs.String())
	}
	keys := recentTestKeys(t, 1)
	r.note(keys[0], recentTestSandbox)
	if got, err := s.ReadRecentManifests(); err != nil || !slices.Equal(recentTestKeysOf(got), keys) {
		t.Fatalf("after a note ReadRecentManifests = %v, %v; want %v", got, err, keys)
	}
}

// TestRecentManifestsPersistFailureLogged: a failed persist keeps the key in
// memory, is logged, and never becomes the caller's error (note returns
// nothing).
func TestRecentManifestsPersistFailureLogged(t *testing.T) {
	s := recentTestStore(t)
	var logs bytes.Buffer
	r := newRecentManifests(s, slog.New(slog.NewTextHandler(&logs, nil)))
	r.persist = func([]storage.RecentManifest) error { return errors.New("disk full") }
	keys := recentTestKeys(t, 1)
	r.note(keys[0], recentTestSandbox)
	if got := r.list(); !slices.Equal(got, keys) {
		t.Fatalf("list after a failed persist = %v, want %v", got, keys)
	}
	if !strings.Contains(logs.String(), "disk full") {
		t.Errorf("logs = %q, want the persist failure", logs.String())
	}
	if got, err := s.ReadRecentManifests(); err != nil || len(got) != 0 {
		t.Fatalf("the failed persist wrote %v, %v; want nothing", got, err)
	}
}

// TestNewSelfFenceSeconds: 0 and the 30..3600 range are accepted and
// reported; anything else refuses New (10..29 included: an idle healthy link
// is heard about every 20 s).
func TestNewSelfFenceSeconds(t *testing.T) {
	for _, secs := range []uint32{0, 30, 3600} {
		t.Run("accept", func(t *testing.T) {
			h := newHarness(t, harnessOptions{configure: func(cfg *Config) { cfg.SelfFenceSeconds = secs }})
			info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
			if err != nil {
				t.Fatalf("Info: %v", err)
			}
			if got := info.GetSelfFenceSeconds(); got != secs {
				t.Fatalf("Info.self_fence_seconds = %d, want %d", got, secs)
			}
		})
	}
	for _, secs := range []uint32{1, 10, 20, 29, 3601} {
		t.Run("refuse", func(t *testing.T) {
			_, err := New(t.Context(), Config{
				NodeID:              "node-test",
				DataDir:             t.TempDir(),
				ImageDir:            t.TempDir(),
				Capacity:            &nodev1.Resources{Vcpus: 1, MemoryMib: 1 << 20, DiskGib: 1},
				AllowUserNetworking: true,
				SelfFenceSeconds:    secs,
			})
			// The prefix, not a substring: the temporary directories in
			// other errors carry this test's name.
			if err == nil || !strings.HasPrefix(err.Error(), "node: SelfFenceSeconds ") {
				t.Fatalf("New with SelfFenceSeconds %d = %v, want a refusal", secs, err)
			}
		})
	}
}

// TestInfoReportsSelfFenceAndRecentManifests: Info reports the configured
// fence and a fresh copy of the MRU on every call.
func TestInfoReportsSelfFenceAndRecentManifests(t *testing.T) {
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) { cfg.SelfFenceSeconds = 60 }})
	keys := recentTestKeys(t, 2)
	h.mg.recent.note(keys[0], recentTestSandbox)
	h.mg.recent.note(keys[1], recentTestSandbox)
	want := []string{keys[1], keys[0]}
	info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := info.GetSelfFenceSeconds(); got != 60 {
		t.Fatalf("Info.self_fence_seconds = %d, want 60", got)
	}
	if !slices.Equal(info.GetRecentManifests(), want) {
		t.Fatalf("Info.recent_manifests = %v, want %v", info.GetRecentManifests(), want)
	}
	// A fresh slice per call: mutating one response never changes the next.
	info.RecentManifests[0] = "tampered"
	again, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("second Info: %v", err)
	}
	if !slices.Equal(again.GetRecentManifests(), want) {
		t.Fatalf("second Info.recent_manifests = %v, want %v", again.GetRecentManifests(), want)
	}
}

// TestRestoreNotesRecentManifest: an eager restore that reaches READY puts
// its manifest key at the front of Info.recent_manifests.
func TestRestoreNotesRecentManifest(t *testing.T) {
	env := restoreSetup(t, nil)
	key, _ := env.manifest(t, 1, map[uint64][]byte{1: restoreChunkData(3)}, nil, nil)
	vm, err := env.restore(t.Context(), maintTestID, key, 1)
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("CreateVM from_manifest = %v, %v; want READY", vm.GetState(), err)
	}
	info, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := info.GetRecentManifests(); len(got) == 0 || got[0] != key {
		t.Fatalf("Info.recent_manifests = %v, want %q first", got, key)
	}
	// A fresh slice per call, even for a restored key.
	info.RecentManifests[0] = "tampered"
	again, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("second Info: %v", err)
	}
	if got := again.GetRecentManifests(); len(got) == 0 || got[0] != key {
		t.Fatalf("second Info.recent_manifests = %v, want %q first", got, key)
	}
}

// TestFailedRestoreDoesNotNoteRecentManifest: a restore that fails before
// READY never notes its key (a failed boot is not a restore that reached
// READY).
func TestFailedRestoreDoesNotNoteRecentManifest(t *testing.T) {
	env := restoreSetup(t, nil)
	env.newDisk = func() *restoreTestDisk {
		return &restoreTestDisk{size: 1 << 30, writeErr: errors.New("nbd: write: EIO")}
	}
	key, _ := env.manifest(t, 1, map[uint64][]byte{1: restoreChunkData(8)}, nil, nil)
	if _, err := env.restore(t.Context(), maintTestID, key, 1); status.Code(err) != codes.Internal {
		t.Fatalf("CreateVM from_manifest = %v, want INTERNAL", err)
	}
	info, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := info.GetRecentManifests(); len(got) != 0 {
		t.Fatalf("a failed restore noted %v", got)
	}
}

// TestStartVMDoesNotNoteRestoreManifestAgain: a VM created from manifest A
// keeps v.restore for its whole life, but only the create boot that reached
// READY is a restore for D14. A later StartVM must not move A back in front
// of a manifest B written after it.
func TestStartVMDoesNotNoteRestoreManifestAgain(t *testing.T) {
	env := restoreSetup(t, nil)
	keyA, _ := env.manifest(t, 1, map[uint64][]byte{1: restoreChunkData(2)}, nil, nil)
	if _, err := env.restore(t.Context(), maintTestID, keyA, 1); err != nil {
		t.Fatalf("CreateVM from_manifest: %v", err)
	}
	// Stop the restored VM and snapshot it in a maintenance session, so B is
	// the newest manifest (the maintenance fake answers the stopped cut).
	if _, err := env.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: maintTestID, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	cutEnv := &snapvmStoppedEnv{fq: env.qmp}
	healthy := bitmapHealthy()
	env.qmp.mu.Lock()
	env.qmp.bitmap = &healthy
	env.qmp.hook = cutEnv.hook
	env.qmp.mu.Unlock()
	env.h.mg.openCutDisk = func(context.Context, cutDiskOptions) (cutDisk, error) {
		return &snapvmDisk{size: uint64(defaultTestBaseGiB) << 30, content: map[uint64]byte{2: 9}, allocated: []uint64{2}}, nil
	}
	genB, err := env.h.mg.SnapshotVM(t.Context(), &nodev1.SnapshotVMRequest{
		SandboxId: maintTestID, ChainId: uuid.NewV7().String(), Generation: 0,
	})
	if err != nil {
		t.Fatalf("SnapshotVM of the restored VM: %v", err)
	}
	keyB := genB.GetManifestKey()
	if _, err := env.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: maintTestID}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	info, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := info.GetRecentManifests(); len(got) == 0 || got[0] != keyB {
		t.Fatalf("Info.recent_manifests = %v, want %q first: the start re-noted the old source %q", got, keyB, keyA)
	}
}

// TestSnapshotNotesRecentManifest: a live snapshot puts the manifest it
// wrote at the front of Info.recent_manifests.
func TestSnapshotNotesRecentManifest(t *testing.T) {
	env := snapvmSetup(t, nil)
	gen, err := env.snapshot(t, 0, uuid.NewV7().String(), nil)
	if err != nil {
		t.Fatalf("SnapshotVM: %v", err)
	}
	info, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := info.GetRecentManifests(); len(got) == 0 || got[0] != gen.GetManifestKey() {
		t.Fatalf("Info.recent_manifests = %v, want %q first", got, gen.GetManifestKey())
	}
}

// TestStoppedSnapshotNotesRecentManifest: a STOPPED VM's snapshot also notes
// the manifest it wrote.
func TestStoppedSnapshotNotesRecentManifest(t *testing.T) {
	env := snapvmStoppedSetup(t)
	healthy := bitmapHealthy()
	env.fq.mu.Lock()
	env.fq.bitmap = &healthy
	env.fq.mu.Unlock()
	gen, err := env.h.mg.SnapshotVM(t.Context(), &nodev1.SnapshotVMRequest{
		SandboxId: maintTestID, ChainId: uuid.NewV7().String(), Generation: 0,
	})
	if err != nil {
		t.Fatalf("SnapshotVM of a STOPPED VM: %v", err)
	}
	info, err := env.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := info.GetRecentManifests(); len(got) == 0 || got[0] != gen.GetManifestKey() {
		t.Fatalf("Info.recent_manifests = %v, want %q first", got, gen.GetManifestKey())
	}
}
