package storage

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// lazystateState is a valid lazy.State over a manifest of n chunks.
func lazystateState(n uint64) *lazy.State {
	return &lazy.State{
		Version:     lazy.StateVersion,
		ManifestKey: snapformat.ManifestKey("0190a8c4-7d3f-7000-8000-000000000001", 2),
		Prefetch:    []uint32{3, 1},
		Fetched:     lazy.NewBitset(n),
	}
}

func TestLazyStateRoundTrip(t *testing.T) {
	s, id := phase2TestVM(t, nil)
	if st, ok, err := s.ReadLazyState(id); st != nil || ok || err != nil {
		t.Fatalf("ReadLazyState of a VM without lazy.json = %v, %t, %v", st, ok, err)
	}
	if _, err := s.LazyManifest(id); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("LazyManifest without one = %v; want ErrNotExist", err)
	}
	want := lazystateState(4)
	want.Fetched.Set(2)
	if err := s.WriteLazyState(id, want); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.ReadLazyState(id)
	if err != nil || !ok {
		t.Fatalf("ReadLazyState = %t, %v", ok, err)
	}
	if got.ManifestKey != want.ManifestKey || got.Fetched.Count() != 1 || !got.Fetched.Has(2) || len(got.Prefetch) != 2 {
		t.Errorf("ReadLazyState = %+v", got)
	}
	info, err := os.Stat(filepath.Join(s.VMDir(id), lazyStateName))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("lazy.json mode = %v, %v; want 0600", info.Mode(), err)
	}

	src := []byte("source manifest bytes")
	if err := s.WriteLazyManifest(id, src); err != nil {
		t.Fatal(err)
	}
	if b, err := s.LazyManifest(id); err != nil || !bytes.Equal(b, src) {
		t.Errorf("LazyManifest = %q, %v", b, err)
	}
}

func TestLazyStateBounds(t *testing.T) {
	s, id := phase2TestVM(t, nil)
	if err := s.WriteLazyManifest(id, make([]byte, snapformat.MaxManifestBytes+1)); err == nil {
		t.Error("WriteLazyManifest accepted a manifest over the bound")
	}
	if err := os.WriteFile(filepath.Join(s.VMDir(id), lazyManifestName), make([]byte, snapformat.MaxManifestBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LazyManifest(id); !errors.Is(err, ErrPhase2StateCorrupt) {
		t.Errorf("LazyManifest over the bound = %v; want ErrPhase2StateCorrupt", err)
	}
	if err := s.WriteLazyState(id, &lazy.State{Version: lazy.StateVersion}); err == nil {
		t.Error("WriteLazyState accepted a state without a bitset")
	}
	for name, raw := range map[string][]byte{
		"not json":  []byte("{"),
		"too large": make([]byte, lazy.MaxStateBytes+1),
	} {
		if err := os.WriteFile(filepath.Join(s.VMDir(id), lazyStateName), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.ReadLazyState(id); !errors.Is(err, ErrPhase2StateCorrupt) {
			t.Errorf("%s: ReadLazyState = %v; want ErrPhase2StateCorrupt", name, err)
		}
	}
}

// TestCommitReadyLazyHydrating: CommitReady leaves the hydration time unset
// while lazy.json says the VM is not hydrated, CommitHydrated sets it once,
// and a VM whose lazy state is hydrated already gets that state's time, not
// the READY time.
func TestCommitReadyLazyHydrating(t *testing.T) {
	s, id := phase2TestVM(t, nil)
	st := lazystateState(4)
	if err := s.WriteLazyState(id, st); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CommitReady(id, 1000); err != nil {
		t.Fatal(err)
	}
	meta, err := s.ReadVM(id)
	if err != nil {
		t.Fatal(err)
	}
	if meta.StartedAtUnixMs != 1000 || meta.HydratedAtUnixMs != 0 {
		t.Fatalf("after CommitReady while hydrating: started %d hydrated %d; want 1000, 0", meta.StartedAtUnixMs, meta.HydratedAtUnixMs)
	}
	if err := s.CommitHydrated(id, 0); err == nil {
		t.Error("CommitHydrated accepted a zero time")
	}
	if err := s.CommitHydrated(id, 2000); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitHydrated(id, 3000); err != nil {
		t.Fatal(err)
	}
	if meta, _ = s.ReadVM(id); meta.HydratedAtUnixMs != 2000 {
		t.Errorf("hydrated at %d after CommitHydrated(2000), (3000); want 2000", meta.HydratedAtUnixMs)
	}

	// lazy.json is recorded before vm.json: a READY between the two keeps
	// the time of the hydration, also when CommitHydrated follows.
	s2, id2 := phase2TestVM(t, nil)
	st.Hydrated, st.HydratedAtUnixMs, st.ReadOrderFinal = true, 5, true
	if err := s2.WriteLazyState(id2, st); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.CommitReady(id2, 1000); err != nil {
		t.Fatal(err)
	}
	if err := s2.CommitHydrated(id2, 5); err != nil {
		t.Fatal(err)
	}
	if meta, _ := s2.ReadVM(id2); meta.StartedAtUnixMs != 1000 || meta.HydratedAtUnixMs != 5 {
		t.Errorf("hydrated lazy VM after CommitReady(1000): started %d hydrated %d; want 1000 and lazy.json's 5", meta.StartedAtUnixMs, meta.HydratedAtUnixMs)
	}

	// A corrupt lazy.json fails CommitReady instead of claiming hydration.
	s3, id3 := phase2TestVM(t, nil)
	if err := os.WriteFile(filepath.Join(s3.VMDir(id3), lazyStateName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s3.CommitReady(id3, 1000); !errors.Is(err, ErrPhase2StateCorrupt) {
		t.Errorf("CommitReady with a corrupt lazy.json = %v; want ErrPhase2StateCorrupt", err)
	}
}

func TestOverlayBackingName(t *testing.T) {
	s, _ := phase2TestVM(t, nil)
	if got, want := s.OverlayBackingName("img-v0"), filepath.Join(s.ImagePath("img-v0"), "root.qcow2"); got != want {
		t.Errorf("OverlayBackingName = %q, want %q", got, want)
	}
}
