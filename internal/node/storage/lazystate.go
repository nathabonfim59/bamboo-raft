package storage

import (
	"errors"
	"fmt"
	"io/fs"

	"github.com/nathabonfim59/bamboo-raft/internal/node/lazy"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Lazy restore files of a VM (decision D9), next to vm.json: they live and
// die with the VM's directory. lazy-manifest is the SOURCE manifest the lazy
// layer serves for the whole hydration (last-manifest moves on with
// snapshots); lazy.json is the lazy.State that resumes it.
const (
	lazyStateName    = "lazy.json"
	lazyManifestName = "lazy-manifest"
	// LazySocketName is the lazy export's socket: vms/<id>/control/ for a
	// jailed QEMU (/control/lazy.sock inside the jail), vms/<id>/ otherwise.
	LazySocketName = "lazy.sock"
)

// WriteLazyManifest stores the source manifest's object bytes of a lazily
// restored VM, atomically. At most snapformat.MaxManifestBytes.
func (s *Store) WriteLazyManifest(id string, encoded []byte) error {
	if len(encoded) > snapformat.MaxManifestBytes {
		return fmt.Errorf("storage: vm %s: lazy manifest is %d bytes, at most %d", id, len(encoded), snapformat.MaxManifestBytes)
	}
	return s.writeVMFile(id, lazyManifestName, encoded)
}

// LazyManifest returns the stored source manifest bytes. A VM without one
// wraps fs.ErrNotExist; one over snapformat.MaxManifestBytes or not a
// regular file wraps ErrPhase2StateCorrupt. The caller re-validates the
// bytes (lazy.DecodeSourceManifest).
func (s *Store) LazyManifest(id string) ([]byte, error) {
	return s.readVMFile(id, lazyManifestName, snapformat.MaxManifestBytes)
}

// WriteLazyState stores st as the VM's lazy.json, atomically (mode 0600).
func (s *Store) WriteLazyState(id string, st *lazy.State) error {
	raw, err := lazy.MarshalState(st)
	if err != nil {
		return fmt.Errorf("storage: vm %s: %w", id, err)
	}
	return s.writeVMFile(id, lazyStateName, raw)
}

// ReadLazyState returns the VM's lazy.json; ok is false when it has none (it
// was not restored lazily). A file over lazy.MaxStateBytes or that does not
// decode wraps ErrPhase2StateCorrupt. It is not checked against the
// manifest: the caller runs State.Check.
func (s *Store) ReadLazyState(id string) (st *lazy.State, ok bool, err error) {
	raw, err := s.readVMFile(id, lazyStateName, lazy.MaxStateBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	st, err = lazy.UnmarshalState(raw)
	if err != nil {
		return nil, false, fmt.Errorf("storage: vm %s: %s: %w: %w", id, lazyStateName, ErrPhase2StateCorrupt, err)
	}
	return st, true, nil
}

// CommitHydrated records in vm.json that a lazily restored VM became
// hydrated at hydratedAtUnixMs (lazy.json says so first). A VM already
// hydrated keeps its first time.
func (s *Store) CommitHydrated(id string, hydratedAtUnixMs int64) error {
	if hydratedAtUnixMs <= 0 {
		return fmt.Errorf("storage: vm %s: hydration timestamp %d is invalid", id, hydratedAtUnixMs)
	}
	meta, err := s.ReadVM(id)
	if err != nil {
		return err
	}
	if meta.HydratedAtUnixMs != 0 {
		return nil
	}
	meta.HydratedAtUnixMs = hydratedAtUnixMs
	return s.writeManifest(meta)
}

// OverlayBackingName is the backing file name a VM overlay of imageID
// stores in its qcow2 header (CreateVM): block-stream's backing-file when
// the lazy layer below the overlay is dropped.
func (s *Store) OverlayBackingName(imageID string) string {
	return s.imageBaseName(imageID)
}
