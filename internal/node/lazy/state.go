package lazy

import (
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// StateVersion is the State format version this package writes and reads.
const StateVersion = 1

// Limits on a persisted State.
const (
	// MaxPrefetch bounds State.Prefetch (the contract's prefetch list limit).
	MaxPrefetch = 65536
	// MaxStateBytes bounds an encoded State.
	MaxStateBytes = 1 << 20
)

// State is the durable record of a lazily restored VM, stored by the node
// (as MarshalState bytes) so a restart resumes where it stopped.
type State struct {
	Version     int    `json:"version"`
	ManifestKey string `json:"manifestKey"`
	// Prefetch is the restore request's prefetch list (chunk indexes).
	Prefetch []uint32 `json:"prefetch,omitempty"`
	// ReadOrder and ReadOrderFinal are the Recorder's output.
	ReadOrder      []uint32 `json:"readOrder,omitempty"`
	ReadOrderFinal bool     `json:"readOrderFinal,omitzero"`
	// Fetched has a bit per chunk position of the manifest, set for data
	// entries whose chunk was fetched before.
	Fetched          *Bitset `json:"fetched"`
	Hydrated         bool    `json:"hydrated,omitzero"`
	HydratedAtUnixMs int64   `json:"hydratedAtUnixMs,omitzero"`
}

// Check reports whether s is consistent with manifest m.
func (s *State) Check(m *snapformat.Manifest) error {
	if s.Version != StateVersion {
		return fmt.Errorf("lazy: state version %d, want %d", s.Version, StateVersion)
	}
	chain, gen, err := snapformat.ParseManifestKey(s.ManifestKey)
	if err != nil {
		return fmt.Errorf("lazy: state: %w", err)
	}
	if chain != m.ChainID || gen != m.Generation {
		return fmt.Errorf("lazy: state is for manifest %q, not chain %s generation %d", s.ManifestKey, m.ChainID, m.Generation)
	}
	if s.Fetched == nil {
		return errors.New("lazy: state without fetched bitset")
	}
	if s.Fetched.Len() != m.NumChunks() {
		return fmt.Errorf("lazy: fetched bitset has %d bits, manifest has %d chunks", s.Fetched.Len(), m.NumChunks())
	}
	var fetchedData uint64
	for _, e := range m.Chunks {
		if !e.Zero && s.Fetched.Has(e.Index) {
			fetchedData++
		}
	}
	if fetchedData != s.Fetched.Count() {
		return errors.New("lazy: fetched bits set on chunks that are not data entries")
	}
	if len(s.ReadOrder) > MaxReadOrder {
		return fmt.Errorf("lazy: read order has %d entries, at most %d", len(s.ReadOrder), MaxReadOrder)
	}
	seen := make(map[uint32]struct{}, len(s.ReadOrder))
	for _, i := range s.ReadOrder {
		e, ok := m.Lookup(uint64(i))
		if !ok || e.Zero {
			return fmt.Errorf("lazy: read order chunk %d is not a data entry", i)
		}
		if _, dup := seen[i]; dup {
			return fmt.Errorf("lazy: read order repeats chunk %d", i)
		}
		seen[i] = struct{}{}
	}
	if len(s.Prefetch) > MaxPrefetch {
		return fmt.Errorf("lazy: prefetch has %d entries, at most %d", len(s.Prefetch), MaxPrefetch)
	}
	clear(seen)
	for _, i := range s.Prefetch {
		if _, ok := m.Lookup(uint64(i)); !ok {
			return fmt.Errorf("lazy: prefetch chunk %d is not an entry of the manifest", i)
		}
		if _, dup := seen[i]; dup {
			return fmt.Errorf("lazy: prefetch repeats chunk %d", i)
		}
		seen[i] = struct{}{}
	}
	if s.Hydrated != (s.HydratedAtUnixMs != 0) {
		return errors.New("lazy: state hydrated and hydratedAtUnixMs disagree")
	}
	if s.Hydrated && !s.ReadOrderFinal {
		return errors.New("lazy: state is hydrated but its read order is not final")
	}
	return nil
}

// MarshalState encodes s for storage (at most MaxStateBytes). It does not
// check s against a manifest: call Check for that.
func MarshalState(s *State) ([]byte, error) {
	if s.Version != StateVersion {
		return nil, fmt.Errorf("lazy: marshal state: version %d, want %d", s.Version, StateVersion)
	}
	if s.Fetched == nil {
		return nil, errors.New("lazy: marshal state: no fetched bitset")
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("lazy: marshal state: %w", err)
	}
	if len(raw) > MaxStateBytes {
		return nil, fmt.Errorf("lazy: marshal state: %d bytes, at most %d", len(raw), MaxStateBytes)
	}
	return raw, nil
}

// UnmarshalState decodes bytes written by MarshalState. It checks the size and
// the version, rejects unknown members and a missing bitset, but does not
// check consistency with a manifest: call Check for that.
func UnmarshalState(raw []byte) (*State, error) {
	if len(raw) > MaxStateBytes {
		return nil, fmt.Errorf("lazy: unmarshal state: %d bytes, at most %d", len(raw), MaxStateBytes)
	}
	var s State
	if err := json.Unmarshal(raw, &s, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("lazy: unmarshal state: %w", err)
	}
	if s.Version != StateVersion {
		return nil, fmt.Errorf("lazy: unmarshal state: version %d, want %d", s.Version, StateVersion)
	}
	if s.Fetched == nil {
		return nil, errors.New("lazy: unmarshal state: no fetched bitset")
	}
	return &s, nil
}

// DecodeSourceManifest decodes and validates the saved source manifest (the
// manifest object's bytes) and checks that it is the one key names.
func DecodeSourceManifest(raw []byte, key string) (*snapformat.Manifest, error) {
	chain, gen, err := snapformat.ParseManifestKey(key)
	if err != nil {
		return nil, fmt.Errorf("lazy: decode source manifest: %w", err)
	}
	m, err := snapformat.DecodeManifest(raw)
	if err != nil {
		return nil, fmt.Errorf("lazy: decode source manifest: %w", err)
	}
	if m.ChainID != chain || m.Generation != gen {
		return nil, fmt.Errorf("lazy: decode source manifest: holds chain %s generation %d, not %q", m.ChainID, m.Generation, key)
	}
	return m, nil
}
