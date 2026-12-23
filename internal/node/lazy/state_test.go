package lazy

import (
	"encoding/binary"
	"encoding/json/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const stateTestChain = "0197a1c2-7b3e-7c11-9d1a-0a1b2c3d4e5f"

// stateTestHash is the hash the test manifests give data chunk i.
func stateTestHash(i uint64) snapformat.Hash {
	var h snapformat.Hash
	binary.BigEndian.PutUint64(h[:], i+1)
	return h
}

// stateTestManifest builds a generation-3 manifest with one chunk position
// per rune of kinds: 'd' a data entry, 'z' a zero entry, '-' not listed.
func stateTestManifest(t testing.TB, kinds string) *snapformat.Manifest {
	t.Helper()
	m := &snapformat.Manifest{
		Version:    snapformat.Version,
		ChainID:    stateTestChain,
		Generation: 3,
		SandboxID:  "bx_test",
		Image:      "base",
		DiskBytes:  uint64(len(kinds)) * snapformat.ChunkSize,
		ChunkSize:  snapformat.ChunkSize,
		CreatedAt:  time.Unix(1_700_000_000, 0).UTC(),
	}
	for i, k := range kinds {
		switch k {
		case 'd':
			m.Chunks = append(m.Chunks, snapformat.Entry{Index: uint64(i), Hash: stateTestHash(uint64(i))})
		case 'z':
			m.Chunks = append(m.Chunks, snapformat.Entry{Index: uint64(i), Zero: true})
		}
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	return m
}

func stateTestState(m *snapformat.Manifest) *State {
	s := &State{
		Version:     StateVersion,
		ManifestKey: snapformat.ManifestKey(m.ChainID, m.Generation),
		Fetched:     NewBitset(m.NumChunks()),
	}
	return s
}

func TestBitset(t *testing.T) {
	for _, n := range []uint64{0, 1, 7, 8, 9, 64, 1000} {
		b := NewBitset(n)
		if b.Len() != n || b.Count() != 0 {
			t.Fatalf("n=%d: len %d count %d", n, b.Len(), b.Count())
		}
		for i := uint64(0); i < n; i += 3 {
			if !b.Set(i) {
				t.Fatalf("n=%d: Set(%d) reported already set", n, i)
			}
			if b.Set(i) {
				t.Fatalf("n=%d: second Set(%d) reported newly set", n, i)
			}
		}
		for i := range n {
			if want := i%3 == 0; b.Has(i) != want {
				t.Fatalf("n=%d: Has(%d) = %v", n, i, !want)
			}
		}
		if b.Has(n) || b.Has(n+100) {
			t.Fatalf("n=%d: bit past the end set", n)
		}
		raw, err := json.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		var back Bitset
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if back.Len() != n || back.Count() != b.Count() {
			t.Fatalf("n=%d: round trip len %d count %d, want %d and %d", n, back.Len(), back.Count(), n, b.Count())
		}
		for i := range n {
			if back.Has(i) != b.Has(i) {
				t.Fatalf("n=%d: round trip bit %d differs", n, i)
			}
		}
		c := b.Clone()
		if n > 1 {
			c.Set(1)
			if b.Has(1) {
				t.Fatalf("n=%d: Clone shares storage", n)
			}
		}
	}
}

func TestBitsetSetPastEndPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Set past the end did not panic")
		}
	}()
	NewBitset(4).Set(4)
}

func TestBitsetUnmarshalRejects(t *testing.T) {
	tests := []struct{ name, in string }{
		{"short bytes", `{"n":16,"bits":"AA=="}`},
		{"long bytes", `{"n":8,"bits":"AAA="}`},
		{"bits past n", `{"n":3,"bits":"CA=="}`}, // 0b1000: bit 3 of 3
		{"unknown member", `{"n":0,"bits":"","x":1}`},
		{"not base64", `{"n":8,"bits":"!!"}`},
		{"huge n", `{"n":18446744073709551615,"bits":"AA=="}`},
		{"not an object", `[]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b Bitset
			if err := json.Unmarshal([]byte(tt.in), &b); err == nil {
				t.Fatalf("accepted %s", tt.in)
			}
		})
	}
}

func TestStateRoundTrip(t *testing.T) {
	m := stateTestManifest(t, "dzd-dd")
	s := stateTestState(m)
	s.Prefetch = []uint32{4, 1, 0}
	s.ReadOrder = []uint32{4, 0}
	s.ReadOrderFinal = true
	s.Fetched.Set(0)
	s.Fetched.Set(4)
	s.Hydrated = true
	s.HydratedAtUnixMs = 1_700_000_123_456
	if err := s.Check(m); err != nil {
		t.Fatal(err)
	}
	raw, err := MarshalState(s)
	if err != nil {
		t.Fatal(err)
	}
	got, err := UnmarshalState(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := got.Check(m); err != nil {
		t.Fatal(err)
	}
	if got.Version != s.Version || got.ManifestKey != s.ManifestKey || got.ReadOrderFinal != s.ReadOrderFinal ||
		got.Hydrated != s.Hydrated || got.HydratedAtUnixMs != s.HydratedAtUnixMs {
		t.Fatalf("scalar fields differ: got %+v, want %+v", got, s)
	}
	if !slices.Equal(got.Prefetch, s.Prefetch) || !slices.Equal(got.ReadOrder, s.ReadOrder) {
		t.Fatalf("lists differ: got %v %v, want %v %v", got.Prefetch, got.ReadOrder, s.Prefetch, s.ReadOrder)
	}
	if got.Fetched.Len() != 6 || got.Fetched.Count() != 2 || !got.Fetched.Has(0) || !got.Fetched.Has(4) {
		t.Fatalf("fetched differs: len %d count %d", got.Fetched.Len(), got.Fetched.Count())
	}
}

func TestStateCheck(t *testing.T) {
	m := stateTestManifest(t, "dzd-dd")
	otherChain := snapformat.ManifestKey("0197a1c2-7b3e-7c11-9d1a-ffffffffffff", 3)
	tests := []struct {
		name   string
		mutate func(s *State)
		ok     bool
	}{
		{"valid", func(s *State) {}, true},
		{"valid lists", func(s *State) { s.ReadOrder = []uint32{5, 0}; s.Prefetch = []uint32{1, 5} }, true},
		{"wrong version", func(s *State) { s.Version = 2 }, false},
		{"unparsable key", func(s *State) { s.ManifestKey = "manifests/nope" }, false},
		{"other chain", func(s *State) { s.ManifestKey = otherChain }, false},
		{"other generation", func(s *State) { s.ManifestKey = snapformat.ManifestKey(stateTestChain, 4) }, false},
		{"no bitset", func(s *State) { s.Fetched = nil }, false},
		{"bitset too short", func(s *State) { s.Fetched = NewBitset(5) }, false},
		{"bitset too long", func(s *State) { s.Fetched = NewBitset(7) }, false},
		{"fetched zero entry", func(s *State) { s.Fetched.Set(1) }, false},
		{"fetched unlisted entry", func(s *State) { s.Fetched.Set(3) }, false},
		{"read order zero entry", func(s *State) { s.ReadOrder = []uint32{1} }, false},
		{"read order unlisted", func(s *State) { s.ReadOrder = []uint32{3} }, false},
		{"read order past disk", func(s *State) { s.ReadOrder = []uint32{99} }, false},
		{"read order repeat", func(s *State) { s.ReadOrder = []uint32{0, 0} }, false},
		{"read order too long", func(s *State) { s.ReadOrder = make([]uint32, MaxReadOrder+1) }, false},
		{"prefetch unlisted", func(s *State) { s.Prefetch = []uint32{3} }, false},
		{"prefetch repeat", func(s *State) { s.Prefetch = []uint32{0, 1, 0} }, false},
		{"prefetch too long", func(s *State) { s.Prefetch = make([]uint32, MaxPrefetch+1) }, false},
		{"hydrated without time", func(s *State) { s.Hydrated = true; s.ReadOrderFinal = true }, false},
		{"time without hydrated", func(s *State) { s.HydratedAtUnixMs = 5 }, false},
		{"hydrated without final order", func(s *State) { s.Hydrated = true; s.HydratedAtUnixMs = 5 }, false},
		{"hydrated", func(s *State) { s.Hydrated = true; s.HydratedAtUnixMs = 5; s.ReadOrderFinal = true }, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := stateTestState(m)
			tt.mutate(s)
			err := s.Check(m)
			if (err == nil) != tt.ok {
				t.Fatalf("Check = %v, want ok=%v", err, tt.ok)
			}
		})
	}
}

func TestMarshalStateRejects(t *testing.T) {
	m := stateTestManifest(t, "dd")
	s := stateTestState(m)
	s.Fetched = nil
	if _, err := MarshalState(s); err == nil {
		t.Fatal("state without bitset marshaled")
	}
	s = stateTestState(m)
	s.Version = 9
	if _, err := MarshalState(s); err == nil {
		t.Fatal("state of a foreign version marshaled")
	}
	s = stateTestState(m)
	s.Prefetch = make([]uint32, MaxStateBytes) // far past the size bound once encoded
	if _, err := MarshalState(s); err == nil {
		t.Fatal("oversize state marshaled")
	}
}

func TestUnmarshalStateRejects(t *testing.T) {
	const bits = `"fetched":{"n":0,"bits":""}`
	tests := []struct{ name, in string }{
		{"oversize", strings.Repeat(" ", MaxStateBytes+1)},
		{"wrong version", `{"version":2,"manifestKey":"k",` + bits + `}`},
		{"no version", `{"manifestKey":"k",` + bits + `}`},
		{"unknown member", `{"version":1,"manifestKey":"k",` + bits + `,"extra":true}`},
		{"no bitset", `{"version":1,"manifestKey":"k"}`},
		{"bad bitset", `{"version":1,"manifestKey":"k","fetched":{"n":16,"bits":"AA=="}}`},
		{"truncated", `{"version":1,`},
		{"empty", ``},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := UnmarshalState([]byte(tt.in)); err == nil {
				t.Fatalf("accepted %.60q", tt.in)
			}
		})
	}
}

func TestDecodeSourceManifest(t *testing.T) {
	m := stateTestManifest(t, "dzd-d")
	raw, err := snapformat.EncodeManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	key := snapformat.ManifestKey(m.ChainID, m.Generation)
	got, err := DecodeSourceManifest(raw, key)
	if err != nil {
		t.Fatal(err)
	}
	if got.ChainID != m.ChainID || got.Generation != m.Generation || len(got.Chunks) != len(m.Chunks) {
		t.Fatalf("manifest differs: %+v", got)
	}
	for name, key := range map[string]string{
		"other generation": snapformat.ManifestKey(m.ChainID, m.Generation+1),
		"other chain":      snapformat.ManifestKey("0197a1c2-7b3e-7c11-9d1a-ffffffffffff", m.Generation),
		"bad key":          "manifests/nope",
	} {
		if _, err := DecodeSourceManifest(raw, key); err == nil {
			t.Fatalf("%s: key mismatch accepted", name)
		}
	}
	if _, err := DecodeSourceManifest([]byte("not zstd"), key); err == nil {
		t.Fatal("garbage manifest accepted")
	}
	if _, err := DecodeSourceManifest(nil, key); err == nil {
		t.Fatal("empty manifest accepted")
	}
}
