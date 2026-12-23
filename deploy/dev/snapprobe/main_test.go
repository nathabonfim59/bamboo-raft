package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	snapprobeChainA = "0190c0de-0000-7000-8000-00000000000a"
	snapprobeChainB = "0190c0de-0000-7000-8000-00000000000b"
	snapprobeSecret = "planted-secret-0123456789"
)

// snapprobeStore holds two chains: A names chunks one and two (the planted
// text crosses their border), B names two and three. It returns the keys of
// the three chunks.
func snapprobeStore(t *testing.T) (*memstore.Store, []string) {
	t.Helper()
	store := memstore.New()
	half := len(snapprobeSecret) / 2
	one := bytes.Repeat([]byte{'a'}, 4096)
	copy(one[len(one)-half:], snapprobeSecret[:half])
	two := bytes.Repeat([]byte{'b'}, 4096)
	copy(two, snapprobeSecret[half:])
	three := bytes.Repeat([]byte{'c'}, 4096)
	var keys []string
	var hashes []snapformat.Hash
	for _, data := range [][]byte{one, two, three} {
		h, obj, err := snapformat.EncodeChunk(data)
		if err != nil {
			t.Fatal(err)
		}
		key := snapformat.ChunkKey(h)
		if err := store.PutIfAbsent(t.Context(), key, bytes.NewReader(obj), int64(len(obj))); err != nil {
			t.Fatal(err)
		}
		keys, hashes = append(keys, key), append(hashes, h)
	}
	put := func(chain string, entries []snapformat.Entry) {
		m := &snapformat.Manifest{Version: snapformat.Version, ChainID: chain, Generation: 1, Image: "img",
			DiskBytes: 4 * snapformat.ChunkSize, ChunkSize: snapformat.ChunkSize, CreatedAt: time.Now(), Chunks: entries}
		b, err := snapformat.EncodeManifest(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.PutIfAbsent(t.Context(), snapformat.ManifestKey(chain, 1), bytes.NewReader(b), int64(len(b))); err != nil {
			t.Fatal(err)
		}
	}
	put(snapprobeChainA, []snapformat.Entry{{Index: 0, Hash: hashes[0]}, {Index: 1, Hash: hashes[1]}, {Index: 2, Zero: true}})
	put(snapprobeChainB, []snapformat.Entry{{Index: 0, Hash: hashes[1]}, {Index: 3, Hash: hashes[2]}})
	return store, keys
}

func snapprobeRun(t *testing.T, store *memstore.Store, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := run(t.Context(), store, args, &out)
	return out.String(), err
}

func TestUnsharedAndPresent(t *testing.T) {
	store, keys := snapprobeStore(t)
	got, err := snapprobeRun(t, store, "unshared", "-doomed", "manifests/"+snapprobeChainA+"/")
	if err != nil {
		t.Fatal(err)
	}
	if got != keys[0]+"\n" {
		t.Errorf("unshared = %q, want only chunk one", got)
	}
	got, err = snapprobeRun(t, store, "unshared", "-doomed", "manifests/"+snapprobeChainA+"/", "-keep-only", "manifests/none/")
	if err != nil {
		t.Fatal(err)
	}
	if got != strings.Join(sortedPair(keys[0], keys[1]), "\n")+"\n" {
		t.Errorf("unshared with nothing kept = %q, want chunks one and two", got)
	}
	if _, err := snapprobeRun(t, store, "unshared", "-doomed", "manifests/none/"); err == nil {
		t.Error("unshared of no manifest did not fail: it would prove nothing")
	}
	file := filepath.Join(t.TempDir(), "keys")
	if err := os.WriteFile(file, []byte(keys[0]+"\n"+keys[2]+"\nchunks/"+strings.Repeat("0", 64)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = snapprobeRun(t, store, "present", file)
	if err != nil || got != "present 2 absent 1\n" {
		t.Errorf("present = %q, %v", got, err)
	}
	got, err = snapprobeRun(t, store, "count", "chunks/", "manifests/")
	if err != nil || got != "chunks/ 3\nmanifests/ 2\n" {
		t.Errorf("count = %q, %v", got, err)
	}
	got, err = snapprobeRun(t, store, "chunks", snapformat.ManifestKey(snapprobeChainB, 1))
	if err != nil || got != strings.Join(sortedPair(keys[1], keys[2]), "\n")+"\n" {
		t.Errorf("chunks of B = %q, %v", got, err)
	}
}

func sortedPair(a, b string) []string {
	if a < b {
		return []string{a, b}
	}
	return []string{b, a}
}

// TestSearchAcrossChunks: a text across the border of two chunks is found,
// one that is nowhere is not, and the output names labels only.
func TestSearchAcrossChunks(t *testing.T) {
	store, _ := snapprobeStore(t)
	pats := filepath.Join(t.TempDir(), "patterns")
	if err := os.WriteFile(pats, []byte("variable\t"+snapprobeSecret+"\nfile\tnot-on-any-disk-42\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := snapprobeRun(t, store, "search", "-patterns", pats, snapformat.ManifestKey(snapprobeChainA, 1))
	if err != nil {
		t.Fatal(err)
	}
	want := "found variable 1\nfound file 0\nsearched chunks 2 bytes 8192\n"
	if got != want {
		t.Errorf("search = %q, want %q", got, want)
	}
	if strings.Contains(got, snapprobeSecret) {
		t.Error("the output holds the text it looked for")
	}
	got, err = snapprobeRun(t, store, "search", "-patterns", pats, snapformat.ManifestKey(snapprobeChainB, 1))
	if err != nil || !strings.HasPrefix(got, "found variable 0\n") {
		t.Errorf("chain B has only half of the text, not adjacent: %q, %v", got, err)
	}
	short := filepath.Join(t.TempDir(), "short")
	if err := os.WriteFile(short, []byte("x\tshort\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := snapprobeRun(t, store, "search", "-patterns", short, snapformat.ManifestKey(snapprobeChainA, 1)); err == nil {
		t.Error("a pattern too short to search for was accepted")
	}
}
