package outsegment

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"runtime"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// TestOutsegmentEncoderMemoryIsBounded measures the heap that stays alive after
// many segments were encoded at once on 8 CPUs: the encoder keeps one buffer set
// per concurrent encode, and with the library's defaults (one per CPU, a window
// as large as a segment) that was about 140 MiB for good. It measures the whole
// process heap, so it does not run in parallel with anything, and it is skipped
// with -short.
func TestOutsegmentEncoderMemoryIsBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("measures memory: skipped with -short")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	heap := func() uint64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	before := heap()
	enc := newEncoder()
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			raw := make([]byte, MaxRaw)
			for j := range raw {
				raw[j] = byte((j*131 + i*7) ^ (j >> 9))
			}
			if _, err := encodeWith(enc, raw); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	after := heap()
	runtime.KeepAlive(enc)
	const limit = 32 << 20
	if after > before && after-before > limit {
		t.Fatalf("the encoder keeps %d MiB alive, want less than %d MiB", (after-before)>>20, limit>>20)
	}
}

// Segments written with the options of before the window and the concurrency
// were set still decode: a segment that was made then (fixed bytes), and one
// whose matches reach farther back than the window of today.
func TestOutsegmentOldSegmentsStillDecode(t *testing.T) {
	const stored = "62626f730100000000019fa02e559610f91bad89f9679f16240db401f11c6a7d726e6f26af27b8bc9ec387ff28b52ffda0a09f01008d0200c244111780070ef896247a958521693034c5763392824e0062ca40803f0db7d6e6e34da8c249ca040b82961273685d77b660cbd7bc0db1ec8a32247484bffce53808e0481c827c0601541906344cd4e713"
	seg, err := hex.DecodeString(stored)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("2026-12-14T10:00:00Z info: request served path=/api/v1/sandboxes status=200\n"), 1400)
	if got, err := Decode(seg); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("the stored segment: %d bytes, %v", len(got), err)
	}

	// The same bytes twice, 1.5 MiB apart: the old encoder, with a window as large
	// as the segment, matches the second half against the first.
	half := noise(3 << 19)
	raw := append(bytes.Clone(half), half...)
	old, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(false), zstd.WithSingleSegment(true))
	if err != nil {
		t.Fatal(err)
	}
	head := make([]byte, headerSize)
	copy(head, magic)
	head[4] = version
	binary.BigEndian.PutUint32(head[8:], uint32(len(raw)))
	sum := sha256.Sum256(raw)
	copy(head[12:], sum[:])
	seg = old.EncodeAll(raw, head)
	if len(seg) > len(raw)*3/4 {
		t.Fatalf("setup: %d bytes for %d: the old options did not reach back", len(seg), len(raw))
	}
	if got, err := Decode(seg); err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("a segment with far matches: %d bytes, %v", len(got), err)
	}
}
