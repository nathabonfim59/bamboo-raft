package node

import (
	"bytes"
	"crypto/rand"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// TestScanSearcherCounts: TestKVMMemoryScan's searcher counts a needle once
// whether it lies inside a piece, across two pieces or in the overlap a
// shorter needle shares with the last piece's end.
func TestScanSearcherCounts(t *testing.T) {
	long := bytes.Repeat([]byte("L"), 64)
	long[0], long[63] = 'a', 'z'
	short := []byte("0123456789abcdef0123456789abcdef")
	needles := []scanNeedle{{"long", scanMarker, long}, {"short", scanKey, short}}
	stream := bytes.Join([][]byte{[]byte("xx"), long, []byte("yy"), short, []byte("zz"), short}, nil)
	for _, piece := range []int{1, 3, 7, 31, 32, 33, 63, 64, 65, len(stream)} {
		res := newScanResult("t")
		s := newScanSearcher(needles, res)
		for p := stream; len(p) > 0; {
			n := min(piece, len(p))
			s.feed(p[:n])
			p = p[n:]
		}
		if res.counts["long"] != 1 || res.counts["short"] != 2 || res.read != int64(len(stream)) {
			t.Errorf("pieces of %d: counts %v, read %d of %d", piece, res.counts, res.read, len(stream))
		}
		if res.classes[scanKey] != 2 || res.classes[scanMarker] != 1 {
			t.Errorf("pieces of %d: classes %v", piece, res.classes)
		}
	}
	// cut ends a stream: a needle split across a cut is not one.
	res := newScanResult("t")
	s := newScanSearcher(needles, res)
	s.feed(short[:10])
	s.cut()
	s.feed(short[10:])
	if len(res.counts) != 0 {
		t.Errorf("a needle across a cut counted: %v", res.counts)
	}
}

// TestScanFilesAndTree: a file holding a needle across a read chunk is
// found; the tree walk leaves out files older than since and skipped paths.
func TestScanFilesAndTree(t *testing.T) {
	dir := t.TempDir()
	needle := make([]byte, 32)
	rand.Read(needle)
	needles := []scanNeedle{{"key", scanKey, needle}}
	big := make([]byte, scanChunk+64)
	copy(big[scanChunk-10:], needle)
	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	bigPath := write("big", big)
	old := write("old", needle)
	skipped := write("skipped", needle)
	if err := os.Chtimes(old, time.Now().Add(-time.Hour), time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if res := scanFile(t, "big", bigPath, false, needles); res.counts["key"] != 1 || res.read != int64(len(big)) {
		t.Fatalf("big: %v", res)
	}
	// ctime is now for every file, so since filters on both times only when
	// ctime is old too: here every file counts by its ctime.
	res := newScanResult("tree")
	scanTree(res, dir, 0, time.Now().Add(-time.Minute), map[string]bool{skipped: true}, needles)
	if res.files != 2 || res.counts["key"] != 2 {
		t.Fatalf("tree since a minute ago: %v", res)
	}
	res = newScanResult("tree")
	scanTree(res, dir, 0, time.Now().Add(time.Minute), nil, needles)
	if res.files != 0 {
		t.Fatalf("tree since a minute ahead read %d files", res.files)
	}
}

// TestScanProcessMemory: the memory search reads this process's mappings
// and finds bytes it holds.
func TestScanProcessMemory(t *testing.T) {
	held := make([]byte, 48)
	rand.Read(held)
	needles := []scanNeedle{{"held", scanKey, held}}
	res := scanProcessMemory(t, "self", os.Getpid(), needles)
	runtime.KeepAlive(held)
	if res.read == 0 || res.counts["held"] == 0 {
		t.Fatalf("self: %v", res)
	}
	t.Log(res)
}
