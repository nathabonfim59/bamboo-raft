package api

import (
	"strings"
	"testing"
)

// The cursor of GET /repos is cut to 4096 characters before it is decoded: a
// longer one is refused without the work of decoding it. The test measures what
// decoding a very long text allocates, which is the cost the bound removes; it
// is per call, so other tests running at the same time do not disturb it.
func TestRepoCursorIsBoundedBeforeDecoding(t *testing.T) {
	long := strings.Repeat("A", 8<<20)
	if _, ok := decodeRepoCursor(long); ok {
		t.Fatal("a cursor of 8 MiB was accepted")
	}
	res := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			decodeRepoCursor(long)
		}
	})
	if per := res.AllocedBytesPerOp(); per > 4096 {
		t.Fatalf("decoding a cursor of 8 MiB allocates %d bytes per call: it is decoded before it is bounded", per)
	}
}

func TestRepoCursorLengthLimit(t *testing.T) {
	rh := newRLHarness(t, false)
	for _, n := range []int{maxRepoCursor + 1, 10000} {
		before := rh.store.listCalls
		rec := rh.get("cursor=" + strings.Repeat("A", n))
		if rec.Code != 400 || !strings.Contains(rec.Body.String(), `"invalid_query"`) {
			t.Fatalf("%d characters: %d %s", n, rec.Code, rec.Body)
		}
		if rh.store.listCalls != before {
			t.Fatalf("%d characters: the store was asked", n)
		}
	}
	// The limit is not below what the page cursors are: the longest cursor the
	// decoder accepts (2048 bytes of JSON) is far under it.
	if maxRepoCursor < (2048+2)/3*4 {
		t.Fatalf("maxRepoCursor = %d is below the longest cursor the decoder accepts", maxRepoCursor)
	}
}
