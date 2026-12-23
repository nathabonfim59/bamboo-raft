package db_test

// Unit tests of the read order encoding and merge (no PostgreSQL), and the
// PostgreSQL tests of learning and resolving a restore's prefetch list. The
// latter skip without BBRAFT_TEST_DATABASE_URL (dbtest.Open).

import (
	"errors"
	"slices"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestReadOrderRoundTrip(t *testing.T) {
	for _, order := range [][]uint32{
		nil,
		{0},
		{7, 3, 9, 4294967295, 0},
	} {
		b, err := db.EncodeReadOrder(order)
		if err != nil {
			t.Fatalf("encode %v: %v", order, err)
		}
		if len(b) != 4*len(order) {
			t.Fatalf("encoded %d bytes for %d entries", len(b), len(order))
		}
		got, err := db.DecodeReadOrder(b)
		if err != nil {
			t.Fatalf("decode %v: %v", order, err)
		}
		if !slices.Equal(got, order) {
			t.Fatalf("round trip %v -> %v", order, got)
		}
	}
	// Little endian: the index 1 is 01 00 00 00, 256 is 00 01 00 00.
	if b, _ := db.EncodeReadOrder([]uint32{1, 256}); !slices.Equal(b, []byte{1, 0, 0, 0, 0, 1, 0, 0}) {
		t.Fatalf("encoding = %v, want little-endian uint32s", b)
	}
}

func TestReadOrderRefusesCorruptInput(t *testing.T) {
	long := make([]uint32, db.MaxReadOrder+1)
	for i := range long {
		long[i] = uint32(i)
	}
	atCap := long[:db.MaxReadOrder]
	if b, err := db.EncodeReadOrder(atCap); err != nil {
		t.Fatalf("encode %d entries: %v", len(atCap), err)
	} else if got, err := db.DecodeReadOrder(b); err != nil || len(got) != db.MaxReadOrder {
		t.Fatalf("decode %d entries = %d, %v", len(atCap), len(got), err)
	}
	over, _ := db.EncodeReadOrder(atCap)
	over = append(over, 0xff, 0xff, 0xff, 0x7f) // one more, distinct

	for name, b := range map[string][]byte{
		"length not a multiple of 4": {1, 0, 0, 0, 9},
		"length 5":                   make([]byte, 5),
		"more than the cap":          over,
		"a repeat":                   {1, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0},
	} {
		if got, err := db.DecodeReadOrder(b); !errors.Is(err, db.ErrBadReadOrder) {
			t.Errorf("%s: decoded %v, %v; want ErrBadReadOrder", name, got, err)
		}
	}
	if _, err := db.EncodeReadOrder(long); !errors.Is(err, db.ErrBadReadOrder) {
		t.Errorf("encode %d entries: %v, want ErrBadReadOrder", len(long), err)
	}
	if _, err := db.EncodeReadOrder([]uint32{4, 5, 4}); !errors.Is(err, db.ErrBadReadOrder) {
		t.Errorf("encode a repeat: %v, want ErrBadReadOrder", err)
	}
}

func TestMergeReadOrder(t *testing.T) {
	seq := func(from, n int) []uint32 {
		out := make([]uint32, n)
		for i := range out {
			out[i] = uint32(from + i)
		}
		return out
	}
	for _, tc := range []struct {
		name         string
		newer, older []uint32
		want         []uint32
	}{
		{"both empty", nil, nil, []uint32{}},
		{"only newer", []uint32{3, 1}, nil, []uint32{3, 1}},
		{"only older", nil, []uint32{3, 1}, []uint32{3, 1}},
		{"newer first, then older's others in its order", []uint32{5, 2}, []uint32{9, 2, 7, 5, 1}, []uint32{5, 2, 9, 7, 1}},
		{"identical lists", []uint32{1, 2, 3}, []uint32{1, 2, 3}, []uint32{1, 2, 3}},
		{"a repeat inside an input is kept once", []uint32{4, 4, 5}, []uint32{5, 6, 6}, []uint32{4, 5, 6}},
		{"newer alone fills the cap", seq(0, db.MaxReadOrder+10), seq(100000, 5), seq(0, db.MaxReadOrder)},
		{"older is cut at the cap", seq(0, db.MaxReadOrder-2), seq(5000, 10), append(seq(0, db.MaxReadOrder-2), 5000, 5001)},
		{"cap counts only new entries", seq(0, db.MaxReadOrder), seq(0, 10), seq(0, db.MaxReadOrder)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := db.MergeReadOrder(tc.newer, tc.older)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("merge(%d, %d) = %d entries %v..., want %d entries", len(tc.newer), len(tc.older), len(got), got[:min(len(got), 8)], len(tc.want))
			}
			if len(got) > db.MaxReadOrder {
				t.Fatalf("merge returned %d entries, over the cap", len(got))
			}
		})
	}
}
