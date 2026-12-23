package lazy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	qcowMiB = 1 << 20
	qcowGiB = 1 << 30
	qcowCS  = snapformat.ChunkSize
	// qcowBaseByte is what the test's stand-in base image reads as.
	qcowBaseByte = 0x11
)

// qcowManifest returns a valid manifest of diskBytes with the given entries:
// a positive index is a data entry, a negative one (-(i+1)) a zero entry.
func qcowManifest(diskBytes uint64, idx ...int64) *snapformat.Manifest {
	m := &snapformat.Manifest{
		Version:   snapformat.Version,
		ChainID:   "0190a4b2-0000-7000-8000-000000000001",
		Image:     "img",
		DiskBytes: diskBytes,
		ChunkSize: snapformat.ChunkSize,
		CreatedAt: time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC),
	}
	for _, i := range idx {
		if i >= 0 {
			m.Chunks = append(m.Chunks, snapformat.Entry{Index: uint64(i), Hash: qcowHash(uint64(i))})
		} else {
			m.Chunks = append(m.Chunks, snapformat.Entry{Index: uint64(-i - 1), Zero: true})
		}
	}
	slices.SortFunc(m.Chunks, func(a, b snapformat.Entry) int { return cmp.Compare(a.Index, b.Index) })
	return m
}

// qcowZ marks chunk i as a zero entry in qcowManifest.
func qcowZ(i int64) int64 { return -i - 1 }

func qcowHash(i uint64) snapformat.Hash {
	var h snapformat.Hash
	binary.BigEndian.PutUint64(h[:], i+1)
	h[31] = 0xaa
	return h
}

// qcowByte is the content of byte pos of data chunk idx.
func qcowByte(idx, pos uint64) byte { return byte(idx*31 + pos*7 + pos>>13 + 1) }

type qcowCall struct {
	index, within, n uint64
}

// qcowFakeReader serves deterministic chunk bytes and records every call.
type qcowFakeReader struct {
	m   *snapformat.Manifest
	err error

	mu    sync.Mutex
	calls []qcowCall
	bad   []string
}

func (f *qcowFakeReader) ReadChunk(_ context.Context, e snapformat.Entry, within uint64, p []byte) error {
	f.mu.Lock()
	f.calls = append(f.calls, qcowCall{e.Index, within, uint64(len(p))})
	got, ok := f.m.Lookup(e.Index)
	switch {
	case !ok || got != e:
		f.bad = append(f.bad, fmt.Sprintf("entry %+v not in the manifest", e))
	case e.Zero:
		f.bad = append(f.bad, fmt.Sprintf("read of zero chunk %d", e.Index))
	case len(p) == 0 || within+uint64(len(p)) > f.m.ChunkLen(e.Index):
		f.bad = append(f.bad, fmt.Sprintf("chunk %d: %d bytes at %d past its %d", e.Index, len(p), within, f.m.ChunkLen(e.Index)))
	}
	f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	for i := range p {
		p[i] = qcowByte(e.Index, within+uint64(i))
	}
	return nil
}

func (f *qcowFakeReader) check(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range f.bad {
		t.Error("chunk reader: " + b)
	}
}

func (f *qcowFakeReader) takeCalls() []qcowCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.calls
	f.calls = nil
	return c
}

func qcowNew(t *testing.T, m *snapformat.Manifest) (*Image, *qcowFakeReader) {
	t.Helper()
	f := &qcowFakeReader{m: m}
	im, err := NewImage(m, f)
	if err != nil {
		t.Fatalf("NewImage: %v", err)
	}
	return im, f
}

func qcowRead(t *testing.T, im *Image, off, n uint64) []byte {
	t.Helper()
	// Junk first, so a ReadAt that leaves bytes unwritten shows.
	b := bytes.Repeat([]byte{0xa5}, int(n))
	if err := im.ReadAt(t.Context(), b, off); err != nil {
		t.Fatalf("ReadAt(%d, %d): %v", off, n, err)
	}
	return b
}

// qcowParsed is what a qcow2 reader learns from the image's bytes.
type qcowParsed struct {
	size, diskBytes uint64
	clusters        uint64            // host clusters in the image
	l2              map[uint64]uint64 // guest cluster -> non-zero L2 entry
}

// qcowParse re-reads the image the way QEMU does, through ReadAt only, and
// checks every structural rule: header fields, extensions, backing name,
// alignment, no overlapping regions, refcount 1 for every referenced
// cluster and 0 for everything else, COPIED flags.
func qcowParse(t *testing.T, im *Image) *qcowParsed {
	t.Helper()
	be := binary.BigEndian
	size := im.Size()
	if size%clusterSize != 0 {
		t.Fatalf("image size %d not cluster-aligned", size)
	}
	h := qcowRead(t, im, 0, 4096)
	u32 := func(o int) uint64 { return uint64(be.Uint32(h[o:])) }
	u64 := func(o int) uint64 { return be.Uint64(h[o:]) }
	for _, f := range []struct {
		name      string
		got, want uint64
	}{
		{"magic", u32(0), 0x514649fb},
		{"version", u32(4), 3},
		{"cluster_bits", u32(20), 21},
		{"crypt_method", u32(32), 0},
		{"nb_snapshots", u32(60), 0},
		{"snapshots_offset", u64(64), 0},
		{"incompatible_features", u64(72), 0},
		{"compatible_features", u64(80), 0},
		{"autoclear_features", u64(88), 0},
		{"refcount_order", u32(96), 4},
		{"header_length", u32(100), 104},
	} {
		if f.got != f.want {
			t.Errorf("header %s = %#x, want %#x", f.name, f.got, f.want)
		}
	}
	diskBytes := u64(24)
	l1Size, l1Off := u32(36), u64(40)
	rtOff, rtClusters := u64(48), u32(56)
	if want := ceilDiv(diskBytes, clusterSize*l2Entries); l1Size != want {
		t.Errorf("l1_size %d, want %d", l1Size, want)
	}

	// Header extensions, then the backing file name.
	o := 104
	var exts []string
	for {
		typ, n := be.Uint32(h[o:]), int(be.Uint32(h[o+4:]))
		o += 8
		if typ == 0 {
			if n != 0 {
				t.Errorf("end-of-extensions with length %d", n)
			}
			break
		}
		if typ != 0xe2792aca {
			t.Fatalf("unexpected header extension %#x", typ)
		}
		exts = append(exts, string(h[o:o+n]))
		o += (n + 7) &^ 7
	}
	if !slices.Equal(exts, []string{"qcow2"}) {
		t.Errorf("backing format extensions %q, want [qcow2]", exts)
	}
	bfOff, bfSize := int(u64(8)), int(u32(16))
	if bfOff < o || bfOff+bfSize > len(h) {
		t.Fatalf("backing file name at %d+%d overlaps the header (ends %d)", bfOff, bfSize, o)
	}
	if got := string(h[bfOff : bfOff+bfSize]); got != "base" {
		t.Errorf("backing file name %q, want base", got)
	}
	if rest := qcowRead(t, im, uint64(bfOff+bfSize), clusterSize-uint64(bfOff+bfSize)); !snapformat.IsZero(rest) {
		t.Error("header cluster has bytes after the backing file name")
	}

	clusters := size / clusterSize
	ref := map[uint64]string{}
	use := func(off, n uint64, what string) {
		t.Helper()
		if off%clusterSize != 0 || off == 0 && what != "header" {
			t.Fatalf("%s at %#x: not cluster-aligned or at 0", what, off)
		}
		for c := off / clusterSize; c < ceilDiv(off+n, clusterSize); c++ {
			if c >= clusters {
				t.Fatalf("%s cluster %d past the image's %d", what, c, clusters)
			}
			if prev, ok := ref[c]; ok {
				t.Fatalf("host cluster %d used by %s and %s", c, prev, what)
			}
			ref[c] = what
		}
	}
	use(0, clusterSize, "header")
	use(rtOff, rtClusters*clusterSize, "refcount table")
	use(l1Off, l1Size*8, "L1")

	rt := qcowRead(t, im, rtOff, rtClusters*clusterSize)
	var blocks []uint64
	for i := 0; i < len(rt); i += 8 {
		if b := be.Uint64(rt[i:]); b != 0 {
			if len(blocks) != i/8 {
				t.Fatalf("refcount table hole before entry %d", i/8)
			}
			blocks = append(blocks, b)
			use(b, clusterSize, fmt.Sprintf("refcount block %d", i/8))
		}
	}
	if uint64(len(blocks))*refsPerBlock < clusters {
		t.Fatalf("%d refcount blocks cover %d clusters, image has %d", len(blocks), uint64(len(blocks))*refsPerBlock, clusters)
	}

	l1 := qcowRead(t, im, l1Off, l1Size*8)
	l2 := map[uint64]uint64{}
	for i := range l1Size {
		e := be.Uint64(l1[i*8:])
		if e == 0 {
			continue
		}
		l2Off := e &^ copiedFlag
		if e&copiedFlag == 0 || l2Off%clusterSize != 0 || l2Off>>56 != 0 {
			t.Fatalf("L1[%d] = %#x: want a cluster-aligned offset with COPIED", i, e)
		}
		// COPIED requires refcount 1: use records it, the refcount loop checks it.
		use(l2Off, clusterSize, fmt.Sprintf("L2 table %d", i))
		tbl := qcowRead(t, im, l2Off, clusterSize)
		for j := range uint64(l2Entries) {
			v := be.Uint64(tbl[j*8:])
			if v == 0 {
				continue
			}
			g := i*l2Entries + j
			if g*clusterSize >= diskBytes {
				t.Fatalf("L2 entry for guest cluster %d past the disk (%#x)", g, v)
			}
			l2[g] = v
			switch {
			case v == zeroFlag:
			case v&copiedFlag != 0 && (v&^copiedFlag)%clusterSize == 0 && (v&^copiedFlag)>>56 == 0:
				// Not compressed (bit 62), no reserved bits, COPIED.
				use(v&^copiedFlag, clusterSize, fmt.Sprintf("data of guest cluster %d", g))
			default:
				t.Fatalf("L2 entry for guest cluster %d = %#x: neither zero nor an aligned COPIED data cluster", g, v)
			}
		}
	}

	// Refcounts: 1 for every referenced cluster (all metadata, and the data
	// clusters of data entries), 0 for the rest (zero entries and unlisted
	// chunks have no host cluster), including entries past the image's end.
	for b, off := range blocks {
		rb := qcowRead(t, im, off, clusterSize)
		for j := range uint64(refsPerBlock) {
			c := uint64(b)*refsPerBlock + j
			got := be.Uint16(rb[j*2:])
			var want uint16
			if _, ok := ref[c]; ok {
				want = 1
			}
			if got != want {
				t.Fatalf("refcount of host cluster %d (%q) = %d, want %d", c, ref[c], got, want)
			}
		}
	}
	return &qcowParsed{size: size, diskBytes: diskBytes, clusters: clusters, l2: l2}
}

// qcowReadGuest reads guest bytes [off, off+n) through the parsed L2
// entries the way QEMU would: allocated clusters from the image, zero
// clusters as zeroes, unallocated ones from a base reading qcowBaseByte.
func qcowReadGuest(t *testing.T, im *Image, p *qcowParsed, off, n uint64) []byte {
	t.Helper()
	out := make([]byte, 0, n)
	for n > 0 {
		g, within := off/clusterSize, off%clusterSize
		k := min(n, clusterSize-within)
		switch v := p.l2[g]; {
		case v == 0:
			out = append(out, bytes.Repeat([]byte{qcowBaseByte}, int(k))...)
		case v == zeroFlag:
			out = append(out, make([]byte, k)...)
		default:
			out = append(out, qcowRead(t, im, v&^copiedFlag+within, k)...)
		}
		off += k
		n -= k
	}
	return out
}

// qcowWantGuest is what the manifest says guest bytes [off, off+n) are.
func qcowWantGuest(m *snapformat.Manifest, off, n uint64) []byte {
	out := make([]byte, 0, n)
	for end := off + n; off < end; {
		idx := off / qcowCS
		within := off - idx*qcowCS
		k := min(end, (idx+1)*qcowCS) - off
		e, ok := m.Lookup(idx)
		switch {
		case !ok:
			out = append(out, bytes.Repeat([]byte{qcowBaseByte}, int(k))...)
		case e.Zero:
			out = append(out, make([]byte, k)...)
		default:
			for i := range k {
				out = append(out, qcowByte(idx, within+i))
			}
		}
		off += k
	}
	return out
}

func TestQcowLayout(t *testing.T) {
	l1Chunks := int64(l2Covers / qcowCS) // chunks per L1 entry
	tests := []struct {
		name      string
		m         *snapformat.Manifest
		wantL2    int // L2 tables
		wantL1    uint64
		checkAll  bool // compare every guest byte (small disks only)
		probeIdxs []uint64
	}{
		{name: "empty", m: qcowManifest(16 * qcowMiB), wantL2: 0, wantL1: 1, checkAll: true},
		{name: "all data", m: qcowManifest(16*qcowMiB, 0, 1, 2, 3), wantL2: 1, wantL1: 1, checkAll: true},
		{name: "all zero", m: qcowManifest(16*qcowMiB, qcowZ(0), qcowZ(1), qcowZ(2), qcowZ(3)), wantL2: 1, wantL1: 1, checkAll: true},
		{name: "mixed with gaps", m: qcowManifest(40*qcowMiB, 0, qcowZ(2), 3, 6, qcowZ(7), 9), wantL2: 1, wantL1: 1, checkAll: true},
		{name: "partial last chunk, two clusters", m: qcowManifest(15*qcowMiB+512<<10, 0, qcowZ(1), 3), wantL2: 1, wantL1: 1, checkAll: true},
		{name: "partial last chunk, one cluster", m: qcowManifest(13*qcowMiB, 1, 3), wantL2: 1, wantL1: 1, checkAll: true},
		{name: "partial zero last chunk", m: qcowManifest(13*qcowMiB+4096, 0, qcowZ(3)), wantL2: 1, wantL1: 1, checkAll: true},
		{name: "one chunk", m: qcowManifest(qcowCS, 0), wantL2: 1, wantL1: 1, checkAll: true},
		{name: "smaller than a cluster", m: qcowManifest(qcowMiB, 0), wantL2: 1, wantL1: 1, checkAll: true},
		{
			name: "two L1 entries",
			m: qcowManifest(600*qcowGiB, 0, qcowZ(1), l1Chunks-2, l1Chunks-1, qcowZ(l1Chunks), l1Chunks+1,
				600*qcowGiB/qcowCS-1),
			wantL2: 2, wantL1: 2,
			probeIdxs: []uint64{0, 1, 2, uint64(l1Chunks) - 3, uint64(l1Chunks) + 2, 600*qcowGiB/qcowCS - 2},
		},
		{
			// The refcount blocks must cover themselves: with one block,
			// header, refcount table and L1 the image is exactly one block's
			// worth of clusters; one guest cluster more needs a second block.
			name: "one refcount block, full", m: qcowManifest((refsPerBlock - 4) * clusterSize),
			wantL2: 0, wantL1: 4, probeIdxs: []uint64{0, (refsPerBlock-4)/clustersInChunk - 1},
		},
		{
			name: "two refcount blocks, barely", m: qcowManifest((refsPerBlock - 3) * clusterSize),
			wantL2: 0, wantL1: 4, probeIdxs: []uint64{0, (refsPerBlock - 3) / clustersInChunk},
		},
		{
			name: "4 TiB bound",
			m: qcowManifest(snapformat.MaxDiskBytes, 0, qcowZ(4*l1Chunks+5), 8*l1Chunks-2,
				qcowZ(8*l1Chunks-1)),
			wantL2: 3, wantL1: 8,
			probeIdxs: []uint64{1, 4*uint64(l1Chunks) + 4, 4*uint64(l1Chunks) + 6, 8*uint64(l1Chunks) - 3},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			im, f := qcowNew(t, tc.m)
			p := qcowParse(t, im)
			defer f.check(t)

			if p.diskBytes != tc.m.DiskBytes {
				t.Errorf("virtual size %d, want %d", p.diskBytes, tc.m.DiskBytes)
			}
			if got := len(im.l2Tables); got != tc.wantL2 {
				t.Errorf("%d L2 tables, want %d", got, tc.wantL2)
			}
			if got := uint64(len(im.l1)) / 8; got != tc.wantL1 {
				t.Errorf("l1_size %d, want %d", got, tc.wantL1)
			}
			guestClusters := ceilDiv(tc.m.DiskBytes, clusterSize)
			if want := im.DataStart() + guestClusters*clusterSize; im.Size() != want {
				t.Errorf("Size %d, want DataStart %d + %d clusters = %d", im.Size(), im.DataStart(), guestClusters, want)
			}
			if im.DataStart()%clusterSize != 0 {
				t.Errorf("DataStart %d not cluster-aligned", im.DataStart())
			}

			// The L2 entries say exactly what the manifest says, with data
			// identity-mapped.
			want := map[uint64]uint64{}
			for _, e := range tc.m.Chunks {
				for c := range uint64(clustersInChunk) {
					g := e.Index*clustersInChunk + c
					if g >= guestClusters {
						continue
					}
					want[g] = zeroFlag
					if !e.Zero {
						want[g] = (im.DataStart() + g*clusterSize) | copiedFlag
					}
				}
			}
			if !maps.Equal(p.l2, want) {
				t.Errorf("L2 entries %v\nwant %v", p.l2, want)
			}

			if tc.checkAll {
				got := qcowReadGuest(t, im, p, 0, tc.m.DiskBytes)
				if !bytes.Equal(got, qcowWantGuest(tc.m, 0, tc.m.DiskBytes)) {
					t.Error("guest bytes differ from the manifest")
				}
				// The data region past the disk's end reads as zeroes.
				tail := qcowRead(t, im, im.DataStart()+tc.m.DiskBytes, im.Size()-im.DataStart()-tc.m.DiskBytes)
				if !snapformat.IsZero(tail) {
					t.Error("data region past the disk's end is not zero")
				}
				return
			}
			idxs := slices.Clone(tc.probeIdxs)
			for _, e := range tc.m.Chunks {
				idxs = append(idxs, e.Index)
			}
			for _, idx := range idxs {
				off, n := idx*qcowCS, tc.m.ChunkLen(idx)
				if got := qcowReadGuest(t, im, p, off, n); !bytes.Equal(got, qcowWantGuest(tc.m, off, n)) {
					t.Errorf("guest chunk %d differs from the manifest", idx)
				}
			}
		})
	}
}

func TestQcowNewImageRefuses(t *testing.T) {
	mod := func(f func(m *snapformat.Manifest)) *snapformat.Manifest {
		m := qcowManifest(16*qcowMiB, 0, 2)
		f(m)
		return m
	}
	tests := []struct {
		name string
		m    *snapformat.Manifest
		r    ChunkReader
	}{
		{name: "nil manifest", m: nil},
		{name: "nil reader", m: qcowManifest(16 * qcowMiB), r: nil},
		{name: "version", m: mod(func(m *snapformat.Manifest) { m.Version = 2 })},
		{name: "zero disk", m: mod(func(m *snapformat.Manifest) { m.DiskBytes = 0; m.Chunks = nil })},
		{name: "past 4 TiB", m: mod(func(m *snapformat.Manifest) { m.DiskBytes = snapformat.MaxDiskBytes + 512 })},
		{name: "chunk size", m: mod(func(m *snapformat.Manifest) { m.ChunkSize = 1 << 20 })},
		{name: "chain id", m: mod(func(m *snapformat.Manifest) { m.ChainID = "x" })},
		{name: "unsorted", m: mod(func(m *snapformat.Manifest) { m.Chunks[0], m.Chunks[1] = m.Chunks[1], m.Chunks[0] })},
		{name: "repeated", m: mod(func(m *snapformat.Manifest) { m.Chunks[1].Index = 0; m.Chunks[1].Hash = qcowHash(0) })},
		{name: "past the disk", m: mod(func(m *snapformat.Manifest) { m.Chunks[1].Index = 4 })},
		{name: "hash and zero", m: mod(func(m *snapformat.Manifest) { m.Chunks[0].Zero = true })},
		{name: "neither hash nor zero", m: mod(func(m *snapformat.Manifest) { m.Chunks[0].Hash = snapformat.Hash{} })},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.r
			if r == nil && tc.name != "nil reader" {
				r = &qcowFakeReader{m: tc.m}
			}
			if im, err := NewImage(tc.m, r); err == nil {
				t.Fatalf("NewImage accepted it: size %d", im.Size())
			}
		})
	}
}

// TestQcowReadAtBoundaries reads every region boundary and the whole image
// in odd-sized pieces and compares with one big read.
func TestQcowReadAtBoundaries(t *testing.T) {
	m := qcowManifest(15*qcowMiB+512<<10, 0, qcowZ(1), 3)
	im, f := qcowNew(t, m)
	defer f.check(t)
	whole := qcowRead(t, im, 0, im.Size())

	bounds := []uint64{im.rtOff, im.rbOff, im.l1Off, im.l2Off, im.dataStart, im.dataStart + m.DiskBytes, im.Size()}
	for k := range im.l2Tables {
		bounds = append(bounds, im.l2Off+uint64(k)*clusterSize)
	}
	for i := range m.NumChunks() {
		bounds = append(bounds, im.dataStart+i*qcowCS)
	}
	for _, b := range bounds {
		lo, hi := max(b, 13)-13, min(b+29, im.Size())
		if got := qcowRead(t, im, lo, hi-lo); !bytes.Equal(got, whole[lo:hi]) {
			t.Errorf("read [%d, %d) across %d differs from the whole read", lo, hi, b)
		}
	}
	for _, step := range []uint64{7, 4099, qcowMiB + 3} {
		limit := im.Size()
		if step < 4096 {
			limit = im.dataStart // byte-sized steps over metadata only
		}
		for off := uint64(0); off < limit; off += step {
			n := min(step, im.Size()-off)
			if got := qcowRead(t, im, off, n); !bytes.Equal(got, whole[off:off+n]) {
				t.Fatalf("read of %d at %d differs from the whole read", n, off)
			}
		}
	}

	last := qcowRead(t, im, im.Size()-1, 1)
	if last[0] != whole[len(whole)-1] {
		t.Error("last byte differs")
	}
	if err := im.ReadAt(t.Context(), nil, im.Size()); err != nil {
		t.Errorf("empty read at Size: %v", err)
	}
	for _, r := range []struct{ off, n uint64 }{{im.Size(), 1}, {im.Size() - 1, 2}, {im.Size() + 1, 0}, {math.MaxUint64, 1}} {
		if err := im.ReadAt(t.Context(), make([]byte, r.n), r.off); err == nil {
			t.Errorf("ReadAt(%d bytes at %d) past Size %d succeeded", r.n, r.off, im.Size())
		}
	}
}

func TestQcowReadAtChunkReader(t *testing.T) {
	m := qcowManifest(15*qcowMiB+512<<10, 0, qcowZ(2), 3)
	im, f := qcowNew(t, m)
	defer f.check(t)
	ds := im.DataStart()

	tests := []struct {
		name   string
		off, n uint64
		want   []qcowCall
	}{
		{name: "metadata", off: 0, n: ds},
		{name: "data, zero, unlisted, data, tail",
			off:  ds + qcowCS - 100,
			n:    im.Size() - ds - qcowCS + 100,
			want: []qcowCall{{0, qcowCS - 100, 100}, {3, 0, m.ChunkLen(3)}}},
		{name: "inside one chunk", off: ds + 3*qcowCS + 4097, n: 10, want: []qcowCall{{3, 4097, 10}}},
		{name: "last data byte", off: ds + m.DiskBytes - 1, n: 1, want: []qcowCall{{3, m.ChunkLen(3) - 1, 1}}},
		{name: "zero chunk", off: ds + 2*qcowCS, n: qcowCS},
		{name: "unlisted chunk", off: ds + qcowCS, n: qcowCS},
		{name: "past the disk's end", off: ds + m.DiskBytes, n: im.Size() - ds - m.DiskBytes},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := qcowRead(t, im, tc.off, tc.n)
			if calls := f.takeCalls(); !slices.Equal(calls, tc.want) {
				t.Errorf("calls %v, want %v", calls, tc.want)
			}
			if tc.off >= ds {
				g := tc.off - ds
				n := min(tc.n, m.DiskBytes-min(g, m.DiskBytes))
				want := qcowWantGuest(m, g, n)
				for i := range want {
					if _, ok := m.Lookup((g + uint64(i)) / qcowCS); !ok {
						want[i] = 0 // the image itself reads zeroes there; the base is QEMU's business
					}
				}
				if !bytes.Equal(got[:n], want) || !snapformat.IsZero(got[n:]) {
					t.Error("data region bytes differ")
				}
			}
		})
	}

	sentinel := errors.New("fetch failed")
	f.err = sentinel
	err := im.ReadAt(t.Context(), make([]byte, 10), ds+5)
	if !errors.Is(err, sentinel) {
		t.Errorf("ReadAt with a failing chunk reader: %v, want %v", err, sentinel)
	}
	f.takeCalls()
}

// TestQcowReadAtConcurrent reads the image from several goroutines at once
// (run with -race).
func TestQcowReadAtConcurrent(t *testing.T) {
	m := qcowManifest(40*qcowMiB, 0, qcowZ(2), 3, 6, qcowZ(7), 9)
	im, f := qcowNew(t, m)
	defer f.check(t)
	whole := qcowRead(t, im, 0, im.Size())
	var wg sync.WaitGroup
	for w := range uint64(8) {
		wg.Go(func() {
			b := make([]byte, 65537)
			for off := w * 1000; off < im.Size(); off += 3 * qcowMiB {
				n := min(uint64(len(b)), im.Size()-off)
				if err := im.ReadAt(t.Context(), b[:n], off); err != nil {
					t.Error(err)
					return
				}
				if !bytes.Equal(b[:n], whole[off:off+n]) {
					t.Errorf("concurrent read at %d differs", off)
					return
				}
			}
		})
	}
	wg.Wait()
}

// TestQcowRefcounts checks the refcount of every host cluster against the
// layout directly (independent of qcowParse): 1 for each metadata cluster,
// 1 for the data clusters of data entries, 0 for the clusters of zero
// entries, unlisted chunks and past the image's end.
func TestQcowRefcounts(t *testing.T) {
	m := qcowManifest(15*qcowMiB+512<<10, 0, qcowZ(1), 3)
	im, f := qcowNew(t, m)
	defer f.check(t)
	meta := im.DataStart() / clusterSize
	if want := uint64(1 + 1 + 1 + 1 + 1); meta != want { // header, refcount table, one block, L1, one L2
		t.Fatalf("%d metadata clusters, want %d", meta, want)
	}
	rb := qcowRead(t, im, im.rbOff, clusterSize)
	want := map[uint64]uint16{}
	for h := range meta {
		want[h] = 1
	}
	for _, g := range []uint64{0, 1, 6, 7} { // chunk 0 and the partial chunk 3; chunk 1 is zero, 2 unlisted
		want[meta+g] = 1
	}
	for h := range uint64(refsPerBlock) {
		if got := binary.BigEndian.Uint16(rb[h*2:]); got != want[h] {
			t.Errorf("refcount of host cluster %d = %d, want %d", h, got, want[h])
		}
	}
}
