package lazy

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"slices"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// The qcow2 layout (decision D2). Every constant is part of the image the
// node serves; changing one changes the bytes QEMU reads.
const (
	qcowMagic       = 0x514649fb // "QFI\xfb"
	qcowVersion     = 3
	clusterBits     = 21
	clusterSize     = 1 << clusterBits // 2 MiB
	refcountOrder   = 4                // 16-bit refcounts
	refcountBytes   = (1 << refcountOrder) / 8
	headerLength    = 104
	l2Entries       = clusterSize / 8             // entries per L2 table
	l2Covers        = clusterSize * l2Entries     // guest bytes per L1 entry (512 GiB)
	refsPerBlock    = clusterSize / refcountBytes // host clusters per refcount block
	clustersInChunk = snapformat.ChunkSize / clusterSize

	extBackingFormat = 0xe2792aca
	extEnd           = 0

	// backingName is the stored backing file name. It is a placeholder that
	// is never opened: QEMU always gets an explicit backing node.
	backingName   = "base"
	backingFormat = "qcow2"

	// copiedFlag (bit 63) marks an L1 or L2 entry whose cluster has
	// refcount 1.
	copiedFlag = 1 << 63
	// zeroFlag (bit 0) marks an L2 entry that reads as zeroes.
	zeroFlag = 1
)

// ChunkReader reads the uncompressed bytes of a data entry: p from offset
// within of entry e. The image calls it only for data entries, never for
// zero or unlisted chunks, and never past the chunk's length
// (Manifest.ChunkLen).
type ChunkReader interface {
	ReadChunk(ctx context.Context, e snapformat.Entry, within uint64, p []byte) error
}

// Image is the read-only qcow2 view of a manifest; it implements the node's
// NBD export (Size, ReadAt). It is safe for concurrent use as long as its
// ChunkReader is.
//
// Host layout, every region cluster-aligned: header cluster, refcount table,
// refcount blocks, L1 table (one cluster), one L2 table per L1 entry that
// covers a listed chunk, then the data region from DataStart, where guest
// offset g lives at host offset DataStart+g. The header, refcount table and
// L1 table are built by NewImage; refcount blocks and L2 tables are
// generated on read from the manifest.
type Image struct {
	m *snapformat.Manifest
	r ChunkReader

	header []byte // cluster 0 up to the end of the backing file name
	rt     []byte // refcount table entries in use
	l1     []byte // L1 table entries

	rtOff, rbOff, l1Off, l2Off, dataStart uint64
	// l2Tables[k] is the L1 index whose L2 table is the k-th at l2Off.
	l2Tables []uint64
	// guestClusters is the number of clusters of the virtual disk;
	// metaClusters the number of host clusters before the data region.
	guestClusters, metaClusters uint64
	size                        uint64
}

// NewImage validates m (Manifest.Validate: version, chunk size, DiskBytes
// within MaxDiskBytes, sorted entries) and lays the image out. r serves data
// reads. The image keeps m: the caller must not modify it afterwards.
func NewImage(m *snapformat.Manifest, r ChunkReader) (*Image, error) {
	if m == nil {
		return nil, errors.New("lazy: nil manifest")
	}
	if r == nil {
		return nil, errors.New("lazy: nil chunk reader")
	}
	if err := m.Validate(); err != nil {
		return nil, fmt.Errorf("lazy: %w", err)
	}
	im := &Image{m: m, r: r}
	im.guestClusters = ceilDiv(m.DiskBytes, clusterSize)
	l1Size := ceilDiv(m.DiskBytes, l2Covers)
	for _, e := range m.Chunks {
		// A chunk never straddles two L1 entries: ChunkSize divides l2Covers.
		i := e.Index * snapformat.ChunkSize / l2Covers
		if n := len(im.l2Tables); n == 0 || im.l2Tables[n-1] != i {
			im.l2Tables = append(im.l2Tables, i)
		}
	}
	nL2 := uint64(len(im.l2Tables))

	// The refcount blocks cover every host cluster, themselves included:
	// grow them (and the table pointing at them) until the count is stable.
	rtClusters, rbClusters := uint64(1), uint64(1)
	for {
		meta := 1 + rtClusters + rbClusters + 1 + nL2
		rb := ceilDiv(meta+im.guestClusters, refsPerBlock)
		rt := ceilDiv(rb*8, clusterSize)
		if rb == rbClusters && rt == rtClusters {
			break
		}
		rtClusters, rbClusters = max(rt, rtClusters), max(rb, rbClusters)
	}
	im.rtOff = clusterSize
	im.rbOff = im.rtOff + rtClusters*clusterSize
	im.l1Off = im.rbOff + rbClusters*clusterSize
	im.l2Off = im.l1Off + clusterSize
	im.dataStart = im.l2Off + nL2*clusterSize
	im.metaClusters = im.dataStart / clusterSize
	im.size = im.dataStart + im.guestClusters*clusterSize

	im.rt = make([]byte, rbClusters*8)
	for i := range rbClusters {
		binary.BigEndian.PutUint64(im.rt[i*8:], im.rbOff+i*clusterSize)
	}
	im.l1 = make([]byte, l1Size*8)
	for k, i := range im.l2Tables {
		binary.BigEndian.PutUint64(im.l1[i*8:], (im.l2Off+uint64(k)*clusterSize)|copiedFlag)
	}
	im.header = im.buildHeader(l1Size, rtClusters)
	return im, nil
}

// buildHeader returns the header, its extensions and the backing file name.
func (im *Image) buildHeader(l1Size, rtClusters uint64) []byte {
	be := binary.BigEndian
	h := make([]byte, headerLength)
	be.PutUint32(h[0:], qcowMagic)
	be.PutUint32(h[4:], qcowVersion)
	// backing_file_offset (8) and backing_file_size (16) are set below.
	be.PutUint32(h[20:], clusterBits)
	be.PutUint64(h[24:], im.m.DiskBytes)
	// crypt_method (32) = 0.
	be.PutUint32(h[36:], uint32(l1Size))
	be.PutUint64(h[40:], im.l1Off)
	be.PutUint64(h[48:], im.rtOff)
	be.PutUint32(h[56:], uint32(rtClusters))
	// nb_snapshots (60), snapshots_offset (64), incompatible (72),
	// compatible (80) and autoclear (88) features = 0.
	be.PutUint32(h[96:], refcountOrder)
	be.PutUint32(h[100:], headerLength)

	h = be.AppendUint32(h, extBackingFormat)
	h = be.AppendUint32(h, uint32(len(backingFormat)))
	h = append(h, backingFormat...)
	h = append(h, make([]byte, pad8(len(backingFormat)))...)
	h = be.AppendUint32(h, extEnd)
	h = be.AppendUint32(h, 0)

	be.PutUint64(h[8:], uint64(len(h)))
	be.PutUint32(h[16:], uint32(len(backingName)))
	return append(h, backingName...)
}

// Size is the image's length in bytes (the NBD export size).
func (im *Image) Size() uint64 { return im.size }

// DataStart is the host offset of the identity-mapped data region: guest
// offset g lives at DataStart+g.
func (im *Image) DataStart() uint64 { return im.dataStart }

// ReadAt fills p with the image's bytes at off. Metadata comes from memory;
// data-region reads are split per chunk and passed to the ChunkReader for
// data entries, and are zeroes for zero entries, unlisted chunks and the
// tail past the disk's end. A read past Size is an error.
func (im *Image) ReadAt(ctx context.Context, p []byte, off uint64) error {
	if off > im.size || uint64(len(p)) > im.size-off {
		return fmt.Errorf("lazy: read of %d bytes at %d past the image's %d bytes", len(p), off, im.size)
	}
	for len(p) > 0 {
		n, err := im.readPiece(ctx, p, off)
		if err != nil {
			return err
		}
		p = p[n:]
		off += n
	}
	return nil
}

// readPiece fills a prefix of p (up to the next region or chunk boundary)
// and returns its length, at least 1.
func (im *Image) readPiece(ctx context.Context, p []byte, off uint64) (uint64, error) {
	switch {
	case off < im.rtOff:
		return copyStatic(p, off, 0, im.rtOff, im.header), nil
	case off < im.rbOff:
		return copyStatic(p, off, im.rtOff, im.rbOff, im.rt), nil
	case off < im.l1Off:
		return im.readRefcounts(p, off), nil
	case off < im.l2Off:
		return copyStatic(p, off, im.l1Off, im.l2Off, im.l1), nil
	case off < im.dataStart:
		return im.readL2(p, off), nil
	default:
		return im.readData(ctx, p, off)
	}
}

// copyStatic fills p from the region [start, end) whose leading bytes are b
// and the rest zeroes.
func copyStatic(p []byte, off, start, end uint64, b []byte) uint64 {
	n := min(uint64(len(p)), end-off)
	var c uint64
	if rel := off - start; rel < uint64(len(b)) {
		c = uint64(copy(p[:n], b[rel:]))
	}
	clear(p[c:n])
	return n
}

// readRefcounts fills p from the refcount blocks. The blocks are contiguous,
// so byte rel of the region is part of the refcount of host cluster
// rel/refcountBytes.
func (im *Image) readRefcounts(p []byte, off uint64) uint64 {
	n := min(uint64(len(p)), im.l1Off-off)
	dst := p[:n]
	clear(dst)
	rel := off - im.rbOff
	hFirst, hEnd := rel/refcountBytes, ceilDiv(rel+n, refcountBytes)
	for h := hFirst; h < min(hEnd, im.metaClusters); h++ {
		putBE(dst, rel, h*refcountBytes, 1, refcountBytes)
	}
	if hEnd <= im.metaClusters {
		return n
	}
	gFirst := max(hFirst, im.metaClusters) - im.metaClusters
	for g, e := range im.clusters(gFirst, hEnd-im.metaClusters) {
		if !e.Zero {
			putBE(dst, rel, (im.metaClusters+g)*refcountBytes, 1, refcountBytes)
		}
	}
	return n
}

// readL2 fills p from the L2 tables.
func (im *Image) readL2(p []byte, off uint64) uint64 {
	rel := off - im.l2Off
	k, within := rel/clusterSize, rel%clusterSize
	n := min(uint64(len(p)), clusterSize-within)
	dst := p[:n]
	clear(dst)
	base := im.l2Tables[k] * l2Entries // first guest cluster of this table
	for g, e := range im.clusters(base+within/8, base+ceilDiv(within+n, 8)) {
		v := uint64(zeroFlag)
		if !e.Zero {
			v = (im.dataStart + g*clusterSize) | copiedFlag
		}
		putBE(dst, within, (g-base)*8, v, 8)
	}
	return n
}

// readData fills p from the data region, up to the end of one chunk.
func (im *Image) readData(ctx context.Context, p []byte, off uint64) (uint64, error) {
	g := off - im.dataStart
	if g >= im.m.DiskBytes {
		n := min(uint64(len(p)), im.size-off)
		clear(p[:n])
		return n, nil
	}
	idx := g / snapformat.ChunkSize
	within := g - idx*snapformat.ChunkSize
	end := min((idx+1)*snapformat.ChunkSize, im.m.DiskBytes)
	n := min(uint64(len(p)), end-g)
	e, ok := im.m.Lookup(idx)
	if !ok || e.Zero {
		clear(p[:n])
		return n, nil
	}
	if err := im.r.ReadChunk(ctx, e, within, p[:n]); err != nil {
		return 0, fmt.Errorf("lazy: read chunk %d: %w", idx, err)
	}
	return n, nil
}

// clusters yields the guest clusters in [gFirst, gEnd) that belong to a
// listed chunk, with the chunk's entry, in order.
func (im *Image) clusters(gFirst, gEnd uint64) iter.Seq2[uint64, snapformat.Entry] {
	return func(yield func(uint64, snapformat.Entry) bool) {
		gEnd = min(gEnd, im.guestClusters)
		chunks := im.m.Chunks
		k, _ := slices.BinarySearchFunc(chunks, gFirst/clustersInChunk, func(e snapformat.Entry, idx uint64) int {
			return cmp.Compare(e.Index, idx)
		})
		for _, e := range chunks[k:] {
			first := e.Index * clustersInChunk
			if first >= gEnd {
				return
			}
			for g := max(first, gFirst); g < min(first+clustersInChunk, gEnd); g++ {
				if !yield(g, e) {
					return
				}
			}
		}
	}
}

// putBE writes the low width bytes of v, big-endian, at stream position at
// into dst, which holds the stream's bytes [dstOff, dstOff+len(dst)). Bytes
// outside dst are dropped, so a read may cut an entry anywhere.
func putBE(dst []byte, dstOff, at, v uint64, width int) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	for i, c := range b[8-width:] {
		if pos := at + uint64(i); pos >= dstOff && pos-dstOff < uint64(len(dst)) {
			dst[pos-dstOff] = c
		}
	}
}

func ceilDiv(a, b uint64) uint64 { return (a + b - 1) / b }

func pad8(n int) int { return (8 - n%8) % 8 }
