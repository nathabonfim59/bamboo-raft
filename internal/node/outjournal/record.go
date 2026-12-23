package outjournal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
)

// A segment file is a run of records, the first of which is a head. A record
// is a header and a payload, little endian:
//
//	 0  u32  CRC-32C of everything after it, seeded with the journal's ids
//	 4  u32  payload length
//	 8  u8   kind
//	 9  u8   stream
//	10  u16  zero
//	12  u32  number of the segment
//	16  i64  offset in the stream
//	24  u64  seq: the write the record belongs to, or the last one before it
//	32  i64  time, unix ms
//	40       payload
const (
	headerLen = 40
	// maxPayload bounds a record, and with it what a reader must check
	// before it can return one byte. Longer writes take several records.
	maxPayload = 64 << 10
	// headLen is the length of a head record.
	headLen = headerLen + 40
	// gapLen is the length of a gap record.
	gapLen = headerLen + 8
	// bufLen is the size of pooled buffers: a gap and the longest record.
	bufLen = 128 << 10
	// maxOffset bounds stream offsets, far from where sums overflow.
	maxOffset = math.MaxInt64 / 4
)

type kind uint8

const (
	kindHead     kind = 1 + iota // payload: head
	kindData                     // payload: the bytes at offset
	kindGap                      // payload: i64, where the gap from offset ends
	kindCut                      // the stream takes no more output
	kindFinished                 // payload: nodev1.OutputFinished
)

// Flags of a head.
const (
	headTruncated = 1 << iota
	headCutStdout
	headCutStderr // must follow headCutStdout: see cutFlag
	headAll       = headTruncated | headCutStdout | headCutStderr
)

func cutFlag(s Stream) uint32 { return headCutStdout << s }

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// errBad is a record that is not one: cut off, damaged or never written.
var errBad = errors.New("bad record")

type record struct {
	kind    kind
	stream  Stream
	offset  int64
	seq     uint64
	at      int64
	payload []byte // valid until the next call of the scanner
}

// seedOf makes a journal's records worthless in any other journal.
func seedOf(sandbox, command string) uint32 {
	return crc32.Checksum([]byte(sandbox+"/"+command), castagnoli)
}

// appendRecord appends r, encoded for segment num, to b.
func appendRecord(b []byte, seed, num uint32, r record) []byte {
	le := binary.LittleEndian
	at := len(b)
	b = le.AppendUint32(b, 0)
	b = le.AppendUint32(b, uint32(len(r.payload)))
	b = append(b, byte(r.kind), byte(r.stream), 0, 0)
	b = le.AppendUint32(b, num)
	b = le.AppendUint64(b, uint64(r.offset))
	b = le.AppendUint64(b, r.seq)
	b = le.AppendUint64(b, uint64(r.at))
	b = append(b, r.payload...)
	le.PutUint32(b[at:], crc32.Update(seed, castagnoli, b[at+4:]))
	return b
}

// head makes a segment readable without the ones before it, so those can be
// deleted once acknowledged.
type head struct {
	// prev is the segment this one continues, 0 for none; only its first
	// prevLen bytes count. Segments between the two are void.
	prev    uint32
	prevLen int64
	flags   uint32
	start   [2]int64 // where the streams continue
	started int64    // when the command started, unix ms
}

func (h head) encode() []byte {
	le := binary.LittleEndian
	b := make([]byte, 0, headLen-headerLen)
	b = le.AppendUint32(b, h.prev)
	b = le.AppendUint32(b, h.flags)
	b = le.AppendUint64(b, uint64(h.prevLen))
	b = le.AppendUint64(b, uint64(h.start[0]))
	b = le.AppendUint64(b, uint64(h.start[1]))
	return le.AppendUint64(b, uint64(h.started))
}

func decodeHead(b []byte) (head, error) {
	if len(b) != headLen-headerLen {
		return head{}, errBad
	}
	le := binary.LittleEndian
	h := head{
		prev:    le.Uint32(b),
		flags:   le.Uint32(b[4:]),
		prevLen: int64(le.Uint64(b[8:])),
		start:   [2]int64{int64(le.Uint64(b[16:])), int64(le.Uint64(b[24:]))},
		started: int64(le.Uint64(b[32:])),
	}
	if h.prevLen < 0 || h.flags&^uint32(headAll) != 0 || !validOffset(h.start[0]) || !validOffset(h.start[1]) {
		return head{}, errBad
	}
	return h, nil
}

func validOffset(o int64) bool { return o >= 0 && o <= maxOffset }

// gapEnd decodes a gap's payload.
func (r record) gapEnd() (int64, error) {
	if len(r.payload) != gapLen-headerLen {
		return 0, errBad
	}
	to := int64(binary.LittleEndian.Uint64(r.payload))
	if !validOffset(to) || to <= r.offset {
		return 0, errBad
	}
	return to, nil
}

func gapRecord(s Stream, from, to int64, seq uint64, at int64) record {
	return record{kind: kindGap, stream: s, offset: from, seq: seq, at: at,
		payload: binary.LittleEndian.AppendUint64(nil, uint64(to))}
}

// scanner reads the records of one segment in order. Nothing it returns is
// unchecked: a record's length is bounded before it is used, and its CRC is
// verified before its content is.
type scanner struct {
	r    io.ReaderAt
	seed uint32
	num  uint32
	pos  int64 // of the next record
	end  int64 // where the segment's valid part ends

	buf []byte // bufLen long
	win []byte // part of buf that holds the file from winAt
	at  int64
}

// next returns the next record, io.EOF at the end, errBad (wrapped) for a
// damaged one, or the read's error. pos stays at a record that failed.
func (s *scanner) next() (record, error) {
	if s.pos == s.end {
		return record{}, io.EOF
	}
	b, err := s.peek(headerLen)
	if err != nil {
		return record{}, err
	}
	le := binary.LittleEndian
	n := le.Uint32(b[4:])
	if n > maxPayload {
		return record{}, fmt.Errorf("%w: length", errBad)
	}
	if b, err = s.peek(headerLen + int(n)); err != nil {
		return record{}, err
	}
	if crc32.Update(s.seed, castagnoli, b[4:]) != le.Uint32(b) {
		return record{}, fmt.Errorf("%w: checksum", errBad)
	}
	r := record{
		kind:    kind(b[8]),
		stream:  Stream(b[9]),
		offset:  int64(le.Uint64(b[16:])),
		seq:     le.Uint64(b[24:]),
		at:      int64(le.Uint64(b[32:])),
		payload: b[headerLen:],
	}
	if le.Uint32(b[12:]) != s.num || r.stream > Stderr || !validOffset(r.offset) ||
		(r.kind == kindData && n == 0) {
		return record{}, fmt.Errorf("%w: header", errBad)
	}
	s.pos += int64(len(b))
	return r, nil
}

// peek returns the n bytes at pos, n at most bufLen.
func (s *scanner) peek(n int) ([]byte, error) {
	if int64(n) > s.end-s.pos {
		return nil, fmt.Errorf("%w: cut off", errBad)
	}
	if skip := s.pos - s.at; skip < 0 || skip+int64(n) > int64(len(s.win)) {
		want := s.buf[:min(int64(len(s.buf)), s.end-s.pos)]
		k, err := s.r.ReadAt(want, s.pos)
		s.win, s.at = want[:k], s.pos
		if k < n {
			if err == nil || errors.Is(err, io.EOF) {
				err = fmt.Errorf("%w: cut off", errBad)
			}
			return nil, err
		}
	}
	return s.win[s.pos-s.at:][:n], nil
}
