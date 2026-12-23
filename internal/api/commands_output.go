package api

import (
	"bytes"
	"strings"
	"unicode/utf8"
)

// commandCappedBuffer accumulates command output up to limit bytes, in chunks
// reserved from a memory budget before they are allocated. Once the limit is
// reached, or the budget refuses a chunk, it keeps accepting writes so the
// caller can drain the node stream, and only sets truncated: the kept bytes are
// a prefix of the output, never a prefix with a hole, so a refusal stops the
// stream for good even if room comes back.
//
// The first chunk is the stream's floor, allocated outside the budget and
// never above floor bytes; every later chunk is reserved first. Not safe for
// concurrent use.
type commandCappedBuffer struct {
	// chunks hold the kept bytes in order. A nil entry was written out and
	// given back to the budget.
	chunks [][]byte
	// n is the kept length, allocated the capacity of every chunk made.
	n, allocated int
	limit        int
	lease        *commandMemoryLease
	// floor and chunk are the first chunk's largest size and the size of the
	// later ones.
	floor, chunk int
	// dropped is how many leading chunks were given back.
	dropped int
	// stopped: the budget refused a chunk; nothing more is kept.
	stopped bool
	// truncated: some output was not kept, for any reason.
	truncated bool
	// total counts every byte written, kept or not.
	total int64
}

// newCommandCappedBuffer returns a buffer that keeps at most limit bytes and
// draws its chunks from lease (nil: no budget).
func newCommandCappedBuffer(limit int, lease *commandMemoryLease) *commandCappedBuffer {
	b := &commandCappedBuffer{limit: limit, lease: lease, floor: commandStreamFloor, chunk: commandOutputChunk}
	if lease != nil {
		b.floor, b.chunk = lease.budget.floor, lease.budget.chunk
	}
	return b
}

// Write appends as much of p as fits. It never fails; a command's output is
// not an error condition.
func (b *commandCappedBuffer) Write(p []byte) {
	if len(p) == 0 {
		return
	}
	b.total += int64(len(p))
	for len(p) > 0 {
		if b.stopped || b.n >= b.limit {
			b.truncated = true
			return
		}
		room := 0
		if len(b.chunks) > 0 {
			last := b.chunks[len(b.chunks)-1]
			room = cap(last) - len(last)
		}
		if room == 0 {
			// The room left in the current chunk was used first; only now
			// does a refusal stop the stream.
			if !b.grow(len(p)) {
				b.stopped = true
				b.truncated = true
				return
			}
			continue
		}
		k := min(len(p), room, b.limit-b.n)
		last := &b.chunks[len(b.chunks)-1]
		*last = append(*last, p[:k]...)
		b.n += k
		p = p[k:]
	}
}

// grow adds room for at least need more bytes where it can: the floor chunk
// doubles up to its size, later chunks are reserved first. It reports false
// when the budget refuses.
func (b *commandCappedBuffer) grow(need int) bool {
	floor := min(b.floor, b.limit)
	if len(b.chunks) == 0 || (len(b.chunks) == 1 && cap(b.chunks[0]) < floor) {
		var old []byte
		if len(b.chunks) == 1 {
			old = b.chunks[0]
		}
		size := min(floor, max(512, 2*cap(old), len(old)+need))
		fresh := make([]byte, len(old), size)
		copy(fresh, old)
		if len(b.chunks) == 0 {
			b.chunks = append(b.chunks, fresh)
		} else {
			b.chunks[0] = fresh
		}
		b.allocated = size
		return true
	}
	size := min(b.chunk, b.limit-b.allocated)
	if size <= 0 || !b.lease.reserve(int64(size)) {
		return false
	}
	b.chunks = append(b.chunks, make([]byte, 0, size))
	b.allocated += size
	return true
}

// overLimit reports whether the command wrote more than the buffer's limit,
// whether or not the budget cut the answer earlier: the history keeps the same
// limit per stream.
func (b *commandCappedBuffer) overLimit() bool {
	return b.total > int64(b.limit)
}

// encodedLen is the number of kept bytes the answer carries: when output was
// cut, a trailing partial rune is dropped so a cut never splits a character.
func (b *commandCappedBuffer) encodedLen() int {
	if !b.truncated || b.n == 0 {
		return b.n
	}
	tail := make([]byte, utf8.UTFMax)
	pos := len(tail)
	for i := len(b.chunks) - 1; i >= 0 && pos > 0; i-- {
		c := b.chunks[i]
		take := min(pos, len(c))
		pos -= take
		copy(tail[pos:], c[len(c)-take:])
	}
	tail = tail[pos:]
	return b.n - (len(tail) - len(trimIncompleteRune(tail)))
}

// dropBefore gives chunks before index end back to the budget: their bytes
// were written out. The floor chunk was never reserved.
func (b *commandCappedBuffer) dropBefore(end int) {
	for ; b.dropped < end && b.dropped < len(b.chunks); b.dropped++ {
		size := cap(b.chunks[b.dropped])
		b.chunks[b.dropped] = nil
		if b.dropped > 0 {
			b.lease.give(int64(size))
		}
	}
}

// commandOutputReader reads the encoded bytes of a buffer in order.
type commandOutputReader struct {
	b    *commandCappedBuffer
	next int // chunk index
	off  int // offset in that chunk
	left int // bytes still to read
}

func (b *commandCappedBuffer) reader() *commandOutputReader {
	return &commandOutputReader{b: b, left: b.encodedLen()}
}

// read fills dst from the stream, fewer only at its end, and returns the count.
func (r *commandOutputReader) read(dst []byte) int {
	done := 0
	for done < len(dst) && r.left > 0 && r.next < len(r.b.chunks) {
		chunk := r.b.chunks[r.next]
		k := copy(dst[done:min(len(dst), done+r.left)], chunk[r.off:])
		done += k
		r.left -= k
		r.off += k
		if r.off >= len(chunk) {
			r.next++
			r.off = 0
		}
	}
	return done
}

// commandUTF8Stream joins node chunks into valid UTF-8, holding at most the
// three bytes of an incomplete rune between chunks. Node stdout and stderr are
// byte streams; the HTTP stream promises UTF-8 data, so a single rune may be
// split across two frames.
type commandUTF8Stream struct {
	pending []byte
	// order is the Exec event sequence in which the current pending tail
	// started. Zero means nothing is pending.
	order uint64
}

// Write returns the valid UTF-8 prefix completed by chunk. sequence is the
// node event order; it is recorded when a new incomplete tail starts so exit
// tails can be flushed in original receive order. It returns "" while the
// chunk only extends an incomplete rune.
func (s *commandUTF8Stream) Write(chunk []byte, sequence uint64) string {
	if len(chunk) == 0 {
		return ""
	}
	oldPending := len(s.pending)
	buf := make([]byte, 0, oldPending+len(chunk))
	buf = append(buf, s.pending...)
	buf = append(buf, chunk...)
	cut := completeUTF8Prefix(buf)
	ready := ""
	if cut > 0 {
		ready = strings.ToValidUTF8(string(buf[:cut]), "\uFFFD")
	}
	s.pending = bytes.Clone(buf[cut:])
	switch {
	case len(s.pending) == 0:
		s.order = 0
	case cut < oldPending:
		// Some of the earlier tail is still incomplete; keep its
		// original position.
	default:
		// The earlier tail was consumed, or there was none: the new
		// tail starts at this event.
		s.order = sequence
	}
	if len(s.pending) >= utf8.UTFMax {
		// More than a rune can use cannot be completed later; replace it
		// now instead of buffering without a bound.
		ready += strings.ToValidUTF8(string(s.pending), "\uFFFD")
		s.pending = nil
		s.order = 0
	}
	return ready
}

// Flush returns whatever is still buffered, replacing an incomplete final rune.
func (s *commandUTF8Stream) Flush() string {
	if len(s.pending) == 0 {
		return ""
	}
	ready := strings.ToValidUTF8(string(s.pending), "\uFFFD")
	s.pending = nil
	s.order = 0
	return ready
}

// completeUTF8Prefix returns the length of b that ends on a rune boundary. An
// incomplete rune at the end is left out; an invalid tail is returned as bytes
// so the caller can replace it.
func completeUTF8Prefix(b []byte) int {
	for i := 1; i <= utf8.UTFMax && i <= len(b); i++ {
		start := len(b) - i
		if !utf8.RuneStart(b[start]) {
			continue
		}
		if utf8.FullRune(b[start:]) {
			return len(b)
		}
		return start
	}
	return len(b)
}

// trimIncompleteRune drops a trailing rune that the byte cap cut in half.
func trimIncompleteRune(b []byte) []byte {
	for i := 1; i <= utf8.UTFMax && i <= len(b); i++ {
		start := len(b) - i
		if !utf8.RuneStart(b[start]) {
			continue
		}
		if !utf8.FullRune(b[start:]) {
			return b[:start]
		}
		return b
	}
	return b
}
