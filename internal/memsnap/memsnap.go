// Package memsnap is the file format of an encrypted memory snapshot: the
// stream QEMU writes for a VM's RAM and device state, cut into pieces that
// are compressed (zstd) and sealed (AES-256-GCM) with the snapshot's 32-byte
// key (package memkey keeps that key sealed to a node).
//
//	file  = magic "BBRMEM01" | header_len uint32 BE | header (JSON) | piece*
//	piece = ct_len uint32 BE | ciphertext (ct_len bytes)
//
// The header is plain on disk, so a node can check it without the key, but
// every piece authenticates it: hh, the SHA-256 of magic, header_len and
// header exactly as stored, is part of each piece's associated data, together
// with the piece index and a flag marking the final piece. A header changed,
// two pieces swapped, one dropped or duplicated, the file cut or extended,
// or another key all make a piece fail to open (ErrCorrupt).
//
// The stream is cut into chunks of exactly 1 MiB (the last one may be shorter
// or empty). There is always a final piece, even for an empty stream. Piece i
// is sealed with the nonce 0x00000000 ‖ i (uint64 BE), so one key must seal
// one file only: a key that sealed two files would reuse nonces and break
// AES-GCM. The server makes a fresh random key per snapshot.
//
// A Reader hands out a piece's plaintext only after that piece authenticated,
// but it can't know the file is whole until its final piece: plaintext
// returned earlier may belong to a file that turns out to be cut. Whoever
// consumes the stream (QEMU's incoming migration) must be discarded on any
// error from Read.
//
// Nothing in this package logs, and no error holds key or plaintext bytes.
package memsnap

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"

	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
)

const (
	magic = "BBRMEM01"
	// FormatVersion is the only Header.Format this package reads and writes.
	FormatVersion = 1
	// KeySize is the size of the key that seals a file.
	KeySize = memkey.KeySize
	// ChunkSize is the size of a chunk of the stream: every piece but the
	// last holds exactly this much plaintext.
	ChunkSize = 1 << 20
	// MaxHeaderLen bounds the JSON header.
	MaxHeaderLen = 4 << 10
	// MaxWorkers is the most workers a Writer or Reader takes.
	MaxWorkers = 8

	gcmTag = 16
	// maxCiphertext is the largest ct_len read: a chunk, zstd's worst-case
	// expansion of it (block headers and frame header, with margin) and the
	// GCM tag.
	maxCiphertext = ChunkSize + ChunkSize>>7 + 1024 + gcmTag
	maxStringLen  = 256
)

// ErrCorrupt is returned (wrapped) when a file is damaged, cut, extended,
// reordered or sealed with another key. The two causes can't be told apart.
var ErrCorrupt = errors.New("memsnap: corrupt or wrong key")

// ErrFormat is returned (wrapped) when a file is not a memory snapshot this
// package knows: bad magic, another format version or an unreadable header.
var ErrFormat = errors.New("memsnap: unknown format")

// ErrClosed is returned by a Writer or Reader used after Close.
var ErrClosed = errors.New("memsnap: closed")

// Header describes the VM a snapshot was taken from. It is stored as JSON in
// the clear and authenticated by every piece.
type Header struct {
	// Format is FormatVersion.
	Format int `json:"format"`
	// SandboxID is the sandbox the snapshot belongs to.
	SandboxID string `json:"sandbox_id"`
	// MemoryID is the memory snapshot's id (memkey.ValidMemoryID).
	MemoryID string `json:"memory_id"`
	// DiskEpoch is the disk generation the memory was taken with: it only
	// resumes on that disk.
	DiskEpoch uint64 `json:"disk_epoch"`
	// QEMUVersion, Machine and CPUModel must match for the memory to load.
	QEMUVersion string `json:"qemu_version"`
	Machine     string `json:"machine"`
	CPUModel    string `json:"cpu_model"`
	// VCPUs, MemoryMiB and DiskGiB are the VM's size.
	VCPUs     int `json:"vcpus"`
	MemoryMiB int `json:"memory_mib"`
	DiskGiB   int `json:"disk_gib"`
	// KeyID names the node memory key pair the key was sealed to
	// (memkey.KeyID).
	KeyID string `json:"key_id"`
	// CreatedAtUnixMs is when the snapshot was taken.
	CreatedAtUnixMs int64 `json:"created_at_unix_ms"`
}

// validate checks the fields' shape. Errors wrap ErrFormat.
func (h *Header) validate() error {
	switch {
	case h.Format != FormatVersion:
		return fmt.Errorf("%w: header format %d", ErrFormat, h.Format)
	case h.SandboxID == "" || len(h.SandboxID) > memkey.MaxSandboxIDLen:
		return fmt.Errorf("%w: header sandbox_id", ErrFormat)
	case !memkey.ValidMemoryID(h.MemoryID):
		return fmt.Errorf("%w: header memory_id", ErrFormat)
	case h.VCPUs <= 0 || h.MemoryMiB <= 0 || h.DiskGiB < 0:
		return fmt.Errorf("%w: header size", ErrFormat)
	case len(h.QEMUVersion) > maxStringLen || len(h.Machine) > maxStringLen ||
		len(h.CPUModel) > maxStringLen || len(h.KeyID) > maxStringLen:
		return fmt.Errorf("%w: header string too long", ErrFormat)
	}
	return nil
}

// encodeHeader returns magic ‖ header_len ‖ header for h.
func encodeHeader(h Header) ([]byte, error) {
	if err := h.validate(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(h)
	if err != nil {
		return nil, fmt.Errorf("memsnap: encode header: %w", err)
	}
	if len(body) > MaxHeaderLen {
		return nil, fmt.Errorf("memsnap: header has %d bytes, at most %d", len(body), MaxHeaderLen)
	}
	out := make([]byte, 0, len(magic)+4+len(body))
	out = append(out, magic...)
	out = binary.BigEndian.AppendUint32(out, uint32(len(body)))
	return append(out, body...), nil
}

// readHeader reads and checks magic and header from r. It returns the header
// and hh, the hash that binds the pieces to it.
func readHeader(r io.Reader) (Header, [sha256.Size]byte, error) {
	var hh [sha256.Size]byte
	var fixed [len(magic) + 4]byte
	if n, err := io.ReadFull(r, fixed[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			if n < len(magic) || string(fixed[:len(magic)]) != magic {
				return Header{}, hh, fmt.Errorf("%w: short or bad magic", ErrFormat)
			}
			return Header{}, hh, fmt.Errorf("%w: header cut", ErrCorrupt)
		}
		return Header{}, hh, fmt.Errorf("memsnap: read header: %w", err)
	}
	if string(fixed[:len(magic)]) != magic {
		return Header{}, hh, fmt.Errorf("%w: bad magic", ErrFormat)
	}
	n := binary.BigEndian.Uint32(fixed[len(magic):])
	if n == 0 || n > MaxHeaderLen {
		return Header{}, hh, fmt.Errorf("%w: header length %d", ErrFormat, n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return Header{}, hh, fmt.Errorf("%w: header cut", ErrCorrupt)
		}
		return Header{}, hh, fmt.Errorf("memsnap: read header: %w", err)
	}
	var h Header
	if err := json.Unmarshal(body, &h, json.RejectUnknownMembers(true)); err != nil {
		return Header{}, hh, fmt.Errorf("%w: header does not parse", ErrFormat)
	}
	if err := h.validate(); err != nil {
		return Header{}, hh, err
	}
	sum := sha256.New()
	sum.Write(fixed[:])
	sum.Write(body)
	sum.Sum(hh[:0])
	return h, hh, nil
}

// ReadHeader reads the header of a file from r without the key, checking
// magic, format version and the fields' shape. The pieces are not read, so
// the header is not yet authenticated: only NewReader proves it was not
// changed. Errors wrap ErrFormat, or ErrCorrupt for a header that is cut.
func ReadHeader(r io.Reader) (Header, error) {
	h, _, err := readHeader(r)
	return h, err
}

func newAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("memsnap: the key has %d bytes, want %d", len(key), KeySize)
	}
	blk, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("memsnap: cipher: %w", err)
	}
	aead, err := cipher.NewGCM(blk)
	if err != nil {
		return nil, fmt.Errorf("memsnap: gcm: %w", err)
	}
	return aead, nil
}

func checkWorkers(workers int) error {
	if workers < 1 || workers > MaxWorkers {
		return fmt.Errorf("memsnap: %d workers, want 1 to %d", workers, MaxWorkers)
	}
	return nil
}

// pieceNonce is 4 zero bytes ‖ index (uint64 BE).
func pieceNonce(idx uint64) [12]byte {
	var n [12]byte
	binary.BigEndian.PutUint64(n[4:], idx)
	return n
}

// pieceAAD is hh ‖ index (uint64 BE) ‖ last flag.
func pieceAAD(hh [sha256.Size]byte, idx uint64, last bool) [sha256.Size + 9]byte {
	var a [sha256.Size + 9]byte
	copy(a[:], hh[:])
	binary.BigEndian.PutUint64(a[sha256.Size:], idx)
	if last {
		a[sha256.Size+8] = 1
	}
	return a
}

// sealPiece compresses chunk and seals it; the result is ct_len ‖ ciphertext,
// ready to write.
func sealPiece(aead cipher.AEAD, enc *zstd.Encoder, hh [sha256.Size]byte, idx uint64, last bool, chunk []byte) []byte {
	comp := enc.EncodeAll(chunk, make([]byte, 0, len(chunk)/2+64))
	nonce := pieceNonce(idx)
	aad := pieceAAD(hh, idx, last)
	out := make([]byte, 4, 4+len(comp)+gcmTag)
	out = aead.Seal(out, nonce[:], comp, aad[:])
	binary.BigEndian.PutUint32(out, uint32(len(out)-4))
	return out
}

// Writer seals a stream into a file. Create it with NewWriter, Write the
// stream, and always Close it, also after an error, to end its goroutines.
// Write and Close must not be called concurrently.
type Writer struct {
	w    io.Writer
	aead cipher.AEAD
	enc  *zstd.Encoder
	hh   [sha256.Size]byte

	buf    []byte
	idx    uint64
	closed bool

	jobs  chan wjob
	order chan chan []byte
	wg    sync.WaitGroup // the workers
	coll  sync.WaitGroup // the collector

	size atomic.Uint64
	mu   sync.Mutex
	err  error // first error of the underlying writer
}

type wjob struct {
	idx   uint64
	last  bool
	chunk []byte
	res   chan []byte
}

// NewWriter starts a file on w for the stream described by h, sealed with
// key (32 bytes), and writes magic and header at once. workers (1 to 8)
// compress and seal pieces in parallel; the memory held is bounded by
// WriterMemory(workers). A key must never seal two files.
func NewWriter(w io.Writer, key []byte, h Header, workers int) (*Writer, error) {
	if err := checkWorkers(workers); err != nil {
		return nil, err
	}
	aead, err := newAEAD(key)
	if err != nil {
		return nil, err
	}
	hdr, err := encodeHeader(h)
	if err != nil {
		return nil, err
	}
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(workers),
		zstd.WithWindowSize(ChunkSize),
		zstd.WithZeroFrames(false))
	if err != nil {
		return nil, fmt.Errorf("memsnap: zstd encoder: %w", err)
	}
	if _, err := w.Write(hdr); err != nil {
		_ = enc.Close()
		return nil, fmt.Errorf("memsnap: write header: %w", err)
	}
	wr := &Writer{
		w:     w,
		aead:  aead,
		enc:   enc,
		hh:    sha256.Sum256(hdr),
		buf:   make([]byte, 0, ChunkSize),
		jobs:  make(chan wjob, workers),
		order: make(chan chan []byte, 2*workers),
	}
	wr.size.Store(uint64(len(hdr)))
	for range workers {
		wr.wg.Go(wr.work)
	}
	wr.coll.Go(wr.collect)
	return wr, nil
}

func (w *Writer) work() {
	for j := range w.jobs {
		j.res <- sealPiece(w.aead, w.enc, w.hh, j.idx, j.last, j.chunk)
	}
}

// collect writes sealed pieces in order. After a write error it keeps
// draining, so the producer never blocks.
func (w *Writer) collect() {
	for res := range w.order {
		piece := <-res
		if w.failed() != nil {
			continue
		}
		if _, err := w.w.Write(piece); err != nil {
			w.mu.Lock()
			w.err = fmt.Errorf("memsnap: write piece: %w", err)
			w.mu.Unlock()
			continue
		}
		w.size.Add(uint64(len(piece)))
	}
}

func (w *Writer) failed() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// flush hands the current chunk to the workers.
func (w *Writer) flush(last bool) {
	res := make(chan []byte, 1)
	j := wjob{idx: w.idx, last: last, chunk: w.buf, res: res}
	w.idx++
	if last {
		w.buf = nil
	} else {
		w.buf = make([]byte, 0, ChunkSize)
	}
	w.order <- res
	w.jobs <- j
}

// Write adds p to the stream. It returns the first error the underlying
// writer gave, as soon as a later Write sees it.
func (w *Writer) Write(p []byte) (int, error) {
	if w.closed {
		return 0, ErrClosed
	}
	n := 0
	for len(p) > 0 {
		if err := w.failed(); err != nil {
			return n, err
		}
		k := min(len(p), ChunkSize-len(w.buf))
		w.buf = append(w.buf, p[:k]...)
		p = p[k:]
		n += k
		if len(w.buf) == ChunkSize {
			w.flush(false)
		}
	}
	return n, nil
}

// Close seals the rest of the stream as the final piece, waits until every
// piece is written and returns the first error of the underlying writer. It
// does not close it. A second Close returns ErrClosed.
func (w *Writer) Close() error {
	if w.closed {
		return ErrClosed
	}
	w.closed = true
	w.flush(true)
	close(w.jobs)
	close(w.order)
	w.wg.Wait()
	w.coll.Wait()
	cerr := w.enc.Close()
	if err := w.failed(); err != nil {
		return err
	}
	if cerr != nil {
		return fmt.Errorf("memsnap: zstd encoder: %w", cerr)
	}
	return nil
}

// Size is the number of bytes written to the underlying writer so far:
// magic and header, and the pieces already written.
func (w *Writer) Size() uint64 { return w.size.Load() }

// zstdState is the allowance per worker for the zstd encoder or decoder's own
// state (window, tables, history): about four windows of ChunkSize. It is an
// allowance for sizing, not a measurement.
const zstdState = 4 * ChunkSize

// WriterMemory is an upper bound, in bytes, of the memory a Writer with that
// many workers holds at once, for sizing limits such as RLIMIT_MEMLOCK. With
// w = workers, every term is a piece in a buffer or channel of the Writer:
//
//	ChunkSize                      the chunk Write is filling
//	ChunkSize                      the chunk flush is handing over (blocked on order)
//	w * ChunkSize                  jobs channel, capacity w, plaintext chunks
//	w * (ChunkSize + 2*maxCiphertext)  workers: chunk, compressed, sealed
//	2w * maxCiphertext             order channel, capacity 2w, sealed pieces
//	maxCiphertext                  the piece the collector is writing
//	w * zstdState                  the encoder's own state per worker
//
// A sealed piece with its 4-byte length field stays under maxCiphertext, as
// the zstd expansion allowance in maxCiphertext is far larger than the
// actual worst case.
func WriterMemory(workers int) int {
	w := max(workers, 0)
	return 2*ChunkSize + w*ChunkSize + w*(ChunkSize+2*maxCiphertext) +
		2*w*maxCiphertext + maxCiphertext + w*zstdState
}

// ReaderMemory is an upper bound, in bytes, of the memory a Reader with that
// many workers holds at once, for sizing limits such as RLIMIT_MEMLOCK. With
// w = workers:
//
//	maxCiphertext                  the piece the read loop is filling
//	w * maxCiphertext              jobs channel, capacity w, sealed pieces
//	w * (2*maxCiphertext + ChunkSize)  workers: sealed, decrypted (compressed), plaintext
//	2w * ChunkSize                 order channel, capacity 2w, plaintext pieces
//	ChunkSize                      the piece Read is handing out (cur)
//	w * zstdState                  the decoder's own state per worker
func ReaderMemory(workers int) int {
	w := max(workers, 0)
	return maxCiphertext + w*maxCiphertext + w*(2*maxCiphertext+ChunkSize) +
		2*w*ChunkSize + ChunkSize + w*zstdState
}

// Reader opens a file as a stream. Read returns plaintext only from pieces
// that authenticated. Call Close when done, also before the end of the
// stream, to end its goroutines; Close can't interrupt a Read of the
// underlying reader, so close that reader first when it may block.
type Reader struct {
	aead cipher.AEAD
	dec  *zstd.Decoder
	hh   [sha256.Size]byte

	jobs  chan rjob
	order chan chan rres
	done  chan struct{}
	wg    sync.WaitGroup

	cur      []byte
	finished bool
	err      error
	closed   bool
}

type rjob struct {
	idx  uint64
	last bool
	ct   []byte
	res  chan rres
}

type rres struct {
	data []byte
	last bool
	err  error
}

// NewReader reads and checks the header from r and starts opening pieces
// with key (32 bytes) on workers goroutines (1 to 8); the memory held is
// bounded by ReaderMemory(workers). The returned header is authenticated by
// the pieces only as they are read.
func NewReader(r io.Reader, key []byte, workers int) (*Reader, Header, error) {
	if err := checkWorkers(workers); err != nil {
		return nil, Header{}, err
	}
	aead, err := newAEAD(key)
	if err != nil {
		return nil, Header{}, err
	}
	h, hh, err := readHeader(r)
	if err != nil {
		return nil, Header{}, err
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(workers),
		zstd.WithDecoderMaxMemory(ChunkSize),
		zstd.WithDecoderMaxWindow(ChunkSize))
	if err != nil {
		return nil, Header{}, fmt.Errorf("memsnap: zstd decoder: %w", err)
	}
	rd := &Reader{
		aead:  aead,
		dec:   dec,
		hh:    hh,
		jobs:  make(chan rjob, workers),
		order: make(chan chan rres, 2*workers),
		done:  make(chan struct{}),
	}
	for range workers {
		rd.wg.Go(rd.work)
	}
	rd.wg.Go(func() { rd.loop(r) })
	return rd, h, nil
}

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

// readLen reads a ct_len; eof is true when r ended cleanly before it.
func readLen(r io.Reader) (n int, eof bool, err error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		switch err {
		case io.EOF:
			return 0, true, nil
		case io.ErrUnexpectedEOF:
			return 0, false, corrupt("length field cut")
		}
		return 0, false, fmt.Errorf("memsnap: read: %w", err)
	}
	n = int(binary.BigEndian.Uint32(b[:]))
	if n < gcmTag || n > maxCiphertext {
		return 0, false, corrupt("piece length %d", n)
	}
	return n, false, nil
}

// fail queues err as the next result.
func (r *Reader) fail(err error) {
	res := make(chan rres, 1)
	res <- rres{err: err}
	select {
	case r.order <- res:
	case <-r.done:
	}
}

// loop reads the pieces from src in order. A piece is the final one when src
// ends right after it, which its authentication then confirms or refuses.
func (r *Reader) loop(src io.Reader) {
	defer close(r.jobs)
	defer close(r.order)
	n, eof, err := readLen(src)
	if err == nil && eof {
		err = corrupt("no pieces")
	}
	if err != nil {
		r.fail(err)
		return
	}
	for idx := uint64(0); ; idx++ {
		ct := make([]byte, n)
		if _, err := io.ReadFull(src, ct); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				err = corrupt("piece %d cut", idx)
			} else {
				err = fmt.Errorf("memsnap: read: %w", err)
			}
			r.fail(err)
			return
		}
		next, eof, err := readLen(src)
		if err != nil {
			r.fail(err)
			return
		}
		res := make(chan rres, 1)
		select {
		case r.order <- res:
		case <-r.done:
			return
		}
		select {
		case r.jobs <- rjob{idx: idx, last: eof, ct: ct, res: res}:
		case <-r.done:
			return
		}
		if eof {
			return
		}
		n = next
	}
}

func (r *Reader) work() {
	for {
		select {
		case j, ok := <-r.jobs:
			if !ok {
				return
			}
			j.res <- r.open(j)
		case <-r.done:
			return
		}
	}
}

func (r *Reader) open(j rjob) rres {
	nonce := pieceNonce(j.idx)
	aad := pieceAAD(r.hh, j.idx, j.last)
	comp, err := r.aead.Open(nil, nonce[:], j.ct, aad[:])
	if err != nil {
		return rres{err: corrupt("piece %d does not authenticate", j.idx)}
	}
	data, err := r.dec.DecodeAll(comp, make([]byte, 0, ChunkSize))
	if err != nil {
		return rres{err: corrupt("piece %d does not decompress", j.idx)}
	}
	if len(data) > ChunkSize || (!j.last && len(data) != ChunkSize) {
		return rres{err: corrupt("piece %d has %d bytes", j.idx, len(data))}
	}
	return rres{data: data, last: j.last}
}

// Read returns the plaintext stream. It returns io.EOF only after the final
// piece authenticated and the underlying reader ended right after it; every
// other failure wraps ErrCorrupt (or is an I/O error of the underlying
// reader) and is returned again by every later Read.
func (r *Reader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, ErrClosed
	}
	for len(r.cur) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.finished {
			r.err = io.EOF
			return 0, io.EOF
		}
		if len(p) == 0 {
			return 0, nil
		}
		r.next()
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

func (r *Reader) next() {
	resc, ok := <-r.order
	if !ok {
		r.err = corrupt("no final piece")
		return
	}
	res := <-resc
	if res.err != nil {
		r.err = res.err
		return
	}
	r.cur = res.data
	r.finished = res.last
}

// Close ends the Reader's goroutines and releases its buffers. It does not
// close the underlying reader.
func (r *Reader) Close() error {
	if r.closed {
		return ErrClosed
	}
	r.closed = true
	close(r.done)
	r.wg.Wait()
	r.dec.Close()
	r.cur = nil
	return nil
}

var _ io.WriteCloser = (*Writer)(nil)
var _ io.ReadCloser = (*Reader)(nil)
