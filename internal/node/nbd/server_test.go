package nbd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// nbdsrvFixture is a Serve instance on a unix socket in a short temporary
// directory.
type nbdsrvFixture struct {
	path   string
	cancel context.CancelFunc
	done   chan error
	once   sync.Once
	err    error
}

// nbdsrvStart serves exp on a new unix socket until the test ends.
func nbdsrvStart(t *testing.T, exp Export, opts ServerOptions) *nbdsrvFixture {
	t.Helper()
	if opts.Name == "" {
		opts.Name = "lazy"
	}
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}
	path := filepath.Join(nbdShortTempDir(t), "lazy.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("listen %s: %v", path, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	f := &nbdsrvFixture{path: path, cancel: cancel, done: make(chan error, 1)}
	go func() { f.done <- Serve(ctx, ln, exp, opts) }()
	t.Cleanup(func() {
		if err := f.stop(); err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return f
}

// stop cancels the server and waits for Serve to return.
func (f *nbdsrvFixture) stop() error {
	f.once.Do(func() {
		f.cancel()
		select {
		case f.err = <-f.done:
		case <-time.After(10 * time.Second):
			f.err = errors.New("Serve did not return within 10s")
		}
	})
	return f.err
}

// dial connects the package's client, which negotiates structured replies.
func (f *nbdsrvFixture) dial(t *testing.T, opts Options) *Client {
	t.Helper()
	if opts.Export == "" {
		opts.Export = "lazy"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, f.path, opts)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// raw connects an unix socket without a handshake.
func (f *nbdsrvFixture) raw(t *testing.T) *nbdsrvRaw {
	t.Helper()
	var d net.Dialer
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := d.DialContext(ctx, "unix", f.path)
	if err != nil {
		t.Fatalf("dial raw: %v", err)
	}
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		conn.Close()
		t.Fatalf("dial raw: got %T, want *net.UnixConn", conn)
	}
	if err := uc.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set raw deadline: %v", err)
	}
	r := &nbdsrvRaw{t: t, conn: uc, br: bufio.NewReader(uc)}
	t.Cleanup(func() { _ = uc.Close() })
	return r
}

// nbdsrvRaw is a hand-rolled client for the handshake and simple replies.
type nbdsrvRaw struct {
	t    *testing.T
	conn *net.UnixConn
	br   *bufio.Reader
}

func nbdsrvEncGo(name string, infos ...uint16) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(name)))
	b = append(b, name...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(infos)))
	for _, info := range infos {
		b = binary.BigEndian.AppendUint16(b, info)
	}
	return b
}

func (r *nbdsrvRaw) greeting(structured, noZeroes bool) {
	r.t.Helper()
	var g [18]byte
	if _, err := io.ReadFull(r.br, g[:]); err != nil {
		r.t.Fatalf("read greeting: %v", err)
	}
	if m := binary.BigEndian.Uint64(g[0:]); m != magicNBD {
		r.t.Fatalf("greeting magic %#x", m)
	}
	if m := binary.BigEndian.Uint64(g[8:]); m != magicIHaveOpt {
		r.t.Fatalf("greeting option magic %#x", m)
	}
	if hf := binary.BigEndian.Uint16(g[16:]); hf&flagFixedNewstyle == 0 {
		r.t.Fatalf("handshake flags %#x lack fixed newstyle", hf)
	}
	flags := flagCFixedNewstyle
	if noZeroes {
		flags |= flagCNoZeroes
	}
	if _, err := r.conn.Write(binary.BigEndian.AppendUint32(nil, flags)); err != nil {
		r.t.Fatalf("write client flags: %v", err)
	}
	if structured {
		r.sendOption(optStructuredReply, nil)
		if typ, _ := r.readOptionReply(optStructuredReply); typ != repAck {
			r.t.Fatalf("structured reply answer %s", repName(typ))
		}
	}
}

func (r *nbdsrvRaw) sendOption(opt uint32, data []byte) {
	r.t.Helper()
	if _, err := r.conn.Write(nbdsrvAppendOption(nil, opt, data)); err != nil {
		r.t.Fatalf("send %s: %v", optionName(opt), err)
	}
}

// nbdsrvAppendOption appends one client option request to b.
func nbdsrvAppendOption(b []byte, opt uint32, data []byte) []byte {
	b = binary.BigEndian.AppendUint64(b, magicIHaveOpt)
	b = binary.BigEndian.AppendUint32(b, opt)
	b = binary.BigEndian.AppendUint32(b, uint32(len(data)))
	return append(b, data...)
}

func (r *nbdsrvRaw) readOptionReply(opt uint32) (typ uint32, data []byte) {
	r.t.Helper()
	var h [20]byte
	if _, err := io.ReadFull(r.br, h[:]); err != nil {
		r.t.Fatalf("read %s reply: %v", optionName(opt), err)
	}
	if m := binary.BigEndian.Uint64(h[:]); m != magicOptReply {
		r.t.Fatalf("option reply magic %#x", m)
	}
	if got := binary.BigEndian.Uint32(h[8:]); got != opt {
		r.t.Fatalf("option reply for %s, want %s", optionName(got), optionName(opt))
	}
	typ = binary.BigEndian.Uint32(h[12:])
	data = make([]byte, binary.BigEndian.Uint32(h[16:]))
	if _, err := io.ReadFull(r.br, data); err != nil {
		r.t.Fatalf("read %s reply data: %v", optionName(opt), err)
	}
	return typ, data
}

// goToTransmission sends NBD_OPT_GO and consumes its info replies and ack.
func (r *nbdsrvRaw) goToTransmission(name string) {
	r.t.Helper()
	r.sendOption(optGo, nbdsrvEncGo(name, infoExport, infoBlockSize))
	sawExport := false
	for {
		typ, data := r.readOptionReply(optGo)
		switch typ {
		case repAck:
			if !sawExport {
				r.t.Fatal("GO acked without NBD_INFO_EXPORT")
			}
			return
		case repInfo:
			if len(data) >= 2 && binary.BigEndian.Uint16(data) == infoExport {
				sawExport = true
			}
		default:
			r.t.Fatalf("GO answered %s", repName(typ))
		}
	}
}

func (r *nbdsrvRaw) request(cmd, flags uint16, cookie, off uint64, length uint32, payload []byte) {
	r.t.Helper()
	var h [requestHeaderLength]byte
	binary.BigEndian.PutUint32(h[0:], magicRequest)
	binary.BigEndian.PutUint16(h[4:], flags)
	binary.BigEndian.PutUint16(h[6:], cmd)
	binary.BigEndian.PutUint64(h[8:], cookie)
	binary.BigEndian.PutUint64(h[16:], off)
	binary.BigEndian.PutUint32(h[24:], length)
	if _, err := r.conn.Write(h[:]); err != nil {
		r.t.Fatalf("send %s: %v", cmdName(cmd), err)
	}
	if len(payload) > 0 {
		if _, err := r.conn.Write(payload); err != nil {
			r.t.Fatalf("send %s payload: %v", cmdName(cmd), err)
		}
	}
}

func (r *nbdsrvRaw) readSimpleHeader(cookie uint64) (errno uint32) {
	r.t.Helper()
	var h [16]byte
	if _, err := io.ReadFull(r.br, h[:]); err != nil {
		r.t.Fatalf("read reply: %v", err)
	}
	if m := binary.BigEndian.Uint32(h[:]); m != magicSimpleReply {
		r.t.Fatalf("reply magic %#x, want simple", m)
	}
	if got := binary.BigEndian.Uint64(h[8:]); got != cookie {
		r.t.Fatalf("reply cookie %d, want %d", got, cookie)
	}
	return binary.BigEndian.Uint32(h[4:])
}

// readSimpleAny reads a simple reply from any request, returning its cookie
// and, for a success, n bytes of data.
func (r *nbdsrvRaw) readSimpleAny(n int) (errno uint32, cookie uint64, data []byte) {
	r.t.Helper()
	var h [16]byte
	if _, err := io.ReadFull(r.br, h[:]); err != nil {
		r.t.Fatalf("read reply: %v", err)
	}
	if m := binary.BigEndian.Uint32(h[:]); m != magicSimpleReply {
		r.t.Fatalf("reply magic %#x, want simple", m)
	}
	errno = binary.BigEndian.Uint32(h[4:])
	cookie = binary.BigEndian.Uint64(h[8:])
	if errno == 0 && n > 0 {
		data = make([]byte, n)
		if _, err := io.ReadFull(r.br, data); err != nil {
			r.t.Fatalf("read reply data: %v", err)
		}
	}
	return errno, cookie, data
}

// readSimple reads a simple reply and requires errno, returning no data.
func (r *nbdsrvRaw) readSimple(errno uint32, cookie uint64) {
	r.t.Helper()
	if got := r.readSimpleHeader(cookie); got != errno {
		r.t.Fatalf("errno %d (%s), want %d (%s)", got, errnoName(got), errno, errnoName(errno))
	}
}

// readSimpleData reads a successful simple reply of n bytes.
func (r *nbdsrvRaw) readSimpleData(cookie uint64, n int) []byte {
	r.t.Helper()
	if got := r.readSimpleHeader(cookie); got != 0 {
		r.t.Fatalf("read failed with %s", errnoName(got))
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(r.br, p); err != nil {
		r.t.Fatalf("read reply data: %v", err)
	}
	return p
}

// readChunkAny reads one structured reply chunk header from any request.
func (r *nbdsrvRaw) readChunkAny() (flags, typ uint16, cookie uint64, length uint32) {
	r.t.Helper()
	var h [20]byte
	if _, err := io.ReadFull(r.br, h[:]); err != nil {
		r.t.Fatalf("read chunk: %v", err)
	}
	if m := binary.BigEndian.Uint32(h[:]); m != magicStructured {
		r.t.Fatalf("chunk magic %#x", m)
	}
	return binary.BigEndian.Uint16(h[4:]), binary.BigEndian.Uint16(h[6:]),
		binary.BigEndian.Uint64(h[8:]), binary.BigEndian.Uint32(h[16:])
}

// readChunk reads one structured reply chunk header.
func (r *nbdsrvRaw) readChunk(cookie uint64) (flags, typ uint16, length uint32) {
	r.t.Helper()
	flags, typ, got, length := r.readChunkAny()
	if got != cookie {
		r.t.Fatalf("chunk cookie %d, want %d", got, cookie)
	}
	return flags, typ, length
}

// readDataReply reads one successful read reply in the negotiated mode.
func (r *nbdsrvRaw) readDataReply(structured bool, n int) (cookie uint64, data []byte) {
	r.t.Helper()
	if !structured {
		errno, cookie, data := r.readSimpleAny(n)
		if errno != 0 {
			r.t.Fatalf("read failed with %s", errnoName(errno))
		}
		return cookie, data
	}
	flags, typ, cookie, length := r.readChunkAny()
	if flags != replyFlagDone || typ != replyOffsetData {
		r.t.Fatalf("data chunk flags %#x type %#x", flags, typ)
	}
	p := r.readChunkPayload(length)
	if len(p) != 8+n {
		r.t.Fatalf("data chunk payload %d bytes, want %d", len(p), 8+n)
	}
	return cookie, p[8:]
}

// readChunkPayload reads length bytes of chunk payload.
func (r *nbdsrvRaw) readChunkPayload(n uint32) []byte {
	r.t.Helper()
	p := make([]byte, n)
	if _, err := io.ReadFull(r.br, p); err != nil {
		r.t.Fatalf("read chunk payload: %v", err)
	}
	return p
}

// readChunkError reads one structured error chunk with the given cookie and
// requires its errno and empty message.
func (r *nbdsrvRaw) readChunkError(cookie uint64, want uint32) {
	r.t.Helper()
	flags, typ, length := r.readChunk(cookie)
	if flags != replyFlagDone || typ != replyError || length != 6 {
		r.t.Fatalf("error chunk flags %#x type %#x length %d", flags, typ, length)
	}
	p := r.readChunkPayload(length)
	if errno := binary.BigEndian.Uint32(p); errno != want {
		r.t.Fatalf("error chunk errno %s, want %s", errnoName(errno), errnoName(want))
	}
	if msgLen := binary.BigEndian.Uint16(p[4:]); msgLen != 0 {
		r.t.Fatalf("error chunk message of %d bytes, want empty", msgLen)
	}
}

// expectClosed drains the connection until the server closes it.
func (r *nbdsrvRaw) expectClosed() {
	r.t.Helper()
	if err := r.conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		r.t.Fatalf("set deadline: %v", err)
	}
	_, err := io.Copy(io.Discard, r.br)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		r.t.Fatal("connection still open after 10s")
	}
}

// nbdsrvMemExport serves bytes from memory and records ReadAt concurrency.
type nbdsrvMemExport struct {
	data []byte
	// errAt, if set, makes ReadAt fail with err at matching offsets.
	errAt func(off, n uint64) bool
	err   error

	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	calls       atomic.Int64
}

func (e *nbdsrvMemExport) Size() uint64 { return uint64(len(e.data)) }

func (e *nbdsrvMemExport) ReadAt(_ context.Context, p []byte, off uint64) error {
	n := e.inFlight.Add(1)
	defer e.inFlight.Add(-1)
	for {
		maxes := e.maxInFlight.Load()
		if n <= maxes || e.maxInFlight.CompareAndSwap(maxes, n) {
			break
		}
	}
	e.calls.Add(1)
	if e.err != nil && (e.errAt == nil || e.errAt(off, uint64(len(p)))) {
		return e.err
	}
	if off > uint64(len(e.data)) || uint64(len(p)) > uint64(len(e.data))-off {
		return fmt.Errorf("export: read %d+%d past end %d", off, len(p), len(e.data))
	}
	copy(p, e.data[off:])
	return nil
}

// nbdsrvGateExport blocks every ReadAt until gate is closed.
type nbdsrvGateExport struct {
	data        []byte
	start       chan struct{}
	gate        chan struct{}
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	calls       atomic.Int64
}

func (e *nbdsrvGateExport) Size() uint64 { return uint64(len(e.data)) }

func (e *nbdsrvGateExport) ReadAt(ctx context.Context, p []byte, off uint64) error {
	n := e.inFlight.Add(1)
	defer e.inFlight.Add(-1)
	for {
		maxes := e.maxInFlight.Load()
		if n <= maxes || e.maxInFlight.CompareAndSwap(maxes, n) {
			break
		}
	}
	e.calls.Add(1)
	select {
	case e.start <- struct{}{}:
	default:
	}
	select {
	case <-e.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	copy(p, e.data[off:])
	return nil
}

// nbdsrvBlockingExport blocks until its context ends.
type nbdsrvBlockingExport struct {
	size  uint64
	start chan uint64
	done  chan struct{}
	once  sync.Once
}

func (e *nbdsrvBlockingExport) Size() uint64 { return e.size }

func (e *nbdsrvBlockingExport) ReadAt(ctx context.Context, _ []byte, off uint64) error {
	select {
	case e.start <- off:
	default:
	}
	<-ctx.Done()
	e.once.Do(func() { close(e.done) })
	return ctx.Err()
}

func TestServeRoundTrip(t *testing.T) {
	data := nbdPattern(1<<20+4096, 7)
	// "concurrent connections" opens 8 at once.
	f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{MaxConns: 16})

	t.Run("geometry", func(t *testing.T) {
		c := f.dial(t, Options{})
		if got := c.Size(); got != uint64(len(data)) {
			t.Fatalf("Size = %d, want %d", got, len(data))
		}
		if !c.ReadOnly() {
			t.Fatal("export not read-only")
		}
		if got := c.MinBlockSize(); got != 1 {
			t.Fatalf("MinBlockSize = %d, want 1", got)
		}
		if got := c.MaxPayload(); got != maxPayloadCap {
			t.Fatalf("MaxPayload = %d, want %d", got, maxPayloadCap)
		}
	})

	t.Run("reads", func(t *testing.T) {
		c := f.dial(t, Options{})
		cases := []struct {
			name string
			off  uint64
			n    uint64
		}{
			{"first byte", 0, 1},
			{"first block", 0, 4096},
			{"misaligned", 12345, 777},
			{"last byte", uint64(len(data)) - 1, 1},
			{"last block", uint64(len(data)) - 512, 512},
			{"whole export", 0, uint64(len(data))},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				buf := make([]byte, tc.n)
				if err := c.Read(t.Context(), tc.off, buf); err != nil {
					t.Fatalf("Read %d+%d: %v", tc.off, tc.n, err)
				}
				if !bytes.Equal(buf, data[tc.off:tc.off+tc.n]) {
					t.Fatalf("read %d+%d does not match the export", tc.off, tc.n)
				}
			})
		}
	})

	t.Run("32 MiB", func(t *testing.T) {
		big := nbdPattern(32<<20, 11)
		f := nbdsrvStart(t, &nbdsrvMemExport{data: big}, ServerOptions{})
		c := f.dial(t, Options{})
		buf := make([]byte, len(big))
		if err := c.Read(t.Context(), 0, buf); err != nil {
			t.Fatalf("Read 32 MiB: %v", err)
		}
		if !bytes.Equal(buf, big) {
			t.Fatal("32 MiB read does not match the export")
		}
	})

	t.Run("concurrent connections", func(t *testing.T) {
		const clients, reads = 8, 16
		errs := make(chan error, clients)
		var wg sync.WaitGroup
		for i := range clients {
			wg.Go(func() {
				c, err := Dial(t.Context(), f.path, Options{Export: "lazy"})
				if err != nil {
					errs <- fmt.Errorf("client %d dial: %w", i, err)
					return
				}
				defer c.Close()
				for j := range reads {
					off := uint64((i*reads+j)*97) % uint64(len(data)-4096)
					buf := make([]byte, 4096)
					if err := c.Read(t.Context(), off, buf); err != nil {
						errs <- fmt.Errorf("client %d read %d: %w", i, j, err)
						return
					}
					if !bytes.Equal(buf, data[off:off+4096]) {
						errs <- fmt.Errorf("client %d read %d: content mismatch", i, j)
						return
					}
				}
				errs <- nil
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Error(err)
			}
		}
	})

	t.Run("sequential reconnects", func(t *testing.T) {
		for range 3 {
			c := f.dial(t, Options{})
			buf := make([]byte, 512)
			if err := c.Read(t.Context(), 0, buf); err != nil {
				t.Fatalf("Read after reconnect: %v", err)
			}
			if err := c.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
	})
}

func TestServeReplies(t *testing.T) {
	data := nbdPattern(64<<10, 3)

	t.Run("simple", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.goToTransmission("lazy")
		raw.request(cmdRead, 0, 1, 0, 512, nil)
		if got := raw.readSimpleData(1, 512); !bytes.Equal(got, data[:512]) {
			t.Fatal("simple read does not match the export")
		}
		raw.request(cmdRead, 0, 2, uint64(len(data)), 1, nil)
		raw.readSimple(errnoEINVAL, 2)
		raw.request(cmdDisc, 0, 3, 0, 0, nil)
		raw.expectClosed()
	})

	t.Run("structured", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(true, true)
		raw.goToTransmission("lazy")
		raw.request(cmdRead, 0, 10, 0, 512, nil)
		flags, typ, length := raw.readChunk(10)
		if flags != replyFlagDone || typ != replyOffsetData {
			t.Fatalf("first chunk flags %#x type %#x", flags, typ)
		}
		if length != 8+512 {
			t.Fatalf("chunk length %d, want %d", length, 8+512)
		}
		p := raw.readChunkPayload(length)
		if off := binary.BigEndian.Uint64(p); off != 0 {
			t.Fatalf("chunk offset %d, want 0", off)
		}
		if !bytes.Equal(p[8:], data[:512]) {
			t.Fatal("structured read does not match the export")
		}

		raw.request(cmdRead, 0, 11, uint64(len(data)), 1, nil)
		flags, typ, length = raw.readChunk(11)
		if flags != replyFlagDone || typ != replyError {
			t.Fatalf("error chunk flags %#x type %#x", flags, typ)
		}
		if length != 6 {
			t.Fatalf("error chunk length %d, want 6", length)
		}
		p = raw.readChunkPayload(length)
		if errno := binary.BigEndian.Uint32(p); errno != errnoEINVAL {
			t.Fatalf("error chunk errno %s, want EINVAL", errnoName(errno))
		}
		if msgLen := binary.BigEndian.Uint16(p[4:]); msgLen != 0 {
			t.Fatalf("error chunk message of %d bytes, want empty", msgLen)
		}

		// The connection stays usable after the error.
		raw.request(cmdRead, 0, 12, 4096, 512, nil)
		flags, typ, length = raw.readChunk(12)
		if flags != replyFlagDone || typ != replyOffsetData {
			t.Fatalf("chunk after error: flags %#x type %#x", flags, typ)
		}
		p = raw.readChunkPayload(length)
		if !bytes.Equal(p[8:], data[4096:4608]) {
			t.Fatal("read after an error does not match the export")
		}
	})
}

func TestServeReadFlags(t *testing.T) {
	data := nbdPattern(64<<10, 31)
	newRaw := func(t *testing.T, structured bool) *nbdsrvRaw {
		t.Helper()
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(structured, true)
		raw.goToTransmission("lazy")
		return raw
	}

	t.Run("DF with structured replies", func(t *testing.T) {
		raw := newRaw(t, true)
		raw.request(cmdRead, cmdFlagDF, 1, 4096, 512, nil)
		flags, typ, length := raw.readChunk(1)
		if flags != replyFlagDone || typ != replyOffsetData {
			t.Fatalf("chunk flags %#x type %#x", flags, typ)
		}
		p := raw.readChunkPayload(length)
		if off := binary.BigEndian.Uint64(p); off != 4096 {
			t.Fatalf("chunk offset %d, want 4096", off)
		}
		if !bytes.Equal(p[8:], data[4096:4608]) {
			t.Fatal("DF read does not match the export")
		}
		// The connection stays usable without DF.
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readDataReply(true, 512)
	})

	t.Run("DF without structured replies", func(t *testing.T) {
		raw := newRaw(t, false)
		raw.request(cmdRead, cmdFlagDF, 1, 0, 512, nil)
		raw.readSimple(errnoEINVAL, 1)
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readSimpleData(2, 512)
	})

	for _, tc := range []struct {
		name  string
		flags uint16
	}{
		{"DF", cmdFlagDF},
		{"other", 1 << 0},
	} {
		t.Run("write with "+tc.name+" flag", func(t *testing.T) {
			raw := newRaw(t, true)
			raw.request(cmdWrite, tc.flags, 1, 0, 8, make([]byte, 8))
			raw.readChunkError(1, errnoEINVAL)
			raw.request(cmdRead, 0, 2, 0, 512, nil)
			raw.readDataReply(true, 512)
		})
	}

	t.Run("DF on disconnect", func(t *testing.T) {
		raw := newRaw(t, true)
		raw.request(cmdDisc, cmdFlagDF, 1, 0, 0, nil)
		raw.readChunkError(1, errnoEINVAL)
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readDataReply(true, 512)
	})

	t.Run("other flag with structured replies", func(t *testing.T) {
		raw := newRaw(t, true)
		raw.request(cmdRead, 1<<4, 1, 0, 512, nil)
		raw.readChunkError(1, errnoEINVAL)
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readDataReply(true, 512)
	})

	t.Run("DF plus another flag", func(t *testing.T) {
		raw := newRaw(t, true)
		raw.request(cmdRead, cmdFlagDF|1<<4, 1, 0, 512, nil)
		raw.readChunkError(1, errnoEINVAL)
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readDataReply(true, 512)
	})
}

func TestServeRefusals(t *testing.T) {
	data := nbdPattern(64<<10, 5)
	f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
	raw := f.raw(t)
	raw.greeting(false, true)
	raw.goToTransmission("lazy")

	cookie := uint64(1)
	goodRead := func(t *testing.T) {
		t.Helper()
		raw.request(cmdRead, 0, cookie, 0, 512, nil)
		if got := raw.readSimpleData(cookie, 512); !bytes.Equal(got, data[:512]) {
			t.Fatal("connection unusable after refusal")
		}
		cookie++
	}

	cases := []struct {
		name    string
		cmd     uint16
		flags   uint16
		off     uint64
		length  uint32
		payload []byte
		want    uint32
	}{
		{"offset at end", cmdRead, 0, uint64(len(data)), 1, nil, errnoEINVAL},
		{"read past end", cmdRead, 0, uint64(len(data)) - 1, 2, nil, errnoEINVAL},
		{"offset overflow", cmdRead, 0, math.MaxUint64, 1, nil, errnoEINVAL},
		{"zero length", cmdRead, 0, 0, 0, nil, errnoEINVAL},
		{"length too large", cmdRead, 0, 0, maxPayloadCap + 1, nil, errnoEINVAL},
		{"write", cmdWrite, 0, 0, 8, make([]byte, 8), errnoEPERM},
		{"write zeroes", cmdWriteZeroes, 0, 0, 8, nil, errnoEPERM},
		{"trim", cmdTrim, 0, 0, 8, nil, errnoEPERM},
		{"flush", cmdFlush, 0, 0, 0, nil, errnoEINVAL},
		{"cache", cmdCache, 0, 0, 512, nil, errnoEINVAL},
		{"block status", cmdBlockStatus, 0, 0, 512, nil, errnoEINVAL},
		{"unknown command", 99, 0, 0, 512, nil, errnoEINVAL},
		{"unknown flags", cmdRead, 1, 0, 512, nil, errnoEINVAL},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw.request(tc.cmd, tc.flags, cookie, tc.off, tc.length, tc.payload)
			raw.readSimple(tc.want, cookie)
			cookie++
			goodRead(t)
		})
	}
}

func TestServeReadError(t *testing.T) {
	boom := errors.New("injected store failure")
	exp := &nbdsrvMemExport{
		data:  nbdPattern(64<<10, 9),
		err:   boom,
		errAt: func(off, _ uint64) bool { return off == 4096 },
	}
	f := nbdsrvStart(t, exp, ServerOptions{})
	c := f.dial(t, Options{})

	err := c.Read(t.Context(), 4096, make([]byte, 512))
	if e, ok := errors.AsType[*Error](err); !ok || e.Errno != errnoEIO {
		t.Fatalf("Read error = %v, want an *Error with EIO", err)
	}
	if err := c.Read(t.Context(), 0, make([]byte, 512)); err != nil {
		t.Fatalf("connection unusable after EIO: %v", err)
	}
}

func TestServeHostile(t *testing.T) {
	data := nbdPattern(64<<10, 13)

	t.Run("huge read", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.goToTransmission("lazy")
		raw.request(cmdRead, 0, 1, 0, math.MaxUint32, nil)
		raw.readSimple(errnoEINVAL, 1)
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readSimpleData(2, 512)
	})

	t.Run("huge read structured", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(true, true)
		raw.goToTransmission("lazy")
		raw.request(cmdRead, 0, 7, 0, math.MaxUint32, nil)
		flags, typ, cookie, length := raw.readChunkAny()
		if flags != replyFlagDone || typ != replyError || cookie != 7 || length != 6 {
			t.Fatalf("error chunk flags %#x type %#x cookie %d length %d", flags, typ, cookie, length)
		}
		p := raw.readChunkPayload(length)
		if errno := binary.BigEndian.Uint32(p); errno != errnoEINVAL {
			t.Fatalf("error chunk errno %s, want EINVAL", errnoName(errno))
		}
		raw.request(cmdRead, 0, 8, 0, 512, nil)
		cookie, got := raw.readDataReply(true, 512)
		if cookie != 8 || !bytes.Equal(got, data[:512]) {
			t.Fatalf("read after structured refusal cookie %d", cookie)
		}
	})

	t.Run("huge write", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.goToTransmission("lazy")
		raw.request(cmdWrite, 0, 1, 0, math.MaxUint32, nil)
		raw.expectClosed()
	})

	t.Run("huge write zeroes", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.goToTransmission("lazy")
		raw.request(cmdWriteZeroes, 0, 1, 0, math.MaxUint32, nil)
		raw.readSimple(errnoEPERM, 1)
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readSimpleData(2, 512)
	})

	t.Run("huge trim", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.goToTransmission("lazy")
		raw.request(cmdTrim, 0, 1, 0, math.MaxUint32, nil)
		raw.readSimple(errnoEPERM, 1)
		raw.request(cmdRead, 0, 2, 0, 512, nil)
		raw.readSimpleData(2, 512)
	})

	for _, structured := range []bool{false, true} {
		mode := "simple"
		if structured {
			mode = "structured"
		}
		t.Run("pipelined flood "+mode, func(t *testing.T) {
			const (
				maxInFlight = 4
				requests    = 1000
			)
			exp := &nbdsrvGateExport{data: data, start: make(chan struct{}, requests), gate: make(chan struct{})}
			f := nbdsrvStart(t, exp, ServerOptions{MaxInFlight: maxInFlight})
			raw := f.raw(t)
			raw.greeting(structured, true)
			raw.goToTransmission("lazy")

			// Pipeline every request without reading a reply. The write may
			// block once the server stops reading at MaxInFlight; it finishes
			// while the replies below drain.
			var pipeline []byte
			for i := range requests {
				var h [requestHeaderLength]byte
				binary.BigEndian.PutUint32(h[0:], magicRequest)
				binary.BigEndian.PutUint64(h[8:], uint64(i))
				binary.BigEndian.PutUint32(h[24:], 512)
				pipeline = append(pipeline, h[:]...)
			}
			sent := make(chan error, 1)
			go func() {
				_, err := raw.conn.Write(pipeline)
				sent <- err
			}()
			deadline := time.After(5 * time.Second)
			for range maxInFlight {
				select {
				case <-exp.start:
				case <-deadline:
					t.Fatal("fewer than MaxInFlight reads started")
				}
				if got := exp.inFlight.Load(); got > maxInFlight {
					t.Fatalf("%d reads in flight, at most %d allowed", got, maxInFlight)
				}
			}
			if got := exp.inFlight.Load(); got != maxInFlight {
				t.Fatalf("%d reads in flight, want %d", got, maxInFlight)
			}
			close(exp.gate)
			seen := make(map[uint64]bool, requests)
			for range requests {
				gotCookie, p := raw.readDataReply(structured, 512)
				if gotCookie >= requests || seen[gotCookie] {
					t.Fatalf("flood read returned unexpected or repeated cookie %d", gotCookie)
				}
				seen[gotCookie] = true
				if !bytes.Equal(p, data[:512]) {
					t.Fatalf("flood read cookie %d does not match", gotCookie)
				}
			}
			if err := <-sent; err != nil {
				t.Fatalf("pipeline write: %v", err)
			}
			if got := exp.calls.Load(); got != requests {
				t.Fatalf("%d ReadAt calls, want %d", got, requests)
			}
			if got := exp.maxInFlight.Load(); got > maxInFlight {
				t.Fatalf("peak in flight %d, at most %d allowed", got, maxInFlight)
			}
			if got := exp.inFlight.Load(); got != 0 {
				t.Fatalf("%d reads still in flight after all replies", got)
			}
			if err := raw.conn.Close(); err != nil {
				t.Fatalf("close after flood: %v", err)
			}
			c := f.dial(t, Options{})
			buf := make([]byte, 512)
			if err := c.Read(t.Context(), 0, buf); err != nil {
				t.Fatalf("client after the flood: %v", err)
			}
		})
	}

	t.Run("disconnect mid reply", func(t *testing.T) {
		exp := &nbdsrvMemExport{data: nbdPattern(1<<20, 17)}
		f := nbdsrvStart(t, exp, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.goToTransmission("lazy")
		raw.request(cmdRead, 0, 1, 0, 1<<20, nil)
		var h [16]byte
		if _, err := io.ReadFull(raw.br, h[:]); err != nil {
			t.Fatalf("read reply header: %v", err)
		}
		half := make([]byte, 100)
		if _, err := io.ReadFull(raw.br, half); err != nil {
			t.Fatalf("read half a reply: %v", err)
		}
		if err := raw.conn.Close(); err != nil {
			t.Fatalf("close mid reply: %v", err)
		}
		c := f.dial(t, Options{})
		buf := make([]byte, 512)
		if err := c.Read(t.Context(), 0, buf); err != nil {
			t.Fatalf("next client: %v", err)
		}
	})

	t.Run("garbage magic", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.goToTransmission("lazy")
		var h [requestHeaderLength]byte
		binary.BigEndian.PutUint32(h[0:], 0xdeadbeef)
		if _, err := raw.conn.Write(h[:]); err != nil {
			t.Fatalf("write garbage: %v", err)
		}
		raw.expectClosed()
	})

	t.Run("garbage option magic", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		var h [16]byte
		binary.BigEndian.PutUint64(h[0:], 0xdeadbeef)
		if _, err := raw.conn.Write(h[:]); err != nil {
			t.Fatalf("write garbage: %v", err)
		}
		raw.expectClosed()
	})

	t.Run("option data too big", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		// Between the kept maximum and the discard limit: refused, then the
		// handshake continues.
		raw.sendOption(optList, make([]byte, 8192))
		if typ, _ := raw.readOptionReply(optList); typ != repErrTooBig {
			t.Fatalf("oversized option answered %s", repName(typ))
		}
		raw.goToTransmission("lazy")
		raw.request(cmdRead, 0, 1, 0, 512, nil)
		raw.readSimpleData(1, 512)
	})

	t.Run("option data past discard limit", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		var h [16]byte
		binary.BigEndian.PutUint64(h[0:], magicIHaveOpt)
		binary.BigEndian.PutUint32(h[8:], optList)
		binary.BigEndian.PutUint32(h[12:], 1<<20)
		if _, err := raw.conn.Write(h[:]); err != nil {
			t.Fatalf("write option header: %v", err)
		}
		raw.expectClosed()
	})

	t.Run("too many options", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		// One write: the server closes after reading maxServerOptions
		// options, so a separate write of the last one can race that close
		// and fail with EPIPE.
		var b []byte
		for range maxServerOptions + 1 {
			b = nbdsrvAppendOption(b, 99, nil)
		}
		if _, err := raw.conn.Write(b); err != nil {
			t.Fatalf("send %d options: %v", maxServerOptions+1, err)
		}
		raw.expectClosed()
	})

	t.Run("handshake never finishes", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{HandshakeTimeout: 100 * time.Millisecond})
		raw := f.raw(t)
		var g [18]byte
		if _, err := io.ReadFull(raw.br, g[:]); err != nil {
			t.Fatalf("read greeting: %v", err)
		}
		raw.expectClosed()
	})
}

func TestServeHandshakeOptions(t *testing.T) {
	data := nbdPattern(64<<10, 19)

	t.Run("info then go", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.sendOption(optInfo, nbdsrvEncGo("lazy", infoExport, infoBlockSize))
		var sawExport, sawBlock bool
		for {
			typ, p := raw.readOptionReply(optInfo)
			if typ == repAck {
				break
			}
			if typ != repInfo {
				t.Fatalf("INFO answered %s", repName(typ))
			}
			switch binary.BigEndian.Uint16(p) {
			case infoExport:
				sawExport = true
				if size := binary.BigEndian.Uint64(p[2:]); size != uint64(len(data)) {
					t.Fatalf("INFO size %d, want %d", size, len(data))
				}
			case infoBlockSize:
				sawBlock = true
			}
		}
		if !sawExport || !sawBlock {
			t.Fatalf("INFO replies: export %v block size %v", sawExport, sawBlock)
		}
		raw.goToTransmission("lazy")
		raw.request(cmdRead, 0, 1, 0, 512, nil)
		raw.readSimpleData(1, 512)
	})

	t.Run("unknown export then correct", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		for _, want := range []string{"", "other"} {
			raw.sendOption(optGo, nbdsrvEncGo(want, infoExport))
			if typ, _ := raw.readOptionReply(optGo); typ != repErrUnknown {
				t.Fatalf("export %q answered %s", want, repName(typ))
			}
		}
		raw.goToTransmission("lazy")
	})

	t.Run("malformed go", func(t *testing.T) {
		cases := [][]byte{
			{},
			{0, 0, 0, 9, 'l'},
			nbdsrvEncGo("lazy")[:6],
			slicesConcat(nbdsrvEncGo("lazy"), []byte{0}),
		}
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		for i, p := range cases {
			raw.sendOption(optGo, p)
			if typ, _ := raw.readOptionReply(optGo); typ != repErrInvalid {
				t.Fatalf("malformed GO %d answered %s", i, repName(typ))
			}
		}
		raw.goToTransmission("lazy")
	})

	t.Run("list", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.sendOption(optList, nil)
		typ, p := raw.readOptionReply(optList)
		if typ != repServer {
			t.Fatalf("LIST answered %s, want server", repName(typ))
		}
		n := binary.BigEndian.Uint32(p)
		if got := string(p[4 : 4+n]); got != "lazy" {
			t.Fatalf("LIST export %q, want lazy", got)
		}
		if typ, _ := raw.readOptionReply(optList); typ != repAck {
			t.Fatalf("LIST end answered %s", repName(typ))
		}
		raw.goToTransmission("lazy")
	})

	t.Run("abort", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.sendOption(optAbort, nil)
		if typ, _ := raw.readOptionReply(optAbort); typ != repAck {
			t.Fatalf("ABORT answered %s", repName(typ))
		}
		raw.expectClosed()
	})

	t.Run("meta contexts unsupported", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.sendOption(optSetMetaContext, nil)
		if typ, _ := raw.readOptionReply(optSetMetaContext); typ != repErrUnsup {
			t.Fatalf("meta context answered %s", repName(typ))
		}
		raw.goToTransmission("lazy")
	})

	t.Run("client flags without fixed newstyle", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		var g [18]byte
		if _, err := io.ReadFull(raw.br, g[:]); err != nil {
			t.Fatalf("read greeting: %v", err)
		}
		if _, err := raw.conn.Write(binary.BigEndian.AppendUint32(nil, 0)); err != nil {
			t.Fatalf("write client flags: %v", err)
		}
		raw.expectClosed()
	})

	t.Run("unknown client flags", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		var g [18]byte
		if _, err := io.ReadFull(raw.br, g[:]); err != nil {
			t.Fatalf("read greeting: %v", err)
		}
		if _, err := raw.conn.Write(binary.BigEndian.AppendUint32(nil, flagCFixedNewstyle|0x10)); err != nil {
			t.Fatalf("write client flags: %v", err)
		}
		raw.expectClosed()
	})
}

func TestServeExportName(t *testing.T) {
	data := nbdPattern(64<<10, 23)

	readExportNameReply := func(t *testing.T, raw *nbdsrvRaw, wantTFlags uint16, wantPad bool) {
		t.Helper()
		var h [10]byte
		if _, err := io.ReadFull(raw.br, h[:]); err != nil {
			t.Fatalf("read export name reply: %v", err)
		}
		if size := binary.BigEndian.Uint64(h[:]); size != uint64(len(data)) {
			t.Fatalf("export name size %d, want %d", size, len(data))
		}
		flags := binary.BigEndian.Uint16(h[8:])
		if flags&wantTFlags != wantTFlags {
			t.Fatalf("transmission flags %#x lack %#x", flags, wantTFlags)
		}
		if wantPad {
			pad := make([]byte, 124)
			if _, err := io.ReadFull(raw.br, pad); err != nil {
				t.Fatalf("read export name padding: %v", err)
			}
			if !bytes.Equal(pad, make([]byte, 124)) {
				t.Fatal("export name padding is not zero")
			}
		}
	}

	t.Run("with padding", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, false)
		raw.sendOption(optExportName, []byte("lazy"))
		readExportNameReply(t, raw, tflagReadOnly|tflagCanMultiConn, true)
		raw.request(cmdRead, 0, 1, 0, 512, nil)
		raw.readSimpleData(1, 512)
	})

	t.Run("no zeroes", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.sendOption(optExportName, []byte("lazy"))
		readExportNameReply(t, raw, tflagReadOnly|tflagCanMultiConn, false)
		raw.request(cmdRead, 0, 1, 0, 512, nil)
		raw.readSimpleData(1, 512)
	})

	t.Run("wrong name", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.sendOption(optExportName, []byte("other"))
		raw.expectClosed()
	})

	t.Run("abort", func(t *testing.T) {
		f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{})
		raw := f.raw(t)
		raw.greeting(false, true)
		raw.sendOption(optAbort, nil)
		if typ, _ := raw.readOptionReply(optAbort); typ != repAck {
			t.Fatalf("ABORT answered %s", repName(typ))
		}
		raw.expectClosed()
	})
}

// TestServeMaxConns: connections past MaxConns are closed at accept, and a
// slot frees when a served connection ends.
func TestServeMaxConns(t *testing.T) {
	data := nbdPattern(64<<10, 30)
	f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{MaxConns: 2})
	first, second := f.dial(t, Options{}), f.dial(t, Options{})
	buf := make([]byte, 512)
	for i, c := range []*Client{first, second} {
		if err := c.Read(t.Context(), 0, buf); err != nil {
			t.Fatalf("client %d within the limit: %v", i, err)
		}
	}
	f.raw(t).expectClosed()

	if err := first.Close(); err != nil {
		t.Fatalf("close first client: %v", err)
	}
	// The server notices the disconnect asynchronously: retry until the
	// freed slot is served.
	deadline := time.Now().Add(10 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		c, err := Dial(ctx, f.path, Options{Export: "lazy"})
		cancel()
		if err == nil {
			defer c.Close()
			if err := c.Read(t.Context(), 0, buf); err != nil {
				t.Fatalf("client in the freed slot: %v", err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no connection accepted after one closed: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestServeRejectsMaxConns(t *testing.T) {
	ln := func(t *testing.T) *net.UnixListener {
		l, err := net.ListenUnix("unix", &net.UnixAddr{Name: t.TempDir() + "/s.sock", Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		return l
	}
	for _, n := range []int{-1, maxServerConns + 1} {
		err := Serve(t.Context(), ln(t), &nbdsrvMemExport{data: make([]byte, 512)},
			ServerOptions{Name: "lazy", MaxConns: n, Log: slog.New(slog.DiscardHandler)})
		if err == nil {
			t.Errorf("Serve accepted MaxConns %d", n)
		}
	}
}

func TestServePeerCheck(t *testing.T) {
	data := nbdPattern(64<<10, 29)
	var (
		calls    atomic.Int32
		seenUID  atomic.Uint32
		allowErr = errors.New("not the jailed uid")
	)
	f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{
		Allow: func(cred unix.Ucred) error {
			seenUID.Store(cred.Uid)
			if calls.Add(1) == 1 {
				return allowErr
			}
			if cred.Uid != uint32(os.Getuid()) {
				return fmt.Errorf("uid %d, want %d", cred.Uid, os.Getuid())
			}
			return nil
		},
	})

	denied := f.raw(t)
	denied.expectClosed()

	c := f.dial(t, Options{})
	buf := make([]byte, 512)
	if err := c.Read(t.Context(), 0, buf); err != nil {
		t.Fatalf("allowed client read: %v", err)
	}
	if got := seenUID.Load(); got != uint32(os.Getuid()) {
		t.Fatalf("Allow saw uid %d, want %d", got, os.Getuid())
	}
}

// TestServeOnOpen: OnOpen runs once per connection that completes the
// handshake, never for one refused by Allow.
func TestServeOnOpen(t *testing.T) {
	data := nbdPattern(64<<10, 31)
	var (
		opened atomic.Int32
		calls  atomic.Int32
	)
	f := nbdsrvStart(t, &nbdsrvMemExport{data: data}, ServerOptions{
		Allow: func(unix.Ucred) error {
			if calls.Add(1) == 1 {
				return errors.New("refused")
			}
			return nil
		},
		OnOpen: func() { opened.Add(1) },
	})
	f.raw(t).expectClosed()
	if got := opened.Load(); got != 0 {
		t.Fatalf("OnOpen ran %d times for a refused connection", got)
	}
	for want := int32(1); want <= 2; want++ {
		c := f.dial(t, Options{})
		buf := make([]byte, 512)
		if err := c.Read(t.Context(), 0, buf); err != nil {
			t.Fatalf("read: %v", err)
		}
		// The client's first reply can only follow the server's OnOpen.
		if got := opened.Load(); got != want {
			t.Fatalf("OnOpen ran %d times after %d opened connections", got, want)
		}
	}
}

func TestServeContextCancel(t *testing.T) {
	exp := &nbdsrvBlockingExport{
		size:  1 << 20,
		start: make(chan uint64, 1),
		done:  make(chan struct{}),
	}
	f := nbdsrvStart(t, exp, ServerOptions{})
	c := f.dial(t, Options{})

	readErr := make(chan error, 1)
	go func() { readErr <- c.Read(t.Context(), 0, make([]byte, 512)) }()
	select {
	case <-exp.start:
	case <-time.After(5 * time.Second):
		t.Fatal("ReadAt did not start")
	}

	if err := f.stop(); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	select {
	case <-exp.done:
	case <-time.After(5 * time.Second):
		t.Fatal("ReadAt did not observe its context ending")
	}
	select {
	case err := <-readErr:
		if err == nil {
			t.Fatal("Read succeeded while the export was blocked")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocked Read did not return after the server stopped")
	}
	if _, err := Dial(t.Context(), f.path, Options{Export: "lazy"}); err == nil {
		t.Fatal("Dial succeeded after Serve returned")
	}
}

func TestServeOptions(t *testing.T) {
	path := filepath.Join(nbdShortTempDir(t), "s")
	newListener := func(t *testing.T) *net.UnixListener {
		t.Helper()
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		t.Cleanup(func() { ln.Close() })
		return ln
	}
	log := slog.New(slog.DiscardHandler)
	one := &nbdsrvMemExport{data: []byte{1}}
	empty := &nbdsrvMemExport{}
	cases := []struct {
		name  string
		nilLn bool
		exp   Export
		opts  ServerOptions
	}{
		{"nil listener", true, one, ServerOptions{Name: "lazy", Log: log}},
		{"nil export", false, nil, ServerOptions{Name: "lazy", Log: log}},
		{"nil logger", false, one, ServerOptions{Name: "lazy"}},
		{"empty name", false, one, ServerOptions{Log: log}},
		{"invalid name", false, one, ServerOptions{Name: "not/utf8\xff", Log: log}},
		{"long name", false, one, ServerOptions{Name: strings.Repeat("a", maxStringLen+1), Log: log}},
		{"negative in flight", false, one, ServerOptions{Name: "lazy", MaxInFlight: -1, Log: log}},
		{"too many in flight", false, one, ServerOptions{Name: "lazy", MaxInFlight: maxServerInFlight + 1, Log: log}},
		{"negative timeout", false, one, ServerOptions{Name: "lazy", HandshakeTimeout: -time.Second, Log: log}},
		{"zero size", false, empty, ServerOptions{Name: "lazy", Log: log}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var ln *net.UnixListener
			if !tc.nilLn {
				ln = newListener(t)
			}
			if err := Serve(t.Context(), ln, tc.exp, tc.opts); err == nil {
				t.Fatal("Serve returned nil, want an error")
			}
		})
	}
}

func TestServeQEMUInterop(t *testing.T) {
	// This test needs qemu-io and qemu-img on PATH; it skips otherwise and
	// runs on a VM with QEMU.
	qemuIO, err := exec.LookPath("qemu-io")
	if err != nil {
		t.Skip("qemu-io is not on PATH; run on a VM with QEMU")
	}
	qemuImg, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Skip("qemu-img is not on PATH; run on a VM with QEMU")
	}
	const size = 1 << 20
	f := nbdsrvStart(t, &nbdsrvMemExport{data: bytes.Repeat([]byte{0x5a}, size)}, ServerOptions{})
	imageOpts := fmt.Sprintf("driver=raw,file.driver=nbd,file.server.type=unix,file.server.path=%s,file.export=lazy", f.path)
	run := func(bin string, args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v: %v\n%s", bin, args, err, out)
		}
		return string(out)
	}

	info := run(qemuImg, "info", "--image-opts", imageOpts)
	if !strings.Contains(info, "virtual size: 1 MiB") {
		t.Fatalf("qemu-img info did not report 1 MiB:\n%s", info)
	}
	run(qemuIO, "-r", "--image-opts", imageOpts, "-c", "read -P 0x5a 0 65536")

	ref := filepath.Join(t.TempDir(), "ref.raw")
	if err := os.WriteFile(ref, bytes.Repeat([]byte{0x5a}, size), 0o600); err != nil {
		t.Fatalf("write reference: %v", err)
	}
	run(qemuImg, "compare", "--image-opts", imageOpts, "driver=raw,file.filename="+ref)
}
