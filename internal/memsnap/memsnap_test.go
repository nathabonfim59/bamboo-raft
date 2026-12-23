package memsnap

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"
	"time"
)

// testKey is a fixed key for tests; real keys are random and used once.
var testKey = bytes.Repeat([]byte{0x42}, KeySize)

func testHeader() Header {
	return Header{
		Format:          FormatVersion,
		SandboxID:       "bx_testsandbox",
		MemoryID:        "mem_0123",
		DiskEpoch:       7,
		QEMUVersion:     "11.0.0",
		Machine:         "microvm",
		CPUModel:        "host",
		VCPUs:           2,
		MemoryMiB:       1024,
		DiskGiB:         10,
		KeyID:           "0123456789abcdef",
		CreatedAtUnixMs: 1766000000000,
	}
}

// memsnapData makes n deterministic bytes: random, or zeros.
func memsnapData(n int, random bool) []byte {
	b := make([]byte, n)
	if random {
		var seed [32]byte
		copy(seed[:], "memsnap test data")
		rand.NewChaCha8(seed).Read(b)
	}
	return b
}

func memsnapSeal(t testing.TB, data []byte, workers int) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := NewWriter(&out, testKey, testHeader(), workers)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := w.Size(); got != uint64(out.Len()) {
		t.Fatalf("Size = %d, file has %d", got, out.Len())
	}
	return out.Bytes()
}

func memsnapOpen(file, key []byte, workers int) ([]byte, error) {
	r, _, err := NewReader(bytes.NewReader(file), key, workers)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

// memsnapSplit cuts a valid file into its prefix (magic and header) and the
// pieces, each with its length field.
func memsnapSplit(t testing.TB, file []byte) (prefix []byte, pieces [][]byte) {
	t.Helper()
	hl := int(binary.BigEndian.Uint32(file[len(magic):]))
	off := len(magic) + 4 + hl
	prefix = file[:off]
	for off < len(file) {
		n := 4 + int(binary.BigEndian.Uint32(file[off:]))
		pieces = append(pieces, file[off:off+n])
		off += n
	}
	return prefix, pieces
}

func memsnapJoin(prefix []byte, pieces ...[]byte) []byte {
	out := bytes.Clone(prefix)
	for _, p := range pieces {
		out = append(out, p...)
	}
	return out
}

func TestRoundTrip(t *testing.T) {
	sizes := []int{0, 1, ChunkSize - 1, ChunkSize, ChunkSize + 1, 3<<20 + 17, 40 << 20}
	if testing.Short() {
		sizes[len(sizes)-1] = 8 << 20
	}
	modes := map[string]func(w io.Writer, p []byte) error{
		"all at once": func(w io.Writer, p []byte) error { _, err := w.Write(p); return err },
		"4095": func(w io.Writer, p []byte) error {
			for len(p) > 0 {
				k := min(4095, len(p))
				if _, err := w.Write(p[:k]); err != nil {
					return err
				}
				p = p[k:]
			}
			return nil
		},
		"1 byte": func(w io.Writer, p []byte) error {
			for i := range p {
				if _, err := w.Write(p[i : i+1]); err != nil {
					return err
				}
			}
			return nil
		},
	}
	for _, size := range sizes {
		for _, random := range []bool{true, false} {
			data := memsnapData(size, random)
			for _, workers := range []int{1, 4} {
				for name, write := range modes {
					if size > 4<<20 && name != "all at once" || size > 1<<20+1 && name == "1 byte" && workers == 4 {
						continue
					}
					t.Run(fmt.Sprintf("%d/random=%v/w%d/%s", size, random, workers, name), func(t *testing.T) {
						var out bytes.Buffer
						w, err := NewWriter(&out, testKey, testHeader(), workers)
						if err != nil {
							t.Fatal(err)
						}
						if err := write(w, data); err != nil {
							t.Fatal(err)
						}
						if err := w.Close(); err != nil {
							t.Fatal(err)
						}
						got, err := memsnapOpen(out.Bytes(), testKey, 5-workers)
						if err != nil {
							t.Fatalf("read: %v", err)
						}
						if !bytes.Equal(got, data) {
							t.Fatalf("plaintext differs (%d bytes, want %d)", len(got), len(data))
						}
						_, pieces := memsnapSplit(t, out.Bytes())
						if want := size/ChunkSize + 1; len(pieces) != want {
							t.Fatalf("%d pieces, want %d", len(pieces), want)
						}
					})
				}
			}
		}
	}
}

func TestHeaderRoundTrip(t *testing.T) {
	file := memsnapSeal(t, []byte("x"), 1)
	h, err := ReadHeader(bytes.NewReader(file))
	if err != nil || h != testHeader() {
		t.Fatalf("ReadHeader = %+v, %v", h, err)
	}
	r, h2, err := NewReader(bytes.NewReader(file), testKey, 2)
	if err != nil || h2 != testHeader() {
		t.Fatalf("NewReader header = %+v, %v", h2, err)
	}
	r.Close()
}

// TestFileLayout builds a file with the primitives, as the format says, and
// compares it with the Writer's, so a change of the layout is noticed.
func TestFileLayout(t *testing.T) {
	data := memsnapData(2*ChunkSize+5, true)
	file := memsnapSeal(t, data, 3)
	hdr, err := encodeHeader(testHeader())
	if err != nil {
		t.Fatal(err)
	}
	if string(file[:8]) != "BBRMEM01" || !bytes.HasPrefix(file, hdr) {
		t.Fatal("magic or header is not as documented")
	}
	hh := sha256.Sum256(hdr)
	aead, _ := newAEAD(testKey)
	enc := memsnapEncoder(t)
	var want []byte
	want = append(want, hdr...)
	for i := range 3 {
		chunk := data[i*ChunkSize : min(len(data), (i+1)*ChunkSize)]
		want = append(want, sealPiece(aead, enc, hh, uint64(i), i == 2, chunk)...)
	}
	if !bytes.Equal(file, want) {
		t.Fatal("the Writer's file differs from the documented layout")
	}
}

func TestRefusals(t *testing.T) {
	data := memsnapData(3<<20+17, true)
	file := memsnapSeal(t, data, 2)
	prefix, pieces := memsnapSplit(t, file)
	if len(pieces) != 4 {
		t.Fatalf("%d pieces", len(pieces))
	}
	mutate := func(f func(b []byte) []byte) []byte { return f(bytes.Clone(file)) }
	hdrOff := bytes.Index(file, []byte("bx_testsandbox"))
	pieceOff := func(i int) int { return len(prefix) + len(memsnapJoin(nil, pieces[:i]...)) }

	cases := []struct {
		name string
		file []byte
	}{
		{"cut after header", file[:len(prefix)]},
		{"cut after piece 0", memsnapJoin(prefix, pieces[0])},
		{"cut after piece 1", memsnapJoin(prefix, pieces[:2]...)},
		{"cut after piece 2", memsnapJoin(prefix, pieces[:3]...)},
		{"cut in length field", file[:pieceOff(2)+2]},
		{"cut in piece 0", file[:pieceOff(0)+100]},
		{"cut in piece 3", file[:len(file)-1]},
		{"cut mid piece 2", file[:pieceOff(2)+len(pieces[2])/2]},
		{"ct_len +1", mutate(func(b []byte) []byte { b[pieceOff(1)+3]++; return b })},
		{"ct_len -1", mutate(func(b []byte) []byte { b[pieceOff(1)+3]--; return b })},
		{"ct_len huge", mutate(func(b []byte) []byte { b[pieceOff(1)] = 0x7f; return b })},
		{"ct_len zero", mutate(func(b []byte) []byte { clear(b[pieceOff(1) : pieceOff(1)+4]); return b })},
		{"ct_len bit flip", mutate(func(b []byte) []byte { b[pieceOff(2)+2] ^= 1; return b })},
		{"swapped pieces", memsnapJoin(prefix, pieces[1], pieces[0], pieces[2], pieces[3])},
		{"swapped last", memsnapJoin(prefix, pieces[0], pieces[1], pieces[3], pieces[2])},
		{"dropped piece", memsnapJoin(prefix, pieces[0], pieces[2], pieces[3])},
		{"dropped first", memsnapJoin(prefix, pieces[1], pieces[2], pieces[3])},
		{"duplicated piece", memsnapJoin(prefix, pieces[0], pieces[1], pieces[1], pieces[2], pieces[3])},
		{"duplicated last", memsnapJoin(prefix, pieces[0], pieces[1], pieces[2], pieces[3], pieces[3])},
		{"header bit flip", mutate(func(b []byte) []byte { b[hdrOff+len("bx_testsandbo")] ^= 1; return b })},
		{"ciphertext bit flip", mutate(func(b []byte) []byte { b[pieceOff(1)+4+50] ^= 0x10; return b })},
		{"tag bit flip", mutate(func(b []byte) []byte { b[len(b)-1] ^= 1; return b })},
		{"trailing byte", append(bytes.Clone(file), 0)},
		{"trailing length field", append(bytes.Clone(file), 0, 0)},
		{"trailing piece", append(bytes.Clone(file), pieces[0]...)},
		{"trailing garbage piece", append(bytes.Clone(file), append([]byte{0, 0, 0, 32}, make([]byte, 32)...)...)},
	}
	for _, c := range cases {
		for _, workers := range []int{1, 4} {
			t.Run(fmt.Sprintf("%s/w%d", c.name, workers), func(t *testing.T) {
				got, err := memsnapOpen(c.file, testKey, workers)
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("err = %v, want ErrCorrupt (read %d bytes)", err, len(got))
				}
				if errors.Is(err, ErrFormat) {
					t.Fatalf("err = %v also ErrFormat", err)
				}
			})
		}
	}

	t.Run("wrong key", func(t *testing.T) {
		key := bytes.Clone(testKey)
		key[0] ^= 1
		if _, err := memsnapOpen(file, key, 2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("header field changed, pieces kept", func(t *testing.T) {
		h := testHeader()
		h.DiskEpoch = 8
		hdr, err := encodeHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		f := memsnapJoin(hdr, pieces...)
		r, h2, err := NewReader(bytes.NewReader(f), testKey, 1)
		if err != nil || h2.DiskEpoch != 8 {
			t.Fatalf("header alone should read: %v", err)
		}
		r.Close()
		if _, err := memsnapOpen(f, testKey, 2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("header_len changed", func(t *testing.T) {
		f := bytes.Clone(file)
		// Pad the header with a space: still valid JSON and a valid
		// header_len, but hh differs.
		hl := binary.BigEndian.Uint32(f[len(magic):])
		hdr := append(bytes.Clone(f[len(magic)+4:len(magic)+4+int(hl)]), ' ')
		g := append([]byte(magic), 0, 0, 0, 0)
		binary.BigEndian.PutUint32(g[len(magic):], hl+1)
		g = append(g, hdr...)
		g = append(g, f[len(magic)+4+int(hl):]...)
		if _, err := memsnapOpen(g, testKey, 2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("final flag missing", func(t *testing.T) {
		hdr, _ := encodeHeader(testHeader())
		hh := sha256.Sum256(hdr)
		aead, _ := newAEAD(testKey)
		enc := memsnapEncoder(t)
		f := memsnapJoin(hdr,
			sealPiece(aead, enc, hh, 0, false, data[:ChunkSize]),
			sealPiece(aead, enc, hh, 1, false, data[ChunkSize:2*ChunkSize]))
		if _, err := memsnapOpen(f, testKey, 2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
		// The same pieces with the flag set open.
		f = memsnapJoin(hdr,
			sealPiece(aead, enc, hh, 0, false, data[:ChunkSize]),
			sealPiece(aead, enc, hh, 1, true, data[ChunkSize:2*ChunkSize]))
		if _, err := memsnapOpen(f, testKey, 2); err != nil {
			t.Fatal("a final piece of a full chunk should open")
		}
	})

	t.Run("short non-final piece", func(t *testing.T) {
		hdr, _ := encodeHeader(testHeader())
		hh := sha256.Sum256(hdr)
		aead, _ := newAEAD(testKey)
		enc := memsnapEncoder(t)
		f := memsnapJoin(hdr,
			sealPiece(aead, enc, hh, 0, false, data[:100]),
			sealPiece(aead, enc, hh, 1, true, data[:100]))
		if _, err := memsnapOpen(f, testKey, 2); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("piece over a chunk", func(t *testing.T) {
		hdr, _ := encodeHeader(testHeader())
		hh := sha256.Sum256(hdr)
		aead, _ := newAEAD(testKey)
		enc := memsnapEncoder(t)
		f := memsnapJoin(hdr, sealPiece(aead, enc, hh, 0, true, make([]byte, ChunkSize+1)))
		if _, err := memsnapOpen(f, testKey, 1); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("sealed bytes that are not zstd", func(t *testing.T) {
		hdr, _ := encodeHeader(testHeader())
		hh := sha256.Sum256(hdr)
		aead, _ := newAEAD(testKey)
		nonce := pieceNonce(0)
		aad := pieceAAD(hh, 0, true)
		ct := aead.Seal(nil, nonce[:], []byte("not a zstd frame"), aad[:])
		f := binary.BigEndian.AppendUint32(bytes.Clone(hdr), uint32(len(ct)))
		f = append(f, ct...)
		if _, err := memsnapOpen(f, testKey, 1); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestReaderEOFOnlyAtEnd(t *testing.T) {
	data := memsnapData(2*ChunkSize+9, true)
	file := memsnapSeal(t, data, 2)
	r, _, err := NewReader(bytes.NewReader(file), testKey, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("ReadAll: %v", err)
	}
	if n, err := r.Read(make([]byte, 4)); n != 0 || err != io.EOF {
		t.Fatalf("Read after EOF = %d, %v", n, err)
	}
	// An error is sticky.
	r2, _, _ := NewReader(bytes.NewReader(file[:len(file)-3]), testKey, 2)
	defer r2.Close()
	_, err1 := io.ReadAll(r2)
	_, err2 := r2.Read(make([]byte, 4))
	if !errors.Is(err1, ErrCorrupt) || !errors.Is(err2, ErrCorrupt) {
		t.Fatalf("errors %v, %v", err1, err2)
	}
	if n, err := r.Read(nil); n != 0 || err != io.EOF {
		t.Fatalf("empty Read = %d, %v", n, err)
	}
}

func TestFormatErrors(t *testing.T) {
	valid := memsnapSeal(t, []byte("hello"), 1)
	raw := func(body string) []byte {
		b := append([]byte(magic), 0, 0, 0, 0)
		binary.BigEndian.PutUint32(b[len(magic):], uint32(len(body)))
		return append(b, body...)
	}
	withFormat2 := strings.Replace(string(valid[len(magic)+4:len(magic)+4+int(binary.BigEndian.Uint32(valid[len(magic):]))]), `"format":1`, `"format":2`, 1)
	bodyOf := func(extra string) string {
		s := string(valid[len(magic)+4 : len(magic)+4+int(binary.BigEndian.Uint32(valid[len(magic):]))])
		return strings.TrimSuffix(s, "}") + extra + "}"
	}
	tooLong := append([]byte(magic), 0, 0, 0x10, 0x01)
	tooLong = append(tooLong, make([]byte, MaxHeaderLen+1)...)
	cases := []struct {
		name string
		file []byte
	}{
		{"bad magic", append([]byte("BBRMEM02"), valid[len(magic):]...)},
		{"empty", nil},
		{"short magic", []byte("BBRM")},
		{"format 2", raw(withFormat2)},
		{"header too long", tooLong},
		{"header zero length", raw("")},
		{"unknown field", raw(bodyOf(`,"extra":1`))},
		{"duplicate field", raw(bodyOf(`,"vcpus":3`))},
		{"not json", raw("{{{")},
		{"bad memory id", raw(strings.Replace(bodyOf(""), `"mem_0123"`, `"a b"`, 1))},
		{"no vcpus", raw(strings.Replace(bodyOf(""), `"vcpus":2`, `"vcpus":0`, 1))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := ReadHeader(bytes.NewReader(c.file)); !errors.Is(err, ErrFormat) {
				t.Fatalf("ReadHeader err = %v, want ErrFormat", err)
			}
			if _, _, err := NewReader(bytes.NewReader(c.file), testKey, 1); !errors.Is(err, ErrFormat) {
				t.Fatalf("NewReader err = %v, want ErrFormat", err)
			}
		})
	}

	t.Run("header cut", func(t *testing.T) {
		if _, err := ReadHeader(bytes.NewReader(valid[:len(magic)+10])); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
		if _, err := ReadHeader(bytes.NewReader(valid[:len(magic)+2])); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v", err)
		}
	})
}

type memsnapErrReader struct{ err error }

func (r memsnapErrReader) Read([]byte) (int, error) { return 0, r.err }

func TestReaderIOError(t *testing.T) {
	file := memsnapSeal(t, memsnapData(2*ChunkSize, true), 1)
	boom := errors.New("boom")
	prefix, _ := memsnapSplit(t, file)
	r, _, err := NewReader(io.MultiReader(bytes.NewReader(file[:len(prefix)]), memsnapErrReader{boom}), testKey, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := io.ReadAll(r); !errors.Is(err, boom) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want the reader's own error", err)
	}
	if _, _, err := NewReader(memsnapErrReader{boom}, testKey, 1); !errors.Is(err, boom) {
		t.Fatalf("NewReader err = %v", err)
	}
}

func TestConstructionErrors(t *testing.T) {
	for _, n := range []int{0, 31, 33, 64} {
		if _, err := NewWriter(io.Discard, make([]byte, n), testHeader(), 1); err == nil {
			t.Errorf("NewWriter accepted a key of %d bytes", n)
		}
		if _, _, err := NewReader(bytes.NewReader(nil), make([]byte, n), 1); err == nil {
			t.Errorf("NewReader accepted a key of %d bytes", n)
		}
	}
	for _, n := range []int{0, -1, 9} {
		if _, err := NewWriter(io.Discard, testKey, testHeader(), n); err == nil {
			t.Errorf("NewWriter accepted %d workers", n)
		}
		if _, _, err := NewReader(bytes.NewReader(nil), testKey, n); err == nil {
			t.Errorf("NewReader accepted %d workers", n)
		}
	}
	bad := []func(h *Header){
		func(h *Header) { h.Format = 2 },
		func(h *Header) { h.SandboxID = "" },
		func(h *Header) { h.MemoryID = "no good" },
		func(h *Header) { h.VCPUs = 0 },
		func(h *Header) { h.MemoryMiB = 0 },
		func(h *Header) { h.DiskGiB = -1 },
		func(h *Header) { h.Machine = strings.Repeat("m", 300) },
		func(h *Header) { h.QEMUVersion = strings.Repeat("m", 300) },
	}
	for i, f := range bad {
		h := testHeader()
		f(&h)
		if _, err := NewWriter(io.Discard, testKey, h, 1); err == nil {
			t.Errorf("NewWriter accepted bad header %d", i)
		}
	}
	// A header that serializes past MaxHeaderLen.
	h := testHeader()
	h.SandboxID = strings.Repeat("s", 255)
	h.QEMUVersion, h.Machine, h.CPUModel, h.KeyID = strings.Repeat("q", 256), strings.Repeat("m", 256), strings.Repeat("c", 256), strings.Repeat("k", 256)
	if w, err := NewWriter(io.Discard, testKey, h, 1); err != nil {
		t.Errorf("a large valid header was refused: %v", err)
	} else if err := w.Close(); err != nil {
		t.Error(err)
	}
}

func TestWriterLifecycle(t *testing.T) {
	var out bytes.Buffer
	w, err := NewWriter(&out, testKey, testHeader(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second Close = %v", err)
	}
	if n, err := w.Write([]byte("x")); n != 0 || !errors.Is(err, ErrClosed) {
		t.Fatalf("Write after Close = %d, %v", n, err)
	}
	got, err := memsnapOpen(out.Bytes(), testKey, 1)
	if err != nil || string(got) != "abc" {
		t.Fatalf("file = %q, %v", got, err)
	}
}

// memsnapFailAfter is a writer that fails from its nth call on.
type memsnapFailAfter struct {
	n   int
	err error
}

func (w *memsnapFailAfter) Write(p []byte) (int, error) {
	if w.n <= 0 {
		return 0, w.err
	}
	w.n--
	return len(p), nil
}

func TestWriterFailingUnderlying(t *testing.T) {
	boom := errors.New("disk full")
	for _, after := range []int{0, 1, 2, 5} {
		t.Run(fmt.Sprint("after ", after), func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				w, err := NewWriter(&memsnapFailAfter{n: after, err: boom}, testKey, testHeader(), 4)
				if err != nil {
					done <- err
					return
				}
				data := memsnapData(ChunkSize, true)
				var werr error
				for range 40 {
					if _, werr = w.Write(data); werr != nil {
						break
					}
				}
				cerr := w.Close()
				if after > 0 && werr == nil && cerr == nil {
					done <- errors.New("no error reported")
					return
				}
				if werr != nil && !errors.Is(werr, boom) {
					done <- werr
					return
				}
				if cerr != nil && !errors.Is(cerr, boom) {
					done <- cerr
					return
				}
				done <- boom
			}()
			select {
			case err := <-done:
				if !errors.Is(err, boom) {
					t.Fatalf("err = %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("hung")
			}
		})
	}
}

func TestZerosCompress(t *testing.T) {
	size := 40 << 20
	if testing.Short() {
		size = 8 << 20
	}
	file := memsnapSeal(t, make([]byte, size), 4)
	if len(file) >= 1<<20 {
		t.Fatalf("%d MiB of zeros made a file of %d bytes", size>>20, len(file))
	}
	got, err := memsnapOpen(file, testKey, 4)
	if err != nil || len(got) != size || !bytes.Equal(got, make([]byte, size)) {
		t.Fatalf("round trip: %d bytes, %v", len(got), err)
	}
}

// memsnapSettle waits for the goroutine count to drop to want or less.
func memsnapSettle(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > want {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			t.Fatalf("%d goroutines, want at most %d:\n%s", runtime.NumGoroutine(), want, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReaderCloseLeavesNoGoroutine(t *testing.T) {
	file := memsnapSeal(t, memsnapData(12<<20, true), 4)
	memsnapSettle(t, runtime.NumGoroutine())
	before := runtime.NumGoroutine()

	t.Run("mid stream", func(t *testing.T) {
		r, _, err := NewReader(bytes.NewReader(file), testKey, 4)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(r, make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Read(make([]byte, 1)); !errors.Is(err, ErrClosed) {
			t.Fatalf("Read after Close = %v", err)
		}
		if err := r.Close(); !errors.Is(err, ErrClosed) {
			t.Fatalf("second Close = %v", err)
		}
		memsnapSettle(t, before+1) // +1: the subtest itself
	})
	t.Run("never read", func(t *testing.T) {
		r, _, err := NewReader(bytes.NewReader(file), testKey, 8)
		if err != nil {
			t.Fatal(err)
		}
		r.Close()
		memsnapSettle(t, before+1) // +1: the subtest itself
	})
	t.Run("after an error", func(t *testing.T) {
		r, _, err := NewReader(bytes.NewReader(file[:len(file)/2]), testKey, 2)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r)
		r.Close()
		memsnapSettle(t, before+1) // +1: the subtest itself
	})
	t.Run("writer", func(t *testing.T) {
		w, err := NewWriter(io.Discard, testKey, testHeader(), 8)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(memsnapData(5<<20, true)); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		memsnapSettle(t, before+1) // +1: the subtest itself
	})
}

func TestMemoryBounds(t *testing.T) {
	for name, f := range map[string]func(int) int{"WriterMemory": WriterMemory, "ReaderMemory": ReaderMemory} {
		t.Run(name, func(t *testing.T) {
			prev := 0
			for workers := 1; workers <= MaxWorkers; workers++ {
				got := f(workers)
				if got <= prev {
					t.Errorf("%d workers: %d, not above %d for one fewer", workers, got, prev)
				}
				if got < workers*ChunkSize {
					t.Errorf("%d workers: %d, below workers*ChunkSize", workers, got)
				}
				prev = got
			}
			if f(-1) != f(0) || f(0) <= 0 {
				t.Errorf("f(-1) = %d, f(0) = %d", f(-1), f(0))
			}
		})
	}
}
