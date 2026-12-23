package outsegment

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// noise returns n incompressible bytes, the same on every run.
func noise(n int) []byte {
	b := make([]byte, n)
	rand.NewChaCha8([32]byte{1}).Read(b)
	return b
}

func TestRoundTrip(t *testing.T) {
	every := make([]byte, 256)
	for i := range every {
		every[i] = byte(i)
	}
	for name, raw := range map[string][]byte{
		"one byte":       {0},
		"every byte":     every,
		"text":           bytes.Repeat([]byte("line of output\n"), 5000),
		"one block":      noise(maxBlock),
		"over one block": noise(maxBlock + 1),
		"largest zeroes": make([]byte, MaxRaw),
		"largest noise":  noise(MaxRaw),
	} {
		t.Run(name, func(t *testing.T) {
			seg, err := Encode(raw)
			if err != nil {
				t.Fatal(err)
			}
			if len(seg) > MaxEncoded {
				t.Errorf("%d bytes encoded, above MaxEncoded %d", len(seg), MaxEncoded)
			}
			got, err := Decode(seg)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, raw) {
				t.Errorf("%d bytes, want %d, or they differ", len(got), len(raw))
			}
		})
	}
}

func TestEncodeSize(t *testing.T) {
	for _, raw := range [][]byte{nil, {}, make([]byte, MaxRaw+1)} {
		if _, err := Encode(raw); !errors.Is(err, ErrSize) {
			t.Errorf("Encode(%d bytes) = %v, want ErrSize", len(raw), err)
		}
	}
}

// TestStoredSegment: segments written by earlier builds stay readable.
func TestStoredSegment(t *testing.T) {
	const stored = "62626f73010000000000001d65cd1fa8cbd87f0d5ed206accebadaed950b16b3fd993019dbc2fd89e795244728b52ffd201de9000068656c6c6f2c2068656c6c6f2c2068656c6c6f2c207365676d656e740a"
	seg, err := hex.DecodeString(stored)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Decode(seg); err != nil || string(got) != "hello, hello, hello, segment\n" {
		t.Errorf("Decode = %q, %v", got, err)
	}
}

// seal puts a valid header for raw before any frame.
func seal(raw, frame []byte) []byte {
	out := make([]byte, headerSize)
	copy(out, magic)
	out[4] = version
	binary.BigEndian.PutUint32(out[8:], uint32(len(raw)))
	sum := sha256.Sum256(raw)
	copy(out[12:], sum[:])
	return append(out, frame...)
}

func TestDecodeRefuses(t *testing.T) {
	raw := bytes.Repeat([]byte("output "), 1000)
	good, err := Encode(raw)
	if err != nil {
		t.Fatal(err)
	}
	frame := good[headerSize:]
	with := func(at int, b ...byte) []byte {
		out := slices.Clone(good)
		copy(out[at:], b)
		return out
	}
	encode := func(raw []byte, opts ...zstd.EOption) []byte {
		enc, err := zstd.NewWriter(nil, opts...)
		if err != nil {
			t.Fatal(err)
		}
		defer enc.Close()
		return enc.EncodeAll(raw, nil)
	}
	one := []zstd.EOption{zstd.WithSingleSegment(true), zstd.WithEncoderCRC(false)}
	skippable := []byte{0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 'h', 'i', '!'}
	bomb := encode(make([]byte, 64<<20), one...)

	for name, tc := range map[string]struct {
		seg  []byte
		want error
	}{
		"empty":                      {nil, ErrCorrupt},
		"header only":                {good[:headerSize], ErrCorrupt},
		"cut header":                 {good[:headerSize-1], ErrCorrupt},
		"cut frame":                  {good[:len(good)-1], ErrCorrupt},
		"magic":                      {with(0, 'B'), ErrCorrupt},
		"version 0":                  {with(4, 0), ErrVersion},
		"version 2":                  {with(4, 2), ErrVersion},
		"reserved":                   {with(7, 1), ErrCorrupt},
		"raw size 0":                 {with(8, 0, 0, 0, 0), ErrCorrupt},
		"raw size above the maximum": {with(8, 0xff, 0xff, 0xff, 0xff), ErrCorrupt},
		"raw size off by one":        {with(8, 0, 0, 0x1b, 0x57), ErrCorrupt},
		"sha256":                     {with(12, good[12]^1), ErrCorrupt},
		"trailing byte":              {append(slices.Clone(good), 0), ErrCorrupt},
		"trailing skippable frame":   {append(slices.Clone(good), skippable...), ErrCorrupt},
		"leading skippable frame":    {seal(raw, append(slices.Clone(skippable), frame...)), ErrCorrupt},
		"two frames":                 {seal(raw, append(encode(raw[:100], one...), encode(raw[100:], one...)...)), ErrCorrupt},
		"trailing empty frame":       {append(slices.Clone(good), encode(nil, zstd.WithZeroFrames(true))...), ErrCorrupt},
		"frame with checksum":        {seal(raw, encode(raw, zstd.WithSingleSegment(true))), ErrCorrupt},
		"frame with a window":        {seal(raw, encode(raw, zstd.WithEncoderCRC(false), zstd.WithSingleSegment(false))), ErrCorrupt},
		"bomb under a small size":    {seal(raw, bomb), ErrCorrupt},
		"bomb under its own size":    {seal(make([]byte, 64<<20), bomb), ErrCorrupt},
		"longer than the maximum":    {append(slices.Clone(good), make([]byte, MaxEncoded)...), ErrCorrupt},
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := Decode(tc.seg); !errors.Is(err, tc.want) || got != nil {
				t.Errorf("Decode = %d bytes, %v; want %v", len(got), err, tc.want)
			}
		})
	}
}

// TestDecodeFlippedBits: no single flipped bit goes unnoticed.
func TestDecodeFlippedBits(t *testing.T) {
	raw := append(bytes.Repeat([]byte("abc"), 200), noise(100)...)
	good, err := Encode(raw)
	if err != nil {
		t.Fatal(err)
	}
	for i := range len(good) * 8 {
		seg := slices.Clone(good)
		seg[i/8] ^= 1 << (i % 8)
		// A frame can spell the same bytes in another way; the bytes are what
		// counts.
		if got, err := Decode(seg); err == nil && !bytes.Equal(got, raw) {
			t.Fatalf("bit %d of byte %d flipped: decoded other bytes", i%8, i/8)
		}
	}
}

// FuzzDecode: no input makes Decode panic or return bytes its header does not
// describe.
func FuzzDecode(f *testing.F) {
	for _, raw := range [][]byte{{0}, []byte("hello\n"), bytes.Repeat([]byte("ab"), 5000), noise(300)} {
		seg, err := Encode(raw)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(seg, true)
		f.Add(seg[headerSize:], false)
	}
	f.Fuzz(func(t *testing.T, b []byte, whole bool) {
		if !whole { // b is a frame: give it a header that fits it as far as possible
			dec, _ := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(1<<20))
			defer dec.Close()
			raw, _ := dec.DecodeAll(b, nil)
			b = seal(raw, b)
		}
		raw, err := Decode(b)
		if err != nil {
			if raw != nil || !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrVersion) {
				t.Fatalf("Decode = %d bytes, %v", len(raw), err)
			}
			return
		}
		if len(raw) == 0 || len(raw) > MaxRaw || sha256.Sum256(raw) != [32]byte(b[12:headerSize]) {
			t.Fatalf("accepted %d bytes that the header does not describe", len(raw))
		}
		again, err := Encode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if back, err := Decode(again); err != nil || !bytes.Equal(back, raw) {
			t.Fatalf("a second round trip differs: %v", err)
		}
	})
}

func BenchmarkDecode(b *testing.B) {
	seg, err := Encode(bytes.Repeat([]byte("some line of a build log\n"), 40000))
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if _, err := Decode(seg); err != nil {
			b.Fatal(err)
		}
	}
}
