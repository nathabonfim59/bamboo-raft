package memsnap

import (
	"bytes"
	"io"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// memsnapEncoder is an encoder set up as the Writer's, for tests that seal
// pieces by hand.
func memsnapEncoder(t testing.TB) *zstd.Encoder {
	t.Helper()
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(ChunkSize),
		zstd.WithZeroFrames(false))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = enc.Close() })
	return enc
}

// FuzzReader feeds the Reader arbitrary files. It must neither panic nor
// hang, and a file that opens must be the valid seed itself: any other bytes
// fail authentication. Run locally as a normal test (the seeds only); -fuzz
// is a load run for a throwaway machine.
func FuzzReader(f *testing.F) {
	plain := memsnapData(ChunkSize+1000, true)
	valid := memsnapSeal(f, plain, 2)
	small := memsnapSeal(f, []byte("hello"), 1)
	prefix, pieces := memsnapSplit(f, valid)

	f.Add(valid)
	f.Add(small)
	f.Add(valid[:len(prefix)])
	f.Add(valid[:len(valid)-1])
	f.Add(memsnapJoin(prefix, pieces[1], pieces[0]))
	f.Add(memsnapJoin(prefix, pieces[0]))
	f.Add(append(bytes.Clone(valid), 0))
	flipped := bytes.Clone(valid)
	flipped[len(prefix)+10] ^= 1
	f.Add(flipped)
	longLen := bytes.Clone(valid)
	copy(longLen[len(prefix):], []byte{0xff, 0xff, 0xff, 0xff})
	f.Add(longLen)
	f.Add([]byte("BBRMEM01"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		r, _, err := NewReader(bytes.NewReader(data), testKey, 2)
		if err != nil {
			return
		}
		defer r.Close()
		got, err := io.ReadAll(r)
		if err != nil {
			return
		}
		if !bytes.Equal(data, valid) && !bytes.Equal(data, small) {
			t.Fatalf("a modified file opened and gave %d bytes", len(got))
		}
	})
}

func BenchmarkWriter(b *testing.B) {
	data := memsnapData(32<<20, true)
	zeros := make([]byte, 32<<20)
	for _, c := range []struct {
		name string
		data []byte
	}{{"random", data}, {"zeros", zeros}} {
		for _, workers := range []int{1, 4} {
			b.Run(c.name+"/w"+string(rune('0'+workers)), func(b *testing.B) {
				b.SetBytes(int64(len(c.data)))
				for b.Loop() {
					w, err := NewWriter(io.Discard, testKey, testHeader(), workers)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := w.Write(c.data); err != nil {
						b.Fatal(err)
					}
					if err := w.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkReader(b *testing.B) {
	for _, c := range []struct {
		name string
		data []byte
	}{{"random", memsnapData(32<<20, true)}, {"zeros", make([]byte, 32<<20)}} {
		for _, workers := range []int{1, 4} {
			file := memsnapSeal(b, c.data, workers)
			b.Run(c.name+"/w"+string(rune('0'+workers)), func(b *testing.B) {
				b.SetBytes(int64(len(c.data)))
				for b.Loop() {
					r, _, err := NewReader(bytes.NewReader(file), testKey, workers)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := io.Copy(io.Discard, r); err != nil {
						b.Fatal(err)
					}
					r.Close()
				}
			})
		}
	}
}
