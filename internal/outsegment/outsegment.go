// Package outsegment is the format of a stored piece of command output: a
// run of raw bytes of one command's stdout or stderr. The server stores
// segments inline in Postgres or as objects; the package is shared so that
// anything that writes or reads one agrees on the bytes.
//
//	offset  size  field
//	     0     4  magic "bbos"
//	     4     1  version, 1
//	     5     3  reserved, 0
//	     8     4  size of the raw bytes, big endian, 1..MaxRaw
//	    12    32  sha256 of the raw bytes
//	    44     -  one zstd frame of the raw bytes, to the end
//
// A segment does not say which command, stream and offset it belongs to: its
// key in the index does. An empty stream has no segment.
//
// Decode treats its input as hostile. It allocates at most the size the
// header names, never more than MaxRaw, and accepts exactly the frame shape
// Encode writes: a single segment frame with its content size, without a
// dictionary, a checksum (the sha256 covers it) or anything after it.
package outsegment

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/klauspost/compress/zstd"
)

const (
	// MaxRaw bounds the raw bytes of one segment.
	MaxRaw = 4 << 20
	// MaxEncoded bounds an encoded segment: incompressible data is stored in
	// raw blocks of 128 KiB with 3 bytes of overhead each. Readers use it to
	// bound what they fetch.
	MaxEncoded = headerSize + maxFrameHeader + MaxRaw + 3*(MaxRaw/maxBlock+1)

	magic          = "bbos"
	version        = 1
	headerSize     = 44
	maxFrameHeader = 14
	maxBlock       = 128 << 10
)

var (
	// ErrSize is returned by Encode for no bytes or more than MaxRaw.
	ErrSize = errors.New("outsegment: raw size out of range")
	// ErrVersion is returned by Decode for a segment of another version of
	// this format.
	ErrVersion = errors.New("outsegment: unknown version")
	// ErrCorrupt is returned by Decode, wrapped with the reason, for anything
	// else it does not accept.
	ErrCorrupt = errors.New("outsegment: corrupt segment")
)

// newEncoder builds an encoder. The options are constant, so the error can't
// happen. Memory: an encoder keeps one set of buffers per concurrent encode for
// as long as it lives, and by default that is one set per CPU, each sized by a
// window as large as a segment: about 140 MiB on 8 CPUs, more on a larger
// machine. At most 4 encodes run at once (more callers wait) and the window is
// 1 MiB, which is about 15 MiB for the process; log text compresses the same
// (18.1 % against 18.2 %). The format is the same: a frame that matches farther
// back than the window is still read by [Decode], so segments written with the
// old options decode.
func newEncoder() *zstd.Encoder {
	e, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(false), zstd.WithSingleSegment(true),
		zstd.WithEncoderConcurrency(4), zstd.WithWindowSize(1<<20))
	return e
}

// Both are safe for concurrent EncodeAll and DecodeAll.
var (
	encoder    = newEncoder()
	decoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(MaxRaw))
)

// Encode returns raw as a segment. raw must hold 1 to MaxRaw bytes.
func Encode(raw []byte) ([]byte, error) { return encodeWith(encoder, raw) }

// encodeWith is Encode with the encoder given.
func encodeWith(enc *zstd.Encoder, raw []byte) ([]byte, error) {
	if len(raw) == 0 || len(raw) > MaxRaw {
		return nil, fmt.Errorf("%w: %d bytes", ErrSize, len(raw))
	}
	out := make([]byte, headerSize, headerSize+len(raw)/2+64)
	copy(out, magic)
	out[4] = version
	binary.BigEndian.PutUint32(out[8:], uint32(len(raw)))
	sum := sha256.Sum256(raw)
	copy(out[12:], sum[:])
	return enc.EncodeAll(raw, out), nil
}

// Decode returns the raw bytes of a segment, or ErrVersion or ErrCorrupt.
func Decode(segment []byte) ([]byte, error) {
	corrupt := func(format string, args ...any) ([]byte, error) {
		return nil, fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
	}
	if len(segment) < headerSize {
		return corrupt("%d bytes", len(segment))
	}
	if string(segment[:4]) != magic {
		return corrupt("bad magic")
	}
	if v := segment[4]; v != version {
		return nil, fmt.Errorf("%w %d", ErrVersion, v)
	}
	if !bytes.Equal(segment[5:8], []byte{0, 0, 0}) {
		return corrupt("reserved bytes set")
	}
	if len(segment) > MaxEncoded {
		return corrupt("%d bytes", len(segment))
	}
	size := binary.BigEndian.Uint32(segment[8:])
	if size == 0 || size > MaxRaw {
		return corrupt("raw size %d", size)
	}
	frame := segment[headerSize:]
	if err := checkFrame(frame, uint64(size)); err != nil {
		return corrupt("%w", err)
	}
	raw, err := decoder.DecodeAll(frame, make([]byte, 0, size))
	if err != nil {
		return corrupt("%w", err)
	}
	if len(raw) != int(size) {
		return corrupt("%d raw bytes, header says %d", len(raw), size)
	}
	if sha256.Sum256(raw) != [32]byte(segment[12:headerSize]) {
		return corrupt("sha256 mismatch")
	}
	return raw, nil
}

// checkFrame requires b to be exactly one frame of the shape Encode writes.
// The decoder alone would also take skippable frames and more frames after
// the first.
func checkFrame(b []byte, size uint64) error {
	var h zstd.Header
	if err := h.Decode(b); err != nil {
		return err
	}
	if h.Skippable || !h.SingleSegment || !h.HasFCS || h.FrameContentSize != size || h.HasCheckSum || h.DictionaryID != 0 {
		return errors.New("unexpected frame header")
	}
	b = b[h.HeaderSize:]
	for {
		if len(b) < 3 {
			return errors.New("cut block header")
		}
		// Little endian: 1 bit last block, 2 bits type, 21 bits size.
		block := uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16
		last, kind, n := block&1 == 1, block>>1&3, int(block>>3)
		if kind == 1 { // RLE: one byte, repeated n times
			n = 1
		}
		b = b[3:]
		if len(b) < n {
			return errors.New("cut block")
		}
		b = b[n:]
		if last {
			if len(b) > 0 {
				return fmt.Errorf("%d bytes after the frame", len(b))
			}
			return nil
		}
	}
}
