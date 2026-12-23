package deskstream

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
	"testing/iotest"
)

var (
	flvTestSPS = []byte{0x67, 0x42, 0xc0, 0x28, 0xda, 0x01}
	flvTestPPS = []byte{0x68, 0xce, 0x3c, 0x80}
	flvTestAUD = []byte{0x09, 0xf0}
	flvTestIDR = []byte{0x65, 0x88, 0x84, 0x00}
	flvTestP   = []byte{0x41, 0x9a, 0x02}
)

// flvTestStream builds an FLV stream like ffmpeg's: the header, a script
// tag, the AVC sequence header, then the tags given.
func flvTestStream(tags ...[]byte) []byte {
	var b bytes.Buffer
	b.Write([]byte{'F', 'L', 'V', 1, 1, 0, 0, 0, 9})
	writeTag := func(typ byte, body []byte) {
		b.Write([]byte{0, 0, 0, 0}) // PreviousTagSize (not checked)
		b.WriteByte(typ)
		b.Write([]byte{byte(len(body) >> 16), byte(len(body) >> 8), byte(len(body))})
		b.Write([]byte{0, 0, 0, 0, 0, 0, 0})
		b.Write(body)
	}
	writeTag(18, []byte{2, 0, 10, 'o', 'n', 'M', 'e', 't', 'a', 'D', 'a', 't', 'a'})
	seq := []byte{0x17, 0, 0, 0, 0, 1, 0x42, 0xc0, 0x28, 0xff, 0xe1}
	seq = binary.BigEndian.AppendUint16(seq, uint16(len(flvTestSPS)))
	seq = append(seq, flvTestSPS...)
	seq = append(seq, 1)
	seq = binary.BigEndian.AppendUint16(seq, uint16(len(flvTestPPS)))
	seq = append(seq, flvTestPPS...)
	writeTag(9, seq)
	for _, t := range tags {
		writeTag(9, t)
	}
	b.Write([]byte{0, 0, 0, 0}) // the last PreviousTagSize
	return b.Bytes()
}

// flvTestFrame is a video tag body holding NAL units with 4-byte lengths.
func flvTestFrame(key bool, nals ...[]byte) []byte {
	b := []byte{0x27, 1, 0, 0, 0}
	if key {
		b[0] = 0x17
	}
	for _, n := range nals {
		b = binary.BigEndian.AppendUint32(b, uint32(len(n)))
		b = append(b, n...)
	}
	return b
}

func annexB(nals ...[]byte) []byte {
	var b []byte
	for _, n := range nals {
		b = append(b, 0, 0, 0, 1)
		b = append(b, n...)
	}
	return b
}

// TestReadFLVFraming: every tag is one access unit, cut by its size, with
// SPS and PPS after the delimiter of each keyframe; byte-by-byte reads cut
// the same units, so the framing needs no timing.
func TestReadFLVFraming(t *testing.T) {
	stream := flvTestStream(
		flvTestFrame(true, flvTestAUD, flvTestIDR),
		flvTestFrame(false, flvTestAUD, flvTestP),
		flvTestFrame(false, flvTestAUD, flvTestP),
		flvTestFrame(true, flvTestAUD, flvTestIDR),
	)
	want := []AccessUnit{
		{Data: annexB(flvTestAUD, flvTestSPS, flvTestPPS, flvTestIDR), Key: true, Codec: "avc1.42c028", Width: 1920, Height: 1080},
		{Data: annexB(flvTestAUD, flvTestP), Width: 1920, Height: 1080},
		{Data: annexB(flvTestAUD, flvTestP), Width: 1920, Height: 1080},
		{Data: annexB(flvTestAUD, flvTestSPS, flvTestPPS, flvTestIDR), Key: true, Codec: "avc1.42c028", Width: 1920, Height: 1080},
	}
	for name, r := range map[string]func() *bytes.Reader{
		"whole": func() *bytes.Reader { return bytes.NewReader(stream) },
	} {
		t.Run(name, func(t *testing.T) {
			var got []AccessUnit
			if err := ReadFLV(r(), 1920, 1080, func(au AccessUnit) { got = append(got, au) }); err != nil {
				t.Fatal(err)
			}
			flvTestCompare(t, got, want)
		})
	}
	t.Run("one_byte_reads", func(t *testing.T) {
		var got []AccessUnit
		if err := ReadFLV(iotest.OneByteReader(bytes.NewReader(stream)), 1920, 1080, func(au AccessUnit) { got = append(got, au) }); err != nil {
			t.Fatal(err)
		}
		flvTestCompare(t, got, want)
	})
	t.Run("unit_out_before_the_next_tag", func(t *testing.T) {
		// The stream stops in the middle of the next tag's header: the
		// unit before it must already be out (no wait for the next one).
		cut := flvTestStream(flvTestFrame(true, flvTestAUD, flvTestIDR))
		cut = append(cut[:len(cut)-4], 0, 0, 0, 0, 9, 0)
		var got []AccessUnit
		err := ReadFLV(bytes.NewReader(cut), 1920, 1080, func(au AccessUnit) { got = append(got, au) })
		if len(got) != 1 || !got[0].Key {
			t.Fatalf("got %d units before the cut, want the keyframe", len(got))
		}
		if !errors.Is(err, errFLV) {
			t.Fatalf("err = %v, want a truncated-tag error", err)
		}
	})
	t.Run("in_band_sps_kept_once", func(t *testing.T) {
		s := flvTestStream(flvTestFrame(true, flvTestAUD, flvTestSPS, flvTestPPS, flvTestIDR))
		var got []AccessUnit
		if err := ReadFLV(bytes.NewReader(s), 1920, 1080, func(au AccessUnit) { got = append(got, au) }); err != nil {
			t.Fatal(err)
		}
		flvTestCompare(t, got, []AccessUnit{{Data: annexB(flvTestAUD, flvTestSPS, flvTestPPS, flvTestIDR), Key: true, Codec: "avc1.42c028", Width: 1920, Height: 1080}})
	})
}

func flvTestCompare(t *testing.T, got, want []AccessUnit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d access units, want %d", len(got), len(want))
	}
	for i := range got {
		g, w := got[i], want[i]
		if !bytes.Equal(g.Data, w.Data) || g.Key != w.Key || g.Codec != w.Codec || g.Width != w.Width || g.Height != w.Height {
			t.Errorf("unit %d = %+v, want %+v", i, g, w)
		}
	}
}

// TestReadFLVMalformed: broken input ends with an error, never a panic.
func TestReadFLVMalformed(t *testing.T) {
	big := []byte{'F', 'L', 'V', 1, 1, 0, 0, 0, 9, 0, 0, 0, 0, 9, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0}
	for name, in := range map[string][]byte{
		"not_flv":         []byte("RIFF....."),
		"short_header":    []byte("FLV"),
		"huge_offset":     {'F', 'L', 'V', 1, 1, 0xff, 0xff, 0xff, 0xff},
		"tag_too_big":     big,
		"frame_first":     flvTestStreamNoSeq(flvTestFrame(true, flvTestAUD, flvTestIDR)),
		"nal_overrun":     flvTestStream([]byte{0x17, 1, 0, 0, 0, 0, 0, 0, 50, 0x65}),
		"zero_nal":        flvTestStream([]byte{0x27, 1, 0, 0, 0, 0, 0, 0, 0}),
		"not_h264":        flvTestStream([]byte{0x12, 1, 0, 0, 0}),
		"short_video_tag": flvTestStream([]byte{0x17, 1}),
	} {
		t.Run(name, func(t *testing.T) {
			err := ReadFLV(bytes.NewReader(in), 1920, 1080, func(AccessUnit) {})
			if err == nil {
				t.Fatal("ReadFLV accepted malformed input")
			}
		})
	}
}

func flvTestStreamNoSeq(tag []byte) []byte {
	var b bytes.Buffer
	b.Write([]byte{'F', 'L', 'V', 1, 1, 0, 0, 0, 9, 0, 0, 0, 0, 9})
	b.Write([]byte{byte(len(tag) >> 16), byte(len(tag) >> 8), byte(len(tag)), 0, 0, 0, 0, 0, 0, 0})
	b.Write(tag)
	return b.Bytes()
}

// FuzzReadFLV: no input panics the reader.
func FuzzReadFLV(f *testing.F) {
	f.Add(flvTestStream(flvTestFrame(true, flvTestAUD, flvTestIDR), flvTestFrame(false, flvTestP)))
	f.Add([]byte("FLV"))
	f.Fuzz(func(t *testing.T, b []byte) {
		_ = ReadFLV(bytes.NewReader(b), 64, 64, func(AccessUnit) {})
	})
}
