package deskstream

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
)

// AccessUnit is one encoded frame: Annex-B NAL units with 4-byte start
// codes. A keyframe carries SPS and PPS (after the access unit delimiter,
// when there is one), so a decoder can start at it; Codec, Width and Height
// describe the stream and are set on keyframes.
type AccessUnit struct {
	Data   []byte
	Key    bool
	Codec  string
	Width  int
	Height int
}

// Limits of the FLV reader: ffmpeg is trusted, but a broken pipe or a
// changed ffmpeg must end the stream with an error, never a huge allocation.
const (
	// maxFLVTag bounds one tag body (one access unit). A 1080p keyframe at
	// 8 Mbps is far below it.
	maxFLVTag = 8 << 20
	// maxFLVHeader bounds the data offset of the file header.
	maxFLVHeader = 1 << 10
)

// FLV tag types and H.264 NAL unit types the reader uses.
const (
	flvTagVideo = 9
	flvCodecAVC = 7

	nalIDR = 5
	nalSPS = 7
	nalAUD = 9
)

var startCode = []byte{0, 0, 0, 1}

// errFLV marks malformed FLV.
var errFLV = errors.New("flv")

// ReadFLV reads ffmpeg's FLV output (-f flv, H.264 in it) and calls emit for
// every access unit, in order, as soon as its tag has been read whole. Each
// FLV video tag is one packet of the encoder, so the tag's own size frames
// the access unit: there is no timing guess and no wait for the next unit.
// Width and height are the encode's, which FLV does not carry. It returns nil
// at a clean end of the stream (between tags) and an error otherwise.
func ReadFLV(r io.Reader, width, height int, emit func(AccessUnit)) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var hdr [9]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return fmt.Errorf("%w: header: %w", errFLV, err)
	}
	if string(hdr[:3]) != "FLV" {
		return fmt.Errorf("%w: not an FLV stream", errFLV)
	}
	off := binary.BigEndian.Uint32(hdr[5:9])
	if off < 9 || off > maxFLVHeader {
		return fmt.Errorf("%w: bad header size %d", errFLV, off)
	}
	if _, err := br.Discard(int(off) - 9); err != nil {
		return fmt.Errorf("%w: header: %w", errFLV, err)
	}
	var cfg avcConfig
	body := make([]byte, 0, 256<<10)
	for {
		// PreviousTagSize, then the tag header.
		var th [15]byte
		n, err := io.ReadFull(br, th[:])
		if (n == 0 || n == 4) && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
			return nil // the end, between tags (after an optional size field)
		}
		if err != nil {
			return fmt.Errorf("%w: tag header: %w", errFLV, err)
		}
		typ := th[4] & 0x1f
		size := int(th[5])<<16 | int(th[6])<<8 | int(th[7])
		if size > maxFLVTag {
			return fmt.Errorf("%w: tag of %d bytes", errFLV, size)
		}
		body = body[:0]
		body = append(body, make([]byte, size)...)
		if _, err := io.ReadFull(br, body); err != nil {
			return fmt.Errorf("%w: tag body: %w", errFLV, err)
		}
		if typ != flvTagVideo {
			continue // script data (onMetaData)
		}
		au, ok, err := cfg.videoTag(body)
		if err != nil {
			return err
		}
		if ok {
			au.Width, au.Height = width, height
			emit(au)
		}
	}
}

// avcConfig is the stream's AVCDecoderConfigurationRecord.
type avcConfig struct {
	nalLen int // 1, 2 or 4
	sps    [][]byte
	pps    [][]byte
	codec  string
}

// videoTag handles one FLV video tag body. It returns an access unit for a
// coded frame, and false for a sequence header or an end-of-sequence tag.
func (c *avcConfig) videoTag(b []byte) (AccessUnit, bool, error) {
	if len(b) < 5 {
		return AccessUnit{}, false, fmt.Errorf("%w: video tag of %d bytes", errFLV, len(b))
	}
	if b[0]&0x0f != flvCodecAVC {
		return AccessUnit{}, false, fmt.Errorf("%w: video codec %d is not H.264", errFLV, b[0]&0x0f)
	}
	key := b[0]>>4 == 1
	switch b[1] {
	case 0:
		return AccessUnit{}, false, c.parse(b[5:])
	case 1:
	default:
		return AccessUnit{}, false, nil // end of sequence
	}
	if c.nalLen == 0 {
		return AccessUnit{}, false, fmt.Errorf("%w: frame before the sequence header", errFLV)
	}
	nals, err := splitNALs(b[5:], c.nalLen)
	if err != nil {
		return AccessUnit{}, false, err
	}
	if len(nals) == 0 {
		return AccessUnit{}, false, nil
	}
	hasSPS := false
	for _, n := range nals {
		switch n[0] & 0x1f {
		case nalIDR:
			key = true
		case nalSPS:
			hasSPS = true
		}
	}
	if key && !hasSPS {
		// The parameter sets go after the delimiter, which must stay the
		// first NAL unit of the access unit (H.264 7.4.1.2.3).
		at := 0
		if nals[0][0]&0x1f == nalAUD {
			at = 1
		}
		params := append(append([][]byte(nil), c.sps...), c.pps...)
		nals = slices.Insert(nals, at, params...)
	}
	size := 0
	for _, n := range nals {
		size += len(startCode) + len(n)
	}
	out := make([]byte, 0, size)
	for _, n := range nals {
		out = append(out, startCode...)
		out = append(out, n...)
	}
	au := AccessUnit{Data: out, Key: key}
	if key {
		au.Codec = c.codec
	}
	return au, true, nil
}

// parse reads an AVCDecoderConfigurationRecord (ISO/IEC 14496-15 5.2.4.1).
func (c *avcConfig) parse(b []byte) error {
	bad := func(what string) error { return fmt.Errorf("%w: sequence header: %s", errFLV, what) }
	if len(b) < 7 || b[0] != 1 {
		return bad("too short or not version 1")
	}
	nalLen := int(b[4]&3) + 1
	if nalLen == 3 {
		return bad("3-byte NAL lengths")
	}
	var sps, pps [][]byte
	p := b[6:] // after the SPS count
	read := func(count int) ([][]byte, error) {
		var out [][]byte
		for range count {
			if len(p) < 2 {
				return nil, bad("truncated parameter set")
			}
			n := int(binary.BigEndian.Uint16(p))
			if n == 0 || len(p) < 2+n {
				return nil, bad("truncated parameter set")
			}
			out = append(out, append([]byte(nil), p[2:2+n]...))
			p = p[2+n:]
		}
		return out, nil
	}
	var err error
	if sps, err = read(int(b[5] & 0x1f)); err != nil {
		return err
	}
	if len(p) < 1 {
		return bad("no PPS count")
	}
	np := int(p[0])
	p = p[1:]
	if pps, err = read(np); err != nil {
		return err
	}
	if len(sps) == 0 || len(pps) == 0 {
		return bad("no SPS or no PPS")
	}
	if len(sps[0]) < 4 {
		return bad("SPS too short")
	}
	c.nalLen, c.sps, c.pps = nalLen, sps, pps
	c.codec = fmt.Sprintf("avc1.%02x%02x%02x", sps[0][1], sps[0][2], sps[0][3])
	return nil
}

// splitNALs cuts length-prefixed NAL units.
func splitNALs(b []byte, nalLen int) ([][]byte, error) {
	var out [][]byte
	for len(b) > 0 {
		if len(b) < nalLen {
			return nil, fmt.Errorf("%w: truncated NAL length", errFLV)
		}
		var n int
		for _, x := range b[:nalLen] {
			n = n<<8 | int(x)
		}
		b = b[nalLen:]
		if n == 0 || n > len(b) {
			return nil, fmt.Errorf("%w: NAL of %d bytes in %d", errFLV, n, len(b))
		}
		out = append(out, b[:n])
		b = b[n:]
	}
	return out, nil
}
