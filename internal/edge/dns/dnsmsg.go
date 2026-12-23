package dns

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
)

// The DNS message format (RFC 1035 section 4), as far as one TXT query and its
// answer need it.

const (
	dnsHeaderLen = 12

	dnsTypeTXT = 16
	dnsTypeOPT = 41
	dnsClassIN = 1

	dnsFlagResponse  = 1 << 15
	dnsFlagTruncated = 1 << 9
	dnsRcodeMask     = 0xf

	dnsRcodeSuccess  = 0
	dnsRcodeNXDomain = 3

	// dnsUDPSize is the answer size advertised with EDNS0 (RFC 6891), so a
	// name with several TXT values is not cut off at 512 bytes.
	dnsUDPSize = 1232

	dnsMaxNameLen  = 255
	dnsMaxPointers = 32
)

var errDNSMalformed = errors.New("dns: malformed message")

// txtResponse is the parsed answer to a TXT query.
type txtResponse struct {
	id        uint16
	rcode     int
	truncated bool
	question  string   // name of the first question, without the trailing dot
	values    []string // one per TXT record, its character-strings joined
}

// buildTXTQuery encodes a query for the TXT records of name, a canonical name.
func buildTXTQuery(id uint16, name string) []byte {
	be := binary.BigEndian
	msg := make([]byte, 0, dnsHeaderLen+len(name)+2+4+11)
	msg = be.AppendUint16(msg, id)
	msg = be.AppendUint16(msg, 0) // a standard query, no recursion
	msg = be.AppendUint16(msg, 1) // one question
	msg = be.AppendUint16(msg, 0) // no answers
	msg = be.AppendUint16(msg, 0) // no authority records
	msg = be.AppendUint16(msg, 1) // one additional record: OPT
	for label := range strings.SplitSeq(name, ".") {
		msg = append(msg, byte(len(label)))
		msg = append(msg, label...)
	}
	msg = append(msg, 0)
	msg = be.AppendUint16(msg, dnsTypeTXT)
	msg = be.AppendUint16(msg, dnsClassIN)
	// OPT: root name, type, UDP size in the class field, no flags, no data.
	msg = append(msg, 0)
	msg = be.AppendUint16(msg, dnsTypeOPT)
	msg = be.AppendUint16(msg, dnsUDPSize)
	msg = be.AppendUint32(msg, 0)
	return be.AppendUint16(msg, 0)
}

// parseTXTAnswer decodes a response message and collects the TXT records of its
// answer section. Records after a cut-off point in a truncated message are
// ignored.
func parseTXTAnswer(msg []byte) (txtResponse, error) {
	var r txtResponse
	if len(msg) < dnsHeaderLen {
		return r, fmt.Errorf("%w: short header", errDNSMalformed)
	}
	be := binary.BigEndian
	r.id = be.Uint16(msg)
	flags := be.Uint16(msg[2:])
	if flags&dnsFlagResponse == 0 {
		return r, fmt.Errorf("%w: not a response", errDNSMalformed)
	}
	r.rcode = int(flags & dnsRcodeMask)
	r.truncated = flags&dnsFlagTruncated != 0
	questions := int(be.Uint16(msg[4:]))
	answers := int(be.Uint16(msg[6:]))

	off := dnsHeaderLen
	for i := range questions {
		name, next, err := readDNSName(msg, off)
		if err != nil {
			return r, err
		}
		if next+4 > len(msg) {
			return r, fmt.Errorf("%w: short question", errDNSMalformed)
		}
		if i == 0 {
			r.question = name
		}
		off = next + 4
	}

	for range answers {
		rtype, class, data, next, err := readDNSRecord(msg, off)
		if err != nil {
			if r.truncated {
				break
			}
			return r, err
		}
		off = next
		if rtype != dnsTypeTXT || class != dnsClassIN {
			continue
		}
		value, err := joinTXT(data)
		if err != nil {
			return r, err
		}
		r.values = append(r.values, value)
	}
	return r, nil
}

// readDNSRecord reads the resource record at off and returns its type, class,
// data and the offset of what follows.
func readDNSRecord(msg []byte, off int) (rtype, class uint16, data []byte, next int, err error) {
	_, off, err = readDNSName(msg, off)
	if err != nil {
		return 0, 0, nil, 0, err
	}
	// type(2) class(2) ttl(4) length(2)
	if off+10 > len(msg) {
		return 0, 0, nil, 0, fmt.Errorf("%w: short record", errDNSMalformed)
	}
	be := binary.BigEndian
	rtype = be.Uint16(msg[off:])
	class = be.Uint16(msg[off+2:])
	length := int(be.Uint16(msg[off+8:]))
	off += 10
	if off+length > len(msg) {
		return 0, 0, nil, 0, fmt.Errorf("%w: short record data", errDNSMalformed)
	}
	return rtype, class, msg[off : off+length], off + length, nil
}

// readDNSName reads the possibly compressed name at off. next is the offset of
// what follows the name at off, not what follows a pointer's target.
func readDNSName(msg []byte, off int) (name string, next int, err error) {
	var b strings.Builder
	pointers := 0
	wireLen := 1 // the final zero octet
	for {
		if off < 0 || off >= len(msg) {
			return "", 0, fmt.Errorf("%w: name runs past the end", errDNSMalformed)
		}
		n := int(msg[off])
		switch n & 0xc0 {
		case 0x00:
			off++
			if n == 0 {
				if pointers == 0 {
					next = off
				}
				return b.String(), next, nil
			}
			wireLen += n + 1
			if off+n > len(msg) || wireLen > dnsMaxNameLen {
				return "", 0, fmt.Errorf("%w: bad label", errDNSMalformed)
			}
			if b.Len() > 0 {
				b.WriteByte('.')
			}
			b.Write(msg[off : off+n])
			off += n
		case 0xc0:
			if off+1 >= len(msg) {
				return "", 0, fmt.Errorf("%w: short compression pointer", errDNSMalformed)
			}
			if pointers == 0 {
				next = off + 2
			}
			// The bound ends pointer loops.
			if pointers++; pointers > dnsMaxPointers {
				return "", 0, fmt.Errorf("%w: compression pointer loop", errDNSMalformed)
			}
			off = int(binary.BigEndian.Uint16(msg[off:]) & 0x3fff)
		default:
			return "", 0, fmt.Errorf("%w: unknown label type", errDNSMalformed)
		}
	}
}

// joinTXT concatenates the character-strings of a TXT record's data.
func joinTXT(data []byte) (string, error) {
	var b strings.Builder
	for len(data) > 0 {
		n := int(data[0])
		if 1+n > len(data) {
			return "", fmt.Errorf("%w: short TXT string", errDNSMalformed)
		}
		b.Write(data[1 : 1+n])
		data = data[1+n:]
	}
	return b.String(), nil
}
