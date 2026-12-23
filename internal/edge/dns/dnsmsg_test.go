package dns

import (
	"bytes"
	"encoding/binary"
	"slices"
	"strings"
	"testing"
)

const dnsTestFlags = dnsFlagResponse | 1<<10 | 1<<7 // response, authoritative, recursion available

// dnsTestRecord is one answer record of a test response. Its owner name is a
// compression pointer to the question.
type dnsTestRecord struct {
	rtype uint16
	data  []byte
}

func dnsTestTXT(parts ...string) dnsTestRecord {
	var data []byte
	for _, p := range parts {
		data = append(data, byte(len(p)))
		data = append(data, p...)
	}
	return dnsTestRecord{dnsTypeTXT, data}
}

// dnsTestName encodes a name without compression.
func dnsTestName(name string) []byte {
	var b []byte
	for label := range strings.SplitSeq(strings.TrimSuffix(name, "."), ".") {
		b = append(b, byte(len(label)))
		b = append(b, label...)
	}
	return append(b, 0)
}

// dnsTestResponse answers query, which must have exactly one question.
func dnsTestResponse(t testing.TB, query []byte, flags uint16, records ...dnsTestRecord) []byte {
	t.Helper()
	_, end, err := readDNSName(query, dnsHeaderLen)
	if err != nil {
		t.Errorf("bad query: %v", err)
		return nil
	}
	be := binary.BigEndian
	msg := slices.Clone(query[:2])
	msg = be.AppendUint16(msg, flags)
	msg = be.AppendUint16(msg, 1)
	msg = be.AppendUint16(msg, uint16(len(records)))
	msg = be.AppendUint32(msg, 0) // no authority or additional records
	msg = append(msg, query[dnsHeaderLen:end+4]...)
	for _, r := range records {
		msg = be.AppendUint16(msg, 0xc000|dnsHeaderLen)
		msg = be.AppendUint16(msg, r.rtype)
		msg = be.AppendUint16(msg, dnsClassIN)
		msg = be.AppendUint32(msg, 60)
		msg = be.AppendUint16(msg, uint16(len(r.data)))
		msg = append(msg, r.data...)
	}
	return msg
}

func TestBuildTXTQuery(t *testing.T) {
	q := buildTXTQuery(0xbeef, "_acme-challenge.on.example.test")
	if id := binary.BigEndian.Uint16(q); id != 0xbeef {
		t.Errorf("id = %#x", id)
	}
	name, next, err := readDNSName(q, dnsHeaderLen)
	if err != nil || name != "_acme-challenge.on.example.test" {
		t.Fatalf("name = %q, %v", name, err)
	}
	if qtype := binary.BigEndian.Uint16(q[next:]); qtype != dnsTypeTXT {
		t.Errorf("type = %d", qtype)
	}
	// The OPT record after the question parses as a record and ends the message.
	rtype, size, data, end, err := readDNSRecord(q, next+4)
	if err != nil || rtype != dnsTypeOPT || size != dnsUDPSize || len(data) != 0 || end != len(q) {
		t.Errorf("OPT = type %d size %d data %d end %d/%d, %v", rtype, size, len(data), end, len(q), err)
	}
}

func TestParseTXTAnswer(t *testing.T) {
	query := buildTXTQuery(7, "_acme-challenge.example.test")
	long := strings.Repeat("x", 255)
	tests := []struct {
		name      string
		msg       []byte
		values    []string
		rcode     int
		truncated bool
	}{
		{name: "one value", msg: dnsTestResponse(t, query, dnsTestFlags, dnsTestTXT("v1")), values: []string{"v1"}},
		{name: "two records", msg: dnsTestResponse(t, query, dnsTestFlags, dnsTestTXT("v1"), dnsTestTXT("v2")), values: []string{"v1", "v2"}},
		{name: "split strings are joined", msg: dnsTestResponse(t, query, dnsTestFlags, dnsTestTXT(long, "tail")), values: []string{long + "tail"}},
		{name: "other types are skipped", msg: dnsTestResponse(t, query, dnsTestFlags, dnsTestRecord{5, dnsTestName("other.example.test")}, dnsTestTXT("v1")), values: []string{"v1"}},
		{name: "no answer", msg: dnsTestResponse(t, query, dnsTestFlags)},
		{name: "NXDOMAIN", msg: dnsTestResponse(t, query, dnsTestFlags|dnsRcodeNXDomain), rcode: dnsRcodeNXDomain},
		{
			name: "truncated keeps whole records",
			msg: func() []byte {
				m := dnsTestResponse(t, query, dnsTestFlags|dnsFlagTruncated, dnsTestTXT("v1"), dnsTestTXT("v2"))
				return m[:len(m)-2]
			}(),
			values:    []string{"v1"},
			truncated: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := parseTXTAnswer(tt.msg)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if r.id != 7 || r.question != "_acme-challenge.example.test" || r.rcode != tt.rcode || r.truncated != tt.truncated {
				t.Errorf("response = %+v", r)
			}
			if !slices.Equal(r.values, tt.values) {
				t.Errorf("values = %q, want %q", r.values, tt.values)
			}
		})
	}
}

// dnsTestHeader is a response header announcing the given section sizes.
func dnsTestHeader(questions, answers uint16, rest ...byte) []byte {
	be := binary.BigEndian
	msg := be.AppendUint16(nil, 7)
	msg = be.AppendUint16(msg, dnsTestFlags)
	msg = be.AppendUint16(msg, questions)
	msg = be.AppendUint16(msg, answers)
	msg = be.AppendUint32(msg, 0)
	return append(msg, rest...)
}

func dnsMalformedMessages(t testing.TB) map[string][]byte {
	query := buildTXTQuery(7, "example.test")
	valid := dnsTestResponse(t, query, dnsTestFlags, dnsTestTXT("v1"))
	return map[string][]byte{
		"empty":                      nil,
		"short header":               valid[:dnsHeaderLen-1],
		"query, not response":        query,
		"missing question":           dnsTestHeader(1, 0),
		"unterminated name":          dnsTestHeader(1, 0, 3, 'a', 'b', 'c'),
		"label past the end":         dnsTestHeader(1, 0, 63, 'a'),
		"question without type":      dnsTestHeader(1, 0, 0, 0),
		"pointer to itself":          dnsTestHeader(1, 0, 0xc0, dnsHeaderLen, 0, 16, 0, 1),
		"two pointers in a loop":     dnsTestHeader(1, 0, 0xc0, dnsHeaderLen+2, 0xc0, dnsHeaderLen),
		"loop through a label":       dnsTestHeader(1, 0, 1, 'a', 0xc0, dnsHeaderLen),
		"pointer past the end":       dnsTestHeader(1, 0, 0xff, 0xff, 0, 16, 0, 1),
		"half a pointer":             dnsTestHeader(1, 0, 0xc0),
		"reserved label type":        dnsTestHeader(1, 0, 0x40, 0, 0, 16, 0, 1),
		"missing answer":             dnsTestHeader(0, 1),
		"short record":               dnsTestHeader(0, 1, 0, 0, 16),
		"data past the end":          valid[:len(valid)-1],
		"TXT string past the record": dnsTestResponse(t, query, dnsTestFlags, dnsTestRecord{dnsTypeTXT, []byte{9, 'a'}}),
		"counts far too large":       dnsTestHeader(0xffff, 0xffff),
	}
}

func TestParseTXTAnswerMalformed(t *testing.T) {
	for name, msg := range dnsMalformedMessages(t) {
		t.Run(name, func(t *testing.T) {
			if r, err := parseTXTAnswer(msg); err == nil {
				t.Errorf("accepted: %+v", r)
			}
		})
	}
}

func TestParseTXTAnswerEveryPrefix(t *testing.T) {
	valid := dnsTestResponse(t, buildTXTQuery(7, "example.test"), dnsTestFlags, dnsTestTXT("v1"), dnsTestTXT("v2"))
	for n := range len(valid) {
		if _, err := parseTXTAnswer(valid[:n]); err == nil {
			t.Errorf("prefix of %d bytes accepted", n)
		}
	}
}

func FuzzParseTXTAnswer(f *testing.F) {
	query := buildTXTQuery(7, "example.test")
	f.Add(query)
	f.Add(dnsTestResponse(f, query, dnsTestFlags, dnsTestTXT("v1"), dnsTestTXT("a", "b")))
	f.Add(dnsTestResponse(f, query, dnsTestFlags|dnsFlagTruncated, dnsTestTXT("v1")))
	for _, msg := range dnsMalformedMessages(f) {
		f.Add(msg)
	}
	f.Fuzz(func(t *testing.T, msg []byte) {
		before := bytes.Clone(msg)
		r, err := parseTXTAnswer(msg)
		if !bytes.Equal(msg, before) {
			t.Error("the parser changed its input")
		}
		if err != nil {
			return
		}
		if len(r.question) > dnsMaxNameLen {
			t.Errorf("question of %d bytes", len(r.question))
		}
		// Values come out of the message, so they cannot outgrow it.
		total := 0
		for _, v := range r.values {
			total += len(v)
		}
		if total > len(msg) {
			t.Errorf("%d bytes of values from a %d byte message", total, len(msg))
		}
	})
}
