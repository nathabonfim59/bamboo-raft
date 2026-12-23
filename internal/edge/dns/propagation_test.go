package dns

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	propName     = "_acme-challenge.on.example.test."
	propValue    = "propagated-value"
	propInterval = 5 * time.Millisecond
)

// dnsStub serves UDP on a loopback port. answer returns the datagrams to send
// back for the n-th query (counting from 1).
type dnsStub struct {
	addr    string
	queries atomic.Int64
}

func newDNSStub(t *testing.T, answer func(n int64, query []byte) [][]byte) *dnsStub {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &dnsStub{addr: conn.LocalAddr().String()}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		for {
			n, from, err := conn.ReadFrom(buf)
			if err != nil {
				return
			}
			for _, reply := range answer(s.queries.Add(1), slices.Clone(buf[:n])) {
				conn.WriteTo(reply, from)
			}
		}
	}()
	t.Cleanup(func() {
		conn.Close()
		<-done
	})
	return s
}

// txtStub answers without the record until ready returns true.
func txtStub(t *testing.T, ready func(n int64) bool) *dnsStub {
	return newDNSStub(t, func(n int64, q []byte) [][]byte {
		if ready(n) {
			return [][]byte{dnsTestResponse(t, q, dnsTestFlags, dnsTestTXT("another-value"), dnsTestTXT(propValue))}
		}
		return [][]byte{dnsTestResponse(t, q, dnsTestFlags, dnsTestTXT("another-value"))}
	})
}

func propContext(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestWaitPropagation(t *testing.T) {
	stub := txtStub(t, func(n int64) bool { return n > 3 })
	err := WaitPropagation(propContext(t, 10*time.Second), propName, propValue,
		PropagationOptions{Interval: propInterval, Nameservers: []string{stub.addr}})
	if err != nil {
		t.Fatalf("WaitPropagation: %v", err)
	}
	if got := stub.queries.Load(); got != 4 {
		t.Errorf("%d queries, want 4", got)
	}
}

func TestWaitPropagationNeedsEveryNameserver(t *testing.T) {
	var late atomic.Bool
	first := txtStub(t, func(int64) bool { return true })
	second := txtStub(t, func(int64) bool { return late.Load() })
	opts := PropagationOptions{Interval: propInterval, Nameservers: []string{first.addr, second.addr}}

	err := WaitPropagation(propContext(t, 100*time.Millisecond), propName, propValue, opts)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if !strings.Contains(err.Error(), second.addr+" does not serve the value yet") {
		t.Errorf("err does not name the lagging server: %v", err)
	}

	late.Store(true)
	if err := WaitPropagation(propContext(t, 10*time.Second), propName, propValue, opts); err != nil {
		t.Fatalf("WaitPropagation: %v", err)
	}
}

func TestWaitPropagationRetries(t *testing.T) {
	tests := []struct {
		name  string
		first func(t *testing.T, q []byte) [][]byte
	}{
		{"NXDOMAIN", func(t *testing.T, q []byte) [][]byte {
			return [][]byte{dnsTestResponse(t, q, dnsTestFlags|dnsRcodeNXDomain)}
		}},
		{"SERVFAIL", func(t *testing.T, q []byte) [][]byte {
			return [][]byte{dnsTestResponse(t, q, dnsTestFlags|2)}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := newDNSStub(t, func(n int64, q []byte) [][]byte {
				if n == 1 {
					return tt.first(t, q)
				}
				return [][]byte{dnsTestResponse(t, q, dnsTestFlags, dnsTestTXT(propValue))}
			})
			err := WaitPropagation(propContext(t, 10*time.Second), propName, propValue,
				PropagationOptions{Interval: propInterval, Nameservers: []string{stub.addr}})
			if err != nil {
				t.Fatalf("WaitPropagation: %v", err)
			}
		})
	}
}

// A datagram with another id or question, or garbage, is not the answer.
func TestWaitPropagationIgnoresStrayDatagrams(t *testing.T) {
	stub := newDNSStub(t, func(_ int64, q []byte) [][]byte {
		wrongID := dnsTestResponse(t, q, dnsTestFlags)
		wrongID[0] ^= 0xff
		other := buildTXTQuery(binary.BigEndian.Uint16(q), "other.example.test")
		return [][]byte{
			[]byte("garbage"),
			wrongID,
			dnsTestResponse(t, other, dnsTestFlags),
			dnsTestResponse(t, q, dnsTestFlags, dnsTestTXT(propValue)),
		}
	})
	err := WaitPropagation(propContext(t, 10*time.Second), propName, propValue,
		PropagationOptions{Interval: time.Hour, Nameservers: []string{stub.addr}})
	if err != nil {
		t.Fatalf("WaitPropagation: %v", err)
	}
}

// Cancellation ends the wait even in the middle of a query nobody answers.
func TestWaitPropagationCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stub := newDNSStub(t, func(int64, []byte) [][]byte {
		cancel()
		return nil
	})
	start := time.Now()
	err := WaitPropagation(ctx, propName, propValue,
		PropagationOptions{Interval: propInterval, Nameservers: []string{stub.addr}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want canceled", err)
	}
	if d := time.Since(start); d >= dnsQueryTimeout {
		t.Errorf("took %v, the query was not interrupted", d)
	}
}

func TestWaitPropagationBadName(t *testing.T) {
	if err := WaitPropagation(t.Context(), "", propValue, PropagationOptions{}); err == nil {
		t.Fatal("empty name accepted")
	}
}

func TestOverrideNameservers(t *testing.T) {
	tests := []struct{ in, want string }{
		{"127.0.0.1:8053", "127.0.0.1:8053"},
		{"203.0.113.5", "203.0.113.5:53"},
		{"ns1.example.test", "ns1.example.test:53"},
		{"2001:db8::1", "[2001:db8::1]:53"},
		{"[2001:db8::1]", "[2001:db8::1]:53"},
		{"[2001:db8::1]:8053", "[2001:db8::1]:8053"},
	}
	for _, tt := range tests {
		got := overrideNameservers([]string{tt.in})
		if len(got) != 1 || !slices.Equal(got[0].addrs, []string{tt.want}) {
			t.Errorf("%q = %+v, want %q", tt.in, got, tt.want)
		}
	}
}

// resolverStub is a resolver backed by a stub that knows the zone
// example.test, its two nameservers and their addresses. nsRcode, if not 0,
// fails every NS query.
func resolverStub(t *testing.T, nsRcode uint16, nsAsked chan<- string) *net.Resolver {
	const typeA, typeNS = 1, 2
	stub := newDNSStub(t, func(_ int64, q []byte) [][]byte {
		name, next, err := readDNSName(q, dnsHeaderLen)
		if err != nil {
			t.Errorf("bad query: %v", err)
			return nil
		}
		var records []dnsTestRecord
		switch qtype := binary.BigEndian.Uint16(q[next:]); {
		case qtype == typeNS:
			if nsAsked != nil {
				nsAsked <- name
			}
			if nsRcode != 0 {
				return [][]byte{dnsTestResponse(t, q, dnsTestFlags|nsRcode)}
			}
			if name == "example.test" {
				records = []dnsTestRecord{
					{typeNS, dnsTestName("ns1.example.test")},
					{typeNS, dnsTestName("ns2.example.test")},
				}
			}
		case qtype == typeA && name == "ns1.example.test":
			records = []dnsTestRecord{{typeA, []byte{203, 0, 113, 1}}}
		case qtype == typeA && name == "ns2.example.test":
			records = []dnsTestRecord{{typeA, []byte{203, 0, 113, 2}}}
		}
		return [][]byte{dnsTestResponse(t, q, dnsTestFlags, records...)}
	})
	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "udp", stub.addr)
		},
	}
}

func TestFindNameservers(t *testing.T) {
	asked := make(chan string, 100)
	servers, err := findNameservers(propContext(t, 10*time.Second), resolverStub(t, 0, asked),
		"_acme-challenge.on.example.test")
	if err != nil {
		t.Fatalf("findNameservers: %v", err)
	}
	got := map[string][]string{}
	for _, s := range servers {
		got[s.name] = s.addrs
	}
	if len(got) != 2 ||
		!slices.Equal(got["ns1.example.test."], []string{"203.0.113.1:53"}) ||
		!slices.Equal(got["ns2.example.test."], []string{"203.0.113.2:53"}) {
		t.Errorf("servers = %v", got)
	}
	var names []string
	for len(asked) > 0 {
		names = append(names, <-asked)
	}
	names = slices.Compact(names)
	want := []string{"_acme-challenge.on.example.test", "on.example.test", "example.test"}
	if !slices.Equal(names, want) {
		t.Errorf("walked %q, want %q", names, want)
	}
}

func TestFindNameserversNone(t *testing.T) {
	_, err := findNameservers(propContext(t, 10*time.Second), resolverStub(t, 0, nil), "host.example.invalid")
	if err == nil || !strings.Contains(err.Error(), "no nameservers found") {
		t.Fatalf("err = %v", err)
	}
}

// A failing lookup must not make the walk fall through to a parent zone.
func TestFindNameserversLookupFails(t *testing.T) {
	asked := make(chan string, 100)
	_, err := findNameservers(propContext(t, 10*time.Second), resolverStub(t, 2, asked),
		"_acme-challenge.on.example.test")
	if err == nil || !strings.Contains(err.Error(), "look up nameservers of _acme-challenge.on.example.test") {
		t.Fatalf("err = %v", err)
	}
	for len(asked) > 0 {
		if name := <-asked; name != "_acme-challenge.on.example.test" {
			t.Errorf("walked on to %q", name)
		}
	}
}

func TestWaitPropagationUsesResolver(t *testing.T) {
	asked := make(chan string, 1000)
	ctx := propContext(t, 100*time.Millisecond)
	// The resolver fails, so no nameserver is ever queried; the error shows
	// that discovery went through it.
	err := WaitPropagation(ctx, propName, propValue,
		PropagationOptions{Interval: time.Hour, Resolver: resolverStub(t, 2, asked)})
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "look up nameservers") {
		t.Fatalf("err = %v", err)
	}
	if len(asked) == 0 {
		t.Error("the injected resolver was not asked")
	}
}
