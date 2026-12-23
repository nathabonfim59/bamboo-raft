// Command wsprobe is the WebSocket client of the Phase 3 end-to-end script
// (deploy/dev/e2e-p3.sh): it opens one WebSocket through the edge, the way a
// browser does, and optionally waits for a message or for the first bytes.
//
//	wsprobe -connect 127.0.0.1:8443 -host sub-5173.on.example.test -ca ca.pem \
//	  -request-file path -cookie-file cookie -origin https://sub-5173.on.example.test:8443 \
//	  -subprotocol vite-hmr [-ready-file F] [-types update,full-reload] [-timeout 10s]
//
// The request target (a path and query that can hold a token) and the cookie
// are read from files, never from the command line, and are never printed:
// the output is one line per event, "101 PROTOCOL" once the server switched
// protocols and "saw TYPE" for each JSON text message, TYPE being its "type"
// member and nothing else of it.
//
// With -ready-file the file is created once the connection is up, and the
// -timeout counts from then, so a script can change something and expect the
// message within the timeout. Without -types and -banner the probe only checks
// the upgrade.
//
// With -banner the first bytes the server sends, in binary messages, must be
// exactly that text, such as the version line a VNC server opens with; the
// probe then prints "banner" and the text.
//
// Exit status: 0 when the upgrade worked and, with -types, a message of one of
// those types arrived or, with -banner, those bytes did; 3 when they did not
// arrive in time; 1 for anything else, including an upgrade the server refused
// and other first bytes.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
)

const (
	// handshakeGUID is the constant of RFC 6455 section 1.3.
	handshakeGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	// maxMessage bounds one message, so a bad server cannot use up memory.
	maxMessage = 1 << 20
	// dialTimeout bounds the connection and the handshake.
	dialTimeout = 15 * time.Second

	exitOK      = 0
	exitFailed  = 1
	exitTimeout = 3
)

// WebSocket opcodes of RFC 6455 section 5.2.
const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

// errTimeout is the end of the wait for a message.
var errTimeout = errors.New("no matching message in time")

// config is one probe's settings.
type config struct {
	connect     string // host:port dialed
	host        string // name in Host, SNI and certificate verification
	caFile      string
	requestFile string
	cookieFile  string
	origin      string
	subprotocol string
	readyFile   string
	types       []string
	banner      string
	timeout     time.Duration
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	var c config
	var types string
	fs := flag.NewFlagSet("wsprobe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.connect, "connect", "", "host:port to dial (required)")
	fs.StringVar(&c.host, "host", "", "host name of the request, of the TLS handshake and of the certificate, with :port if the URL has one (required)")
	fs.StringVar(&c.caFile, "ca", "", "PEM file of the roots that verify the server (required)")
	fs.StringVar(&c.requestFile, "request-file", "", "file holding the request target, such as /?token=x (default /)")
	fs.StringVar(&c.cookieFile, "cookie-file", "", "file holding a Cookie header value (optional)")
	fs.StringVar(&c.origin, "origin", "", "Origin header (optional)")
	fs.StringVar(&c.subprotocol, "subprotocol", "", "Sec-WebSocket-Protocol to ask for (optional)")
	fs.StringVar(&c.readyFile, "ready-file", "", "file created once connected (optional)")
	fs.StringVar(&types, "types", "", "comma-separated message types to wait for (optional)")
	fs.StringVar(&c.banner, "banner", "", "exact first bytes to wait for in binary messages (optional, not with -types)")
	fs.DurationVar(&c.timeout, "timeout", 10*time.Second, "how long to wait for a message or the banner once connected")
	if err := fs.Parse(args); err != nil {
		return exitFailed
	}
	if c.connect == "" || c.host == "" || c.caFile == "" {
		fmt.Fprintln(stderr, "wsprobe: -connect, -host and -ca are required")
		return exitFailed
	}
	for t := range strings.SplitSeq(types, ",") {
		if t = strings.TrimSpace(t); t != "" {
			c.types = append(c.types, t)
		}
	}
	if c.banner != "" && len(c.types) > 0 {
		fmt.Fprintln(stderr, "wsprobe: -banner and -types exclude each other")
		return exitFailed
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := probe(ctx, c, stdout)
	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, errTimeout):
		fmt.Fprintf(stderr, "wsprobe: %v\n", err)
		return exitTimeout
	default:
		fmt.Fprintf(stderr, "wsprobe: %v\n", err)
		return exitFailed
	}
}

// probe opens the connection, reports the upgrade and waits for a message of
// one of c.types. Its errors never carry the request target or the cookie.
func probe(ctx context.Context, c config, stdout io.Writer) error {
	target, err := readSecretFile(c.requestFile, "/")
	if err != nil {
		return err
	}
	cookie, err := readSecretFile(c.cookieFile, "")
	if err != nil {
		return err
	}
	pem, err := os.ReadFile(c.caFile)
	if err != nil {
		return fmt.Errorf("read -ca: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return errors.New("-ca holds no certificate")
	}
	serverName, _, splitErr := net.SplitHostPort(c.host)
	if splitErr != nil {
		serverName = c.host
	}

	dialCtx, cancelDial := context.WithTimeout(ctx, dialTimeout)
	defer cancelDial()
	dialer := tls.Dialer{
		NetDialer: &net.Dialer{},
		Config:    &tls.Config{ServerName: serverName, RootCAs: roots, MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}},
	}
	conn, err := dialer.DialContext(dialCtx, "tcp", c.connect)
	if err != nil {
		return fmt.Errorf("connect %s: %w", c.connect, err)
	}
	defer conn.Close()
	// Unblocks a read or write when ctx ends.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	reader := bufio.NewReader(conn)
	if err := conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		return err
	}
	if err := handshake(conn, reader, c, target, cookie); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "101 %s\n", cmpOr(c.subprotocol, "-"))
	if c.readyFile != "" {
		if err := os.WriteFile(c.readyFile, []byte("ready\n"), 0o600); err != nil {
			return fmt.Errorf("write -ready-file: %w", err)
		}
	}
	if c.banner != "" {
		return awaitBanner(conn, reader, c, stdout)
	}
	if len(c.types) == 0 {
		return nil
	}
	return awaitMessage(conn, reader, c, stdout)
}

// cmpOr returns a unless it is empty.
func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// readSecretFile returns the trimmed first line of path, or def when path is
// empty. The error names the flag's file but not what it holds.
func readSecretFile(path, def string) (string, error) {
	if path == "" {
		return def, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, errors.Unwrap(err))
	}
	line, _, _ := strings.Cut(string(b), "\n")
	line = strings.TrimSpace(line)
	if line == "" {
		return def, nil
	}
	if strings.ContainsAny(line, "\r\n\x00") {
		return "", fmt.Errorf("%s holds a control character", path)
	}
	return line, nil
}

// handshake sends the upgrade request and checks the 101 answer.
func handshake(conn net.Conn, reader *bufio.Reader, c config, target, cookie string) error {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return fmt.Errorf("random key: %w", err)
	}
	key := base64.StdEncoding.EncodeToString(nonce)
	var req strings.Builder
	fmt.Fprintf(&req, "GET %s HTTP/1.1\r\nHost: %s\r\n", target, c.host)
	req.WriteString("Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n")
	fmt.Fprintf(&req, "Sec-WebSocket-Key: %s\r\n", key)
	if c.subprotocol != "" {
		fmt.Fprintf(&req, "Sec-WebSocket-Protocol: %s\r\n", c.subprotocol)
	}
	if c.origin != "" {
		fmt.Fprintf(&req, "Origin: %s\r\n", c.origin)
	}
	if cookie != "" {
		fmt.Fprintf(&req, "Cookie: %s\r\n", cookie)
	}
	req.WriteString("\r\n")
	if _, err := io.WriteString(conn, req.String()); err != nil {
		return fmt.Errorf("send the upgrade request: %w", err)
	}
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		return fmt.Errorf("read the upgrade answer: %w", err)
	}
	// Whatever it says is not echoed: a refusal page can quote the request.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return fmt.Errorf("the server refused the upgrade: HTTP %d", resp.StatusCode)
	}
	sum := sha1.Sum([]byte(key + handshakeGUID))
	if resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		return errors.New("the server's Sec-WebSocket-Accept is wrong")
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != c.subprotocol {
		return fmt.Errorf("the server chose subprotocol %q, want %q", got, c.subprotocol)
	}
	return nil
}

// awaitMessage reads messages until one has a type of c.types or the timeout
// ends. It answers pings and prints only the types it sees.
func awaitMessage(conn net.Conn, reader *bufio.Reader, c config, stdout io.Writer) error {
	if err := conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return err
	}
	var text []byte
	for {
		f, err := readFrame(reader)
		if err != nil {
			return readError(err)
		}
		switch f.opcode {
		case opPing:
			if err := writeFrame(conn, opPong, f.payload); err != nil {
				return fmt.Errorf("answer a ping: %w", err)
			}
		case opClose:
			return errors.New("the server closed the connection")
		case opText, opContinuation:
			if f.opcode == opText {
				text = text[:0]
			}
			text = append(text, f.payload...)
			if len(text) > maxMessage {
				return errors.New("a message is too large")
			}
			if !f.fin {
				continue
			}
			var m struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(text, &m) != nil || m.Type == "" {
				continue
			}
			fmt.Fprintf(stdout, "saw %s\n", sanitize(m.Type))
			if slices.Contains(c.types, m.Type) {
				_ = writeFrame(conn, opClose, []byte{0x03, 0xe8})
				return nil
			}
		}
	}
}

// readError turns the end of the wait into errTimeout.
func readError(err error) error {
	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
		return errTimeout
	}
	return fmt.Errorf("read a frame: %w", err)
}

// awaitBanner reads binary messages until they hold as many bytes as c.banner
// and compares those. The bytes may come in any number of frames.
func awaitBanner(conn net.Conn, reader *bufio.Reader, c config, stdout io.Writer) error {
	if err := conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return err
	}
	var got []byte
	for len(got) < len(c.banner) {
		f, err := readFrame(reader)
		if err != nil {
			return readError(err)
		}
		switch f.opcode {
		case opPing:
			if err := writeFrame(conn, opPong, f.payload); err != nil {
				return fmt.Errorf("answer a ping: %w", err)
			}
		case opClose:
			return errors.New("the server closed the connection")
		case opBinary, opContinuation:
			got = append(got, f.payload...)
		default:
			return fmt.Errorf("a frame with opcode %d before the banner", f.opcode)
		}
	}
	got = got[:len(c.banner)]
	if string(got) != c.banner {
		return fmt.Errorf("the first bytes are %q, want %q", got, c.banner)
	}
	fmt.Fprintf(stdout, "banner %q\n", got)
	_ = writeFrame(conn, opClose, []byte{0x03, 0xe8})
	return nil
}

// sanitize keeps a message type short and printable.
func sanitize(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r > 0x7e {
			return '?'
		}
		return r
	}, s)
	return s[:min(len(s), 40)]
}

// frame is one WebSocket frame.
type frame struct {
	fin     bool
	opcode  byte
	payload []byte
}

// readFrame reads one server frame (never masked).
func readFrame(r *bufio.Reader) (frame, error) {
	var head [2]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return frame{}, err
	}
	f := frame{fin: head[0]&0x80 != 0, opcode: head[0] & 0x0f}
	if head[0]&0x70 != 0 {
		return frame{}, errors.New("reserved bits set")
	}
	if head[1]&0x80 != 0 {
		return frame{}, errors.New("the server masked a frame")
	}
	size := uint64(head[1] & 0x7f)
	switch size {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return frame{}, err
		}
		size = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return frame{}, err
		}
		size = binary.BigEndian.Uint64(b[:])
	}
	if size > maxMessage {
		return frame{}, errors.New("a frame is too large")
	}
	f.payload = make([]byte, size)
	if _, err := io.ReadFull(r, f.payload); err != nil {
		return frame{}, err
	}
	return f, nil
}

// writeFrame sends one final, masked client frame of at most 125 bytes.
func writeFrame(w io.Writer, opcode byte, payload []byte) error {
	if len(payload) > 125 {
		return errors.New("control payload too large")
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	out := make([]byte, 0, 6+len(payload))
	out = append(out, 0x80|opcode, 0x80|byte(len(payload)))
	out = append(out, mask[:]...)
	for i, b := range payload {
		out = append(out, b^mask[i%4])
	}
	_, err := w.Write(out)
	return err
}
