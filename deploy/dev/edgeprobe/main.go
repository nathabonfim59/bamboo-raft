// Command edgeprobe is the load and datagram client of the Phase 3 end-to-end
// script (deploy/dev/e2e-p3.sh). It has three modes, each a first argument.
//
// conns opens -n separate TCP connections to the edge, keeps them all open,
// sends one request on each and then reads every answer:
//
//	edgeprobe conns -connect 127.0.0.1:8443 -host sub-8000.on.example.test:8443 \
//	  -ca ca.pem [-request-file F] [-cookie-file F] -n 200 [-timeout 60s]
//
// The request target gets the query member i=0, i=1 and so on, and the answer
// to it must be 200 with the body "i=<i> peers=<n>\n": a server that answers
// nobody before all n requests are there proves that they overlap.
//
// fetch reads one large response as a stream and prints its size, SHA-256 and
// speed; nothing of it is stored:
//
//	edgeprobe fetch -connect A -host H -ca F [-request-file F] [-cookie-file F] [-timeout 10m]
//
// udp sends one random datagram and waits for it to come back behind -prefix:
//
//	edgeprobe udp -connect 203.0.113.7:30020 -prefix echo: [-timeout 5s]
//
// The request target (a path and query that can hold a token) and the cookie
// are read from files, never from the command line, and are never printed.
//
// Exit status: 0 on success, 3 when udp got no answer in time, 1 otherwise.
package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// maxAnswer bounds the body of one conns answer.
	maxAnswer = 4096
	// maxConns bounds -n.
	maxConns = 4096

	exitOK       = 0
	exitFailed   = 1
	exitNoAnswer = 3
)

// errNoAnswer reports that a datagram did not come back.
var errNoAnswer = errors.New("no datagram came back")

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

// config is one probe's settings.
type config struct {
	connect     string // host:port dialed
	host        string // name in Host, SNI and certificate verification
	caFile      string
	requestFile string
	cookieFile  string
	n           int
	prefix      string
	timeout     time.Duration
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	const usage = "edgeprobe: the first argument is conns, fetch or udp"
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return exitFailed
	}
	var c config
	fs := flag.NewFlagSet("edgeprobe "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.connect, "connect", "", "host:port to dial (required)")
	probe := map[string]func(context.Context, config, io.Writer) error{
		"conns": conns, "fetch": fetch, "udp": udp,
	}[args[0]]
	switch args[0] {
	case "conns", "fetch":
		fs.StringVar(&c.host, "host", "", "host name of the request and the certificate, with :port if the URL has one (required)")
		fs.StringVar(&c.caFile, "ca", "", "PEM file of the roots that verify the server (required)")
		fs.StringVar(&c.requestFile, "request-file", "", "file holding the request target (default /)")
		fs.StringVar(&c.cookieFile, "cookie-file", "", "file holding a Cookie header value (optional)")
		if args[0] == "conns" {
			fs.IntVar(&c.n, "n", 200, "connections to hold open at the same time")
			fs.DurationVar(&c.timeout, "timeout", time.Minute, "limit for the whole run")
		} else {
			fs.DurationVar(&c.timeout, "timeout", 10*time.Minute, "limit for the whole run")
		}
	case "udp":
		fs.StringVar(&c.prefix, "prefix", "", "what the server puts before the datagram it sends back")
		fs.DurationVar(&c.timeout, "timeout", 5*time.Second, "how long to wait for the datagram")
	default:
		fmt.Fprintln(stderr, usage)
		return exitFailed
	}
	if err := fs.Parse(args[1:]); err != nil {
		return exitFailed
	}
	switch {
	case c.connect == "":
		fmt.Fprintln(stderr, "edgeprobe: -connect is required")
		return exitFailed
	case args[0] != "udp" && (c.host == "" || c.caFile == ""):
		fmt.Fprintln(stderr, "edgeprobe: -host and -ca are required")
		return exitFailed
	case args[0] == "conns" && (c.n < 1 || c.n > maxConns):
		fmt.Fprintf(stderr, "edgeprobe: -n must be 1 to %d\n", maxConns)
		return exitFailed
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	err := probe(ctx, c, stdout)
	if err == nil {
		return exitOK
	}
	fmt.Fprintf(stderr, "edgeprobe: %v\n", err)
	if errors.Is(err, errNoAnswer) {
		return exitNoAnswer
	}
	return exitFailed
}

// target is what the HTTP modes send and how they connect.
type target struct {
	config
	path   string
	cookie string
	tls    *tls.Config
}

// newTarget reads c's files. Its errors never carry what they hold.
func newTarget(c config) (target, error) {
	t := target{config: c}
	var err error
	if t.path, err = readLine(c.requestFile); err != nil {
		return target{}, err
	}
	t.path = cmp.Or(t.path, "/")
	if t.cookie, err = readLine(c.cookieFile); err != nil {
		return target{}, err
	}
	pem, err := os.ReadFile(c.caFile)
	if err != nil {
		return target{}, fmt.Errorf("read -ca: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return target{}, errors.New("-ca holds no certificate")
	}
	name, _, err := net.SplitHostPort(c.host)
	if err != nil {
		name = c.host
	}
	// HTTP/1.1 only: one connection carries one request at a time.
	t.tls = &tls.Config{ServerName: name, RootCAs: roots, MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}}
	return t, nil
}

// readLine returns the first line of path, or nothing when path is empty.
func readLine(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read a request file: %w", err)
	}
	line, _, _ := strings.Cut(string(b), "\n")
	line = strings.TrimSpace(line)
	if strings.ContainsAny(line, "\r\x00") {
		return "", fmt.Errorf("%s holds a control character", path)
	}
	return line, nil
}

// dial opens one connection of its own, which ctx's deadline bounds.
func (t target) dial(ctx context.Context) (net.Conn, error) {
	d := tls.Dialer{NetDialer: &net.Dialer{}, Config: t.tls}
	conn, err := d.DialContext(ctx, "tcp", t.connect)
	if err != nil {
		return nil, fmt.Errorf("connect %s: %w", t.connect, err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// send writes one GET for path.
func (t target) send(conn net.Conn, path string) error {
	var req strings.Builder
	fmt.Fprintf(&req, "GET %s HTTP/1.1\r\nHost: %s\r\nAccept: */*\r\n", path, t.host)
	if t.cookie != "" {
		fmt.Fprintf(&req, "Cookie: %s\r\n", t.cookie)
	}
	req.WriteString("\r\n")
	if _, err := io.WriteString(conn, req.String()); err != nil {
		return fmt.Errorf("send the request: %w", err)
	}
	return nil
}

// receive reads an answer's header and wants a 200. The caller reads the body.
func receive(r *bufio.Reader) (*http.Response, error) {
	resp, err := http.ReadResponse(r, &http.Request{Method: http.MethodGet})
	if err != nil {
		return nil, fmt.Errorf("read the answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		// The body is not echoed: an error page can quote the request.
		resp.Body.Close()
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return resp, nil
}

// conns holds c.n connections open at the same time. No request is sent before
// the last connection is up, and no connection is closed before the last answer
// was read.
func conns(ctx context.Context, c config, stdout io.Writer) error {
	t, err := newTarget(c)
	if err != nil {
		return err
	}
	open := make([]net.Conn, c.n)
	defer func() {
		for _, conn := range open {
			if conn != nil {
				conn.Close()
			}
		}
	}()
	if err := forEach(c.n, func(i int) error {
		conn, err := t.dial(ctx)
		open[i] = conn
		return err
	}); err != nil {
		return fmt.Errorf("open: %w", err)
	}
	local := map[string]bool{}
	for _, conn := range open {
		local[conn.LocalAddr().String()] = true
	}
	if len(local) != c.n {
		return fmt.Errorf("%d connections have only %d local addresses", c.n, len(local))
	}
	fmt.Fprintf(stdout, "open=%d\n", len(local))
	sep := "?"
	if strings.Contains(t.path, "?") {
		sep = "&"
	}
	if err := forEach(c.n, func(i int) error {
		if err := t.send(open[i], fmt.Sprintf("%s%si=%d", t.path, sep, i)); err != nil {
			return err
		}
		resp, err := receive(bufio.NewReader(open[i]))
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
		if err != nil {
			return fmt.Errorf("read the body: %w", err)
		}
		if want := fmt.Sprintf("i=%d peers=%d\n", i, c.n); string(body) != want {
			return fmt.Errorf("the body is %.60q, want %q", body, want)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	fmt.Fprintf(stdout, "served=%d\n", c.n)
	return nil
}

// forEach runs f for 0 to n-1 at the same time and reports how many failed,
// with the first failure by number.
func forEach(n int, f func(i int) error) error {
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { errs[i] = f(i) })
	}
	wg.Wait()
	failed := 0
	var first error
	for i, err := range errs {
		if err == nil {
			continue
		}
		if failed++; first == nil {
			first = fmt.Errorf("connection %d: %w", i, err)
		}
	}
	if first != nil {
		return fmt.Errorf("%d of %d connections failed; %w", failed, n, first)
	}
	return nil
}

// fetch streams one response through a hash.
func fetch(ctx context.Context, c config, stdout io.Writer) error {
	t, err := newTarget(c)
	if err != nil {
		return err
	}
	conn, err := t.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := t.send(conn, t.path); err != nil {
		return err
	}
	resp, err := receive(bufio.NewReaderSize(conn, 1<<16))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	hash := sha256.New()
	start := time.Now()
	n, err := io.CopyBuffer(hash, resp.Body, make([]byte, 1<<20))
	if err != nil {
		return fmt.Errorf("the body ended after %d bytes: %w", n, err)
	}
	seconds := max(time.Since(start).Seconds(), 1e-6)
	fmt.Fprintf(stdout, "bytes=%d sha256=%s mb_per_s=%.1f\n", n, hex.EncodeToString(hash.Sum(nil)), float64(n)/1e6/seconds)
	return nil
}

// udp sends one datagram. Only an answer holding the prefix and the same
// random bytes counts; a refusal by the host is no answer.
func udp(ctx context.Context, c config, stdout io.Writer) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "udp", c.connect)
	if err != nil {
		return fmt.Errorf("connect %s: %w", c.connect, err)
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	payload := []byte(rand.Text())
	if _, err := conn.Write(payload); err != nil {
		return fmt.Errorf("send: %w", err)
	}
	buf := make([]byte, 2048)
	n, err := conn.Read(buf)
	if err != nil {
		if netErr, ok := errors.AsType[net.Error](err); (ok && netErr.Timeout()) || errors.Is(err, syscall.ECONNREFUSED) ||
			errors.Is(err, syscall.EHOSTUNREACH) {
			return fmt.Errorf("%w: %w", errNoAnswer, err)
		}
		return fmt.Errorf("receive: %w", err)
	}
	if want := append([]byte(c.prefix), payload...); !bytes.Equal(buf[:n], want) {
		return fmt.Errorf("the datagram is %.60q, want %q", buf[:n], want)
	}
	fmt.Fprintf(stdout, "echoed=%d\n", n)
	return nil
}
