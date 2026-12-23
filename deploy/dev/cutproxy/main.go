// Command cutproxy is a cuttable TCP pass-through for the end-to-end scripts
// (deploy/dev/e2e-p2b.sh). It forwards every connection on -listen to
// -upstream byte for byte, so TLS passes through untouched, and lets the
// script partition the link without killing either end:
//
//   - POST /cut stops forwarding in both directions. Open connections stay
//     open (no FIN, no RST): each side sees only silence, so its keepalive
//     must notice. A connection accepted during the cut is held and not
//     dialed upstream until the restore.
//   - POST /restore forwards again; bytes held during the cut flow on, as
//     TCP retransmission would deliver them after a partition heals. A side
//     that gave up meanwhile has closed its socket, and that pair ends.
//   - GET /status reports {"state":"open"|"cut","active":N,"accepted":N,"cuts":N}.
//
// The control API listens on the unix socket -control only (mode 0600; the
// caller keeps it in a 0700 directory). SIGTERM or SIGINT closes the
// listener and every connection and exits 0. Nothing it forwards is ever
// logged.
package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"
)

// dialTimeout bounds the upstream dial of one connection.
const dialTimeout = 10 * time.Second

func main() {
	listen := flag.String("listen", "127.0.0.1:0", "TCP address to accept on")
	upstream := flag.String("upstream", "", "TCP address to forward to")
	control := flag.String("control", "", "unix socket path of the control API")
	addrFile := flag.String("addr-file", "", "file to write the bound listen address to (optional)")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if *upstream == "" || *control == "" {
		fmt.Fprintln(os.Stderr, "cutproxy: -upstream and -control are required")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := run(ctx, log, *listen, *upstream, *control, *addrFile); err != nil {
		log.Error("cutproxy failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, log *slog.Logger, listen, upstream, control, addrFile string) error {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return fmt.Errorf("cutproxy: listen %s: %w", listen, err)
	}
	defer ln.Close()
	cl, err := listenControl(control)
	if err != nil {
		return err
	}
	defer cl.Close()
	if addrFile != "" {
		if err := writeAtomic(addrFile, ln.Addr().String()+"\n"); err != nil {
			return err
		}
	}
	p := newProxy(upstream, log)
	srv := &http.Server{Handler: p.controlMux(), ReadHeaderTimeout: 5 * time.Second}
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := srv.Serve(cl); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("control server stopped", "err", err)
		}
	})
	log.Info("cutproxy listening", "listen", ln.Addr().String(), "upstream", upstream)
	context.AfterFunc(ctx, func() { ln.Close() })
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			return fmt.Errorf("cutproxy: accept: %w", err)
		}
		wg.Go(func() { p.handle(ctx, c) })
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	p.closeAll()
	wg.Wait()
	log.Info("cutproxy stopped")
	return nil
}

// listenControl binds the control socket and makes it 0600.
func listenControl(path string) (net.Listener, error) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("cutproxy: remove stale control socket: %w", err)
	}
	cl, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("cutproxy: control listen: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		cl.Close()
		return nil, fmt.Errorf("cutproxy: control socket mode: %w", err)
	}
	return cl, nil
}

func writeAtomic(path, content string) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".cutproxy-addr-*")
	if err != nil {
		return fmt.Errorf("cutproxy: addr file: %w", err)
	}
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return fmt.Errorf("cutproxy: addr file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return fmt.Errorf("cutproxy: addr file: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		os.Remove(tmp.Name())
		return fmt.Errorf("cutproxy: addr file: %w", err)
	}
	return nil
}

// proxy holds the forwarding gate and the open connection pairs.
type proxy struct {
	upstream string
	log      *slog.Logger

	mu       sync.Mutex
	open     chan struct{} // closed while forwarding; a fresh channel while cut
	cut      bool
	pairs    map[*pair]struct{}
	accepted int
	cuts     int
}

// pair is one accepted connection and, once dialed, its upstream connection.
type pair struct {
	mu       sync.Mutex
	down, up net.Conn
	closed   bool
}

// setUp records the upstream connection. It reports false (and closes up)
// when the pair was closed meanwhile.
func (pr *pair) setUp(up net.Conn) bool {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if pr.closed {
		up.Close()
		return false
	}
	pr.up = up
	return true
}

func (pr *pair) close() {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if pr.closed {
		return
	}
	pr.closed = true
	pr.down.Close()
	if pr.up != nil {
		pr.up.Close()
	}
}

func newProxy(upstream string, log *slog.Logger) *proxy {
	open := make(chan struct{})
	close(open)
	return &proxy{upstream: upstream, log: log, open: open, pairs: map[*pair]struct{}{}}
}

// status is the control API's view of the proxy.
type status struct {
	State    string `json:"state"`
	Active   int    `json:"active"`
	Accepted int    `json:"accepted"`
	Cuts     int    `json:"cuts"`
}

func (p *proxy) status() status {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := status{State: "open", Active: len(p.pairs), Accepted: p.accepted, Cuts: p.cuts}
	if p.cut {
		st.State = "cut"
	}
	return st
}

func (p *proxy) setCut(cut bool) {
	p.mu.Lock()
	switch {
	case cut && !p.cut:
		p.open = make(chan struct{})
		p.cut = true
		p.cuts++
	case !cut && p.cut:
		close(p.open)
		p.cut = false
	}
	p.mu.Unlock()
	p.log.Info("link state", "state", p.status().State)
}

// wait blocks while the link is cut. It reports false once ctx is done.
func (p *proxy) wait(ctx context.Context) bool {
	p.mu.Lock()
	open := p.open
	p.mu.Unlock()
	select {
	case <-open:
		return true
	case <-ctx.Done():
		return false
	}
}

func (p *proxy) controlMux() *http.ServeMux {
	mux := http.NewServeMux()
	reply := func(w http.ResponseWriter) {
		body, err := json.Marshal(p.status())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(append(body, '\n'))
	}
	mux.HandleFunc("POST /cut", func(w http.ResponseWriter, _ *http.Request) { p.setCut(true); reply(w) })
	mux.HandleFunc("POST /restore", func(w http.ResponseWriter, _ *http.Request) { p.setCut(false); reply(w) })
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) { reply(w) })
	return mux
}

// handle forwards one accepted connection until either side ends or ctx is
// done. While the link is cut it neither dials nor forwards.
func (p *proxy) handle(ctx context.Context, down net.Conn) {
	pr := &pair{down: down}
	p.mu.Lock()
	p.accepted++
	p.pairs[pr] = struct{}{}
	p.mu.Unlock()
	defer func() {
		pr.close()
		p.mu.Lock()
		delete(p.pairs, pr)
		p.mu.Unlock()
	}()
	if !p.wait(ctx) {
		return
	}
	d := net.Dialer{Timeout: dialTimeout}
	up, err := d.DialContext(ctx, "tcp", p.upstream)
	if err != nil {
		p.log.Warn("upstream dial failed", "err", err)
		return
	}
	if !pr.setUp(up) {
		return
	}
	var wg sync.WaitGroup
	wg.Go(func() { p.pump(ctx, up, down); pr.close() })
	wg.Go(func() { p.pump(ctx, down, up); pr.close() })
	wg.Wait()
}

// pump copies src to dst, holding each chunk read while the link is cut.
func (p *proxy) pump(ctx context.Context, dst io.Writer, src io.Reader) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if !p.wait(ctx) {
				return
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// closeAll ends every open pair (shutdown).
func (p *proxy) closeAll() {
	p.mu.Lock()
	prs := slices.Collect(maps.Keys(p.pairs))
	p.mu.Unlock()
	for _, pr := range prs {
		pr.close()
	}
}
