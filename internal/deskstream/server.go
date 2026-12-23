package deskstream

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// Port is the streamer's guest-loopback port, next to the desktop's
	// noVNC (6080) and the browser view's (6081).
	Port = 6082
	// DefaultAddr is where the streamer listens: guest loopback only.
	DefaultAddr = "127.0.0.1:6082"
	// StreamPath is the WebSocket.
	StreamPath = "/__bbraft/stream"
	// HealthPath is the JSON health document.
	HealthPath = "/__bbraft/stream/health"

	// notSentLowat bounds the unsent data the kernel keeps for a viewer's
	// socket (TCP_NOTSENT_LOWAT), so a full path shows up as the viewer's
	// own queue in the streamer, where the backlog rule sees it.
	notSentLowat = 16 << 10
	// inputDialTimeout bounds the X connection's setup.
	inputDialTimeout = 2 * time.Second
	// maxInputErrorLogs bounds the injection errors one viewer logs.
	maxInputErrorLogs = 5
)

// InputConn is the display connection input goes through.
type InputConn interface {
	Injector
	Dead() bool
	Close() error
}

// Options configures a Server.
type Options struct {
	// Display is the X display, such as ":0".
	Display string
	// FFmpeg is the ffmpeg binary; empty is "ffmpeg" on PATH.
	FFmpeg string
	Log    *slog.Logger
	// Caps defaults to CapsFor(runtime.NumCPU()).
	Caps Caps
	// Clock, Source and DialInput replace the wall clock, ffmpeg and the
	// X connection in tests.
	Clock     Clock
	Source    Source
	DialInput func(ctx context.Context) (InputConn, error)
	// Grace defaults to DefaultGrace.
	Grace time.Duration
}

// Server is the streamer's HTTP side.
type Server struct {
	log   *slog.Logger
	clock Clock
	hub   *Hub
	dial  func(ctx context.Context) (InputConn, error)

	mu     sync.Mutex
	input  InputConn
	width  int
	height int
}

// New returns a Server. Nothing starts until a viewer comes.
func New(opts Options) *Server {
	log := opts.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if opts.Caps == (Caps{}) {
		opts.Caps = CapsFor(runtime.NumCPU())
	}
	if opts.Clock == nil {
		opts.Clock = realClock{}
	}
	if opts.Display == "" {
		opts.Display = ":0"
	}
	if opts.Source == nil {
		opts.Source = &FFmpeg{Path: opts.FFmpeg, Display: opts.Display, Log: log}
	}
	s := &Server{log: log, clock: opts.Clock, dial: opts.DialInput}
	if s.dial == nil {
		display := opts.Display
		s.dial = func(ctx context.Context) (InputConn, error) { return dialX(ctx, display, log) }
	}
	s.hub = NewHub(HubConfig{
		Source: opts.Source, Clock: opts.Clock, Caps: opts.Caps, Size: s.screen,
		Grace: opts.Grace, Log: log,
	})
	return s
}

// Hub is the server's hub.
func (s *Server) Hub() *Hub { return s.hub }

// screen is the display size from the last X connection.
func (s *Server) screen() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.width, s.height
}

// inputConn returns a live display connection, dialing a new one when there
// is none or the last one failed (the desktop restarted).
func (s *Server) inputConn(ctx context.Context) (InputConn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.input != nil && !s.input.Dead() {
		return s.input, nil
	}
	if s.input != nil {
		_ = s.input.Close()
		s.input = nil
	}
	ctx, cancel := context.WithTimeout(ctx, inputDialTimeout)
	defer cancel()
	c, err := s.dial(ctx)
	if err != nil {
		return nil, err
	}
	s.input = c
	s.width, s.height = c.Screen()
	return c, nil
}

// Handler serves the two paths and nothing else.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+StreamPath, s.serveStream)
	mux.HandleFunc("GET "+HealthPath, s.serveHealth)
	return mux
}

// Listen listens on addr, which must be a loopback IP address and port.
func Listen(addr string) (net.Listener, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("deskstream: listen address %q: %w", addr, err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return nil, fmt.Errorf("deskstream: listen address %q is not a loopback IP address", addr)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("deskstream: %w", err)
	}
	return ln, nil
}

// Serve serves on ln until ctx ends, then closes every viewer and stops the
// encoder.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelWarn),
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
	s.hub.Close()
	s.mu.Lock()
	if s.input != nil {
		_ = s.input.Close()
	}
	s.mu.Unlock()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

func (s *Server) serveHealth(w http.ResponseWriter, _ *http.Request) {
	b, err := json.Marshal(s.hub.Health())
	if err != nil {
		http.Error(w, "health", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(b)
}

// parseFPS reads the fps query: absent is 0 (the cap), otherwise a positive
// integer that the caps lower if needed.
func parseFPS(r *http.Request) (int, error) {
	q := r.URL.Query()["fps"]
	if len(q) == 0 {
		return 0, nil
	}
	if len(q) > 1 {
		return 0, errors.New("fps given more than once")
	}
	n, err := strconv.Atoi(q[0])
	if err != nil || n < 1 {
		return 0, errors.New("fps must be a positive integer")
	}
	return n, nil
}

func (s *Server) serveStream(w http.ResponseWriter, r *http.Request) {
	if err := checkUpgrade(r); err != nil {
		http.Error(w, "websocket upgrade required", http.StatusBadRequest)
		return
	}
	fpsQ, err := parseFPS(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.hub.reserve(); err != nil {
		http.Error(w, "too many viewers", http.StatusServiceUnavailable)
		return
	}
	if _, err := s.inputConn(r.Context()); err != nil {
		s.hub.unreserve()
		s.log.Warn("display not ready", "err", err)
		http.Error(w, "the desktop is not ready", http.StatusServiceUnavailable)
		return
	}
	ws, err := upgrade(w, r)
	if err != nil {
		s.hub.unreserve()
		return
	}
	unsent := tuneSocket(ws.conn, s.log)
	v := newViewer(s.hub, ws, s.hub.caps.ClampFPS(fpsQ), unsent)
	if err := s.hub.join(v); err != nil {
		ws.closeWith(CloseGoingAway, "the streamer is stopping")
		return
	}
	go v.writeLoop()
	code, reason := s.readLoop(v, ws, liveInput{s})
	v.close(code, reason)
	s.hub.leave(v)
}

// readLoop reads the viewer's messages until it closes or breaks a rule; it
// returns the close code to send.
func (s *Server) readLoop(v *viewer, ws *wsConn, inj Injector) (int, string) {
	rl := newRateLimiter(s.clock)
	in := newInputState(inj)
	defer in.release()
	logged := 0
	for {
		msg, err := ws.readText(MaxMessage, rl.take)
		if err == nil {
			var m *inMsg
			if m, err = parseMessage(msg); err == nil {
				err = s.handle(v, in, m)
			}
		}
		if err == nil {
			continue
		}
		if ce, ok := errors.AsType[*closeError](err); ok {
			return ce.Code, ce.Reason
		}
		if errors.Is(err, errPeerClosed) {
			return CloseNormal, ""
		}
		if errors.Is(err, errX) {
			// The display went away (the desktop restarts): input is lost
			// until the next connection, the stream goes on.
			if logged < maxInputErrorLogs {
				s.log.Warn("input not applied", "err", err)
				logged++
			}
			continue
		}
		return CloseGoingAway, "read failed"
	}
}

// handle applies one checked message.
func (s *Server) handle(v *viewer, in *inputState, m *inMsg) error {
	switch m.T {
	case "ack":
		return v.ack(*m.Seq)
	case "keyframe":
		s.hub.RequestKeyframe()
		return nil
	case "ping":
		b, _ := json.Marshal(pongMsg{T: "pong", ID: *m.ID})
		v.queueText(b, false)
		return nil
	}
	return in.apply(m)
}

// liveInput is the server's current display connection: a viewer's input
// goes on through a new one after the desktop restarted.
type liveInput struct{ s *Server }

func (l liveInput) conn() (InputConn, error) {
	c, err := l.s.inputConn(context.Background())
	if err != nil && !errors.Is(err, errX) {
		err = fmt.Errorf("%w: %w", errX, err)
	}
	return c, err
}

func (l liveInput) Screen() (int, int) { return l.s.screen() }

func (l liveInput) Move(x, y int) error {
	c, err := l.conn()
	if err != nil {
		return err
	}
	return c.Move(x, y)
}

func (l liveInput) Button(b int, down bool) error {
	c, err := l.conn()
	if err != nil {
		return err
	}
	return c.Button(b, down)
}

func (l liveInput) Key(sym uint32, down bool) error {
	c, err := l.conn()
	if err != nil {
		return err
	}
	return c.Key(sym, down)
}

// tuneSocket sets TCP_NOTSENT_LOWAT on the viewer's socket and returns a
// reader of its unsent bytes (SIOCOUTQNSD), or nil when the connection is
// not a socket.
func tuneSocket(c net.Conn, log *slog.Logger) func() int64 {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return nil
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return nil
	}
	var serr error
	_ = raw.Control(func(fd uintptr) {
		serr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, notSentLowat)
	})
	if serr != nil {
		log.Warn("TCP_NOTSENT_LOWAT not set", "err", serr)
	}
	return func() int64 {
		var n int
		var ierr error
		if err := raw.Control(func(fd uintptr) { n, ierr = unix.IoctlGetInt(int(fd), unix.SIOCOUTQNSD) }); err != nil || ierr != nil {
			return 0
		}
		return int64(n)
	}
}

// Run listens on addr (loopback only) and serves until ctx ends.
func Run(ctx context.Context, addr string, opts Options) error {
	ln, err := Listen(addr)
	if err != nil {
		return err
	}
	s := New(opts)
	if opts.Log != nil {
		opts.Log.Info("desktop stream listening", "addr", ln.Addr().String(), "caps_fps", s.hub.caps.FPS, "caps_kbps", s.hub.caps.Kbps)
	}
	return s.Serve(ctx, ln)
}
