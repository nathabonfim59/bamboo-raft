package guest

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// maxGuestCalls is how many guest calls the agent has in flight at once.
	maxGuestCalls = 64
	// guestCallTimeout is how long the agent waits for a result. It is longer
	// than the node's own 30 s so the node's answer normally arrives first.
	guestCallTimeout = 35 * time.Second
	// socketReadTimeout bounds how long a local tool may take to send a
	// request, so a stalled one cannot hold a call slot for good.
	socketReadTimeout = 30 * time.Second
)

// ServeSocket serves guest calls on a unix socket at path until ctx is done,
// speaking the protocol of package guestcall. It creates the parent directory
// if needed, replaces a socket left behind by an earlier agent (and refuses to
// replace anything that is not a socket), lets every user in the VM connect,
// and removes the socket before returning. It returns nil once ctx is done.
func (s *Service) ServeSocket(ctx context.Context, path string) error {
	ln, err := listenSocket(path)
	if err != nil {
		return fmt.Errorf("guest: call socket: %w", err)
	}
	// Closing a unix listener also removes its socket file.
	defer ln.Close()
	srv := s.newSocketHandler().httpServer(ctx)
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	if err := srv.Serve(ln); ctx.Err() == nil {
		srv.Close()
		return fmt.Errorf("guest: serve call socket: %w", err)
	}
	return nil
}

// listenSocket creates the socket at path, open to every user.
func listenSocket(path string) (net.Listener, error) {
	dir := filepath.Dir(path)
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		// The umask must not keep the sandbox user from reaching the socket.
		if err := os.Chmod(dir, 0o755); err != nil {
			return nil, err
		}
	}
	switch info, err := os.Lstat(path); {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, err
	case info.Mode().Type() != fs.ModeSocket:
		return nil, fmt.Errorf("%s exists and is not a socket", path)
	default:
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o666); err != nil {
		ln.Close()
		return nil, err
	}
	return ln, nil
}

// socketHandler turns each HTTP request on the guest-call socket into one
// guest call, except the local routes (guestcall.LocalPrefix), which it
// answers itself.
type socketHandler struct {
	calls   *guestCalls
	log     *slog.Logger
	timeout time.Duration
	slots   chan struct{} // one token per call in flight

	// localUIDs may call the local routes: root and the sandbox user.
	localUIDs []int
	// desktop starts the full desktop (Service.EnsureDesktop); a seam for
	// tests.
	desktop func(context.Context) (*nodev1.Desktop, error)
}

// localDesktopTimeout bounds POST /local/desktop; EnsureDesktop itself takes
// about a second at most.
const localDesktopTimeout = 10 * time.Second

// newSocketHandler returns the handler with the standard limits.
func (s *Service) newSocketHandler() *socketHandler {
	return &socketHandler{
		calls:     &s.calls,
		log:       s.log,
		timeout:   guestCallTimeout,
		slots:     make(chan struct{}, maxGuestCalls),
		localUIDs: []int{0, s.uid},
		desktop: func(ctx context.Context) (*nodev1.Desktop, error) {
			return s.EnsureDesktop(ctx, &guestv1.EnsureDesktopRequest{View: nodev1.DesktopView_DESKTOP_VIEW_DESKTOP})
		},
	}
}

// httpServer is the HTTP server of the socket: it records each connection's
// peer credentials for the local routes.
func (h *socketHandler) httpServer(ctx context.Context) *http.Server {
	return &http.Server{
		Handler:     h,
		ReadTimeout: socketReadTimeout,
		BaseContext: func(net.Listener) context.Context { return ctx },
		ConnContext: withPeerUID,
		ErrorLog:    slog.NewLogLogger(h.log.Handler(), slog.LevelDebug),
	}
}

// peerUIDKey is the context key of the uid of the process at the other end
// of a socket connection, as the kernel recorded it at connect (SO_PEERCRED).
type peerUIDKey struct{}

// withPeerUID adds the peer's uid to a unix connection's context. Without it
// (another kind of connection, or the lookup failed) the local routes refuse.
func withPeerUID(ctx context.Context, c net.Conn) context.Context {
	uc, ok := c.(*net.UnixConn)
	if !ok {
		return ctx
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return ctx
	}
	var cred *syscall.Ucred
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil || credErr != nil || cred == nil {
		return ctx
	}
	return context.WithValue(ctx, peerUIDKey{}, int(cred.Uid))
}

// isLocalPath reports whether a request path is a local route. The path is
// cleaned first, so no spelling of a local path reaches the node.
func isLocalPath(p string) bool {
	c := path.Clean("/" + p)
	return c == strings.TrimSuffix(guestcall.LocalPrefix, "/") || strings.HasPrefix(c, guestcall.LocalPrefix)
}

// serveLocal answers a local route; it never makes a guest call.
func (h *socketHandler) serveLocal(w http.ResponseWriter, r *http.Request) int {
	// Drain first, bounded: a client still sending could miss the answer.
	_, _ = io.Copy(io.Discard, http.MaxBytesReader(w, r.Body, guestcall.MaxBody))
	uid, ok := r.Context().Value(peerUIDKey{}).(int)
	if !ok || !slices.Contains(h.localUIDs, uid) {
		return writeLocalFailure(w, codes.PermissionDenied, "local routes are for root and the sandbox user only")
	}
	switch path.Clean("/" + r.URL.Path) {
	case guestcall.LocalDesktopPath:
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			return writeFailureName(w, http.StatusMethodNotAllowed, guestcall.LocalCodeName(codes.InvalidArgument), "use POST")
		}
		ctx, cancel := context.WithTimeout(r.Context(), localDesktopTimeout)
		defer cancel()
		d, err := h.desktop(ctx)
		if err != nil {
			st := status.Convert(err)
			code := st.Code()
			if code != codes.Unimplemented && code != codes.InvalidArgument {
				code = codes.Unavailable
			}
			return writeLocalFailure(w, code, st.Message())
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.MarshalWrite(w, guestcall.Desktop{Ready: d.GetReady(), Message: d.GetMessage()})
		return http.StatusOK
	}
	return writeLocalFailure(w, codes.NotFound, "no such local route")
}

// ServeHTTP implements http.Handler. Bodies are never logged, and neither is
// the query.
func (h *socketHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status := h.serve(w, r)
	h.log.Debug("guest call",
		"method", r.Method,
		"path", r.URL.EscapedPath(),
		"status", status,
		"duration", time.Since(start),
	)
}

// serve answers one request and returns the status it wrote.
func (h *socketHandler) serve(w http.ResponseWriter, r *http.Request) int {
	// Local routes are answered here and never forwarded to the node.
	if isLocalPath(r.URL.Path) {
		return h.serveLocal(w, r)
	}
	body := http.MaxBytesReader(w, r.Body, guestcall.MaxBody)
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		// Drain first: a client still sending its body could miss the answer.
		_, _ = io.Copy(io.Discard, body)
		return writeFailure(w, codes.ResourceExhausted, "too many guest calls in flight")
	}
	data, err := io.ReadAll(body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return writeFailureStatus(w, http.StatusRequestEntityTooLarge,
				codes.InvalidArgument, "request body is over 1 MiB")
		}
		return writeFailure(w, codes.InvalidArgument, "could not read the request body")
	}
	// The path travels in a protobuf string: invalid UTF-8 (which a raw query
	// can carry) would fail to encode and take the whole stream down.
	path := r.URL.RequestURI()
	if !strings.HasPrefix(path, "/") || !utf8.ValidString(path) {
		return writeFailure(w, codes.InvalidArgument, "request path must be a UTF-8 path starting with /")
	}
	res := h.calls.do(r.Context(), h.timeout, r.Method, path, data)
	if code := codes.Code(res.GetCode()); code != codes.OK {
		return writeFailure(w, code, res.GetMessage())
	}
	status := int(res.GetStatus())
	if status < 100 || status > 599 {
		return writeFailure(w, codes.Internal, "the result has no valid HTTP status")
	}
	if ct := res.GetContentType(); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header()["Content-Type"] = nil // pass the answer on unchanged: no sniffing
	}
	w.WriteHeader(status)
	// A write error means the local tool went away; there is no one to tell.
	_, _ = w.Write(res.GetBody())
	return status
}

// writeFailure answers with a failure the agent made itself.
func writeFailure(w http.ResponseWriter, code codes.Code, message string) int {
	return writeFailureStatus(w, guestcall.StatusFor(code), code, message)
}

// writeLocalFailure answers a local route with a failure: its codes are
// guestcall's local ones, which a guest call never answers with.
func writeLocalFailure(w http.ResponseWriter, code codes.Code, message string) int {
	return writeFailureName(w, guestcall.LocalStatusFor(code), guestcall.LocalCodeName(code), message)
}

// writeFailureStatus is writeFailure with an explicit HTTP status.
func writeFailureStatus(w http.ResponseWriter, status int, code codes.Code, message string) int {
	return writeFailureName(w, status, guestcall.CodeName(code), message)
}

// writeFailureName writes a failure the agent made itself, with the code's
// header name.
func writeFailureName(w http.ResponseWriter, status int, name, message string) int {
	w.Header().Set(guestcall.CodeHeader, name)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, guestcall.Failure{Code: name, Message: message})
	return status
}
