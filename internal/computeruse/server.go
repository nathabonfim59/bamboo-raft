package computeruse

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

const (
	// DefaultDisplay is the desktop's display.
	DefaultDisplay = ":0"
	// DefaultCDPAddr is where Chromium's debugging port listens.
	DefaultCDPAddr = "127.0.0.1:9222"
	// DefaultXSocketDir holds the X server sockets (X0 for :0).
	DefaultXSocketDir = "/tmp/.X11-unix"
	// desktopDisplay is the display the guest agent's desktop unit serves:
	// only it can be started on demand.
	desktopDisplay = ":0"
	// defaultDesktopWait bounds the wait for a desktop started on demand.
	defaultDesktopWait = 30 * time.Second
	// chromiumProfile is the browser tools' Chromium profile, under the
	// user's home: logins the agent makes persist with the sandbox.
	chromiumProfile = ".config/bbraft-computer"
)

// Config configures a Server. Zero fields take the defaults.
type Config struct {
	// Display is the X display, ":N" (a local display only). Default ":0".
	Display string
	// Home is the user's home: the children's working directory and the
	// place of the browser tools' Chromium profile. Required.
	Home string
	// Path is the search path for the desktop tools (ffmpeg, xdotool,
	// wmctrl, xclip, chromium) and launch_app. Default: $PATH.
	Path string
	// Env is the environment of every child; DISPLAY is set from Display.
	// Default: the server's own environment.
	Env []string
	// GuestSocket is the guest agent's unix socket, used to start the
	// desktop on demand. Empty: never start it.
	GuestSocket string
	// XSocketDir holds the X sockets. Default /tmp/.X11-unix.
	XSocketDir string
	// CDPAddr is Chromium's debugging address; its host must be 127.0.0.1
	// or ::1. Default 127.0.0.1:9222.
	CDPAddr string
	// ProcDir is the proc filesystem, for list_apps and kill_app.
	// Default /proc.
	ProcDir string
	// DesktopWait bounds the wait for a desktop started on demand.
	// Default 30 s.
	DesktopWait time.Duration
	// BrowserWait bounds the wait for a Chromium the server starts.
	// Default 20 s.
	BrowserWait time.Duration
	// Version is reported in serverInfo.
	Version string
	// Log gets diagnostics; never typed text, clipboard or page content.
	Log *slog.Logger
}

// Server is the computer-use MCP server.
type Server struct {
	cfg     Config
	display string // ":N"
	xsocket string // the display's X socket
	env     []string
	version string
	log     *slog.Logger
	uid     int

	// toolMu runs one tool at a time: input on one display must not
	// interleave.
	toolMu sync.Mutex
	// chromiumAt is when the server last started Chromium (guarded by
	// toolMu): a Chromium still coming up is not started twice.
	chromiumAt time.Time
}

var displayRe = regexp.MustCompile(`^:([0-9]{1,4})(\.[0-9]{1,2})?$`)

// New checks cfg and returns a server.
func New(cfg Config) (*Server, error) {
	cfg.Display = cmp.Or(cfg.Display, DefaultDisplay)
	m := displayRe.FindStringSubmatch(cfg.Display)
	if m == nil {
		return nil, fmt.Errorf("computer: DISPLAY %q is not a local display (:N)", truncate(cfg.Display, 32))
	}
	if cfg.Home == "" || !filepath.IsAbs(cfg.Home) {
		return nil, errors.New("computer: the home directory must be an absolute path")
	}
	cfg.XSocketDir = cmp.Or(cfg.XSocketDir, DefaultXSocketDir)
	cfg.CDPAddr = cmp.Or(cfg.CDPAddr, DefaultCDPAddr)
	if err := checkLoopbackAddr(cfg.CDPAddr); err != nil {
		return nil, fmt.Errorf("computer: CDP address: %w", err)
	}
	cfg.ProcDir = cmp.Or(cfg.ProcDir, "/proc")
	if cfg.DesktopWait <= 0 {
		cfg.DesktopWait = defaultDesktopWait
	}
	if cfg.BrowserWait <= 0 {
		cfg.BrowserWait = 20 * time.Second
	}
	if cfg.Path == "" {
		cfg.Path = os.Getenv("PATH")
	}
	if cfg.Env == nil {
		cfg.Env = os.Environ()
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	display := ":" + m[1]
	env := slices.DeleteFunc(slices.Clone(cfg.Env), func(kv string) bool { return strings.HasPrefix(kv, "DISPLAY=") })
	env = append(env, "DISPLAY="+display)
	return &Server{
		cfg:     cfg,
		display: display,
		xsocket: filepath.Join(cfg.XSocketDir, "X"+m[1]),
		env:     env,
		version: cmp.Or(cfg.Version, "dev"),
		log:     cfg.Log,
		uid:     os.Getuid(),
	}, nil
}

// checkLoopbackAddr accepts host:port with host 127.0.0.1 or ::1.
func checkLoopbackAddr(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if !isLoopbackHost(host) {
		return fmt.Errorf("%s is not 127.0.0.1 or ::1", host)
	}
	if port == "" {
		return errors.New("no port")
	}
	return nil
}

// isLoopbackHost reports whether host is the IP literal 127.0.0.1 or ::1
// (no name: a name could resolve elsewhere).
func isLoopbackHost(host string) bool {
	ip := net.ParseIP(host)
	return ip != nil && (ip.Equal(net.IPv4(127, 0, 0, 1)) || ip.Equal(net.IPv6loopback))
}

// xLive reports whether the display's X server accepts connections.
func (s *Server) xLive() bool {
	c, err := net.DialTimeout("unix", s.xsocket, 500*time.Millisecond)
	if err != nil {
		return false
	}
	c.Close()
	return true
}

// ensureDisplay returns once the display accepts connections. When it does
// not and it is the desktop's display, it asks the guest agent to start the
// desktop and waits, bounded by cfg.DesktopWait.
func (s *Server) ensureDisplay(ctx context.Context) error {
	if s.xLive() {
		return nil
	}
	if s.display != desktopDisplay || s.cfg.GuestSocket == "" {
		return fmt.Errorf("display %s is not running", s.display)
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.DesktopWait)
	defer cancel()
	var asked time.Time
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		// Ask again every 5 s: a start also re-arms a unit that failed.
		if time.Since(asked) >= 5*time.Second {
			asked = time.Now()
			if err := s.askDesktop(ctx); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			if s.xLive() {
				return nil
			}
			return fmt.Errorf("the desktop did not come up in %s", s.cfg.DesktopWait)
		case <-tick.C:
		}
		if s.xLive() {
			return nil
		}
	}
}

// askDesktop sends POST /local/desktop (guestcall.LocalDesktopPath) to the guest agent. Only a refusal
// that a retry cannot fix is an error.
func (s *Server) askDesktop(ctx context.Context) error {
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, guestcall.BaseURL+guestcall.LocalDesktopPath, nil)
	if err != nil {
		return err
	}
	client := guestcall.NewClient(s.cfg.GuestSocket)
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil // the caller's wait reports it
		}
		return fmt.Errorf("the guest agent cannot start the desktop: %w", errors.Unwrap(err))
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	switch {
	case resp.StatusCode == http.StatusOK:
		return nil
	case resp.StatusCode == http.StatusNotImplemented:
		return errors.New("this image has no desktop")
	case resp.StatusCode == http.StatusForbidden:
		return errors.New("the guest agent refuses to start the desktop for this user")
	case resp.StatusCode >= 500:
		return nil // transient: the wait goes on and asks again
	}
	return fmt.Errorf("the guest agent answered %d: %s", resp.StatusCode, truncate(strings.TrimSpace(string(body)), 200))
}
