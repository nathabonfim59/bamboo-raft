package guest

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/desktopview"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The desktop and browser units and their noVNC endpoints, as the image
// ships them (images/mkosi.extra): the units are installed but not enabled
// (the agent starts them on demand) and noVNC listens on guest loopback only.
const (
	defaultDesktopUnitFile = "/usr/lib/systemd/system/bbraft-desktop.service"
	defaultDesktopAddr     = "127.0.0.1:6080"
	// desktopPort is the guest-loopback noVNC port reported to the node for
	// the full desktop.
	desktopPort = 6080

	defaultBrowserUnitFile = "/usr/lib/systemd/system/bbraft-browser.service"
	defaultBrowserAddr     = "127.0.0.1:6081"
	// browserPort is the guest-loopback noVNC port of the browser view.
	browserPort = 6081
	// defaultBrowserProfileFile is where the agent (root) writes the browser
	// view's profile directory, raw and alone, for the launcher script to
	// read verbatim (an empty file means the default profile). /run is
	// tmpfs: a boot starts without it, like the unit starts stopped.
	defaultBrowserProfileFile = "/run/bbraft-browser/profile"

	// desktopProbeTimeout bounds the noVNC dial: a refused connect means
	// the desktop is still coming up.
	desktopProbeTimeout = 200 * time.Millisecond
	// desktopCmdTimeout bounds each systemctl invocation, so one call
	// returns in about a second even when systemd is stuck.
	desktopCmdTimeout = time.Second
)

// viewTarget is one screen EnsureDesktop can start: its unit, its noVNC
// probe address and port, and the texts that differ between the two.
type viewTarget struct {
	unitFile  string
	addr      string
	port      uint32
	noUnit    string
	failedMsg string
}

// EnsureDesktop starts the screen req.View names if it is not running and
// reports whether its noVNC already answers on guest loopback (guest.proto:
// EnsureDesktop, the guest half of nodev1.Node.EnsureDesktop). View and
// profile directory are checked with desktopview first (INVALID_ARGUMENT);
// UNSPECIFIED is DESKTOP.
//
// DESKTOP is the full desktop (bbraft-desktop.service, port 6080). BROWSER is
// the browser-only view (bbraft-browser.service, port 6081: Chromium alone,
// no clipboard). Both can run at once. An image without the view's unit file
// is UNIMPLEMENTED.
//
// The probe runs first so calls on a started view stay cheap; a refused dial
// with an active or activating unit means the services are still coming up,
// and anything else gets a --no-block start, which also re-arms a unit that
// reads failed. Calls serialize on s.desktopMu so racing callers cannot
// double-start a unit.
//
// The browser view's profile directory (empty means the image's default,
// ~/.config/bbraft-browser) reaches the launcher through the root-written
// file /run/bbraft-browser/profile: the raw path and nothing else (never an
// environment file: a path with a newline must stay one literal name). The
// file also records the profile the view runs on. A request with a profile different from that file
// restarts the browser view on the new profile (the reply is ready=false
// with a message saying so); the same profile is a no-op. An empty request
// and the default's explicit path count as different profiles. The unit
// creates the directory as the sandbox user; one the user cannot write fails
// the unit, and the next call reports the failure in the message.
func (s *Service) EnsureDesktop(ctx context.Context, req *guestv1.EnsureDesktopRequest) (*nodev1.Desktop, error) {
	if err := desktopview.Validate(req.GetView(), req.GetChromeProfileDir()); err != nil {
		return nil, err
	}
	s.desktopMu.Lock()
	defer s.desktopMu.Unlock()
	if desktopview.Normalize(req.GetView()) == nodev1.DesktopView_DESKTOP_VIEW_BROWSER {
		return s.ensureBrowser(ctx, req.GetChromeProfileDir())
	}
	return s.ensureView(ctx, viewTarget{
		unitFile:  s.desktopUnitFile,
		addr:      s.desktopAddr,
		port:      desktopPort,
		noUnit:    "this image has no desktop",
		failedMsg: "starting (previous start failed)",
	})
}

// refreshBrowserViews records whether the image has the browser unit, which
// is what Ping reports as desktop_views.
func (s *Service) refreshBrowserViews() {
	_, err := os.Stat(s.browserUnitFile)
	s.browserViews.Store(err == nil)
}

// ensureBrowser is EnsureDesktop's BROWSER half; s.desktopMu is held.
func (s *Service) ensureBrowser(ctx context.Context, profile string) (*nodev1.Desktop, error) {
	t := viewTarget{
		unitFile:  s.browserUnitFile,
		addr:      s.browserAddr,
		port:      browserPort,
		noUnit:    "this image has no browser view",
		failedMsg: "starting (previous start failed; see the journal of bbraft-browser.service)",
	}
	if _, err := os.Stat(t.unitFile); err != nil {
		return nil, status.Error(codes.Unimplemented, t.noUnit)
	}
	// The file holds the raw path and nothing else; the script reads it
	// verbatim, so no byte of the path is ever parsed as syntax.
	want := []byte(profile)
	have, err := os.ReadFile(s.browserProfileFile)
	missing := errors.Is(err, fs.ErrNotExist)
	if err != nil && !missing {
		return nil, status.Errorf(codes.Unavailable, "read the browser view's profile file: %v", err)
	}
	if !missing && bytes.Equal(have, want) {
		return s.ensureView(ctx, t)
	}
	if err := writeBrowserProfileFile(s.browserProfileFile, want); err != nil {
		return nil, status.Errorf(codes.Unavailable, "write the browser view's profile file: %v", err)
	}
	if missing {
		// Nothing ran on a profile yet: an ordinary start reads the file.
		return s.ensureView(ctx, t)
	}
	// The view runs, or ran, on another profile: restart it on the new one.
	// restart starts a stopped or failed unit too.
	unit := filepath.Base(t.unitFile)
	if _, _, err := s.systemctl(ctx, "restart", "--no-block", unit); err != nil {
		return nil, status.Errorf(codes.Unavailable, "systemctl restart %s: %v", unit, err)
	}
	return &nodev1.Desktop{Message: "restarting the browser view on the new profile directory"}, nil
}

// ensureView probes t's noVNC and, when it does not answer, makes sure t's
// unit is starting; s.desktopMu is held.
func (s *Service) ensureView(ctx context.Context, t viewTarget) (*nodev1.Desktop, error) {
	if _, err := os.Stat(t.unitFile); err != nil {
		return nil, status.Error(codes.Unimplemented, t.noUnit)
	}
	pctx, cancel := context.WithTimeout(ctx, desktopProbeTimeout)
	conn, err := s.dialContext(pctx, "tcp", t.addr)
	cancel()
	if err == nil {
		conn.Close()
		return &nodev1.Desktop{Ready: true, Port: t.port}, nil
	}

	unit := filepath.Base(t.unitFile)
	out, code, err := s.systemctl(ctx, "is-active", unit)
	state := strings.TrimSpace(out)
	if code < 0 || (state == "" && err != nil) {
		// code -1: the command never ran (spawn failure, context done);
		// a nonzero exit without a state is as broken.
		return nil, status.Errorf(codes.Unavailable, "systemctl is-active %s: %v", unit, err)
	}
	if state != "active" && state != "activating" {
		if _, _, err := s.systemctl(ctx, "start", "--no-block", unit); err != nil {
			return nil, status.Errorf(codes.Unavailable, "systemctl start %s: %v", unit, err)
		}
	}
	msg := "starting"
	if state == "failed" {
		msg = t.failedMsg
	}
	return &nodev1.Desktop{Message: msg}, nil
}

// writeBrowserProfileFile replaces path with data (mode 0644) through a temp
// file and a rename, creating its directory (root-owned 0755), so the
// launcher never reads half a file.
func writeBrowserProfileFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// systemctl runs `systemctl args...` bounded to desktopCmdTimeout.
func (s *Service) systemctl(ctx context.Context, args ...string) (string, int, error) {
	cctx, cancel := context.WithTimeout(ctx, desktopCmdTimeout)
	defer cancel()
	return s.runSystemctl(cctx, args...)
}

// execSystemctl is the production runSystemctl: it invokes `systemctl
// args...` and reports the trimmed stdout, the exit code and the failure.
// err is nil only on exit 0; a nonzero exit is an error carrying the
// command's trimmed stderr (the exit error itself when stderr is empty),
// and a command that never produced an exit status reports code -1 with
// the run or context error.
func execSystemctl(ctx context.Context, args ...string) (string, int, error) {
	cmd := exec.CommandContext(ctx, "systemctl", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	out := strings.TrimSpace(stdout.String())
	if err == nil {
		return out, 0, nil
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return out, exitErr.ExitCode(), errors.New(msg)
		}
		return out, exitErr.ExitCode(), err
	}
	return out, -1, err
}
