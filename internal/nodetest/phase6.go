package nodetest

// Phase 6 cases: EnsureDesktop's view and chrome_profile_dir (node.proto:
// EnsureDesktop, InfoResponse.desktop_views).
//
// The DesktopView group runs when Info reports desktop; its rows need
// InfoResponse.desktop_views and skip, naming the field, when it is false.
// The old-node row runs only when Options.Phase6.OldDesktopViews says the
// implementation is a node that predates the field (nodefake's
// OldDesktopViews option), and then Info must report desktop_views=false.

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Phase6 selects Phase 6 rows that no Info capability can select.
type Phase6 struct {
	// OldDesktopViews says the node under test predates
	// EnsureDesktopRequest.view (InfoResponse.desktop_views=false by design),
	// and runs the row that checks it serves the DESKTOP port for every
	// request. Never set it for an implementation that honours views.
	OldDesktopViews bool
}

const (
	viewDesktop = nodev1.DesktopView_DESKTOP_VIEW_DESKTOP
	viewBrowser = nodev1.DesktopView_DESKTOP_VIEW_BROWSER
)

func (s *suite) runPhase6(t *testing.T) {
	info, err := s.c.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if !info.Desktop {
		if s.opts.Phase6.OldDesktopViews {
			t.Run("DesktopView", func(t *testing.T) {
				t.Fatalf("nodetest: Phase6.OldDesktopViews is set, but Info does not report desktop")
			})
		}
		return
	}
	if s.opts.Phase3.DesktopTimeout <= 0 {
		s.opts.Phase3.DesktopTimeout = 3 * time.Minute
	}
	t.Run("Phase6", func(t *testing.T) {
		t.Run("DesktopView", func(t *testing.T) { s.testDesktopView(t, info) })
	})
}

// needViews skips the row when the node does not report desktop_views.
func needViews(t *testing.T, info *nodev1.InfoResponse) {
	t.Helper()
	if !info.DesktopViews {
		t.Skip("nodetest: InfoResponse.desktop_views is false")
	}
}

// ensureReady calls EnsureDesktop until the view is ready and returns its
// port. The first call of a fresh view may report ready=false.
func (s *suite) ensureReady(t *testing.T, id string, view nodev1.DesktopView, profile string) uint32 {
	t.Helper()
	ctx := s.ctx(t)
	deadline := time.Now().Add(s.opts.Phase3.DesktopTimeout)
	for {
		d, err := s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: id, View: view, ChromeProfileDir: profile})
		if err != nil {
			t.Fatalf("EnsureDesktop(%s): %v", view, err)
		}
		if d.Ready {
			if d.Port == 0 || d.Port > 65535 {
				t.Fatalf("EnsureDesktop(%s) ready with port %d", view, d.Port)
			}
			return d.Port
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not ready after %v: %q", view, s.opts.Phase3.DesktopTimeout, d.Message)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// probeHTTP checks that the guest-loopback port answers HTTP, when the node
// has port streams.
func (s *suite) probeHTTP(t *testing.T, info *nodev1.InfoResponse, id string, port uint32) {
	t.Helper()
	if !info.PortStreams {
		return
	}
	ctx := s.ctx(t)
	st, err := OpenPort(ctx, s.c, id, port, true)
	if err != nil {
		t.Fatalf("OpenPort to %d: %v", port, err)
	}
	defer st.CloseSend()
	if err := SendPortData(st, []byte("GET / HTTP/1.0\r\nHost: localhost\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	var got []byte
	for len(got) < len("HTTP/1.") {
		f, err := st.Recv()
		if err != nil {
			t.Fatalf("port %d answered %q, then %v", port, got, err)
		}
		got = append(got, f.GetData()...)
	}
	if !bytes.HasPrefix(got, []byte("HTTP/1.")) {
		t.Errorf("port %d answered %q, want an HTTP response", port, got)
	}
}

func (s *suite) testDesktopView(t *testing.T, info *nodev1.InfoResponse) {
	t.Run("BothViews", func(t *testing.T) {
		needViews(t, info)
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		desk := s.ensureReady(t, id, viewDesktop, "")
		brow := s.ensureReady(t, id, viewBrowser, "/home/user/.config/chrome-browser")
		if desk == brow {
			t.Fatalf("DESKTOP and BROWSER share port %d, want two ports", desk)
		}
		// Both at once, each idempotent; UNSPECIFIED is DESKTOP.
		for range 2 {
			if got := s.ensureReady(t, id, viewDesktop, ""); got != desk {
				t.Errorf("repeated DESKTOP: port %d, want %d", got, desk)
			}
			if got := s.ensureReady(t, id, nodev1.DesktopView_DESKTOP_VIEW_UNSPECIFIED, ""); got != desk {
				t.Errorf("UNSPECIFIED: port %d, want DESKTOP's %d", got, desk)
			}
			if got := s.ensureReady(t, id, viewBrowser, "/home/user/.config/chrome-browser"); got != brow {
				t.Errorf("repeated BROWSER: port %d, want %d", got, brow)
			}
		}
		s.probeHTTP(t, info, id, desk)
		s.probeHTTP(t, info, id, brow)
	})

	t.Run("BrowserDefaultProfile", func(t *testing.T) {
		needViews(t, info)
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		s.ensureReady(t, id, viewBrowser, "")
	})

	t.Run("BadProfileDir", func(t *testing.T) {
		needViews(t, info)
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		ctx := s.ctx(t)
		bad := map[string]string{
			"relative":        "profile",
			"dot relative":    "./profile",
			"too long":        "/" + strings.Repeat("a", 4096),
			"dot segment":     "/home/./user/p",
			"dotdot segment":  "/home/user/../p",
			"trailing slash":  "/home/user/p/",
			"double slash":    "/home//user/p",
			"newline":         "/home/user/p\nA=b",
			"tab":             "/home/user/p\tq",
			"DEL":             "/home/user/p\x7fq",
			"under /bin":      "/bin/p",
			"under /boot":     "/boot/p",
			"under /dev":      "/dev/p",
			"under /etc":      "/etc/p",
			"under /lib":      "/lib/p",
			"under /proc":     "/proc/p",
			"under /run":      "/run/p",
			"under /sbin":     "/sbin/p",
			"under /sys":      "/sys/p",
			"under /usr":      "/usr/p",
			"the /etc itself": "/etc",
		}
		for name, dir := range bad {
			t.Run(name, func(t *testing.T) {
				_, err := s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: id, View: viewBrowser, ChromeProfileDir: dir})
				wantCode(t, err, codes.InvalidArgument)
			})
		}
	})

	t.Run("ProfileDirNeedsBrowser", func(t *testing.T) {
		needViews(t, info)
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		ctx := s.ctx(t)
		for _, v := range []nodev1.DesktopView{viewDesktop, nodev1.DesktopView_DESKTOP_VIEW_UNSPECIFIED} {
			_, err := s.c.EnsureDesktop(ctx, &nodev1.EnsureDesktopRequest{SandboxId: id, View: v, ChromeProfileDir: "/home/user/p"})
			wantCode(t, err, codes.InvalidArgument)
		}
	})

	t.Run("UnknownView", func(t *testing.T) {
		needViews(t, info)
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		_, err := s.c.EnsureDesktop(s.ctx(t), &nodev1.EnsureDesktopRequest{SandboxId: id, View: nodev1.DesktopView(99)})
		wantCode(t, err, codes.InvalidArgument)
	})

	t.Run("BrowserUnknownSandbox", func(t *testing.T) {
		needViews(t, info)
		_, err := s.c.EnsureDesktop(s.ctx(t), &nodev1.EnsureDesktopRequest{SandboxId: ids.Sandbox(), View: viewBrowser})
		wantCode(t, err, codes.NotFound)
	})

	t.Run("OldNode", func(t *testing.T) {
		if !s.opts.Phase6.OldDesktopViews {
			t.Skip("nodetest: Phase6.OldDesktopViews is not set (the node honours desktop_views)")
		}
		if info.DesktopViews {
			t.Fatalf("Phase6.OldDesktopViews is set, but InfoResponse.desktop_views is true")
		}
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		desk := s.ensureReady(t, id, viewDesktop, "")
		// View and profile are ignored: BROWSER gets DESKTOP's port, and a bad
		// profile directory is not refused.
		if got := s.ensureReady(t, id, viewBrowser, "relative/profile"); got != desk {
			t.Errorf("old node: BROWSER port %d, want DESKTOP's %d", got, desk)
		}
	})
}
