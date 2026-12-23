// EnsureDesktop (desktop.go): the guest half of the platform's desktop
// route — a loopback probe, then `systemctl is-active`/`start --no-block`
// on the image's desktop unit. The runner and the probe address are
// scripted per service; no systemd runs here.

package guest_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/testport"
)

// desktopSystemctl is a scripted systemctl runner: calls records every
// argument vector, is-active reports state (exit 0 for active/activating,
// 3 otherwise, like systemd) or stateErr, and start reports startErr.
// block makes every call wait on its context instead of answering.
// afterStart replaces state once a start is recorded, the way systemd
// reports "activating" after `start --no-block`.
type desktopSystemctl struct {
	mu         sync.Mutex
	calls      [][]string
	state      string
	afterStart string
	stateErr   error
	startErr   error
	block      bool
}

func (r *desktopSystemctl) run(ctx context.Context, args ...string) (string, int, error) {
	r.mu.Lock()
	r.calls = append(r.calls, slices.Clone(args))
	state, afterStart, stateErr, startErr, block := r.state, r.afterStart, r.stateErr, r.startErr, r.block
	if args[0] == "start" && afterStart != "" {
		r.state = afterStart
	}
	r.mu.Unlock()
	if block {
		<-ctx.Done()
		return "", -1, ctx.Err()
	}
	switch args[0] {
	case "is-active":
		if stateErr != nil {
			return "", -1, stateErr
		}
		code := 3
		if state == "active" || state == "activating" {
			code = 0
		}
		return state + "\n", code, nil
	default: // start --no-block <unit>
		if startErr != nil {
			return "", 1, startErr
		}
		return "", 0, nil
	}
}

// callsNow returns the recorded argument vectors so far.
func (r *desktopSystemctl) callsNow() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

// startCount returns how many `start` invocations were recorded.
func (r *desktopSystemctl) startCount() int {
	n := 0
	for _, c := range r.callsNow() {
		if c[0] == "start" {
			n++
		}
	}
	return n
}

// desktopUnit stages a desktop unit file in a temp dir; desktopAbsentUnit
// names one that does not exist.
func desktopUnit(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bbraft-desktop.service")
	if err := os.WriteFile(path, []byte("[Service]\nExecStart=/bin/true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// refusedAddr returns a loopback address that nothing listens on until t ends.
func refusedAddr(t *testing.T) string {
	t.Helper()
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(testport.Reserve(t, 1)[0]))
}

// TestEnsureDesktopNoUnit: without the desktop unit file the call is
// UNIMPLEMENTED and never probes or runs systemctl.
func TestEnsureDesktopNoUnit(t *testing.T) {
	r := &desktopSystemctl{}
	h := newHarness(t, nil)
	guest.SetDesktopUnitFile(h.svc, filepath.Join(t.TempDir(), "bbraft-desktop.service"))
	guest.SetDesktopProbeAddr(h.svc, refusedAddr(t))
	guest.SetDesktopSystemctl(h.svc, r.run)
	_, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{})
	wantCode(t, err, codes.Unimplemented)
	if n := len(r.callsNow()); n != 0 {
		t.Errorf("systemctl ran %d times on a desktop-less image, want 0", n)
	}
}

// TestEnsureDesktopListening: noVNC already answers, so the probe alone
// reports ready on 6080 and systemctl never runs.
func TestEnsureDesktopListening(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	r := &desktopSystemctl{}
	h := newHarness(t, nil)
	guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
	guest.SetDesktopProbeAddr(h.svc, ln.Addr().String())
	guest.SetDesktopSystemctl(h.svc, r.run)
	d, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{})
	if err != nil {
		t.Fatalf("EnsureDesktop: %v", err)
	}
	if !d.GetReady() || d.GetPort() != 6080 {
		t.Fatalf("listening desktop = %v, want ready on port 6080", d)
	}
	if n := len(r.callsNow()); n != 0 {
		t.Errorf("systemctl ran %d times with the desktop already listening, want 0", n)
	}
}

// TestEnsureDesktopUnitStates covers the is-active decisions: an inactive
// or failed unit gets `start --no-block` (a failed start is reported in
// the message), active and activating get none, and every answer is
// ready=false while the desktop comes up.
func TestEnsureDesktopUnitStates(t *testing.T) {
	for _, tc := range []struct {
		name      string
		state     string
		wantStart bool
		wantMsg   string // exact match when wantMsgContains is empty
		msgHas    string
	}{
		{name: "inactive starts", state: "inactive", wantStart: true, wantMsg: "starting"},
		{name: "activating waits", state: "activating", wantMsg: "starting"},
		{name: "active waits", state: "active", wantMsg: "starting"},
		{name: "failed restarts", state: "failed", wantStart: true, msgHas: "previous start failed"},
		{name: "unknown starts", state: "unknown", wantStart: true, wantMsg: "starting"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &desktopSystemctl{state: tc.state}
			h := newHarness(t, nil)
			guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
			guest.SetDesktopProbeAddr(h.svc, refusedAddr(t))
			guest.SetDesktopSystemctl(h.svc, r.run)
			d, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{})
			if err != nil {
				t.Fatalf("EnsureDesktop(%s): %v", tc.state, err)
			}
			if d.GetReady() || d.GetPort() != 0 {
				t.Errorf("EnsureDesktop(%s) = ready %v port %d, want not ready", tc.state, d.GetReady(), d.GetPort())
			}
			if tc.wantMsg != "" && d.GetMessage() != tc.wantMsg {
				t.Errorf("EnsureDesktop(%s) message = %q, want %q", tc.state, d.GetMessage(), tc.wantMsg)
			}
			if tc.msgHas != "" && !strings.Contains(d.GetMessage(), tc.msgHas) {
				t.Errorf("EnsureDesktop(%s) message = %q, want it to mention %q", tc.state, d.GetMessage(), tc.msgHas)
			}
			calls := r.callsNow()
			if len(calls) == 0 || !slices.Equal(calls[0], []string{"is-active", "bbraft-desktop.service"}) {
				t.Fatalf("systemctl calls = %v, want is-active first", calls)
			}
			if got := r.startCount(); (got == 1) != tc.wantStart {
				t.Errorf("EnsureDesktop(%s) ran start %d times, wantStart %v", tc.state, got, tc.wantStart)
			}
			if tc.wantStart && (len(calls) != 2 || !slices.Equal(calls[1], []string{"start", "--no-block", "bbraft-desktop.service"})) {
				t.Errorf("systemctl calls = %v, want is-active then start --no-block", calls)
			}
		})
	}
}

// TestEnsureDesktopSystemctlError: a runner failure is UNAVAILABLE with
// the command's trimmed stderr.
func TestEnsureDesktopSystemctlError(t *testing.T) {
	t.Run("is-active", func(t *testing.T) {
		r := &desktopSystemctl{stateErr: errors.New("Failed to connect to bus")}
		h := newHarness(t, nil)
		guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
		guest.SetDesktopProbeAddr(h.svc, refusedAddr(t))
		guest.SetDesktopSystemctl(h.svc, r.run)
		_, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{})
		wantCode(t, err, codes.Unavailable)
		if msg := status.Convert(err).Message(); !strings.Contains(msg, "Failed to connect to bus") {
			t.Errorf("error = %q, want the command's stderr", msg)
		}
	})
	t.Run("start", func(t *testing.T) {
		r := &desktopSystemctl{state: "inactive", startErr: errors.New("Job for bbraft-desktop.service failed")}
		h := newHarness(t, nil)
		guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
		guest.SetDesktopProbeAddr(h.svc, refusedAddr(t))
		guest.SetDesktopSystemctl(h.svc, r.run)
		_, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{})
		wantCode(t, err, codes.Unavailable)
		if msg := status.Convert(err).Message(); !strings.Contains(msg, "Job for bbraft-desktop.service failed") {
			t.Errorf("error = %q, want the command's stderr", msg)
		}
	})
}

// TestEnsureDesktopConcurrentStarts: serialized calls see the unit flip
// to activating after the first --no-block start, so concurrent calls of
// a stopped desktop start it exactly once.
func TestEnsureDesktopConcurrentStarts(t *testing.T) {
	r := &desktopSystemctl{state: "inactive", afterStart: "activating"}
	h := newHarness(t, nil)
	guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
	guest.SetDesktopProbeAddr(h.svc, refusedAddr(t))
	guest.SetDesktopSystemctl(h.svc, r.run)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			d, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{})
			if err != nil {
				t.Errorf("EnsureDesktop: %v", err)
				return
			}
			if d.GetReady() {
				t.Errorf("EnsureDesktop = ready %v, want starting", d.GetReady())
			}
		})
	}
	wg.Wait()
	if n := r.startCount(); n != 1 {
		t.Errorf("start --no-block ran %d times for concurrent calls, want 1", n)
	}
}

// TestEnsureDesktopBounded: a runner that only ends with its context is
// cut off by the per-command bound — the call reports UNAVAILABLE in
// about a second.
func TestEnsureDesktopBounded(t *testing.T) {
	r := &desktopSystemctl{block: true}
	h := newHarness(t, nil)
	guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
	guest.SetDesktopProbeAddr(h.svc, refusedAddr(t))
	guest.SetDesktopSystemctl(h.svc, r.run)
	start := time.Now()
	_, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{})
	wantCode(t, err, codes.Unavailable)
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("a ctx-only runner held the call for %v, want the ~1 s bound", d)
	}
}

// browserFixture stages a guest with the browser unit, a refused probe
// address, a profile file in a temp dir and the scripted systemctl.
type browserFixture struct {
	h       *harness
	r       *desktopSystemctl
	profile string
}

func newBrowserFixture(t *testing.T, state string) *browserFixture {
	t.Helper()
	r := &desktopSystemctl{state: state}
	h := newHarness(t, nil)
	unit := filepath.Join(t.TempDir(), "bbraft-browser.service")
	if err := os.WriteFile(unit, []byte("[Service]\nExecStart=/bin/true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f := &browserFixture{h: h, r: r, profile: filepath.Join(t.TempDir(), "run", "profile")}
	guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
	guest.SetBrowserUnitFile(h.svc, unit)
	guest.SetBrowserProbeAddr(h.svc, refusedAddr(t))
	guest.SetBrowserProfileFile(h.svc, f.profile)
	guest.SetDesktopSystemctl(h.svc, r.run)
	return f
}

func (f *browserFixture) ensure(t *testing.T, dir string) (*nodev1.Desktop, error) {
	t.Helper()
	return f.h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER, ChromeProfileDir: dir})
}

// restartCount returns how many `restart` invocations were recorded.
func (r *desktopSystemctl) restartCount() int {
	n := 0
	for _, c := range r.callsNow() {
		if c[0] == "restart" {
			n++
		}
	}
	return n
}

// TestEnsureBrowserStarts: BROWSER starts bbraft-browser.service (not the
// desktop unit), writes the raw profile path alone, and is ready=false while
// it comes up.
func TestEnsureBrowserStarts(t *testing.T) {
	f := newBrowserFixture(t, "inactive")
	d, err := f.ensure(t, "/home/user/p1")
	if err != nil {
		t.Fatalf("EnsureDesktop: %v", err)
	}
	if d.GetReady() || d.GetMessage() != "starting" {
		t.Errorf("EnsureDesktop = %v, want not ready, starting", d)
	}
	calls := f.r.callsNow()
	want := [][]string{{"is-active", "bbraft-browser.service"}, {"start", "--no-block", "bbraft-browser.service"}}
	if !slices.EqualFunc(calls, want, slices.Equal) {
		t.Errorf("systemctl calls = %v, want %v", calls, want)
	}
	if got, err := os.ReadFile(f.profile); err != nil || string(got) != "/home/user/p1" {
		t.Errorf("profile file = %q, %v; want the raw path alone", got, err)
	}
}

// TestEnsureBrowserListening: the browser's noVNC answers: ready on 6081.
func TestEnsureBrowserListening(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	f := newBrowserFixture(t, "active")
	guest.SetBrowserProbeAddr(f.h.svc, ln.Addr().String())
	d, err := f.ensure(t, "")
	if err != nil {
		t.Fatalf("EnsureDesktop: %v", err)
	}
	if !d.GetReady() || d.GetPort() != 6081 {
		t.Fatalf("EnsureDesktop = %v, want ready on 6081", d)
	}
	if n := f.r.restartCount(); n != 0 {
		t.Errorf("restart ran %d times on the first request, want 0", n)
	}
}

// TestEnsureBrowserProfileChange: a different profile restarts the view on
// the new one; the same profile is a no-op; both views are independent.
func TestEnsureBrowserProfileChange(t *testing.T) {
	f := newBrowserFixture(t, "active")
	if _, err := f.ensure(t, "/home/user/a"); err != nil {
		t.Fatal(err)
	}
	if n := f.r.restartCount(); n != 0 {
		t.Fatalf("restart after the first request: %d, want 0", n)
	}
	// Same profile: no restart, no start (the unit is active).
	d, err := f.ensure(t, "/home/user/a")
	if err != nil || d.GetReady() {
		t.Fatalf("same profile = %v, %v", d, err)
	}
	if n := f.r.restartCount() + f.r.startCount(); n != 0 {
		t.Errorf("same profile ran %d start/restart calls, want 0", n)
	}
	// Different profile: restart --no-block once, the file holds the new path.
	d, err = f.ensure(t, "/home/user/b")
	if err != nil {
		t.Fatal(err)
	}
	if d.GetReady() || !strings.Contains(d.GetMessage(), "restarting") {
		t.Errorf("profile change = %v, want not ready and a message saying restarting", d)
	}
	if n := f.r.restartCount(); n != 1 {
		t.Errorf("restart ran %d times, want 1", n)
	}
	if got, _ := os.ReadFile(f.profile); string(got) != "/home/user/b" {
		t.Errorf("profile file = %q, want /home/user/b", got)
	}
	// Back to the default (empty) is a change too; repeating it is not.
	for range 2 {
		if _, err := f.ensure(t, ""); err != nil {
			t.Fatal(err)
		}
	}
	if n := f.r.restartCount(); n != 2 {
		t.Errorf("restart ran %d times after a change to the default, want 2", n)
	}
	// The full desktop is untouched by all of it.
	for _, c := range f.r.callsNow() {
		if slices.Contains(c, "bbraft-desktop.service") {
			t.Errorf("a BROWSER request touched the desktop unit: %v", c)
		}
	}
}

// TestEnsureBrowserFailedUnit: a failed unit (say an unwritable profile
// directory) is re-armed and the message says the previous start failed.
func TestEnsureBrowserFailedUnit(t *testing.T) {
	f := newBrowserFixture(t, "failed")
	d, err := f.ensure(t, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(d.GetMessage(), "previous start failed") {
		t.Errorf("message = %q, want it to report the failed start", d.GetMessage())
	}
	if n := f.r.startCount(); n != 1 {
		t.Errorf("start ran %d times, want 1", n)
	}
}

// TestEnsureBrowserNoUnit: an image without the browser unit refuses BROWSER
// (UNIMPLEMENTED, nothing written, systemctl never runs) and the desktop still works.
func TestEnsureBrowserNoUnit(t *testing.T) {
	r := &desktopSystemctl{state: "inactive"}
	h := newHarness(t, nil)
	profile := filepath.Join(t.TempDir(), "profile")
	guest.SetDesktopUnitFile(h.svc, desktopUnit(t))
	guest.SetBrowserUnitFile(h.svc, filepath.Join(t.TempDir(), "bbraft-browser.service"))
	guest.SetBrowserProfileFile(h.svc, profile)
	guest.SetDesktopProbeAddr(h.svc, refusedAddr(t))
	guest.SetDesktopSystemctl(h.svc, r.run)
	_, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER})
	wantCode(t, err, codes.Unimplemented)
	if n := len(r.callsNow()); n != 0 {
		t.Errorf("systemctl ran %d times, want 0", n)
	}
	if _, err := os.Stat(profile); err == nil {
		t.Error("a profile file was written on an image without the browser view")
	}
	if _, err := h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{}); err != nil {
		t.Errorf("DESKTOP on that image: %v", err)
	}
}

// TestEnsureDesktopViewValidation: desktopview's rules apply before any file
// or systemctl: a profile with a newline (which no environment file could
// hold as one value), a relative path, a profile with DESKTOP,
// an unknown view.
func TestEnsureDesktopViewValidation(t *testing.T) {
	const browser = nodev1.DesktopView_DESKTOP_VIEW_BROWSER
	for _, tc := range []struct {
		name string
		view nodev1.DesktopView
		dir  string
	}{
		{"newline and equals", browser, "/home/user/p\nBBRAFT_X=1"},
		{"relative", browser, "p"},
		{"under etc", browser, "/etc/p"},
		{"desktop with a profile", nodev1.DesktopView_DESKTOP_VIEW_DESKTOP, "/home/user/p"},
		{"unknown view", nodev1.DesktopView(99), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBrowserFixture(t, "inactive")
			_, err := f.h.c.EnsureDesktop(t.Context(), &guestv1.EnsureDesktopRequest{View: tc.view, ChromeProfileDir: tc.dir})
			wantCode(t, err, codes.InvalidArgument)
			if n := len(f.r.callsNow()); n != 0 {
				t.Errorf("systemctl ran %d times for a refused request, want 0", n)
			}
			if _, err := os.Stat(f.profile); err == nil {
				t.Error("a refused request wrote the profile file")
			}
		})
	}
}

// TestEnsureBrowserRawProfileFile: a profile the contract accepts but an
// environment file could not hold (quotes, backslash, $, =, spaces) is
// written byte for byte.
func TestEnsureBrowserRawProfileFile(t *testing.T) {
	const dir = `/home/user/a "b" $HOME\n=c d`
	f := newBrowserFixture(t, "inactive")
	if _, err := f.ensure(t, dir); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(f.profile); string(got) != dir {
		t.Errorf("profile file = %q, want %q", got, dir)
	}
}

// TestPingDesktopViews: Ping reports desktop_views exactly when the image
// has the browser unit.
func TestPingDesktopViews(t *testing.T) {
	for _, tc := range []struct {
		name string
		unit bool
	}{{"with the unit", true}, {"without the unit", false}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nil)
			path := filepath.Join(t.TempDir(), "bbraft-browser.service")
			if tc.unit {
				if err := os.WriteFile(path, []byte("[Service]\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			guest.SetBrowserUnitFile(h.svc, path)
			res, err := h.c.Ping(t.Context(), &guestv1.PingRequest{})
			if err != nil {
				t.Fatal(err)
			}
			if res.GetDesktopViews() != tc.unit {
				t.Errorf("Ping.desktop_views = %v, want %v", res.GetDesktopViews(), tc.unit)
			}
		})
	}
}
