// EnsureDesktop (desktop.go): the node looks up the READY VM's session,
// refuses images without the desktop feature and forwards to the guest
// with a bounded context. The guest is a scripted server on the dialer's
// fallback; no VM runs.

package node

import (
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// desktopImageID is the second test image, with the desktop feature.
const desktopImageID = "desktop-v0"

// desktopGuest answers Ping for the boot probe and returns a scripted
// EnsureDesktop result, recording the calls and the deadline each was
// invoked with.
type desktopGuest struct {
	guestv1.UnimplementedGuestServer
	mu       sync.Mutex
	calls    int
	result   *nodev1.Desktop
	err      error
	deadline time.Duration
	// views is PingResponse.desktop_views; reqs records every request.
	views bool
	reqs  []*guestv1.EnsureDesktopRequest
}

func (g *desktopGuest) Ping(context.Context, *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return &guestv1.PingResponse{Version: "test", DesktopViews: g.views}, nil
}

func (g *desktopGuest) EnsureDesktop(ctx context.Context, req *guestv1.EnsureDesktopRequest) (*nodev1.Desktop, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	g.reqs = append(g.reqs, req)
	if dl, ok := ctx.Deadline(); ok {
		g.deadline = time.Until(dl)
	}
	return g.result, g.err
}

func (g *desktopGuest) setErr(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = err
}

func (g *desktopGuest) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls
}

// bound is how far out the last call's deadline was when it ran.
func (g *desktopGuest) bound() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.deadline
}

// desktopWriteImage installs a verified image like writeTestImage but
// with a "features" list in the manifest.
func desktopWriteImage(t *testing.T, root, id string, diskGiB uint64, features []string) {
	t.Helper()
	writeTestImage(t, root, id, diskGiB)
	manPath := filepath.Join(root, id, "manifest.json")
	raw, err := os.ReadFile(manPath)
	if err != nil {
		t.Fatal(err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest["features"] = features
	if raw, err = json.Marshal(manifest); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// desktopPrepare installs the desktop image beside the default test image.
func desktopPrepare(t *testing.T, _, imageDir string) {
	desktopWriteImage(t, imageDir, desktopImageID, defaultTestBaseGiB, []string{"desktop"})
}

// desktopCreate boots one VM on image.
func desktopCreate(t *testing.T, h *harness, id, image string) *nodev1.VM {
	t.Helper()
	vm, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id,
		Image:     image,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB},
	})
	if err != nil {
		t.Fatalf("CreateVM(%s, %s): %v", id, image, err)
	}
	return vm
}

// TestNodeEnsureDesktopForwards: a VM on a desktop image reaches the
// guest over the session client and returns its answer, with the guest
// call bounded.
func TestNodeEnsureDesktopForwards(t *testing.T) {
	g := &desktopGuest{result: &nodev1.Desktop{Ready: true, Port: 6080}}
	h := newHarness(t, harnessOptions{stubGuest: true, fallback: g, prepare: desktopPrepare})
	id := ids.Sandbox()
	desktopCreate(t, h, id, desktopImageID)

	d, err := h.mg.EnsureDesktop(t.Context(), &nodev1.EnsureDesktopRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("EnsureDesktop: %v", err)
	}
	if !d.GetReady() || d.GetPort() != 6080 {
		t.Errorf("EnsureDesktop = %v, want the guest's ready on 6080", d)
	}
	if n := g.count(); n != 1 {
		t.Errorf("guest EnsureDesktop calls = %d, want 1", n)
	}
	if b := g.bound(); b <= 0 || b > 5*time.Second {
		t.Errorf("guest call deadline %v out, want a bound of at most 5 s", b)
	}
}

// TestNodeEnsureDesktopNoDesktopImage: an image without the desktop
// feature is UNIMPLEMENTED and the guest is never asked.
func TestNodeEnsureDesktopNoDesktopImage(t *testing.T) {
	g := &desktopGuest{result: &nodev1.Desktop{Ready: true, Port: 6080}}
	h := newHarness(t, harnessOptions{stubGuest: true, fallback: g})
	id := ids.Sandbox()
	h.create(id, nil)

	_, err := h.mg.EnsureDesktop(t.Context(), &nodev1.EnsureDesktopRequest{SandboxId: id})
	sessionWantCode(t, err, codes.Unimplemented)
	if n := g.count(); n != 0 {
		t.Errorf("guest EnsureDesktop calls = %d, want 0", n)
	}
}

// TestNodeEnsureDesktopNotReady: a VM that cannot serve commands is
// FAILED_PRECONDITION and an unknown id NOT_FOUND; the guest is never
// asked either way.
func TestNodeEnsureDesktopNotReady(t *testing.T) {
	g := &desktopGuest{}
	h := newHarness(t, harnessOptions{stubGuest: true, fallback: g, prepare: desktopPrepare})
	id := ids.Sandbox()
	desktopCreate(t, h, id, desktopImageID)

	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	_, err := h.mg.EnsureDesktop(t.Context(), &nodev1.EnsureDesktopRequest{SandboxId: id})
	sessionWantCode(t, err, codes.FailedPrecondition)
	_, err = h.mg.EnsureDesktop(t.Context(), &nodev1.EnsureDesktopRequest{SandboxId: ids.Sandbox()})
	sessionWantCode(t, err, codes.NotFound)
	if n := g.count(); n != 0 {
		t.Errorf("guest EnsureDesktop calls = %d, want 0", n)
	}
}

// TestNodeEnsureDesktopGuestError: the guest's status codes pass through;
// a call lost with its connection (CANCELED, UNKNOWN) is UNAVAILABLE with
// the guest's message.
func TestNodeEnsureDesktopGuestError(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   codes.Code
		want codes.Code
	}{
		{"unimplemented passes through", codes.Unimplemented, codes.Unimplemented},
		{"canceled is unavailable", codes.Canceled, codes.Unavailable},
		{"unknown is unavailable", codes.Unknown, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := &desktopGuest{}
			g.setErr(status.Error(tc.in, "guest says no"))
			h := newHarness(t, harnessOptions{stubGuest: true, fallback: g, prepare: desktopPrepare})
			id := ids.Sandbox()
			desktopCreate(t, h, id, desktopImageID)

			_, err := h.mg.EnsureDesktop(t.Context(), &nodev1.EnsureDesktopRequest{SandboxId: id})
			sessionWantCode(t, err, tc.want)
			if tc.want == codes.Unavailable {
				if msg := status.Convert(err).Message(); !strings.Contains(msg, "guest says no") {
					t.Errorf("error = %q, want the guest's message", msg)
				}
			}
		})
	}
}

// TestInfoDesktop: Info.desktop is set when any installed image carries
// the desktop feature.
func TestInfoDesktop(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if info.GetDesktop() {
		t.Error("Info.desktop = true with no desktop image installed")
	}

	h = newHarness(t, harnessOptions{prepare: desktopPrepare})
	info, err = h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if !info.GetDesktop() {
		t.Error("Info.desktop = false with a desktop image installed")
	}
}

// TestNodeEnsureDesktopViews: view and chrome_profile_dir reach a guest that
// reports desktop_views; DESKTOP and UNSPECIFIED need no Ping answer.
func TestNodeEnsureDesktopViews(t *testing.T) {
	g := &desktopGuest{result: &nodev1.Desktop{Ready: true, Port: 6081}, views: true}
	h := newHarness(t, harnessOptions{stubGuest: true, fallback: g, prepare: desktopPrepare})
	id := ids.Sandbox()
	desktopCreate(t, h, id, desktopImageID)

	for _, req := range []*nodev1.EnsureDesktopRequest{
		{SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER, ChromeProfileDir: "/home/user/p"},
		{SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER},
		{SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_DESKTOP},
	} {
		if _, err := h.mg.EnsureDesktop(t.Context(), req); err != nil {
			t.Fatalf("EnsureDesktop(%v): %v", req, err)
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.reqs) != 3 {
		t.Fatalf("guest got %d requests, want 3", len(g.reqs))
	}
	want := []struct {
		view nodev1.DesktopView
		dir  string
	}{
		{nodev1.DesktopView_DESKTOP_VIEW_BROWSER, "/home/user/p"},
		{nodev1.DesktopView_DESKTOP_VIEW_BROWSER, ""},
		{nodev1.DesktopView_DESKTOP_VIEW_DESKTOP, ""},
	}
	for i, w := range want {
		if g.reqs[i].GetView() != w.view || g.reqs[i].GetChromeProfileDir() != w.dir {
			t.Errorf("request %d = %v/%q, want %v/%q", i, g.reqs[i].GetView(), g.reqs[i].GetChromeProfileDir(), w.view, w.dir)
		}
	}
}

// TestNodeEnsureDesktopOldGuest: BROWSER to a guest whose Ping reports no
// desktop_views is UNIMPLEMENTED, naming the missing browser view, and is
// never forwarded (an old guest would start the full desktop). DESKTOP still
// works on that guest.
func TestNodeEnsureDesktopOldGuest(t *testing.T) {
	g := &desktopGuest{result: &nodev1.Desktop{Ready: true, Port: 6080}}
	h := newHarness(t, harnessOptions{stubGuest: true, fallback: g, prepare: desktopPrepare})
	id := ids.Sandbox()
	desktopCreate(t, h, id, desktopImageID)

	_, err := h.mg.EnsureDesktop(t.Context(), &nodev1.EnsureDesktopRequest{SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER})
	sessionWantCode(t, err, codes.Unimplemented)
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "browser view") {
		t.Errorf("error = %q, want it to name the guest's missing browser view", msg)
	}
	if n := g.count(); n != 0 {
		t.Errorf("guest EnsureDesktop calls = %d for BROWSER on an old guest, want 0", n)
	}
	if _, err := h.mg.EnsureDesktop(t.Context(), &nodev1.EnsureDesktopRequest{SandboxId: id}); err != nil {
		t.Errorf("DESKTOP on an old guest: %v", err)
	}
}

// TestNodeEnsureDesktopValidatesFirst: a request that breaks desktopview's
// rules is INVALID_ARGUMENT before the VM is looked up or the guest asked,
// even for an unknown sandbox.
func TestNodeEnsureDesktopValidatesFirst(t *testing.T) {
	g := &desktopGuest{views: true}
	h := newHarness(t, harnessOptions{stubGuest: true, fallback: g, prepare: desktopPrepare})
	id := ids.Sandbox()
	desktopCreate(t, h, id, desktopImageID)

	for name, req := range map[string]*nodev1.EnsureDesktopRequest{
		"relative":     {SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER, ChromeProfileDir: "p"},
		"newline":      {SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER, ChromeProfileDir: "/home/user/p\nA=b"},
		"under etc":    {SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER, ChromeProfileDir: "/etc/p"},
		"with desktop": {SandboxId: id, View: nodev1.DesktopView_DESKTOP_VIEW_DESKTOP, ChromeProfileDir: "/home/user/p"},
		"unknown view": {SandboxId: id, View: nodev1.DesktopView(99)},
		"unknown id":   {SandboxId: ids.Sandbox(), View: nodev1.DesktopView_DESKTOP_VIEW_BROWSER, ChromeProfileDir: "p"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := h.mg.EnsureDesktop(t.Context(), req)
			sessionWantCode(t, err, codes.InvalidArgument)
		})
	}
	if n := g.count(); n != 0 {
		t.Errorf("guest EnsureDesktop calls = %d, want 0", n)
	}
}

// TestInfoDesktopViews: the node honours EnsureDesktopRequest.view.
func TestInfoDesktopViews(t *testing.T) {
	h := newHarness(t, harnessOptions{prepare: desktopPrepare})
	info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if !info.GetDesktopViews() {
		t.Error("Info.desktop_views = false")
	}
}
