package node

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/desktopview"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// desktopGuestTimeout bounds the guest's EnsureDesktop: it starts the
// desktop unit and returns without waiting for readiness, so a guest that
// cannot answer in seconds is gone, not slow.
const desktopGuestTimeout = 5 * time.Second

// EnsureDesktop forwards the desktop request to the READY VM's guest
// (node.proto: EnsureDesktop). The guest starts its desktop service and
// reports the guest-loopback noVNC port once it serves. A VM whose image
// declares no desktop feature — or whose image is no longer installed — is
// UNIMPLEMENTED. The guest's status codes pass through; a call lost with
// its connection (CANCELED, UNKNOWN) is UNAVAILABLE.
//
// view and chrome_profile_dir are checked with desktopview before anything
// else (INVALID_ARGUMENT) and forwarded as they are. BROWSER first asks the
// guest, with a Ping, whether it has the browser view
// (PingResponse.desktop_views): an old image or agent would start the full
// desktop for a BROWSER request, so it is UNIMPLEMENTED here and never
// forwarded. The Ping and the forward share one desktopGuestTimeout.
func (m *Manager) EnsureDesktop(ctx context.Context, req *nodev1.EnsureDesktopRequest) (*nodev1.Desktop, error) {
	if err := desktopview.Validate(req.GetView(), req.GetChromeProfileDir()); err != nil {
		return nil, err
	}
	id := req.GetSandboxId()
	s, err := m.readySession(id)
	if err != nil {
		return nil, err
	}
	v, err := m.lookup(id)
	if err != nil {
		return nil, err
	}
	v.mu.Lock()
	imageID := v.meta.Image
	v.mu.Unlock()
	if img, ok := m.images[imageID]; !ok || !img.Desktop {
		return nil, status.Errorf(codes.Unimplemented, "image %s has no desktop", imageID)
	}
	gctx, cancel := context.WithTimeout(ctx, desktopGuestTimeout)
	defer cancel()
	if desktopview.Normalize(req.GetView()) == nodev1.DesktopView_DESKTOP_VIEW_BROWSER {
		ping, err := s.client.Ping(gctx, &guestv1.PingRequest{})
		if err != nil {
			return nil, desktopGuestError(err)
		}
		if !ping.GetDesktopViews() {
			return nil, status.Errorf(codes.Unimplemented, "the guest of %s has no browser view (its image or agent predates desktop views)", id)
		}
	}
	d, err := s.client.EnsureDesktop(gctx, &guestv1.EnsureDesktopRequest{
		View:             req.GetView(),
		ChromeProfileDir: req.GetChromeProfileDir(),
	})
	if err != nil {
		return nil, desktopGuestError(err)
	}
	return d, nil
}

// desktopGuestError maps a guest call's error: its status codes pass
// through, a call lost with its connection (CANCELED, UNKNOWN) is UNAVAILABLE.
func desktopGuestError(err error) error {
	switch status.Code(err) {
	case codes.Canceled, codes.Unknown:
		return status.Error(codes.Unavailable, status.Convert(err).Message())
	}
	return err
}
