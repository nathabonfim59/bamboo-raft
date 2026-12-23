package guest

import "context"

// SetDesktopUnitFile points EnsureDesktop's unit-file check at path, so
// tests can stage a unit in a temp dir. Call it before the first RPC.
func SetDesktopUnitFile(s *Service, path string) { s.desktopUnitFile = path }

// SetDesktopProbeAddr changes the noVNC probe address EnsureDesktop dials.
// Call it before the first RPC.
func SetDesktopProbeAddr(s *Service, addr string) { s.desktopAddr = addr }

// SetDesktopSystemctl replaces the systemctl runner EnsureDesktop invokes.
// Call it before the first RPC.
func SetDesktopSystemctl(s *Service, run func(ctx context.Context, args ...string) (stdout string, exitCode int, err error)) {
	s.runSystemctl = run
}

// SetBrowserUnitFile points the browser view's unit-file check at path and
// refreshes what Ping reports as desktop_views. Call it before the first RPC.
func SetBrowserUnitFile(s *Service, path string) {
	s.browserUnitFile = path
	s.refreshBrowserViews()
}

// SetBrowserProbeAddr changes the browser view's noVNC probe address. Call
// it before the first RPC.
func SetBrowserProbeAddr(s *Service, addr string) { s.browserAddr = addr }

// SetBrowserProfileFile moves the root-written profile file. Call it before
// the first RPC.
func SetBrowserProfileFile(s *Service, path string) { s.browserProfileFile = path }
