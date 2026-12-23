package desktopview

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func TestValidate(t *testing.T) {
	const (
		unspec  = nodev1.DesktopView_DESKTOP_VIEW_UNSPECIFIED
		desktop = nodev1.DesktopView_DESKTOP_VIEW_DESKTOP
		browser = nodev1.DesktopView_DESKTOP_VIEW_BROWSER
	)
	long := "/" + strings.Repeat("a", MaxProfileDirBytes) // 4097 bytes
	exact := "/" + strings.Repeat("a", MaxProfileDirBytes-1)
	tests := []struct {
		name string
		view nodev1.DesktopView
		dir  string
		ok   bool
	}{
		{"unspecified, no dir", unspec, "", true},
		{"desktop, no dir", desktop, "", true},
		{"browser, no dir", browser, "", true},
		{"browser, home profile", browser, "/home/user/.config/chrome-a", true},
		{"browser, near-prefix name", browser, "/etcetera/p", true},
		{"browser, exactly 4096 bytes", browser, exact, true},
		{"browser, 4097 bytes", browser, long, false},
		{"browser_relative", browser, "profile", false},
		{"browser, dot-relative", browser, "./profile", false},
		{"browser, dot segment", browser, "/home/./u", false},
		{"browser, dotdot segment", browser, "/home/u/../v", false},
		{"browser, trailing slash", browser, "/home/u/", false},
		{"browser, double slash", browser, "/home//u", false},
		{"browser_under_bin", browser, "/bin/x", false},
		{"browser_under_boot", browser, "/boot/x", false},
		{"browser_under_dev", browser, "/dev/x", false},
		{"browser_under_etc", browser, "/etc/x", false},
		{"browser_under_lib", browser, "/lib/x", false},
		{"browser_under_proc", browser, "/proc/x", false},
		{"browser_under_run", browser, "/run/x", false},
		{"browser_under_sbin", browser, "/sbin/x", false},
		{"browser_under_sys", browser, "/sys/x", false},
		{"browser_under_usr", browser, "/usr/x", false},
		{"browser_etc_itself", browser, "/etc", false},
		{"browser_non_ascii_utf8", browser, "/home/user/perfil-ç", true},
		{"browser_newline", browser, "/home/user/p\nA=b", false},
		{"browser_tab", browser, "/home/user/p\tq", false},
		{"browser_nul", browser, "/home/user/p\x00q", false},
		{"browser_del", browser, "/home/user/p\x7fq", false},
		{"browser_invalid_utf8", browser, "/home/user/p\xffq", false},
		{"desktop with a dir", desktop, "/home/u/p", false},
		{"unspecified with a dir", unspec, "/home/u/p", false},
		{"unknown view", nodev1.DesktopView(99), "", false},
		{"negative view", nodev1.DesktopView(-1), "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(tt.view, tt.dir)
			if tt.ok {
				if err != nil {
					t.Fatalf("Validate = %v, want nil", err)
				}
				return
			}
			if got := status.Code(err); got != codes.InvalidArgument {
				t.Fatalf("Validate = %v (%v), want InvalidArgument", err, got)
			}
		})
	}
}

func TestNormalize(t *testing.T) {
	if got := Normalize(nodev1.DesktopView_DESKTOP_VIEW_UNSPECIFIED); got != nodev1.DesktopView_DESKTOP_VIEW_DESKTOP {
		t.Errorf("Normalize(UNSPECIFIED) = %v, want DESKTOP", got)
	}
	if got := Normalize(nodev1.DesktopView_DESKTOP_VIEW_BROWSER); got != nodev1.DesktopView_DESKTOP_VIEW_BROWSER {
		t.Errorf("Normalize(BROWSER) = %v, want BROWSER", got)
	}
}
