// Package desktopview holds the rules for EnsureDesktop's view and
// chrome_profile_dir that the node, the guest agent and the fake node share
// (node.proto: EnsureDesktop; guest.proto: EnsureDesktop).
package desktopview

import (
	"path"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// MaxProfileDirBytes bounds chrome_profile_dir.
const MaxProfileDirBytes = 4096

// refusedPrefixes are the system directories a Chromium profile may not be
// under (the directory itself included).
var refusedPrefixes = []string{
	"/bin", "/boot", "/dev", "/etc", "/lib", "/proc", "/run", "/sbin", "/sys", "/usr",
}

// Normalize returns the view a request means: UNSPECIFIED is DESKTOP.
func Normalize(v nodev1.DesktopView) nodev1.DesktopView {
	if v == nodev1.DesktopView_DESKTOP_VIEW_UNSPECIFIED {
		return nodev1.DesktopView_DESKTOP_VIEW_DESKTOP
	}
	return v
}

// isControl reports the bytes 0x00-0x1f and 0x7f.
func isControl(r rune) bool { return r < 0x20 || r == 0x7f }

// Validate checks an EnsureDesktop request's view and chrome_profile_dir and
// returns a gRPC INVALID_ARGUMENT error when they break the contract: an
// unknown view; a profile dir with view DESKTOP; with view BROWSER a profile
// dir that is relative, over MaxProfileDirBytes, not clean (. or .. segments,
// repeated or trailing slashes), not valid UTF-8, holding a control character
// (0x00-0x1f, 0x7f) or under a refused system directory. An empty
// profile dir is always valid (the default profile).
func Validate(view nodev1.DesktopView, profileDir string) error {
	switch Normalize(view) {
	case nodev1.DesktopView_DESKTOP_VIEW_DESKTOP:
		if profileDir != "" {
			return status.Error(codes.InvalidArgument, "chrome_profile_dir needs view BROWSER")
		}
		return nil
	case nodev1.DesktopView_DESKTOP_VIEW_BROWSER:
	default:
		return status.Errorf(codes.InvalidArgument, "unknown desktop view %d", int32(view))
	}
	if profileDir == "" {
		return nil
	}
	switch {
	case len(profileDir) > MaxProfileDirBytes:
		return status.Errorf(codes.InvalidArgument, "chrome_profile_dir is over %d bytes", MaxProfileDirBytes)
	case !utf8.ValidString(profileDir):
		return status.Error(codes.InvalidArgument, "chrome_profile_dir must be valid UTF-8")
	case strings.ContainsFunc(profileDir, isControl):
		return status.Error(codes.InvalidArgument, "chrome_profile_dir may not hold control characters")
	case !path.IsAbs(profileDir):
		return status.Error(codes.InvalidArgument, "chrome_profile_dir must be an absolute path")
	case path.Clean(profileDir) != profileDir:
		return status.Error(codes.InvalidArgument, "chrome_profile_dir must be clean (no . or .. segments)")
	}
	for _, p := range refusedPrefixes {
		if profileDir == p || strings.HasPrefix(profileDir, p+"/") {
			return status.Errorf(codes.InvalidArgument, "chrome_profile_dir may not be under %s", p)
		}
	}
	return nil
}
