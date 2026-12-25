package node

// What the node tells the server of its host kernel: its release (uname -r)
// and whether its vhost_vsock has Linux commit bb52825eddec ("vhost/vsock:
// re-scan TX virtqueue on device start", first in Linux 7.4). Without it a
// guest can fall silent after a pause, and the node fills its vsock ring to
// wake it (ring_fill.go). The report is informational: nothing is gated on it.

import (
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The values of Config.VsockKickFix (-node.vsock-kick-fix).
const (
	// VsockKickFixAuto reads the fix from the kernel release. It is the default.
	VsockKickFixAuto = "auto"
	// VsockKickFixPresent says the host kernel has the fix, whatever its release says.
	VsockKickFixPresent = "present"
	// VsockKickFixAbsent says the host kernel lacks the fix, whatever its release says.
	VsockKickFixAbsent = "absent"
)

// hostKernelUnknown is the host_kernel of a node that cannot read its release.
const hostKernelUnknown = "unknown"

// kickFixMajor and kickFixMinor are the first Linux version with the fix.
const (
	kickFixMajor = 7
	kickFixMinor = 4
)

// ValidateVsockKickFix reports whether mode is a Config.VsockKickFix value:
// "" (the same as auto), auto, present or absent.
func ValidateVsockKickFix(mode string) error {
	switch mode {
	case "", VsockKickFixAuto, VsockKickFixPresent, VsockKickFixAbsent:
		return nil
	}
	return fmt.Errorf("vsock kick fix %q: want %q, %q or %q", mode, VsockKickFixAuto, VsockKickFixPresent, VsockKickFixAbsent)
}

// kernelVersion parses a kernel release as MAJOR.MINOR[.PATCH][SUFFIX]. The
// suffix is whatever follows the numbers ("-1021-aws", "+deb13-amd64"). ok is
// false when the release does not start that way.
func kernelVersion(release string) (major, minor int, suffix string, ok bool) {
	rest := strings.TrimSpace(release)
	number := func() (int, bool) {
		n := 0
		for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
			n++
		}
		if n == 0 {
			return 0, false
		}
		v, err := strconv.Atoi(rest[:n])
		if err != nil {
			return 0, false
		}
		rest = rest[n:]
		return v, true
	}
	var good bool
	if major, good = number(); !good {
		return 0, 0, "", false
	}
	var found bool
	if rest, found = strings.CutPrefix(rest, "."); !found {
		return 0, 0, "", false
	}
	if minor, good = number(); !good {
		return 0, 0, "", false
	}
	if after, found := strings.CutPrefix(rest, "."); found {
		rest = after
		if _, good = number(); !good {
			return 0, 0, "", false
		}
	}
	return major, minor, rest, true
}

// detectVsockKickFix reads the fix from a kernel release. Linux 7.4 or newer
// has it. A mainline release older than that (no suffix) has not. An older
// release with a suffix is a distribution kernel, which may carry the commit
// as a backport, and one that does not parse cannot be told: both are
// UNSPECIFIED.
func detectVsockKickFix(release string) nodev1.VsockKickFix {
	major, minor, suffix, ok := kernelVersion(release)
	switch {
	case !ok:
		return nodev1.VsockKickFix_VSOCK_KICK_FIX_UNSPECIFIED
	case major > kickFixMajor || (major == kickFixMajor && minor >= kickFixMinor):
		return nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT
	case suffix == "":
		return nodev1.VsockKickFix_VSOCK_KICK_FIX_ABSENT
	}
	return nodev1.VsockKickFix_VSOCK_KICK_FIX_UNSPECIFIED
}

// resolveVsockKickFix applies the operator's mode to what the release says.
// A mode this package does not know reads as auto (Config validation refuses
// it earlier).
func resolveVsockKickFix(mode, release string) nodev1.VsockKickFix {
	switch mode {
	case VsockKickFixPresent:
		return nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT
	case VsockKickFixAbsent:
		return nodev1.VsockKickFix_VSOCK_KICK_FIX_ABSENT
	}
	return detectVsockKickFix(release)
}

// readKernelRelease is uname -r of the host.
func readKernelRelease() (string, error) {
	var u unix.Utsname
	if err := unix.Uname(&u); err != nil {
		return "", fmt.Errorf("node: uname: %w", err)
	}
	return unix.ByteSliceToString(u.Release[:]), nil
}

// hostKernelReport returns the host_kernel and vsock_kick_fix of Info. The
// release is never empty: a host whose release cannot be read reports
// "unknown".
func (m *Manager) hostKernelReport() (string, nodev1.VsockKickFix) {
	read := m.cfg.kernelRelease
	if read == nil {
		read = readKernelRelease
	}
	release, err := read()
	release = strings.TrimSpace(release)
	if err != nil || release == "" {
		release = hostKernelUnknown
	}
	return release, resolveVsockKickFix(m.cfg.VsockKickFix, release)
}
