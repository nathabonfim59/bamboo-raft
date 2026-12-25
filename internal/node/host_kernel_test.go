package node

import (
	"errors"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	m4bUnspecified = nodev1.VsockKickFix_VSOCK_KICK_FIX_UNSPECIFIED
	m4bPresent     = nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT
	m4bAbsent      = nodev1.VsockKickFix_VSOCK_KICK_FIX_ABSENT
)

// m4bKernelCases are the releases the detection is checked on, with what
// "auto" makes of each. An independent literal oracle: the table does not call
// the parser to build its expectation.
var m4bKernelCases = []struct {
	release string
	auto    nodev1.VsockKickFix
}{
	{"7.4", m4bPresent},
	{"7.4.0", m4bPresent},
	{"7.10.1", m4bPresent},
	{"8.0", m4bPresent},
	{"7.0.0-1021-aws", m4bUnspecified},
	{"6.12.8", m4bAbsent},
	{"6.12.8+deb13-amd64", m4bUnspecified},
	{"7.3.9-arch1-1", m4bUnspecified},
	{"7.3.9", m4bAbsent},
	{"7.4-rc1", m4bPresent},
	{"7.4.0-generic", m4bPresent},
	{"", m4bUnspecified},
	{"garbage", m4bUnspecified},
	{"7", m4bUnspecified},
	{"7.", m4bUnspecified},
	{"7.x", m4bUnspecified},
	{"7.4.", m4bUnspecified},
	{"99999999999999999999.1", m4bUnspecified},
}

// TestM4bKickFixResolve checks every release with auto, and with the operator's
// present and absent, which win over the release.
func TestM4bKickFixResolve(t *testing.T) {
	t.Parallel()
	for _, tc := range m4bKernelCases {
		t.Run(tc.release, func(t *testing.T) {
			t.Parallel()
			for _, mode := range []struct {
				name string
				want nodev1.VsockKickFix
			}{
				{"", tc.auto},
				{VsockKickFixAuto, tc.auto},
				{VsockKickFixPresent, m4bPresent},
				{VsockKickFixAbsent, m4bAbsent},
			} {
				if got := resolveVsockKickFix(mode.name, tc.release); got != mode.want {
					t.Errorf("release %q, mode %q: %v, want %v", tc.release, mode.name, got, mode.want)
				}
			}
		})
	}
}

func TestM4bValidateVsockKickFix(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"", "auto", "present", "absent"} {
		if err := ValidateVsockKickFix(ok); err != nil {
			t.Errorf("ValidateVsockKickFix(%q): %v", ok, err)
		}
	}
	for _, bad := range []string{"Auto", "yes", "true", " present", "present ", "7.4"} {
		if err := ValidateVsockKickFix(bad); err == nil {
			t.Errorf("ValidateVsockKickFix(%q) accepted", bad)
		}
	}
}

// m4bInfoHarness is a harness whose node reads release as its kernel.
func m4bInfoHarness(t *testing.T, release string, readErr error, mode string) *harness {
	t.Helper()
	return newHarness(t, harnessOptions{configure: func(cfg *Config) {
		cfg.VsockKickFix = mode
		cfg.kernelRelease = func() (string, error) { return release, readErr }
	}})
}

// TestM4bInfoHostKernel: Info carries the kernel and the fix the node worked
// out, from a fake uname.
func TestM4bInfoHostKernel(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		release string
		err     error
		mode    string
		kernel  string
		want    nodev1.VsockKickFix
	}{
		{"mainline new", "7.4.1", nil, "", "7.4.1", m4bPresent},
		{"mainline old", "6.12.8", nil, "auto", "6.12.8", m4bAbsent},
		{"distribution kernel", "7.0.0-1021-aws", nil, "auto", "7.0.0-1021-aws", m4bUnspecified},
		{"operator says present", "6.12.8+deb13-amd64", nil, "present", "6.12.8+deb13-amd64", m4bPresent},
		{"operator says absent", "8.0", nil, "absent", "8.0", m4bAbsent},
		{"release cannot be read", "", errors.New("no uname"), "auto", "unknown", m4bUnspecified},
		{"empty release", "", nil, "auto", "unknown", m4bUnspecified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := m4bInfoHarness(t, tc.release, tc.err, tc.mode)
			info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
			if err != nil {
				t.Fatalf("Info: %v", err)
			}
			if info.GetHostKernel() != tc.kernel {
				t.Errorf("host_kernel %q, want %q", info.GetHostKernel(), tc.kernel)
			}
			if info.GetVsockKickFix() != tc.want {
				t.Errorf("vsock_kick_fix %v, want %v", info.GetVsockKickFix(), tc.want)
			}
		})
	}
}

// TestM4bNewRefusesBadKickFix: a Config with another value than auto, present
// or absent does not start.
func TestM4bNewRefusesBadKickFix(t *testing.T) {
	t.Parallel()
	h := newHarness(t, harnessOptions{})
	cfg := h.mg.cfg
	cfg.VsockKickFix = "maybe"
	// The error must be about the value: a copy of a built Config may be
	// refused for another reason, which would pass this test vacuously.
	if err := normalizeConfig(&cfg); err == nil || !strings.Contains(err.Error(), `vsock kick fix "maybe"`) {
		t.Errorf("a Config with VsockKickFix \"maybe\": %v, want it refused for the value", err)
	}
}

// TestM4bInfoRingCounters: the counters of Info follow admitRingFill's admitted
// and refused calls, and never fall between two Info calls.
func TestM4bInfoRingCounters(t *testing.T) {
	t.Parallel()
	h := m4bInfoHarness(t, "7.4", nil, "")
	read := func() (fills, capped uint64) {
		t.Helper()
		info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
		if err != nil {
			t.Fatalf("Info: %v", err)
		}
		return info.GetRingFills(), info.GetRingFillsCapped()
	}
	if fills, capped := read(); fills != 0 || capped != 0 {
		t.Fatalf("a new node reports %d fills and %d capped, want 0 and 0", fills, capped)
	}
	a, b := &vm{id: "a"}, &vm{id: "b"}
	var lastFills, lastCapped uint64
	for i, step := range []struct {
		v             *vm
		ok            bool
		fills, capped uint64
	}{
		{a, true, 1, 0},
		{a, true, 2, 0},
		{a, true, 3, 0},
		{a, false, 3, 1},
		{b, true, 4, 1},
		{a, false, 4, 2},
		{a, false, 4, 3},
	} {
		if ok, _, _ := h.mg.admitRingFill(step.v); ok != step.ok {
			t.Fatalf("step %d: admitRingFill(%s) = %v, want %v", i, step.v.id, ok, step.ok)
		}
		fills, capped := read()
		if fills != step.fills || capped != step.capped {
			t.Errorf("step %d: Info reports %d fills and %d capped, want %d and %d", i, fills, capped, step.fills, step.capped)
		}
		if fills < lastFills || capped < lastCapped {
			t.Errorf("step %d: the counters went down, from %d/%d to %d/%d", i, lastFills, lastCapped, fills, capped)
		}
		lastFills, lastCapped = fills, capped
	}
}
