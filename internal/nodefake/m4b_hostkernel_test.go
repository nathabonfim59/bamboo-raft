package nodefake_test

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestM4bInfoHostKernel: the fake reports a fixed kernel, the fix present and
// no fills; as a node from before Phase 7 it reports none of them.
func TestM4bInfoHostKernel(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		off    bool
		kernel string
		fix    nodev1.VsockKickFix
	}{
		{"phase 7", false, "nodefake", nodev1.VsockKickFix_VSOCK_KICK_FIX_PRESENT},
		{"before phase 7", true, "", nodev1.VsockKickFix_VSOCK_KICK_FIX_UNSPECIFIED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fake := nodefake.New("fake-m4b", t.TempDir())
			fake.DisablePhase7 = tc.off
			info, err := serveFake(t, fake).Info(t.Context(), &nodev1.InfoRequest{})
			if err != nil {
				t.Fatalf("Info: %v", err)
			}
			if info.GetHostKernel() != tc.kernel || info.GetVsockKickFix() != tc.fix || info.GetRingFills() != 0 || info.GetRingFillsCapped() != 0 {
				t.Errorf("Info: kernel %q, fix %v, fills %d, capped %d; want %q, %v, 0, 0",
					info.GetHostKernel(), info.GetVsockKickFix(), info.GetRingFills(), info.GetRingFillsCapped(), tc.kernel, tc.fix)
			}
		})
	}
}
