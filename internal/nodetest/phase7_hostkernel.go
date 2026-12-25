package nodetest

// Phase 7: Info reports the host kernel, what the node knows of the vsock
// kick fix (Linux commit bb52825eddec), and its ring fill counters.

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// testHostKernel is the case "Info reports the host kernel": host_kernel is
// not empty, vsock_kick_fix is a value the enum knows, and the two counters
// are not lower on a second Info (they only grow while the node process
// runs). first is the Info the group's caller already read.
func (s *suite) testHostKernel(t *testing.T, first *nodev1.InfoResponse) {
	if first.GetHostKernel() == "" {
		t.Error("Info: host_kernel is empty, want the host's uname -r")
	}
	if _, ok := nodev1.VsockKickFix_name[int32(first.GetVsockKickFix())]; !ok {
		t.Errorf("Info: vsock_kick_fix %d is not a known VsockKickFix", int32(first.GetVsockKickFix()))
	}
	second, err := s.c.Info(s.ctx(t), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info again: %v", err)
	}
	if second.GetRingFills() < first.GetRingFills() {
		t.Errorf("Info: ring_fills went from %d to %d, want it never lower", first.GetRingFills(), second.GetRingFills())
	}
	if second.GetRingFillsCapped() < first.GetRingFillsCapped() {
		t.Errorf("Info: ring_fills_capped went from %d to %d, want it never lower", first.GetRingFillsCapped(), second.GetRingFillsCapped())
	}
	if second.GetHostKernel() != first.GetHostKernel() {
		t.Errorf("Info: host_kernel %q then %q, want it fixed while the node runs", first.GetHostKernel(), second.GetHostKernel())
	}
}
