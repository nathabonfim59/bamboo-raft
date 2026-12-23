package nodefake

import (
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Fail simulates a READY VM whose QEMU died: the VM becomes FAILED with msg as
// its error, its detached processes are LOST and its disk (and an unfinished
// lazy restore) stays, so StopVM and then StartVM boot it again. Its captured
// commands are LOST and truncated, and its environment is gone. It reports
// false, and changes nothing, when sandboxID has no READY VM.
func (n *Node) Fail(sandboxID, msg string) bool {
	n.mu.Lock()
	vm := n.vms[sandboxID]
	if vm == nil || vm.State != nodev1.VMState_VM_STATE_READY {
		n.mu.Unlock()
		return false
	}
	n.refreshLocked(vm)
	n.pauseLazyLocked(sandboxID, time.Now())
	vm.State = nodev1.VMState_VM_STATE_FAILED
	vm.Error = msg
	n.endRAMLocked(sandboxID)
	n.endCommandsLocked(sandboxID, nodev1.CommandStatus_COMMAND_STATUS_LOST, false)
	n.mu.Unlock()

	n.endPhase3(sandboxID, true)
	n.killProcs(sandboxID, true)
	return true
}
