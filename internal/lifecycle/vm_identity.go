package lifecycle

import (
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// vmIdentity is the machine id and hostname every CreateVM of the sandbox row
// carries, the one place the rule lives. A sandbox made in Phase 5 has a
// machine id, kept for its whole life, and its hostname is its id with "_"
// replaced by "-" (bx_abcd2345 becomes bx-abcd2345): the same on every boot,
// resume, restore and move. A sandbox from before Phase 5 has none and sends
// both empty, so its disk keeps the machine id and hostname it already has.
func vmIdentity(sbx db.Sandbox) (machineID, hostname string) {
	if sbx.MachineID == "" {
		return "", ""
	}
	return sbx.MachineID, strings.ReplaceAll(sbx.ID, "_", "-")
}
