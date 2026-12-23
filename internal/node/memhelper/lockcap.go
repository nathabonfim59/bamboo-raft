package memhelper

import (
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// NeedsIPCLock is why a node keeps no memory snapshots when its helper would
// run without CAP_IPC_LOCK (HelperCanLock).
const NeedsIPCLock = "memory snapshots need CAP_IPC_LOCK"

// HelperCanLock reports whether a helper started by the process whose
// /proc/<pid>/status is procStatus holds CAP_IPC_LOCK after its exec. Memory
// snapshots require it: with it the kernel lets mlockall lock the helper
// whatever RLIMIT_MEMLOCK says; without it mlockall(MCL_CURRENT) compares the
// helper's whole address space with that limit, which a limit sized for
// what the helper keeps resident (lockBytes) does not cover, so the helper
// could fail at save time. A process running as root passes the capability
// through exec from its bounding set; any other only as an ambient
// capability (systemd's AmbientCapabilities, setpriv --ambient-caps). An
// unreadable status says no.
func HelperCanLock(procStatus string) bool {
	var euid, amb, bnd string
	for line := range strings.Lines(procStatus) {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		f := strings.Fields(value)
		switch key {
		case "Uid":
			if len(f) >= 2 {
				euid = f[1]
			}
		case "CapAmb":
			if len(f) == 1 {
				amb = f[0]
			}
		case "CapBnd":
			if len(f) == 1 {
				bnd = f[0]
			}
		}
	}
	set := amb
	if euid == "0" {
		set = bnd
	} else if euid == "" {
		return false
	}
	caps, err := strconv.ParseUint(set, 16, 64)
	return err == nil && caps&(1<<unix.CAP_IPC_LOCK) != 0
}
