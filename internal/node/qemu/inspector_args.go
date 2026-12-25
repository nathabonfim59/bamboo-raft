package qemu

import (
	"fmt"
	"strconv"
	"strings"
)

// Inspector descriptor map. An inspector inherits no TAP, vhost-net or
// writable disk, so its fixed map is its own: kernel, inspector initramfs,
// vhost-vsock and the verified base, from fd 3 on.
const (
	InspectorKernelFD    = 3
	InspectorInitramfsFD = 4
	InspectorVsockFD     = 5
	InspectorBaseDiskFD  = 6
)

// The size of every inspector. It reads two disks and answers one server, so
// it does not depend on the snapshot's own machine.
const (
	InspectorMemoryMiB = 512
	InspectorVCPUs     = 1
)

// Serial numbers of an inspector's two disks: the guest finds them by these,
// never by the order the kernel names them in.
const (
	InspectorBaseSerial     = "bbraft-base"
	InspectorSnapshotSerial = "bbraft-snapshot"
)

// inspectorAppend is the fixed kernel command line of an inspector. panic=-1
// reboots at once when PID 1 ends, and -no-reboot turns that into QEMU's exit.
const inspectorAppend = "console=ttyS0,115200n8 panic=-1 quiet"

// InspectorConfig is what differs between two inspectors.
type InspectorConfig struct {
	// ID is the jailer's record id of the attempt; it only names the process.
	ID string
	// CPU is the resolved enforced -cpu option, the same as a VM's.
	CPU string
	// CID is the unique guest CID.
	CID uint32
	// ReconnectSeconds is the lazy layer's reconnect-delay (see LazyBacking).
	ReconnectSeconds uint32
}

// InspectorArgs returns the argv, without argv0, of an inspector: a small VM
// with exactly two disks, both read-only on the host side (the image's base,
// and the synthetic qcow2 of the snapshot over it from the node's NBD export),
// a vsock device and nothing else. There is no network device, writable disk,
// balloon, rng or generation id, and it is not started paused: no guest write
// has to be tracked. The jailer builds the same argv itself and never takes
// one from its caller; a test keeps the two equal.
func InspectorArgs(c InspectorConfig) ([]string, error) {
	if c.ID == "" || strings.ContainsAny(c.ID, ",= \x00\n") {
		return nil, fmt.Errorf("qemu: invalid inspector id %q", c.ID)
	}
	if c.CPU == "" || strings.ContainsAny(c.CPU, "= \x00\n") {
		return nil, fmt.Errorf("qemu: invalid inspector CPU option %q", c.CPU)
	}
	if c.CID < 3 || c.CID >= 1<<32-1 {
		return nil, fmt.Errorf("qemu: vsock cid %d out of range 3..%d", c.CID, uint32(1<<32-2))
	}
	if err := (&LazyBacking{ReconnectSeconds: c.ReconnectSeconds}).validate(true); err != nil {
		return nil, err
	}
	return []string{
		"-name", "guest=" + c.ID + ",process=" + c.ID,
		"-machine", guestMachineArg(DefaultMachine), // an inspector holds no guest state: the alias is fine
		"-cpu", c.CPU,
		"-nodefaults",
		"-no-user-config",
		"-no-reboot",
		"-m", strconv.Itoa(InspectorMemoryMiB) + "M",
		"-smp", strconv.Itoa(InspectorVCPUs),
		"-kernel", fdArg(InspectorKernelFD),
		"-initrd", fdArg(InspectorInitramfsFD),
		"-append", inspectorAppend,
		"-blockdev", "driver=qcow2,node-name=" + baseNode + ",read-only=on,file.driver=file,file.node-name=basefile," +
			"file.filename=" + fdArg(InspectorBaseDiskFD) + ",file.cache.direct=off,file.cache.no-flush=off",
		"-blockdev", lazyBlockdev(JailLazyPath, c.ReconnectSeconds),
		"-device", "virtio-blk-pci,drive=" + baseNode + ",serial=" + InspectorBaseSerial,
		"-device", "virtio-blk-pci,drive=" + lazyNode + ",serial=" + InspectorSnapshotSerial,
		"-device", "vhost-vsock-pci,guest-cid=" + parseCID(c.CID) + ",vhostfd=" + strconv.Itoa(InspectorVsockFD),
		"-chardev", serialSocketArg(JailSerialSocketPath),
		"-serial", "chardev:" + SerialID,
		"-qmp", "unix:" + JailQMPPath + ",server=on,wait=off",
		"-display", "none",
		"-sandbox", sandboxPolicy,
	}, nil
}
