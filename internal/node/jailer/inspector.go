package jailer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// KindInspector is the record kind of a snapshot inspector: a small jailed VM
// with two read-only disks that lists and reads the files of one snapshot.
// Its id is InspectorID(attempt), which no sandbox, probe or tool id can
// equal.
const KindInspector = "inspector"

// InspectorIDPrefix starts every inspector record id; no sandbox id starts
// with it.
const InspectorIDPrefix = "inspector_"

// InspectorID returns the record id of an inspector attempt:
// InspectorIDPrefix and the 32 lowercase hex digits of the attempt uuid.
func InspectorID(attempt string) string {
	return InspectorIDPrefix + strings.ReplaceAll(attempt, "-", "")
}

// InspectorMemoryMiB is every inspector's guest memory.
const InspectorMemoryMiB = 512

// InspectorLogBytes is the RLIMIT_FSIZE of an inspector's QEMU, a second fence
// around the node's disk. The first is that QEMU writes no regular file at
// all: its disks are read-only, its memory is anonymous, and its serial
// console is a socket that the node reads into a log with a smaller bound of
// its own. QEMU is PID 1 of its namespace and ignores the signal of a write
// past the limit: the write fails and the VM goes on.
const InspectorLogBytes = 1 << 20

// Descriptor names of an inspector, in child fd order from 3.
const (
	inspectorInitramfsName = "inspector-initramfs"
	inspectorBaseName      = "base"
)

// inspectorAppend is the fixed kernel command line.
const inspectorAppend = "console=ttyS0,115200n8 panic=-1 quiet"

// InspectorSpec describes one jailed inspector. Its argv is fixed by
// StartInspector: the caller gives descriptors, the CPU option, the CID and
// the reconnect delay, and nothing else reaches QEMU's command line. The
// caller closes every descriptor after StartInspector returns.
type InspectorSpec struct {
	// Attempt is the caller-chosen immutable generation identity (uuid).
	Attempt string
	// Binary is the trusted host QEMU, staged like a VM's.
	Binary string
	// CPU is the resolved enforced CPU option of a VM on this node.
	CPU string
	// CID is the guest's vsock CID.
	CID uint32
	// ReconnectSeconds is the reconnect-delay of the snapshot's block node.
	ReconnectSeconds uint32
	// Kernel, Initramfs and Base are verified image files opened read-only.
	// Base is a standalone qcow2. None of them is ever chowned, chmodded or
	// recorded: other launches hold the same inodes.
	Kernel    *os.File
	Initramfs *os.File
	Base      *os.File
	// Vsock is an open /dev/vhost-vsock.
	Vsock *os.File
	// ControlDir and SerialLog are pinned per-attempt scratch resources with
	// the same rules as LaunchSpec's; ControlDir holds the node's lazy.sock,
	// whose inode is LazySocket.
	ControlDir *os.File
	SerialLog  *os.File
	LazySocket LazySocketID
	Limits     Limits
	Stdout     io.Writer
	Stderr     io.Writer
}

// inspectorArgs is the complete fixed argv (without argv0).
func inspectorArgs(id, cpu string, cid, reconnectSeconds uint32) []string {
	return []string{
		"-name", "guest=" + id + ",process=" + id,
		"-machine", argMachine,
		"-cpu", cpu,
		"-nodefaults", "-no-user-config", "-no-reboot",
		"-m", strconv.Itoa(InspectorMemoryMiB) + "M",
		"-smp", "1",
		"-kernel", "/proc/self/fd/3",
		"-initrd", "/proc/self/fd/4",
		"-append", inspectorAppend,
		"-blockdev", "driver=qcow2,node-name=base,read-only=on,file.driver=file,file.node-name=basefile," +
			"file.filename=/proc/self/fd/6,file.cache.direct=off,file.cache.no-flush=off",
		"-blockdev", "driver=qcow2,node-name=lazy,read-only=on,backing=base,file.driver=nbd,file.node-name=lazyfile," +
			"file.server.type=unix,file.server.path=" + GuestLazyPath + ",file.export=lazy,file.reconnect-delay=" +
			strconv.FormatUint(uint64(reconnectSeconds), 10),
		"-device", "virtio-blk-pci,drive=base,serial=bbraft-base",
		"-device", "virtio-blk-pci,drive=lazy,serial=bbraft-snapshot",
		"-device", "vhost-vsock-pci,guest-cid=" + strconv.FormatUint(uint64(cid), 10) + ",vhostfd=5",
		"-chardev", argChardev,
		"-serial", argSerial,
		"-qmp", argQMP,
		"-display", argDisplay,
		"-sandbox", SandboxPolicy,
	}
}

// launchSpec is the internal launch form. Disks stays empty: the base is
// shared and read-only, so there is no overlay to own or to record.
func (s InspectorSpec) launchSpec() LaunchSpec {
	id := InspectorID(s.Attempt)
	return LaunchSpec{
		SandboxID: id,
		Attempt:   s.Attempt,
		Binary:    s.Binary,
		Args:      inspectorArgs(id, s.CPU, s.CID, s.ReconnectSeconds),
		Files: []Descriptor{
			{Name: KernelName, File: s.Kernel},
			{Name: inspectorInitramfsName, File: s.Initramfs},
			{Name: VhostVsockName, File: s.Vsock},
			{Name: inspectorBaseName, File: s.Base},
		},
		ControlDir: s.ControlDir,
		SerialLog:  s.SerialLog,
		Limits:     s.Limits,
		Stdout:     s.Stdout,
		Stderr:     s.Stderr,
		Lazy:       true,
		LazySocket: s.LazySocket,
	}
}

func (s InspectorSpec) validate() error {
	if !validAttempt(s.Attempt) {
		return fmt.Errorf("jailer: invalid inspector attempt %q", s.Attempt)
	}
	if err := cleanAbsolute("QEMU binary", s.Binary); err != nil {
		return err
	}
	if _, err := runtimeTarget(s.Binary); err != nil {
		return err
	}
	if !validCPU(s.CPU) {
		return fmt.Errorf("jailer: unsupported inspector -cpu value %q", s.CPU)
	}
	if s.CID < 3 || s.CID == unix.VMADDR_CID_ANY {
		return fmt.Errorf("jailer: inspector vsock cid %d is reserved", s.CID)
	}
	if s.ReconnectSeconds < 1 || s.ReconnectSeconds > 3600 {
		return fmt.Errorf("jailer: inspector reconnect delay %d is outside 1..3600 seconds", s.ReconnectSeconds)
	}
	for _, d := range []struct {
		name string
		file *os.File
	}{
		{"kernel", s.Kernel}, {"initramfs", s.Initramfs}, {"base", s.Base},
	} {
		if err := checkInspectorFile(d.file); err != nil {
			return fmt.Errorf("jailer: inspector %s: %w", d.name, err)
		}
	}
	if s.Vsock == nil {
		return errors.New("jailer: inspector vhost-vsock descriptor is required")
	}
	header, isQCOW, err := readQCOWHeader(s.Base)
	if err != nil {
		return fmt.Errorf("jailer: inspector base: %w", err)
	}
	if !isQCOW || header.backingSize != 0 || header.encrypted ||
		header.incompatible&(qcowIncompatibleDirty|qcowIncompatibleCorrupt|qcowIncompatibleDataFile) != 0 {
		return errors.New("jailer: inspector base is not a clean standalone qcow2")
	}
	if s.ControlDir == nil || s.SerialLog == nil {
		return errors.New("jailer: pinned inspector control directory and serial log are required")
	}
	info, err := s.ControlDir.Stat()
	if err != nil {
		return fmt.Errorf("jailer: inspector control directory: %w", err)
	}
	if !info.IsDir() {
		return errors.New("jailer: inspector control descriptor is not a directory")
	}
	info, err = s.SerialLog.Stat()
	if err != nil {
		return fmt.Errorf("jailer: inspector serial log: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("jailer: inspector serial log is not a regular file")
	}
	if err := s.launchSpec().checkAliases(); err != nil {
		return err
	}
	if err := s.Limits.Validate(); err != nil {
		return err
	}
	if s.LazySocket == (LazySocketID{}) {
		return errors.New("jailer: an inspector needs InspectorSpec.LazySocket, the node's listener")
	}
	lazySock, err := validateControlLazyEntries(s.ControlDir, true)
	if err != nil {
		return err
	}
	if lazySock != inodeIdentity(s.LazySocket) {
		return fmt.Errorf("jailer: %s is not the node's listener (inode %d:%d, want %d:%d)",
			LazySocketName, lazySock.Dev, lazySock.Ino, s.LazySocket.Dev, s.LazySocket.Ino)
	}
	return nil
}

// checkInspectorFile requires a regular file opened read-only, so that the
// host side refuses a write whatever QEMU's own read-only=on does.
func checkInspectorFile(f *os.File) error {
	if f == nil {
		return errors.New("descriptor is required")
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("not a regular file")
	}
	mode, err := fdAccess(f)
	if err != nil {
		return err
	}
	if mode != unix.O_RDONLY {
		return errors.New("must be opened read-only")
	}
	return nil
}

// checkInspectorDevice proves the vsock descriptor is /dev/vhost-vsock.
func (m *Manager) checkInspectorDevice(f *os.File) error {
	want, err := m.roleDeviceRdev("/dev/vhost-vsock")
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return fmt.Errorf("jailer: inspector vhost-vsock: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFCHR || st.Rdev != want {
		return errors.New("jailer: inspector vsock descriptor is not /dev/vhost-vsock")
	}
	return nil
}

// StartInspector launches an inspector under InspectorID(spec.Attempt) with
// the same durable reservation, birth containment, credential drop, chroot
// and exec proof as Start, and bounds its files with InspectorLogBytes. The
// record names the control directory and the log and no target. The caller
// owns the sole Cmd.Wait and Release, exactly as for Start.
func (m *Manager) StartInspector(ctx context.Context, spec InspectorSpec) (*Child, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := spec.validate(); err != nil {
		return nil, err
	}
	if err := m.checkInspectorDevice(spec.Vsock); err != nil {
		return nil, err
	}
	return m.launchLocked(ctx, spec.launchSpec(), KindInspector, nil)
}

// SettleInspectors kills and releases every recorded inspector. A node calls
// it once at start, before it opens any: an inspector never outlives the node
// process that opened it. A live process is killed only after VerifyProcess
// proves it is the recorded one, through a pidfd, and released only after its
// exit; anything that cannot be proven is retained and reported.
func (m *Manager) SettleInspectors(ctx context.Context) (ToolReport, error) {
	return m.settleKind(ctx, KindInspector)
}
