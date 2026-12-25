package guest

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mdlayher/vsock"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/grpclog"
)

// The inspector's boot. In a snapshot inspector (nodev1.OpenInspector) this
// binary is /init of images/build_inspector.sh's archive: PID 1 of a VM with
// two read-only disks, a vsock and nothing else. It mounts the disks and
// serves until the node kills the VM. The disk it mounts was written by a
// sandbox's root, so this VM's kernel is the one thing that parses it.
const (
	inspectInit = "/init"

	inspectBaseDir = "/base"
	inspectSnapDir = "/snap"
	inspectModules = "/modules"
	inspectList    = "/modules.list"

	// The disks' virtio serials (qemu.InspectorArgs).
	inspectBaseSerial = "bbraft-base"
	inspectSnapSerial = "bbraft-snapshot"

	// inspectPort is the agent's fixed vsock port.
	inspectPort = 10789

	inspectDiskWait     = 10 * time.Second
	inspectModulePasses = 5
	// inspectOpenFiles allows two descriptors for each level of a path of
	// maxInspectPathBytes, for several walks at once.
	inspectOpenFiles = 65536

	inspectMountFlags = unix.MS_RDONLY | unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC
)

// InspectorRequested reports whether this process is the PID 1 of an
// inspector. In a sandbox PID 1 is systemd, so the mode cannot be reached
// there.
func InspectorRequested() bool { return inspectorRequested(os.Getpid(), os.Args) }

func inspectorRequested(pid int, args []string) bool {
	return pid == 1 && len(args) > 0 && args[0] == inspectInit
}

// InspectorMain runs the inspector and never returns. On a fatal error it
// writes one line on the console and exits: a PID 1 that ends panics the
// kernel, which ends the VM.
func InspectorMain(version string) {
	err := runInspector(version)
	fmt.Fprintln(os.Stderr, "bbraft-guest: inspector:", err)
	time.Sleep(200 * time.Millisecond) // the serial port is slow
	os.Exit(1)
}

// runInspector boots and serves; it returns only with an error. Its errors
// name nothing of the snapshot: they go to a log on the host.
func runInspector(version string) error {
	for _, m := range []struct{ src, dst string }{{"proc", "/proc"}, {"sysfs", "/sys"}, {"devtmpfs", "/dev"}} {
		if err := unix.Mount(m.src, m.dst, m.src, unix.MS_NOSUID|unix.MS_NOEXEC, ""); err != nil {
			return fmt.Errorf("mount %s: %w", m.dst, err)
		}
	}
	if err := inspectConsole(); err != nil {
		return err
	}
	// Only a fatal error may reach the console: not the gRPC library's log,
	// and not the kernel's, whose file system errors can name files.
	grpclog.SetLoggerV2(grpclog.NewLoggerV2(io.Discard, io.Discard, io.Discard))
	if err := os.WriteFile("/proc/sys/kernel/printk", []byte("1\n"), 0); err != nil {
		return fmt.Errorf("quiet the kernel log: %w", err)
	}
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &unix.Rlimit{Cur: inspectOpenFiles, Max: inspectOpenFiles}); err != nil {
		return fmt.Errorf("raise the open file limit: %w", err)
	}
	if err := loadInspectModules(inspectList, inspectModules, func(f *os.File) error {
		return unix.FinitModule(int(f.Fd()), "", 0)
	}); err != nil {
		return err
	}
	disks, err := findInspectDisks("/sys/block", "/dev", inspectDiskWait)
	if err != nil {
		return err
	}
	for _, d := range []struct{ serial, dir string }{{inspectBaseSerial, inspectBaseDir}, {inspectSnapSerial, inspectSnapDir}} {
		if err := mountInspectDisk(disks[d.serial], d.dir); err != nil {
			return fmt.Errorf("disk %s: %w", d.serial, err)
		}
	}
	ln, err := vsock.ListenContextID(unix.VMADDR_CID_ANY, inspectPort, nil)
	if err != nil {
		return fmt.Errorf("listen on vsock port %d: %w", inspectPort, err)
	}
	srv := grpc.NewServer()
	registerInspector(srv, version, inspectBaseDir, inspectSnapDir)
	if err := srv.Serve(ln); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return errors.New("the server stopped")
}

// inspectConsole makes /dev/console this process's standard files: PID 1 of an
// initramfs can start without any. The descriptors are never closed.
func inspectConsole() error {
	fd, err := unix.Open("/dev/console", unix.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		return fmt.Errorf("open the console: %w", err)
	}
	for std := range 3 {
		if std == fd {
			continue
		}
		if err := unix.Dup3(fd, std, 0); err != nil {
			return fmt.Errorf("open the console as descriptor %d: %w", std, err)
		}
	}
	return nil
}

// loadInspectModules loads every module file of list, from dir. The list has
// dependencies first, but a failed module is tried again after the others, so
// that the order is a help and not a need. One that is there already is fine;
// one that never loads is an error.
func loadInspectModules(list, dir string, load func(*os.File) error) error {
	b, err := os.ReadFile(list)
	if err != nil {
		return fmt.Errorf("read the module list: %w", err)
	}
	pending := strings.Fields(string(b))
	var errs []error
	for range inspectModulePasses {
		var failed []string
		errs = nil
		for _, name := range pending {
			if err := loadInspectModule(filepath.Join(dir, filepath.Base(name)), load); err != nil {
				failed = append(failed, name)
				errs = append(errs, fmt.Errorf("load module %s: %w", name, err))
			}
		}
		if len(failed) == 0 {
			return nil
		}
		if len(failed) == len(pending) {
			break // nothing changed: another pass would not either
		}
		pending = failed
	}
	return errors.Join(errs...)
}

func loadInspectModule(path string, load func(*os.File) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := load(f); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	return nil
}

// findInspectDisks waits for the two disks and returns their device paths by
// serial. The kernel's names say nothing: they follow the probe order.
func findInspectDisks(sysBlock, dev string, wait time.Duration) (map[string]string, error) {
	found := map[string]string{}
	for deadline := time.Now().Add(wait); ; time.Sleep(5 * time.Millisecond) {
		// The directory can be missing until the first disk shows up.
		entries, _ := os.ReadDir(sysBlock)
		for _, e := range entries {
			b, err := os.ReadFile(filepath.Join(sysBlock, e.Name(), "serial"))
			if err != nil {
				continue // not a virtio disk, or not ready
			}
			serial := strings.TrimSpace(string(b))
			if serial != inspectBaseSerial && serial != inspectSnapSerial {
				continue
			}
			// The device node comes a moment after the sysfs entry.
			node := filepath.Join(dev, e.Name())
			if _, err := os.Stat(node); err == nil {
				found[serial] = node
			}
		}
		if len(found) == 2 {
			return found, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("found %d of the 2 disks", len(found))
		}
	}
}

// mountInspectDisk mounts the ext4 file system of a disk read-only, without
// replaying its journal, once the kernel says that the disk itself is
// read-only too: QEMU's side of the guarantee.
func mountInspectDisk(disk, dir string) error {
	f, err := os.Open(disk)
	if err != nil {
		return err
	}
	ro, err := unix.IoctlGetInt(int(f.Fd()), unix.BLKROGET)
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("ask whether it is read-only: %w", err)
	}
	if ro == 0 {
		return errors.New("it is writable; refusing it")
	}
	if err := unix.Mount(disk, dir, "ext4", inspectMountFlags, "noload"); err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	return nil
}
