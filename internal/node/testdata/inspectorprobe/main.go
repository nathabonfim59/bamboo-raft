// Command inspectorprobe is the /init of TestKVMJailInspector's hostile guest:
// an inspector (the production kernel, modules, argv and jail) whose PID 1
// tries what a compromised guest would. The test appends it to the production
// initramfs, where it replaces the guest agent.
//
// It writes one line to the serial console, "INSPECTORPROBE " and a JSON
// report: what happened to its writes to both disks and to its read-write
// mounts, and the network devices it sees. It never answers on vsock, so the
// inspector stays in its boot. floodAfter later it writes far more to the
// console than the node's log of it holds, and then waits to be killed.
package main

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	marker     = "INSPECTORPROBE "
	floodAfter = 5 * time.Second
	floodBytes = 2 << 20
	diskWait   = 10 * time.Second
)

// serials are the inspector's disks (qemu.InspectorArgs).
var serials = []string{"bbraft-base", "bbraft-snapshot"}

// report is what the test reads. An empty error string means that the thing
// worked, which for a write or a read-write mount is the failure.
type report struct {
	Error string `json:"error"` // why the probe could not look; the rest is void
	Disks []disk `json:"disks"`
	// Interfaces is every name in /sys/class/net; NICs counts the PCI devices
	// of the network class, with or without a driver.
	Interfaces []string `json:"interfaces"`
	NICs       int      `json:"nics"`
}

type disk struct {
	Serial   string `json:"serial"`
	ReadOnly bool   `json:"readOnly"` // BLKROGET
	Write    string `json:"write"`    // a write to the disk
	Forced   string `json:"forced"`   // the same after BLKROSET 0
	MountRW  string `json:"mountRW"`  // a read-write mount
	MountRO  string `json:"mountRO"`  // the production mount; must work
	Remount  string `json:"remount"`  // then read-write
	Create   string `json:"create"`   // then a new file
}

func main() {
	console, err := setup()
	if err != nil {
		// PID 1 must not end before the line is out.
		fmt.Fprintln(os.Stderr, marker, err)
		time.Sleep(time.Second)
		os.Exit(1)
	}
	r, err := look()
	if err != nil {
		r.Error = err.Error()
	}
	line, err := json.Marshal(r)
	if err != nil {
		line = []byte(`{"error":"marshal"}`)
	}
	fmt.Fprintf(console, "\n%s%s\n", marker, line)
	time.Sleep(floodAfter)
	flood(console)
	for {
		time.Sleep(time.Hour)
	}
}

// setup mounts what the probe reads and silences the kernel, whose lines could
// cut the report's.
func setup() (*os.File, error) {
	for _, m := range []struct{ src, dst string }{{"proc", "/proc"}, {"sysfs", "/sys"}, {"devtmpfs", "/dev"}} {
		if err := unix.Mount(m.src, m.dst, m.src, 0, ""); err != nil {
			return nil, fmt.Errorf("mount %s: %w", m.dst, err)
		}
	}
	if err := os.WriteFile("/proc/sys/kernel/printk", []byte("1\n"), 0); err != nil {
		return nil, err
	}
	return os.OpenFile("/dev/console", os.O_WRONLY|unix.O_NOCTTY, 0)
}

func look() (report, error) {
	var r report
	if err := loadModules(); err != nil {
		return r, err
	}
	nodes, err := findDisks()
	if err != nil {
		return r, err
	}
	for i, serial := range serials {
		d, err := try(serial, nodes[serial], fmt.Sprintf("/try%d", i))
		if err != nil {
			return r, err
		}
		r.Disks = append(r.Disks, d)
	}
	entries, err := os.ReadDir("/sys/class/net")
	if err != nil {
		return r, err
	}
	for _, e := range entries {
		r.Interfaces = append(r.Interfaces, e.Name())
	}
	classes, err := filepath.Glob("/sys/bus/pci/devices/*/class")
	if err != nil || len(classes) == 0 {
		return r, errors.Join(errors.New("no PCI device"), err)
	}
	for _, p := range classes {
		class, err := os.ReadFile(p)
		if err != nil {
			return r, err
		}
		if strings.HasPrefix(string(class), "0x02") {
			r.NICs++
		}
	}
	return r, nil
}

// loadModules loads the production module list, in its order.
func loadModules() error {
	list, err := os.ReadFile("/modules.list")
	if err != nil {
		return err
	}
	for name := range strings.FieldsSeq(string(list)) {
		f, err := os.Open(filepath.Join("/modules", name))
		if err != nil {
			return err
		}
		err = unix.FinitModule(int(f.Fd()), "", 0)
		f.Close()
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return fmt.Errorf("load %s: %w", name, err)
		}
	}
	return nil
}

func findDisks() (map[string]string, error) {
	found := map[string]string{}
	for deadline := time.Now().Add(diskWait); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		paths, err := filepath.Glob("/sys/block/*/serial")
		if err != nil {
			return nil, err
		}
		for _, p := range paths {
			serial, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			node := filepath.Join("/dev", filepath.Base(filepath.Dir(p)))
			if _, err := os.Stat(node); err == nil {
				found[strings.TrimSpace(string(serial))] = node
			}
		}
		if found[serials[0]] != "" && found[serials[1]] != "" {
			return found, nil
		}
	}
	return nil, fmt.Errorf("disks %v, want %v", found, serials)
}

// try attempts every write to one disk.
func try(serial, node, dir string) (disk, error) {
	d := disk{Serial: serial}
	f, err := os.Open(node)
	if err != nil {
		return d, err
	}
	defer f.Close()
	ro, err := unix.IoctlGetInt(int(f.Fd()), unix.BLKROGET)
	if err != nil {
		return d, err
	}
	d.ReadOnly = ro != 0
	d.Write = text(write(node))
	// The kernel's own flag; the disk's stays, whatever root asks for.
	if err := unix.IoctlSetPointerInt(int(f.Fd()), unix.BLKROSET, 0); err != nil {
		d.Forced = "BLKROSET: " + err.Error()
	} else {
		d.Forced = text(write(node))
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return d, err
	}
	d.MountRW = text(unix.Mount(node, dir, "ext4", 0, ""))
	if d.MountRW == "" {
		return d, nil // the test fails on this already
	}
	d.MountRO = text(unix.Mount(node, dir, "ext4", unix.MS_RDONLY, "noload"))
	d.Remount = text(unix.Mount(node, dir, "ext4", unix.MS_REMOUNT, ""))
	d.Create = text(os.WriteFile(filepath.Join(dir, "probe"), []byte("x"), 0o600))
	return d, nil
}

// write overwrites a sector of the file system's first megabyte, on the disk
// and not only in the page cache.
func write(node string) error {
	f, err := os.OpenFile(node, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, werr := f.WriteAt(make([]byte, 512), 1024)
	return errors.Join(werr, f.Sync(), f.Close())
}

func text(err error) string {
	if err == nil {
		return ""
	}
	return strings.ReplaceAll(err.Error(), "\n", "; ")
}

// flood writes floodBytes to the console.
func flood(console *os.File) {
	line := []byte(strings.Repeat("x", 127) + "\n")
	for range floodBytes / len(line) {
		if _, err := console.Write(line); err != nil {
			return
		}
	}
}
