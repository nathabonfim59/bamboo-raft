// Package hostswap finds active swap of the host that is not encrypted. Guest
// RAM can reach the host's swap, and it holds the secrets of the sandboxes.
package hostswap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Host is where swap is looked up.
type Host struct {
	// Swaps is the kernel's list of active swap, /proc/swaps.
	Swaps string
	// Sys is the mount point of sysfs, /sys.
	Sys string
	// FileDevice returns the device number, as "major:minor", of the file
	// system that holds a swap file.
	FileDevice func(path string) (string, error)
}

// System is the running host.
func System() Host {
	return Host{Swaps: "/proc/swaps", Sys: "/sys", FileDevice: fileDevice}
}

func fileDevice(path string) (string, error) {
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		return "", fmt.Errorf("stat %s: %w", path, err)
	}
	major := (st.Dev>>8)&0xfff | (st.Dev>>32)&^0xfff
	minor := st.Dev&0xff | (st.Dev>>12)&^0xff
	return fmt.Sprintf("%d:%d", uint32(major), uint32(minor)), nil
}

// Unprotected returns the active swaps, sorted, whose pages can reach a disk
// without encryption. Swap on dm-crypt and zram without a backing device are
// protected. A swap that cannot be judged is not.
func (h Host) Unprotected() ([]string, error) {
	b, err := os.ReadFile(h.Swaps)
	if err != nil {
		return nil, fmt.Errorf("hostswap: %w", err)
	}
	var out []string
	for i, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		f := strings.Fields(line)
		if i == 0 || len(f) < 2 { // the first line is the header
			continue
		}
		if path := unescape(f[0]); !h.protected(path, f[1]) {
			out = append(out, path)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (h Host) protected(path, kind string) bool {
	if kind != "partition" {
		dev, err := h.FileDevice(path)
		return err == nil && h.encrypted(filepath.Join(h.Sys, "dev/block", dev))
	}
	dir := h.device(path)
	if strings.HasPrefix(filepath.Base(dir), "zram") {
		backing, err := os.ReadFile(filepath.Join(dir, "backing_dev"))
		if errors.Is(err, os.ErrNotExist) {
			return true // a kernel without zram writeback
		}
		name := strings.TrimSpace(string(backing))
		return err == nil && (name == "none" || h.encrypted(h.device(name)))
	}
	return h.encrypted(dir)
}

// device returns the sysfs directory of a block device node.
func (h Host) device(path string) string {
	name := strings.ReplaceAll(strings.TrimPrefix(path, "/dev/"), "/", "!")
	return filepath.Join(h.Sys, "class/block", name)
}

// encrypted reports whether everything written to the block device at the
// sysfs directory dir passes through dm-crypt, in it or in all devices below.
func (h Host) encrypted(dir string) bool {
	if b, err := os.ReadFile(filepath.Join(dir, "dm/uuid")); err == nil && strings.HasPrefix(string(b), "CRYPT-") {
		return true
	}
	below, err := os.ReadDir(filepath.Join(dir, "slaves"))
	if err != nil || len(below) == 0 {
		return false
	}
	return !slices.ContainsFunc(below, func(d os.DirEntry) bool {
		return !h.encrypted(filepath.Join(h.Sys, "class/block", d.Name()))
	})
}

// unescape undoes the octal escapes of /proc/swaps.
func unescape(s string) string {
	var b strings.Builder
	for {
		before, after, found := strings.Cut(s, `\`)
		b.WriteString(before)
		if !found {
			return b.String()
		}
		if n, err := strconv.ParseUint(after[:min(3, len(after))], 8, 8); err == nil && len(after) >= 3 {
			b.WriteByte(byte(n))
			s = after[3:]
			continue
		}
		b.WriteByte('\\')
		s = after
	}
}

// Watch logs a warning when swap is not encrypted: once at the start, and
// again each time the set of such swaps changes. It returns when ctx ends.
func (h Host) Watch(ctx context.Context, log *slog.Logger, every time.Duration) {
	var last []string
	failed := false
	for tick := time.Tick(every); ; {
		now, err := h.Unprotected()
		switch {
		case err != nil:
			if !failed {
				log.Warn("cannot tell whether the host's swap is encrypted", "err", err)
			}
		case !slices.Equal(now, last):
			if len(now) > 0 {
				log.Warn("the host's swap is not encrypted: guest memory, with the secrets in it, can be written to disk in plain; "+
					"run the swap role or turn this swap off", "swap", now)
			} else {
				log.Info("no unencrypted host swap is active any more")
			}
			last = now
		}
		failed = err != nil
		select {
		case <-ctx.Done():
			return
		case <-tick:
		}
	}
}
