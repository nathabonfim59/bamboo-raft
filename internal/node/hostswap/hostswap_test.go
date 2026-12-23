package hostswap

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const header = "Filename\t\t\t\tType\t\tSize\t\tUsed\t\tPriority\n"

// swapHost is a host with a plain disk sda (8:2), dm-crypt on it (dm-0), LVM
// on dm-crypt (dm-1), LVM on both (dm-2), and zram with and without a disk.
func swapHost(t *testing.T, swaps string) Host {
	t.Helper()
	dir := t.TempDir()
	write := func(name, text string) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("swaps", header+swaps)
	block := "sys/class/block/"
	write(block+"sda2/dev", "8:2\n")
	write(block+"dm-0/dm/uuid", "CRYPT-PLAIN-bbraft_swap_0a1b2c3d\n")
	write(block+"dm-0/slaves/sda2", "")
	write(block+"dm-1/dm/uuid", "LVM-abc\n")
	write(block+"dm-1/slaves/dm-0", "")
	write(block+"dm-2/dm/uuid", "LVM-def\n")
	write(block+"dm-2/slaves/dm-0", "")
	write(block+"dm-2/slaves/sda2", "")
	write(block+"zram0/backing_dev", "none\n")
	write(block+"zram1/backing_dev", "/dev/sda2\n")
	write(block+"zram2/backing_dev", "/dev/dm-0\n")
	write(block+"zram3/dev", "253:3\n")
	write(block+"cciss!c0d0/dm/uuid", "CRYPT-LUKS2-x\n")
	write("sys/dev/block/8:2/dev", "8:2\n")
	write("sys/dev/block/254:1/dm/uuid", "LVM-abc\n")
	write("sys/dev/block/254:1/slaves/dm-0", "")
	return Host{
		Swaps: filepath.Join(dir, "swaps"),
		Sys:   filepath.Join(dir, "sys"),
		FileDevice: func(path string) (string, error) {
			switch path {
			case "/swapfile", "/swap file":
				return "8:2", nil
			case "/crypt/swapfile":
				return "254:1", nil
			case "/btrfs/swapfile":
				return "0:38", nil
			}
			return "", errors.New("no such file")
		},
	}
}

func TestUnprotected(t *testing.T) {
	for _, tc := range []struct{ name, path, kind, want string }{
		{"partition", "/dev/sda2", "partition", "/dev/sda2"},
		{"dm-crypt", "/dev/dm-0", "partition", ""},
		{"LVM on dm-crypt", "/dev/dm-1", "partition", ""},
		{"LVM on dm-crypt and a plain disk", "/dev/dm-2", "partition", "/dev/dm-2"},
		{"device in a subdirectory", "/dev/cciss/c0d0", "partition", ""},
		{"unknown device", "/dev/sdz9", "partition", "/dev/sdz9"},
		{"zram", "/dev/zram0", "partition", ""},
		{"zram with a plain disk behind it", "/dev/zram1", "partition", "/dev/zram1"},
		{"zram with dm-crypt behind it", "/dev/zram2", "partition", ""},
		{"zram without writeback", "/dev/zram3", "partition", ""},
		{"file on a plain disk", "/swapfile", "file", "/swapfile"},
		{"file with a blank in its name", `/swap\040file`, "file", "/swap file"},
		{"file on an encrypted file system", "/crypt/swapfile", "file", ""},
		{"file on btrfs, which hides its disks", "/btrfs/swapfile", "file", "/btrfs/swapfile"},
		{"deleted file", `/gone\040(deleted)`, "file", "/gone (deleted)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := swapHost(t, tc.path+"\t"+tc.kind+"\t4194300\t0\t10\n").Unprotected()
			if err != nil {
				t.Fatal(err)
			}
			if strings.Join(got, "|") != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestUnprotectedSeveralAndNone(t *testing.T) {
	got, err := swapHost(t, "/swapfile file 1 0 10\n/dev/dm-0 partition 1 0 10\n/dev/sda2 partition 1 0 10\n").Unprotected()
	if want := []string{"/dev/sda2", "/swapfile"}; err != nil || !slices.Equal(got, want) {
		t.Errorf("got %q, %v, want %q", got, err, want)
	}
	if got, err := swapHost(t, "").Unprotected(); err != nil || len(got) != 0 {
		t.Errorf("without swap: got %q, %v", got, err)
	}
	if _, err := (Host{Swaps: filepath.Join(t.TempDir(), "none")}).Unprotected(); err == nil {
		t.Error("a list that cannot be read gave no error")
	}
}

// TestSystemSwap compares the running host with BBRAFT_TEST_HOST_SWAP, a comma
// separated list or "none". The swap role's VM test (vm.py) sets it.
func TestSystemSwap(t *testing.T) {
	want := os.Getenv("BBRAFT_TEST_HOST_SWAP")
	if want == "" {
		t.Skip("BBRAFT_TEST_HOST_SWAP is not set")
	}
	got, err := System().Unprotected()
	if err != nil {
		t.Fatal(err)
	}
	if s := cmp.Or(strings.Join(got, ","), "none"); !slices.Equal(slices.Sorted(strings.SplitSeq(want, ",")), got) && s != want {
		t.Errorf("unprotected swap %s, want %s", s, want)
	}
}

func TestFileDevice(t *testing.T) {
	dev, err := System().FileDevice(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Skip("no mountinfo:", err)
	}
	if !strings.Contains(string(mounts), " "+dev+" ") {
		t.Errorf("device %s is in no line of mountinfo", dev)
	}
}

// lockedBuffer is a log that a test reads while the watcher runs.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestWatchWarnsOncePerChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := swapHost(t, "/dev/sda2 partition 1 0 10\n")
		var out lockedBuffer
		ctx, cancel := context.WithCancel(t.Context())
		go h.Watch(ctx, slog.New(slog.NewTextHandler(&out, nil)), time.Hour)

		expect := func(when string, warnings, infos int) {
			t.Helper()
			synctest.Wait()
			if w, i := strings.Count(out.String(), "level=WARN"), strings.Count(out.String(), "level=INFO"); w != warnings || i != infos {
				t.Errorf("%s: %d warnings and %d infos, want %d and %d\n%s", when, w, i, warnings, infos, out.String())
			}
		}
		set := func(swaps string) {
			t.Helper()
			if err := os.WriteFile(h.Swaps, []byte(header+swaps), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		expect("at the start", 1, 0)
		time.Sleep(5 * time.Hour)
		expect("unchanged", 1, 0)
		set("/dev/sda2 partition 1 0 10\n/swapfile file 1 0 10\n")
		time.Sleep(time.Hour)
		expect("with a new swap file", 2, 0)
		set("/dev/dm-0 partition 1 0 10\n")
		time.Sleep(time.Hour)
		expect("encrypted", 2, 1)
		if err := os.Remove(h.Swaps); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Hour)
		expect("not readable", 3, 1)
		cancel()
		synctest.Wait()
	})
}
