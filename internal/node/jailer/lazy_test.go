package jailer

import (
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"golang.org/x/sys/unix"
)

// These tests need no privilege, KVM or QEMU: they exercise the argv grammar
// and the control-directory check of LaunchSpec.Lazy, and the lazy.sock
// hand-over through the chownLazy seam.

// jailerLazyPairs is the accepted lazy -blockdev as ordered key=value pairs,
// naming previous as its backing.
func jailerLazyPairs(previous string) []string {
	return []string{
		"driver=qcow2", "node-name=lazy", "read-only=on", "backing=" + previous,
		"file.driver=nbd", "file.node-name=lazyfile", "file.server.type=unix",
		"file.server.path=" + GuestLazyPath, "file.export=lazy", "file.reconnect-delay=30",
	}
}

// jailerLazySpec is a two-layer qcow2 chain (base, overlay) with Lazy set and
// the accepted argv for it.
func jailerLazySpec(t *testing.T) (LaunchSpec, []bool) {
	t.Helper()
	spec := jailerSpec(t, jailerArgvID, jailerQCOW("", 0), jailerQCOW("stored/base", 0))
	qcow := []bool{true, true}
	spec.Lazy = true
	spec.Args = jailerLazyInsert(spec.Args, strings.Join(jailerLazyPairs("disk0"), ","), "lazy")
	return spec, qcow
}

// jailerBlockdevPositions returns the index of the value of every -blockdev.
func jailerBlockdevPositions(args []string) []int {
	var out []int
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "-blockdev" {
			out = append(out, i+1)
		}
	}
	return out
}

// jailerLazyInsert adds lazy as a -blockdev directly before the last one (the
// overlay) and makes the overlay's backing nodeName.
func jailerLazyInsert(args []string, lazy, overlayBacking string) []string {
	pos := jailerBlockdevPositions(args)
	last := pos[len(pos)-1]
	out := slices.Clone(args)
	out[last] = strings.Replace(out[last], "backing=disk0", "backing="+overlayBacking, 1)
	return slices.Insert(out, last-1, "-blockdev", lazy)
}

func TestValidateLazyArgs(t *testing.T) {
	spec, qcow := jailerLazySpec(t)
	good := spec.Args
	lazyAt := jailerBlockdevPositions(good)[1] // base, lazy, overlay

	// withLazy rewrites the lazy value's pairs.
	withLazy := func(mutate func(pairs []string) []string) []string {
		out := slices.Clone(good)
		out[lazyAt] = strings.Join(mutate(jailerLazyPairs("disk0")), ",")
		return out
	}
	replace := func(key, value string) []string {
		return withLazy(func(pairs []string) []string {
			i := slices.IndexFunc(pairs, func(p string) bool { return strings.HasPrefix(p, key+"=") })
			if i < 0 {
				t.Fatalf("no key %q", key)
			}
			pairs[i] = key + "=" + value
			return pairs
		})
	}
	drop := func(key string) []string {
		return withLazy(func(pairs []string) []string {
			return slices.DeleteFunc(pairs, func(p string) bool { return strings.HasPrefix(p, key+"=") })
		})
	}
	lazyValue := strings.Join(jailerLazyPairs("disk0"), ",")
	overlayAt := jailerBlockdevPositions(good)[2]
	noLazy := jailerSpec(t, jailerArgvID, jailerQCOW("", 0), jailerQCOW("stored/base", 0))
	oneDisk := jailerSpec(t, jailerArgvID)
	oneDisk.Lazy = true
	// plain is the two-layer argv without the node, under a Lazy spec.
	plain := jailerSpec(t, jailerArgvID, jailerQCOW("", 0), jailerQCOW("stored/base", 0))
	// collide names the base node "lazy", which the lazy node also takes.
	collide := slices.Clone(good)
	baseAt := jailerBlockdevPositions(good)[0]
	collide[baseAt] = strings.Replace(collide[baseAt], "node-name=disk0", "node-name=lazy", 1)
	collide[lazyAt] = strings.Replace(collide[lazyAt], "backing=disk0", "backing=lazy", 1)

	tests := []struct {
		name   string
		spec   *LaunchSpec
		args   []string
		reason string // empty: accepted
	}{
		{name: "lazy node accepted", args: good},
		{name: "reconnect delay 1", args: replace("file.reconnect-delay", "1")},
		{name: "reconnect delay 3600", args: replace("file.reconnect-delay", "3600")},

		// One wrong value per key.
		{name: "driver raw", args: replace("driver", "raw"), reason: "driver"},
		{name: "driver file", args: replace("driver", "file"), reason: "driver"},
		{name: "node-name other", args: replace("node-name", "lazy2"), reason: "node-name"},
		{name: "read-only off", args: replace("read-only", "off"), reason: "read-only"},
		{name: "backing other", args: replace("backing", "disk1"), reason: "backing"},
		{name: "backing empty", args: replace("backing", ""), reason: "backing"},
		{name: "file.driver file", args: replace("file.driver", "file"), reason: "file.driver"},
		{name: "file.node-name other", args: replace("file.node-name", "lazyfile2"), reason: "file.node-name"},
		{name: "file.server.type inet", args: replace("file.server.type", "inet"), reason: "file.server.type"},
		{name: "file.server.type fd", args: replace("file.server.type", "fd"), reason: "file.server.type"},
		{name: "file.export other", args: replace("file.export", "base"), reason: "file.export"},
		{name: "file.export empty", args: replace("file.export", ""), reason: "file.export"},

		// file.server.path variants.
		{name: "path qmp socket", args: replace("file.server.path", "/control/qmp.sock"), reason: "file.server.path"},
		{name: "path dotdot", args: replace("file.server.path", "/control/../x"), reason: "file.server.path"},
		{name: "path relative", args: replace("file.server.path", "control/lazy.sock"), reason: "file.server.path"},
		{name: "path trailing slash", args: replace("file.server.path", "/control/lazy.sock/"), reason: "file.server.path"},
		{name: "path host", args: replace("file.server.path", "/run/bbraft/lazy.sock"), reason: "file.server.path"},
		{name: "path empty", args: replace("file.server.path", ""), reason: "file.server.path"},

		// file.reconnect-delay variants.
		{name: "delay 0", args: replace("file.reconnect-delay", "0"), reason: "file.reconnect-delay"},
		{name: "delay 3601", args: replace("file.reconnect-delay", "3601"), reason: "file.reconnect-delay"},
		{name: "delay negative", args: replace("file.reconnect-delay", "-1"), reason: "file.reconnect-delay"},
		{name: "delay exponent", args: replace("file.reconnect-delay", "1e3"), reason: "file.reconnect-delay"},
		{name: "delay leading space", args: replace("file.reconnect-delay", " 5"), reason: "file.reconnect-delay"},
		{name: "delay leading zero", args: replace("file.reconnect-delay", "05"), reason: "file.reconnect-delay"},
		{name: "delay plus", args: replace("file.reconnect-delay", "+5"), reason: "file.reconnect-delay"},
		{name: "delay empty", args: replace("file.reconnect-delay", ""), reason: "file.reconnect-delay"},
		{name: "delay huge", args: replace("file.reconnect-delay", "99999999999"), reason: "file.reconnect-delay"},

		// One missing required key each.
		{name: "missing driver", args: drop("driver"), reason: "requires driver"},
		{name: "missing node-name", args: drop("node-name"), reason: "requires node-name"},
		{name: "missing read-only", args: drop("read-only"), reason: "requires read-only"},
		{name: "missing backing", args: drop("backing"), reason: "requires backing"},
		{name: "missing file.driver", args: drop("file.driver"), reason: "file.driver"},
		{name: "missing file.node-name", args: drop("file.node-name"), reason: "requires file.node-name"},
		{name: "missing file.server.type", args: drop("file.server.type"), reason: "requires file.server.type"},
		{name: "missing file.server.path", args: drop("file.server.path"), reason: "requires file.server.path"},
		{name: "missing file.export", args: drop("file.export"), reason: "requires file.export"},
		{name: "missing file.reconnect-delay", args: drop("file.reconnect-delay"), reason: "requires file.reconnect-delay"},

		// Unknown or duplicated keys.
		{name: "unknown key", args: withLazy(func(p []string) []string { return append(p, "file.timeout=5") }), reason: "file.timeout"},
		{name: "tls creds", args: withLazy(func(p []string) []string { return append(p, "file.tls-creds=x") }), reason: "file.tls-creds"},
		{name: "host key", args: withLazy(func(p []string) []string { return append(p, "file.server.host=127.0.0.1") }), reason: "file.server.host"},
		{name: "cache key", args: withLazy(func(p []string) []string { return append(p, "cache.direct=on") }), reason: "cache.direct"},
		{name: "repeated key", args: withLazy(func(p []string) []string { return append(p, "file.export=lazy") }), reason: "repeats key"},

		// Structure.
		{name: "two lazy nodes", args: slices.Insert(slices.Clone(good), lazyAt-1, "-blockdev",
			strings.Replace(strings.Replace(lazyValue, "node-name=lazy,", "node-name=lazy2,", 1), "lazyfile", "lazyfile2", 1)), reason: "more than once"},
		{name: "lazy after the overlay", args: func() []string {
			out := slices.Clone(good)
			out[lazyAt], out[overlayAt] = out[overlayAt], out[lazyAt]
			return out
		}(), reason: "directly before the overlay"},
		{name: "lazy first", args: func() []string {
			out := slices.Clone(good)
			out[lazyAt], out[jailerBlockdevPositions(good)[0]] = out[jailerBlockdevPositions(good)[0]], out[lazyAt]
			return out
		}(), reason: "directly before the overlay"},
		{name: "Lazy without the node", args: plain.Args, reason: "requires the lazy -blockdev"},
		{name: "overlay still backs on base", args: func() []string {
			out := slices.Clone(good)
			out[overlayAt] = strings.Replace(out[overlayAt], "backing=lazy", "backing=disk0", 1)
			return out
		}(), reason: "backing"},
		{name: "overlay without backing", args: func() []string {
			out := slices.Clone(good)
			out[overlayAt] = strings.Replace(out[overlayAt], ",backing=lazy", "", 1)
			return out
		}(), reason: "backing"},
		{name: "lazy node named like a disk", args: collide, reason: "used twice"},
		{name: "wrong count: extra plain blockdev", args: slices.Insert(slices.Clone(good), lazyAt-1, "-blockdev", good[jailerBlockdevPositions(good)[0]]), reason: "-blockdev options for 2 disks"},
		{name: "wrong count: overlay only", args: slices.Delete(slices.Clone(good), jailerBlockdevPositions(good)[0]-1, jailerBlockdevPositions(good)[0]+1), reason: "-blockdev options for 2 disks"},
		{name: "lazyfile collides with a disk node", args: func() []string {
			out := slices.Clone(good)
			p := jailerBlockdevPositions(good)[0]
			out[p] = strings.Replace(out[p], "file.node-name=file0", "file.node-name=lazyfile", 1)
			return out
		}(), reason: "used twice"},
		{name: "node without Lazy", spec: &noLazy, args: jailerLazyInsert(noLazy.Args, lazyValue, "lazy"), reason: "requires LaunchSpec.Lazy"},
		{name: "Lazy with one disk", spec: &oneDisk, args: oneDisk.Args, reason: "needs a base disk"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, q := spec, qcow
			if tt.spec != nil {
				s = *tt.spec
				q = make([]bool, len(s.Disks))
				for i := range q {
					q[i] = len(s.Disks) > 1
				}
			}
			s.Args = tt.args
			err := validateArgs(s, q)
			switch {
			case tt.reason == "" && err != nil:
				t.Fatalf("validateArgs: %v", err)
			case tt.reason != "" && err == nil:
				t.Fatalf("validateArgs accepted; want an error naming %q", tt.reason)
			case tt.reason != "" && !strings.Contains(err.Error(), tt.reason):
				t.Fatalf("validateArgs error = %v, want it to name %q", err, tt.reason)
			}
		})
	}
}

// TestValidateLazyMaintenanceArgs checks the maintenance form accepts the
// same extra node, and only with Lazy.
func TestValidateLazyMaintenanceArgs(t *testing.T) {
	spec := jailerMaintSpec(t, jailerArgvID, jailerQCOW("", 0), jailerQCOW("stored/base", 0))
	qcow := []bool{true, true}
	lazy := strings.Join(jailerLazyPairs("disk0"), ",")
	args := jailerLazyInsert(spec.Args, lazy, "lazy")

	spec.Lazy = true
	spec.Args = args
	if err := validateArgs(spec, qcow); err != nil {
		t.Fatalf("maintenance with the lazy node: %v", err)
	}
	spec.Lazy = false
	err := validateArgs(spec, qcow)
	if err == nil || !strings.Contains(err.Error(), "requires LaunchSpec.Lazy") {
		t.Fatalf("maintenance lazy node without Lazy: %v", err)
	}
	spec.Lazy = true
	spec.Args = jailerLazyInsert(spec.Args, "driver=raw", "lazy")
	if err := validateArgs(spec, qcow); err == nil {
		t.Fatal("maintenance accepted a second extra node")
	}
}

// TestValidateArgvRefusesLazy: the recovery validators take no Lazy, so a
// lazy argv is refused by them (it must not slip through as a plain VM).
func TestValidateArgvRefusesLazy(t *testing.T) {
	spec, _ := jailerLazySpec(t)
	err := ValidateArgv(jailerArgvID, spec.Args, spec.Disks)
	if err == nil {
		t.Fatal("ValidateArgv accepted a lazy argv")
	}
}

// jailerLazyEntry is one control directory entry a test creates.
type jailerLazyEntry struct {
	name string
	make func(t *testing.T, p string)
	mode os.FileMode // applied when nonzero, following links
}

func jailerLazyControl(t *testing.T, entries ...jailerLazyEntry) *os.File {
	t.Helper()
	dir := t.TempDir()
	for _, e := range entries {
		p := filepath.Join(dir, e.name)
		e.make(t, p)
		if e.mode != 0 {
			if err := os.Chmod(p, e.mode); err != nil {
				t.Fatal(err)
			}
		}
	}
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func jailerListen(t *testing.T, p string) {
	t.Helper()
	l, err := net.Listen("unix", p)
	if err != nil {
		t.Skipf("cannot create a unix socket: %v", err)
	}
	// The listener's close would unlink the socket; the test needs it kept.
	l.(*net.UnixListener).SetUnlinkOnClose(false)
	t.Cleanup(func() { l.Close() })
}

func TestValidateLazyControlEntries(t *testing.T) {
	sock := func(t *testing.T, p string) { jailerListen(t, p) }
	file := func(t *testing.T, p string) {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	serial := jailerLazyEntry{name: "serial.log", make: file}
	tests := []struct {
		name    string
		entries []jailerLazyEntry
		lazy    bool
		reason  string
	}{
		{name: "lazy socket accepted", lazy: true,
			entries: []jailerLazyEntry{serial, {name: "lazy.sock", make: sock, mode: 0o600}}},
		{name: "lazy socket missing", lazy: true, entries: []jailerLazyEntry{serial}, reason: "needs lazy.sock"},
		{name: "regular file", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: file, mode: 0o600}}, reason: "not a unix socket"},
		{name: "directory", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: func(t *testing.T, p string) {
				if err := os.Mkdir(p, 0o700); err != nil {
					t.Fatal(err)
				}
			}}}, reason: "not a unix socket"},
		{name: "symlink", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: func(t *testing.T, p string) {
				if err := os.Symlink("/nonexistent", p); err != nil {
					t.Fatal(err)
				}
			}}}, reason: "not a unix socket"},
		{name: "mode 0644", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: sock, mode: 0o644}}, reason: "mode 0644"},
		{name: "mode 0660", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: sock, mode: 0o660}}, reason: "mode 0660"},
		{name: "mode 0400", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: sock, mode: 0o400}}, reason: "mode 0400"},
		{name: "present without Lazy", lazy: false,
			entries: []jailerLazyEntry{serial, {name: "lazy.sock", make: sock, mode: 0o600}}, reason: "without a lazy launch"},
		{name: "no lazy entry without Lazy", lazy: false, entries: []jailerLazyEntry{serial}},
		{name: "qmp socket still refused", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: sock, mode: 0o600}, {name: "qmp.sock", make: sock}}, reason: "pre-existing QMP socket"},
		{name: "other entry refused", lazy: true,
			entries: []jailerLazyEntry{{name: "lazy.sock", make: sock, mode: 0o600}, {name: "nbd.sock", make: sock}}, reason: "non-control entry"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := jailerLazyControl(t, tt.entries...)
			_, err := validateControlLazyEntries(dir, tt.lazy)
			switch {
			case tt.reason == "" && err != nil:
				t.Fatalf("validateControlLazyEntries: %v", err)
			case tt.reason != "" && (err == nil || !strings.Contains(err.Error(), tt.reason)):
				t.Fatalf("validateControlLazyEntries error = %v, want it to name %q", err, tt.reason)
			}
		})
	}
}

// TestValidateControlEntriesWithoutLazyIsUnchanged: the existing entry point
// still refuses lazy.sock like any other entry.
func TestValidateControlEntriesWithoutLazyIsUnchanged(t *testing.T) {
	dir := jailerLazyControl(t, jailerLazyEntry{name: "lazy.sock", make: func(t *testing.T, p string) { jailerListen(t, p) }, mode: 0o600})
	if err := validateControlEntries(dir); err == nil {
		t.Fatal("validateControlEntries accepted lazy.sock")
	}
}

func TestCheckLazySocketOwner(t *testing.T) {
	st := unix.Stat_t{Mode: unix.S_IFSOCK | 0o600, Uid: 1000}
	if err := checkLazySocket(st, 1000); err != nil {
		t.Fatalf("node-owned socket: %v", err)
	}
	for _, uid := range []uint32{0, 999, 1001, 200000} {
		if err := checkLazySocket(st, uid); err == nil || !strings.Contains(err.Error(), "owned by uid 1000") {
			t.Fatalf("node uid %d: %v", uid, err)
		}
	}
	// Setuid/sticky bits are not 0600 either.
	st.Mode |= unix.S_ISUID
	if err := checkLazySocket(st, 1000); err == nil {
		t.Fatal("a setuid socket was accepted")
	}
}

// TestOwnLazySocket: the hand-over re-checks the inode Start validated and
// the socket's shape through the pinned directory before it chowns.
func TestOwnLazySocket(t *testing.T) {
	newDir := func(t *testing.T) (*os.File, inodeIdentity) {
		dir := jailerLazyControl(t, jailerLazyEntry{name: "lazy.sock", make: func(t *testing.T, p string) { jailerListen(t, p) }, mode: 0o600})
		id, err := statLazySocket(dir, uint32(os.Geteuid()))
		if err != nil {
			t.Fatal(err)
		}
		return dir, id
	}
	record := func(calls *[]int) *Manager {
		return &Manager{hooks: managerHooks{chownLazy: func(_ *LazySocket, uid int) error {
			*calls = append(*calls, uid)
			return nil
		}}}
	}

	t.Run("hands the validated socket to the attempt uid", func(t *testing.T) {
		dir, id := newDir(t)
		var calls []int
		if err := record(&calls).ownLazySocket(LaunchSpec{ControlDir: dir, LazySocket: LazySocketID(id)}, 200001); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(calls, []int{200001}) {
			t.Fatalf("chownLazy calls = %v", calls)
		}
	})
	refused := map[string]func(t *testing.T, dir *os.File){
		"replaced by another socket": func(t *testing.T, dir *os.File) {
			p := filepath.Join(dir.Name(), "lazy.sock")
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
			jailerListen(t, p)
			if err := os.Chmod(p, 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"replaced by a symlink": func(t *testing.T, dir *os.File) {
			p := filepath.Join(dir.Name(), "lazy.sock")
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("/etc/passwd", p); err != nil {
				t.Fatal(err)
			}
		},
		"mode loosened": func(t *testing.T, dir *os.File) {
			if err := os.Chmod(filepath.Join(dir.Name(), "lazy.sock"), 0o666); err != nil {
				t.Fatal(err)
			}
		},
		"removed": func(t *testing.T, dir *os.File) {
			if err := os.Remove(filepath.Join(dir.Name(), "lazy.sock")); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, change := range refused {
		t.Run(name, func(t *testing.T) {
			dir, id := newDir(t)
			change(t, dir)
			var calls []int
			if err := record(&calls).ownLazySocket(LaunchSpec{ControlDir: dir, LazySocket: LazySocketID(id)}, 200001); err == nil {
				t.Fatal("ownLazySocket accepted a changed lazy.sock")
			}
			if len(calls) != 0 {
				t.Fatalf("chownLazy ran after a refusal: %v", calls)
			}
		})
	}

	t.Run("real chown to the node's own uid", func(t *testing.T) {
		dir, id := newDir(t)
		if err := (&Manager{}).ownLazySocket(LaunchSpec{ControlDir: dir, LazySocket: LazySocketID(id)}, uint32(os.Geteuid())); err != nil {
			t.Fatal(err)
		}
	})
}

// jailerQemuConfig is a minimal qemu.Config whose jailed argv the node renders.
func jailerQemuConfig(t *testing.T) qemu.Config {
	t.Helper()
	dir := t.TempDir()
	open := func(name string) *os.File {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	return qemu.Config{
		SandboxID: jailerArgvID,
		WorkDir:   filepath.Join(dir, "work"),
		ImageDir:  filepath.Join(dir, "image"),
		DiskPath:  filepath.Join(dir, "work", "root.qcow2"),
		VCPUs:     1,
		MemoryMiB: 512,
		VsockCID:  3,
		Nested:    qemu.NestedOff,
		Network: &qemu.Network{
			GuestIP: netip.MustParseAddr("203.0.113.2"), PrefixLen: 24,
			Gateway: netip.MustParseAddr("203.0.113.1"), MAC: "52:54:00:00:00:02",
			Tap: open("tap"), Vhost: open("vhost"),
		},
	}
}

// TestGuestLazyPathMatchesQemu: the path the node renders is the one the
// jailer's grammar pins, and the two lazy argv variants accept exactly the
// argv the node renders for VM and maintenance launches, only when lazy.
func TestGuestLazyPathMatchesQemu(t *testing.T) {
	if GuestLazyPath != qemu.JailLazyPath {
		t.Fatalf("GuestLazyPath = %q, qemu.JailLazyPath = %q", GuestLazyPath, qemu.JailLazyPath)
	}
	disks := []string{"base", "overlay"}
	lazy := &qemu.LazyBacking{ReconnectSeconds: 30}
	for _, form := range []struct {
		name     string
		render   func(qemu.Config) ([]string, error)
		plain    func(string, []string, []string) error
		lazyForm func(string, []string, []string) error
	}{
		{"vm", qemu.Config.JailedArgs, ValidateArgv, ValidateLazyArgv},
		{"maintenance", qemu.Config.MaintenanceArgs, ValidateMaintenanceArgv, ValidateLazyMaintenanceArgv},
	} {
		t.Run(form.name, func(t *testing.T) {
			cfg := jailerQemuConfig(t)
			plainArgs, err := form.render(cfg)
			if err != nil {
				t.Fatal(err)
			}
			cfg.Lazy = lazy
			lazyArgs, err := form.render(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := form.plain(jailerArgvID, plainArgs, disks); err != nil {
				t.Fatalf("plain argv refused by its validator: %v", err)
			}
			if err := form.lazyForm(jailerArgvID, lazyArgs, disks); err != nil {
				t.Fatalf("lazy argv refused by the lazy validator: %v", err)
			}
			if err := form.plain(jailerArgvID, lazyArgs, disks); err == nil {
				t.Fatal("the plain validator accepted the lazy argv")
			}
			if err := form.lazyForm(jailerArgvID, plainArgs, disks); err == nil {
				t.Fatal("the lazy validator accepted an argv without the lazy node")
			}
		})
	}
}

// TestValidateLazySocketIdentity: a lazy spec validates only when lazy.sock
// is exactly the inode the node says it bound (LaunchSpec.LazySocket); an
// impostor socket at the name, a missing identity, or an identity without
// Lazy is refused.
func TestValidateLazySocketIdentity(t *testing.T) {
	bind := func(t *testing.T, spec LaunchSpec) LazySocketID {
		t.Helper()
		p := filepath.Join(spec.ControlDir.Name(), LazySocketName)
		jailerListen(t, p)
		if err := os.Chmod(p, 0o600); err != nil {
			t.Fatal(err)
		}
		id, err := statLazySocket(spec.ControlDir, uint32(os.Geteuid()))
		if err != nil {
			t.Fatal(err)
		}
		return LazySocketID(id)
	}

	t.Run("the node's listener", func(t *testing.T) {
		spec, _ := jailerLazySpec(t)
		spec.LazySocket = bind(t, spec)
		if _, err := spec.validate(); err != nil {
			t.Fatalf("validate = %v", err)
		}
	})
	t.Run("an impostor at the name", func(t *testing.T) {
		spec, _ := jailerLazySpec(t)
		spec.LazySocket = bind(t, spec)
		p := filepath.Join(spec.ControlDir.Name(), LazySocketName)
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
		bind(t, spec) // same name, mode and owner; another inode
		_, err := spec.validate()
		if err == nil || !strings.Contains(err.Error(), "is not the node's listener") {
			t.Fatalf("validate = %v, want the impostor refused", err)
		}
	})
	t.Run("no identity", func(t *testing.T) {
		spec, _ := jailerLazySpec(t)
		bind(t, spec)
		_, err := spec.validate()
		if err == nil || !strings.Contains(err.Error(), "needs LaunchSpec.LazySocket") {
			t.Fatalf("validate = %v, want a missing identity refused", err)
		}
	})
	t.Run("identity without Lazy", func(t *testing.T) {
		spec := jailerSpec(t, jailerArgvID)
		spec.LazySocket = LazySocketID{Dev: 1, Ino: 2}
		_, err := spec.validate()
		if err == nil || !strings.Contains(err.Error(), "LazySocket without Lazy") {
			t.Fatalf("validate = %v, want an identity without Lazy refused", err)
		}
	})
}
