package guest

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// susCgroupTree builds a fake cgroup v2 hierarchy under a temporary root:
// each group gets cgroup.freeze ("0"), cgroup.procs and a cgroup.events that
// reports frozen when its name is in frozen. The kernel would flip the
// events file itself; the fake can't, so a test states what it reports.
func susCgroupTree(t *testing.T, groups []string, frozen ...string) string {
	t.Helper()
	root := t.TempDir()
	for _, g := range groups {
		susCgroupGroup(t, root, g, slices.Contains(frozen, g))
	}
	return root
}

func susCgroupGroup(t *testing.T, root, g string, frozen bool) {
	t.Helper()
	dir := filepath.Join(root, filepath.FromSlash(g))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	events := "populated 1\nfrozen 0\n"
	if frozen {
		events = "populated 1\nfrozen 1\n"
	}
	for name, content := range map[string]string{"cgroup.freeze": "0", "cgroup.procs": "", "cgroup.events": events} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func susReadFreeze(t *testing.T, root, g string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(g), "cgroup.freeze"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// susSetup runs SetupCgroups against a fake tree with the agent in svc.
func susSetup(t *testing.T, root, own string) *Cgroups {
	t.Helper()
	self := filepath.Join(t.TempDir(), "cgroup")
	if err := os.WriteFile(self, []byte("0::/"+own+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// The agent's own groups exist in the real tree once created; the fake
	// needs their control files beforehand.
	svc := strings.TrimSuffix(own, "/agent")
	for _, g := range []string{svc + "/agent", svc + "/commands"} {
		susCgroupGroup(t, root, g, true)
	}
	c, err := SetupCgroups(root, self, filepath.Join(t.TempDir(), "run", "frozen-cgroups"), 4242)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestSetupCgroupsMovesAgentAndCreatesCommands(t *testing.T) {
	for _, own := range []string{"system.slice/bbraft-guest.service", "system.slice/bbraft-guest.service/agent"} {
		t.Run(own, func(t *testing.T) {
			root := susCgroupTree(t, []string{"system.slice/bbraft-guest.service"})
			c := susSetup(t, root, own)
			if c.service != "system.slice/bbraft-guest.service" {
				t.Fatalf("service group %q", c.service)
			}
			procs, err := os.ReadFile(filepath.Join(root, "system.slice/bbraft-guest.service/agent/cgroup.procs"))
			if err != nil || string(procs) != "4242" {
				t.Fatalf("agent cgroup.procs = %q, %v; want the agent's pid", procs, err)
			}
			if fi, err := os.Stat(filepath.Join(root, "system.slice/bbraft-guest.service/commands")); err != nil || !fi.IsDir() {
				t.Fatalf("commands group missing: %v", err)
			}
		})
	}
}

func TestSetupCgroupsRefusesBadSelf(t *testing.T) {
	for name, content := range map[string]string{
		"root group": "0::/\n",
		"v1 only":    "1:name=systemd:/x\n",
		"relative":   "0::x\n",
	} {
		t.Run(name, func(t *testing.T) {
			self := filepath.Join(t.TempDir(), "cgroup")
			if err := os.WriteFile(self, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			if c, err := SetupCgroups(t.TempDir(), self, filepath.Join(t.TempDir(), "rec"), 1); err == nil {
				c.Close()
				t.Fatal("SetupCgroups accepted", content)
			}
		})
	}
}

func TestCgroupFreezeSet(t *testing.T) {
	const svc = "system.slice/bbraft-guest.service"
	tests := []struct {
		name   string
		groups []string
		want   []string
	}{
		{
			name: "allowlist kept, others frozen",
			groups: []string{svc, "user.slice", "machine.slice", "init.scope",
				"system.slice/systemd-journald.service", "system.slice/systemd-networkd.service",
				"system.slice/systemd-resolved.service", "system.slice/systemd-logind.service",
				"system.slice/dbus.service", "system.slice/docker.service", "system.slice/postgresql.service",
				"system.slice/system-getty.slice"},
			want: []string{svc + "/commands", "user.slice", "machine.slice", "system.slice/docker.service",
				"system.slice/postgresql.service", "system.slice/system-getty.slice"},
		},
		{
			// Every top-level group but init.scope (PID 1) and system.slice
			// itself: a user's own slice, Docker's cgroupfs driver.
			name: "every top-level group",
			groups: []string{svc, "init.scope", "custom.slice", "docker/0123abcd", "system.slice/dbus.service",
				"system.slice/run-u7.service"},
			want: []string{svc + "/commands", "custom.slice", "docker", "system.slice/run-u7.service"},
		},
		{
			name:   "missing groups skipped",
			groups: []string{svc},
			want:   []string{svc + "/commands"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := susCgroupTree(t, tt.groups)
			c := susSetup(t, root, svc)
			got, err := c.FreezeSet()
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(got)
			slices.Sort(tt.want)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("freeze set\n got %q\nwant %q", got, tt.want)
			}
		})
	}
}

func TestCgroupFreezeAndThaw(t *testing.T) {
	const svc = "system.slice/bbraft-guest.service"
	root := susCgroupTree(t, []string{svc, "user.slice", "system.slice/docker.service", "system.slice/dbus.service"},
		"user.slice", "system.slice/docker.service")
	c := susSetup(t, root, svc)
	frozen, err := c.Freeze(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{svc + "/commands", "user.slice", "system.slice/docker.service"} {
		if !slices.Contains(frozen, g) || susReadFreeze(t, root, g) != "1" {
			t.Errorf("%s not frozen (cgroup.freeze %q)", g, susReadFreeze(t, root, g))
		}
	}
	if susReadFreeze(t, root, "system.slice/dbus.service") != "0" {
		t.Error("allowlisted dbus.service was frozen")
	}
	if _, err := os.Stat(c.record); err != nil {
		t.Fatalf("no record of the frozen groups: %v", err)
	}
	if err := c.Thaw(frozen); err != nil {
		t.Fatal(err)
	}
	for _, g := range frozen {
		if susReadFreeze(t, root, g) != "0" {
			t.Errorf("%s still frozen after Thaw", g)
		}
	}
	if _, err := os.Stat(c.record); !os.IsNotExist(err) {
		t.Fatalf("record left after Thaw: %v", err)
	}
}

func TestCgroupFreezeTimeoutUndoes(t *testing.T) {
	const svc = "system.slice/bbraft-guest.service"
	// docker.service never reports frozen 1.
	root := susCgroupTree(t, []string{svc, "user.slice", "system.slice/docker.service"}, "user.slice")
	c := susSetup(t, root, svc)
	c.wait = 30 * time.Millisecond
	start := time.Now()
	if _, err := c.Freeze(t.Context()); err == nil || !strings.Contains(err.Error(), "not frozen") {
		t.Fatalf("Freeze = %v, want a timeout", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("timeout took %s", d)
	}
	for _, g := range []string{svc + "/commands", "user.slice", "system.slice/docker.service"} {
		if susReadFreeze(t, root, g) != "0" {
			t.Errorf("%s left frozen after a failed Freeze", g)
		}
	}
}

func TestCgroupRecoverThawsRecordedGroups(t *testing.T) {
	const svc = "system.slice/bbraft-guest.service"
	root := susCgroupTree(t, []string{svc, "user.slice", "system.slice/docker.service"})
	for _, g := range []string{"user.slice", "system.slice/docker.service"} {
		if err := os.WriteFile(filepath.Join(root, g, "cgroup.freeze"), []byte("1"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	self := filepath.Join(t.TempDir(), "cgroup")
	if err := os.WriteFile(self, []byte("0::/"+svc+"/agent\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{svc + "/agent", svc + "/commands"} {
		susCgroupGroup(t, root, g, true)
	}
	record := filepath.Join(t.TempDir(), "frozen-cgroups")
	// An escaping entry must be ignored, never written to.
	if err := os.WriteFile(record, []byte("user.slice\nsystem.slice/docker.service\n../../etc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := SetupCgroups(root, self, record, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, g := range []string{"user.slice", "system.slice/docker.service"} {
		if susReadFreeze(t, root, g) != "0" {
			t.Errorf("%s still frozen after a restart", g)
		}
	}
	if _, err := os.Stat(record); !os.IsNotExist(err) {
		t.Fatalf("record left after recovery: %v", err)
	}
}

func TestCommandAttrUsesCommandsCgroup(t *testing.T) {
	const svc = "system.slice/bbraft-guest.service"
	root := susCgroupTree(t, []string{svc})
	c := susSetup(t, root, svc)
	s := &Service{cgroups: c}
	attr := s.commandAttr(&syscall.SysProcAttr{Setsid: true})
	if !attr.UseCgroupFD || attr.CgroupFD != int(c.cmdDir.Fd()) || !attr.Setsid {
		t.Fatalf("attr = %+v, want UseCgroupFD on the commands group, Setsid kept", attr)
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(attr.CgroupFD, &st); err != nil {
		t.Fatal(err)
	}
	var want syscall.Stat_t
	if err := syscall.Stat(filepath.Join(root, svc, "commands"), &want); err != nil {
		t.Fatal(err)
	}
	if st.Ino != want.Ino {
		t.Fatal("CgroupFD is not the commands group")
	}
	if got := (&Service{}).commandAttr(&syscall.SysProcAttr{}); got.UseCgroupFD {
		t.Fatal("without cgroups a command must not ask for a cgroup")
	}
}

func TestKVMInUseScansProc(t *testing.T) {
	mk := func(t *testing.T, links map[string]string) string {
		root := t.TempDir()
		for path, target := range links {
			full := filepath.Join(root, filepath.FromSlash(path))
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, full); err != nil {
				t.Fatal(err)
			}
		}
		// Noise: a non-process entry and a process whose fd dir is unreadable.
		if err := os.MkdirAll(filepath.Join(root, "sys", "fd"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(root, "77"), 0o755); err != nil {
			t.Fatal(err)
		}
		return root
	}
	tests := []struct {
		name  string
		links map[string]string
		want  bool
	}{
		{"none", map[string]string{"1/fd/0": "/dev/null", "1/fd/1": "socket:[1]"}, false},
		{"one has kvm", map[string]string{"1/fd/0": "/dev/null", "900/fd/7": "/dev/kvm"}, true},
		{"kvm-like names", map[string]string{"5/fd/3": "/dev/kvm2", "5/fd/4": "/tmp/dev/kvm"}, false},
		{"non-process dir ignored", map[string]string{"self/fd/3": "/dev/kvm"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := (linuxKernel{procRoot: mk(t, tt.links)}).KVMInUse(); got != tt.want {
				t.Fatalf("KVMInUse = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestCgroupRecoverFailureLeftToWatchdog: a group an earlier agent left
// frozen whose thaw fails at start must not stay frozen for good. Setup
// succeeds, the service holds the group under an orphaned lease and the
// watchdog thaws it once the thaw works.
func TestCgroupRecoverFailureLeftToWatchdog(t *testing.T) {
	const svc = "system.slice/bbraft-guest.service"
	root := susCgroupTree(t, []string{svc, "user.slice"})
	broken := filepath.Join(root, "user.slice", "cgroup.freeze")
	// A directory in place of the control file: the thaw write fails.
	if err := os.Remove(broken); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(broken, 0o755); err != nil {
		t.Fatal(err)
	}
	self := filepath.Join(t.TempDir(), "cgroup")
	if err := os.WriteFile(self, []byte("0::/"+svc+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{svc + "/agent", svc + "/commands"} {
		susCgroupGroup(t, root, g, true)
	}
	record := filepath.Join(t.TempDir(), "frozen-cgroups")
	if err := os.WriteFile(record, []byte("user.slice\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := SetupCgroups(root, self, record, 1)
	if err != nil {
		t.Fatalf("SetupCgroups failed on a failed recovery thaw: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	if !slices.Equal(c.pending, []string{"user.slice"}) {
		t.Fatalf("pending %q", c.pending)
	}
	s, err := New(Config{
		UID: os.Getuid(), GID: os.Getgid(), NoSetGroups: true,
		HomeRoot: t.TempDir(), TmpRoot: t.TempDir(),
		Freezer: &generationFreezer{}, Cgroups: c, WatchdogRetry: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Shutdown(t.Context()) })
	st := s.freezer
	st.mu.Lock()
	held := st.frozen && slices.Equal(st.cgFrozen, []string{"user.slice"})
	st.mu.Unlock()
	if !held {
		t.Fatal("the group is not held for the watchdog")
	}
	time.Sleep(30 * time.Millisecond) // a few failing retries
	if _, err := os.Stat(record); err != nil {
		t.Fatalf("record removed before the group thawed: %v", err)
	}
	// Fix the fake: the control file is back, still frozen.
	st.mu.Lock()
	if err := os.Remove(broken); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(broken, []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	st.mu.Unlock()
	susWaitThawed(t, st)
	if got := susReadFreeze(t, root, "user.slice"); got != "0" {
		t.Fatalf("user.slice cgroup.freeze = %q after the watchdog", got)
	}
	if _, err := os.Stat(record); !os.IsNotExist(err) {
		t.Fatalf("record left after the thaw: %v", err)
	}
}

// TestCgroupRescan: Rescan freezes and records only the groups the frozen
// list lacks; a group that never reports frozen is an error that still
// returns it in all (the record lists it, a Thaw of all undoes it).
func TestCgroupRescan(t *testing.T) {
	const svc = "system.slice/bbraft-guest.service"
	t.Run("new groups", func(t *testing.T) {
		root := susCgroupTree(t, []string{svc, "user.slice", "late.slice"}, "user.slice", "late.slice")
		c := susSetup(t, root, svc)
		frozen, err := c.Freeze(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		all, added, err := c.Rescan(t.Context(), frozen)
		if err != nil || len(added) != 0 || !slices.Equal(all, frozen) {
			t.Fatalf("Rescan with nothing new = %q, %q, %v", all, added, err)
		}
		susCgroupGroup(t, root, "system.slice/run-u9.service", true)
		all, added, err = c.Rescan(t.Context(), frozen)
		if err != nil || !slices.Equal(added, []string{"system.slice/run-u9.service"}) || len(all) != len(frozen)+1 {
			t.Fatalf("Rescan = %q, %q, %v", all, added, err)
		}
		if susReadFreeze(t, root, "system.slice/run-u9.service") != "1" {
			t.Fatal("the new group is not frozen")
		}
		rec, err := os.ReadFile(c.record)
		if err != nil || !slices.Equal(strings.Fields(string(rec)), all) {
			t.Fatalf("record %q, %v; want %q", rec, err, all)
		}
	})
	t.Run("never frozen", func(t *testing.T) {
		root := susCgroupTree(t, []string{svc}, svc)
		c := susSetup(t, root, svc)
		c.wait = 20 * time.Millisecond
		susCgroupGroup(t, root, "stuck.slice", false)
		all, added, err := c.Rescan(t.Context(), nil)
		if err == nil || !strings.Contains(err.Error(), "not frozen") {
			t.Fatalf("Rescan = %v, want a timeout", err)
		}
		if !slices.Contains(all, "stuck.slice") || !slices.Contains(added, "stuck.slice") {
			t.Fatalf("all %q added %q: the stuck group must be returned for the undo", all, added)
		}
		if err := c.Thaw(all); err != nil {
			t.Fatal(err)
		}
		if susReadFreeze(t, root, "stuck.slice") != "0" {
			t.Fatal("the stuck group stays frozen after Thaw")
		}
	})
}
