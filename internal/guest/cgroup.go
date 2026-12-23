package guest

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Defaults of the agent's cgroup v2 layout.
const (
	// DefaultCgroupRoot is where the guest mounts the cgroup v2 hierarchy.
	DefaultCgroupRoot = "/sys/fs/cgroup"
	// DefaultCgroupRecord lists the groups PrepareSuspend froze, so an agent
	// that restarts while they are frozen thaws them. It lives in /run, a
	// tmpfs the file system freeze never touches.
	DefaultCgroupRecord = "/run/bbraft/frozen-cgroups"

	agentCgroup    = "agent"    // the agent itself, under its unit's group
	commandsCgroup = "commands" // every command the agent starts
	// defaultFreezeWait bounds the wait for a group's cgroup.events to report
	// frozen. The kernel freezes a group in milliseconds; a group that does
	// not settle in time has a task stuck in the kernel, and suspending
	// around it would not be safe.
	defaultFreezeWait = 5 * time.Second
	freezePoll        = 2 * time.Millisecond
)

// freezeAllowlist names the system.slice units PrepareSuspend leaves running
// because the resume needs them before the user's programs may run again.
// Every other unit under system.slice is frozen with the commands group,
// user.slice and machine.slice (containers): the user's own services
// (Docker, Postgres, ...) must not run a moment with the old clock or
// address. Keep docs/guest-image.md in step.
var freezeAllowlist = []string{
	// The agent: it serves PrepareSuspend, Resumed and Thaw. Its commands
	// group, below it, is frozen explicitly.
	"bbraft-guest.service",
	// Logging: a frozen journald blocks every unit that writes to it, the
	// agent included.
	"systemd-journald.service",
	// The network move of Resumed reloads and reconfigures networkd.
	"systemd-networkd.service",
	// Takes the new resolvers from networkd.
	"systemd-resolved.service",
	// Session bookkeeping that systemd and networkctl calls go through.
	"systemd-logind.service",
	// networkctl and hostname changes talk to their daemons over D-Bus.
	"dbus.service",
}

// Cgroups is the agent's delegated cgroup v2 subtree (Delegate=yes in its
// unit): the agent runs in <unit>/agent, every command it starts in
// <unit>/commands, and PrepareSuspend freezes the commands group together
// with the user's other services. Build it with [SetupCgroups].
type Cgroups struct {
	root    string   // cgroup2 mount point
	service string   // the unit's group, relative to root
	record  string   // file listing the groups frozen now
	cmdDir  *os.File // <service>/commands, for CLONE_INTO_CGROUP
	wait    time.Duration
	// pending are groups an earlier agent left frozen that SetupCgroups
	// could not thaw; New hands them to the lease watchdog, which retries.
	pending []string
}

// SetupCgroups moves the calling process (pid) into <unit>/agent and creates
// <unit>/commands, where <unit> is the group selfCgroup (normally
// /proc/self/cgroup) names. cgroup v2 allows no process in a group whose
// children it delegates, so the agent leaves the unit's own group first. It
// then thaws any group an earlier agent left frozen, as listed in record. An
// agent that finds the unit's group already ending in /agent (a restart) uses
// its parent. root is the cgroup2 mount, normally [DefaultCgroupRoot].
func SetupCgroups(root, selfCgroup, record string, pid int) (*Cgroups, error) {
	data, err := os.ReadFile(selfCgroup)
	if err != nil {
		return nil, fmt.Errorf("cgroup: read %s: %w", selfCgroup, err)
	}
	own, err := parseSelfCgroup(data)
	if err != nil {
		return nil, err
	}
	service := own
	if path.Base(own) == agentCgroup {
		service = path.Dir(own)
	}
	if service == "." || service == "" {
		return nil, fmt.Errorf("cgroup: the agent runs in the root group %q; its unit needs Delegate=yes", own)
	}
	c := &Cgroups{root: root, service: service, record: record, wait: defaultFreezeWait}
	agentDir := c.dir(path.Join(service, agentCgroup))
	if err := os.Mkdir(agentDir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("cgroup: create %s: %w", agentDir, err)
	}
	if err := writeCgroupFile(filepath.Join(agentDir, "cgroup.procs"), strconv.Itoa(pid)); err != nil {
		return nil, fmt.Errorf("cgroup: move the agent: %w", err)
	}
	cmdDir := c.dir(path.Join(service, commandsCgroup))
	if err := os.Mkdir(cmdDir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("cgroup: create %s: %w", cmdDir, err)
	}
	f, err := os.OpenFile(cmdDir, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, fmt.Errorf("cgroup: open %s: %w", cmdDir, err)
	}
	c.cmdDir = f
	pending, err := c.recover()
	if err != nil {
		f.Close()
		return nil, err
	}
	c.pending = pending
	return c, nil
}

// parseSelfCgroup returns the cgroup v2 path of /proc/self/cgroup's "0::"
// line, relative to the hierarchy's root.
func parseSelfCgroup(data []byte) (string, error) {
	for line := range bytes.Lines(data) {
		rest, ok := bytes.CutPrefix(bytes.TrimRight(line, "\n"), []byte("0::"))
		if !ok {
			continue
		}
		p := string(rest)
		if !strings.HasPrefix(p, "/") {
			return "", fmt.Errorf("cgroup: bad cgroup v2 path %q", p)
		}
		return strings.TrimPrefix(path.Clean(p), "/"), nil
	}
	return "", errors.New("cgroup: no cgroup v2 entry; the guest needs the unified hierarchy")
}

// Close releases the commands group's directory handle.
func (c *Cgroups) Close() error { return c.cmdDir.Close() }

// commandsFD is the descriptor of the commands group for
// SysProcAttr.CgroupFD.
func (c *Cgroups) commandsFD() int { return int(c.cmdDir.Fd()) }

// dir maps a group relative to the hierarchy's root to its directory.
func (c *Cgroups) dir(group string) string { return filepath.Join(c.root, filepath.FromSlash(group)) }

// FreezeSet lists the groups PrepareSuspend freezes, relative to the root:
// the commands group, every top-level group but init.scope (PID 1) and
// system.slice itself (user.slice with SSH sessions and user services,
// machine.slice with rootful containers, a user's own slices, Docker's
// cgroupfs groups under /docker), and every unit under system.slice outside
// [freezeAllowlist]. A group that holds the agent is never in it. Groups that
// do not exist are left out. The list is taken now: [Cgroups.Rescan] freezes
// what appears later.
func (c *Cgroups) FreezeSet() ([]string, error) {
	var set []string
	if g := path.Join(c.service, commandsCgroup); c.isGroup(g) {
		set = append(set, g)
	}
	top, err := os.ReadDir(c.root)
	if err != nil {
		return nil, fmt.Errorf("cgroup: list the root: %w", err)
	}
	for _, e := range top {
		g := e.Name()
		if !e.IsDir() || g == "init.scope" || g == "system.slice" || c.holdsAgent(g) {
			continue
		}
		set = append(set, g)
	}
	entries, err := os.ReadDir(c.dir("system.slice"))
	if errors.Is(err, fs.ErrNotExist) {
		return set, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cgroup: list system.slice: %w", err)
	}
	for _, e := range entries {
		g := path.Join("system.slice", e.Name())
		if !e.IsDir() || slices.Contains(freezeAllowlist, e.Name()) || c.holdsAgent(g) {
			continue
		}
		set = append(set, g)
	}
	return set, nil
}

// holdsAgent reports whether group g is the agent's unit or one of its
// ancestors: freezing it would freeze the agent.
func (c *Cgroups) holdsAgent(g string) bool {
	return g == c.service || strings.HasPrefix(c.service, g+"/")
}

// Rescan freezes the groups of the freeze set that frozen does not list:
// units started since the last look (timers, socket activation,
// systemd-run, a container). It adds them to the record before the first is
// frozen, then waits until each reports frozen. all is frozen plus every
// group it tried to freeze, also on an error (the record lists them, a Thaw
// of all undoes it); added are those new groups. A group removed meanwhile
// is skipped. Nothing is logged: the root file system may be frozen.
func (c *Cgroups) Rescan(ctx context.Context, frozen []string) (all, added []string, err error) {
	set, err := c.FreezeSet()
	if err != nil {
		return frozen, nil, err
	}
	for _, g := range set {
		if !slices.Contains(frozen, g) {
			added = append(added, g)
		}
	}
	if len(added) == 0 {
		return frozen, nil, nil
	}
	all = append(slices.Clone(frozen), added...)
	if err := c.writeRecord(all); err != nil {
		return frozen, added, err
	}
	var wait []string
	for _, g := range added {
		err := writeCgroupFile(filepath.Join(c.dir(g), "cgroup.freeze"), "1")
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENODEV) {
			continue // the unit ended meanwhile
		}
		if err != nil {
			return all, added, fmt.Errorf("cgroup: freeze %s: %w", g, err)
		}
		wait = append(wait, g)
	}
	deadline := time.Now().Add(c.wait)
	for _, g := range wait {
		if err := c.waitFrozen(ctx, g, deadline); err != nil {
			return all, added, err
		}
	}
	return all, added, nil
}

func (c *Cgroups) isGroup(g string) bool {
	fi, err := os.Stat(c.dir(g))
	return err == nil && fi.IsDir()
}

// Freeze freezes the freeze set: it records the groups, writes 1 to each
// cgroup.freeze and waits until every cgroup.events says frozen. On any
// failure, the wait's timeout included, it thaws what it froze and returns
// the error. A group removed meanwhile is skipped.
func (c *Cgroups) Freeze(ctx context.Context) ([]string, error) {
	set, err := c.FreezeSet()
	if err != nil {
		return nil, err
	}
	if err := c.writeRecord(set); err != nil {
		return nil, err
	}
	var frozen []string
	undo := func(cause error) ([]string, error) {
		return nil, errors.Join(cause, c.Thaw(frozen))
	}
	for _, g := range set {
		err := writeCgroupFile(filepath.Join(c.dir(g), "cgroup.freeze"), "1")
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENODEV) {
			continue // the unit ended meanwhile
		}
		if err != nil {
			return undo(fmt.Errorf("cgroup: freeze %s: %w", g, err))
		}
		frozen = append(frozen, g)
	}
	deadline := time.Now().Add(c.wait)
	for _, g := range frozen {
		if err := c.waitFrozen(ctx, g, deadline); err != nil {
			return undo(err)
		}
	}
	return frozen, nil
}

// waitFrozen polls the group's cgroup.events until it reports frozen 1, the
// deadline passes or ctx ends. A group gone meanwhile counts as frozen: none
// of its tasks can run.
func (c *Cgroups) waitFrozen(ctx context.Context, g string, deadline time.Time) error {
	events := filepath.Join(c.dir(g), "cgroup.events")
	for {
		data, err := os.ReadFile(events)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("cgroup: read %s events: %w", g, err)
		}
		if cgroupFrozen(data) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cgroup: %s not frozen after %s", g, c.wait)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cgroup: wait for %s: %w", g, context.Cause(ctx))
		case <-time.After(freezePoll):
		}
	}
}

// cgroupFrozen reports whether a cgroup.events file says "frozen 1".
func cgroupFrozen(events []byte) bool {
	sc := bufio.NewScanner(bytes.NewReader(events))
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), " "); ok && k == "frozen" {
			return v == "1"
		}
	}
	return false
}

// Thaw writes 0 to each group's cgroup.freeze, going on past failures, and
// removes the record once every group is thawed. Thawing a thawed or vanished
// group is fine, so a failed Thaw is retried with the same list.
func (c *Cgroups) Thaw(groups []string) error {
	var errs []error
	for _, g := range groups {
		err := writeCgroupFile(filepath.Join(c.dir(g), "cgroup.freeze"), "0")
		if err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.ENODEV) {
			errs = append(errs, fmt.Errorf("cgroup: thaw %s: %w", g, err))
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	if err := os.Remove(c.record); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("cgroup: remove %s: %w", c.record, err)
	}
	return nil
}

// writeRecord lists the groups about to be frozen, one per line, before the
// first is: a restarted agent thaws them (recover).
func (c *Cgroups) writeRecord(groups []string) error {
	if err := os.MkdirAll(filepath.Dir(c.record), 0o755); err != nil {
		return fmt.Errorf("cgroup: record directory: %w", err)
	}
	tmp := c.record + ".tmp"
	content := strings.Join(groups, "\n") + "\n"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		return fmt.Errorf("cgroup: write record: %w", err)
	}
	if err := os.Rename(tmp, c.record); err != nil {
		return fmt.Errorf("cgroup: write record: %w", err)
	}
	return nil
}

// recover thaws the groups an earlier agent recorded as frozen. Entries are
// taken only when they name a group below the root. If the thaw fails it
// returns the groups (the record stays) for the watchdog to retry; only an
// unreadable record is an error.
func (c *Cgroups) recover() ([]string, error) {
	data, err := os.ReadFile(c.record)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cgroup: read %s: %w", c.record, err)
	}
	var groups []string
	for line := range strings.Lines(string(data)) {
		g := strings.TrimSpace(line)
		if g != "" && filepath.IsLocal(g) {
			groups = append(groups, g)
		}
	}
	if c.Thaw(groups) != nil {
		return groups, nil
	}
	return nil, nil
}

// writeCgroupFile writes value to a cgroup control file. cgroupfs files are
// written once, without O_CREATE or O_TRUNC.
func writeCgroupFile(name, value string) error {
	f, err := os.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value)
	return errors.Join(err, f.Close())
}

// commandAttr makes a command the agent starts for the user (Exec, detached
// processes) be born in the commands group: clone3 with CLONE_INTO_CGROUP
// puts the child there before it runs, so no instant of it, nor any of its
// descendants, lives in the agent's group. Without cgroups (setup failed, or
// a test) attr is returned unchanged.
func (s *Service) commandAttr(attr *syscall.SysProcAttr) *syscall.SysProcAttr {
	if s.cgroups != nil {
		attr.UseCgroupFD = true
		attr.CgroupFD = s.cgroups.commandsFD()
	}
	return attr
}
