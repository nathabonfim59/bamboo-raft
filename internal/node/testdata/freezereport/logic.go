package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// maxKmsg bounds what one SysRq w may add to the report.
const maxKmsg = 256 << 10

// procInfo is what the choice of the agent needs of one process.
type procInfo struct {
	pid, ppid int
	comm      string
	cgroup    string // /proc/<pid>/cgroup, read only for processes named like the agent
}

// parseStatHead returns the comm (without parentheses) and the parent pid of
// a /proc/<pid>/stat line. The comm may itself hold spaces and parentheses, so
// the last ')' ends it.
func parseStatHead(raw string) (comm string, ppid int, ok bool) {
	open, end := strings.IndexByte(raw, '('), strings.LastIndexByte(raw, ')')
	if open < 0 || end < open {
		return "", 0, false
	}
	f := strings.Fields(raw[end+1:])
	if len(f) < 2 {
		return "", 0, false
	}
	n, err := strconv.Atoi(f[1])
	if err != nil {
		return "", 0, false
	}
	return raw[open+1 : end], n, true
}

// statLine renders "(comm) state=S utime=U stime=T" of a thread's stat line.
func statLine(raw string) string {
	open, end := strings.IndexByte(raw, '('), strings.LastIndexByte(raw, ')')
	if open < 0 || end < open {
		return "stat unreadable"
	}
	f := strings.Fields(raw[end+1:])
	if len(f) < 13 {
		return "stat short"
	}
	// After the comm: state is field 3, utime 14, stime 15 of proc(5).
	return fmt.Sprintf("%s state=%s utime=%s stime=%s", raw[open:end+1], f[0], f[11], f[12])
}

// pickByComm returns the first process named name.
func pickByComm(procs []procInfo, name string) (int, error) {
	for _, p := range procs {
		if p.comm == name {
			return p.pid, nil
		}
	}
	return 0, fmt.Errorf("no process named %s", name)
}

// inUnit says whether a /proc/<pid>/cgroup text names the group of the agent's
// systemd unit, or the group "agent" below it, where the agent moves itself
// when it starts. The group "commands" beside that one has the user's
// processes, which are not the agent whatever their name.
func inUnit(cgroup, unit string) bool {
	for line := range strings.Lines(cgroup) {
		if group, ok := strings.CutPrefix(strings.TrimSpace(line), "0::"); ok {
			return path.Base(strings.TrimSuffix(group, "/agent")) == unit
		}
	}
	return false
}

// pickAgent returns the guest agent: the one process named name whose parent
// is pid 1 (systemd runs it) and that is in the agent's unit. Other units of
// the image run the same binary with the same comm, and so does the agent's
// file helper, started by the agent; /proc lists pids as strings ("1042"
// before "612"), so the name alone can name any of them. When none or more
// than one fits, the error says so instead of taking the first.
func pickAgent(procs []procInfo, name, unit string) (int, error) {
	var found []int
	for _, p := range procs {
		if p.comm == name && p.ppid == 1 && inUnit(p.cgroup, unit) {
			found = append(found, p.pid)
		}
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		return 0, fmt.Errorf("no process named %s with parent pid 1 in %s", name, unit)
	}
	return 0, fmt.Errorf("more than one process named %s with parent pid 1 in %s: %v", name, unit, found)
}

// sendArgs is what the command send asks for: conns connections to the host's
// vsock port, on each bytes bytes, all of them delay after the answer.
type sendArgs struct {
	port         uint32
	conns, bytes int
	delay        time.Duration
}

// parseSend reads "send <port> <conns> <bytes> <delay in ms>".
func parseSend(cmd string) (sendArgs, error) {
	f := strings.Fields(cmd)
	if len(f) != 5 || f[0] != "send" {
		return sendArgs{}, fmt.Errorf("want send <port> <conns> <bytes> <delay ms>, got %q", cmd)
	}
	var n [4]uint64
	for i, limit := range []uint64{1<<32 - 1, 64, 1 << 20, 10_000} {
		v, err := strconv.ParseUint(f[i+1], 10, 32)
		if err != nil || v == 0 || v > limit {
			return sendArgs{}, fmt.Errorf("argument %d of %q is not in 1..%d", i+1, cmd, limit)
		}
		n[i] = v
	}
	return sendArgs{port: uint32(n[0]), conns: int(n[1]), bytes: int(n[2]), delay: time.Duration(n[3]) * time.Millisecond}, nil
}

// kmsgText is the message of one /dev/kmsg record: "pri,seq,ts,flags;text\n"
// followed by " KEY=value" continuation lines, which are dropped.
func kmsgText(rec []byte) string {
	head, _, _ := bytes.Cut(rec, []byte("\n"))
	_, msg, ok := bytes.Cut(head, []byte(";"))
	if !ok {
		return ""
	}
	return string(msg) + "\n"
}

// drainKmsg returns the message text of the records that arrive until the
// log has been quiet for 400 ms or for at most limit. With limit 0 it reads
// what is there, but never for longer than a second or more than maxRecords
// records, so a log that keeps growing cannot hold the command lock.
func drainKmsg(read func([]byte) (int, error), limit time.Duration, sleep func(time.Duration)) string {
	const maxRecords = 20000
	var out strings.Builder
	start := time.Now()
	deadline := start.Add(max(limit, time.Second))
	quiet := start.Add(400 * time.Millisecond)
	buf := make([]byte, 16<<10)
	for records := 0; ; {
		if time.Now().After(deadline) || records >= maxRecords {
			out.WriteString("kmsg: stopped reading, the log kept growing\n")
			return out.String()
		}
		n, err := read(buf)
		switch {
		case err == nil:
			records++
			quiet = time.Now().Add(400 * time.Millisecond)
			if out.Len() < maxKmsg {
				out.WriteString(kmsgText(buf[:n]))
			}
			continue
		case errors.Is(err, unix.EPIPE):
			records++
			continue // the ring overwrote the next record: read on
		case !errors.Is(err, unix.EAGAIN):
			fmt.Fprintf(&out, "kmsg: %v\n", err)
			return out.String()
		}
		if limit == 0 || time.Now().After(quiet) {
			return out.String()
		}
		sleep(50 * time.Millisecond)
	}
}

// writeAll writes all of p, going on after a short write and after EINTR (a
// tty write is cut by any signal, and the Go runtime sends itself SIGURG), and
// gives up at deadline or on another error. EAGAIN waits a moment.
func writeAll(write func([]byte) (int, error), p []byte, deadline time.Time, sleep func(time.Duration)) error {
	for len(p) > 0 {
		if time.Now().After(deadline) {
			return fmt.Errorf("gave up with %d bytes unwritten: %w", len(p), context.DeadlineExceeded)
		}
		n, err := write(p)
		p = p[max(n, 0):] // a failed write(2) answers -1
		switch {
		case err == nil && n == 0:
			return io.ErrNoProgress
		case err == nil || errors.Is(err, unix.EINTR):
		case errors.Is(err, unix.EAGAIN):
			sleep(10 * time.Millisecond)
		default:
			return err
		}
	}
	return nil
}
