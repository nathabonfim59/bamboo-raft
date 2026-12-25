// Command freezereport is the in-guest half of the KVM tests' freeze report.
// A test builds it, copies it to a root-owned directory on /dev/shm (tmpfs) of
// a READY guest, and starts it as root.
// It is silent until the host asks. Then it explains a Freeze, Thaw or lease
// that hangs, using only memory, procfs, /dev/kmsg and the vsock: nothing it
// does needs the root file system, which is frozen at that point.
//
// It listens on its own vsock port, one command per connection:
//
//	ping        answers "ok <pid>"
//	kernel      the guest clock twice, load, memory, memory pressure, every
//	            agent thread's state and CPU time twice, the kernel stack of
//	            every agent thread, and SysRq w (blocked tasks with stacks)
//	            read back from /dev/kmsg
//	goroutines  the goroutine dump of the agent: it takes the journal's end of
//	            the agent's stderr socket (pidfd_getfd, SO_PEERCRED), sends
//	            SIGQUIT and reads the dump from that socket. The agent ends.
//	provoke     test only: SIGSTOP the agent and block one writer on the
//	            frozen root, so a real Freeze can no longer be answered
//	release     test only: SIGCONT the agent and FITHAW the root
//	send        test only: "send <port> <conns> <bytes> <delay ms>" connects to
//	            the host's port, answers, and sends once the delay is over, so
//	            the guest's traffic begins without a word from the host
//
// Every answer is also written to /dev/console, which the host keeps as
// serial.log, so one of the two copies survives a dead vsock. Each part is
// framed by "FR-BEGIN <part>" and "FR-END <part>" lines.
//
// Nothing here prints an environment or reads the agent's memory: only
// /proc/<pid>/{stat,stack} of its threads, its cgroup and the goroutine dump
// the agent writes about itself.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mdlayher/vsock"
	"golang.org/x/sys/unix"
)

// fithawReq is FITHAW, the ioctl the guest agent thaws with.
const fithawReq = 0xc0045878

const (
	agentComm   = "bbraft-guest"
	agentUnit   = "bbraft-guest.service"
	journalComm = "systemd-journal"

	// maxDump bounds the goroutine dump read from the socket.
	maxDump = 256 << 10
)

// server owns every descriptor it needs, opened before the first command.
type server struct {
	mu      sync.Mutex // one command at a time
	console int        // /dev/console, write only
	sysrq   int        // /proc/sysrq-trigger, write only
	printk  int        // /proc/sys/kernel/printk
	kmsg    int        // /dev/kmsg, non-blocking, positioned at its end
	root    int        // "/", for FITHAW

	blocked sync.Once // the writer of provoke
}

func main() {
	port := flag.Uint("port", 0, "vsock port to listen on")
	flag.Parse()
	if *port == 0 {
		log.Fatal("freezereport: -port is required")
	}
	s, err := open()
	if err != nil {
		log.Fatalf("freezereport: %v", err)
	}
	// Pages that are paged out would need the disk when the root is frozen.
	if err := unix.Mlockall(unix.MCL_CURRENT | unix.MCL_FUTURE); err != nil {
		s.toConsole("freezereport: mlockall: " + err.Error() + "\n")
	}
	lis, err := vsock.Listen(uint32(*port), nil)
	if err != nil {
		log.Fatalf("freezereport: listen: %v", err)
	}
	for {
		c, err := lis.Accept()
		if err != nil {
			log.Fatalf("freezereport: accept: %v", err)
		}
		go s.serve(c)
	}
}

func open() (*server, error) {
	s := &server{}
	var err error
	for _, f := range []struct {
		fd   *int
		path string
		flag int
	}{
		{&s.console, "/dev/console", unix.O_WRONLY | unix.O_NOCTTY},
		{&s.sysrq, "/proc/sysrq-trigger", unix.O_WRONLY},
		{&s.printk, "/proc/sys/kernel/printk", unix.O_RDWR},
		{&s.kmsg, "/dev/kmsg", unix.O_RDONLY | unix.O_NONBLOCK},
		{&s.root, "/", unix.O_RDONLY | unix.O_DIRECTORY},
	} {
		if *f.fd, err = unix.Open(f.path, f.flag|unix.O_CLOEXEC, 0); err != nil {
			return nil, fmt.Errorf("open %s: %w", f.path, err)
		}
	}
	// Only records written from now on belong to a report.
	if _, err := unix.Seek(s.kmsg, 0, unix.SEEK_END); err != nil {
		return nil, fmt.Errorf("seek /dev/kmsg: %w", err)
	}
	return s, nil
}

// consoleBound is how long a console write and its drain may take in all: a
// dead console must not hold the answer or the command lock.
const consoleBound = 10 * time.Second

// toConsole writes text to the console completely and waits until the tty is
// drained (tcdrain), so that what the host reads from serial.log is whole when
// the connection closes. It is a second copy, so failure is ignored, and it
// gives up after consoleBound. The work runs on its own goroutine, because a
// blocked tty write or drain cannot be cancelled; on a dead console that
// goroutine is abandoned (it holds nothing but the console descriptor, and the
// helper ends with the VM).
func (s *server) toConsole(text string) {
	deadline := time.Now().Add(consoleBound)
	done := make(chan struct{})
	go func() {
		defer close(done)
		write := func(p []byte) (int, error) { return unix.Write(s.console, p) }
		if err := writeAll(write, []byte(text), deadline, time.Sleep); err != nil {
			return
		}
		// TCSBRK with a non-zero argument is tcdrain(3).
		for time.Now().Before(deadline) {
			if err := unix.IoctlSetInt(s.console, unix.TCSBRK, 1); !errors.Is(err, unix.EINTR) {
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Until(deadline)):
	}
}

// serve answers one command on c.
func (s *server) serve(c net.Conn) {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * time.Minute))
	buf := make([]byte, 64)
	n, _ := c.Read(buf)
	cmd := strings.TrimSpace(string(buf[:n]))
	if cmd == "ping" {
		// Not behind the lock: a report being written takes many seconds, and a
		// ping without an answer means a silent guest.
		fmt.Fprintf(c, "ok %d\n", os.Getpid())
		return
	}
	if strings.HasPrefix(cmd, "send ") {
		fmt.Fprintln(c, send(cmd))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch cmd {
	case "kernel":
		s.emit(c, "kernel", s.kernelPart())
	case "goroutines":
		s.emit(c, "goroutines", s.goroutinePart())
	case "provoke":
		fmt.Fprintln(c, s.provoke())
	case "release":
		fmt.Fprintln(c, s.release())
	default:
		fmt.Fprintf(c, "error: unknown command %q\n", cmd)
	}
}

// emit sends one framed part to the host and to the console.
func (s *server) emit(c io.Writer, part, body string) {
	if !strings.HasSuffix(body, "\n") {
		body += "\n"
	}
	text := "FR-BEGIN " + part + "\n" + body + "FR-END " + part + "\n"
	_, _ = c.Write([]byte(text))
	s.toConsole(text)
}

// kernelPart is everything the kernel and procfs can tell without the disk.
func (s *server) kernelPart() string {
	var b strings.Builder
	agent, agentErr := findAgent()

	// The two samples are one second apart: a guest whose clock does not
	// move, or whose agent's CPU time does not, is told apart from a slow one.
	for i := range 2 {
		if i > 0 {
			time.Sleep(time.Second)
		}
		fmt.Fprintf(&b, "== sample %d: wall=%s uptime=%s\n", i+1,
			time.Now().UTC().Format(time.RFC3339Nano), strings.TrimSpace(readProc("/proc/uptime")))
		b.WriteString(agentThreads(agent, agentErr))
	}
	b.WriteString("== /proc/loadavg\n" + readProc("/proc/loadavg"))
	b.WriteString("== /proc/meminfo\n" + readProc("/proc/meminfo"))
	b.WriteString("== /proc/pressure/memory\n" + readProc("/proc/pressure/memory"))
	b.WriteString("== agent kernel stacks\n" + agentStacks(agent, agentErr))
	b.WriteString("== SysRq w (blocked tasks, from /dev/kmsg)\n" + s.sysrqW())
	return b.String()
}

// agentThreads lists state, utime and stime of every thread of pid.
func agentThreads(pid int, why error) string {
	if pid == 0 {
		return fmt.Sprintf("agent: %v\n", why)
	}
	var b strings.Builder
	for _, tid := range threadIDs(pid) {
		fmt.Fprintf(&b, "tid %d %s\n", tid, threadStat(pid, tid))
	}
	return b.String()
}

// threadStat renders "comm state utime stime" of one thread.
func threadStat(pid, tid int) string {
	return statLine(readProc(fmt.Sprintf("/proc/%d/task/%d/stat", pid, tid)))
}

// agentStacks is /proc/<pid>/task/<tid>/stack of every thread of the agent.
func agentStacks(pid int, why error) string {
	if pid == 0 {
		return fmt.Sprintf("agent: %v\n", why)
	}
	var b strings.Builder
	for _, tid := range threadIDs(pid) {
		fmt.Fprintf(&b, "tid %d\n%s", tid, readProc(fmt.Sprintf("/proc/%d/task/%d/stack", pid, tid)))
	}
	return b.String()
}

// readKmsg reads one record of /dev/kmsg.
func (s *server) readKmsg(buf []byte) (int, error) { return unix.Read(s.kmsg, buf) }

// sysrqW asks for the blocked tasks and reads them back from /dev/kmsg. The
// console level is raised for the dump only, so the stacks reach the console
// too, and put back afterwards.
func (s *server) sysrqW() string {
	old := make([]byte, 64)
	n, err := unix.Pread(s.printk, old, 0)
	if err == nil {
		defer func() { _, _ = unix.Pwrite(s.printk, old[:n], 0) }()
		_, _ = unix.Pwrite(s.printk, []byte("8 4 1 7\n"), 0)
	}
	drainKmsg(s.readKmsg, 0, time.Sleep)
	if _, err := unix.Write(s.sysrq, []byte("w")); err != nil {
		return "sysrq-trigger: " + err.Error() + "\n"
	}
	return drainKmsg(s.readKmsg, 3*time.Second, time.Sleep)
}

// goroutinePart takes the journal's end of the agent's stderr and reads the
// agent's SIGQUIT dump from it. See the package comment.
func (s *server) goroutinePart() string {
	agent, err := findAgent()
	if err != nil {
		return fmt.Sprintf("agent: %v\n", err)
	}
	journal, ok := findComm(journalComm)
	if !ok {
		return "journald: not found\n"
	}
	jfd, err := unix.PidfdOpen(journal, 0)
	if err != nil {
		return "pidfd_open journald: " + err.Error() + "\n"
	}
	defer unix.Close(jfd)

	// journald stops, so it cannot consume the dump before this reads it.
	if err := unix.Kill(journal, unix.SIGSTOP); err != nil {
		return "SIGSTOP journald: " + err.Error() + "\n"
	}
	defer func() { _ = unix.Kill(journal, unix.SIGCONT) }()

	sock, checked, err := peerSocket(jfd, journal, agent)
	if err != nil {
		return fmt.Sprintf("no journald socket has the agent (pid %d) as its peer: %v (%d sockets checked)\n", agent, err, checked)
	}
	defer unix.Close(sock)
	_ = unix.SetNonblock(sock, true)

	var out bytes.Buffer
	readAvailable(sock, &out, 0) // what was there before is not the dump
	out.Reset()

	stopped := strings.Contains(readProc(fmt.Sprintf("/proc/%d/stat", agent)), ") T ")
	if err := unix.Kill(agent, unix.SIGQUIT); err != nil {
		return "SIGQUIT agent: " + err.Error() + "\n"
	}
	if stopped {
		// A stopped process only sees its SIGQUIT once it continues.
		_ = unix.Kill(agent, unix.SIGCONT)
	}
	readAvailable(sock, &out, 5*time.Second)
	return out.String()
}

// peerSocket returns a copy of the first socket of process pid (through its
// pidfd) whose SO_PEERCRED peer is process peer, and how many it checked.
func peerSocket(pidfd, pid, peer int) (fd, checked int, err error) {
	entries, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	if err != nil {
		return -1, 0, err
	}
	for _, e := range entries {
		target, err := os.Readlink(fmt.Sprintf("/proc/%d/fd/%s", pid, e.Name()))
		if err != nil || !strings.HasPrefix(target, "socket:") {
			continue
		}
		n, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		dup, err := unix.PidfdGetfd(pidfd, n, 0)
		if err != nil {
			continue
		}
		checked++
		if cred, err := unix.GetsockoptUcred(dup, unix.SOL_SOCKET, unix.SO_PEERCRED); err == nil && int(cred.Pid) == peer {
			return dup, checked, nil
		}
		unix.Close(dup)
	}
	return -1, checked, fmt.Errorf("not among journald's descriptors")
}

// readAvailable appends what a non-blocking fd delivers to out until EOF, a
// 1.5 s pause after data, the size bound or limit (0: only what is ready).
func readAvailable(fd int, out *bytes.Buffer, limit time.Duration) {
	deadline := time.Now().Add(limit)
	var last time.Time
	buf := make([]byte, 32<<10)
	for out.Len() < maxDump {
		n, err := unix.Read(fd, buf)
		if err == nil {
			if n == 0 {
				return // the agent ended
			}
			out.Write(buf[:n])
			last = time.Now()
			continue
		}
		if err != unix.EAGAIN || limit == 0 || time.Now().After(deadline) ||
			(!last.IsZero() && time.Since(last) > 1500*time.Millisecond) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// provoke stops the agent and blocks one writer on the frozen root.
func (s *server) provoke() string {
	agent, err := findAgent()
	if err != nil {
		return fmt.Sprintf("error: agent: %v", err)
	}
	if err := unix.Kill(agent, unix.SIGSTOP); err != nil {
		return "error: SIGSTOP agent: " + err.Error()
	}
	s.blocked.Do(func() {
		go func() { // blocks in the kernel until the root is thawed
			f, err := os.OpenFile("/var/tmp/freezereport-blocked", os.O_CREATE|os.O_WRONLY, 0o600)
			if err == nil {
				_ = f.Close()
				_ = os.Remove("/var/tmp/freezereport-blocked")
			}
		}()
	})
	time.Sleep(300 * time.Millisecond)
	return fmt.Sprintf("ok stopped %d", agent)
}

// release continues the agent and thaws the root, whoever froze it.
func (s *server) release() string {
	if agent, err := findAgent(); err == nil {
		_ = unix.Kill(agent, unix.SIGCONT)
	}
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(s.root), fithawReq, 0)
	var err error
	if errno != 0 {
		err = errno
	}
	if err != nil && !errors.Is(err, unix.EINVAL) { // EINVAL: it was not frozen
		return "error: FITHAW: " + err.Error()
	}
	return "ok released"
}

// send opens the connections cmd asks for and returns; the data follows after
// the delay. Each connection stays open until the host closes it, at most two
// minutes, because closing it would be traffic too.
func send(cmd string) string {
	a, err := parseSend(cmd)
	if err != nil {
		return "error: " + err.Error()
	}
	conns := make([]net.Conn, 0, a.conns)
	for range a.conns {
		c, err := vsock.Dial(vsock.Host, a.port, nil)
		if err != nil {
			for _, c := range conns {
				_ = c.Close()
			}
			return fmt.Sprintf("error: connection %d: %v", len(conns)+1, err)
		}
		conns = append(conns, c)
	}
	data := make([]byte, a.bytes)
	start := time.Now().Add(a.delay)
	for _, c := range conns {
		go func() {
			defer c.Close()
			_ = c.SetDeadline(start.Add(2 * time.Minute))
			time.Sleep(time.Until(start))
			if _, err := c.Write(data); err == nil {
				_, _ = io.Copy(io.Discard, c)
			}
		}()
	}
	return fmt.Sprintf("ok %d", len(conns))
}

// listProcs reads pid, parent and comm of every process from /proc, and the
// cgroup of those named like the agent.
func listProcs() []procInfo {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	var procs []procInfo
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		raw := readProc(fmt.Sprintf("/proc/%d/stat", pid))
		comm, ppid, ok := parseStatHead(raw)
		if !ok {
			continue
		}
		p := procInfo{pid: pid, ppid: ppid, comm: comm}
		if comm == agentComm {
			p.cgroup = readProc(fmt.Sprintf("/proc/%d/cgroup", pid))
		}
		procs = append(procs, p)
	}
	return procs
}

// findAgent returns the pid of the guest agent, or why it is not one process.
func findAgent() (int, error) { return pickAgent(listProcs(), agentComm, agentUnit) }

// findComm returns the pid of the one process named name, journald here.
func findComm(name string) (int, bool) {
	pid, err := pickByComm(listProcs(), name)
	return pid, err == nil
}

func threadIDs(pid int) []int {
	ents, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	if err != nil {
		return nil
	}
	var ids []int
	for _, e := range ents {
		if tid, err := strconv.Atoi(e.Name()); err == nil {
			ids = append(ids, tid)
		}
	}
	return ids
}

// readProc reads a procfs file, or returns the error as its text.
func readProc(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return "(" + err.Error() + ")\n"
	}
	return string(b)
}
