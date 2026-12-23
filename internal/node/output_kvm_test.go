package node

// The output KVM tests: what a command's captured output looks like after a
// real VM, a killed node and a killed QEMU. All of them need
// BBRAFT_TEST_KVM=1 and BBRAFT_TEST_IMAGE_DIR (requireKVM) and skip without.
//
// Expected bytes come from the test's own generator (outkPattern), never from
// the node. TestKVMOutputNodeProcess and TestKVMJailOutput run the suite's
// Output group; to run only that group, select it:
//
//	go test ./internal/node -run '^TestKVMOutputNodeProcess$/^Output$'
//	go test ./internal/node -run '^TestKVMJailOutput$/^Output$'   (root, as TestKVMJailRestart)

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	outkStdout = nodev1.OutputStream_OUTPUT_STREAM_STDOUT
	outkStderr = nodev1.OutputStream_OUTPUT_STREAM_STDERR
)

// outkProcess starts a captured detached process.
func outkProcess(t *testing.T, c nodev1.NodeClient, sandbox string, pid uint32, command string, maxBytes uint64) string {
	t.Helper()
	cmd := outkCommandID()
	if _, err := c.StartProcess(t.Context(), &nodev1.StartProcessRequest{
		SandboxId: sandbox, ProcessId: pid, CommandId: cmd, Command: command,
		Capture: &nodev1.Capture{Enabled: true, MaxStreamBytes: maxBytes},
	}); err != nil {
		t.Fatalf("StartProcess(%d): %v", pid, err)
	}
	return cmd
}

// outkWantBytes fails the test unless got is exactly want.
func outkWantBytes(t *testing.T, what string, got, want []byte) {
	t.Helper()
	if bytes.Equal(got, want) {
		return
	}
	at := 0
	for at < min(len(got), len(want)) && got[at] == want[at] {
		at++
	}
	t.Errorf("%s: %d bytes, want %d; they differ first at byte %d", what, len(got), len(want), at)
}

// TestKVMOutputExact: output reads back byte for byte, on both streams, with
// zero bytes and bytes that are no UTF-8, from an Exec and a detached process,
// while it runs and after StopVM, through ReadCommandOutput and CollectOutput;
// the cap keeps its bytes; the sandbox's own log changes are noticed; a
// command without capture leaves nothing in the output directory.
func TestKVMOutputExact(t *testing.T) {
	imageDir := requireKVM(t)
	m := newKVMManagerWith(t, imageDir, nil)
	outkExact(t, startNodeClient(t, &harness{mg: m}), m.store.DataDir())
}

// TestOutputExactFake runs the body of TestKVMOutputExact against the fake
// launcher, whose guest runs real shells on the host. It cannot show what
// needs a VM: StopVM here cuts the commands by the fake's power button, not
// by a guest shutdown, and the guest's HOME is the host's, so what the
// sandbox does to its own logs is the host's filesystem at work. It is slow
// (tens of MiB through the guest service): BBRAFT_TEST_FAKE_NODETEST=1.
func TestOutputExactFake(t *testing.T) {
	requireFakeConformance(t)
	h := conformanceHarness(t)
	outkExact(t, startNodeClient(t, h), h.dataDir)
}

// outkExact is the body of TestKVMOutputExact: c is a node with real guests,
// dataDir the node's data directory.
func outkExact(t *testing.T, c nodev1.NodeClient, dataDir string) {
	t.Helper()
	id := outkCreate(t, c)
	const n0, n1 = 2<<20 + 5, 1<<20 + 13
	want0, want1 := outkPattern(0, n0), outkPattern(1, n1)
	both := outkBoth(n0, n1)

	// Every command below writes all of its output and then waits for a file
	// of the test before it ends, so that its whole output is read in every
	// page size while it runs, then again after its end (or its stop).
	streams := []struct {
		stream nodev1.OutputStream
		want   []byte
	}{{outkStdout, want0}, {outkStderr, want1}}
	pages := func(what, cmd string, ended bool) {
		t.Helper()
		for _, s := range streams {
			outkReadPages(t, c, id, cmd, s.stream, s.want, ended, fmt.Sprintf("%s %v", what, s.stream))
		}
	}
	waitAll := func(what, cmd string) {
		t.Helper()
		outkPoll(t, 5*time.Minute, "all of the output of "+what, func() bool {
			r0, err0 := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: cmd, Stream: outkStdout, Offset: n0})
			r1, err1 := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: cmd, Stream: outkStderr, Offset: n1})
			return err0 == nil && err1 == nil && r0.GetSize() == n0 && r1.GetSize() == n1
		})
	}
	release := func(gate string) {
		t.Helper()
		if res, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{SandboxId: id, Command: "touch " + gate}); err != nil || res.Exit.GetExitCode() != 0 {
			t.Fatalf("touch %s: %v, %v", gate, res, err)
		}
	}
	gated := func(gate string) string { return "; while [ ! -e " + gate + " ]; do sleep 0.05; done" }

	// An Exec: a read at the first output, every page while it runs, and
	// after it. Its events are received all along: a stream that is not read
	// would hold the node's writes back.
	execCmd := outkCommandID()
	st, err := c.Exec(t.Context(), &nodev1.ExecRequest{
		SandboxId: id, Command: both + gated("go-exec") + "; exit 7", CommandId: execCmd, TimeoutSeconds: 300,
		Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	execDone := make(chan *nodev1.ExecEvent_Exit, 1)
	go func() {
		defer close(execDone)
		sawLive := false
		for {
			ev, err := st.Recv()
			if err != nil {
				t.Errorf("Exec: %v", err)
				return
			}
			if ev.GetStdout() != nil && !sawLive {
				sawLive = true
				r, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: execCmd, Stream: outkStdout})
				if err != nil || len(r.GetData()) == 0 || r.GetDone() || !bytes.HasPrefix(want0, r.GetData()) {
					t.Errorf("read while the Exec runs: %d bytes, done %v, %v; want a prefix of its output", len(r.GetData()), r.GetDone(), err)
				}
			}
			if x := ev.GetExit(); x != nil {
				execDone <- x
				return
			}
		}
	}()
	waitAll("the Exec", execCmd)
	pages("running Exec", execCmd, false)
	release("go-exec")
	execExit, ok := <-execDone
	if !ok {
		t.Fatal("the Exec stream ended without an exit")
	}
	if execExit.GetExitCode() != 7 {
		t.Errorf("Exec exit %d, want 7", execExit.GetExitCode())
	}
	for _, tc := range streams {
		got, size, done := outkReadAll(t, c, id, execCmd, tc.stream)
		outkWantBytes(t, fmt.Sprintf("Exec %v", tc.stream), got, tc.want)
		if size != int64(len(tc.want)) || !done {
			t.Errorf("Exec %v: size %d done %v, want %d and done", tc.stream, size, done, len(tc.want))
		}
	}
	pages("ended Exec", execCmd, true)

	// A detached process that ends: every page while it runs and after its
	// end. done of a read means that the command ended AND the read reaches
	// the end: the wait for the end reads at the end of stdout.
	endCmd := outkProcess(t, c, id, 1, both+gated("go-proc")+"; exit 3", 0)
	waitAll("the process", endCmd)
	pages("running process", endCmd, false)
	release("go-proc")
	outkPoll(t, 5*time.Minute, "the process to end", func() bool {
		tail, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: endCmd, Stream: outkStdout, Offset: n0})
		if err != nil {
			t.Fatalf("read at the end of the process's output: %v", err)
		}
		return tail.GetDone()
	})
	for _, tc := range streams {
		got, _, done := outkReadAll(t, c, id, endCmd, tc.stream)
		outkWantBytes(t, fmt.Sprintf("process %v", tc.stream), got, tc.want)
		if !done {
			t.Errorf("process %v is not done", tc.stream)
		}
	}
	pages("ended process", endCmd, true)

	// A detached process that still runs at StopVM.
	stopCmd := outkProcess(t, c, id, 2, both+"; sleep 3600", 0)
	waitAll("the long process", stopCmd)
	pages("running long process", stopCmd, false)

	// The cap, and the sandbox's own changes to a log.
	capCmd := outkCommandID()
	if _, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{
		SandboxId: id, Command: outkEmit(0, 9<<20, "") + "; exit 5", CommandId: capCmd, TimeoutSeconds: 300,
		Capture: &nodev1.Capture{Enabled: true, MaxStreamBytes: 8 << 20},
	}); err != nil {
		t.Fatal(err)
	}
	// The contract: capture of a stream stops at what the journal holds when the
	// sandbox shortens or removes its log. The pause after the cut must be
	// longer than followEvery (1 s), so that a follower looks at the log between
	// the cut and the next write: a log that grows past its old length between
	// two looks is not seen as shortened.
	cutCmd := outkProcess(t, c, id, 3,
		`printf 'first\n'; sleep 2; : > "$HOME/.bbraft/processes/3.log"; sleep 4; printf 'second\n'; exit 4`, 0)
	delCmd := outkProcess(t, c, id, 4,
		`printf 'first\n'; sleep 2; rm -f "$HOME/.bbraft/processes/4.log"; sleep 4; printf 'second\n'; exit 4`, 0)

	// Both commands end by themselves before StopVM, or StopVM would end them.
	for _, cmd := range []string{cutCmd, delCmd} {
		outkPoll(t, 2*time.Minute, cmd+" to end", func() bool {
			r, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: cmd, Stream: outkStdout, Offset: 6})
			return err == nil && r.GetDone()
		})
	}

	// Not captured: nothing may reach the node's disk.
	plainID := outkCreate(t, c)
	plainExec, plainProc := outkCommandID(), outkCommandID()
	if _, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{SandboxId: plainID, Command: "echo plain", CommandId: plainExec}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.StartProcess(t.Context(), &nodev1.StartProcessRequest{SandboxId: plainID, ProcessId: 1, CommandId: plainProc, Command: "echo plain"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	for _, cmd := range []string{plainExec, plainProc} {
		_, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: plainID, CommandId: cmd, Stream: outkStdout})
		if status.Code(err) != codes.NotFound {
			t.Errorf("ReadCommandOutput of an uncaptured command = %v, want NOT_FOUND", err)
		}
	}
	if entries, err := os.ReadDir(filepath.Join(dataDir, outputDir, plainID)); err == nil && len(entries) > 0 {
		t.Errorf("output directory of a sandbox without capture holds %d entries", len(entries))
	}

	// After StopVM the long process has ended STOPPED and all its output reads.
	if _, err := c.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 5}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	for _, tc := range streams {
		got, _, done := outkReadAll(t, c, id, stopCmd, tc.stream)
		outkWantBytes(t, fmt.Sprintf("stopped process %v", tc.stream), got, tc.want)
		if !done {
			t.Errorf("stopped process %v is not done", tc.stream)
		}
	}
	pages("stopped process", stopCmd, true)

	// Everything again through CollectOutput.
	server := newOutkServer()
	all := []string{execCmd, endCmd, stopCmd, capCmd, cutCmd, delCmd}
	for _, cmd := range all {
		server.dropWhenDone(id, cmd)
	}
	sess := server.collect(t, c)
	defer sess.stop()
	check := func(name, cmd string, status nodev1.CommandStatus, exit int32, truncated bool, out, errOut []byte) {
		t.Helper()
		got := server.waitFinished(t, id, cmd, 3*time.Minute)
		f := got.finished
		if f.GetStatus() != status || f.GetTruncated() != truncated || (status == nodev1.CommandStatus_COMMAND_STATUS_EXITED && f.GetExit().GetExitCode() != exit) {
			t.Errorf("%s: finished %v, want %v exit %d truncated %v", name, f, status, exit, truncated)
		}
		outkWantBytes(t, name+" stdout", got.data[0], out)
		outkWantBytes(t, name+" stderr", got.data[1], errOut)
	}
	exited, stopped := nodev1.CommandStatus_COMMAND_STATUS_EXITED, nodev1.CommandStatus_COMMAND_STATUS_STOPPED
	check("Exec", execCmd, exited, 7, false, want0, want1)
	check("process", endCmd, exited, 3, false, want0, want1)
	check("stopped process", stopCmd, stopped, 0, false, want0, want1)
	// The cap: 8 MiB kept, the rest one gap, the exit code is the command's.
	check("capped Exec", capCmd, exited, 5, true, outkPattern(0, 8<<20), nil)
	if got, _ := server.get(id, capCmd); !slices.Equal(got.gaps[0], [][2]int64{{8 << 20, 9 << 20}}) {
		t.Errorf("capped Exec gaps %v, want one from 8 MiB to 9 MiB", got.gaps[0])
	}
	// A log the sandbox shortened or removed: capture stops at what the journal
	// holds, the end is still recorded.
	check("shortened log", cutCmd, exited, 4, true, []byte("first\n"), nil)
	check("removed log", delCmd, exited, 4, true, []byte("first\n"), nil)
	if errs := server.failures(); len(errs) > 0 {
		t.Errorf("the stream broke its own rules: %v", errs)
	}
	// Acknowledged ends drop the journals.
	outkPoll(t, time.Minute, "the journals to be dropped", func() bool {
		for _, cmd := range all {
			if _, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: cmd, Stream: outkStdout}); status.Code(err) != codes.NotFound {
				return false
			}
		}
		return true
	})
}

// TestKVMOutputNodeKill: a detached process writes numbered lines while the
// node process is killed with SIGKILL 20 times at random moments. In the end
// there is no gap and no repeat, and the exit code is there. The server model
// acknowledges some of it on the way.
func TestKVMOutputNodeKill(t *testing.T) {
	imageDir := requireKVM(t)
	n := newOutkNode(t, imageDir)
	c := n.client
	id := outkCreate(t, c)
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewPCG(uint64(seed), 77))
	between := func(lo, hi time.Duration) time.Duration { return lo + time.Duration(rng.Int64N(int64(hi-lo))) }

	cmd := outkProcess(t, c, id, 1, `i=0; while [ ! -e stop ]; do i=$((i+1)); echo "line $i"; sleep 0.01; done; exit 3`, 0)
	server := newOutkServer()
	server.dropWhenDone(id, cmd)
	for kill := range 20 {
		time.Sleep(between(200*time.Millisecond, 3*time.Second))
		if rng.IntN(2) == 0 {
			sess := server.collect(t, c)
			time.Sleep(between(300*time.Millisecond, 1500*time.Millisecond))
			sess.stop()
		}
		n.kill()
		n.start()
		if kill%5 == 4 {
			t.Logf("%d kills done", kill+1)
		}
	}
	if _, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{SandboxId: id, Command: "touch stop", TimeoutSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	sess := server.collect(t, c)
	defer sess.stop()
	got := server.waitFinished(t, id, cmd, 3*time.Minute)
	if f := got.finished; f.GetStatus() != nodev1.CommandStatus_COMMAND_STATUS_EXITED || f.GetExit().GetExitCode() != 3 || f.GetTruncated() {
		t.Errorf("finished %v, want EXITED with exit 3, not truncated", f)
	}
	if len(got.gaps[0]) != 0 {
		t.Errorf("gaps %v, want none", got.gaps[0])
	}
	lines := strings.SplitAfter(string(got.data[0]), "\n")
	if last := lines[len(lines)-1]; last != "" {
		t.Errorf("the output ends inside a line: %q", last)
	}
	lines = lines[:len(lines)-1]
	for i, l := range lines {
		if want := "line " + strconv.Itoa(i+1) + "\n"; l != want {
			t.Fatalf("line %d is %q, want %q (a gap or a repeat)", i+1, l, want)
		}
	}
	if len(lines) < 100 {
		t.Errorf("only %d lines", len(lines))
	}
	if errs := server.failures(); len(errs) > 0 {
		t.Errorf("the stream broke its own rules: %v", errs)
	}
	t.Logf("%d lines, seed %d", len(lines), seed)
}

// TestKVMOutputQEMUKilled: QEMU is killed under a running Exec and a running
// detached process. Both end LOST, truncated, each with a correct prefix.
func TestKVMOutputQEMUKilled(t *testing.T) {
	imageDir := requireKVM(t)
	m := newKVMManagerWith(t, imageDir, nil)
	c := startNodeClient(t, &harness{mg: m})
	dataDir := m.store.DataDir()
	id := outkCreate(t, c)
	execCmd := outkCommandID()
	st, err := c.Exec(t.Context(), &nodev1.ExecRequest{
		SandboxId: id, Command: "echo exec-out; sleep 3600", CommandId: execCmd, TimeoutSeconds: 3600,
		Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	execEnded := make(chan error, 1)
	go func() {
		for {
			if _, err := st.Recv(); err != nil {
				execEnded <- err
				return
			}
		}
	}()
	procCmd := outkProcess(t, c, id, 1, "echo proc-out; sleep 3600", 0)
	for cmd, want := range map[string]string{execCmd: "exec-out\n", procCmd: "proc-out\n"} {
		outkPoll(t, time.Minute, "the output of "+cmd, func() bool {
			r, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: cmd, Stream: outkStdout})
			return err == nil && string(r.GetData()) == want
		})
	}
	pids := outkQEMUPids(t, dataDir)
	if len(pids) != 1 {
		t.Fatalf("%d QEMU processes of this test, want 1", len(pids))
	}
	outkKillQEMUs(t, dataDir)
	select {
	case <-execEnded:
	case <-time.After(time.Minute):
		t.Error("the Exec did not end with its VM")
	}
	server := newOutkServer()
	sess := server.collect(t, c)
	defer sess.stop()
	for cmd, want := range map[string]string{execCmd: "exec-out\n", procCmd: "proc-out\n"} {
		got := server.waitFinished(t, id, cmd, 2*time.Minute)
		if f := got.finished; f.GetStatus() != nodev1.CommandStatus_COMMAND_STATUS_LOST || !f.GetTruncated() {
			t.Errorf("%s finished %v, want LOST, truncated", cmd, f)
		}
		outkWantBytes(t, cmd+" output", got.data[0], []byte(want))
		data, _, done := outkReadAll(t, c, id, cmd, outkStdout)
		outkWantBytes(t, cmd+" read", data, []byte(want))
		if !done {
			t.Errorf("%s is not done", cmd)
		}
	}
	if errs := server.failures(); len(errs) > 0 {
		t.Errorf("the stream broke its own rules: %v", errs)
	}
}

// TestKVMOutputOverhead measures what capture costs: 5 alternating runs with
// and without it of (a) a build-like command, much CPU and many short lines,
// and (b) a plain cat of 256 MiB (the cap keeps 8 MiB). It reports medians and
// the spread and fails on no threshold.
func TestKVMOutputOverhead(t *testing.T) {
	imageDir := requireKVM(t)
	m := newKVMManagerWith(t, imageDir, nil)
	c := startNodeClient(t, &harness{mg: m})
	id := outkCreate(t, c)
	if _, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{
		SandboxId: id, Command: "dd if=/dev/zero of=big bs=1M count=256 status=none && sync", TimeoutSeconds: 600,
	}); err != nil {
		t.Fatal(err)
	}
	for _, w := range []struct{ name, command string }{
		{"a: build-like, CPU and many short lines",
			`awk 'BEGIN { for (i = 0; i < 6000000; i++) { x += sqrt(i); if (i % 25 == 0) print "CC unit", i, x } }'`},
		{"b: cat of 256 MiB", "cat big"},
	} {
		var plain, captured []time.Duration
		run := func(capture bool) time.Duration {
			req := &nodev1.ExecRequest{SandboxId: id, Command: w.command, TimeoutSeconds: 900}
			if capture {
				req.CommandId = outkCommandID()
				req.Capture = &nodev1.Capture{Enabled: true, MaxStreamBytes: 8 << 20}
			}
			begin := time.Now()
			res, err := nodetest.Exec(t.Context(), c, req)
			took := time.Since(begin)
			if err != nil || res.Exit.GetExitCode() != 0 {
				t.Fatalf("%s: %v, %v", w.name, res, err)
			}
			return took
		}
		run(false) // warm the page cache
		for range 5 {
			plain = append(plain, run(false))
			captured = append(captured, run(true))
		}
		median := func(d []time.Duration) time.Duration {
			d = slices.Sorted(slices.Values(d))
			return d[len(d)/2]
		}
		spread := func(d []time.Duration) string {
			d = slices.Sorted(slices.Values(d))
			return fmt.Sprintf("%v..%v", d[0].Round(time.Millisecond), d[len(d)-1].Round(time.Millisecond))
		}
		mp, mc := median(plain), median(captured)
		t.Logf("%s: without capture median %v (%s), with capture median %v (%s), overhead %.1f%%",
			w.name, mp.Round(time.Millisecond), spread(plain), mc.Round(time.Millisecond), spread(captured),
			100*(float64(mc)/float64(mp)-1))
	}
}

// TestKVMOutputNodeProcess runs the suite's Output group against a node that
// is a process of its own: RestartNode is SIGKILL of that one process, and
// CrashHost also kills the QEMUs of this test, cuts every journal to its
// synced position and gives the node another boot id (a private mount
// namespace of the node alone). Where the host refuses the namespace,
// CrashHost fails with BBRAFT_TEST_REQUIRE_ALL=1 and otherwise skips with the
// reason. The jailed runs (TestKVMJailAcceptance, TestKVMJailOutput) crash
// the whole unit instead (jailKVMAttempt.crash).
func TestKVMOutputNodeProcess(t *testing.T) {
	imageDir := requireKVM(t)
	n := newOutkNode(t, imageDir)
	if n.nsErr != nil {
		t.Logf("no namespace for the node's boot id: %v", n.nsErr)
	}
	nodetest.Run(t, n.client, nodetest.Options{
		BootTimeout: 2 * time.Minute,
		FenceWatch:  2 * time.Minute,
		Phase1:      nodetest.Phase1{Stop: true},
		Phase2:      nodetest.Phase2{Reset: true},
		Phase4:      nodetest.Phase4{Output: true},
		RestartNode: n.restart,
		CrashHost:   n.crashHost,
	})
}

// TestKVMJailOutput runs the suite's Output group against the production unit
// of the jail acceptance: RestartNode is SIGKILL of the unit's main process;
// the unit comes up again, as a new invocation with a new link. CrashHost
// kills the whole unit with its QEMUs, cuts the journals and starts it with
// another boot id (jailKVMAttempt.crash). The round runs the Output group in
// TestKVMJailAcceptance; this test is the Output group alone, for a quick look.
// It needs the setup of TestKVMJailRestart (jail_kvm_test.go) and reuses its
// "restart" attempt.
func TestKVMJailOutput(t *testing.T) {
	env := jailKVMRequire(t)
	tp := kvmNetNewTopology(t, "jo")
	tp.createNamespaces(t, true)
	a := env.attempt(t, "restart", tp)
	a.stage(t)
	hub := a.startHub(t)
	a.install(t, nil)
	inv := a.start(t)
	a.assertStartupLog(t, inv)
	link := a.waitLink(t, hub)
	client := &outkFollow{hub: hub.hub, nodeID: hub.nodeID}
	again := func(down func(*testing.T, func()) (string, string)) nodetest.RestartFunc {
		return func(_ context.Context, t *testing.T, _ nodev1.NodeClient) error {
			t.Helper()
			_, next := down(t, nil)
			newLink := a.waitLink(t, hub)
			if err := jailKVMCheckNewLink(link.Done, inv, next); err != nil {
				t.Fatal(err)
			}
			link, inv = newLink, next
			return nil
		}
	}
	nodetest.Run(t, client, nodetest.Options{
		Resources:   &nodev1.Resources{Vcpus: 1, MemoryMib: 2048, DiskGib: 10},
		BootTimeout: 3 * time.Minute,
		FenceWatch:  3 * time.Minute,
		Phase1:      nodetest.Phase1{Stop: true},
		Phase2:      nodetest.Phase2{Reset: true},
		Phase4:      nodetest.Phase4{Output: true},
		RestartNode: again(a.killMain),
		CrashHost:   again(a.crash),
	})
}
