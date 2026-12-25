package memhelper

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// These tests re-execute the test binary as the helper (TestMain).

// memhelperScript writes an executable shell script that stands in for the
// helper.
func memhelperScript(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "helper.sh")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return p
}

// coverDirEnv, when set for the test run, makes the re-executed helpers
// write their coverage (a binary built with -cover) to that directory, so
// the child side (childMain, harden, readRequest) shows in a profile:
//
//	go tool covdata textfmt -i=$MEMHELPER_TEST_COVERDIR -o child.cover
//
// The helper then gets exactly one environment variable, GOCOVERDIR.
const coverDirEnv = "MEMHELPER_TEST_COVERDIR"

// memhelperChildExe is the executable of a real helper: "" (Run's default,
// /proc/self/exe, this test binary), or with coverDirEnv a wrapper that adds
// GOCOVERDIR and nothing else.
func memhelperChildExe(t *testing.T) string {
	t.Helper()
	dir := os.Getenv(coverDirEnv)
	if dir == "" {
		return ""
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return memhelperScript(t, fmt.Sprintf("exec env -i GOCOVERDIR=%q %q \"$@\"", dir, self))
}

// memhelperGone waits until pid no longer runs (absent or a zombie).
func memhelperGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return
		}
		// pid (comm) state ...: the state follows the last ')'.
		if _, rest, ok := strings.Cut(string(b[bytes.LastIndexByte(b, ')')+1:]), " "); ok && strings.HasPrefix(rest, "Z") {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("process %d still runs", pid)
}

// memhelperIsHardenFailure reports whether err is the helper refusing to run
// because it could not harden itself, as on an unprivileged laptop where
// mlockall fails.
func memhelperIsHardenFailure(t *testing.T, err error) bool {
	t.Helper()
	he, ok := errors.AsType[*HelperError](err)
	return ok && he.Code == CodeHarden
}

// memhelperCanLock applies the node's own capability rule to this process.
func memhelperCanLock() bool {
	raw, err := os.ReadFile("/proc/self/status")
	return err == nil && HelperCanLock(string(raw))
}

// memhelperSkipUnprivileged skips when the helper of step could not harden
// and this process can't give it CAP_IPC_LOCK: without the capability
// mlockall weighs the helper's whole address space against RLIMIT_MEMLOCK,
// so it may pass for one helper and not the next (the final round's full
// check: keygen hardened, the save helper did not). The node never runs a
// helper so (HelperCanLock, initMemory). With the capability a harden
// failure is a failure.
func memhelperSkipUnprivileged(t *testing.T, step string, err error) {
	t.Helper()
	if !memhelperIsHardenFailure(t, err) {
		return
	}
	if memhelperCanLock() {
		return
	}
	t.Skipf("the %s helper could not harden without CAP_IPC_LOCK (%v); %s", step, err, memhelperPrivilegedNote)
}

const memhelperPrivilegedNote = "the success path runs in TestMemHelperHardened (BBRAFT_TEST_KVM=1, as root, on p5-a's AWS run)"

// TestRunEmptyEnvironmentAndArgs: the helper inherits no environment and gets
// only the selector and the parent's pid on its command line; its status
// holds no key.
func TestRunEmptyEnvironmentAndArgs(t *testing.T) {
	t.Setenv("MEMHELPER_TEST_SECRET", "must-not-reach-the-helper")
	f := memhelperNewFixture(t)
	sealed := f.seal(t, f.public, "bx_env", "m1")
	srcR, srcW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer srcW.Close()
	// The sink is a file, as in production (the snapshot file): the helper
	// syncs it, which a pipe refuses (EINVAL on kernel 7.0).
	snap := filepath.Join(t.TempDir(), "mem")
	sink, err := os.OpenFile(snap, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := srcW.Close(); err != nil { // an empty stream
		t.Fatal(err)
	}
	spec := Spec{Executable: memhelperChildExe(t), Mode: ModeSave, DataDir: f.dataDir, SandboxID: "bx_env", MemoryID: "m1", KeyID: f.keyID,
		SealedKey: sealed, Header: memhelperHeader("bx_env", "m1", f.keyID), Workers: 1, Source: srcR, Sink: sink}
	st, raw, err := run(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if st.Test == nil {
		t.Fatalf("the test child sent no report: %s", raw)
	}
	wantEnv := 0
	if dir := os.Getenv(coverDirEnv); dir != "" {
		wantEnv = 1 // the coverage wrapper's GOCOVERDIR, nothing else
		if !slices.Equal(st.Test.Environ, []string{"GOCOVERDIR=" + dir}) {
			t.Errorf("the helper's environment holds more than GOCOVERDIR")
		}
	}
	if len(st.Test.Environ) != wantEnv {
		t.Errorf("the helper got %d environment variables, want %d", len(st.Test.Environ), wantEnv)
	}
	want := []string{HelperArg, strconv.Itoa(os.Getpid())}
	if len(st.Test.Args) != 3 || !slices.Equal(st.Test.Args[1:], want) {
		t.Errorf("helper args %q, want [<exe> %q]", st.Test.Args, want)
	}
	for _, secret := range [][]byte{sealed, f.key} {
		if bytes.Contains(raw, secret) || strings.Contains(strings.Join(st.Test.Args, " "), string(secret)) {
			t.Error("the status or the arguments hold key bytes")
		}
	}
	if !st.OK && st.Code != CodeHarden {
		t.Errorf("status %q: %s, want ok or harden", st.Code, st.Message)
	}
	// PR_SET_DUMPABLE 0 is harden's first step: after a save, and after a
	// refusal that came later (mlockall unprivileged), the helper is not
	// dumpable, by its own account.
	if st.OK || !strings.Contains(st.Message, "PR_SET_DUMPABLE") {
		switch d := st.Test.Dumpable; {
		case d == nil:
			t.Error("the helper reported no PR_GET_DUMPABLE")
		case *d != 0:
			t.Errorf("the helper reports PR_GET_DUMPABLE %d, want 0", *d)
		}
	}
	// What the helper wrote: a sealed empty stream after a save, nothing
	// after a refusal to harden; never key bytes either way.
	written, err := os.ReadFile(snap)
	if err != nil {
		t.Fatal(err)
	}
	if st.OK && (len(written) == 0 || uint64(len(written)) != st.Size) {
		t.Errorf("the snapshot file holds %d bytes, the status says %d", len(written), st.Size)
	}
	if !st.OK && len(written) != 0 {
		t.Errorf("a helper that could not harden wrote %d bytes", len(written))
	}
	for _, secret := range [][]byte{sealed, f.key} {
		if bytes.Contains(written, secret) {
			t.Error("the snapshot file holds key bytes")
		}
	}
}

// TestRunHardenOrRoundTrip runs keygen, save and load through real helpers.
// Unprivileged, mlockall fails: the helper must refuse with exactly
// CodeHarden and do nothing. A race build without CAP_IPC_LOCK skips instead:
// after mlockall(MCL_FUTURE), the race runtime's own mappings can exceed
// RLIMIT_MEMLOCK. The full check's non-race pass keeps that round-trip coverage.
func TestRunHardenOrRoundTrip(t *testing.T) {
	if memhelperRaceEnabled && !memhelperCanLock() {
		t.Skip("without CAP_IPC_LOCK, race-runtime mappings after mlockall(MCL_FUTURE) can exceed RLIMIT_MEMLOCK; the non-race memhelper run covers this round trip")
	}
	dir := t.TempDir()
	res, err := Run(t.Context(), Spec{Executable: memhelperChildExe(t), Mode: ModeKeygen, DataDir: dir})
	if err != nil {
		if !memhelperIsHardenFailure(t, err) {
			t.Fatalf("keygen: %v, want ok or a harden failure", err)
		}
		if _, serr := os.Stat(filepath.Join(dir, KeyFile)); !errors.Is(serr, os.ErrNotExist) {
			t.Errorf("a helper that could not harden made a key file: %v", serr)
		}
		t.Skipf("hardening failed here as expected unprivileged (%v); %s", err, memhelperPrivilegedNote)
	}
	memhelperRunRoundTrip(t, dir, res, nil)
}

// memhelperRunRoundTrip saves and loads a stream through two helpers. When
// during is set it is called with the save helper's pid while the save
// helper waits for its stream.
func memhelperRunRoundTrip(t *testing.T, dir string, kg Result, during func(pid int)) {
	t.Helper()
	f := memhelperFixture{dataDir: dir, public: kg.PublicKey, keyID: kg.KeyID, key: bytes.Repeat([]byte{0x5c}, 32)}
	data := memhelperStream()
	snap := filepath.Join(t.TempDir(), "mem")
	sink, err := os.OpenFile(snap, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	srcR, srcW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer srcW.Close()
	pids := make(chan int, 1)
	spec := Spec{Executable: memhelperChildExe(t), Mode: ModeSave, DataDir: dir, SandboxID: "bx_rt", MemoryID: "m1", KeyID: f.keyID,
		SealedKey: f.seal(t, f.public, "bx_rt", "m1"), Header: memhelperHeader("bx_rt", "m1", f.keyID),
		Workers: 2, Source: srcR, Sink: sink, started: func(pid int) { pids <- pid }}
	type out struct {
		res Result
		err error
	}
	done := make(chan out, 1)
	go func() {
		r, err := Run(t.Context(), spec)
		done <- out{r, err}
	}()
	pid := <-pids
	if during != nil {
		during(pid)
	}
	if _, err := srcW.Write(data); err != nil {
		// The helper closed its end early: what it reported says why
		// (a write error alone hides it).
		_ = srcW.Close()
		o := <-done
		memhelperSkipUnprivileged(t, "save", o.err)
		t.Fatalf("write the stream: %v; the save helper: %v", err, o.err)
	}
	if err := srcW.Close(); err != nil {
		t.Fatal(err)
	}
	o := <-done
	if o.err != nil {
		memhelperSkipUnprivileged(t, "save", o.err)
		t.Fatalf("save: %v", o.err)
	}
	fi, err := os.Stat(snap)
	if err != nil {
		t.Fatal(err)
	}
	if o.res.Size != uint64(fi.Size()) {
		t.Errorf("save size %d, file %d", o.res.Size, fi.Size())
	}

	src, err := os.Open(snap)
	if err != nil {
		t.Fatal(err)
	}
	qemuR, qemuW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer qemuR.Close()
	spec = Spec{Executable: memhelperChildExe(t), Mode: ModeLoad, DataDir: dir, SandboxID: "bx_rt", MemoryID: "m1", KeyID: f.keyID,
		SealedKey: f.seal(t, f.public, "bx_rt", "m1"), Workers: 2, Source: src, Sink: qemuW}
	go func() {
		r, err := Run(t.Context(), spec)
		done <- out{r, err}
	}()
	var got bytes.Buffer
	if _, err := got.ReadFrom(qemuR); err != nil {
		t.Fatal(err)
	}
	if o := <-done; o.err != nil {
		memhelperSkipUnprivileged(t, "load", o.err)
		t.Fatalf("load: %v", o.err)
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatalf("load gave %d bytes, want the %d saved", got.Len(), len(data))
	}
}

// TestRunChildDiesMidStream: a helper killed while it streams leaves no
// status; Run reports CodeInternal and does not hang.
func TestRunChildDiesMidStream(t *testing.T) {
	exe := memhelperScript(t, "head -c 1 <&5 >/dev/null\nkill -KILL $$")
	srcR, srcW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer srcW.Close()
	sink, err := os.Create(filepath.Join(t.TempDir(), "mem"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srcW.Write([]byte("xy")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err = Run(ctx, Spec{Mode: ModeSave, Executable: exe, Source: srcR, Sink: sink, Workers: 1})
	he, ok := errors.AsType[*HelperError](err)
	if !ok || he.Code != CodeInternal {
		t.Fatalf("Run: %v, want an internal HelperError", err)
	}
	if ctx.Err() != nil {
		t.Fatal("Run waited until the timeout")
	}
}

// TestRunNoStatusReportsFatalStderr: a helper that dies without a status
// reports one runtime or sanitizer fatal line, never any other stderr. The
// flood case also proves that draining and discarding stderr cannot block the
// child or make Run wait for its timeout.
func TestRunNoStatusReportsFatalStderr(t *testing.T) {
	const secret = "key-like-bytes=00112233445566778899aabbccddeeff"
	long := "fatal error: " + strings.Repeat("x", 180) + "\t" + strings.Repeat("y", 40)
	tests := []struct {
		name  string
		line  string
		after string
		flood bool
		want  string
		not   []string
	}{
		{name: "Go fatal", line: "fatal error: concurrent map writes", want: "fatal error: concurrent map writes"},
		{name: "Go runtime", line: "runtime: out of memory", want: "runtime: out of memory"},
		{name: "runtime panic", line: "panic: runtime error: index out of range [3] with length 1", want: "panic: runtime error: index out of range [3] with length 1"},
		{name: "ThreadSanitizer", line: "==2120==ERROR: ThreadSanitizer failed to allocate 0x1ff000 bytes", want: "==2120==ERROR: ThreadSanitizer failed to allocate 0x1ff000 bytes"},
		{name: "panic value is not reported", line: "panic: " + secret},
		{name: "ordinary stderr is not reported", line: "helper diagnostic: request refused"},
		{name: "sanitizer warning is not reported", line: "==2120==WARNING: ThreadSanitizer: data race"},
		{name: "only the first fatal line", line: "fatal error: first failure", after: "fatal error: " + secret, want: "fatal error: first failure"},
		{
			name: "bounded printable ASCII",
			line: long,
			want: "fatal error: " + strings.Repeat("x", 180) + "?" + strings.Repeat("y", 6),
			not:  []string{strings.Repeat("y", 7)},
		},
		{name: "output past the cap is discarded", line: "==99==ERROR: AddressSanitizer: heap-use-after-free", flood: true, want: "==99==ERROR: AddressSanitizer: heap-use-after-free"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := fmt.Sprintf("printf '%%s\\n' '%s' >&2\n", tt.line)
			if tt.after != "" {
				body += fmt.Sprintf("printf '%%s\\n' '%s' >&2\n", tt.after)
			}
			if tt.flood {
				body += "i=0\nwhile [ \"$i\" -lt 2000 ]; do\nprintf '%s\\n' 'ordinary diagnostic output that must be discarded' >&2\ni=$((i+1))\ndone\n"
			}
			body += fmt.Sprintf("printf '%%s\\n' '%s' >&2\nexit 2", secret)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			_, err := Run(ctx, Spec{Mode: ModeKeygen, Executable: memhelperScript(t, body), DataDir: t.TempDir()})
			if ctx.Err() != nil {
				t.Fatalf("Run waited for the timeout while draining stderr: %v", err)
			}
			he, ok := errors.AsType[*HelperError](err)
			if !ok || he.Code != CodeInternal {
				t.Fatalf("Run: %v, want an internal HelperError", err)
			}
			if !strings.Contains(he.Message, "exit status 2") {
				t.Errorf("the exit cause is missing: %q", he.Message)
			}
			if tt.want == "" {
				if strings.Contains(he.Message, tt.line) {
					t.Errorf("a non-fatal stderr line was reported: %q", he.Message)
				}
			} else if !strings.Contains(he.Message, tt.want) {
				t.Errorf("the fatal line is missing: %q; want it to contain %q", he.Message, tt.want)
			}
			for _, unwanted := range append(tt.not, secret, "ordinary diagnostic output") {
				if strings.Contains(he.Message, unwanted) {
					t.Errorf("stderr that must be discarded was reported (%q): %q", unwanted, he.Message)
				}
			}
			for i := range len(he.Message) {
				if he.Message[i] < 0x20 || he.Message[i] > 0x7e {
					t.Fatalf("the error holds a non-printable-ASCII byte at %d: %q", i, he.Message)
				}
			}
		})
	}
}

// TestRunCancelKillsGroup: when ctx ends, Run kills the helper and every
// process of its group, and returns the context's error.
func TestRunCancelKillsGroup(t *testing.T) {
	// The script reports its background child's pid on the sink, then
	// waits like a helper whose source never ends.
	exe := memhelperScript(t, "sleep 31 &\necho $! >&6\nexec sleep 30")
	srcR, srcW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer srcW.Close()
	sinkR, sinkW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer sinkR.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pids := make(chan int, 1)
	done := make(chan error, 1)
	go func() {
		_, err := Run(ctx, Spec{Mode: ModeSave, Executable: exe, Source: srcR, Sink: sinkW, Workers: 1,
			started: func(pid int) { pids <- pid }})
		done <- err
	}()
	pid := <-pids
	line, err := bufio.NewReader(sinkR).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	grandchild, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run: %v, want context.Canceled", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return after the cancel")
	}
	memhelperGone(t, pid)
	memhelperGone(t, grandchild)
}

// TestRunPdeathsig: a helper dies with the node that started it. The middle
// process is this test binary acting as a node (middleEnv); it is killed
// with SIGKILL, so it can't clean up.
func TestRunPdeathsig(t *testing.T) {
	exe := memhelperScript(t, "exec sleep 30")
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), middleEnv+"="+exe)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("read the helper's pid from the middle process: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	memhelperGone(t, pid)
}

// memhelperTestMiddle is the middle process of TestRunPdeathsig: it starts a
// helper whose source never ends, prints its pid and waits to be killed.
func memhelperTestMiddle(exe string) int {
	srcR, srcW, err := os.Pipe()
	if err != nil {
		return 2
	}
	defer srcW.Close()
	sinkR, sinkW, err := os.Pipe()
	if err != nil {
		return 2
	}
	defer sinkR.Close()
	_, err = Run(context.Background(), Spec{Mode: ModeSave, Executable: exe, Source: srcR, Sink: sinkW, Workers: 1,
		started: func(pid int) { fmt.Println(pid) }})
	fmt.Fprintln(os.Stderr, "middle: Run returned:", err)
	return 1
}

// TestRunClosesFilesOnEveryPath: Run owns Source and Sink and closes them
// also when it fails before or at the start.
func TestRunClosesFilesOnEveryPath(t *testing.T) {
	tests := []struct {
		name string
		spec func(src, sink *os.File) Spec
	}{
		{"start fails", func(src, sink *os.File) Spec {
			return Spec{Mode: ModeSave, Executable: filepath.Join(t.TempDir(), "missing"), Source: src, Sink: sink, Workers: 1}
		}},
		{"unknown mode", func(src, sink *os.File) Spec { return Spec{Mode: "other", Source: src, Sink: sink} }},
		{"load without sink", func(src, _ *os.File) Spec { return Spec{Mode: ModeLoad, Source: src} }},
		{"keygen given files", func(src, sink *os.File) Spec {
			return Spec{Mode: ModeKeygen, Executable: filepath.Join(t.TempDir(), "missing"), Source: src, Sink: sink}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer closeFiles(r, w)
			spec := tt.spec(r, w)
			if _, err := Run(t.Context(), spec); err == nil {
				t.Fatal("Run succeeded")
			}
			for _, f := range []*os.File{spec.Source, spec.Sink} {
				if f == nil {
					continue
				}
				if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Errorf("%s is still open after Run: %v", f.Name(), err)
				}
			}
		})
	}
}
