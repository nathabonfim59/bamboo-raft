package nodetest

// Phase 4 command output: what ReadCommandOutput and CollectOutput return
// must be, byte for byte and offset for offset, what the command wrote.

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	stdout = nodev1.OutputStream_OUTPUT_STREAM_STDOUT
	stderr = nodev1.OutputStream_OUTPUT_STREAM_STDERR

	exited  = nodev1.CommandStatus_COMMAND_STATUS_EXITED
	killed  = nodev1.CommandStatus_COMMAND_STATUS_KILLED
	stopped = nodev1.CommandStatus_COMMAND_STATUS_STOPPED
	lost    = nodev1.CommandStatus_COMMAND_STATUS_LOST

	maxOutputChunk = 256 << 10
	maxOutputRead  = 1 << 20
	maxUnacked     = 8 << 20
)

// newCommandID returns a fresh command id in the form the server uses.
func newCommandID() string { return ids.New("cmd_", 12) }

// --- Helpers ----------------------------------------------------------------------

// capture runs a captured Exec to its end.
func (s *suite) capture(t *testing.T, id, commandID, command string, maxBytes uint64) *Result {
	t.Helper()
	res, err := Exec(s.ctx(t), s.c, &nodev1.ExecRequest{
		SandboxId: id, Command: command, TimeoutSeconds: 100, CommandId: commandID,
		Capture: &nodev1.Capture{Enabled: true, MaxStreamBytes: maxBytes},
	})
	if err != nil {
		t.Fatalf("Exec(%q): %v", command, err)
	}
	return res
}

// detach starts a captured detached process.
func (s *suite) detach(t *testing.T, id string, pid uint32, commandID, command string) *nodev1.Process {
	t.Helper()
	p, err := s.c.StartProcess(s.ctx(t), &nodev1.StartProcessRequest{
		SandboxId: id, ProcessId: pid, Command: command, CommandId: commandID, Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		t.Fatalf("StartProcess(%q): %v", command, err)
	}
	return p
}

func (s *suite) read(ctx context.Context, id, commandID string, stream nodev1.OutputStream, offset int64, limit uint32) (*nodev1.ReadCommandOutputResponse, error) {
	return s.c.ReadCommandOutput(ctx, &nodev1.ReadCommandOutputRequest{
		SandboxId: id, CommandId: commandID, Stream: stream, Offset: offset, Limit: limit,
	})
}

// readAll pages through an ended command's stream from offset 0, requiring
// that no byte is missing.
func (s *suite) readAll(t *testing.T, id, commandID string, stream nodev1.OutputStream, limit uint32) []byte {
	t.Helper()
	ctx := s.ctx(t)
	var out []byte
	for {
		res, err := s.read(ctx, id, commandID, stream, int64(len(out)), limit)
		if err != nil {
			t.Fatalf("ReadCommandOutput(%s at %d): %v", stream, len(out), err)
		}
		if res.Offset != int64(len(out)) {
			t.Fatalf("ReadCommandOutput(%s at %d) starts at %d", stream, len(out), res.Offset)
		}
		want := int(limit)
		if want == 0 {
			want = maxOutputRead
		}
		if len(res.Data) > want {
			t.Fatalf("ReadCommandOutput(limit %d) returned %d bytes", limit, len(res.Data))
		}
		out = append(out, res.Data...)
		if res.Done {
			if res.Size != int64(len(out)) {
				t.Fatalf("done at %d of %d", len(out), res.Size)
			}
			return out
		}
		if len(res.Data) == 0 {
			t.Fatalf("ReadCommandOutput(%s at %d) returned nothing, size %d, not done", stream, len(out), res.Size)
		}
	}
}

// waitJournal polls until the journal's stream holds want bytes or more.
func (s *suite) waitJournal(t *testing.T, id, commandID string, stream nodev1.OutputStream, want int64) {
	t.Helper()
	ctx := s.ctx(t)
	poll(t, 30*time.Second, fmt.Sprintf("%d bytes in the journal", want), func() bool {
		res, err := s.read(ctx, id, commandID, stream, 0, 1)
		if err != nil {
			t.Fatalf("ReadCommandOutput: %v", err)
		}
		return res.Size >= want
	})
}

// discard tells the node to forget a command.
func (s *suite) discard(t *testing.T, id, commandID string) {
	t.Helper()
	c := s.collect(t)
	c.ack(&nodev1.OutputAck{SandboxId: id, CommandId: commandID, Discard: true})
	c.stop()
}

// --- A collector --------------------------------------------------------------------

type commandKey struct{ sandbox, command string }

// collectedStream is stdout or stderr of a command as one CollectOutput
// stream delivered it.
type collectedStream struct {
	start, end int64
	data       []byte // without the gaps
	gaps       []*nodev1.OutputGap
	chunks     []*nodev1.OutputChunk
}

type collectedCommand struct {
	started  *nodev1.OutputStarted
	streams  [2]collectedStream
	finished *nodev1.OutputFinished
}

// outputCollector is one CollectOutput stream. It checks the order rules of
// every event and acknowledges nothing by itself.
type outputCollector struct {
	t      *testing.T
	s      *suite
	st     grpc.BidiStreamingClient[nodev1.OutputAck, nodev1.OutputEvent]
	cancel context.CancelFunc
	done   chan struct{} // closed when the stream ended

	mu       sync.Mutex
	commands map[commandKey]*collectedCommand
	err      error // why the stream ended; nil for OK
	broken   []string
}

// collect opens a CollectOutput stream and reads it in the background.
func (s *suite) collect(t *testing.T) *outputCollector {
	t.Helper()
	ctx, cancel := context.WithCancel(s.groupCtx(t))
	st, err := s.c.CollectOutput(ctx)
	if err != nil {
		cancel()
		t.Fatalf("CollectOutput: %v", err)
	}
	c := &outputCollector{t: t, s: s, st: st, cancel: cancel, done: make(chan struct{}), commands: map[commandKey]*collectedCommand{}}
	go c.run()
	t.Cleanup(func() {
		cancel()
		<-c.done
		for _, b := range c.broken {
			t.Errorf("CollectOutput: %s", b)
		}
	})
	return c
}

func (c *outputCollector) run() {
	defer close(c.done)
	for {
		ev, err := c.st.Recv()
		c.mu.Lock()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				c.err = err
			}
			c.mu.Unlock()
			return
		}
		if msg := c.add(ev); msg != "" && len(c.broken) < 10 {
			c.broken = append(c.broken, fmt.Sprintf("%s/%s: %s", ev.SandboxId, ev.CommandId, msg))
		}
		c.mu.Unlock()
	}
}

// add files one event and returns what is wrong with it, if anything.
func (c *outputCollector) add(ev *nodev1.OutputEvent) string {
	key := commandKey{ev.SandboxId, ev.CommandId}
	cmd := c.commands[key]
	if st := ev.GetStarted(); st != nil {
		if cmd != nil {
			return "started twice"
		}
		cmd = &collectedCommand{started: st}
		cmd.streams[0].start, cmd.streams[0].end = st.StdoutOffset, st.StdoutOffset
		cmd.streams[1].start, cmd.streams[1].end = st.StderrOffset, st.StderrOffset
		c.commands[key] = cmd
		if st.StartedAtUnixMs == 0 {
			return "started without a time"
		}
		return ""
	}
	if cmd == nil {
		return fmt.Sprintf("%T before started", ev.Event)
	}
	if cmd.finished != nil {
		return fmt.Sprintf("%T after finished", ev.Event)
	}
	pick := func(st nodev1.OutputStream) *collectedStream {
		switch st {
		case stdout:
			return &cmd.streams[0]
		case stderr:
			return &cmd.streams[1]
		}
		return nil
	}
	switch e := ev.Event.(type) {
	case *nodev1.OutputEvent_Chunk:
		s := pick(e.Chunk.Stream)
		if s == nil {
			return "chunk without a stream"
		}
		if e.Chunk.Offset != s.end {
			return fmt.Sprintf("chunk at %d, expected %d", e.Chunk.Offset, s.end)
		}
		if k := len(e.Chunk.Data); k == 0 || k > maxOutputChunk {
			return fmt.Sprintf("chunk of %d bytes", k)
		}
		if e.Chunk.Seq == 0 || e.Chunk.AtUnixMs == 0 {
			return "chunk without seq or time"
		}
		if k := len(s.chunks); k > 0 && s.chunks[k-1].Seq > e.Chunk.Seq {
			return fmt.Sprintf("seq %d after %d", e.Chunk.Seq, s.chunks[k-1].Seq)
		}
		s.data = append(s.data, e.Chunk.Data...)
		s.end += int64(len(e.Chunk.Data))
		s.chunks = append(s.chunks, e.Chunk)
	case *nodev1.OutputEvent_Gap:
		s := pick(e.Gap.Stream)
		if s == nil {
			return "gap without a stream"
		}
		if e.Gap.From != s.end || e.Gap.To <= e.Gap.From {
			return fmt.Sprintf("gap [%d, %d), expected it to start at %d", e.Gap.From, e.Gap.To, s.end)
		}
		s.end = e.Gap.To
		s.gaps = append(s.gaps, e.Gap)
	case *nodev1.OutputEvent_Finished:
		f := e.Finished
		cmd.finished = f
		if f.StdoutBytes != cmd.streams[0].end || f.StderrBytes != cmd.streams[1].end {
			return fmt.Sprintf("finished at %d/%d, but the events end at %d/%d", f.StdoutBytes, f.StderrBytes, cmd.streams[0].end, cmd.streams[1].end)
		}
		if (f.Status == exited) != (f.Exit != nil) || f.Status == nodev1.CommandStatus_COMMAND_STATUS_UNSPECIFIED || f.FinishedAtUnixMs == 0 {
			return fmt.Sprintf("finished with status %s, exit %v, at %d", f.Status, f.Exit, f.FinishedAtUnixMs)
		}
		if len(cmd.streams[0].gaps)+len(cmd.streams[1].gaps) > 0 && !f.Truncated {
			return "a gap, but not truncated"
		}
	default:
		return "empty event"
	}
	return ""
}

// wait polls until ok holds for the command as received so far, and returns
// it. ok runs under the collector's lock.
func (c *outputCollector) wait(id, commandID, what string, ok func(*collectedCommand) bool) *collectedCommand {
	c.t.Helper()
	deadline := time.Now().Add(c.s.opts.Phase4.FlushTimeout)
	for {
		c.mu.Lock()
		cmd := c.commands[commandKey{id, commandID}]
		if cmd != nil && ok(cmd) {
			c.mu.Unlock()
			return cmd
		}
		err := c.err
		c.mu.Unlock()
		if time.Now().After(deadline) {
			c.t.Fatalf("CollectOutput: no %s of %s after %v (stream error: %v)", what, commandID, c.s.opts.Phase4.FlushTimeout, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *outputCollector) waitStarted(id, commandID string) *collectedCommand {
	c.t.Helper()
	return c.wait(id, commandID, "started", func(*collectedCommand) bool { return true })
}

func (c *outputCollector) waitFinished(id, commandID string) *collectedCommand {
	c.t.Helper()
	return c.wait(id, commandID, "finished", func(cmd *collectedCommand) bool { return cmd.finished != nil })
}

// seen reports whether any event of a command came.
func (c *outputCollector) seen(id, commandID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.commands[commandKey{id, commandID}] != nil
}

// received is how many bytes of chunk data came of the given commands, or of
// every command on the stream when none is given. Every command includes
// journals left by earlier tests: a journal outlives DeleteVM, and each new
// stream delivers it again until it is acknowledged.
func (c *outputCollector) received(only ...commandKey) (n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, cmd := range c.commands {
		if len(only) == 0 || slices.Contains(only, key) {
			n += len(cmd.streams[0].data) + len(cmd.streams[1].data)
		}
	}
	return n
}

// logOthers logs every command on the stream other than mine, with its bytes,
// so a count that includes a stray journal names it.
func (c *outputCollector) logOthers(mine ...commandKey) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, cmd := range c.commands {
		if !slices.Contains(mine, key) {
			c.t.Logf("also delivered: %s/%s, %d stdout and %d stderr bytes", key.sandbox, key.command, len(cmd.streams[0].data), len(cmd.streams[1].data))
		}
	}
}

func (c *outputCollector) ack(a *nodev1.OutputAck) {
	c.t.Helper()
	if err := c.st.Send(a); err != nil {
		c.t.Fatalf("send an ack: %v", err)
	}
}

// finish acknowledges a finished command completely and waits until the node
// dropped its journal.
func (c *outputCollector) finish(id, commandID string) {
	c.t.Helper()
	f := c.waitFinished(id, commandID).finished
	c.ack(&nodev1.OutputAck{SandboxId: id, CommandId: commandID, StdoutOffset: f.StdoutBytes, StderrOffset: f.StderrBytes, Finished: true})
	c.s.waitDropped(c.t, id, commandID)
}

func (s *suite) waitDropped(t *testing.T, id, commandID string) {
	t.Helper()
	ctx := s.ctx(t)
	poll(t, 10*time.Second, "the journal to go", func() bool {
		_, err := s.read(ctx, id, commandID, stdout, 0, 1)
		return status.Code(err) == codes.NotFound
	})
}

// stop half-closes the stream and waits for its OK, after which the node has
// applied every ack sent on it.
func (c *outputCollector) stop() {
	c.t.Helper()
	c.st.CloseSend()
	if err := c.ended(); err != nil {
		c.t.Fatalf("CollectOutput after CloseSend: %v, want OK", err)
	}
}

// ended waits for the stream's end and returns its status.
func (c *outputCollector) ended() error {
	c.t.Helper()
	select {
	case <-c.done:
	case <-time.After(20 * time.Second):
		c.t.Fatal("CollectOutput did not end")
	}
	return c.err
}

// --- Cases -------------------------------------------------------------------------------

func (s *suite) testOutput(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	t.Run("Binary", func(t *testing.T) { s.testOutputBinary(t, id) })
	t.Run("Endings", func(t *testing.T) { s.testOutputEndings(t, id) })
	t.Run("NotCaptured", func(t *testing.T) { s.testOutputNotCaptured(t, id) })
	t.Run("Repeated", func(t *testing.T) { s.testOutputRepeated(t, id) })
	t.Run("Cap", func(t *testing.T) { s.testOutputCap(t, id) })
	t.Run("ReadErrors", func(t *testing.T) { s.testOutputReadErrors(t, id) })
	t.Run("JournalFirst", func(t *testing.T) { s.testOutputJournalFirst(t, id) })
	t.Run("Detached", func(t *testing.T) { s.testOutputDetached(t, id) })
	t.Run("Redelivery", func(t *testing.T) { s.testOutputRedelivery(t, id) })
	t.Run("Superseded", func(t *testing.T) { s.testOutputSuperseded(t, id) })
	t.Run("Window", func(t *testing.T) { s.testOutputWindow(t, id) })
	t.Run("Discard", func(t *testing.T) { s.testOutputDiscard(t, id) })
	t.Run("ShortenedLog", func(t *testing.T) { s.testOutputShortenedLog(t, id) })
	if s.opts.Phase1.Stop {
		t.Run("Stop", s.testOutputStop)
	}
	t.Run("Delete", s.testOutputDelete)
	if s.opts.Phase2.Reset {
		t.Run("Reset", s.testOutputReset)
	}
	t.Run("NodeRestart", s.testOutputNodeRestart)
	t.Run("HostCrash", s.testOutputHostCrash)
}

// testOutputBinary: random bytes and every byte value on both streams, in odd
// sizes, read back by pages of several sizes and through the collector.
func (s *suite) testOutputBinary(t *testing.T, id string) {
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	random := func(n int) []byte { b := make([]byte, n); rand.Read(b); return b }
	for _, tc := range []struct {
		name     string
		out, err []byte
		limits   []uint32
	}{
		{"Small", append(all, "no final newline"...), []byte{0}, []uint32{1, 7, 0}},
		{"Empty", nil, nil, []uint32{0, 1}},
		{"Large", random(5<<20 + 1), random(1<<20 + 3), []uint32{4095, maxOutputRead}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.putBytes(t, id, "out.bin", tc.out)
			s.putBytes(t, id, "err.bin", tc.err)
			cmd := newCommandID()
			res := s.capture(t, id, cmd, "{ head -c 1 err.bin >&2; cat out.bin & tail -c +2 err.bin >&2; wait; }", 0)
			if res.Stdout != string(tc.out) || res.Stderr != string(tc.err) {
				t.Fatalf("live output of %d and %d bytes, want %d and %d, or it differs", len(res.Stdout), len(res.Stderr), len(tc.out), len(tc.err))
			}
			for _, limit := range tc.limits {
				if got := s.readAll(t, id, cmd, stdout, limit); !bytes.Equal(got, tc.out) {
					t.Errorf("limit %d: stdout of %d bytes, want %d, or it differs", limit, len(got), len(tc.out))
				}
				if got := s.readAll(t, id, cmd, stderr, limit); !bytes.Equal(got, tc.err) {
					t.Errorf("limit %d: stderr of %d bytes, want %d, or it differs", limit, len(got), len(tc.err))
				}
			}
			c := s.collect(t)
			got := c.waitFinished(id, cmd)
			if !bytes.Equal(got.streams[0].data, tc.out) || !bytes.Equal(got.streams[1].data, tc.err) {
				t.Errorf("collected %d and %d bytes, want %d and %d, or they differ", len(got.streams[0].data), len(got.streams[1].data), len(tc.out), len(tc.err))
			}
			if f := got.finished; f.Status != exited || f.Exit.ExitCode == nil || *f.Exit.ExitCode != 0 || f.Truncated {
				t.Errorf("finished = %v, want exit 0, not truncated", f)
			}
			if got.started.ProcessId != 0 {
				t.Errorf("an Exec started with process_id %d", got.started.ProcessId)
			}
			c.finish(id, cmd)
		})
	}
}

// testOutputEndings: how a command ended is in its finished event.
func (s *suite) testOutputEndings(t *testing.T, id string) {
	c := s.collect(t)
	run := func(command string, timeout uint32) *nodev1.OutputFinished {
		t.Helper()
		cmd := newCommandID()
		if _, err := Exec(s.ctx(t), s.c, &nodev1.ExecRequest{SandboxId: id, Command: command, TimeoutSeconds: timeout, CommandId: cmd, Capture: &nodev1.Capture{Enabled: true}}); err != nil {
			t.Fatalf("Exec(%q): %v", command, err)
		}
		f := c.waitFinished(id, cmd).finished
		c.finish(id, cmd)
		return f
	}
	if f := run("echo out; exit 7", 60); f.Status != exited || f.Exit.GetExitCode() != 7 || f.StdoutBytes != 4 {
		t.Errorf("exit 7: %v", f)
	}
	if f := run("kill -TERM $$", 60); f.Status != exited || f.Exit.ExitCode != nil || f.Exit.Signal != "SIGTERM" {
		t.Errorf("signal: %v", f)
	}
	if f := run("echo early; sleep 60", 1); f.Status != exited || !f.Exit.TimedOut || f.StdoutBytes != 6 {
		t.Errorf("timeout: %v", f)
	}

	// The caller goes away.
	cmd := newCommandID()
	ctx, cancel := context.WithCancel(s.ctx(t))
	defer cancel()
	st, err := s.c.Exec(ctx, &nodev1.ExecRequest{SandboxId: id, Command: "echo first; sleep 60; echo never", CommandId: cmd, Capture: &nodev1.Capture{Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	for {
		ev, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if ev.GetStdout() != nil {
			break
		}
	}
	cancel()
	got := c.waitFinished(id, cmd)
	if got.finished.Status != killed || string(got.streams[0].data) != "first\n" {
		t.Errorf("cancelled Exec: %v with output %q, want KILLED with \"first\\n\"", got.finished, got.streams[0].data)
	}
	c.finish(id, cmd)
}

// testOutputNotCaptured: no journal without capture, for a command that never
// started, or under a bad id.
func (s *suite) testOutputNotCaptured(t *testing.T, id string) {
	ctx := s.ctx(t)
	c := s.collect(t)
	off, failed, last := newCommandID(), newCommandID(), newCommandID()
	if _, err := Exec(ctx, s.c, &nodev1.ExecRequest{SandboxId: id, Command: "echo private", CommandId: off, Capture: &nodev1.Capture{}}); err != nil {
		t.Fatal(err)
	}
	_, err := s.read(ctx, id, off, stdout, 0, 0)
	wantCode(t, err, codes.NotFound)

	on := &nodev1.Capture{Enabled: true}
	_, err = Exec(ctx, s.c, &nodev1.ExecRequest{SandboxId: id, Command: "true", Cwd: "/etc", CommandId: failed, Capture: on})
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.read(ctx, id, failed, stdout, 0, 0)
	wantCode(t, err, codes.NotFound)
	for _, bad := range []string{"", "a/b", "..", "a b", strings.Repeat("x", 65)} {
		_, err = Exec(ctx, s.c, &nodev1.ExecRequest{SandboxId: id, Command: "true", CommandId: bad, Capture: on})
		wantCode(t, err, codes.InvalidArgument)
		_, err = s.c.StartProcess(ctx, &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 8001, Command: "true", CommandId: bad, Capture: on})
		wantCode(t, err, codes.InvalidArgument)
	}

	s.capture(t, id, last, "true", 0)
	c.waitFinished(id, last)
	if c.seen(id, off) || c.seen(id, failed) {
		t.Error("an event of a command without a journal")
	}
	c.finish(id, last)
}

// testOutputRepeated: one command_id never runs two commands.
func (s *suite) testOutputRepeated(t *testing.T, id string) {
	ctx := s.ctx(t)
	on := &nodev1.Capture{Enabled: true}
	cmd := newCommandID()
	run := "echo x >> repeated.txt; echo ran"
	s.capture(t, id, cmd, run, 0)
	for _, command := range []string{run, "echo other"} {
		_, err := Exec(ctx, s.c, &nodev1.ExecRequest{SandboxId: id, Command: command, CommandId: cmd, Capture: on})
		wantCode(t, err, codes.AlreadyExists)
	}
	if got := s.exec(t, id, "cat repeated.txt").Stdout; got != "x\n" {
		t.Errorf("the command ran %d times", strings.Count(got, "x"))
	}
	if got := s.readAll(t, id, cmd, stdout, 0); string(got) != "ran\n" {
		t.Errorf("a refused Exec changed the journal to %q", got)
	}

	start := func(pid uint32, commandID, command string) (*nodev1.Process, error) {
		return s.c.StartProcess(ctx, &nodev1.StartProcessRequest{SandboxId: id, ProcessId: pid, Command: command, CommandId: commandID, Capture: on})
	}
	detached := newCommandID()
	first, err := start(8101, detached, "echo detached")
	if err != nil {
		t.Fatal(err)
	}
	again, err := start(8101, detached, "echo detached")
	if err != nil || again.Pid != first.Pid {
		t.Errorf("repeated StartProcess = %v, %v; want the process with pid %d", again, err, first.Pid)
	}
	_, err = start(8102, detached, "echo detached")
	wantCode(t, err, codes.AlreadyExists)
	_, err = start(8101, detached, "echo changed")
	wantCode(t, err, codes.AlreadyExists)
	_, err = start(8101, newCommandID(), "echo detached")
	wantCode(t, err, codes.AlreadyExists)
	_, err = start(8102, cmd, run)
	wantCode(t, err, codes.AlreadyExists)
	_, err = s.c.GetProcess(ctx, &nodev1.GetProcessRequest{SandboxId: id, ProcessId: 8102})
	wantCode(t, err, codes.NotFound)

	c := s.collect(t)
	c.finish(id, cmd)
	c.finish(id, detached)
	// With the journal gone only process_id counts, as without capture.
	if again, err = start(8101, detached, "echo detached"); err != nil || again.Pid != first.Pid {
		t.Errorf("StartProcess after the collection = %v, %v; want the old process", again, err)
	}
}

// testOutputCap: max_stream_bytes keeps a prefix; the command and its live
// output go on, and the rest is one gap.
func (s *suite) testOutputCap(t *testing.T, id string) {
	const limit, total = 1<<20 + 11, 3<<20 + 5
	data := make([]byte, total)
	rand.Read(data)
	s.putBytes(t, id, "cap.bin", data)
	cmd := newCommandID()
	res := s.capture(t, id, cmd, "cat cap.bin; echo short >&2; exit 3", limit)
	if res.Stdout != string(data) || res.Exit.GetExitCode() != 3 {
		t.Errorf("live output of %d bytes, exit %v; want all %d and exit 3", len(res.Stdout), res.Exit, total)
	}
	ctx := s.ctx(t)
	var kept []byte
	for int64(len(kept)) < limit {
		r, err := s.read(ctx, id, cmd, stdout, int64(len(kept)), 0)
		if err != nil || r.Offset != int64(len(kept)) || len(r.Data) == 0 || r.Size != total || r.Done {
			t.Fatalf("read at %d: offset %d, %d bytes, size %d, done %v, %v", len(kept), r.GetOffset(), len(r.GetData()), r.GetSize(), r.GetDone(), err)
		}
		kept = append(kept, r.Data...)
	}
	if !bytes.Equal(kept, data[:limit]) {
		t.Errorf("kept %d bytes, want the first %d", len(kept), limit)
	}
	for _, offset := range []int64{limit, limit + 1000} { // the gap reads as a jump to its end
		r, err := s.read(ctx, id, cmd, stdout, offset, 0)
		if err != nil || r.Offset != total || len(r.Data) != 0 || !r.Done {
			t.Errorf("read in the gap = %v, %v; want offset %d, done", r, err, total)
		}
	}
	c := s.collect(t)
	got := c.waitFinished(id, cmd)
	out := got.streams[0]
	if !bytes.Equal(out.data, data[:limit]) || len(out.gaps) != 1 || out.gaps[0].From != limit || out.gaps[0].To != total {
		t.Errorf("collected %d bytes and gaps %v, want %d bytes and [%d, %d)", len(out.data), out.gaps, limit, limit, total)
	}
	if f := got.finished; !f.Truncated || f.Exit.GetExitCode() != 3 || string(got.streams[1].data) != "short\n" {
		t.Errorf("finished = %v, stderr %q; want truncated, exit 3, stderr whole", f, got.streams[1].data)
	}
	c.finish(id, cmd)
}

func (s *suite) testOutputReadErrors(t *testing.T, id string) {
	ctx := s.ctx(t)
	cmd := newCommandID()
	s.capture(t, id, cmd, "echo hello", 0)
	r, err := s.read(ctx, id, cmd, stdout, 1000, 0)
	if err != nil || r.Offset != 6 || len(r.Data) != 0 || r.Size != 6 || !r.Done {
		t.Errorf("read past the end = %v, %v; want nothing at 6, done", r, err)
	}
	_, err = s.read(ctx, id, newCommandID(), stdout, 0, 0)
	wantCode(t, err, codes.NotFound)
	_, err = s.read(ctx, ids.Sandbox(), cmd, stdout, 0, 0) // ids are per sandbox
	wantCode(t, err, codes.NotFound)
	_, err = s.read(ctx, id, cmd, nodev1.OutputStream_OUTPUT_STREAM_UNSPECIFIED, 0, 0)
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.read(ctx, id, cmd, stdout, -1, 0)
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.read(ctx, id, cmd, stdout, 0, maxOutputRead+1)
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.read(ctx, id, "../"+cmd, stdout, 0, 0)
	wantCode(t, err, codes.InvalidArgument)
	s.discard(t, id, cmd)
}

// testOutputJournalFirst: when the caller gets a frame, the journal already
// has it; when it gets the exit, the journal is complete.
func (s *suite) testOutputJournalFirst(t *testing.T, id string) {
	ctx := s.ctx(t)
	cmd := newCommandID()
	st, err := s.c.Exec(ctx, &nodev1.ExecRequest{
		SandboxId: id, Command: "for i in 1 2 3 4 5; do echo line $i; sleep 0.1; done",
		CommandId: cmd, Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	var live []byte
	for {
		ev, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		live = append(live, ev.GetStdout()...)
		r, err := s.read(ctx, id, cmd, stdout, 0, 0)
		if err != nil {
			t.Fatalf("read while running: %v", err)
		}
		if !bytes.HasPrefix(r.Data, live) {
			t.Fatalf("the caller saw %q, the journal has %q", live, r.Data)
		}
		if ev.GetExit() != nil {
			if !r.Done || !bytes.Equal(r.Data, live) {
				t.Errorf("after the exit the journal has %q, done %v; want %q, done", r.Data, r.Done, live)
			}
			break
		}
		if r.Done {
			t.Error("done before the exit")
		}
	}
	s.discard(t, id, cmd)
}

// testOutputDetached: a detached process is followed without anyone
// attached, and waiting output reaches the collector while it runs.
func (s *suite) testOutputDetached(t *testing.T, id string) {
	ctx := s.ctx(t)
	cmd := newCommandID()
	s.detach(t, id, 8201, cmd, "echo one; echo err >&2; while [ ! -e go8201 ]; do sleep 0.05; done; echo two; exit 4")
	s.waitJournal(t, id, cmd, stdout, 4)
	r, err := s.read(ctx, id, cmd, stdout, 0, 0)
	if err != nil || string(r.Data) != "one\n" || r.Done {
		t.Errorf("read while running = %v, %v; want \"one\\n\", not done", r, err)
	}
	c := s.collect(t)
	got := c.wait(id, cmd, "output of the running process", func(cmd *collectedCommand) bool {
		return len(cmd.streams[0].data) >= 4 && len(cmd.streams[1].data) >= 4
	})
	if got.started.ProcessId != 8201 {
		t.Errorf("started with process_id %d", got.started.ProcessId)
	}
	s.exec(t, id, "touch go8201")
	got = c.waitFinished(id, cmd)
	if string(got.streams[0].data) != "one\ntwo\n" || string(got.streams[1].data) != "err\n" {
		t.Errorf("collected %q and %q", got.streams[0].data, got.streams[1].data)
	}
	if f := got.finished; f.Status != exited || f.Exit.GetExitCode() != 4 || f.Truncated {
		t.Errorf("finished = %v, want exit 4", f)
	}
	c.finish(id, cmd)
}

// testOutputRedelivery: what was not acknowledged comes again, from exactly
// the acknowledged offset, until the end itself is acknowledged.
func (s *suite) testOutputRedelivery(t *testing.T, id string) {
	ctx := s.ctx(t)
	data := make([]byte, 700<<10+7)
	rand.Read(data)
	s.putBytes(t, id, "redeliver.bin", data)
	cmd := newCommandID()
	s.capture(t, id, cmd, "cat redeliver.bin; echo err >&2", 0)
	end := int64(len(data))
	// expect opens a stream and checks that it delivers data[from:].
	expect := func(from, errFrom int64) *outputCollector {
		t.Helper()
		c := s.collect(t)
		got := c.waitFinished(id, cmd)
		if got.started.StdoutOffset != from || got.started.StderrOffset != errFrom {
			t.Fatalf("started at %d/%d, want %d/%d", got.started.StdoutOffset, got.started.StderrOffset, from, errFrom)
		}
		if !bytes.Equal(got.streams[0].data, data[from:]) || string(got.streams[1].data) != "err\n"[errFrom:] {
			t.Fatalf("redelivered %d bytes from %d, want %d, or they differ", len(got.streams[0].data), from, end-from)
		}
		return c
	}
	ack := func(c *outputCollector, out, err int64, finished bool) {
		t.Helper()
		c.ack(&nodev1.OutputAck{SandboxId: id, CommandId: cmd, StdoutOffset: out, StderrOffset: err, Finished: finished})
	}

	c := expect(0, 0)
	c.cancel() // the server died before it acknowledged anything
	c.ended()

	const part = 300<<10 + 1 // inside a chunk
	c = expect(0, 0)
	ack(c, part, 0, false)
	ack(c, 10, 0, false) // an ack never moves back
	c.stop()
	if r, err := s.read(ctx, id, cmd, stdout, part, 0); err != nil || !bytes.Equal(r.Data, data[part:]) {
		t.Errorf("read from the acknowledged offset: %d bytes, %v", len(r.GetData()), err)
	}
	// Below it the node may have released the bytes, but never returns others.
	if r, err := s.read(ctx, id, cmd, stdout, 5, 100); err != nil {
		wantCode(t, err, codes.NotFound)
	} else if r.Offset != 5 || !bytes.Equal(r.Data, data[5:105]) {
		t.Errorf("read below the acknowledged offset: offset %d, %d bytes", r.Offset, len(r.Data))
	}

	c = expect(part, 0)
	ack(c, end-1, 4, true) // one byte short: the end does not count
	c.ack(&nodev1.OutputAck{SandboxId: id, CommandId: newCommandID(), StdoutOffset: 5, Finished: true})
	c.stop()

	c = expect(end-1, 4)
	ack(c, end+100, 4, false) // past the end counts as the end
	c.stop()

	c = expect(end, 4) // all bytes acknowledged, the end not
	ack(c, end, 4, true)
	c.stop()
	s.waitDropped(t, id, cmd)
	other := newCommandID()
	s.capture(t, id, other, "true", 0)
	c = s.collect(t)
	c.waitFinished(id, other)
	if c.seen(id, cmd) {
		t.Error("an event of a command whose end was acknowledged")
	}
	c.finish(id, other)
}

// testOutputSuperseded: a newer stream ends the older one, also when the
// older one's client stopped reading.
func (s *suite) testOutputSuperseded(t *testing.T, id string) {
	cmd := newCommandID()
	s.capture(t, id, cmd, "echo kept", 0)
	older := s.collect(t)
	older.waitFinished(id, cmd)
	newer := s.collect(t)
	wantCode(t, older.ended(), codes.Aborted)
	if got := newer.waitFinished(id, cmd); string(got.streams[0].data) != "kept\n" {
		t.Errorf("the newer stream got %q", got.streams[0].data)
	}

	// The end of a replaced stream must not end the one that replaced it.
	later := newCommandID()
	s.capture(t, id, later, "echo later", 0)
	newer.finish(id, later)

	big := newCommandID()
	s.capture(t, id, big, "head -c 4194304 /dev/zero", 0)
	ctx, cancel := context.WithCancel(s.ctx(t))
	defer cancel()
	stuck, err := s.c.CollectOutput(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantCode(t, newer.ended(), codes.Aborted)
	time.Sleep(500 * time.Millisecond) // its flow-control window fills
	newest := s.collect(t)
	if got := newest.waitFinished(id, big); len(got.streams[0].data) != 4<<20 {
		t.Errorf("after a stuck stream: %d bytes", len(got.streams[0].data))
	}
	for err == nil {
		_, err = stuck.Recv()
	}
	wantCode(t, err, codes.Aborted)
	newest.finish(id, cmd)
	newest.finish(id, big)
}

// testOutputWindow: at most 8 MiB wait for acks, all commands together, and
// acks let the rest through. The stream may also deliver journals of earlier
// tests (a journal outlives DeleteVM): their unacknowledged bytes count in the
// window, but only a and b in what must arrive.
func (s *suite) testOutputWindow(t *testing.T, id string) {
	const size = 6 << 20
	a, b := newCommandID(), newCommandID()
	mine := []commandKey{{id, a}, {id, b}}
	c := s.collect(t)
	s.capture(t, id, a, fmt.Sprintf("head -c %d /dev/zero", size), 0)
	s.capture(t, id, b, fmt.Sprintf("head -c %d /dev/zero", size), 0)
	settled := func() int {
		t.Helper()
		last := -1
		poll(t, s.opts.Phase4.FlushTimeout, "the stream to pause", func() bool {
			n := c.received()
			if n == last && n > 0 {
				return true
			}
			last = n
			time.Sleep(time.Second)
			return false
		})
		return last
	}
	if n := settled(); n > maxUnacked || n <= maxUnacked-maxOutputChunk {
		t.Errorf("%d bytes came without an ack, want at most %d and nearly that", n, maxUnacked)
	}
	for _, cmd := range []string{a, b, a, b} {
		c.mu.Lock()
		var end int64
		if got := c.commands[commandKey{id, cmd}]; got != nil {
			end = got.streams[0].end
		}
		c.mu.Unlock()
		c.ack(&nodev1.OutputAck{SandboxId: id, CommandId: cmd, StdoutOffset: end})
	}
	c.finish(id, a)
	c.finish(id, b)
	c.logOthers(mine...)
	if n := c.received(mine...); n != 2*size {
		t.Errorf("received %d bytes of the two commands, want %d", n, 2*size)
	}
}

// testOutputDiscard: a discarded command loses its journal at once and goes
// on running.
func (s *suite) testOutputDiscard(t *testing.T, id string) {
	ctx := s.ctx(t)
	cmd, after := newCommandID(), newCommandID()
	s.detach(t, id, 8301, cmd, "echo before; while [ ! -e go8301 ]; do sleep 0.05; done; echo after")
	s.waitJournal(t, id, cmd, stdout, 7)
	c := s.collect(t)
	c.waitStarted(id, cmd)
	c.ack(&nodev1.OutputAck{SandboxId: id, CommandId: cmd, Discard: true})
	s.waitDropped(t, id, cmd)
	p, err := s.c.GetProcess(ctx, &nodev1.GetProcessRequest{SandboxId: id, ProcessId: 8301})
	if err != nil || p.Process.State != nodev1.ProcessState_PROCESS_STATE_RUNNING {
		t.Fatalf("the discarded command: %v, %v; want it RUNNING", p, err)
	}
	s.exec(t, id, "touch go8301")
	waitOutput(t, ctx, s.c, id, 8301, "before\nafter\n")
	c.stop()
	s.capture(t, id, after, "true", 0)
	c = s.collect(t)
	c.waitFinished(id, after)
	if c.seen(id, cmd) {
		t.Error("an event of a discarded command")
	}
	_, err = s.read(ctx, id, cmd, stdout, 0, 0)
	wantCode(t, err, codes.NotFound)
	c.finish(id, after)
}

// testOutputShortenedLog: a sandbox that empties its own log changes nothing
// that was captured, and the command's end is still recorded.
func (s *suite) testOutputShortenedLog(t *testing.T, id string) {
	cmd := newCommandID()
	p := s.detach(t, id, 8401, cmd, "echo captured; echo err >&2; while [ ! -e go8401 ]; do sleep 0.05; done; exit 5")
	s.waitJournal(t, id, cmd, stdout, 9)
	s.waitJournal(t, id, cmd, stderr, 4)
	log := strings.TrimPrefix(p.LogPath, "/home/user/")
	s.exec(t, id, ": > '"+log+"'")
	time.Sleep(200 * time.Millisecond)
	s.exec(t, id, "touch go8401")
	c := s.collect(t)
	got := c.waitFinished(id, cmd)
	if string(got.streams[0].data) != "captured\n" || string(got.streams[1].data) != "err\n" {
		t.Errorf("collected %q and %q", got.streams[0].data, got.streams[1].data)
	}
	if f := got.finished; f.Status != exited || f.Exit.GetExitCode() != 5 || !f.Truncated {
		t.Errorf("finished = %v, want exit 5 and truncated", f)
	}
	c.finish(id, cmd)
}

// testOutputStop: StopVM takes a writing process's output up to its cut, and
// the journal stays readable without a VM.
func (s *suite) testOutputStop(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	writer, foreground, ended := newCommandID(), newCommandID(), newCommandID()
	s.capture(t, id, ended, "echo ended", 0)
	p := s.detach(t, id, 1, writer, "i=0; while :; do i=$((i+1)); echo line $i; done")
	execErr := make(chan error, 1)
	go func() {
		_, err := Exec(ctx, s.c, &nodev1.ExecRequest{SandboxId: id, Command: "echo fg; sleep 300", CommandId: foreground, Capture: &nodev1.Capture{Enabled: true}})
		execErr <- err
	}()
	s.waitJournal(t, id, writer, stdout, 64<<10)
	poll(t, 30*time.Second, "the Exec in the journal", func() bool {
		r, err := s.read(ctx, id, foreground, stdout, 0, 0)
		return err == nil && string(r.Data) == "fg\n"
	})
	before, err := s.c.GetProcess(ctx, &nodev1.GetProcessRequest{SandboxId: id, ProcessId: 1, StdoutOffset: new(int64(0)), LimitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	s.stop(t, id)
	wantCut(t, execErr, "StopVM")

	// Complete as soon as StopVM returned.
	got := s.readAll(t, id, writer, stdout, 0)
	if int64(len(got)) < before.Process.StdoutSize {
		t.Errorf("the journal has %d bytes, the log had %d before the stop", len(got), before.Process.StdoutSize)
	}
	if out := s.readAll(t, id, ended, stdout, 0); string(out) != "ended\n" {
		t.Errorf("after the stop an ended command reads %q", out)
	}
	c := s.collect(t)
	// Acknowledge as it comes: the writer may have filled the window.
	s.drain(t, c, id, writer, got)
	fg := c.waitFinished(id, foreground)
	if fg.finished.Status != stopped || string(fg.streams[0].data) != "fg\n" {
		t.Errorf("the Exec under a StopVM: %v with %q, want STOPPED", fg.finished, fg.streams[0].data)
	}
	c.finish(id, foreground)

	// The log on the disk starts with what was captured.
	if _, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	_, log, err := ReadFile(ctx, s.c, &nodev1.ReadFileRequest{SandboxId: id, Path: p.LogPath})
	if err != nil {
		t.Fatalf("read the log: %v", err)
	}
	if !bytes.HasPrefix(log, got) {
		t.Errorf("the log of %d bytes does not start with the %d captured ones", len(log), len(got))
	}
	if out := s.readAll(t, id, ended, stdout, 0); string(out) != "ended\n" {
		t.Errorf("after StartVM an ended command reads %q", out)
	}
	c.finish(id, ended)
}

// wantCut requires that an Exec in the background fails soon after what.
func wantCut(t *testing.T, execErr <-chan error, what string) {
	t.Helper()
	select {
	case err := <-execErr:
		if err == nil {
			t.Errorf("an Exec ended normally across %s", what)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("an Exec outlived %s", what)
	}
}

// drain collects a stopped command while acknowledging it, checks it against
// want, its status STOPPED without truncation, and finishes it.
func (s *suite) drain(t *testing.T, c *outputCollector, id, cmd string, want []byte) {
	t.Helper()
	acked := int64(-1)
	got := c.wait(id, cmd, "finished", func(got *collectedCommand) bool {
		if end := got.streams[0].end; end > acked {
			acked = end
			c.st.Send(&nodev1.OutputAck{SandboxId: id, CommandId: cmd, StdoutOffset: end, StderrOffset: got.streams[1].end})
		}
		return got.finished != nil
	})
	if !bytes.Equal(got.streams[0].data, want) {
		t.Errorf("collected %d bytes, want %d, or they differ", len(got.streams[0].data), len(want))
	}
	if got.finished.Status != stopped || got.finished.Truncated {
		t.Errorf("finished = %v, want STOPPED, not truncated", got.finished)
	}
	c.finish(id, cmd)
}

// testOutputDelete: DeleteVM ends the commands and keeps the journals.
func (s *suite) testOutputDelete(t *testing.T) {
	ctx := s.ctx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	cmd := newCommandID()
	s.detach(t, id, 1, cmd, "echo before; sleep 300")
	s.waitJournal(t, id, cmd, stdout, 7)
	if _, err := s.c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	if got := s.readAll(t, id, cmd, stdout, 0); string(got) != "before\n" {
		t.Errorf("after DeleteVM the journal reads %q", got)
	}
	c := s.collect(t)
	if got := c.waitFinished(id, cmd); got.finished.Status != stopped {
		t.Errorf("finished = %v, want STOPPED", got.finished)
	}
	c.finish(id, cmd)
}

// testOutputReset: ResetVM loses the processes, not their output.
func (s *suite) testOutputReset(t *testing.T) {
	ctx := s.ctx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	cmd := newCommandID()
	s.detach(t, id, 1, cmd, "echo before; sleep 300")
	s.waitJournal(t, id, cmd, stdout, 7)
	if _, err := s.c.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("ResetVM: %v", err)
	}
	c := s.collect(t)
	if got := c.waitFinished(id, cmd); got.finished.Status != lost || string(got.streams[0].data) != "before\n" {
		t.Errorf("finished = %v with %q, want LOST with \"before\\n\"", got.finished, got.streams[0].data)
	}
	c.finish(id, cmd)
}

// testOutputNodeRestart: the node process restarts under a detached process
// and an Exec, with part of the output acknowledged.
func (s *suite) testOutputNodeRestart(t *testing.T) {
	if s.opts.RestartNode == nil {
		t.Skip("nodetest: needs Options.RestartNode")
	}
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	counting, foreground, ended := newCommandID(), newCommandID(), newCommandID()
	s.capture(t, id, ended, "echo ended", 0)
	const lines = 200
	s.detach(t, id, 1, counting, fmt.Sprintf("for i in $(seq %d); do echo line $i; sleep 0.02; done", lines))
	execErr := make(chan error, 1)
	go func() {
		_, err := Exec(ctx, s.c, &nodev1.ExecRequest{SandboxId: id, Command: "echo fg; sleep 300", CommandId: foreground, Capture: &nodev1.Capture{Enabled: true}})
		execErr <- err
	}()
	s.waitJournal(t, id, counting, stdout, 70)
	poll(t, 30*time.Second, "the Exec in the journal", func() bool {
		r, err := s.read(ctx, id, foreground, stdout, 0, 0)
		return err == nil && string(r.Data) == "fg\n"
	})
	c := s.collect(t)
	c.waitFinished(id, ended)
	c.wait(id, counting, "output", func(cmd *collectedCommand) bool { return cmd.streams[0].end >= 10 })
	c.ack(&nodev1.OutputAck{SandboxId: id, CommandId: counting, StdoutOffset: 10})
	c.stop() // the ack is applied
	c = s.collect(t)
	c.waitStarted(id, counting)

	if err := s.opts.RestartNode(ctx, t, s.c); err != nil {
		t.Fatalf("RestartNode: %v", err)
	}
	wantCode(t, c.ended(), codes.Unavailable)
	wantCut(t, execErr, "the node process")

	var want strings.Builder
	for i := range lines {
		fmt.Fprintf(&want, "line %d\n", i+1)
	}
	c = s.collect(t)
	got := c.waitFinished(id, counting)
	// The node may repeat bytes acknowledged just before it went down.
	if from := got.started.StdoutOffset; from > 10 || string(got.streams[0].data) != want.String()[from:] {
		t.Errorf("after the restart: %d bytes from %d, want all %d, or they differ", len(got.streams[0].data), from, want.Len())
	}
	if f := got.finished; f.Status != exited || f.Exit.GetExitCode() != 0 || f.Truncated {
		t.Errorf("the detached process finished %v, want exit 0, not truncated", f)
	}
	fg := c.waitFinished(id, foreground)
	if fg.finished.Status != lost || string(fg.streams[0].data) != "fg\n" {
		t.Errorf("the Exec finished %v with %q, want LOST with \"fg\\n\"", fg.finished, fg.streams[0].data)
	}
	if got := c.waitFinished(id, ended); string(got.streams[0].data) != "ended\n" {
		t.Errorf("the ended command reads %q", got.streams[0].data)
	}
	for _, cmd := range []string{counting, foreground, ended} {
		c.finish(id, cmd)
	}
}

// testOutputHostCrash: after a host crash the journal holds at least what the
// collector saw, and says that the rest is unknown.
func (s *suite) testOutputHostCrash(t *testing.T) {
	if s.opts.CrashHost == nil {
		t.Skip("nodetest: needs Options.CrashHost")
	}
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	cmd, ended := newCommandID(), newCommandID()
	s.capture(t, id, ended, "echo ended", 0)
	s.detach(t, id, 1, cmd, "i=0; while :; do i=$((i+1)); echo line $i; sleep 0.01; done")
	c := s.collect(t)
	c.wait(id, cmd, "output", func(cmd *collectedCommand) bool { return cmd.streams[0].end >= 100 })
	if err := s.opts.CrashHost(ctx, t, s.c); err != nil {
		t.Fatalf("CrashHost: %v", err)
	}
	if c.ended() == nil {
		t.Error("CollectOutput ended with OK at the crash")
	}
	saw := c.waitStarted(id, cmd).streams[0].data
	c = s.collect(t)
	got := c.waitFinished(id, cmd)
	if !bytes.HasPrefix(got.streams[0].data, saw) {
		t.Errorf("the collector saw %d bytes, the journal has %d after the crash, or they differ", len(saw), len(got.streams[0].data))
	}
	if f := got.finished; f.Status != lost || !f.Truncated {
		t.Errorf("finished = %v, want LOST and truncated", f)
	}
	if got := s.readAll(t, id, ended, stdout, 0); string(got) != "ended\n" {
		t.Errorf("the command that ended before reads %q", got)
	}
	c.finish(id, cmd)
	c.finish(id, ended)
}
