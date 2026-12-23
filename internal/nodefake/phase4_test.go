package nodefake_test

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const outputStdout = nodev1.OutputStream_OUTPUT_STREAM_STDOUT

// phase4Fake starts a fake after configure and creates one VM on it.
func phase4Fake(t *testing.T, configure func(*nodefake.Node)) (*nodefake.Node, nodev1.NodeClient, string) {
	t.Helper()
	fake := nodefake.New("fake-p4", t.TempDir())
	if configure != nil {
		configure(fake)
	}
	c := serveFake(t, fake)
	id := ids.Sandbox()
	if _, err := c.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	return fake, c, id
}

func captured(t *testing.T, c nodev1.NodeClient, id, commandID, command string) *nodetest.Result {
	t.Helper()
	res, err := nodetest.Exec(t.Context(), c, &nodev1.ExecRequest{
		SandboxId: id, Command: command, CommandId: commandID, Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil {
		t.Fatalf("Exec(%q): %v", command, err)
	}
	return res
}

func readOutput(t *testing.T, c nodev1.NodeClient, id, commandID string, offset int64) (*nodev1.ReadCommandOutputResponse, error) {
	t.Helper()
	return c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{
		SandboxId: id, CommandId: commandID, Stream: outputStdout, Offset: offset,
	})
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still waiting for %s", what)
		}
	}
}

// TestCrashNodeLosesUnsyncedOutput: without a collector nothing forces a
// sync, so a crash within the first second loses the output, while a node
// restart loses none.
func TestCrashNodeLosesUnsyncedOutput(t *testing.T) {
	for _, tc := range []struct {
		name  string
		crash bool
	}{{"CrashNode", true}, {"RestartNode", false}} {
		t.Run(tc.name, func(t *testing.T) {
			fake, c, id := phase4Fake(t, nil)
			if _, err := c.StartProcess(t.Context(), &nodev1.StartProcessRequest{
				SandboxId: id, ProcessId: 1, Command: "echo hello; sleep 30", CommandId: "cmd", Capture: &nodev1.Capture{Enabled: true},
			}); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the output", func() bool {
				r, err := readOutput(t, c, id, "cmd", 0)
				return err == nil && string(r.Data) == "hello\n"
			})
			want, done, state := "hello\n", false, nodev1.VMState_VM_STATE_READY
			if tc.crash {
				fake.CrashNode()
				want, done, state = "", true, nodev1.VMState_VM_STATE_FAILED
			} else {
				fake.RestartNode()
			}
			r, err := readOutput(t, c, id, "cmd", 0)
			if err != nil || string(r.Data) != want || r.Done != done {
				t.Errorf("after the crash: %v, %v; want %q, done %v", r, err, want, done)
			}
			if vm, err := c.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id}); err != nil || vm.State != state {
				t.Errorf("VM = %v, %v; want %s", vm, err, state)
			}
		})
	}
}

// TestCrashNodeUnderLoad: crashes race with everything a server does; run
// with -race. Afterwards a FAILED VM stops and starts as usual.
func TestCrashNodeUnderLoad(t *testing.T) {
	fake, c, id := phase4Fake(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	loop := func(f func()) {
		wg.Go(func() {
			for ctx.Err() == nil {
				f()
			}
		})
	}
	loop(func() {
		nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: id, Command: "echo x", CommandId: ids.New("c", 12), Capture: &nodev1.Capture{Enabled: true}})
	})
	loop(func() {
		st, err := c.CollectOutput(ctx)
		for err == nil {
			_, err = st.Recv()
		}
	})
	loop(func() {
		c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id})
		c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, HoldIngress: true})
		c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1, OpenIngress: true})
	})
	for i := range 20 {
		time.Sleep(20 * time.Millisecond)
		if i%2 == 0 {
			fake.CrashNode()
		} else {
			fake.RestartNode()
		}
	}
	cancel()
	wg.Wait()
	eventually(t, "a settled VM", func() bool {
		_, err := c.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id})
		return err == nil
	})
	if _, err := c.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if res := captured(t, c, id, "last", "echo alive"); res.Stdout != "alive\n" {
		t.Errorf("after the crashes: %q", res.Stdout)
	}
}

// TestJournalBudget: over the node's budget an Exec gets a gap at once and a
// detached process is followed later, when there is room again.
func TestJournalBudget(t *testing.T) {
	const budget = 64 << 10
	_, c, id := phase4Fake(t, func(n *nodefake.Node) { n.JournalMax = budget })
	captured(t, c, id, "full", "head -c 100000 /dev/zero")
	r, err := readOutput(t, c, id, "full", 0)
	if err != nil || len(r.Data) != budget || r.Size != 100000 {
		t.Fatalf("journal of %d bytes, size %d, %v; want %d of 100000", len(r.GetData()), r.GetSize(), err, budget)
	}
	info, err := c.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || info.JournalBytes != budget {
		t.Errorf("Info.journal_bytes = %d, %v", info.GetJournalBytes(), err)
	}

	if _, err := c.StartProcess(t.Context(), &nodev1.StartProcessRequest{
		SandboxId: id, ProcessId: 1, Command: "echo waits; while [ ! -e go ]; do sleep 0.02; done", CommandId: "detached", Capture: &nodev1.Capture{Enabled: true},
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if r, err := readOutput(t, c, id, "detached", 0); err != nil || r.Size != 0 {
		t.Errorf("over the budget: %v, %v; want nothing yet", r, err)
	}
	st, err := c.CollectOutput(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(&nodev1.OutputAck{SandboxId: id, CommandId: "full", Discard: true}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the detached output", func() bool {
		r, err := readOutput(t, c, id, "detached", 0)
		return err == nil && string(r.Data) == "waits\n"
	})
	captured(t, c, id, "go", "touch go")
	for {
		ev, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if f := ev.GetFinished(); f != nil && ev.CommandId == "detached" {
			if f.Truncated || f.StdoutBytes != 6 {
				t.Errorf("finished = %v, want 6 bytes, not truncated", f)
			}
			break
		}
	}
}

// TestAcknowledgedOutputIsReleased: the fake keeps nothing that was
// acknowledged, so a server cannot rely on it.
func TestAcknowledgedOutputIsReleased(t *testing.T) {
	_, c, id := phase4Fake(t, nil)
	captured(t, c, id, "cmd", "echo hello")
	st, err := c.CollectOutput(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(&nodev1.OutputAck{SandboxId: id, CommandId: "cmd", StdoutOffset: 4}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the release", func() bool {
		_, err := readOutput(t, c, id, "cmd", 3)
		return status.Code(err) == codes.NotFound
	})
	if r, err := readOutput(t, c, id, "cmd", 4); err != nil || string(r.Data) != "o\n" || !r.Done {
		t.Errorf("from the acknowledged offset: %v, %v", r, err)
	}
}

// TestEnvironmentHook: Environment shows what is in force, without the
// skipped files, and forgets it with the guest's RAM.
func TestEnvironmentHook(t *testing.T) {
	fake, c, id := phase4Fake(t, nil)
	if _, ok := fake.Environment(ids.Sandbox()); ok {
		t.Error("an unknown VM has an environment")
	}
	_, err := c.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 3, Env: map[string]string{"A": "1"}, GitCredentials: true,
		Files: []*nodev1.SecretFile{{Path: "a.env", Contents: []byte("x")}, {Path: "/abs", Contents: []byte("x")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	env, ok := fake.Environment(id)
	if !ok || env.Revision != 3 || env.Env["A"] != "1" || !env.GitCredentials || len(env.Files) != 1 || string(env.Files["a.env"].GetContents()) != "x" {
		t.Errorf("Environment = %+v, %v", env, ok)
	}
	fake.RestartNode()
	if env, _ := fake.Environment(id); env.Revision != 3 {
		t.Errorf("a node restart changed the revision to %d", env.Revision)
	}
	fake.CrashNode()
	if env, _ := fake.Environment(id); env.Revision != 0 || len(env.Env) != 0 {
		t.Errorf("after a host crash: %+v", env)
	}
}

// TestDropChunks: the cache forgets exactly the named chunks, and a missed
// epoch changes nothing.
func TestDropChunks(t *testing.T) {
	fake, c, id := phase4Fake(t, nil)
	captured(t, c, id, "write", "head -c 3000000 /dev/urandom > data.bin")
	if _, err := c.SnapshotVM(t.Context(), &nodev1.SnapshotVMRequest{SandboxId: id, ChainId: uuid.NewV7().String()}); err != nil {
		t.Fatal(err)
	}
	cached := fake.CachedChunks()
	if len(cached) == 0 {
		t.Fatal("a snapshot cached no chunk")
	}
	drop := func(epoch uint64, all bool, hashes ...snapformat.Hash) {
		t.Helper()
		req := &nodev1.DropChunksRequest{Epoch: epoch, All: all}
		for _, h := range hashes {
			req.Hashes = append(req.Hashes, h[:])
		}
		if _, err := c.DropChunks(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	drop(2, false, cached[0]) // epoch 1 was missed
	if !slices.Contains(fake.CachedChunks(), cached[0]) {
		t.Error("a call after a missed epoch dropped a chunk")
	}
	drop(1, false, cached[0])
	if got := fake.CachedChunks(); slices.Contains(got, cached[0]) || len(got) != len(cached)-1 {
		t.Errorf("%d of %d chunks left", len(got), len(cached))
	}
	drop(5, true)
	if got := fake.CachedChunks(); len(got) != 0 {
		t.Errorf("%d chunks left after all", len(got))
	}
}

// TestDisablePhase4: a node of the phase before ignores the new request
// fields and knows none of the RPCs.
func TestDisablePhase4(t *testing.T) {
	_, c, _ := phase4Fake(t, func(n *nodefake.Node) { n.DisablePhase4 = true })
	ctx := t.Context()
	id := ids.Sandbox()
	vm, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, HoldIngress: true})
	if err != nil || vm.IngressHeld {
		t.Errorf("CreateVM = %v, %v; want hold_ingress ignored", vm, err)
	}
	if res := captured(t, c, id, "not/valid", "echo x"); res.Stdout != "x\n" {
		t.Errorf("Exec with capture: %q", res.Stdout)
	}
	info, err := c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil || info.CommandOutput || info.Environment || info.Processes || info.Erase {
		t.Errorf("Info = %v, %v; want no Phase 4 capability", info, err)
	}
	calls := map[string]func() error{
		"ReadCommandOutput": func() error { _, err := readOutput(t, c, id, "cmd", 0); return err },
		"CollectOutput": func() error {
			st, err := c.CollectOutput(ctx)
			if err == nil {
				_, err = st.Recv()
			}
			return err
		},
		"ApplyEnvironment": func() error {
			_, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1})
			return err
		},
		"ListProcesses": func() error {
			_, err := c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id})
			return err
		},
		"SandboxStats": func() error { _, err := c.SandboxStats(ctx, &nodev1.SandboxStatsRequest{}); return err },
		"EraseSandbox": func() error { _, err := c.EraseSandbox(ctx, &nodev1.EraseSandboxRequest{SandboxId: id}); return err },
		"DropChunks":   func() error { _, err := c.DropChunks(ctx, &nodev1.DropChunksRequest{Epoch: 1}); return err },
	}
	for name, call := range calls {
		if err := call(); status.Code(err) != codes.Unimplemented {
			t.Errorf("%s = %v, want UNIMPLEMENTED", name, err)
		}
	}
}

// TestFairCollection: a command with much output does not hold back another.
func TestFairCollection(t *testing.T) {
	_, c, id := phase4Fake(t, nil)
	captured(t, c, id, "big", "head -c 7000000 /dev/zero")
	captured(t, c, id, "small", "echo small")
	st, err := c.CollectOutput(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	bigBytes := 0
	for {
		ev, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if ev.CommandId == "big" {
			bigBytes += len(ev.GetChunk().GetData())
		} else if ch := ev.GetChunk(); ch != nil {
			if !bytes.Equal(ch.Data, []byte("small\n")) || bigBytes > 2*nodefake.MaxOutputChunk {
				t.Errorf("chunk %q after %d bytes of the other command", strings.ToValidUTF8(string(ch.Data), "?"), bigBytes)
			}
			return
		}
	}
}

// TestUnreadOutput: UnreadJournal and UnreadSandbox make ReadCommandOutput
// answer UNAVAILABLE until a restart of the node or an EraseSandbox; a
// command made in an unreadable sandbox since is served.
func TestUnreadOutput(t *testing.T) {
	code := func(c nodev1.NodeClient, id, cmd string) codes.Code {
		_, err := readOutput(t, c, id, cmd, 0)
		return status.Code(err)
	}
	t.Run("journal", func(t *testing.T) {
		fake, c, id := phase4Fake(t, nil)
		captured(t, c, id, "one", "echo one")
		captured(t, c, id, "two", "echo two")
		fake.UnreadJournal(id, "one")
		if got := code(c, id, "one"); got != codes.Unavailable {
			t.Errorf("unreadable journal: %v", got)
		}
		if got := code(c, id, "two"); got != codes.OK {
			t.Errorf("another journal: %v", got)
		}
		if got := code(c, id, "never"); got != codes.NotFound {
			t.Errorf("an id that never was: %v", got)
		}
		fake.RestartNode()
		if r, err := readOutput(t, c, id, "one", 0); err != nil || string(r.Data) != "one\n" {
			t.Errorf("after a restart: %v, %v", r, err)
		}
	})
	t.Run("sandbox", func(t *testing.T) {
		fake, c, id := phase4Fake(t, nil)
		captured(t, c, id, "one", "echo one")
		fake.UnreadSandbox(id)
		for _, cmd := range []string{"one", "never"} {
			if got := code(c, id, cmd); got != codes.Unavailable {
				t.Errorf("%s in an unreadable sandbox: %v", cmd, got)
			}
		}
		captured(t, c, id, "since", "echo since")
		if got := code(c, id, "since"); got != codes.OK {
			t.Errorf("a command made since: %v", got)
		}
		// Nothing ends it but a restart or an erase; a repeated read is the same.
		if got := code(c, id, "one"); got != codes.Unavailable {
			t.Errorf("a second read: %v", got)
		}
		fake.RestartNode()
		if got := code(c, id, "one"); got != codes.OK {
			t.Errorf("after a restart: %v", got)
		}
	})
	t.Run("erase", func(t *testing.T) {
		fake, c, id := phase4Fake(t, nil)
		captured(t, c, id, "one", "echo one")
		fake.UnreadJournal(id, "one")
		fake.UnreadSandbox(id)
		res, err := c.EraseSandbox(t.Context(), &nodev1.EraseSandboxRequest{SandboxId: id})
		if err != nil || res.RemainingItems != 0 {
			t.Fatalf("EraseSandbox = %v, %v", res, err)
		}
		for _, cmd := range []string{"one", "never"} {
			if got := code(c, id, cmd); got != codes.NotFound {
				t.Errorf("%s after EraseSandbox: %v", cmd, got)
			}
		}
	})
}
