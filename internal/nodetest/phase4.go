package nodetest

// Phase 4 cases: command output (phase4_output.go), environments
// (phase4_env.go), processes, erase and the chunk cache epochs.
//
// Each group runs when Options.Phase4 demands it or when Info reports the
// capability; a demanded group the node does not support fails. The suite
// expects to be the node's only CollectOutput client and acknowledges or
// discards every command it finds.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Phase4 selects the Phase 4 case groups. A group also runs, without being
// selected, when the node's Info reports its capability.
type Phase4 struct {
	Output      bool // capture, CollectOutput, ReadCommandOutput
	Environment bool // ApplyEnvironment, hold_ingress
	Processes   bool // ListProcesses, SandboxStats
	Erase       bool // EraseSandbox, DropChunks; needs command output too
	// FlushTimeout bounds how long waiting output may take to reach the
	// collector (the contract's 30 s plus slack). Default 45 s.
	FlushTimeout time.Duration
}

// AllPhase4 turns on every Phase 4 group.
var AllPhase4 = Phase4{Output: true, Environment: true, Processes: true, Erase: true}

// RestartFunc takes the node down and returns once c reaches it again and it
// has recovered its VMs.
type RestartFunc func(ctx context.Context, t *testing.T, c nodev1.NodeClient) error

// DialSSHFunc tries one SSH connection to a VM as a user outside the node
// would, with a deadline of its own, and returns the sshd's identification
// error if none came.
type DialSSHFunc func(ctx context.Context, t *testing.T, access *nodev1.SSHAccess) error

// PlantOrphanFunc leaves a quarantined copy of a sandbox's disk on the
// node's host, as the node would after a failure.
type PlantOrphanFunc func(ctx context.Context, t *testing.T, sandboxID string) error

// ReadOnlyDirFunc makes dir, an existing directory relative to a VM's home
// directory, a read-only file system until undo is called.
type ReadOnlyDirFunc func(ctx context.Context, t *testing.T, c nodev1.NodeClient, sandboxID, dir string) (undo func() error, err error)

// SudoReadOnlyDir is a ReadOnlyDirFunc for real VMs: it mounts a read-only
// tmpfs over dir with sudo, through Exec. It must only be set for a node whose
// commands run inside a VM. With nodefake, or another node whose commands run
// on the host, it would mount on that host; so it is never a default.
func SudoReadOnlyDir(ctx context.Context, _ *testing.T, c nodev1.NodeClient, sandboxID, dir string) (undo func() error, err error) {
	run := func(ctx context.Context, command string) error {
		res, err := Exec(ctx, c, &nodev1.ExecRequest{SandboxId: sandboxID, Command: command + ` "$DIR"`,
			Env: map[string]string{"DIR": dir}, TimeoutSeconds: 60})
		if err == nil && (res.Exit == nil || res.Exit.ExitCode == nil || *res.Exit.ExitCode != 0) {
			err = fmt.Errorf("%s: exit %v: %s", command, res.Exit, res.Stderr)
		}
		return err
	}
	if err := run(ctx, "sudo -n mount -t tmpfs -o ro none"); err != nil {
		return nil, err
	}
	return func() error { return run(ctx, "sudo -n umount") }, nil
}

// TracesFunc names everything the node's host still holds of a sandbox.
type TracesFunc func(ctx context.Context, t *testing.T, sandboxID string) ([]string, error)

func (s *suite) runPhase4(t *testing.T) {
	info, err := s.c.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if s.opts.Phase4.FlushTimeout <= 0 {
		s.opts.Phase4.FlushTimeout = 45 * time.Second
	}
	p := s.opts.Phase4
	groups := []struct {
		name     string
		demanded bool
		capable  bool
		run      func(t *testing.T)
	}{
		{"Output", p.Output, info.CommandOutput, s.testOutput},
		{"Environment", p.Environment, info.Environment, s.testEnvironment},
		{"Processes", p.Processes, info.Processes, s.testProcesses},
		{"Erase", p.Erase, info.Erase, func(t *testing.T) { s.testErase(t, info.CommandOutput) }},
	}
	for _, g := range groups {
		if !g.demanded && !g.capable {
			continue
		}
		t.Run(g.name, func(t *testing.T) {
			if !g.capable {
				t.Fatalf("nodetest: Phase4.%s is demanded, but Info does not report it", g.name)
			}
			g.run(t)
		})
	}
}

// groupCtx is ctx for a test whose subtests boot several VMs.
func (s *suite) groupCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 5*s.opts.BootTimeout)
	t.Cleanup(cancel)
	return ctx
}

// poll calls ok until it returns true, failing the test after timeout.
func poll(t *testing.T, timeout time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("after %v still waiting for %s", timeout, what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (s *suite) stop(t *testing.T, id string) *nodev1.VM {
	t.Helper()
	vm, err := s.c.StopVM(s.ctx(t), &nodev1.StopVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	return vm
}

// --- Processes ---------------------------------------------------------------------

func (s *suite) testProcesses(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	info, err := s.c.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	const marker = "bbraft-nodetest-marker"
	// Bounded: on a fake node it runs on this host, and a suite that is cut off
	// has no time to end it.
	req := &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 9001, Command: ": " + marker + "; while [ $SECONDS -lt 120 ]; do :; done"}
	if info.CommandOutput {
		req.CommandId, req.Capture = newCommandID(), &nodev1.Capture{Enabled: true}
	}
	p, err := s.c.StartProcess(ctx, req)
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	defer func() {
		s.c.KillProcess(context.WithoutCancel(ctx), &nodev1.KillProcessRequest{SandboxId: id, ProcessId: 9001, GraceSeconds: 1})
		if req.CommandId != "" {
			s.discard(t, id, req.CommandId)
		}
	}()

	var list *nodev1.ProcessList
	var found *nodev1.ProcessInfo
	poll(t, 30*time.Second, "the busy process in ListProcesses", func() bool {
		if list, err = s.c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id}); err != nil {
			t.Fatalf("ListProcesses: %v", err)
		}
		i := slices.IndexFunc(list.Processes, func(q *nodev1.ProcessInfo) bool { return q.Pid == p.Pid })
		if i < 0 {
			return false
		}
		found = list.Processes[i]
		return found.CpuPercent > 1
	})
	if !strings.Contains(found.Command, marker) || found.User != "user" || found.GroupPid != p.Pid || found.MemoryBytes == 0 || found.StartedAtUnixMs == 0 {
		t.Errorf("process %v: want the command with %q, user \"user\", group_pid %d, memory and start time", found, marker, p.Pid)
	}
	if found.CommandId != req.CommandId {
		t.Errorf("command_id %q, want %q", found.CommandId, req.CommandId)
	}
	if list.SampledAtUnixMs == 0 || int(list.Total) != len(list.Processes) || list.Total < 2 {
		t.Errorf("list of %d with total %d, sampled at %d", len(list.Processes), list.Total, list.SampledAtUnixMs)
	}
	if !slices.IsSortedFunc(list.Processes, byLoad) {
		t.Error("processes are not sorted, busiest first")
	}
	one, err := s.c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id, Limit: 1})
	if err != nil || len(one.Processes) != 1 || one.Total < 2 {
		t.Errorf("limit 1 = %v, %v; want one process and the real total", one, err)
	}
	_, err = s.c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id, Limit: 501})
	wantCode(t, err, codes.InvalidArgument)
	_, err = s.c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: ids.Sandbox()})
	wantCode(t, err, codes.NotFound)

	sample := func(id string) *nodev1.SandboxSample {
		t.Helper()
		st, err := s.c.SandboxStats(ctx, &nodev1.SandboxStatsRequest{})
		if err != nil {
			t.Fatalf("SandboxStats: %v", err)
		}
		if !slices.IsSortedFunc(st.Samples, func(a, b *nodev1.SandboxSample) int { return strings.Compare(a.SandboxId, b.SandboxId) }) {
			t.Error("samples are not sorted by sandbox_id")
		}
		i := slices.IndexFunc(st.Samples, func(q *nodev1.SandboxSample) bool { return q.SandboxId == id })
		if i < 0 {
			return nil
		}
		return st.Samples[i]
	}
	st := sample(id)
	if st == nil {
		t.Fatal("SandboxStats leaves out a READY VM")
	}
	if st.SampledAtUnixMs == 0 || st.Vcpus == 0 || st.CpuPercent < 0 || st.CpuPercent > 100*float64(st.Vcpus) ||
		st.MemoryUsedBytes == 0 || st.MemoryUsedBytes > st.MemoryTotalBytes ||
		st.DiskTotalBytes == 0 || st.DiskUsedBytes > st.DiskTotalBytes || st.IoPressurePercent < 0 || st.IoPressurePercent > 100 {
		t.Errorf("implausible sample %v", st)
	}
	if len(st.Processes) == 0 || len(st.Processes) > 12 || int(st.ProcessesTotal) < len(st.Processes) || !slices.IsSortedFunc(st.Processes, byLoad) {
		t.Errorf("sample lists %d of %d processes; want the 12 busiest", len(st.Processes), st.ProcessesTotal)
	}

	if s.opts.Phase1.Stop {
		t.Run("Stopped", func(t *testing.T) {
			id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
			s.stop(t, id)
			_, err := s.c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id})
			wantCode(t, err, codes.FailedPrecondition)
			if sample(id) != nil {
				t.Error("SandboxStats samples a STOPPED VM")
			}
		})
	}
}

func byLoad(a, b *nodev1.ProcessInfo) int {
	switch {
	case a.CpuPercent > b.CpuPercent:
		return -1
	case a.CpuPercent < b.CpuPercent:
		return 1
	case a.MemoryBytes > b.MemoryBytes:
		return -1
	case a.MemoryBytes < b.MemoryBytes:
		return 1
	}
	return int(a.Pid) - int(b.Pid)
}

// --- Erase ----------------------------------------------------------------------------

func (s *suite) testErase(t *testing.T, output bool) {
	ctx := s.groupCtx(t)
	erase := func(t *testing.T, id string) {
		t.Helper()
		res, err := s.c.EraseSandbox(ctx, &nodev1.EraseSandboxRequest{SandboxId: id})
		if err != nil {
			t.Fatalf("EraseSandbox: %v", err)
		}
		if res.RemainingItems != 0 {
			t.Fatalf("EraseSandbox left %d items", res.RemainingItems)
		}
	}
	gone := func(t *testing.T, id string, commands ...string) {
		t.Helper()
		_, err := s.c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
		wantCode(t, err, codes.NotFound)
		for _, cmd := range commands {
			_, err := s.read(ctx, id, cmd, stdout, 0, 0)
			wantCode(t, err, codes.NotFound)
		}
		if output {
			// An id that never was is not found either: an erased sandbox has
			// nothing that could still be read.
			_, err := s.read(ctx, id, newCommandID(), stdout, 0, 0)
			wantCode(t, err, codes.NotFound)
		}
		if s.opts.Traces != nil {
			left, err := s.opts.Traces(ctx, t, id)
			if err != nil {
				t.Fatalf("Traces: %v", err)
			}
			if len(left) > 0 {
				t.Errorf("the node still holds %q", left)
			}
		}
	}

	t.Run("Running", func(t *testing.T) {
		if !output {
			t.Skip("needs command output")
		}
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		done, running, after := newCommandID(), newCommandID(), newCommandID()
		s.capture(t, id, done, "echo kept", 0)
		if _, err := s.c.StartProcess(ctx, &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 1, Command: "while :; do echo tick; sleep 0.05; done", CommandId: running, Capture: &nodev1.Capture{Enabled: true}}); err != nil {
			t.Fatal(err)
		}
		if s.opts.PlantOrphan != nil {
			if err := s.opts.PlantOrphan(ctx, t, id); err != nil {
				t.Fatalf("PlantOrphan: %v", err)
			}
		}
		c := s.collect(t)
		c.waitStarted(id, done)
		c.waitStarted(id, running)
		erase(t, id)
		gone(t, id, done, running)
		erase(t, id) // idempotent

		// Nothing of the sandbox comes on a later stream.
		c.stop()
		c = s.collect(t)
		other := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		s.capture(t, other, after, "echo other", 0)
		c.waitFinished(other, after)
		for _, cmd := range []string{done, running} {
			if c.seen(id, cmd) {
				t.Errorf("event of the erased command %s", cmd)
			}
		}
		c.finish(other, after)
	})

	t.Run("AfterDelete", func(t *testing.T) {
		// DeleteVM keeps the journals (evictions); EraseSandbox takes them.
		id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
		var cmds []string
		if output {
			cmds = []string{newCommandID()}
			s.capture(t, id, cmds[0], "echo kept", 0)
		}
		if _, err := s.c.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Fatal(err)
		}
		if output {
			if got := s.readAll(t, id, cmds[0], stdout, 0); string(got) != "kept\n" {
				t.Errorf("after DeleteVM the journal reads %q", got)
			}
		}
		if s.opts.PlantOrphan != nil {
			if err := s.opts.PlantOrphan(ctx, t, id); err != nil {
				t.Fatalf("PlantOrphan: %v", err)
			}
		}
		erase(t, id)
		gone(t, id, cmds...)
	})

	t.Run("FencesBoot", func(t *testing.T) {
		id := ids.Sandbox()
		booted := make(chan struct{})
		go func() {
			defer close(booted)
			s.c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, Resources: s.opts.Resources})
		}()
		t.Cleanup(func() { <-booted; s.deleteVM(t, id) })
		poll(t, s.opts.BootTimeout, "the VM to be known", func() bool {
			_, err := s.c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
			return err == nil
		})
		erase(t, id)
		<-booted
		deadline := time.Now().Add(s.opts.FenceWatch)
		for time.Now().Before(deadline) {
			gone(t, id)
			time.Sleep(100 * time.Millisecond)
		}
	})

	t.Run("Errors", func(t *testing.T) {
		erase(t, ids.Sandbox()) // unknown
		for _, bad := range []string{"", "../" + ids.Sandbox(), "."} {
			_, err := s.c.EraseSandbox(ctx, &nodev1.EraseSandboxRequest{SandboxId: bad})
			wantCode(t, err, codes.InvalidArgument)
		}
	})

	t.Run("DropChunks", s.testDropChunks)
}

func (s *suite) testDropChunks(t *testing.T) {
	ctx := s.ctx(t)
	epoch := func() uint64 {
		t.Helper()
		info, err := s.c.Info(ctx, &nodev1.InfoRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return info.CacheEpoch
	}
	base := epoch()
	hash := make([]byte, 32)
	drop := func(what string, req *nodev1.DropChunksRequest, want uint64) {
		t.Helper()
		res, err := s.c.DropChunks(ctx, req)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if res.Epoch != want || epoch() != want {
			t.Fatalf("%s: response epoch %d, Info %d, want %d", what, res.Epoch, epoch(), want)
		}
	}
	drop("next epoch", &nodev1.DropChunksRequest{Epoch: base + 1, Hashes: [][]byte{hash}}, base+1)
	drop("the same epoch again", &nodev1.DropChunksRequest{Epoch: base + 1, Hashes: [][]byte{hash}}, base+1)
	drop("an epoch was missed", &nodev1.DropChunksRequest{Epoch: base + 3, Hashes: [][]byte{hash}}, base+1)
	drop("all after a missed epoch", &nodev1.DropChunksRequest{Epoch: base + 3, All: true}, base+3)
	drop("an old epoch", &nodev1.DropChunksRequest{Epoch: base + 2, All: true}, base+3)
	most := slices.Repeat([][]byte{hash}, 65536)
	drop("the largest call", &nodev1.DropChunksRequest{Epoch: base + 4, Hashes: most}, base+4)
	for what, req := range map[string]*nodev1.DropChunksRequest{
		"epoch 0":         {Hashes: [][]byte{hash}},
		"short hash":      {Epoch: base + 5, Hashes: [][]byte{hash[:31]}},
		"hashes with all": {Epoch: base + 5, Hashes: [][]byte{hash}, All: true},
		"too many hashes": {Epoch: base + 5, Hashes: append(most, hash)},
	} {
		if _, err := s.c.DropChunks(ctx, req); err == nil {
			t.Errorf("%s was accepted", what)
		} else {
			wantCode(t, err, codes.InvalidArgument)
		}
	}
	if got := epoch(); got != base+4 {
		t.Errorf("refused calls moved the epoch to %d", got)
	}
}
