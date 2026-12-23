package guest_test

import (
	"os"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestProcessIDsOfACopiedDisk shows why a sandbox whose disk is a copy (a fork, a
// saved snapshot, a share code) must not hand out the process ids of its source:
// the copy's guest finds the source's records on the disk, and StartProcess
// returns them for their ids without starting anything. An id the source never
// used starts, also one as large as a copy begins with, and is found again after
// the guest restarts. The server's half is TestCommandIDsOfACopiedDisk in
// internal/db.
func TestProcessIDsOfACopiedDisk(t *testing.T) {
	const script = "echo ran >> started; echo hi"
	source := newProcTempHarness(t, nil)
	source.start(t, 1, script, nil)
	source.waitState(t, 1, nodev1.ProcessState_PROCESS_STATE_EXITED)
	source.start(t, 2, "sleep 300", nil)

	base := t.TempDir()
	if err := os.MkdirAll(base+"/home", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(base+"/home/user", os.DirFS(source.home)); err != nil {
		t.Fatalf("copy the disk: %v", err)
	}
	if err := os.Remove(base + "/home/user/started"); err != nil {
		t.Fatalf("the source's script did not run: %v", err)
	}
	fork := newProcHarness(t, base, nil)

	started := func() string {
		data, err := os.ReadFile(fork.home + "/started")
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return string(data)
	}
	for _, tc := range []struct {
		name    string
		id      uint32
		command string
		state   nodev1.ProcessState
		source  string
	}{
		{"ended, same text", 1, script, nodev1.ProcessState_PROCESS_STATE_EXITED, script},
		{"ended, other text", 1, "echo ran >> started", nodev1.ProcessState_PROCESS_STATE_EXITED, script},
		{"still running in the source", 2, "echo ran >> started", nodev1.ProcessState_PROCESS_STATE_LOST, "sleep 300"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := fork.c.StartProcess(t.Context(), &guestv1.StartProcessRequest{ProcessId: tc.id, Command: tc.command})
			if err != nil {
				t.Fatal(err)
			}
			if p.GetState() != tc.state || p.GetCommand() != tc.source {
				t.Fatalf("process %d = %v, want the source's record", tc.id, p)
			}
			if got := started(); got != "" {
				t.Fatalf("the command ran: %q", got)
			}
		})
	}

	// The unix time, an id above int32 and the last id there is.
	want := ""
	for _, id := range []uint32{1_765_700_000, 2_200_000_000, 4_294_967_295} {
		if p := fork.start(t, id, script, nil); p.GetProcessId() != id || p.GetCommand() != script {
			t.Fatalf("process %d = %v", id, p)
		}
		out := fork.waitState(t, id, nodev1.ProcessState_PROCESS_STATE_EXITED)
		if string(out.GetStdout()) != "hi\n" {
			t.Fatalf("output of process %d = %q", id, out.GetStdout())
		}
		want += "ran\n"
		if got := started(); got != want {
			t.Fatalf("after process %d the commands ran %q, want %q", id, got, want)
		}
	}

	fork.shutdown()
	restarted := newProcHarness(t, base, nil)
	for id, command := range map[uint32]string{1: script, 2: "sleep 300", 1_765_700_000: script, 4_294_967_295: script} {
		out, err := restarted.c.GetProcess(t.Context(), &guestv1.GetProcessRequest{ProcessId: id})
		if err != nil || out.GetProcess().GetCommand() != command {
			t.Fatalf("process %d after a restart = %v, %v", id, out.GetProcess(), err)
		}
	}
}
