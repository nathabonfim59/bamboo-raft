package cmdlog_test

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	nodev1 "github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func TestAPIStatus(t *testing.T) {
	const (
		exited  = nodev1.CommandStatus_COMMAND_STATUS_EXITED
		killed  = nodev1.CommandStatus_COMMAND_STATUS_KILLED
		stopped = nodev1.CommandStatus_COMMAND_STATUS_STOPPED
		lost    = nodev1.CommandStatus_COMMAND_STATUS_LOST
	)
	code := new(int32(3))
	tests := []struct {
		name    string
		status  nodev1.CommandStatus
		exit    *nodev1.ExecEvent_Exit
		want    db.CommandStatus
		wantErr bool
	}{
		{name: "exited zero", status: exited, exit: &nodev1.ExecEvent_Exit{ExitCode: new(int32(0))}, want: db.CommandExited},
		{name: "exited non-zero", status: exited, exit: &nodev1.ExecEvent_Exit{ExitCode: code}, want: db.CommandExited},
		{name: "exited without an exit", status: exited, want: db.CommandExited},
		{name: "exited by a signal", status: exited, exit: &nodev1.ExecEvent_Exit{Signal: "SIGTERM"}, want: db.CommandKilled},
		{name: "exited by the timeout", status: exited, exit: &nodev1.ExecEvent_Exit{TimedOut: true, Signal: "SIGKILL"}, want: db.CommandTimedOut},
		{name: "exited by the timeout alone", status: exited, exit: &nodev1.ExecEvent_Exit{TimedOut: true}, want: db.CommandTimedOut},
		{name: "exited, oom killed", status: exited, exit: &nodev1.ExecEvent_Exit{OomKilled: true, Signal: "SIGKILL"}, want: db.CommandKilled},
		{name: "killed", status: killed, want: db.CommandKilled},
		{name: "killed ignores a stray exit", status: killed, exit: &nodev1.ExecEvent_Exit{TimedOut: true}, want: db.CommandKilled},
		{name: "stopped", status: stopped, want: db.CommandLost},
		{name: "lost", status: lost, want: db.CommandLost},
		{name: "lost ignores a stray exit", status: lost, exit: &nodev1.ExecEvent_Exit{ExitCode: code}, want: db.CommandLost},
		{name: "unspecified", status: nodev1.CommandStatus_COMMAND_STATUS_UNSPECIFIED, wantErr: true},
		{name: "unknown value", status: nodev1.CommandStatus(99), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := cmdlog.APIStatus(tc.status, tc.exit)
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("APIStatus = %q, %v; want %q, error %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestNodeStatusName(t *testing.T) {
	tests := []struct {
		status  nodev1.CommandStatus
		want    string
		wantErr bool
	}{
		{nodev1.CommandStatus_COMMAND_STATUS_EXITED, cmdlog.NodeExited, false},
		{nodev1.CommandStatus_COMMAND_STATUS_KILLED, cmdlog.NodeKilled, false},
		{nodev1.CommandStatus_COMMAND_STATUS_STOPPED, cmdlog.NodeStopped, false},
		{nodev1.CommandStatus_COMMAND_STATUS_LOST, cmdlog.NodeLost, false},
		{nodev1.CommandStatus_COMMAND_STATUS_UNSPECIFIED, "", true},
		{nodev1.CommandStatus(-1), "", true},
	}
	for _, tc := range tests {
		got, err := cmdlog.NodeStatusName(tc.status)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Fatalf("NodeStatusName(%v) = %q, %v; want %q, error %v", tc.status, got, err, tc.want, tc.wantErr)
		}
	}
}
