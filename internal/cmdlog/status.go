// Package cmdlog holds the rules that command history shares between the
// collector, the API handlers and the reader: how a node's way of ending a
// command becomes the status the API reports.
package cmdlog

import (
	"fmt"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	nodev1 "github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Node statuses as stored in command_records.node_status: the node's exact
// CommandStatus, lower case, so the mapping to the API status can change later
// without losing what the node said.
const (
	NodeExited  = "exited"
	NodeKilled  = "killed"
	NodeStopped = "stopped"
	NodeLost    = "lost"
)

// NodeStatusName returns the stored name of a node CommandStatus. An
// unspecified or unknown value is an error, never a guess.
func NodeStatusName(s nodev1.CommandStatus) (string, error) {
	switch s {
	case nodev1.CommandStatus_COMMAND_STATUS_EXITED:
		return NodeExited, nil
	case nodev1.CommandStatus_COMMAND_STATUS_KILLED:
		return NodeKilled, nil
	case nodev1.CommandStatus_COMMAND_STATUS_STOPPED:
		return NodeStopped, nil
	case nodev1.CommandStatus_COMMAND_STATUS_LOST:
		return NodeLost, nil
	}
	return "", fmt.Errorf("cmdlog: unknown node command status %d", int32(s))
}

// APIStatus is the one mapping from how the node recorded the end of a
// command (CommandStatus plus, for EXITED, its exit) to the status the API
// reports:
//
//   - EXITED: timed out -> timed_out; ended by a signal -> killed; otherwise
//     exited. exit may be nil, which reads as an ordinary exit.
//   - KILLED -> killed (the Exec's caller went away).
//   - STOPPED and LOST -> lost (the VM was stopped, deleted or died under it).
//   - anything else is an error.
func APIStatus(s nodev1.CommandStatus, exit *nodev1.ExecEvent_Exit) (db.CommandStatus, error) {
	switch s {
	case nodev1.CommandStatus_COMMAND_STATUS_EXITED:
		switch {
		case exit.GetTimedOut():
			return db.CommandTimedOut, nil
		case exit.GetSignal() != "":
			return db.CommandKilled, nil
		}
		return db.CommandExited, nil
	case nodev1.CommandStatus_COMMAND_STATUS_KILLED:
		return db.CommandKilled, nil
	case nodev1.CommandStatus_COMMAND_STATUS_STOPPED, nodev1.CommandStatus_COMMAND_STATUS_LOST:
		return db.CommandLost, nil
	}
	return "", fmt.Errorf("cmdlog: unknown node command status %d", int32(s))
}
