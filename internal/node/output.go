package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Command output (Phase 4, node.proto "Command output").
//
// A command started with capture.enabled has a journal (package outjournal)
// on the node's disk. Who writes it:
//
//   - an Exec's own handler (output_exec.go): every frame goes into the
//     journal before it goes to the caller;
//   - for a detached process a follower (output_follow.go), which reads the
//     guest's log: one goroutine per journal, owned by the ready session and
//     Manager.wg. It ends with the session and says nothing about the command
//     then: an aborted reset and a failed delete start a new session, whose
//     follower goes on where the journal ends.
//
// The end of a command is recorded once (Journal.Finish: the first one
// counts): by its writer when it ended by itself, else by the lifecycle step
// that ended its VM (endCommands), at the point of no return.
//
// vm.captures holds the commands of this node process that are not left to a
// follower: Execs until their RPC returns, detached processes until their
// start is settled. A command is added under vm.mu only while the VM has a
// live ready session, so none appears once a lifecycle step ended that
// session.
//
// Locks are taken in the order Manager.mu, vm.mu, capture.mu or outputs.mu.
// A journal has its own lock and writes to the disk under it, so no journal
// is touched with any of them held.

const (
	// outputDir is the journals' directory in the data directory.
	outputDir = "output"
	// DefaultOutputJournalMax is Config.OutputJournalMax's default.
	DefaultOutputJournalMax uint64 = 4 << 30
)

// errCommandCut ends the guest call of a captured command that the node
// ended.
var errCommandCut = errors.New("node: captured command ended by the node")

// outputs is the node's capture of command output.
type outputs struct {
	store *outjournal.Store // nil only in tests that build a bare Manager

	mu sync.Mutex
	// followers are the journals someone reads the guest's log for.
	followers map[*outjournal.Journal]*followClaim
	// running is the commands that run, by their group leader's pid.
	running runningCommands
}

// bytes is the disk space the journals use.
func (o *outputs) bytes() uint64 {
	if o.store == nil {
		return 0
	}
	return o.store.Bytes()
}

// openOutputs opens the journals under dataDir.
func openOutputs(dataDir string, cfg *Config) (*outjournal.Store, error) {
	boot, err := storage.HostBootID()
	if err != nil {
		return nil, fmt.Errorf("node: output journals: %w", err)
	}
	store, err := outjournal.Open(outjournal.Options{
		Dir:             filepath.Join(dataDir, outputDir),
		MaxBytes:        cfg.OutputJournalMax,
		MaxSandboxBytes: cfg.OutputJournalMaxPerSandbox,
		BootID:          boot,
		Log:             cfg.Log,
	})
	if err != nil {
		return nil, fmt.Errorf("node: output journals: %w", err)
	}
	return store, nil
}

// normalizeOutput applies the defaults of the journals' bounds and checks
// them.
func normalizeOutput(cfg *Config) error {
	if cfg.OutputJournalMax == 0 {
		cfg.OutputJournalMax = DefaultOutputJournalMax
	}
	if cfg.OutputJournalMaxPerSandbox == 0 {
		cfg.OutputJournalMaxPerSandbox = cfg.OutputJournalMax / 4
	}
	return ValidateOutputJournal(cfg.OutputJournalMax, cfg.OutputJournalMaxPerSandbox)
}

// MaxOutputJournal is the largest Config.OutputJournalMax.
const MaxOutputJournal uint64 = 1 << 60

// ValidateOutputJournal checks the bounds of the output journals: perSandbox 0
// means a quarter of total.
func ValidateOutputJournal(total, perSandbox uint64) error {
	switch {
	case total > MaxOutputJournal:
		return fmt.Errorf("node: output journal bound %d is above %d", total, MaxOutputJournal)
	case perSandbox > total:
		return fmt.Errorf("node: output journal bound per sandbox %d is above the node's %d", perSandbox, total)
	case perSandbox == 0 && total/4 < outjournal.MinSandboxBytes:
		return fmt.Errorf("node: output journal bound %d is below %d", total, 4*outjournal.MinSandboxBytes)
	case perSandbox != 0 && perSandbox < outjournal.MinSandboxBytes:
		return fmt.Errorf("node: output journal bound per sandbox %d is below %d", perSandbox, outjournal.MinSandboxBytes)
	}
	return nil
}

// capture is one captured command in vm.captures.
type capture struct {
	v         *vm
	commandID string
	processID uint32 // 0 for an Exec
	pid       int32  // an Exec's group leader, once started; its handler's alone
	textSum   [sha256.Size]byte
	maxBytes  uint64
	// ctx is the guest call's; cancel ends it.
	ctx    context.Context
	cancel context.CancelCauseFunc
	// leave ends a StartProcess's entry in the work registry.
	leave func()

	mu      sync.Mutex
	journal *outjournal.Journal // nil until it exists
	cut     *commandCut         // set once, when the node ends the command

	// The outcome of a StartProcess, valid once done is closed.
	done chan struct{}
	proc *nodev1.Process
	err  error
}

// commandCut is how the node ended a command.
type commandCut struct {
	status nodev1.CommandStatus // UNSPECIFIED: record no end (shutdown)
	err    error                // what the RPC returns
}

// admitLocked adds c to its VM's captured commands and returns what a guest
// call needs. v.mu must be held.
func (c *capture) admitLocked() (guestv1.GuestClient, map[string]string, error) {
	v := c.v
	client, env, err := v.guestTargetLocked()
	if err != nil {
		return nil, nil, err
	}
	if v.session == nil || v.session.ctx.Err() != nil {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "sandbox %s has no guest connection", v.id)
	}
	if v.captures == nil {
		v.captures = map[*capture]struct{}{}
	}
	v.captures[c] = struct{}{}
	return client, env, nil
}

// forget removes c from its VM's captured commands.
func (c *capture) forget() {
	c.v.mu.Lock()
	delete(c.v.captures, c)
	c.v.mu.Unlock()
}

// createJournal makes c's journal. On an error nothing may be started.
func (m *Manager) createJournal(c *capture) error {
	j, err := m.output.store.Create(outjournal.Spec{
		Sandbox: c.v.id, Command: c.commandID, ProcessID: c.processID, TextSum: c.textSum, MaxStreamBytes: c.maxBytes,
	})
	switch {
	case errors.Is(err, outjournal.ErrExists):
		return status.Errorf(codes.AlreadyExists, "command %s exists", c.commandID)
	case err != nil:
		m.log.Warn("node: output journal not created; the command is refused", "sandbox", c.v.id, "command", c.commandID, "error", err)
		return status.Errorf(codes.Unavailable, "command %s did not start: %v", c.commandID, err)
	}
	c.mu.Lock()
	c.journal = j
	cut := c.cut
	c.mu.Unlock()
	if cut != nil {
		j.Abandon()
		return cut.err
	}
	return nil
}

// cutBefore returns the cut that ended c, if any. The journal has c's end
// then, or gets it here: the cut may have come just before the command's
// start was recorded.
func (c *capture) cutBefore() error {
	c.mu.Lock()
	cut, j := c.cut, c.journal
	c.mu.Unlock()
	if cut == nil {
		return nil
	}
	if _, started := j.Started(); started && cut.status != nodev1.CommandStatus_COMMAND_STATUS_UNSPECIFIED {
		j.Finish(outjournal.End{Status: cut.status, Truncated: true})
	}
	return cut.err
}

// end ends c on the node's side: its journal gets the status (none for
// UNSPECIFIED), its guest call is cancelled and its RPC returns err. A command
// that recorded its own end first keeps it.
func (c *capture) end(st nodev1.CommandStatus, err error) {
	c.mu.Lock()
	if c.cut == nil {
		c.cut = &commandCut{status: st, err: err}
	}
	st, j := c.cut.status, c.journal
	c.mu.Unlock()
	if j != nil && st != nodev1.CommandStatus_COMMAND_STATUS_UNSPECIFIED {
		// An Exec nobody saw start is removed; if its `started` arrives right
		// now, cutBefore records the end.
		endJournal(j, st)
	}
	c.cancel(errCommandCut)
}

// commandSet is what one lifecycle step ends.
type commandSet struct {
	sandbox  string
	captures []*capture
	journals []*outjournal.Journal // detached processes
}

// commandsOf returns the captured commands of v that have no end yet. No
// manager lock may be held.
func (m *Manager) commandsOf(v *vm) commandSet {
	set := commandSet{sandbox: v.id}
	set.captures = v.captured()
	set.journals = m.unfinishedProcesses(v.id)
	if !m.isCurrent(v) {
		// The id may belong to a newer VM by now. As long as v was current
		// after the look at the store, every journal in it was v's.
		set.journals = nil
	}
	return set
}

// captured returns the commands in v.captures.
func (v *vm) captured() []*capture {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.capturedLocked()
}

func (v *vm) capturedLocked() []*capture {
	out := make([]*capture, 0, len(v.captures))
	for c := range v.captures {
		out = append(out, c)
	}
	return out
}

// unfinishedProcesses returns a sandbox's journals of detached processes that
// have no end. An Exec's journal belongs to its handler; one without a
// handler is of an earlier node process, whose successor settles it.
func (m *Manager) unfinishedProcesses(sandbox string) []*outjournal.Journal {
	return slices.DeleteFunc(m.output.store.Unfinished(sandbox), func(j *outjournal.Journal) bool {
		return j.Spec().ProcessID == 0
	})
}

// endCommands records the end of every command in set that has none. The
// caller is past the point where these commands could go on.
func (m *Manager) endCommands(set commandSet, st nodev1.CommandStatus) {
	err := status.Errorf(codes.Unavailable, "sandbox %s: the command was ended with its VM", set.sandbox)
	for _, c := range set.captures {
		c.end(st, err)
	}
	for _, j := range set.journals {
		endJournal(j, st)
	}
}

// endCaptures ends the RPCs of captured commands without recording an end:
// the node shuts down and the next one decides.
func endCaptures(captures []*capture) {
	err := status.Error(codes.Unavailable, "the node is shutting down")
	for _, c := range captures {
		c.end(nodev1.CommandStatus_COMMAND_STATUS_UNSPECIFIED, err)
	}
}

// stopping reports whether the node process is shutting down. The command
// stops its server, which cancels every RPC, only after the context it gave
// New ended, so an RPC that was cancelled by the shutdown always finds it
// true. That context is asked itself: one derived from it, such as m.ctx, is
// done a moment later.
func (m *Manager) stopping() bool { return m.life.Err() != nil || m.ctx.Err() != nil }

// endingVM reports whether v's commands end because the node stops, deletes or
// fences it.
func (v *vm) endingVM() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.deleting || v.meta.FencedAtUnixMs != 0 ||
		v.state == nodev1.VMState_VM_STATE_STOPPING || v.state == nodev1.VMState_VM_STATE_STOPPED
}

// pause waits for d or ctx's end.
func pause(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
