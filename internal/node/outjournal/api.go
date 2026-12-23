// Package outjournal keeps the raw output of captured commands on the node's
// disk until the server has it (node.proto, "Command output").
//
// A [Store] holds one [Journal] per command, keyed by sandbox and command id.
// A journal is a directory of append-only segment files with checksummed
// records of both output streams, so every byte that comes out of it is
// either exactly what the command wrote at that offset or reported as a gap.
//
// Two positions matter. Output is written once Append returned: it survives
// the node process. It is synced once it survives the host, at most about a
// second later. [Store.Read] returns written output; [Journal.Next] and
// [Journal.Status], made for the collector, only know synced output.
package outjournal

import (
	"errors"
	"log/slog"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Errors of the package. Compare with errors.Is.
var (
	// ErrExists: the sandbox already has a journal for the command, or for
	// the detached process.
	ErrExists = errors.New("outjournal: journal exists")
	// ErrNotFound: there is no such journal and never will be again, or the
	// bytes at the offset were acknowledged and released.
	ErrNotFound = errors.New("outjournal: no such output")
	// ErrUnreadable: Open could not read the command's journal, or the
	// journals of its sandbox, and the store has none for it. Unlike
	// ErrNotFound the output may still be on the disk: the next Open tries
	// again, and Erase, once it removed the files, ends it.
	ErrUnreadable = errors.New("outjournal: output can't be read now")
	// ErrUnstarted: the journal exists and its command's start is not
	// confirmed: Create was called and neither Start nor Abandon was, or an
	// earlier node did not record the start. The command may be running, so
	// there is no output to read yet and no proof that there never was. It ends
	// when the journal is started, finished or abandoned; the last makes it
	// ErrNotFound.
	ErrUnstarted = errors.New("outjournal: command start not confirmed")
	// ErrBadID: a sandbox or command id that can't name a journal.
	ErrBadID = errors.New("outjournal: bad id")
	// ErrFull: the sandbox, or the node, has so many journals that their
	// fixed cost reached its ceiling. No more commands can be captured until
	// some are collected.
	ErrFull = errors.New("outjournal: too many journals")
	// ErrErasing: the sandbox is being erased.
	ErrErasing = errors.New("outjournal: sandbox is being erased")
	// ErrEnded: the command ended or its journal was dropped, so it will
	// never take output again.
	ErrEnded = errors.New("outjournal: command ended")
	// ErrClosed: the store was closed.
	ErrClosed = errors.New("outjournal: store closed")
)

// Stream is one of a command's two output streams.
type Stream int

// The streams of a command.
const (
	Stdout Stream = iota
	Stderr
)

// MinSandboxBytes is the smallest Options.MaxSandboxBytes.
const MinSandboxBytes = 128 << 10

// Options configure a Store.
type Options struct {
	// Dir holds the journals. It is created when missing (mode 0700).
	Dir string
	// MaxBytes bounds the disk space of all output together, counted in
	// blocks of 4 KiB. Each journal also has a fixed cost of 16 KiB (its
	// directory, two small files and the first block of output, so that its
	// end can always be recorded). Those are bounded apart, at a quarter of
	// MaxBytes on top of it; see ErrFull.
	MaxBytes uint64
	// MaxSandboxBytes bounds the output of one sandbox the same way, with
	// its own quarter on top: at least MinSandboxBytes, at most MaxBytes. 0
	// means a quarter of MaxBytes.
	MaxSandboxBytes uint64
	// BootID identifies the host's boot. Journals of another boot may have
	// lost what was not synced.
	BootID string
	// Log takes errors and recoveries. It never sees output.
	Log *slog.Logger
	// Now is the clock of the recorded times; nil means time.Now.
	Now func() time.Time
}

// Spec describes a command about to be captured.
type Spec struct {
	Sandbox   string
	Command   string
	ProcessID uint32 // 0 for an Exec
	// TextSum is the SHA-256 of the command text, to recognize a repeated
	// start. The text itself is never stored.
	TextSum [32]byte
	// MaxStreamBytes keeps only the bytes of each stream below this offset;
	// 0 means no cap.
	MaxStreamBytes uint64
}

// End is how a command ended.
type End struct {
	Status nodev1.CommandStatus
	Exit   *nodev1.ExecEvent_Exit // kept only for EXITED
	// Truncated says that output may be missing for a reason the journal
	// can't see. Finish also sets it when the journal has a gap.
	Truncated bool
	At        time.Time // zero means now
}

// ReadResult is an answer of Store.Read.
type ReadResult struct {
	Data   []byte
	Offset int64 // of Data's first byte; past the request's only over a gap
	Size   int64 // the stream's end so far, gaps included
	Done   bool  // the command ended and Data reaches Size
}

// Piece is the next synced output of one stream, as the collector sends it:
// a run of kept bytes (Data is not empty) or a gap (Data is empty).
type Piece struct {
	From, To int64 // To > From
	Data     []byte
	// Seq and At belong to the write that holds byte From and never change:
	// a count of the command's writes from 1, and when the node took it.
	// Zero for a gap.
	Seq uint64
	At  time.Time
}

// Status is what the collector may know of a journal: only synced facts.
type Status struct {
	// Started is when the command started; zero until that is synced.
	Started time.Time
	// Acked are the acknowledged offsets, by Stream.
	Acked [2]int64
	// Synced is how far each stream can be collected, gaps with a known end
	// included, by Stream.
	Synced [2]int64
	// End is set once the command's end is synced. Synced then is the end of
	// both streams.
	End *nodev1.OutputFinished
	// Dropped: the journal is gone; forget the command.
	Dropped bool
}
