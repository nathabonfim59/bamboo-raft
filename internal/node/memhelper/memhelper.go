// Package memhelper is the node's memory helper process (design D6): a
// short-lived re-execution of bbraft-node that holds the node's private
// memory key, the plain key of a memory snapshot and the guest's plaintext
// RAM, so that bbraft-node itself never does (node.proto, "Memory
// snapshots"). Go's garbage collector copies buffers and zeroing them is not
// reliable, so the only sure way to keep a secret out of a long-lived
// process is to never let it in.
//
// The parent (bbraft-node) calls Run. It starts /proc/self/exe with the
// private selector HelperArg and the parent's pid, an empty environment and
// four descriptors (FDRequest, FDStatus, FDSource, FDSink). The child, in
// RunIfSelected, first hardens itself (not dumpable, no core file, dies with
// its parent, memory locked so nothing it touches can reach swap), then reads
// one request, handles one stream, writes one status and exits.
//
// Modes:
//   - keygen: make the node's memory key pair in <data>/memory/node-key if it
//     is missing, or read it; return only the public key and its id.
//   - save: read QEMU's migration stream from the source fd and write it,
//     sealed with internal/memsnap, to the snapshot file on the sink fd.
//   - load: read the snapshot file on the source fd and write the plain
//     stream to QEMU on the sink fd.
//
// Nothing here logs, and no status or error holds key bytes, sealed-key
// bytes or plaintext. When a helper dies without a status, Run reports only
// the first Go runtime or sanitizer fatal line from its stderr, bounded and
// printable ASCII; every other stderr byte is discarded.
package memhelper

import (
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
)

// HelperArg is the private re-execution selector, os.Args[1] of the helper.
// os.Args[2] is the parent's pid (not a secret). Nothing else is on the
// command line.
const HelperArg = "__bbraft_memhelper_v1"

// The helper's descriptors, as exec.Cmd.ExtraFiles places them (3 + index).
const (
	// FDRequest is read by the helper: one JSON request, then EOF.
	FDRequest = 3
	// FDStatus is written by the helper: one JSON status at the end.
	FDStatus = 4
	// FDSource is the stream the helper reads: QEMU's pipe (save) or the
	// snapshot file (load). Unused by keygen.
	FDSource = 5
	// FDSink is where the helper writes: the snapshot file (save) or a pipe
	// to QEMU (load). Unused by keygen.
	FDSink = 6
)

// Mode is what one helper run does.
type Mode string

// The helper's modes.
const (
	ModeKeygen Mode = "keygen"
	ModeSave   Mode = "save"
	ModeLoad   Mode = "load"
)

// Code classifies a helper failure; B4 maps it to VM.memory_refused.
type Code string

// The helper's failure codes.
const (
	// CodeNoKey: the sealed key does not open on save, or the request's key
	// id is not the node's current key pair, or the pair is missing.
	CodeNoKey Code = "no_key"
	// CodeCorrupt: on load, the sealed key does not open or the file failed
	// authentication (wrong key, cut, altered, another snapshot's header).
	CodeCorrupt Code = "corrupt"
	// CodeIO: reading the source or writing the sink failed (QEMU gone, disk
	// error).
	CodeIO Code = "io"
	// CodeHarden: the helper could not harden itself and did no work.
	CodeHarden Code = "harden"
	// CodeInternal: everything else, including a helper that died without a
	// status and a key file that exists but is not valid.
	CodeInternal Code = "internal"
)

// KeyFile is the node's private memory key, relative to the data directory.
// Only the helper's keygen, save and load open it.
const KeyFile = "memory/node-key"

// HelperError is a helper failure with its code. Match it with
// errors.AsType[*HelperError].
type HelperError struct {
	Code    Code
	Message string
}

// Error implements error.
func (e *HelperError) Error() string {
	if e.Message == "" {
		return "memhelper: " + string(e.Code)
	}
	return "memhelper: " + string(e.Code) + ": " + e.Message
}

// Spec is one helper run. It carries the sealed key: never format or log it
// whole (String, GoString and LogValue redact it).
type Spec struct {
	// Mode selects keygen, save or load.
	Mode Mode
	// DataDir is the node's data directory; the key lives in
	// DataDir/KeyFile.
	DataDir string
	// SandboxID and MemoryID name the snapshot (save, load).
	SandboxID string
	MemoryID  string
	// KeyID is MemoryKey.key_id: the key pair the key was sealed to (save,
	// load).
	KeyID string
	// SealedKey is MemoryKey.sealed_key (save, load). Secret.
	SealedKey []byte
	// Header describes the snapshot to write (save only). Its sandbox and
	// memory id must equal SandboxID and MemoryID.
	Header memsnap.Header
	// Workers is the number of memsnap workers (1 to memsnap.MaxWorkers;
	// save, load).
	Workers int
	// Source and Sink are the child's ends (save, load): see FDSource and
	// FDSink. Run takes ownership of both: it passes them to the child and
	// closes them in the parent right after the start, so the parent never
	// keeps a plaintext end, and it closes them on every other return path
	// too (bad spec, failed start). The caller must not use or close them
	// once it called Run; it keeps only its own ends (in save, the pipe's
	// write end for QEMU; in load, the pipe's read end for QEMU).
	Source *os.File
	Sink   *os.File
	// Executable replaces /proc/self/exe. For tests only.
	Executable string

	// started, when set, is called with the child's pid right after the
	// start. For tests only; nil in production.
	started func(pid int)
}

// String redacts the sealed key.
func (s Spec) String() string {
	return fmt.Sprintf("memhelper.Spec{Mode:%s SandboxID:%q MemoryID:%q KeyID:%q SealedKey:[redacted %d bytes] Workers:%d}",
		s.Mode, s.SandboxID, s.MemoryID, s.KeyID, len(s.SealedKey), s.Workers)
}

// GoString redacts the sealed key in %#v.
func (s Spec) GoString() string { return s.String() }

// LogValue redacts the sealed key in slog.
func (s Spec) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("mode", string(s.Mode)),
		slog.String("sandbox_id", s.SandboxID),
		slog.String("memory_id", s.MemoryID),
		slog.String("key_id", s.KeyID),
		slog.String("sealed_key", "[redacted]"),
		slog.Int("workers", s.Workers),
	)
}

// Result is a successful helper run.
type Result struct {
	// Size is the snapshot file's size after a save.
	Size uint64
	// PublicKey and KeyID are the node's memory key pair (keygen).
	PublicKey []byte
	KeyID     string
}

// request is what the parent writes on FDRequest. It holds the sealed key:
// never format it.
type request struct {
	Mode      Mode           `json:"mode"`
	DataDir   string         `json:"data_dir"`
	SandboxID string         `json:"sandbox_id,omitempty"`
	MemoryID  string         `json:"memory_id,omitempty"`
	KeyID     string         `json:"key_id,omitempty"`
	SealedKey []byte         `json:"sealed_key,omitempty"`
	Header    memsnap.Header `json:"header,omitzero"`
	Workers   int            `json:"workers,omitzero"`
}

// status is what the child writes on FDStatus, once, at the end.
type status struct {
	OK        bool   `json:"ok"`
	Code      Code   `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
	Size      uint64 `json:"size,omitzero"`
	PublicKey []byte `json:"public_key,omitempty"`
	KeyID     string `json:"key_id,omitempty"`
	// Test is filled only by the test binary's own child mode (TestMain);
	// production children never set it.
	Test *testReport `json:"test,omitempty"`
}

// testReport is what a test child reports about its own process.
type testReport struct {
	Environ []string `json:"environ"`
	Args    []string `json:"args"`
	// Dumpable is prctl(PR_GET_DUMPABLE) of the child after its run, read
	// by the child itself (the kernel shows it to no other process).
	Dumpable *int `json:"dumpable,omitempty"`
}

const (
	// maxRequest bounds the request: a sealed key of at most 256 bytes and a
	// header of at most 4 KiB, base64 and JSON overhead included, with room.
	maxRequest = 32 << 10
	// maxStatus bounds the status.
	maxStatus = 16 << 10
)

func fail(code Code, format string, args ...any) status {
	return status{Code: code, Message: fmt.Sprintf(format, args...)}
}

func (s status) err() error {
	if s.OK {
		return nil
	}
	return &HelperError{Code: cmpCode(s.Code), Message: s.Message}
}

// cmpCode maps an unknown or empty code to CodeInternal.
func cmpCode(c Code) Code {
	switch c {
	case CodeNoKey, CodeCorrupt, CodeIO, CodeHarden, CodeInternal:
		return c
	}
	return CodeInternal
}

var errNoStatus = errors.New("the helper exited without a status")
