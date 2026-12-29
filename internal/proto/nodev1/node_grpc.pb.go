// Server ⇄ node contract. Frozen: a change needs the maintainers' approval
// of the exact diff.
//
// Transport: the NODE dials the control plane (internal/nodelink) and then
// serves this service on that connection; the server is the gRPC client.
//
// Errors are gRPC status codes, and the server maps them to API errors:
//   NOT_FOUND            unknown sandbox or snapshot      → 404 not_found / snapshot_not_found
//   INVALID_ARGUMENT     bad path, bad request            → 400 invalid_path / invalid_json
//   FAILED_PRECONDITION  VM exists but is not READY       → 409 sandbox_not_ready
//   RESOURCE_EXHAUSTED   no room for the VM on this node  → 503 out_of_capacity
//   ALREADY_EXISTS       snapshot id taken, move target exists → 409
//   ABORTED              CreateVM/StartVM fenced by a DeleteVM → the sandbox is gone
//   OUT_OF_RANGE         ReadFile larger than max_bytes   → 413 file_too_large
//   UNAVAILABLE          SSH host key not generated yet   → 503 ssh_host_key_unavailable
//
// Phase 3 rows (OpenPort, GuestCalls, PublishPort, EnsureDesktop; each RPC
// below says which apply):
//   UNAVAILABLE          OpenPort: target refused, reset or relay failed;
//                        a stream ended by StopVM/ResetVM/DeleteVM or a
//                        node restart                     → edge 502
//   DEADLINE_EXCEEDED    OpenPort: the connect bound (10 s) passed → edge 504
//   RESOURCE_EXHAUSTED   OpenPort: over max_port_streams_per_vm  → edge 503;
//                        PublishPort: the raw port pool is empty → 503
//   INVALID_ARGUMENT     bad port, frame order or frame size, bad protocol
//   UNIMPLEMENTED        the node lacks the capability (InfoResponse
//                        port_streams, guest_calls, raw_ports, desktop) or,
//                        for EnsureDesktop, the VM's image has no desktop
//
// Phase 4 rows (Exec and StartProcess with capture, CollectOutput,
// ReadCommandOutput, ApplyEnvironment, ListProcesses, SandboxStats,
// EraseSandbox, DropChunks; each RPC below says which apply):
//   ALREADY_EXISTS       command_id taken; an environment revision sent
//                        again with other content          → 500, a server bug
//   ABORTED              CollectOutput: a newer stream replaced this one
//                                                         → check the lease
//   NOT_FOUND            ReadCommandOutput: the node holds no such output
//                                                         → read the index again
//   UNAVAILABLE          Exec, StartProcess: the output journal could not be
//                        created; the command did not start.
//                        ReadCommandOutput: the output can't be read now and
//                        may still be there (see the RPC)
//   UNIMPLEMENTED        the node lacks the capability (InfoResponse
//                        command_output, environment, processes, erase) or the
//                        VM's guest agent is too old
//
// Phase 5 rows (SuspendVM, DropMemory, AssignVM, StartVMRequest.memory,
// CreateVMRequest.pool; each RPC below says which apply):
//   INVALID_ARGUMENT     a malformed MemoryKey, a pool VM with a hostname,
//                        a bad hostname
//   FAILED_PRECONDITION  SuspendVM of a BOOTING VM; AssignVM of a VM that is
//                        not READY, not a pool VM, or assigned to another
//                        hostname
//   UNIMPLEMENTED        the node lacks the capability (InfoResponse
//                        memory_snapshots, assign) or, for AssignVM, the VM's
//                        guest agent is too old
// A memory snapshot that can't be kept or used is never an error: the VM is
// stopped or booted from its disk anyway, and VM.memory_refused says why.
//
// Phase 7 rows (the inspector, SearchFiles, FindInFiles, ReplaceInFiles,
// RemoveSSHKeys, ApplyEnvironmentRequest.wipe_creator_logins,
// SetSSHIngress; each RPC below says which apply):
//   INVALID_ARGUMENT     a bad inspector path, glob or regular expression,
//                        a bad fingerprint, a limit broken
//   NOT_FOUND            an unknown or expired inspector (InspectError
//                        UNKNOWN_INSPECTOR → open it again), a path missing
//                        from the snapshot (NO_SUCH_PATH → 404)
//   FAILED_PRECONDITION  InspectRead of an unchanged base image file
//                        (BASE_IMAGE_FILE → 409 base_image_file) or through
//                        a symlink (IS_SYMLINK → 409 is_symlink); OpenInspector
//                        of a manifest whose image is not on this node;
//                        SetSSHIngress of a BOOTING or STOPPING VM
//   RESOURCE_EXHAUSTED   OpenInspector at InfoResponse.inspectors_max, or no
//                        room for one more inspector
//   UNIMPLEMENTED        the node lacks the capability (InfoResponse
//                        inspector, file_search, logins, ssh_ingress) or the VM's guest
//                        agent is too old
//
// FAILED_PRECONDITION always means "the VM is not in a state that allows
// this call" (not READY, or for StopVM still BOOTING). Never use it for a
// file-level condition; those are INVALID_ARGUMENT, NOT_FOUND or
// ALREADY_EXISTS as each RPC documents, and NOT_FOUND for a missing path is
// only returned once the sandbox itself is known. The one exception is the
// inspector (Phase 7): its file-level refusals are FAILED_PRECONDITION and,
// like every inspector NOT_FOUND, carry an InspectError in the status
// details, which the node passes on from the guest unchanged.
//
// Phase 1 additions (stop/start, detached processes, files, SSH) keep the
// Phase 0.5 RPCs unchanged.
//   anything else        node or guest failure            → 502 sandbox_direct_failed

// Code generated by protoc-gen-go-grpc. DO NOT EDIT.
// versions:
// - protoc-gen-go-grpc v1.6.2
// - protoc             v7.36.2
// source: bbraft/node/v1/node.proto

package nodev1

import (
	context "context"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

// This is a compile-time assertion to ensure that this generated file
// is compatible with the grpc package it is being compiled against.
// Requires gRPC-Go v1.64.0 or later.
const _ = grpc.SupportPackageIsVersion9

const (
	Node_Info_FullMethodName              = "/bbraft.node.v1.Node/Info"
	Node_CreateVM_FullMethodName          = "/bbraft.node.v1.Node/CreateVM"
	Node_GetVM_FullMethodName             = "/bbraft.node.v1.Node/GetVM"
	Node_ListVMs_FullMethodName           = "/bbraft.node.v1.Node/ListVMs"
	Node_DeleteVM_FullMethodName          = "/bbraft.node.v1.Node/DeleteVM"
	Node_Exec_FullMethodName              = "/bbraft.node.v1.Node/Exec"
	Node_PutFile_FullMethodName           = "/bbraft.node.v1.Node/PutFile"
	Node_SaveSnapshot_FullMethodName      = "/bbraft.node.v1.Node/SaveSnapshot"
	Node_DeleteSnapshot_FullMethodName    = "/bbraft.node.v1.Node/DeleteSnapshot"
	Node_StopVM_FullMethodName            = "/bbraft.node.v1.Node/StopVM"
	Node_StartVM_FullMethodName           = "/bbraft.node.v1.Node/StartVM"
	Node_StartProcess_FullMethodName      = "/bbraft.node.v1.Node/StartProcess"
	Node_GetProcess_FullMethodName        = "/bbraft.node.v1.Node/GetProcess"
	Node_AttachProcess_FullMethodName     = "/bbraft.node.v1.Node/AttachProcess"
	Node_KillProcess_FullMethodName       = "/bbraft.node.v1.Node/KillProcess"
	Node_ReadFile_FullMethodName          = "/bbraft.node.v1.Node/ReadFile"
	Node_StatFile_FullMethodName          = "/bbraft.node.v1.Node/StatFile"
	Node_ListFiles_FullMethodName         = "/bbraft.node.v1.Node/ListFiles"
	Node_DeleteFile_FullMethodName        = "/bbraft.node.v1.Node/DeleteFile"
	Node_MakeDir_FullMethodName           = "/bbraft.node.v1.Node/MakeDir"
	Node_MoveFile_FullMethodName          = "/bbraft.node.v1.Node/MoveFile"
	Node_ChmodFile_FullMethodName         = "/bbraft.node.v1.Node/ChmodFile"
	Node_AddSSHKey_FullMethodName         = "/bbraft.node.v1.Node/AddSSHKey"
	Node_SnapshotVM_FullMethodName        = "/bbraft.node.v1.Node/SnapshotVM"
	Node_ResetVM_FullMethodName           = "/bbraft.node.v1.Node/ResetVM"
	Node_OpenPort_FullMethodName          = "/bbraft.node.v1.Node/OpenPort"
	Node_GuestCalls_FullMethodName        = "/bbraft.node.v1.Node/GuestCalls"
	Node_PublishPort_FullMethodName       = "/bbraft.node.v1.Node/PublishPort"
	Node_UnpublishPort_FullMethodName     = "/bbraft.node.v1.Node/UnpublishPort"
	Node_EnsureDesktop_FullMethodName     = "/bbraft.node.v1.Node/EnsureDesktop"
	Node_CollectOutput_FullMethodName     = "/bbraft.node.v1.Node/CollectOutput"
	Node_ReadCommandOutput_FullMethodName = "/bbraft.node.v1.Node/ReadCommandOutput"
	Node_ApplyEnvironment_FullMethodName  = "/bbraft.node.v1.Node/ApplyEnvironment"
	Node_ListProcesses_FullMethodName     = "/bbraft.node.v1.Node/ListProcesses"
	Node_SandboxStats_FullMethodName      = "/bbraft.node.v1.Node/SandboxStats"
	Node_EraseSandbox_FullMethodName      = "/bbraft.node.v1.Node/EraseSandbox"
	Node_DropChunks_FullMethodName        = "/bbraft.node.v1.Node/DropChunks"
	Node_SuspendVM_FullMethodName         = "/bbraft.node.v1.Node/SuspendVM"
	Node_DropMemory_FullMethodName        = "/bbraft.node.v1.Node/DropMemory"
	Node_AssignVM_FullMethodName          = "/bbraft.node.v1.Node/AssignVM"
	Node_OpenInspector_FullMethodName     = "/bbraft.node.v1.Node/OpenInspector"
	Node_CloseInspector_FullMethodName    = "/bbraft.node.v1.Node/CloseInspector"
	Node_InspectTree_FullMethodName       = "/bbraft.node.v1.Node/InspectTree"
	Node_InspectRead_FullMethodName       = "/bbraft.node.v1.Node/InspectRead"
	Node_SearchFiles_FullMethodName       = "/bbraft.node.v1.Node/SearchFiles"
	Node_FindInFiles_FullMethodName       = "/bbraft.node.v1.Node/FindInFiles"
	Node_ReplaceInFiles_FullMethodName    = "/bbraft.node.v1.Node/ReplaceInFiles"
	Node_RemoveSSHKeys_FullMethodName     = "/bbraft.node.v1.Node/RemoveSSHKeys"
	Node_SetSSHIngress_FullMethodName     = "/bbraft.node.v1.Node/SetSSHIngress"
)

// NodeClient is the client API for Node service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type NodeClient interface {
	// Info describes the node and what it holds locally.
	Info(ctx context.Context, in *InfoRequest, opts ...grpc.CallOption) (*InfoResponse, error)
	// CreateVM boots a sandbox VM and returns once its guest agent answers
	// (state READY), or fails. It blocks for the whole boot; the caller sets the
	// deadline. Idempotent on sandbox_id: a call for a VM that already exists
	// waits for it and returns it, whatever the other fields say.
	//
	// If the caller gives up (cancel, deadline, lost link), the boot may go on
	// or stop: afterwards the VM is either visible through GetVM/ListVMs or
	// gone. The caller resolves that with GetVM, a new CreateVM or DeleteVM.
	CreateVM(ctx context.Context, in *CreateVMRequest, opts ...grpc.CallOption) (*VM, error)
	// GetVM returns NOT_FOUND for an unknown sandbox_id.
	GetVM(ctx context.Context, in *GetVMRequest, opts ...grpc.CallOption) (*VM, error)
	// ListVMs returns every VM the node has, for reconciliation after restarts.
	ListVMs(ctx context.Context, in *ListVMsRequest, opts ...grpc.CallOption) (*ListVMsResponse, error)
	// DeleteVM kills the VM and removes its disk. Idempotent: an unknown
	// sandbox_id is OK. Snapshots taken from the VM stay.
	//
	// It fences boots: when DeleteVM returns OK, no CreateVM for that
	// sandbox_id that started before it can still create the VM. Such a boot is
	// aborted (its CreateVM fails, code ABORTED) and waited for, and nothing of
	// it stays on disk. Only a CreateVM that starts after DeleteVM returned can
	// create the VM again.
	//
	// Phase 4: DeleteVM keeps the VM's output journals (see "Command output"):
	// it also serves evictions, after which the history must stay readable.
	// EraseSandbox removes them.
	//
	// Phase 5: DeleteVM erases the VM's memory snapshot with its disk.
	DeleteVM(ctx context.Context, in *DeleteVMRequest, opts ...grpc.CallOption) (*DeleteVMResponse, error)
	// Exec runs `bash -lc <command>` in the guest as the unprivileged user
	// `user` (HOME=/home/user) and streams its output. The stream is exactly:
	// one `started`, any number of `stdout`/`stderr` chunks in write order, then
	// one `exit`. Cancelling the RPC kills the command's whole process group.
	//
	// Phase 4: with ExecRequest.capture the node also keeps the output in a
	// journal; see "Command output" below.
	Exec(ctx context.Context, in *ExecRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ExecEvent], error)
	// PutFile writes one file in the guest. The first message is the header,
	// the rest are data chunks (any size up to 1 MiB each). Parent directories
	// are created (owned by `user`); an existing file is replaced atomically
	// once all data arrived. Paths resolve as in the v1 API: relative to
	// /home/user, and must end up under /home/user or /tmp (else
	// INVALID_ARGUMENT).
	PutFile(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[PutFileRequest, PutFileResponse], error)
	// SaveSnapshot captures the VM's disk under snapshot_id while the VM keeps
	// running (file systems frozen for the copy). CreateVM with from_snapshot
	// then starts a new VM with that disk. A STOPPED VM's kept disk can be
	// saved too (Phase 1); any other state is FAILED_PRECONDITION.
	//
	// UNAVAILABLE for a READY VM while the node still waits for its guest to
	// thaw after an earlier SaveSnapshot or SnapshotVM that failed: nothing was
	// saved, the VM stays READY, and the caller retries later.
	SaveSnapshot(ctx context.Context, in *SaveSnapshotRequest, opts ...grpc.CallOption) (*Snapshot, error)
	// DeleteSnapshot is idempotent: an unknown snapshot_id is OK. VMs created
	// from it keep working.
	DeleteSnapshot(ctx context.Context, in *DeleteSnapshotRequest, opts ...grpc.CallOption) (*DeleteSnapshotResponse, error)
	// StopVM shuts the VM down and keeps its disk. The guest gets up to
	// grace_seconds to sync and power off (ACPI/agent), then QEMU is killed;
	// either way the disk is flushed and kept. Every process in the guest ends;
	// detached processes keep their logs on the disk and report LOST after the
	// next start. Returns the VM in state STOPPED.
	//
	// Idempotent: a STOPPED VM returns OK at once; a concurrent StopVM waits
	// for the same stop. A FAILED VM stops too (QEMU killed if still running).
	// A VM that is BOOTING (CreateVM or StartVM in flight) is
	// FAILED_PRECONDITION: the caller retries after the boot ends.
	//
	// Phase 4: before the shutdown starts, the node takes the output of every
	// captured detached process up to its current end, for at most 10 s in
	// total. That time is not part of grace_seconds; callers add it to their
	// deadline. When StopVM returns, every captured command of the VM has
	// ended in its journal (see "Command output").
	StopVM(ctx context.Context, in *StopVMRequest, opts ...grpc.CallOption) (*VM, error)
	// StartVM boots a STOPPED VM from its kept disk and returns once its guest
	// agent answers (READY), with CreateVM's blocking, cancellation and
	// DeleteVM-fencing rules. resources may change vCPUs and memory, and may
	// grow the disk (the guest grows its filesystem at boot); a smaller disk is
	// INVALID_ARGUMENT. env and hostname replace the VM's previous values.
	// Capacity is checked like CreateVM (RESOURCE_EXHAUSTED).
	//
	// Idempotent: a READY VM returns at once; a BOOTING one is waited for.
	// STOPPING is waited for and then started. A FAILED VM is
	// FAILED_PRECONDITION (StopVM it first). NOT_FOUND for an unknown VM.
	//
	// Phase 5: with memory, StartVM resumes the VM from its memory snapshot
	// (see "Memory snapshots") when the VM holds one with memory.memory_id that
	// the sealed key opens (sealed to the node's current key pair for this
	// sandbox_id and memory_id), taken with the same vCPUs, memory and disk
	// size, by the same QEMU, CPU model and machine type, over the disk as it
	// is. The
	// snapshot is tried once. Any refusal or failure erases it and boots the
	// disk instead, in the same call; VM.restored_from then says DISK and
	// VM.memory_refused why. A memory resume skips the boot: the guest keeps
	// its processes, its environment (VM.environment_revision as before the
	// suspend), its SSH host key and its clock until the agent sets it, which
	// happens with randomness, the network address and the hostname before
	// READY and before any command of the user runs again. hold_ingress
	// applies as for a disk boot. Without memory, a VM that holds a snapshot
	// boots the disk and the snapshot is erased. A malformed memory is
	// INVALID_ARGUMENT, as for SuspendVM; nothing is erased then.
	StartVM(ctx context.Context, in *StartVMRequest, opts ...grpc.CallOption) (*VM, error)
	// StartProcess starts a detached process and returns once it runs (state
	// RUNNING, pid set) or already ended. Idempotent on process_id: an existing
	// process_id returns that process, whatever the other fields say.
	// INVALID_ARGUMENT for process_id 0 or a bad cwd.
	StartProcess(ctx context.Context, in *StartProcessRequest, opts ...grpc.CallOption) (*Process, error)
	// GetProcess returns the process and a window of its output (see
	// GetProcessRequest). NOT_FOUND for an unknown process_id.
	GetProcess(ctx context.Context, in *GetProcessRequest, opts ...grpc.CallOption) (*ProcessOutput, error)
	// AttachProcess streams a process's output from the given offsets: one
	// `attached`, then `stdout`/`stderr` chunks in write order per stream (no
	// gaps, no repeats), then, once the process has ended and all of its output
	// was sent, one `exit`, and the stream closes. A process that already
	// ended sends its remaining output and `exit` at once. Cancelling the RPC
	// only stops the stream. Offsets past the end of a log start at its end.
	AttachProcess(ctx context.Context, in *AttachProcessRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ProcessEvent], error)
	// KillProcess sends SIGTERM to the process group, then SIGKILL to whatever
	// is left after grace_seconds, and returns once the process ended.
	// Idempotent: an ended process returns with signaled=false.
	KillProcess(ctx context.Context, in *KillProcessRequest, opts ...grpc.CallOption) (*KillProcessResponse, error)
	// ReadFile streams one regular file: first `info`, then `data` chunks of at
	// most 1 MiB in order. A file larger than max_bytes (when non-zero) is
	// OUT_OF_RANGE before any data is sent.
	ReadFile(ctx context.Context, in *ReadFileRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ReadFileResponse], error)
	// StatFile describes one path (see FileInfo for symlinks).
	StatFile(ctx context.Context, in *StatFileRequest, opts ...grpc.CallOption) (*FileInfo, error)
	// ListFiles lists a directory's direct entries, sorted by name, at most
	// limit of them (truncated set when more exist).
	ListFiles(ctx context.Context, in *ListFilesRequest, opts ...grpc.CallOption) (*ListFilesResponse, error)
	// DeleteFile removes a file, a symlink (not its target) or an empty
	// directory; with recursive, a directory and everything in it.
	DeleteFile(ctx context.Context, in *DeleteFileRequest, opts ...grpc.CallOption) (*DeleteFileResponse, error)
	// MakeDir creates a directory and its missing parents (owned by `user`).
	// An existing directory is OK and keeps its mode; an existing non-directory
	// is ALREADY_EXISTS.
	MakeDir(ctx context.Context, in *MakeDirRequest, opts ...grpc.CallOption) (*FileInfo, error)
	// MoveFile renames source to destination, creating destination's missing
	// parents. An existing destination is ALREADY_EXISTS unless overwrite,
	// which replaces a file or an empty directory.
	MoveFile(ctx context.Context, in *MoveFileRequest, opts ...grpc.CallOption) (*MoveFileResponse, error)
	// ChmodFile sets permission bits (at most 0o7777, else INVALID_ARGUMENT).
	ChmodFile(ctx context.Context, in *ChmodFileRequest, opts ...grpc.CallOption) (*FileInfo, error)
	// AddSSHKey adds one OpenSSH public key to the guest user's
	// authorized_keys (an identical key is not added twice) and returns how to
	// reach the guest's sshd from outside the node: host and port are either
	// the VM's own reachable address and 22, or a node address and a port the
	// node forwards to the VM's port 22. INVALID_ARGUMENT for a key that is not
	// one valid public key line (no options, no newlines). UNAVAILABLE while the
	// guest's host key does not exist yet.
	//
	// With deny_port_forwarding every line of the key refuses port forwarding
	// afterwards, one that was there before too, and
	// SSHAccess.port_forwarding_denied is true. A node or guest agent that
	// predates the field ignores it and leaves the answer false: the key is in,
	// and may forward. Without deny_port_forwarding a refusal that an earlier
	// call put on the key's line is taken off, and one that the user wrote
	// stays. Neither ends a session that is open.
	AddSSHKey(ctx context.Context, in *AddSSHKeyRequest, opts ...grpc.CallOption) (*SSHAccess, error)
	// SnapshotVM writes the VM's disk as it is now to the object store as one
	// manifest, under manifests/<chain_id>/<generation>.json.zst, uploading only
	// chunks the store does not hold yet. A READY VM keeps running (its file
	// systems are frozen for a moment); a STOPPED VM's kept disk is read
	// offline. Any other state is FAILED_PRECONDITION.
	//
	// Blocks until the manifest is written; the caller sets the deadline. A
	// failed or cancelled call loses nothing: the next SnapshotVM includes every
	// change since the last one that succeeded. Calls for one VM are
	// serialized. ALREADY_EXISTS when that manifest key already exists (the
	// server picks a new generation); INVALID_ARGUMENT for an empty chain_id or
	// a bad key part. Idempotence is the server's: it never reuses a
	// (chain_id, generation).
	//
	// UNAVAILABLE for a READY VM while the node still waits for its guest to
	// thaw after an earlier SaveSnapshot or SnapshotVM that failed: nothing was
	// written, the VM stays READY, and the caller retries later. A call with
	// freeze false is not refused for this.
	SnapshotVM(ctx context.Context, in *SnapshotVMRequest, opts ...grpc.CallOption) (*Generation, error)
	// ResetVM power-cycles a READY or FAILED VM whose QEMU process is still
	// running (hardware reset, the disk untouched) and returns once its guest
	// agent answers again (READY), with CreateVM's blocking rules. Detached
	// processes report LOST afterwards. FAILED_PRECONDITION for BOOTING,
	// STOPPING, STOPPED, or a FAILED VM without a QEMU process; NOT_FOUND for
	// an unknown VM.
	//
	// Phase 4: the reset empties guest RAM, so the VM's environment is gone
	// (VM.environment_revision is 0) until the server calls ApplyEnvironment
	// again. VM.ingress_held does not change.
	ResetVM(ctx context.Context, in *ResetVMRequest, opts ...grpc.CallOption) (*VM, error)
	// OpenPort relays ONE TCP connection to a port of a READY VM. Frames:
	//
	//   client → node: exactly one `open` first (anything else first, or a
	//     second `open`, or any `opened`, is INVALID_ARGUMENT), then any
	//     number of `data` frames, then optionally one `close_write`
	//     (equivalent to CloseSend) that half-closes the connection toward
	//     the target. After `close_write` the client sends nothing more
	//     (INVALID_ARGUMENT otherwise).
	//   node → client: exactly one `opened` once the target accepted the
	//     connection, before any `data`; then `data` frames in the order the
	//     target wrote them. The node never sends `open` or `close_write`.
	//
	// `data` frames carry 1..65536 bytes (empty ones are ignored); a larger
	// frame is INVALID_ARGUMENT, in both directions. When the target closes
	// its side (EOF), the node sends the remaining data and ends the RPC
	// with OK; the connection is then closed both ways (a target that
	// half-closes and keeps reading is not supported). A client that cancels
	// the RPC resets the connection. HTTP/2 per-stream flow control is the
	// backpressure; the node buffers at most a few frames per direction.
	//
	// PortOpen.localhost=false dials the guest's own address from the node,
	// so the guest's firewall applies and services bound to loopback only
	// are not reachable (UNAVAILABLE); localhost=true is relayed by the guest
	// agent, which dials 127.0.0.1 and then ::1 inside the guest.
	//
	// Errors (as the RPC status, before or after `opened`): NOT_FOUND unknown
	// VM; FAILED_PRECONDITION VM not READY; INVALID_ARGUMENT port 0 or above
	// 65535, frame order or size; UNAVAILABLE refused, reset or relay failed;
	// DEADLINE_EXCEEDED the connect took more than 10 s; RESOURCE_EXHAUSTED
	// the VM already has max_port_streams_per_vm streams open. StopVM,
	// ResetVM, DeleteVM, the self-fence and a node restart end every open
	// stream of the VM with UNAVAILABLE.
	OpenPort(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[PortFrame, PortFrame], error)
	// GuestCalls is the reverse channel for in-VM tools (`host`): the SERVER
	// opens it and keeps it open; the NODE sends GuestCall messages and the
	// server answers each with one GuestCallResult carrying the same call_id,
	// in any order. Several streams may be open at once (one per api
	// instance); each call goes to exactly one open stream.
	//
	// The node sets GuestCall.sandbox_id from the guest connection the call
	// arrived on, never from guest data. call_id is unique per node for the
	// node's lifetime. A guest's call fails without reaching the server when
	// no stream is open (UNAVAILABLE), when its stream ends before the result
	// (UNAVAILABLE; a call is never re-sent: calls may not be idempotent),
	// after 30 s without a result (DEADLINE_EXCEEDED; a late result is
	// ignored), with more than 8 calls of the VM in flight or more than 10
	// calls of the VM delivered in the last second (RESOURCE_EXHAUSTED), or
	// with a body over 1 MiB (INVALID_ARGUMENT). A result for an unknown or
	// finished call_id is ignored; a result body over 1 MiB fails that call
	// (INTERNAL to the guest). The server may end the stream at any time;
	// only the calls in flight on it fail.
	GuestCalls(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[GuestCallResult, GuestCall], error)
	// PublishPort makes a guest port reachable from outside the node: the
	// node forwards (DNAT) a port of its raw-port pool on its ingress address
	// to guest_port. Idempotent: publishing a published (guest_port,
	// protocol) returns the same PublishedPort. Only for a READY VM
	// (FAILED_PRECONDITION otherwise); NOT_FOUND unknown VM; INVALID_ARGUMENT
	// guest_port 0 or above 65535 or protocol UNSPECIFIED; RESOURCE_EXHAUSTED
	// pool empty. Publications are listed in VM.published_ports and end when
	// the VM stops (StopVM, self-fence) or is deleted, like the SSH
	// forwarding; ResetVM keeps them. The server keeps the desired set and
	// publishes again after every boot. A node in user-mode networking has
	// InfoResponse.raw_ports=false and answers UNIMPLEMENTED.
	PublishPort(ctx context.Context, in *PublishPortRequest, opts ...grpc.CallOption) (*PublishedPort, error)
	// UnpublishPort removes one publication. Idempotent: a (guest_port,
	// protocol) that is not published is OK. Only for a READY VM
	// (FAILED_PRECONDITION otherwise: a VM that is not READY has nothing
	// published); NOT_FOUND unknown VM; INVALID_ARGUMENT as PublishPort.
	UnpublishPort(ctx context.Context, in *UnpublishPortRequest, opts ...grpc.CallOption) (*UnpublishPortResponse, error)
	// EnsureDesktop starts the VM's desktop (X server, VNC, noVNC on guest
	// loopback) if it is not running and returns at once: ready=false while
	// it starts (call again), then ready=true with port, the guest-loopback
	// TCP port of the noVNC HTTP/WebSocket server, for
	// OpenPort{localhost:true}. Idempotent; the desktop runs until the VM
	// stops or resets (the next call starts it again). Only for a READY VM
	// (FAILED_PRECONDITION); NOT_FOUND unknown VM; UNIMPLEMENTED when the
	// node has InfoResponse.desktop=false or the VM's image has no desktop.
	// view chooses the screen: DESKTOP (also UNSPECIFIED) is the full desktop
	// as before; BROWSER is a second display that shows only Chromium, with no
	// clipboard and its own profile, on its own port. Both may run at once and
	// each call is idempotent per view. A node with InfoResponse.desktop_views
	// = false treats every request as DESKTOP and ignores chrome_profile_dir;
	// the server checks desktop_views before asking for BROWSER.
	// INVALID_ARGUMENT: view BROWSER with a chrome_profile_dir that is
	// relative, over 4096 bytes, not clean (. or .. segments), not valid
	// UTF-8, holding a control character (0x00-0x1f, 0x7f), or under /bin,
	// /boot, /dev, /etc, /lib, /proc, /run, /sbin, /sys, /usr; a
	// chrome_profile_dir with view DESKTOP; an unknown view value. (A proto3
	// string cannot carry invalid UTF-8 on the wire: the call never arrives,
	// so the UTF-8 rule only matters to callers that check without a wire.)
	EnsureDesktop(ctx context.Context, in *EnsureDesktopRequest, opts ...grpc.CallOption) (*Desktop, error)
	// CollectOutput moves journals to the server. The SERVER opens it and
	// keeps it open; the node sends OutputEvents for every command whose
	// journal it holds, of any sandbox, deleted ones included; the server
	// answers with OutputAcks. There is no opening message.
	//
	// Events of one command on one stream, in this order:
	//   1. one `started`, with the offsets this stream begins at;
	//   2. `chunk` and `gap` events. Per output stream (stdout, stderr) they
	//      are contiguous: each begins where the previous one ended, the
	//      first at the `started` offset. stdout and stderr interleave freely,
	//      and so do commands;
	//   3. one `finished`, after the last chunk and gap of both streams, which
	//      then end exactly at stdout_bytes and stderr_bytes.
	// A chunk leaves once 1 MiB of its stream waits, at the latest 30 s after
	// the first waiting byte arrived, and at once when the command ended. Only
	// bytes already synced to the node's disk are sent, so after any crash the
	// journal holds at least what the server saw. A gap leaves once its end is
	// known: when later output was kept or the command ended.
	//
	// Acknowledgement: OutputAck offsets are cumulative ("I durably hold, or
	// gave up, every byte below this") and only move forward; a lower offset
	// than before is ignored. An offset inside a chunk or a gap is valid. An
	// offset above what this stream sent is valid too (the server stored it
	// from an earlier stream whose ack was lost): the node skips ahead. One
	// above the journal's end counts as its end. The node persists the
	// acknowledged offsets; `finished` and `discard` are described at
	// OutputAck. An ack for a command the node does not hold is ignored.
	//
	// Delivery is AT LEAST ONCE. A new stream starts every command again at
	// its last acknowledged offsets, with a new `started`, and repeats
	// `finished` until it is acknowledged. Repeated bytes are identical, but
	// chunk boundaries can differ, so the server compares offsets, never
	// chunks: below its own stored offset it drops the overlap and keeps the
	// rest. The node may also repeat bytes that were acknowledged just before
	// it crashed. A `started` offset above the server's stored offset means
	// that the server lost what it had acknowledged (a restored database): it
	// tries ReadCommandOutput for the part in between, else records it as
	// lost.
	//
	// Window: at most 8 MiB of chunk data are unacknowledged on one
	// CollectOutput stream, all commands together; then the node waits. The
	// server therefore acknowledges every command it receives, also those it
	// does not want: output over a budget by its offsets, a command that is
	// unknown to it or erased with `discard`. Commands take turns.
	//
	// Two collectors: a node serves ONE stream. A newer CollectOutput replaces
	// the older, which ends with ABORTED. From then on acks from the older
	// stream are ignored, and the newer stream sends its first event only
	// after the older one was cut, which must also work when the older one's
	// client no longer reads. Both servers may still write what they
	// received, so the server's store must itself refuse bytes that do not
	// continue at its stored offset. A server that gets ABORTED checks that it
	// still holds its lease on the node before it opens a new stream; it never
	// simply retries.
	//
	// End: after a CloseSend the node applies the acks it received and ends
	// the RPC with OK. A lost link or a node restart ends it with UNAVAILABLE.
	// StopVM, ResetVM and DeleteVM do not end it. UNIMPLEMENTED without
	// InfoResponse.command_output.
	CollectOutput(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[OutputAck, OutputEvent], error)
	// ReadCommandOutput reads one stream of a command from the journal, in any
	// state of the VM and also after DeleteVM. It never asks the guest and
	// never waits for new output. It also returns bytes not yet sent to the
	// collector, or not yet synced to disk.
	//
	// data starts at the returned `offset`, which is greater than the request's
	// only when the bytes in between are a gap; data never spans a gap. An
	// offset past the end returns no data at the stream's end.
	//
	// NOT_FOUND: the node has no such output (or no longer, at that offset)
	// and never will have it again for that command: it was never captured
	// here, was collected completely, discarded or erased, its start was
	// abandoned, or the bytes at `offset` were acknowledged and already
	// released. A reader then reads the server's index again: the bytes were
	// stored there in between.
	//
	// UNAVAILABLE: the output can't be read now and may still be there. Either
	// the node could not read the command's journal, or its sandbox's journals,
	// when it started (the next node start tries again, and EraseSandbox ends
	// it), or the journal exists and the node does not know yet whether the
	// command started: a reader tries again later, and must not take it for
	// proof that the output is gone. That state ends: see LOST under
	// "Command output".
	//
	// INVALID_ARGUMENT: a bad id, stream UNSPECIFIED, a negative offset, or
	// limit above 1 MiB.
	ReadCommandOutput(ctx context.Context, in *ReadCommandOutputRequest, opts ...grpc.CallOption) (*ReadCommandOutputResponse, error)
	// ApplyEnvironment puts a set of variables and secret files in force in a
	// READY VM and returns once they are. It replaces the previous set as a
	// whole: what is not in the request is removed.
	//
	// Secrets stay in guest RAM: the guest keeps them in a tmpfs under
	// /run/bbraft/ that is never swapped, so no snapshot contains them; the
	// node never writes them to disk and never logs them, nor quotes a value
	// in an error. They end with the guest's RAM: after StopVM, ResetVM or a
	// crash VM.environment_revision is 0 and the server applies them again. A
	// node restart keeps them.
	//
	//   env: visible to every Exec, StartProcess, login shell and `ssh host
	//     cmd` that starts afterwards; running processes keep what they had.
	//     Precedence, lowest first: the guest's base variables, this env,
	//     the VM's env (CreateVM, StartVM), the call's env. The node keeps the
	//     VM's env on its disk, so a server that uses ApplyEnvironment leaves
	//     that one empty.
	//   files: each becomes a file in the tmpfs, owned by `user`, and a symlink
	//     to it at its path under /home/user; missing parent directories are
	//     created. A path that can't be used is left alone and reported in
	//     `skipped`; the call still succeeds, also when the file system there
	//     is read-only, full or failing (NOT_WRITABLE). Anything at the path
	//     that is not a symlink ApplyEnvironment made belongs to the user: it
	//     is kept and the file is skipped (EXISTS), on later calls too. Files
	//     left out of a later request lose their symlink, unless the user
	//     replaced it. The symlinks leave /home/user, so the file RPCs do not
	//     read through them; PutFile replaces the symlink.
	//   scrub: first removes what may be left of another environment on a disk
	//     that came from a snapshot: everything applied before in this boot,
	//     then under /home/user .git-credentials, .config/gh/hosts.yml and
	//     .ssh/id_*, then scrub_paths. These are removed whoever wrote them,
	//     the symlink and not its target; authorized_keys stays. A missing
	//     path is fine, a directory or a bad path is reported in `skipped`. If
	//     something that should go can't be removed the call fails. A scrub
	//     removes files, not old disk blocks.
	//   git_credentials: whether the guest's git credential helper asks the
	//     server (POST /api/bbraft/sandboxes/self/git-credential over
	//     GuestCalls). Off, it answers nothing. It is no protection by itself:
	//     the server decides about every request.
	//   open_ingress: after everything else succeeded, ends a hold_ingress for
	//     the rest of this boot. Without a hold it changes nothing. A call acts
	//     only on the start it arrived in: one that waited (for another call of
	//     the VM) while the VM stopped or was reset is FAILED_PRECONDITION, does
	//     nothing, and the hold stays. A request that reaches the node only
	//     after a new start counts as meant for that start, so the server keeps
	//     the order of its calls. A call whose caller is gone (deadline or
	//     cancel) at the end of its wait or right before the open is
	//     DEADLINE_EXCEEDED or CANCELLED, and the hold stays.
	//
	// Revisions are chosen by the server, rise per sandbox and are never
	// reused for other content. Compared with the one in force:
	//   higher: applied;
	//   equal: nothing is applied again and the first result returns, but
	//     open_ingress acts. ALREADY_EXISTS when env, files or git_credentials
	//     differ (scrub and scrub_paths are not compared);
	//   lower: a late call; nothing changes, open_ingress included, and the
	//     response carries the revision in force;
	//   0: only opens the ingress. open_ingress must be set and every other
	//     field empty. It does not involve the guest agent.
	// Calls for one VM are serialized. A failed or cancelled call can leave a
	// mix of the old and the new set; the revision in force is then 0 and the
	// server repeats the call or stops the VM.
	//
	// Limits (INVALID_ARGUMENT): 1024 variables with names matching
	// [A-Za-z_][A-Za-z0-9_]* and values without NUL, 128 KiB - 2 bytes per name
	// plus value, 1 MiB for all; 128 files with 2 MiB of contents together,
	// mode at most 0777, no path twice; 256 scrub_paths, which need scrub; a
	// request that breaks the rules for revision 0. NOT_FOUND unknown VM;
	// FAILED_PRECONDITION not READY; UNIMPLEMENTED node without
	// InfoResponse.environment, or a guest agent that predates it (then the VM
	// stays as it was, and the server passes variables with each call).
	//
	// Phase 7: wipe_creator_logins removes what the sandbox's creator left of
	// their own logins, before a sandbox is shared with others. It acts with
	// the rest of the call, so only when the revision is applied (a higher
	// one), after the scrub and before open_ingress, and is not compared on an
	// equal revision. It implies scrub, and then removes, whoever wrote them
	// and without following a symlink: a symlink at one of these paths, or
	// on the way to one below /home/user (.aws, .config, ...), is removed
	// itself, never its target, and nothing below it is then looked at:
	//   - the VM's env that the node keeps (CreateVMRequest.env,
	//     StartVMRequest.env), until a later StartVM sets one again;
	//   - under /home/user, each removed whole: .git-credentials,
	//     .config/git/credentials, .config/gh/hosts.yml, .netrc,
	//     .aws/credentials, the files credentials.db, access_tokens.db and
	//     application_default_credentials.json and the directory
	//     legacy_credentials of .config/gcloud;
	//   - under /home/user, the logins of AI and dev tools in their default
	//     places, each removed whole:
	//       .codex: auth.json, .credentials.json and the directory secrets;
	//       .claude: .credentials.json and the directory backups, which holds
	//       copies of .claude.json;
	//       .config/anthropic: the directory credentials;
	//       .gemini: oauth_creds.json, gemini-credentials.json,
	//       mcp-oauth-tokens.json, mcp-oauth-tokens-v2.json,
	//       a2a-oauth-tokens.json and google_accounts.json;
	//       .local/share/opencode: auth.json, mcp-auth.json, and opencode.db
	//       and opencode-next.db, each with its -wal and -shm (the logins are
	//       rows of these databases; the tool's sessions go with them);
	//       .azure: msal_token_cache and service_principal_entries, each as
	//       .json and .bin, accessTokens.json and azureProfile.json;
	//       .pi/agent/auth.json and .prime/agent/auth.json;
	//   - in .gitconfig, .config/git/config and the configuration of
	//     repositories (below), the rest of each file kept byte for byte:
	//     every [credential] and [credential "<url>"] section; every
	//     [url "<url>"] section whose <url> carries a login (an insteadOf
	//     rewrite with credentials); every http.extraHeader and
	//     http.<url>.extraHeader that is an Authorization header; and, cut
	//     out of the value, the login in remote.<name>.url,
	//     remote.<name>.pushurl and submodule.<name>.url. The login of an
	//     http or https URL is all its user information, because a token can
	//     stand where the user name does; of another scheme it is only a
	//     password (ssh://git@host/ stays);
	//   - every line of .npmrc whose key is _authToken, _auth or _password,
	//     alone or after a registry prefix (//registry.example/:_authToken=),
	//     the other lines kept;
	//   - every entry of the "auths" object of .docker/config.json, the rest
	//     kept; a file that is not one JSON object is removed whole;
	//   - the members primaryApiKey and oauthAccount of the object in
	//     .claude.json, the rest kept; a file that is not one JSON object is
	//     removed whole.
	// The configuration of a repository is its .git/config and
	// .git/config.worktree, and those of its worktrees and submodules
	// (.git/worktrees/<name>, .git/modules/<name>). It is always rewritten for
	// every repository that is a direct child of /home/user, a bare one
	// included, and for one made of /home/user itself. That covers every
	// repository an environment declares: the server allows its directory one
	// path element only (environments.ValidRepositoryDirectory). A child that
	// is a symlink is not followed and stays. .gitmodules, a file of the work
	// tree, is not rewritten. Repositories deeper than that are rewritten on a
	// best-effort basis: a walk that follows no symlink, enters no other mount
	// and is bounded looks for them, nearest first (so it can still reach what
	// a symlinked child points to). A bound that ends it does not fail the call
	// and is only in the guest's log; a configuration it finds and can't
	// rewrite does fail it.
	// A rewritten file keeps its mode and owner. Other files stay, so a login
	// that a variable moved to another place (CODEX_HOME, CLAUDE_CONFIG_DIR,
	// XDG_DATA_HOME, ...) and a key written into a tool's settings stay too. If
	// something on the list exists and can't be removed or rewritten, the
	// call fails, as for the scrub, and the ingress stays held. The server
	// sends it in the first ApplyEnvironment of a start with hold_ingress, so
	// it runs before anyone else can log in. UNIMPLEMENTED without
	// InfoResponse.logins. A guest agent that predates it would ignore the
	// field: when a call carries wipe_creator_logins and the guest applied
	// its revision (a higher one), the node checks
	// ApplyEnvironmentResponse.wiped, and when it is false fails the call
	// with UNIMPLEMENTED; the ingress stays held and the server stops the VM.
	// A call at the revision in force (equal) returns the first result, its
	// wiped included, without this check, as for any repeated call; a lower
	// one returns wiped false. Only the call that applied a revision proves
	// its wipe.
	ApplyEnvironment(ctx context.Context, in *ApplyEnvironmentRequest, opts ...grpc.CallOption) (*ApplyEnvironmentResponse, error)
	// ListProcesses reads the guest's processes now: user-space processes only
	// (no kernel threads), busiest first (cpu_percent, then memory, then pid).
	// Only for a READY VM (FAILED_PRECONDITION); NOT_FOUND unknown VM;
	// INVALID_ARGUMENT limit above 500; UNIMPLEMENTED node without
	// InfoResponse.processes or a guest agent that predates it. The answer
	// comes from the guest: the node bounds its size, not its truth.
	ListProcesses(ctx context.Context, in *ListProcessesRequest, opts ...grpc.CallOption) (*ProcessList, error)
	// SandboxStats samples every READY VM, sorted by sandbox_id. A VM whose
	// guest does not answer within 5 s, or is too old to answer, is left out;
	// it fails neither the call nor the others. An empty answer is OK.
	// UNIMPLEMENTED without InfoResponse.processes.
	SandboxStats(ctx context.Context, in *SandboxStatsRequest, opts ...grpc.CallOption) (*SandboxStatsResponse, error)
	// EraseSandbox removes everything this node holds of a sandbox: what
	// DeleteVM removes, its output journals, and every quarantined copy of its
	// disk that a past failure left behind, and (Phase 5) its memory
	// snapshot. Snapshots taken with SaveSnapshot stay (DeleteSnapshot), and
	// chunk copies in the node's cache are DropChunks's.
	//
	// It fences like DeleteVM, and more: when it returns OK, no CreateVM, Exec,
	// StartProcess or SnapshotVM that started before can still write anything
	// of the sandbox on this node or to the object store, and CollectOutput
	// sends no further event of it. Events already on their way can still
	// arrive, and nothing announces the erase on the stream: the server
	// refuses output of an erased sandbox itself and acknowledges it with
	// `discard`.
	//
	// OK always means that the node looked again after removing;
	// remaining_items counts what it still found, a memory snapshot's file
	// included. Only 0 proves the erase;
	// otherwise the caller retries. Blocks until done. Idempotent: an unknown
	// sandbox_id is scanned for and returns 0. A failed or cancelled call may
	// have removed a part; calling again finishes it. INVALID_ARGUMENT for an
	// empty or malformed sandbox_id; any other error means nothing is proven.
	EraseSandbox(ctx context.Context, in *EraseSandboxRequest, opts ...grpc.CallOption) (*EraseSandboxResponse, error)
	// DropChunks removes chunks the server deleted from the object store from
	// the node's chunk cache, and records that this was done up to `epoch`.
	// Disks and running VMs are not touched; a VM that still needs a dropped
	// chunk reads the store again. When it returns, the listed copies are gone
	// and a transfer that started before cannot bring them back.
	//
	// Epochs are numbered 1, 2, 3, ... by the server, one per call it has to
	// make, never reused. A node reports the last one it completed in
	// InfoResponse.cache_epoch; 0 on a new data directory. It persists.
	//   epoch == cache_epoch + 1: the hashes are dropped;
	//   all, epoch > cache_epoch: the whole cache is dropped;
	//   epoch <= cache_epoch: done before, nothing happens;
	//   epoch > cache_epoch + 1 without all: the node missed an epoch. It
	//     drops nothing and its epoch stays.
	// The response carries the node's cache_epoch afterwards. If it is below
	// the request's, the caller sends `all`. A round with more hashes than
	// fit in one call uses several epochs, or `all`. A server that finds a
	// cache_epoch above its own last one (a restored database) continues above
	// it, else the node would take new epochs for old ones.
	//
	// INVALID_ARGUMENT: epoch 0, a hash that is not 32 bytes, more than 65536
	// hashes, hashes together with all. A node without an object store has no
	// cache and only records the epoch.
	DropChunks(ctx context.Context, in *DropChunksRequest, opts ...grpc.CallOption) (*DropChunksResponse, error)
	// SuspendVM stops a READY VM and keeps its RAM on this node, encrypted
	// with the key sealed in memory, as memory snapshot memory.memory_id. State afterwards:
	// STOPPED, as after StopVM, with VM.memory set. Before the save the guest
	// agent freezes every command and service of the user, syncs and freezes
	// the file systems, so the kept disk is as good as after StopVM, and the
	// node waits (at most 30 s) until the guest has given its free pages back.
	//
	// When the RAM can't be kept the VM is stopped as by StopVM, with
	// grace_seconds, and VM.memory_refused says why (one of "failed",
	// "hydrating", "nested_kvm", "no_space", "no_key", "guest",
	// "save_failed"; see VM.memory_refused): the caller asked for a stop and
	// gets one.
	//
	// Idempotent by memory_id: a SuspendVM of a STOPPED VM returns it at once,
	// whatever the request says; VM.memory tells whether this memory_id's RAM
	// was kept. A concurrent SuspendVM or StopVM waits for the same stop. A
	// BOOTING VM is FAILED_PRECONDITION, as for StopVM; a FAILED VM is stopped
	// as by StopVM (refused "failed"). The suspend belongs to the node once it
	// began: a caller that gives up finds the VM STOPPED, with or without
	// memory. Draining detached output takes at most 10 s as in StopVM, and the
	// save takes about 1 s per GiB of RAM the guest has used; callers set the
	// deadline accordingly.
	//
	// Command output: see "Memory snapshots" above. Unlike StopVM, captured
	// detached commands have NOT ended when SuspendVM returns with VM.memory.
	//
	// INVALID_ARGUMENT: no memory, a memory_id that is not 1 to 64 characters
	// of [A-Za-z0-9_-], an empty key_id, a sealed_key that is empty or longer
	// than 256 bytes (the error never quotes it). NOT_FOUND unknown VM.
	// UNIMPLEMENTED without InfoResponse.memory_snapshots.
	SuspendVM(ctx context.Context, in *SuspendVMRequest, opts ...grpc.CallOption) (*VM, error)
	// DropMemory erases a STOPPED VM's memory snapshot: when it returns OK the
	// file is gone from the node's disk, and a later StartVM boots the disk.
	// Its suspended journals end LOST (truncated) and its detached processes
	// report LOST. An empty memory_id erases whatever snapshot the VM holds; a
	// memory_id the VM does not hold changes nothing. A SuspendVM or StartVM of
	// the VM in flight is waited for first.
	//
	// Idempotent: an unknown sandbox_id or memory_id is OK, with dropped false.
	// INVALID_ARGUMENT for an empty or malformed sandbox_id or a malformed
	// memory_id. UNIMPLEMENTED without InfoResponse.memory_snapshots.
	DropMemory(ctx context.Context, in *DropMemoryRequest, opts ...grpc.CallOption) (*DropMemoryResponse, error)
	// AssignVM gives a pool VM (VM.pool) its hostname and ends its pool state.
	// The guest agent sets the hostname before the call returns. The SSH
	// ingress stays held until ApplyEnvironment opens it; nothing else changes.
	//
	// Once only: an AssignVM of an assigned VM with the same hostname returns
	// it (idempotent); another hostname is FAILED_PRECONDITION, and so is a VM
	// that was not created with pool. Only for a READY VM
	// (FAILED_PRECONDITION). INVALID_ARGUMENT an empty or bad hostname (as
	// CreateVMRequest.hostname); NOT_FOUND unknown VM; UNIMPLEMENTED without
	// InfoResponse.assign, or when the VM's guest agent predates it (the VM
	// then stays a pool VM).
	AssignVM(ctx context.Context, in *AssignVMRequest, opts ...grpc.CallOption) (*VM, error)
	// OpenInspector boots an inspector for one manifest and returns once its
	// guest agent answers, or fails. It blocks for the whole boot (about 2 s);
	// the caller sets the deadline. Idempotent on inspector_id: an existing
	// inspector for the same manifest_key is returned (a boot in flight is
	// waited for) and its idle time starts again; the same inspector_id with
	// another manifest_key is ALREADY_EXISTS.
	//
	// If the caller gives up, the boot may go on or stop; a booted inspector
	// that is never used goes away after its idle time. CloseInspector fences
	// boots as DeleteVM does: an OpenInspector in flight for that id fails
	// with ABORTED and leaves nothing behind.
	//
	// INVALID_ARGUMENT: a bad inspector_id, a bad manifest_key, an image that
	// is not the manifest's, idle_seconds above 1800, a bad prefetch_chunks
	// (as CreateVMRequest.prefetch_chunks). NOT_FOUND: the manifest does not
	// exist. FAILED_PRECONDITION: the manifest's image is not on this node.
	// RESOURCE_EXHAUSTED: the node already holds inspectors_max inspectors,
	// or has no room for one more. UNIMPLEMENTED without
	// InfoResponse.inspector.
	OpenInspector(ctx context.Context, in *OpenInspectorRequest, opts ...grpc.CallOption) (*Inspector, error)
	// CloseInspector deletes an inspector and ends its calls in flight
	// (UNAVAILABLE). Idempotent: an unknown or expired inspector_id is OK.
	// INVALID_ARGUMENT for a bad inspector_id; UNIMPLEMENTED without
	// InfoResponse.inspector.
	CloseInspector(ctx context.Context, in *CloseInspectorRequest, opts ...grpc.CallOption) (*CloseInspectorResponse, error)
	// InspectTree walks the whole snapshot disk and streams its user data
	// (see "User data"): one `entry` per regular file or symlink that is not
	// base, then exactly one `summary`, the last message. The walk is depth
	// first and takes the names of each directory in byte order; it never
	// follows a symlink. Base entries, directories and every other kind of
	// entry are not sent; the summary counts what was left out.
	//
	// When more user data follows max_entries entries, the walk stops there
	// and the summary says truncated; only the caller's deadline bounds the
	// time. A directory the
	// guest can't read is skipped and counted in summary.unreadable. NOT_FOUND
	// (UNKNOWN_INSPECTOR) for an unknown inspector; INVALID_ARGUMENT for
	// max_entries above 1,000,000; UNIMPLEMENTED without
	// InfoResponse.inspector.
	InspectTree(ctx context.Context, in *InspectTreeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[InspectTreeResponse], error)
	// InspectRead streams one regular file or one directory of the snapshot:
	// first one `header`, then `data` chunks of at most 1 MiB in order.
	//
	// A regular file that is user data: header.info describes it (type
	// REGULAR, size the whole file), then its bytes from offset, at most
	// length of them (0: to the end). An offset above the size is
	// OUT_OF_RANGE before any message; an offset equal to it sends the header
	// and no data.
	//
	// A directory ("/" included): header.info has type DIRECTORY, and the
	// data is one tar archive (PAX) of the user data under it, in the walk
	// order of InspectTree: a regular file entry per user-data file, a
	// symlink entry per user-data symlink (its target as it is, never
	// followed), and before them an entry for each directory on their way,
	// so that a directory holding no user data does not appear. Names are
	// relative to the requested directory, without a leading "/" or "..";
	// modes and modification times are the disk's, uid and gid are numeric,
	// without user or group names. The header counts what the archive holds
	// (file_count, total_bytes) and the base files left out (skipped_base),
	// so the guest walks the directory before it sends anything. A directory
	// without user data is an archive without entries. offset and length must
	// be 0 for a directory (INVALID_ARGUMENT).
	//
	// FAILED_PRECONDITION (IS_SYMLINK): the path, or any directory on its
	// way, is a symlink; this is checked first. FAILED_PRECONDITION
	// (BASE_IMAGE_FILE): a regular file that is base. NOT_FOUND
	// (NO_SUCH_PATH): no such path on the disk; (UNKNOWN_INSPECTOR) for an
	// unknown inspector. INVALID_ARGUMENT: a bad path, or an entry that is
	// neither a regular file nor a directory (device, fifo, socket).
	// UNIMPLEMENTED without InfoResponse.inspector.
	InspectRead(ctx context.Context, in *InspectReadRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[InspectReadResponse], error)
	// SearchFiles lists every file, directory and symlink under path (not
	// path itself) whose name, the last element, matches the glob pattern
	// (Go path.Match: *, ?, [...] and \ escapes; "*.py"). At most 10,000
	// paths, then truncated. INVALID_ARGUMENT: a bad path, a path that is not
	// a directory, an empty or bad pattern, a pattern over 1024 bytes.
	SearchFiles(ctx context.Context, in *SearchFilesRequest, opts ...grpc.CallOption) (*SearchFilesResponse, error)
	// FindInFiles lists every line that contains pattern, in each regular
	// file under path (or in path, if it is a regular file). pattern is plain
	// text, matched byte for byte; with regex it is a regular expression in
	// Go's RE2 syntax (POSIX extended features without backreferences or
	// lookaround; matching takes linear time). Lines end at "\n"; a "\r"
	// before it is not part of the line. Files over 5 MiB, binary files (a NUL
	// byte in their first 8 KiB), symlinks and other entries are skipped
	// without an error. One match per matching line, numbered from 1, its
	// content cut to its first 500 characters (Unicode code points; invalid
	// UTF-8 becomes U+FFFD). At most 1,000 matches, then truncated.
	// INVALID_ARGUMENT: a bad path, an empty pattern, a pattern over 1024
	// bytes, a regex that does not compile.
	FindInFiles(ctx context.Context, in *FindInFilesRequest, opts ...grpc.CallOption) (*FindInFilesResponse, error)
	// ReplaceInFiles replaces every occurrence of pattern by new_value, byte
	// for byte, in each listed regular file; the rest of the file does not
	// change. Each path gets one result, in request order; a path that fails
	// does not stop the others. A file with a replacement is written to a new
	// file in the same directory and renamed over the old one, with its mode
	// and owner: it gets a new inode, so hard links to it keep the old
	// contents. A file without an occurrence is not written.
	//
	// Per path, ReplaceResult.error is one of: "invalid_path" (breaks the
	// path rules), "not_found", "is_symlink", "not_a_file" (a directory or
	// other entry), "too_large" (over 5 MiB, or over 64 MiB after the
	// replace), "failed" (read or write failed; the file is unchanged).
	// INVALID_ARGUMENT for the call: no path or more than 100, an empty
	// pattern, pattern or new_value over 64 KiB. NOT_FOUND unknown VM;
	// FAILED_PRECONDITION VM not READY; UNIMPLEMENTED as above.
	ReplaceInFiles(ctx context.Context, in *ReplaceInFilesRequest, opts ...grpc.CallOption) (*ReplaceInFilesResponse, error)
	// RemoveSSHKeys removes from the guest user's ~/.ssh/authorized_keys
	// every line whose key has one of these fingerprints, whatever its
	// options and comment; other lines stay as they are. The file is
	// rewritten as `user` (a new file renamed over it, mode 0600) only when a
	// line goes. Idempotent: a fingerprint that is not there, or no file,
	// changes nothing. It does not end SSH sessions already open. Only for a
	// READY VM (FAILED_PRECONDITION); the server removes keys of a stopped VM
	// at its next start. INVALID_ARGUMENT: a fingerprint not in the form
	// "SHA256:" and 43 characters of unpadded standard base64 (as ssh-keygen
	// -l prints it), more than 1024 of them, or a ~/.ssh or authorized_keys
	// that is a symlink: keys are not removed through one, and nothing
	// changes. An empty list changes nothing.
	// NOT_FOUND unknown VM; UNIMPLEMENTED without InfoResponse.logins or a
	// guest agent that predates it.
	RemoveSSHKeys(ctx context.Context, in *RemoveSSHKeysRequest, opts ...grpc.CallOption) (*RemoveSSHKeysResponse, error)
	// SetSSHIngress closes (open false) or opens again (open true) the VM's SSH
	// ingress, the forward of SSHAccess's host and port to the VM's port 22,
	// and returns the VM. The setting belongs to the VM on this node and is
	// kept across StopVM, StartVM, ResetVM, SuspendVM and node restarts until
	// a SetSSHIngress opens it (VM.ssh_ingress_closed). It is apart from the
	// hold of a start (hold_ingress, VM.ingress_held): ApplyEnvironment with
	// open_ingress ends the hold and leaves a closed ingress closed, and an
	// open here does not end a hold. SSH from outside reaches the VM only when
	// its ingress is neither held nor closed.
	//
	// While closed, a new connection to the forwarded port is refused (a TCP
	// reset), and so is every packet of a connection made through it before,
	// from either side: an SSH session that was open ends at the next packet
	// it sends or receives. A connection that sends nothing while closed is
	// refused when it next sends, after an open too: it never reaches the VM
	// again. Every other way in (OpenPort, PublishPort, Exec, AddSSHKey) is
	// unchanged.
	//
	// READY, STOPPED and FAILED VMs take the call; BOOTING and STOPPING are
	// FAILED_PRECONDITION (the caller repeats once the boot or stop ended).
	// NOT_FOUND for an unknown VM and one being deleted. Repeating a call is
	// harmless and redoes its part. When the call returns OK the state is in
	// force; after any other result take it as unknown and repeat. DeleteVM
	// ends the setting with the VM: a later CreateVM of the same sandbox_id,
	// on this node or another, starts open. A node without a network (tests)
	// records and reports the state and has nothing to close.
	// UNIMPLEMENTED without InfoResponse.ssh_ingress.
	SetSSHIngress(ctx context.Context, in *SetSSHIngressRequest, opts ...grpc.CallOption) (*VM, error)
}

type nodeClient struct {
	cc grpc.ClientConnInterface
}

func NewNodeClient(cc grpc.ClientConnInterface) NodeClient {
	return &nodeClient{cc}
}

func (c *nodeClient) Info(ctx context.Context, in *InfoRequest, opts ...grpc.CallOption) (*InfoResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(InfoResponse)
	err := c.cc.Invoke(ctx, Node_Info_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) CreateVM(ctx context.Context, in *CreateVMRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_CreateVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) GetVM(ctx context.Context, in *GetVMRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_GetVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ListVMs(ctx context.Context, in *ListVMsRequest, opts ...grpc.CallOption) (*ListVMsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListVMsResponse)
	err := c.cc.Invoke(ctx, Node_ListVMs_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) DeleteVM(ctx context.Context, in *DeleteVMRequest, opts ...grpc.CallOption) (*DeleteVMResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DeleteVMResponse)
	err := c.cc.Invoke(ctx, Node_DeleteVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) Exec(ctx context.Context, in *ExecRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ExecEvent], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[0], Node_Exec_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[ExecRequest, ExecEvent]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_ExecClient = grpc.ServerStreamingClient[ExecEvent]

func (c *nodeClient) PutFile(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[PutFileRequest, PutFileResponse], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[1], Node_PutFile_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[PutFileRequest, PutFileResponse]{ClientStream: stream}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_PutFileClient = grpc.ClientStreamingClient[PutFileRequest, PutFileResponse]

func (c *nodeClient) SaveSnapshot(ctx context.Context, in *SaveSnapshotRequest, opts ...grpc.CallOption) (*Snapshot, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Snapshot)
	err := c.cc.Invoke(ctx, Node_SaveSnapshot_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) DeleteSnapshot(ctx context.Context, in *DeleteSnapshotRequest, opts ...grpc.CallOption) (*DeleteSnapshotResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DeleteSnapshotResponse)
	err := c.cc.Invoke(ctx, Node_DeleteSnapshot_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) StopVM(ctx context.Context, in *StopVMRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_StopVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) StartVM(ctx context.Context, in *StartVMRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_StartVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) StartProcess(ctx context.Context, in *StartProcessRequest, opts ...grpc.CallOption) (*Process, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Process)
	err := c.cc.Invoke(ctx, Node_StartProcess_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) GetProcess(ctx context.Context, in *GetProcessRequest, opts ...grpc.CallOption) (*ProcessOutput, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ProcessOutput)
	err := c.cc.Invoke(ctx, Node_GetProcess_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) AttachProcess(ctx context.Context, in *AttachProcessRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ProcessEvent], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[2], Node_AttachProcess_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[AttachProcessRequest, ProcessEvent]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_AttachProcessClient = grpc.ServerStreamingClient[ProcessEvent]

func (c *nodeClient) KillProcess(ctx context.Context, in *KillProcessRequest, opts ...grpc.CallOption) (*KillProcessResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(KillProcessResponse)
	err := c.cc.Invoke(ctx, Node_KillProcess_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ReadFile(ctx context.Context, in *ReadFileRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ReadFileResponse], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[3], Node_ReadFile_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[ReadFileRequest, ReadFileResponse]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_ReadFileClient = grpc.ServerStreamingClient[ReadFileResponse]

func (c *nodeClient) StatFile(ctx context.Context, in *StatFileRequest, opts ...grpc.CallOption) (*FileInfo, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(FileInfo)
	err := c.cc.Invoke(ctx, Node_StatFile_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ListFiles(ctx context.Context, in *ListFilesRequest, opts ...grpc.CallOption) (*ListFilesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListFilesResponse)
	err := c.cc.Invoke(ctx, Node_ListFiles_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) DeleteFile(ctx context.Context, in *DeleteFileRequest, opts ...grpc.CallOption) (*DeleteFileResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DeleteFileResponse)
	err := c.cc.Invoke(ctx, Node_DeleteFile_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) MakeDir(ctx context.Context, in *MakeDirRequest, opts ...grpc.CallOption) (*FileInfo, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(FileInfo)
	err := c.cc.Invoke(ctx, Node_MakeDir_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) MoveFile(ctx context.Context, in *MoveFileRequest, opts ...grpc.CallOption) (*MoveFileResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(MoveFileResponse)
	err := c.cc.Invoke(ctx, Node_MoveFile_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ChmodFile(ctx context.Context, in *ChmodFileRequest, opts ...grpc.CallOption) (*FileInfo, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(FileInfo)
	err := c.cc.Invoke(ctx, Node_ChmodFile_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) AddSSHKey(ctx context.Context, in *AddSSHKeyRequest, opts ...grpc.CallOption) (*SSHAccess, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SSHAccess)
	err := c.cc.Invoke(ctx, Node_AddSSHKey_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) SnapshotVM(ctx context.Context, in *SnapshotVMRequest, opts ...grpc.CallOption) (*Generation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Generation)
	err := c.cc.Invoke(ctx, Node_SnapshotVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ResetVM(ctx context.Context, in *ResetVMRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_ResetVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) OpenPort(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[PortFrame, PortFrame], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[4], Node_OpenPort_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[PortFrame, PortFrame]{ClientStream: stream}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_OpenPortClient = grpc.BidiStreamingClient[PortFrame, PortFrame]

func (c *nodeClient) GuestCalls(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[GuestCallResult, GuestCall], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[5], Node_GuestCalls_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[GuestCallResult, GuestCall]{ClientStream: stream}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_GuestCallsClient = grpc.BidiStreamingClient[GuestCallResult, GuestCall]

func (c *nodeClient) PublishPort(ctx context.Context, in *PublishPortRequest, opts ...grpc.CallOption) (*PublishedPort, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(PublishedPort)
	err := c.cc.Invoke(ctx, Node_PublishPort_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) UnpublishPort(ctx context.Context, in *UnpublishPortRequest, opts ...grpc.CallOption) (*UnpublishPortResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(UnpublishPortResponse)
	err := c.cc.Invoke(ctx, Node_UnpublishPort_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) EnsureDesktop(ctx context.Context, in *EnsureDesktopRequest, opts ...grpc.CallOption) (*Desktop, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Desktop)
	err := c.cc.Invoke(ctx, Node_EnsureDesktop_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) CollectOutput(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[OutputAck, OutputEvent], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[6], Node_CollectOutput_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[OutputAck, OutputEvent]{ClientStream: stream}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_CollectOutputClient = grpc.BidiStreamingClient[OutputAck, OutputEvent]

func (c *nodeClient) ReadCommandOutput(ctx context.Context, in *ReadCommandOutputRequest, opts ...grpc.CallOption) (*ReadCommandOutputResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ReadCommandOutputResponse)
	err := c.cc.Invoke(ctx, Node_ReadCommandOutput_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ApplyEnvironment(ctx context.Context, in *ApplyEnvironmentRequest, opts ...grpc.CallOption) (*ApplyEnvironmentResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ApplyEnvironmentResponse)
	err := c.cc.Invoke(ctx, Node_ApplyEnvironment_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ListProcesses(ctx context.Context, in *ListProcessesRequest, opts ...grpc.CallOption) (*ProcessList, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ProcessList)
	err := c.cc.Invoke(ctx, Node_ListProcesses_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) SandboxStats(ctx context.Context, in *SandboxStatsRequest, opts ...grpc.CallOption) (*SandboxStatsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SandboxStatsResponse)
	err := c.cc.Invoke(ctx, Node_SandboxStats_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) EraseSandbox(ctx context.Context, in *EraseSandboxRequest, opts ...grpc.CallOption) (*EraseSandboxResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(EraseSandboxResponse)
	err := c.cc.Invoke(ctx, Node_EraseSandbox_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) DropChunks(ctx context.Context, in *DropChunksRequest, opts ...grpc.CallOption) (*DropChunksResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DropChunksResponse)
	err := c.cc.Invoke(ctx, Node_DropChunks_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) SuspendVM(ctx context.Context, in *SuspendVMRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_SuspendVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) DropMemory(ctx context.Context, in *DropMemoryRequest, opts ...grpc.CallOption) (*DropMemoryResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DropMemoryResponse)
	err := c.cc.Invoke(ctx, Node_DropMemory_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) AssignVM(ctx context.Context, in *AssignVMRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_AssignVM_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) OpenInspector(ctx context.Context, in *OpenInspectorRequest, opts ...grpc.CallOption) (*Inspector, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Inspector)
	err := c.cc.Invoke(ctx, Node_OpenInspector_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) CloseInspector(ctx context.Context, in *CloseInspectorRequest, opts ...grpc.CallOption) (*CloseInspectorResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CloseInspectorResponse)
	err := c.cc.Invoke(ctx, Node_CloseInspector_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) InspectTree(ctx context.Context, in *InspectTreeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[InspectTreeResponse], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[7], Node_InspectTree_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[InspectTreeRequest, InspectTreeResponse]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_InspectTreeClient = grpc.ServerStreamingClient[InspectTreeResponse]

func (c *nodeClient) InspectRead(ctx context.Context, in *InspectReadRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[InspectReadResponse], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Node_ServiceDesc.Streams[8], Node_InspectRead_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[InspectReadRequest, InspectReadResponse]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_InspectReadClient = grpc.ServerStreamingClient[InspectReadResponse]

func (c *nodeClient) SearchFiles(ctx context.Context, in *SearchFilesRequest, opts ...grpc.CallOption) (*SearchFilesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SearchFilesResponse)
	err := c.cc.Invoke(ctx, Node_SearchFiles_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) FindInFiles(ctx context.Context, in *FindInFilesRequest, opts ...grpc.CallOption) (*FindInFilesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(FindInFilesResponse)
	err := c.cc.Invoke(ctx, Node_FindInFiles_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) ReplaceInFiles(ctx context.Context, in *ReplaceInFilesRequest, opts ...grpc.CallOption) (*ReplaceInFilesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ReplaceInFilesResponse)
	err := c.cc.Invoke(ctx, Node_ReplaceInFiles_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) RemoveSSHKeys(ctx context.Context, in *RemoveSSHKeysRequest, opts ...grpc.CallOption) (*RemoveSSHKeysResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(RemoveSSHKeysResponse)
	err := c.cc.Invoke(ctx, Node_RemoveSSHKeys_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeClient) SetSSHIngress(ctx context.Context, in *SetSSHIngressRequest, opts ...grpc.CallOption) (*VM, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(VM)
	err := c.cc.Invoke(ctx, Node_SetSSHIngress_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// NodeServer is the server API for Node service.
// All implementations must embed UnimplementedNodeServer
// for forward compatibility.
type NodeServer interface {
	// Info describes the node and what it holds locally.
	Info(context.Context, *InfoRequest) (*InfoResponse, error)
	// CreateVM boots a sandbox VM and returns once its guest agent answers
	// (state READY), or fails. It blocks for the whole boot; the caller sets the
	// deadline. Idempotent on sandbox_id: a call for a VM that already exists
	// waits for it and returns it, whatever the other fields say.
	//
	// If the caller gives up (cancel, deadline, lost link), the boot may go on
	// or stop: afterwards the VM is either visible through GetVM/ListVMs or
	// gone. The caller resolves that with GetVM, a new CreateVM or DeleteVM.
	CreateVM(context.Context, *CreateVMRequest) (*VM, error)
	// GetVM returns NOT_FOUND for an unknown sandbox_id.
	GetVM(context.Context, *GetVMRequest) (*VM, error)
	// ListVMs returns every VM the node has, for reconciliation after restarts.
	ListVMs(context.Context, *ListVMsRequest) (*ListVMsResponse, error)
	// DeleteVM kills the VM and removes its disk. Idempotent: an unknown
	// sandbox_id is OK. Snapshots taken from the VM stay.
	//
	// It fences boots: when DeleteVM returns OK, no CreateVM for that
	// sandbox_id that started before it can still create the VM. Such a boot is
	// aborted (its CreateVM fails, code ABORTED) and waited for, and nothing of
	// it stays on disk. Only a CreateVM that starts after DeleteVM returned can
	// create the VM again.
	//
	// Phase 4: DeleteVM keeps the VM's output journals (see "Command output"):
	// it also serves evictions, after which the history must stay readable.
	// EraseSandbox removes them.
	//
	// Phase 5: DeleteVM erases the VM's memory snapshot with its disk.
	DeleteVM(context.Context, *DeleteVMRequest) (*DeleteVMResponse, error)
	// Exec runs `bash -lc <command>` in the guest as the unprivileged user
	// `user` (HOME=/home/user) and streams its output. The stream is exactly:
	// one `started`, any number of `stdout`/`stderr` chunks in write order, then
	// one `exit`. Cancelling the RPC kills the command's whole process group.
	//
	// Phase 4: with ExecRequest.capture the node also keeps the output in a
	// journal; see "Command output" below.
	Exec(*ExecRequest, grpc.ServerStreamingServer[ExecEvent]) error
	// PutFile writes one file in the guest. The first message is the header,
	// the rest are data chunks (any size up to 1 MiB each). Parent directories
	// are created (owned by `user`); an existing file is replaced atomically
	// once all data arrived. Paths resolve as in the v1 API: relative to
	// /home/user, and must end up under /home/user or /tmp (else
	// INVALID_ARGUMENT).
	PutFile(grpc.ClientStreamingServer[PutFileRequest, PutFileResponse]) error
	// SaveSnapshot captures the VM's disk under snapshot_id while the VM keeps
	// running (file systems frozen for the copy). CreateVM with from_snapshot
	// then starts a new VM with that disk. A STOPPED VM's kept disk can be
	// saved too (Phase 1); any other state is FAILED_PRECONDITION.
	//
	// UNAVAILABLE for a READY VM while the node still waits for its guest to
	// thaw after an earlier SaveSnapshot or SnapshotVM that failed: nothing was
	// saved, the VM stays READY, and the caller retries later.
	SaveSnapshot(context.Context, *SaveSnapshotRequest) (*Snapshot, error)
	// DeleteSnapshot is idempotent: an unknown snapshot_id is OK. VMs created
	// from it keep working.
	DeleteSnapshot(context.Context, *DeleteSnapshotRequest) (*DeleteSnapshotResponse, error)
	// StopVM shuts the VM down and keeps its disk. The guest gets up to
	// grace_seconds to sync and power off (ACPI/agent), then QEMU is killed;
	// either way the disk is flushed and kept. Every process in the guest ends;
	// detached processes keep their logs on the disk and report LOST after the
	// next start. Returns the VM in state STOPPED.
	//
	// Idempotent: a STOPPED VM returns OK at once; a concurrent StopVM waits
	// for the same stop. A FAILED VM stops too (QEMU killed if still running).
	// A VM that is BOOTING (CreateVM or StartVM in flight) is
	// FAILED_PRECONDITION: the caller retries after the boot ends.
	//
	// Phase 4: before the shutdown starts, the node takes the output of every
	// captured detached process up to its current end, for at most 10 s in
	// total. That time is not part of grace_seconds; callers add it to their
	// deadline. When StopVM returns, every captured command of the VM has
	// ended in its journal (see "Command output").
	StopVM(context.Context, *StopVMRequest) (*VM, error)
	// StartVM boots a STOPPED VM from its kept disk and returns once its guest
	// agent answers (READY), with CreateVM's blocking, cancellation and
	// DeleteVM-fencing rules. resources may change vCPUs and memory, and may
	// grow the disk (the guest grows its filesystem at boot); a smaller disk is
	// INVALID_ARGUMENT. env and hostname replace the VM's previous values.
	// Capacity is checked like CreateVM (RESOURCE_EXHAUSTED).
	//
	// Idempotent: a READY VM returns at once; a BOOTING one is waited for.
	// STOPPING is waited for and then started. A FAILED VM is
	// FAILED_PRECONDITION (StopVM it first). NOT_FOUND for an unknown VM.
	//
	// Phase 5: with memory, StartVM resumes the VM from its memory snapshot
	// (see "Memory snapshots") when the VM holds one with memory.memory_id that
	// the sealed key opens (sealed to the node's current key pair for this
	// sandbox_id and memory_id), taken with the same vCPUs, memory and disk
	// size, by the same QEMU, CPU model and machine type, over the disk as it
	// is. The
	// snapshot is tried once. Any refusal or failure erases it and boots the
	// disk instead, in the same call; VM.restored_from then says DISK and
	// VM.memory_refused why. A memory resume skips the boot: the guest keeps
	// its processes, its environment (VM.environment_revision as before the
	// suspend), its SSH host key and its clock until the agent sets it, which
	// happens with randomness, the network address and the hostname before
	// READY and before any command of the user runs again. hold_ingress
	// applies as for a disk boot. Without memory, a VM that holds a snapshot
	// boots the disk and the snapshot is erased. A malformed memory is
	// INVALID_ARGUMENT, as for SuspendVM; nothing is erased then.
	StartVM(context.Context, *StartVMRequest) (*VM, error)
	// StartProcess starts a detached process and returns once it runs (state
	// RUNNING, pid set) or already ended. Idempotent on process_id: an existing
	// process_id returns that process, whatever the other fields say.
	// INVALID_ARGUMENT for process_id 0 or a bad cwd.
	StartProcess(context.Context, *StartProcessRequest) (*Process, error)
	// GetProcess returns the process and a window of its output (see
	// GetProcessRequest). NOT_FOUND for an unknown process_id.
	GetProcess(context.Context, *GetProcessRequest) (*ProcessOutput, error)
	// AttachProcess streams a process's output from the given offsets: one
	// `attached`, then `stdout`/`stderr` chunks in write order per stream (no
	// gaps, no repeats), then, once the process has ended and all of its output
	// was sent, one `exit`, and the stream closes. A process that already
	// ended sends its remaining output and `exit` at once. Cancelling the RPC
	// only stops the stream. Offsets past the end of a log start at its end.
	AttachProcess(*AttachProcessRequest, grpc.ServerStreamingServer[ProcessEvent]) error
	// KillProcess sends SIGTERM to the process group, then SIGKILL to whatever
	// is left after grace_seconds, and returns once the process ended.
	// Idempotent: an ended process returns with signaled=false.
	KillProcess(context.Context, *KillProcessRequest) (*KillProcessResponse, error)
	// ReadFile streams one regular file: first `info`, then `data` chunks of at
	// most 1 MiB in order. A file larger than max_bytes (when non-zero) is
	// OUT_OF_RANGE before any data is sent.
	ReadFile(*ReadFileRequest, grpc.ServerStreamingServer[ReadFileResponse]) error
	// StatFile describes one path (see FileInfo for symlinks).
	StatFile(context.Context, *StatFileRequest) (*FileInfo, error)
	// ListFiles lists a directory's direct entries, sorted by name, at most
	// limit of them (truncated set when more exist).
	ListFiles(context.Context, *ListFilesRequest) (*ListFilesResponse, error)
	// DeleteFile removes a file, a symlink (not its target) or an empty
	// directory; with recursive, a directory and everything in it.
	DeleteFile(context.Context, *DeleteFileRequest) (*DeleteFileResponse, error)
	// MakeDir creates a directory and its missing parents (owned by `user`).
	// An existing directory is OK and keeps its mode; an existing non-directory
	// is ALREADY_EXISTS.
	MakeDir(context.Context, *MakeDirRequest) (*FileInfo, error)
	// MoveFile renames source to destination, creating destination's missing
	// parents. An existing destination is ALREADY_EXISTS unless overwrite,
	// which replaces a file or an empty directory.
	MoveFile(context.Context, *MoveFileRequest) (*MoveFileResponse, error)
	// ChmodFile sets permission bits (at most 0o7777, else INVALID_ARGUMENT).
	ChmodFile(context.Context, *ChmodFileRequest) (*FileInfo, error)
	// AddSSHKey adds one OpenSSH public key to the guest user's
	// authorized_keys (an identical key is not added twice) and returns how to
	// reach the guest's sshd from outside the node: host and port are either
	// the VM's own reachable address and 22, or a node address and a port the
	// node forwards to the VM's port 22. INVALID_ARGUMENT for a key that is not
	// one valid public key line (no options, no newlines). UNAVAILABLE while the
	// guest's host key does not exist yet.
	//
	// With deny_port_forwarding every line of the key refuses port forwarding
	// afterwards, one that was there before too, and
	// SSHAccess.port_forwarding_denied is true. A node or guest agent that
	// predates the field ignores it and leaves the answer false: the key is in,
	// and may forward. Without deny_port_forwarding a refusal that an earlier
	// call put on the key's line is taken off, and one that the user wrote
	// stays. Neither ends a session that is open.
	AddSSHKey(context.Context, *AddSSHKeyRequest) (*SSHAccess, error)
	// SnapshotVM writes the VM's disk as it is now to the object store as one
	// manifest, under manifests/<chain_id>/<generation>.json.zst, uploading only
	// chunks the store does not hold yet. A READY VM keeps running (its file
	// systems are frozen for a moment); a STOPPED VM's kept disk is read
	// offline. Any other state is FAILED_PRECONDITION.
	//
	// Blocks until the manifest is written; the caller sets the deadline. A
	// failed or cancelled call loses nothing: the next SnapshotVM includes every
	// change since the last one that succeeded. Calls for one VM are
	// serialized. ALREADY_EXISTS when that manifest key already exists (the
	// server picks a new generation); INVALID_ARGUMENT for an empty chain_id or
	// a bad key part. Idempotence is the server's: it never reuses a
	// (chain_id, generation).
	//
	// UNAVAILABLE for a READY VM while the node still waits for its guest to
	// thaw after an earlier SaveSnapshot or SnapshotVM that failed: nothing was
	// written, the VM stays READY, and the caller retries later. A call with
	// freeze false is not refused for this.
	SnapshotVM(context.Context, *SnapshotVMRequest) (*Generation, error)
	// ResetVM power-cycles a READY or FAILED VM whose QEMU process is still
	// running (hardware reset, the disk untouched) and returns once its guest
	// agent answers again (READY), with CreateVM's blocking rules. Detached
	// processes report LOST afterwards. FAILED_PRECONDITION for BOOTING,
	// STOPPING, STOPPED, or a FAILED VM without a QEMU process; NOT_FOUND for
	// an unknown VM.
	//
	// Phase 4: the reset empties guest RAM, so the VM's environment is gone
	// (VM.environment_revision is 0) until the server calls ApplyEnvironment
	// again. VM.ingress_held does not change.
	ResetVM(context.Context, *ResetVMRequest) (*VM, error)
	// OpenPort relays ONE TCP connection to a port of a READY VM. Frames:
	//
	//   client → node: exactly one `open` first (anything else first, or a
	//     second `open`, or any `opened`, is INVALID_ARGUMENT), then any
	//     number of `data` frames, then optionally one `close_write`
	//     (equivalent to CloseSend) that half-closes the connection toward
	//     the target. After `close_write` the client sends nothing more
	//     (INVALID_ARGUMENT otherwise).
	//   node → client: exactly one `opened` once the target accepted the
	//     connection, before any `data`; then `data` frames in the order the
	//     target wrote them. The node never sends `open` or `close_write`.
	//
	// `data` frames carry 1..65536 bytes (empty ones are ignored); a larger
	// frame is INVALID_ARGUMENT, in both directions. When the target closes
	// its side (EOF), the node sends the remaining data and ends the RPC
	// with OK; the connection is then closed both ways (a target that
	// half-closes and keeps reading is not supported). A client that cancels
	// the RPC resets the connection. HTTP/2 per-stream flow control is the
	// backpressure; the node buffers at most a few frames per direction.
	//
	// PortOpen.localhost=false dials the guest's own address from the node,
	// so the guest's firewall applies and services bound to loopback only
	// are not reachable (UNAVAILABLE); localhost=true is relayed by the guest
	// agent, which dials 127.0.0.1 and then ::1 inside the guest.
	//
	// Errors (as the RPC status, before or after `opened`): NOT_FOUND unknown
	// VM; FAILED_PRECONDITION VM not READY; INVALID_ARGUMENT port 0 or above
	// 65535, frame order or size; UNAVAILABLE refused, reset or relay failed;
	// DEADLINE_EXCEEDED the connect took more than 10 s; RESOURCE_EXHAUSTED
	// the VM already has max_port_streams_per_vm streams open. StopVM,
	// ResetVM, DeleteVM, the self-fence and a node restart end every open
	// stream of the VM with UNAVAILABLE.
	OpenPort(grpc.BidiStreamingServer[PortFrame, PortFrame]) error
	// GuestCalls is the reverse channel for in-VM tools (`host`): the SERVER
	// opens it and keeps it open; the NODE sends GuestCall messages and the
	// server answers each with one GuestCallResult carrying the same call_id,
	// in any order. Several streams may be open at once (one per api
	// instance); each call goes to exactly one open stream.
	//
	// The node sets GuestCall.sandbox_id from the guest connection the call
	// arrived on, never from guest data. call_id is unique per node for the
	// node's lifetime. A guest's call fails without reaching the server when
	// no stream is open (UNAVAILABLE), when its stream ends before the result
	// (UNAVAILABLE; a call is never re-sent: calls may not be idempotent),
	// after 30 s without a result (DEADLINE_EXCEEDED; a late result is
	// ignored), with more than 8 calls of the VM in flight or more than 10
	// calls of the VM delivered in the last second (RESOURCE_EXHAUSTED), or
	// with a body over 1 MiB (INVALID_ARGUMENT). A result for an unknown or
	// finished call_id is ignored; a result body over 1 MiB fails that call
	// (INTERNAL to the guest). The server may end the stream at any time;
	// only the calls in flight on it fail.
	GuestCalls(grpc.BidiStreamingServer[GuestCallResult, GuestCall]) error
	// PublishPort makes a guest port reachable from outside the node: the
	// node forwards (DNAT) a port of its raw-port pool on its ingress address
	// to guest_port. Idempotent: publishing a published (guest_port,
	// protocol) returns the same PublishedPort. Only for a READY VM
	// (FAILED_PRECONDITION otherwise); NOT_FOUND unknown VM; INVALID_ARGUMENT
	// guest_port 0 or above 65535 or protocol UNSPECIFIED; RESOURCE_EXHAUSTED
	// pool empty. Publications are listed in VM.published_ports and end when
	// the VM stops (StopVM, self-fence) or is deleted, like the SSH
	// forwarding; ResetVM keeps them. The server keeps the desired set and
	// publishes again after every boot. A node in user-mode networking has
	// InfoResponse.raw_ports=false and answers UNIMPLEMENTED.
	PublishPort(context.Context, *PublishPortRequest) (*PublishedPort, error)
	// UnpublishPort removes one publication. Idempotent: a (guest_port,
	// protocol) that is not published is OK. Only for a READY VM
	// (FAILED_PRECONDITION otherwise: a VM that is not READY has nothing
	// published); NOT_FOUND unknown VM; INVALID_ARGUMENT as PublishPort.
	UnpublishPort(context.Context, *UnpublishPortRequest) (*UnpublishPortResponse, error)
	// EnsureDesktop starts the VM's desktop (X server, VNC, noVNC on guest
	// loopback) if it is not running and returns at once: ready=false while
	// it starts (call again), then ready=true with port, the guest-loopback
	// TCP port of the noVNC HTTP/WebSocket server, for
	// OpenPort{localhost:true}. Idempotent; the desktop runs until the VM
	// stops or resets (the next call starts it again). Only for a READY VM
	// (FAILED_PRECONDITION); NOT_FOUND unknown VM; UNIMPLEMENTED when the
	// node has InfoResponse.desktop=false or the VM's image has no desktop.
	// view chooses the screen: DESKTOP (also UNSPECIFIED) is the full desktop
	// as before; BROWSER is a second display that shows only Chromium, with no
	// clipboard and its own profile, on its own port. Both may run at once and
	// each call is idempotent per view. A node with InfoResponse.desktop_views
	// = false treats every request as DESKTOP and ignores chrome_profile_dir;
	// the server checks desktop_views before asking for BROWSER.
	// INVALID_ARGUMENT: view BROWSER with a chrome_profile_dir that is
	// relative, over 4096 bytes, not clean (. or .. segments), not valid
	// UTF-8, holding a control character (0x00-0x1f, 0x7f), or under /bin,
	// /boot, /dev, /etc, /lib, /proc, /run, /sbin, /sys, /usr; a
	// chrome_profile_dir with view DESKTOP; an unknown view value. (A proto3
	// string cannot carry invalid UTF-8 on the wire: the call never arrives,
	// so the UTF-8 rule only matters to callers that check without a wire.)
	EnsureDesktop(context.Context, *EnsureDesktopRequest) (*Desktop, error)
	// CollectOutput moves journals to the server. The SERVER opens it and
	// keeps it open; the node sends OutputEvents for every command whose
	// journal it holds, of any sandbox, deleted ones included; the server
	// answers with OutputAcks. There is no opening message.
	//
	// Events of one command on one stream, in this order:
	//   1. one `started`, with the offsets this stream begins at;
	//   2. `chunk` and `gap` events. Per output stream (stdout, stderr) they
	//      are contiguous: each begins where the previous one ended, the
	//      first at the `started` offset. stdout and stderr interleave freely,
	//      and so do commands;
	//   3. one `finished`, after the last chunk and gap of both streams, which
	//      then end exactly at stdout_bytes and stderr_bytes.
	// A chunk leaves once 1 MiB of its stream waits, at the latest 30 s after
	// the first waiting byte arrived, and at once when the command ended. Only
	// bytes already synced to the node's disk are sent, so after any crash the
	// journal holds at least what the server saw. A gap leaves once its end is
	// known: when later output was kept or the command ended.
	//
	// Acknowledgement: OutputAck offsets are cumulative ("I durably hold, or
	// gave up, every byte below this") and only move forward; a lower offset
	// than before is ignored. An offset inside a chunk or a gap is valid. An
	// offset above what this stream sent is valid too (the server stored it
	// from an earlier stream whose ack was lost): the node skips ahead. One
	// above the journal's end counts as its end. The node persists the
	// acknowledged offsets; `finished` and `discard` are described at
	// OutputAck. An ack for a command the node does not hold is ignored.
	//
	// Delivery is AT LEAST ONCE. A new stream starts every command again at
	// its last acknowledged offsets, with a new `started`, and repeats
	// `finished` until it is acknowledged. Repeated bytes are identical, but
	// chunk boundaries can differ, so the server compares offsets, never
	// chunks: below its own stored offset it drops the overlap and keeps the
	// rest. The node may also repeat bytes that were acknowledged just before
	// it crashed. A `started` offset above the server's stored offset means
	// that the server lost what it had acknowledged (a restored database): it
	// tries ReadCommandOutput for the part in between, else records it as
	// lost.
	//
	// Window: at most 8 MiB of chunk data are unacknowledged on one
	// CollectOutput stream, all commands together; then the node waits. The
	// server therefore acknowledges every command it receives, also those it
	// does not want: output over a budget by its offsets, a command that is
	// unknown to it or erased with `discard`. Commands take turns.
	//
	// Two collectors: a node serves ONE stream. A newer CollectOutput replaces
	// the older, which ends with ABORTED. From then on acks from the older
	// stream are ignored, and the newer stream sends its first event only
	// after the older one was cut, which must also work when the older one's
	// client no longer reads. Both servers may still write what they
	// received, so the server's store must itself refuse bytes that do not
	// continue at its stored offset. A server that gets ABORTED checks that it
	// still holds its lease on the node before it opens a new stream; it never
	// simply retries.
	//
	// End: after a CloseSend the node applies the acks it received and ends
	// the RPC with OK. A lost link or a node restart ends it with UNAVAILABLE.
	// StopVM, ResetVM and DeleteVM do not end it. UNIMPLEMENTED without
	// InfoResponse.command_output.
	CollectOutput(grpc.BidiStreamingServer[OutputAck, OutputEvent]) error
	// ReadCommandOutput reads one stream of a command from the journal, in any
	// state of the VM and also after DeleteVM. It never asks the guest and
	// never waits for new output. It also returns bytes not yet sent to the
	// collector, or not yet synced to disk.
	//
	// data starts at the returned `offset`, which is greater than the request's
	// only when the bytes in between are a gap; data never spans a gap. An
	// offset past the end returns no data at the stream's end.
	//
	// NOT_FOUND: the node has no such output (or no longer, at that offset)
	// and never will have it again for that command: it was never captured
	// here, was collected completely, discarded or erased, its start was
	// abandoned, or the bytes at `offset` were acknowledged and already
	// released. A reader then reads the server's index again: the bytes were
	// stored there in between.
	//
	// UNAVAILABLE: the output can't be read now and may still be there. Either
	// the node could not read the command's journal, or its sandbox's journals,
	// when it started (the next node start tries again, and EraseSandbox ends
	// it), or the journal exists and the node does not know yet whether the
	// command started: a reader tries again later, and must not take it for
	// proof that the output is gone. That state ends: see LOST under
	// "Command output".
	//
	// INVALID_ARGUMENT: a bad id, stream UNSPECIFIED, a negative offset, or
	// limit above 1 MiB.
	ReadCommandOutput(context.Context, *ReadCommandOutputRequest) (*ReadCommandOutputResponse, error)
	// ApplyEnvironment puts a set of variables and secret files in force in a
	// READY VM and returns once they are. It replaces the previous set as a
	// whole: what is not in the request is removed.
	//
	// Secrets stay in guest RAM: the guest keeps them in a tmpfs under
	// /run/bbraft/ that is never swapped, so no snapshot contains them; the
	// node never writes them to disk and never logs them, nor quotes a value
	// in an error. They end with the guest's RAM: after StopVM, ResetVM or a
	// crash VM.environment_revision is 0 and the server applies them again. A
	// node restart keeps them.
	//
	//   env: visible to every Exec, StartProcess, login shell and `ssh host
	//     cmd` that starts afterwards; running processes keep what they had.
	//     Precedence, lowest first: the guest's base variables, this env,
	//     the VM's env (CreateVM, StartVM), the call's env. The node keeps the
	//     VM's env on its disk, so a server that uses ApplyEnvironment leaves
	//     that one empty.
	//   files: each becomes a file in the tmpfs, owned by `user`, and a symlink
	//     to it at its path under /home/user; missing parent directories are
	//     created. A path that can't be used is left alone and reported in
	//     `skipped`; the call still succeeds, also when the file system there
	//     is read-only, full or failing (NOT_WRITABLE). Anything at the path
	//     that is not a symlink ApplyEnvironment made belongs to the user: it
	//     is kept and the file is skipped (EXISTS), on later calls too. Files
	//     left out of a later request lose their symlink, unless the user
	//     replaced it. The symlinks leave /home/user, so the file RPCs do not
	//     read through them; PutFile replaces the symlink.
	//   scrub: first removes what may be left of another environment on a disk
	//     that came from a snapshot: everything applied before in this boot,
	//     then under /home/user .git-credentials, .config/gh/hosts.yml and
	//     .ssh/id_*, then scrub_paths. These are removed whoever wrote them,
	//     the symlink and not its target; authorized_keys stays. A missing
	//     path is fine, a directory or a bad path is reported in `skipped`. If
	//     something that should go can't be removed the call fails. A scrub
	//     removes files, not old disk blocks.
	//   git_credentials: whether the guest's git credential helper asks the
	//     server (POST /api/bbraft/sandboxes/self/git-credential over
	//     GuestCalls). Off, it answers nothing. It is no protection by itself:
	//     the server decides about every request.
	//   open_ingress: after everything else succeeded, ends a hold_ingress for
	//     the rest of this boot. Without a hold it changes nothing. A call acts
	//     only on the start it arrived in: one that waited (for another call of
	//     the VM) while the VM stopped or was reset is FAILED_PRECONDITION, does
	//     nothing, and the hold stays. A request that reaches the node only
	//     after a new start counts as meant for that start, so the server keeps
	//     the order of its calls. A call whose caller is gone (deadline or
	//     cancel) at the end of its wait or right before the open is
	//     DEADLINE_EXCEEDED or CANCELLED, and the hold stays.
	//
	// Revisions are chosen by the server, rise per sandbox and are never
	// reused for other content. Compared with the one in force:
	//   higher: applied;
	//   equal: nothing is applied again and the first result returns, but
	//     open_ingress acts. ALREADY_EXISTS when env, files or git_credentials
	//     differ (scrub and scrub_paths are not compared);
	//   lower: a late call; nothing changes, open_ingress included, and the
	//     response carries the revision in force;
	//   0: only opens the ingress. open_ingress must be set and every other
	//     field empty. It does not involve the guest agent.
	// Calls for one VM are serialized. A failed or cancelled call can leave a
	// mix of the old and the new set; the revision in force is then 0 and the
	// server repeats the call or stops the VM.
	//
	// Limits (INVALID_ARGUMENT): 1024 variables with names matching
	// [A-Za-z_][A-Za-z0-9_]* and values without NUL, 128 KiB - 2 bytes per name
	// plus value, 1 MiB for all; 128 files with 2 MiB of contents together,
	// mode at most 0777, no path twice; 256 scrub_paths, which need scrub; a
	// request that breaks the rules for revision 0. NOT_FOUND unknown VM;
	// FAILED_PRECONDITION not READY; UNIMPLEMENTED node without
	// InfoResponse.environment, or a guest agent that predates it (then the VM
	// stays as it was, and the server passes variables with each call).
	//
	// Phase 7: wipe_creator_logins removes what the sandbox's creator left of
	// their own logins, before a sandbox is shared with others. It acts with
	// the rest of the call, so only when the revision is applied (a higher
	// one), after the scrub and before open_ingress, and is not compared on an
	// equal revision. It implies scrub, and then removes, whoever wrote them
	// and without following a symlink: a symlink at one of these paths, or
	// on the way to one below /home/user (.aws, .config, ...), is removed
	// itself, never its target, and nothing below it is then looked at:
	//   - the VM's env that the node keeps (CreateVMRequest.env,
	//     StartVMRequest.env), until a later StartVM sets one again;
	//   - under /home/user, each removed whole: .git-credentials,
	//     .config/git/credentials, .config/gh/hosts.yml, .netrc,
	//     .aws/credentials, the files credentials.db, access_tokens.db and
	//     application_default_credentials.json and the directory
	//     legacy_credentials of .config/gcloud;
	//   - under /home/user, the logins of AI and dev tools in their default
	//     places, each removed whole:
	//       .codex: auth.json, .credentials.json and the directory secrets;
	//       .claude: .credentials.json and the directory backups, which holds
	//       copies of .claude.json;
	//       .config/anthropic: the directory credentials;
	//       .gemini: oauth_creds.json, gemini-credentials.json,
	//       mcp-oauth-tokens.json, mcp-oauth-tokens-v2.json,
	//       a2a-oauth-tokens.json and google_accounts.json;
	//       .local/share/opencode: auth.json, mcp-auth.json, and opencode.db
	//       and opencode-next.db, each with its -wal and -shm (the logins are
	//       rows of these databases; the tool's sessions go with them);
	//       .azure: msal_token_cache and service_principal_entries, each as
	//       .json and .bin, accessTokens.json and azureProfile.json;
	//       .pi/agent/auth.json and .prime/agent/auth.json;
	//   - in .gitconfig, .config/git/config and the configuration of
	//     repositories (below), the rest of each file kept byte for byte:
	//     every [credential] and [credential "<url>"] section; every
	//     [url "<url>"] section whose <url> carries a login (an insteadOf
	//     rewrite with credentials); every http.extraHeader and
	//     http.<url>.extraHeader that is an Authorization header; and, cut
	//     out of the value, the login in remote.<name>.url,
	//     remote.<name>.pushurl and submodule.<name>.url. The login of an
	//     http or https URL is all its user information, because a token can
	//     stand where the user name does; of another scheme it is only a
	//     password (ssh://git@host/ stays);
	//   - every line of .npmrc whose key is _authToken, _auth or _password,
	//     alone or after a registry prefix (//registry.example/:_authToken=),
	//     the other lines kept;
	//   - every entry of the "auths" object of .docker/config.json, the rest
	//     kept; a file that is not one JSON object is removed whole;
	//   - the members primaryApiKey and oauthAccount of the object in
	//     .claude.json, the rest kept; a file that is not one JSON object is
	//     removed whole.
	// The configuration of a repository is its .git/config and
	// .git/config.worktree, and those of its worktrees and submodules
	// (.git/worktrees/<name>, .git/modules/<name>). It is always rewritten for
	// every repository that is a direct child of /home/user, a bare one
	// included, and for one made of /home/user itself. That covers every
	// repository an environment declares: the server allows its directory one
	// path element only (environments.ValidRepositoryDirectory). A child that
	// is a symlink is not followed and stays. .gitmodules, a file of the work
	// tree, is not rewritten. Repositories deeper than that are rewritten on a
	// best-effort basis: a walk that follows no symlink, enters no other mount
	// and is bounded looks for them, nearest first (so it can still reach what
	// a symlinked child points to). A bound that ends it does not fail the call
	// and is only in the guest's log; a configuration it finds and can't
	// rewrite does fail it.
	// A rewritten file keeps its mode and owner. Other files stay, so a login
	// that a variable moved to another place (CODEX_HOME, CLAUDE_CONFIG_DIR,
	// XDG_DATA_HOME, ...) and a key written into a tool's settings stay too. If
	// something on the list exists and can't be removed or rewritten, the
	// call fails, as for the scrub, and the ingress stays held. The server
	// sends it in the first ApplyEnvironment of a start with hold_ingress, so
	// it runs before anyone else can log in. UNIMPLEMENTED without
	// InfoResponse.logins. A guest agent that predates it would ignore the
	// field: when a call carries wipe_creator_logins and the guest applied
	// its revision (a higher one), the node checks
	// ApplyEnvironmentResponse.wiped, and when it is false fails the call
	// with UNIMPLEMENTED; the ingress stays held and the server stops the VM.
	// A call at the revision in force (equal) returns the first result, its
	// wiped included, without this check, as for any repeated call; a lower
	// one returns wiped false. Only the call that applied a revision proves
	// its wipe.
	ApplyEnvironment(context.Context, *ApplyEnvironmentRequest) (*ApplyEnvironmentResponse, error)
	// ListProcesses reads the guest's processes now: user-space processes only
	// (no kernel threads), busiest first (cpu_percent, then memory, then pid).
	// Only for a READY VM (FAILED_PRECONDITION); NOT_FOUND unknown VM;
	// INVALID_ARGUMENT limit above 500; UNIMPLEMENTED node without
	// InfoResponse.processes or a guest agent that predates it. The answer
	// comes from the guest: the node bounds its size, not its truth.
	ListProcesses(context.Context, *ListProcessesRequest) (*ProcessList, error)
	// SandboxStats samples every READY VM, sorted by sandbox_id. A VM whose
	// guest does not answer within 5 s, or is too old to answer, is left out;
	// it fails neither the call nor the others. An empty answer is OK.
	// UNIMPLEMENTED without InfoResponse.processes.
	SandboxStats(context.Context, *SandboxStatsRequest) (*SandboxStatsResponse, error)
	// EraseSandbox removes everything this node holds of a sandbox: what
	// DeleteVM removes, its output journals, and every quarantined copy of its
	// disk that a past failure left behind, and (Phase 5) its memory
	// snapshot. Snapshots taken with SaveSnapshot stay (DeleteSnapshot), and
	// chunk copies in the node's cache are DropChunks's.
	//
	// It fences like DeleteVM, and more: when it returns OK, no CreateVM, Exec,
	// StartProcess or SnapshotVM that started before can still write anything
	// of the sandbox on this node or to the object store, and CollectOutput
	// sends no further event of it. Events already on their way can still
	// arrive, and nothing announces the erase on the stream: the server
	// refuses output of an erased sandbox itself and acknowledges it with
	// `discard`.
	//
	// OK always means that the node looked again after removing;
	// remaining_items counts what it still found, a memory snapshot's file
	// included. Only 0 proves the erase;
	// otherwise the caller retries. Blocks until done. Idempotent: an unknown
	// sandbox_id is scanned for and returns 0. A failed or cancelled call may
	// have removed a part; calling again finishes it. INVALID_ARGUMENT for an
	// empty or malformed sandbox_id; any other error means nothing is proven.
	EraseSandbox(context.Context, *EraseSandboxRequest) (*EraseSandboxResponse, error)
	// DropChunks removes chunks the server deleted from the object store from
	// the node's chunk cache, and records that this was done up to `epoch`.
	// Disks and running VMs are not touched; a VM that still needs a dropped
	// chunk reads the store again. When it returns, the listed copies are gone
	// and a transfer that started before cannot bring them back.
	//
	// Epochs are numbered 1, 2, 3, ... by the server, one per call it has to
	// make, never reused. A node reports the last one it completed in
	// InfoResponse.cache_epoch; 0 on a new data directory. It persists.
	//   epoch == cache_epoch + 1: the hashes are dropped;
	//   all, epoch > cache_epoch: the whole cache is dropped;
	//   epoch <= cache_epoch: done before, nothing happens;
	//   epoch > cache_epoch + 1 without all: the node missed an epoch. It
	//     drops nothing and its epoch stays.
	// The response carries the node's cache_epoch afterwards. If it is below
	// the request's, the caller sends `all`. A round with more hashes than
	// fit in one call uses several epochs, or `all`. A server that finds a
	// cache_epoch above its own last one (a restored database) continues above
	// it, else the node would take new epochs for old ones.
	//
	// INVALID_ARGUMENT: epoch 0, a hash that is not 32 bytes, more than 65536
	// hashes, hashes together with all. A node without an object store has no
	// cache and only records the epoch.
	DropChunks(context.Context, *DropChunksRequest) (*DropChunksResponse, error)
	// SuspendVM stops a READY VM and keeps its RAM on this node, encrypted
	// with the key sealed in memory, as memory snapshot memory.memory_id. State afterwards:
	// STOPPED, as after StopVM, with VM.memory set. Before the save the guest
	// agent freezes every command and service of the user, syncs and freezes
	// the file systems, so the kept disk is as good as after StopVM, and the
	// node waits (at most 30 s) until the guest has given its free pages back.
	//
	// When the RAM can't be kept the VM is stopped as by StopVM, with
	// grace_seconds, and VM.memory_refused says why (one of "failed",
	// "hydrating", "nested_kvm", "no_space", "no_key", "guest",
	// "save_failed"; see VM.memory_refused): the caller asked for a stop and
	// gets one.
	//
	// Idempotent by memory_id: a SuspendVM of a STOPPED VM returns it at once,
	// whatever the request says; VM.memory tells whether this memory_id's RAM
	// was kept. A concurrent SuspendVM or StopVM waits for the same stop. A
	// BOOTING VM is FAILED_PRECONDITION, as for StopVM; a FAILED VM is stopped
	// as by StopVM (refused "failed"). The suspend belongs to the node once it
	// began: a caller that gives up finds the VM STOPPED, with or without
	// memory. Draining detached output takes at most 10 s as in StopVM, and the
	// save takes about 1 s per GiB of RAM the guest has used; callers set the
	// deadline accordingly.
	//
	// Command output: see "Memory snapshots" above. Unlike StopVM, captured
	// detached commands have NOT ended when SuspendVM returns with VM.memory.
	//
	// INVALID_ARGUMENT: no memory, a memory_id that is not 1 to 64 characters
	// of [A-Za-z0-9_-], an empty key_id, a sealed_key that is empty or longer
	// than 256 bytes (the error never quotes it). NOT_FOUND unknown VM.
	// UNIMPLEMENTED without InfoResponse.memory_snapshots.
	SuspendVM(context.Context, *SuspendVMRequest) (*VM, error)
	// DropMemory erases a STOPPED VM's memory snapshot: when it returns OK the
	// file is gone from the node's disk, and a later StartVM boots the disk.
	// Its suspended journals end LOST (truncated) and its detached processes
	// report LOST. An empty memory_id erases whatever snapshot the VM holds; a
	// memory_id the VM does not hold changes nothing. A SuspendVM or StartVM of
	// the VM in flight is waited for first.
	//
	// Idempotent: an unknown sandbox_id or memory_id is OK, with dropped false.
	// INVALID_ARGUMENT for an empty or malformed sandbox_id or a malformed
	// memory_id. UNIMPLEMENTED without InfoResponse.memory_snapshots.
	DropMemory(context.Context, *DropMemoryRequest) (*DropMemoryResponse, error)
	// AssignVM gives a pool VM (VM.pool) its hostname and ends its pool state.
	// The guest agent sets the hostname before the call returns. The SSH
	// ingress stays held until ApplyEnvironment opens it; nothing else changes.
	//
	// Once only: an AssignVM of an assigned VM with the same hostname returns
	// it (idempotent); another hostname is FAILED_PRECONDITION, and so is a VM
	// that was not created with pool. Only for a READY VM
	// (FAILED_PRECONDITION). INVALID_ARGUMENT an empty or bad hostname (as
	// CreateVMRequest.hostname); NOT_FOUND unknown VM; UNIMPLEMENTED without
	// InfoResponse.assign, or when the VM's guest agent predates it (the VM
	// then stays a pool VM).
	AssignVM(context.Context, *AssignVMRequest) (*VM, error)
	// OpenInspector boots an inspector for one manifest and returns once its
	// guest agent answers, or fails. It blocks for the whole boot (about 2 s);
	// the caller sets the deadline. Idempotent on inspector_id: an existing
	// inspector for the same manifest_key is returned (a boot in flight is
	// waited for) and its idle time starts again; the same inspector_id with
	// another manifest_key is ALREADY_EXISTS.
	//
	// If the caller gives up, the boot may go on or stop; a booted inspector
	// that is never used goes away after its idle time. CloseInspector fences
	// boots as DeleteVM does: an OpenInspector in flight for that id fails
	// with ABORTED and leaves nothing behind.
	//
	// INVALID_ARGUMENT: a bad inspector_id, a bad manifest_key, an image that
	// is not the manifest's, idle_seconds above 1800, a bad prefetch_chunks
	// (as CreateVMRequest.prefetch_chunks). NOT_FOUND: the manifest does not
	// exist. FAILED_PRECONDITION: the manifest's image is not on this node.
	// RESOURCE_EXHAUSTED: the node already holds inspectors_max inspectors,
	// or has no room for one more. UNIMPLEMENTED without
	// InfoResponse.inspector.
	OpenInspector(context.Context, *OpenInspectorRequest) (*Inspector, error)
	// CloseInspector deletes an inspector and ends its calls in flight
	// (UNAVAILABLE). Idempotent: an unknown or expired inspector_id is OK.
	// INVALID_ARGUMENT for a bad inspector_id; UNIMPLEMENTED without
	// InfoResponse.inspector.
	CloseInspector(context.Context, *CloseInspectorRequest) (*CloseInspectorResponse, error)
	// InspectTree walks the whole snapshot disk and streams its user data
	// (see "User data"): one `entry` per regular file or symlink that is not
	// base, then exactly one `summary`, the last message. The walk is depth
	// first and takes the names of each directory in byte order; it never
	// follows a symlink. Base entries, directories and every other kind of
	// entry are not sent; the summary counts what was left out.
	//
	// When more user data follows max_entries entries, the walk stops there
	// and the summary says truncated; only the caller's deadline bounds the
	// time. A directory the
	// guest can't read is skipped and counted in summary.unreadable. NOT_FOUND
	// (UNKNOWN_INSPECTOR) for an unknown inspector; INVALID_ARGUMENT for
	// max_entries above 1,000,000; UNIMPLEMENTED without
	// InfoResponse.inspector.
	InspectTree(*InspectTreeRequest, grpc.ServerStreamingServer[InspectTreeResponse]) error
	// InspectRead streams one regular file or one directory of the snapshot:
	// first one `header`, then `data` chunks of at most 1 MiB in order.
	//
	// A regular file that is user data: header.info describes it (type
	// REGULAR, size the whole file), then its bytes from offset, at most
	// length of them (0: to the end). An offset above the size is
	// OUT_OF_RANGE before any message; an offset equal to it sends the header
	// and no data.
	//
	// A directory ("/" included): header.info has type DIRECTORY, and the
	// data is one tar archive (PAX) of the user data under it, in the walk
	// order of InspectTree: a regular file entry per user-data file, a
	// symlink entry per user-data symlink (its target as it is, never
	// followed), and before them an entry for each directory on their way,
	// so that a directory holding no user data does not appear. Names are
	// relative to the requested directory, without a leading "/" or "..";
	// modes and modification times are the disk's, uid and gid are numeric,
	// without user or group names. The header counts what the archive holds
	// (file_count, total_bytes) and the base files left out (skipped_base),
	// so the guest walks the directory before it sends anything. A directory
	// without user data is an archive without entries. offset and length must
	// be 0 for a directory (INVALID_ARGUMENT).
	//
	// FAILED_PRECONDITION (IS_SYMLINK): the path, or any directory on its
	// way, is a symlink; this is checked first. FAILED_PRECONDITION
	// (BASE_IMAGE_FILE): a regular file that is base. NOT_FOUND
	// (NO_SUCH_PATH): no such path on the disk; (UNKNOWN_INSPECTOR) for an
	// unknown inspector. INVALID_ARGUMENT: a bad path, or an entry that is
	// neither a regular file nor a directory (device, fifo, socket).
	// UNIMPLEMENTED without InfoResponse.inspector.
	InspectRead(*InspectReadRequest, grpc.ServerStreamingServer[InspectReadResponse]) error
	// SearchFiles lists every file, directory and symlink under path (not
	// path itself) whose name, the last element, matches the glob pattern
	// (Go path.Match: *, ?, [...] and \ escapes; "*.py"). At most 10,000
	// paths, then truncated. INVALID_ARGUMENT: a bad path, a path that is not
	// a directory, an empty or bad pattern, a pattern over 1024 bytes.
	SearchFiles(context.Context, *SearchFilesRequest) (*SearchFilesResponse, error)
	// FindInFiles lists every line that contains pattern, in each regular
	// file under path (or in path, if it is a regular file). pattern is plain
	// text, matched byte for byte; with regex it is a regular expression in
	// Go's RE2 syntax (POSIX extended features without backreferences or
	// lookaround; matching takes linear time). Lines end at "\n"; a "\r"
	// before it is not part of the line. Files over 5 MiB, binary files (a NUL
	// byte in their first 8 KiB), symlinks and other entries are skipped
	// without an error. One match per matching line, numbered from 1, its
	// content cut to its first 500 characters (Unicode code points; invalid
	// UTF-8 becomes U+FFFD). At most 1,000 matches, then truncated.
	// INVALID_ARGUMENT: a bad path, an empty pattern, a pattern over 1024
	// bytes, a regex that does not compile.
	FindInFiles(context.Context, *FindInFilesRequest) (*FindInFilesResponse, error)
	// ReplaceInFiles replaces every occurrence of pattern by new_value, byte
	// for byte, in each listed regular file; the rest of the file does not
	// change. Each path gets one result, in request order; a path that fails
	// does not stop the others. A file with a replacement is written to a new
	// file in the same directory and renamed over the old one, with its mode
	// and owner: it gets a new inode, so hard links to it keep the old
	// contents. A file without an occurrence is not written.
	//
	// Per path, ReplaceResult.error is one of: "invalid_path" (breaks the
	// path rules), "not_found", "is_symlink", "not_a_file" (a directory or
	// other entry), "too_large" (over 5 MiB, or over 64 MiB after the
	// replace), "failed" (read or write failed; the file is unchanged).
	// INVALID_ARGUMENT for the call: no path or more than 100, an empty
	// pattern, pattern or new_value over 64 KiB. NOT_FOUND unknown VM;
	// FAILED_PRECONDITION VM not READY; UNIMPLEMENTED as above.
	ReplaceInFiles(context.Context, *ReplaceInFilesRequest) (*ReplaceInFilesResponse, error)
	// RemoveSSHKeys removes from the guest user's ~/.ssh/authorized_keys
	// every line whose key has one of these fingerprints, whatever its
	// options and comment; other lines stay as they are. The file is
	// rewritten as `user` (a new file renamed over it, mode 0600) only when a
	// line goes. Idempotent: a fingerprint that is not there, or no file,
	// changes nothing. It does not end SSH sessions already open. Only for a
	// READY VM (FAILED_PRECONDITION); the server removes keys of a stopped VM
	// at its next start. INVALID_ARGUMENT: a fingerprint not in the form
	// "SHA256:" and 43 characters of unpadded standard base64 (as ssh-keygen
	// -l prints it), more than 1024 of them, or a ~/.ssh or authorized_keys
	// that is a symlink: keys are not removed through one, and nothing
	// changes. An empty list changes nothing.
	// NOT_FOUND unknown VM; UNIMPLEMENTED without InfoResponse.logins or a
	// guest agent that predates it.
	RemoveSSHKeys(context.Context, *RemoveSSHKeysRequest) (*RemoveSSHKeysResponse, error)
	// SetSSHIngress closes (open false) or opens again (open true) the VM's SSH
	// ingress, the forward of SSHAccess's host and port to the VM's port 22,
	// and returns the VM. The setting belongs to the VM on this node and is
	// kept across StopVM, StartVM, ResetVM, SuspendVM and node restarts until
	// a SetSSHIngress opens it (VM.ssh_ingress_closed). It is apart from the
	// hold of a start (hold_ingress, VM.ingress_held): ApplyEnvironment with
	// open_ingress ends the hold and leaves a closed ingress closed, and an
	// open here does not end a hold. SSH from outside reaches the VM only when
	// its ingress is neither held nor closed.
	//
	// While closed, a new connection to the forwarded port is refused (a TCP
	// reset), and so is every packet of a connection made through it before,
	// from either side: an SSH session that was open ends at the next packet
	// it sends or receives. A connection that sends nothing while closed is
	// refused when it next sends, after an open too: it never reaches the VM
	// again. Every other way in (OpenPort, PublishPort, Exec, AddSSHKey) is
	// unchanged.
	//
	// READY, STOPPED and FAILED VMs take the call; BOOTING and STOPPING are
	// FAILED_PRECONDITION (the caller repeats once the boot or stop ended).
	// NOT_FOUND for an unknown VM and one being deleted. Repeating a call is
	// harmless and redoes its part. When the call returns OK the state is in
	// force; after any other result take it as unknown and repeat. DeleteVM
	// ends the setting with the VM: a later CreateVM of the same sandbox_id,
	// on this node or another, starts open. A node without a network (tests)
	// records and reports the state and has nothing to close.
	// UNIMPLEMENTED without InfoResponse.ssh_ingress.
	SetSSHIngress(context.Context, *SetSSHIngressRequest) (*VM, error)
	mustEmbedUnimplementedNodeServer()
}

// UnimplementedNodeServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedNodeServer struct{}

func (UnimplementedNodeServer) Info(context.Context, *InfoRequest) (*InfoResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Info not implemented")
}
func (UnimplementedNodeServer) CreateVM(context.Context, *CreateVMRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method CreateVM not implemented")
}
func (UnimplementedNodeServer) GetVM(context.Context, *GetVMRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method GetVM not implemented")
}
func (UnimplementedNodeServer) ListVMs(context.Context, *ListVMsRequest) (*ListVMsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ListVMs not implemented")
}
func (UnimplementedNodeServer) DeleteVM(context.Context, *DeleteVMRequest) (*DeleteVMResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DeleteVM not implemented")
}
func (UnimplementedNodeServer) Exec(*ExecRequest, grpc.ServerStreamingServer[ExecEvent]) error {
	return status.Error(codes.Unimplemented, "method Exec not implemented")
}
func (UnimplementedNodeServer) PutFile(grpc.ClientStreamingServer[PutFileRequest, PutFileResponse]) error {
	return status.Error(codes.Unimplemented, "method PutFile not implemented")
}
func (UnimplementedNodeServer) SaveSnapshot(context.Context, *SaveSnapshotRequest) (*Snapshot, error) {
	return nil, status.Error(codes.Unimplemented, "method SaveSnapshot not implemented")
}
func (UnimplementedNodeServer) DeleteSnapshot(context.Context, *DeleteSnapshotRequest) (*DeleteSnapshotResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DeleteSnapshot not implemented")
}
func (UnimplementedNodeServer) StopVM(context.Context, *StopVMRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method StopVM not implemented")
}
func (UnimplementedNodeServer) StartVM(context.Context, *StartVMRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method StartVM not implemented")
}
func (UnimplementedNodeServer) StartProcess(context.Context, *StartProcessRequest) (*Process, error) {
	return nil, status.Error(codes.Unimplemented, "method StartProcess not implemented")
}
func (UnimplementedNodeServer) GetProcess(context.Context, *GetProcessRequest) (*ProcessOutput, error) {
	return nil, status.Error(codes.Unimplemented, "method GetProcess not implemented")
}
func (UnimplementedNodeServer) AttachProcess(*AttachProcessRequest, grpc.ServerStreamingServer[ProcessEvent]) error {
	return status.Error(codes.Unimplemented, "method AttachProcess not implemented")
}
func (UnimplementedNodeServer) KillProcess(context.Context, *KillProcessRequest) (*KillProcessResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method KillProcess not implemented")
}
func (UnimplementedNodeServer) ReadFile(*ReadFileRequest, grpc.ServerStreamingServer[ReadFileResponse]) error {
	return status.Error(codes.Unimplemented, "method ReadFile not implemented")
}
func (UnimplementedNodeServer) StatFile(context.Context, *StatFileRequest) (*FileInfo, error) {
	return nil, status.Error(codes.Unimplemented, "method StatFile not implemented")
}
func (UnimplementedNodeServer) ListFiles(context.Context, *ListFilesRequest) (*ListFilesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ListFiles not implemented")
}
func (UnimplementedNodeServer) DeleteFile(context.Context, *DeleteFileRequest) (*DeleteFileResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DeleteFile not implemented")
}
func (UnimplementedNodeServer) MakeDir(context.Context, *MakeDirRequest) (*FileInfo, error) {
	return nil, status.Error(codes.Unimplemented, "method MakeDir not implemented")
}
func (UnimplementedNodeServer) MoveFile(context.Context, *MoveFileRequest) (*MoveFileResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method MoveFile not implemented")
}
func (UnimplementedNodeServer) ChmodFile(context.Context, *ChmodFileRequest) (*FileInfo, error) {
	return nil, status.Error(codes.Unimplemented, "method ChmodFile not implemented")
}
func (UnimplementedNodeServer) AddSSHKey(context.Context, *AddSSHKeyRequest) (*SSHAccess, error) {
	return nil, status.Error(codes.Unimplemented, "method AddSSHKey not implemented")
}
func (UnimplementedNodeServer) SnapshotVM(context.Context, *SnapshotVMRequest) (*Generation, error) {
	return nil, status.Error(codes.Unimplemented, "method SnapshotVM not implemented")
}
func (UnimplementedNodeServer) ResetVM(context.Context, *ResetVMRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method ResetVM not implemented")
}
func (UnimplementedNodeServer) OpenPort(grpc.BidiStreamingServer[PortFrame, PortFrame]) error {
	return status.Error(codes.Unimplemented, "method OpenPort not implemented")
}
func (UnimplementedNodeServer) GuestCalls(grpc.BidiStreamingServer[GuestCallResult, GuestCall]) error {
	return status.Error(codes.Unimplemented, "method GuestCalls not implemented")
}
func (UnimplementedNodeServer) PublishPort(context.Context, *PublishPortRequest) (*PublishedPort, error) {
	return nil, status.Error(codes.Unimplemented, "method PublishPort not implemented")
}
func (UnimplementedNodeServer) UnpublishPort(context.Context, *UnpublishPortRequest) (*UnpublishPortResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method UnpublishPort not implemented")
}
func (UnimplementedNodeServer) EnsureDesktop(context.Context, *EnsureDesktopRequest) (*Desktop, error) {
	return nil, status.Error(codes.Unimplemented, "method EnsureDesktop not implemented")
}
func (UnimplementedNodeServer) CollectOutput(grpc.BidiStreamingServer[OutputAck, OutputEvent]) error {
	return status.Error(codes.Unimplemented, "method CollectOutput not implemented")
}
func (UnimplementedNodeServer) ReadCommandOutput(context.Context, *ReadCommandOutputRequest) (*ReadCommandOutputResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ReadCommandOutput not implemented")
}
func (UnimplementedNodeServer) ApplyEnvironment(context.Context, *ApplyEnvironmentRequest) (*ApplyEnvironmentResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ApplyEnvironment not implemented")
}
func (UnimplementedNodeServer) ListProcesses(context.Context, *ListProcessesRequest) (*ProcessList, error) {
	return nil, status.Error(codes.Unimplemented, "method ListProcesses not implemented")
}
func (UnimplementedNodeServer) SandboxStats(context.Context, *SandboxStatsRequest) (*SandboxStatsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SandboxStats not implemented")
}
func (UnimplementedNodeServer) EraseSandbox(context.Context, *EraseSandboxRequest) (*EraseSandboxResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method EraseSandbox not implemented")
}
func (UnimplementedNodeServer) DropChunks(context.Context, *DropChunksRequest) (*DropChunksResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DropChunks not implemented")
}
func (UnimplementedNodeServer) SuspendVM(context.Context, *SuspendVMRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method SuspendVM not implemented")
}
func (UnimplementedNodeServer) DropMemory(context.Context, *DropMemoryRequest) (*DropMemoryResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DropMemory not implemented")
}
func (UnimplementedNodeServer) AssignVM(context.Context, *AssignVMRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method AssignVM not implemented")
}
func (UnimplementedNodeServer) OpenInspector(context.Context, *OpenInspectorRequest) (*Inspector, error) {
	return nil, status.Error(codes.Unimplemented, "method OpenInspector not implemented")
}
func (UnimplementedNodeServer) CloseInspector(context.Context, *CloseInspectorRequest) (*CloseInspectorResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method CloseInspector not implemented")
}
func (UnimplementedNodeServer) InspectTree(*InspectTreeRequest, grpc.ServerStreamingServer[InspectTreeResponse]) error {
	return status.Error(codes.Unimplemented, "method InspectTree not implemented")
}
func (UnimplementedNodeServer) InspectRead(*InspectReadRequest, grpc.ServerStreamingServer[InspectReadResponse]) error {
	return status.Error(codes.Unimplemented, "method InspectRead not implemented")
}
func (UnimplementedNodeServer) SearchFiles(context.Context, *SearchFilesRequest) (*SearchFilesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SearchFiles not implemented")
}
func (UnimplementedNodeServer) FindInFiles(context.Context, *FindInFilesRequest) (*FindInFilesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method FindInFiles not implemented")
}
func (UnimplementedNodeServer) ReplaceInFiles(context.Context, *ReplaceInFilesRequest) (*ReplaceInFilesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ReplaceInFiles not implemented")
}
func (UnimplementedNodeServer) RemoveSSHKeys(context.Context, *RemoveSSHKeysRequest) (*RemoveSSHKeysResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method RemoveSSHKeys not implemented")
}
func (UnimplementedNodeServer) SetSSHIngress(context.Context, *SetSSHIngressRequest) (*VM, error) {
	return nil, status.Error(codes.Unimplemented, "method SetSSHIngress not implemented")
}
func (UnimplementedNodeServer) mustEmbedUnimplementedNodeServer() {}
func (UnimplementedNodeServer) testEmbeddedByValue()              {}

// UnsafeNodeServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to NodeServer will
// result in compilation errors.
type UnsafeNodeServer interface {
	mustEmbedUnimplementedNodeServer()
}

func RegisterNodeServer(s grpc.ServiceRegistrar, srv NodeServer) {
	// If the following call panics, it indicates UnimplementedNodeServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Node_ServiceDesc, srv)
}

func _Node_Info_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(InfoRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).Info(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_Info_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).Info(ctx, req.(*InfoRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_CreateVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).CreateVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_CreateVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).CreateVM(ctx, req.(*CreateVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_GetVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).GetVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_GetVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).GetVM(ctx, req.(*GetVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ListVMs_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListVMsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ListVMs(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ListVMs_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ListVMs(ctx, req.(*ListVMsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_DeleteVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).DeleteVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_DeleteVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).DeleteVM(ctx, req.(*DeleteVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_Exec_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(ExecRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(NodeServer).Exec(m, &grpc.GenericServerStream[ExecRequest, ExecEvent]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_ExecServer = grpc.ServerStreamingServer[ExecEvent]

func _Node_PutFile_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(NodeServer).PutFile(&grpc.GenericServerStream[PutFileRequest, PutFileResponse]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_PutFileServer = grpc.ClientStreamingServer[PutFileRequest, PutFileResponse]

func _Node_SaveSnapshot_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SaveSnapshotRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).SaveSnapshot(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_SaveSnapshot_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).SaveSnapshot(ctx, req.(*SaveSnapshotRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_DeleteSnapshot_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteSnapshotRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).DeleteSnapshot(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_DeleteSnapshot_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).DeleteSnapshot(ctx, req.(*DeleteSnapshotRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_StopVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StopVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).StopVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_StopVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).StopVM(ctx, req.(*StopVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_StartVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StartVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).StartVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_StartVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).StartVM(ctx, req.(*StartVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_StartProcess_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StartProcessRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).StartProcess(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_StartProcess_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).StartProcess(ctx, req.(*StartProcessRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_GetProcess_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetProcessRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).GetProcess(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_GetProcess_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).GetProcess(ctx, req.(*GetProcessRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_AttachProcess_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(AttachProcessRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(NodeServer).AttachProcess(m, &grpc.GenericServerStream[AttachProcessRequest, ProcessEvent]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_AttachProcessServer = grpc.ServerStreamingServer[ProcessEvent]

func _Node_KillProcess_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(KillProcessRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).KillProcess(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_KillProcess_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).KillProcess(ctx, req.(*KillProcessRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ReadFile_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(ReadFileRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(NodeServer).ReadFile(m, &grpc.GenericServerStream[ReadFileRequest, ReadFileResponse]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_ReadFileServer = grpc.ServerStreamingServer[ReadFileResponse]

func _Node_StatFile_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StatFileRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).StatFile(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_StatFile_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).StatFile(ctx, req.(*StatFileRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ListFiles_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListFilesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ListFiles(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ListFiles_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ListFiles(ctx, req.(*ListFilesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_DeleteFile_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteFileRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).DeleteFile(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_DeleteFile_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).DeleteFile(ctx, req.(*DeleteFileRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_MakeDir_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(MakeDirRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).MakeDir(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_MakeDir_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).MakeDir(ctx, req.(*MakeDirRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_MoveFile_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(MoveFileRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).MoveFile(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_MoveFile_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).MoveFile(ctx, req.(*MoveFileRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ChmodFile_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ChmodFileRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ChmodFile(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ChmodFile_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ChmodFile(ctx, req.(*ChmodFileRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_AddSSHKey_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AddSSHKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).AddSSHKey(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_AddSSHKey_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).AddSSHKey(ctx, req.(*AddSSHKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_SnapshotVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SnapshotVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).SnapshotVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_SnapshotVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).SnapshotVM(ctx, req.(*SnapshotVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ResetVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ResetVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ResetVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ResetVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ResetVM(ctx, req.(*ResetVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_OpenPort_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(NodeServer).OpenPort(&grpc.GenericServerStream[PortFrame, PortFrame]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_OpenPortServer = grpc.BidiStreamingServer[PortFrame, PortFrame]

func _Node_GuestCalls_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(NodeServer).GuestCalls(&grpc.GenericServerStream[GuestCallResult, GuestCall]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_GuestCallsServer = grpc.BidiStreamingServer[GuestCallResult, GuestCall]

func _Node_PublishPort_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(PublishPortRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).PublishPort(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_PublishPort_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).PublishPort(ctx, req.(*PublishPortRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_UnpublishPort_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(UnpublishPortRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).UnpublishPort(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_UnpublishPort_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).UnpublishPort(ctx, req.(*UnpublishPortRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_EnsureDesktop_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(EnsureDesktopRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).EnsureDesktop(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_EnsureDesktop_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).EnsureDesktop(ctx, req.(*EnsureDesktopRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_CollectOutput_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(NodeServer).CollectOutput(&grpc.GenericServerStream[OutputAck, OutputEvent]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_CollectOutputServer = grpc.BidiStreamingServer[OutputAck, OutputEvent]

func _Node_ReadCommandOutput_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ReadCommandOutputRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ReadCommandOutput(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ReadCommandOutput_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ReadCommandOutput(ctx, req.(*ReadCommandOutputRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ApplyEnvironment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ApplyEnvironmentRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ApplyEnvironment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ApplyEnvironment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ApplyEnvironment(ctx, req.(*ApplyEnvironmentRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ListProcesses_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListProcessesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ListProcesses(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ListProcesses_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ListProcesses(ctx, req.(*ListProcessesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_SandboxStats_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SandboxStatsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).SandboxStats(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_SandboxStats_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).SandboxStats(ctx, req.(*SandboxStatsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_EraseSandbox_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(EraseSandboxRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).EraseSandbox(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_EraseSandbox_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).EraseSandbox(ctx, req.(*EraseSandboxRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_DropChunks_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DropChunksRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).DropChunks(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_DropChunks_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).DropChunks(ctx, req.(*DropChunksRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_SuspendVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SuspendVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).SuspendVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_SuspendVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).SuspendVM(ctx, req.(*SuspendVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_DropMemory_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DropMemoryRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).DropMemory(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_DropMemory_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).DropMemory(ctx, req.(*DropMemoryRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_AssignVM_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AssignVMRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).AssignVM(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_AssignVM_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).AssignVM(ctx, req.(*AssignVMRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_OpenInspector_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(OpenInspectorRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).OpenInspector(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_OpenInspector_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).OpenInspector(ctx, req.(*OpenInspectorRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_CloseInspector_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CloseInspectorRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).CloseInspector(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_CloseInspector_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).CloseInspector(ctx, req.(*CloseInspectorRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_InspectTree_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(InspectTreeRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(NodeServer).InspectTree(m, &grpc.GenericServerStream[InspectTreeRequest, InspectTreeResponse]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_InspectTreeServer = grpc.ServerStreamingServer[InspectTreeResponse]

func _Node_InspectRead_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(InspectReadRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(NodeServer).InspectRead(m, &grpc.GenericServerStream[InspectReadRequest, InspectReadResponse]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Node_InspectReadServer = grpc.ServerStreamingServer[InspectReadResponse]

func _Node_SearchFiles_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SearchFilesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).SearchFiles(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_SearchFiles_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).SearchFiles(ctx, req.(*SearchFilesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_FindInFiles_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(FindInFilesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).FindInFiles(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_FindInFiles_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).FindInFiles(ctx, req.(*FindInFilesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_ReplaceInFiles_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ReplaceInFilesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).ReplaceInFiles(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_ReplaceInFiles_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).ReplaceInFiles(ctx, req.(*ReplaceInFilesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_RemoveSSHKeys_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(RemoveSSHKeysRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).RemoveSSHKeys(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_RemoveSSHKeys_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).RemoveSSHKeys(ctx, req.(*RemoveSSHKeysRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Node_SetSSHIngress_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SetSSHIngressRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeServer).SetSSHIngress(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Node_SetSSHIngress_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeServer).SetSSHIngress(ctx, req.(*SetSSHIngressRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Node_ServiceDesc is the grpc.ServiceDesc for Node service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Node_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "bbraft.node.v1.Node",
	HandlerType: (*NodeServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Info",
			Handler:    _Node_Info_Handler,
		},
		{
			MethodName: "CreateVM",
			Handler:    _Node_CreateVM_Handler,
		},
		{
			MethodName: "GetVM",
			Handler:    _Node_GetVM_Handler,
		},
		{
			MethodName: "ListVMs",
			Handler:    _Node_ListVMs_Handler,
		},
		{
			MethodName: "DeleteVM",
			Handler:    _Node_DeleteVM_Handler,
		},
		{
			MethodName: "SaveSnapshot",
			Handler:    _Node_SaveSnapshot_Handler,
		},
		{
			MethodName: "DeleteSnapshot",
			Handler:    _Node_DeleteSnapshot_Handler,
		},
		{
			MethodName: "StopVM",
			Handler:    _Node_StopVM_Handler,
		},
		{
			MethodName: "StartVM",
			Handler:    _Node_StartVM_Handler,
		},
		{
			MethodName: "StartProcess",
			Handler:    _Node_StartProcess_Handler,
		},
		{
			MethodName: "GetProcess",
			Handler:    _Node_GetProcess_Handler,
		},
		{
			MethodName: "KillProcess",
			Handler:    _Node_KillProcess_Handler,
		},
		{
			MethodName: "StatFile",
			Handler:    _Node_StatFile_Handler,
		},
		{
			MethodName: "ListFiles",
			Handler:    _Node_ListFiles_Handler,
		},
		{
			MethodName: "DeleteFile",
			Handler:    _Node_DeleteFile_Handler,
		},
		{
			MethodName: "MakeDir",
			Handler:    _Node_MakeDir_Handler,
		},
		{
			MethodName: "MoveFile",
			Handler:    _Node_MoveFile_Handler,
		},
		{
			MethodName: "ChmodFile",
			Handler:    _Node_ChmodFile_Handler,
		},
		{
			MethodName: "AddSSHKey",
			Handler:    _Node_AddSSHKey_Handler,
		},
		{
			MethodName: "SnapshotVM",
			Handler:    _Node_SnapshotVM_Handler,
		},
		{
			MethodName: "ResetVM",
			Handler:    _Node_ResetVM_Handler,
		},
		{
			MethodName: "PublishPort",
			Handler:    _Node_PublishPort_Handler,
		},
		{
			MethodName: "UnpublishPort",
			Handler:    _Node_UnpublishPort_Handler,
		},
		{
			MethodName: "EnsureDesktop",
			Handler:    _Node_EnsureDesktop_Handler,
		},
		{
			MethodName: "ReadCommandOutput",
			Handler:    _Node_ReadCommandOutput_Handler,
		},
		{
			MethodName: "ApplyEnvironment",
			Handler:    _Node_ApplyEnvironment_Handler,
		},
		{
			MethodName: "ListProcesses",
			Handler:    _Node_ListProcesses_Handler,
		},
		{
			MethodName: "SandboxStats",
			Handler:    _Node_SandboxStats_Handler,
		},
		{
			MethodName: "EraseSandbox",
			Handler:    _Node_EraseSandbox_Handler,
		},
		{
			MethodName: "DropChunks",
			Handler:    _Node_DropChunks_Handler,
		},
		{
			MethodName: "SuspendVM",
			Handler:    _Node_SuspendVM_Handler,
		},
		{
			MethodName: "DropMemory",
			Handler:    _Node_DropMemory_Handler,
		},
		{
			MethodName: "AssignVM",
			Handler:    _Node_AssignVM_Handler,
		},
		{
			MethodName: "OpenInspector",
			Handler:    _Node_OpenInspector_Handler,
		},
		{
			MethodName: "CloseInspector",
			Handler:    _Node_CloseInspector_Handler,
		},
		{
			MethodName: "SearchFiles",
			Handler:    _Node_SearchFiles_Handler,
		},
		{
			MethodName: "FindInFiles",
			Handler:    _Node_FindInFiles_Handler,
		},
		{
			MethodName: "ReplaceInFiles",
			Handler:    _Node_ReplaceInFiles_Handler,
		},
		{
			MethodName: "RemoveSSHKeys",
			Handler:    _Node_RemoveSSHKeys_Handler,
		},
		{
			MethodName: "SetSSHIngress",
			Handler:    _Node_SetSSHIngress_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Exec",
			Handler:       _Node_Exec_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "PutFile",
			Handler:       _Node_PutFile_Handler,
			ClientStreams: true,
		},
		{
			StreamName:    "AttachProcess",
			Handler:       _Node_AttachProcess_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "ReadFile",
			Handler:       _Node_ReadFile_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "OpenPort",
			Handler:       _Node_OpenPort_Handler,
			ServerStreams: true,
			ClientStreams: true,
		},
		{
			StreamName:    "GuestCalls",
			Handler:       _Node_GuestCalls_Handler,
			ServerStreams: true,
			ClientStreams: true,
		},
		{
			StreamName:    "CollectOutput",
			Handler:       _Node_CollectOutput_Handler,
			ServerStreams: true,
			ClientStreams: true,
		},
		{
			StreamName:    "InspectTree",
			Handler:       _Node_InspectTree_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "InspectRead",
			Handler:       _Node_InspectRead_Handler,
			ServerStreams: true,
		},
	},
	Metadata: "bbraft/node/v1/node.proto",
}
