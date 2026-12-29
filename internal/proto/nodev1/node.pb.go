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

// Code generated by protoc-gen-go. DO NOT EDIT.
// versions:
// 	protoc-gen-go v1.36.12
// 	protoc        v7.36.2
// source: bbraft/node/v1/node.proto

package nodev1

import (
	protoreflect "google.golang.org/protobuf/reflect/protoreflect"
	protoimpl "google.golang.org/protobuf/runtime/protoimpl"
	reflect "reflect"
	sync "sync"
	unsafe "unsafe"
)

const (
	// Verify that this generated code is sufficiently up-to-date.
	_ = protoimpl.EnforceVersion(20 - protoimpl.MinVersion)
	// Verify that runtime/protoimpl is sufficiently up-to-date.
	_ = protoimpl.EnforceVersion(protoimpl.MaxVersion - 20)
)

// VsockKickFix is what the node knows of bb52825eddec in its host kernel.
type VsockKickFix int32

const (
	// The node cannot tell: a distribution kernel older than 7.4, which may
	// carry the commit as a backport, or a version it cannot read. The ring
	// fill covers it either way.
	VsockKickFix_VSOCK_KICK_FIX_UNSPECIFIED VsockKickFix = 0
	// Linux 7.4 or newer, or the operator said so (-node.vsock-kick-fix=present).
	VsockKickFix_VSOCK_KICK_FIX_PRESENT VsockKickFix = 1
	// A mainline kernel older than 7.4 (no distribution suffix), or the
	// operator said so (-node.vsock-kick-fix=absent).
	VsockKickFix_VSOCK_KICK_FIX_ABSENT VsockKickFix = 2
)

// Enum value maps for VsockKickFix.
var (
	VsockKickFix_name = map[int32]string{
		0: "VSOCK_KICK_FIX_UNSPECIFIED",
		1: "VSOCK_KICK_FIX_PRESENT",
		2: "VSOCK_KICK_FIX_ABSENT",
	}
	VsockKickFix_value = map[string]int32{
		"VSOCK_KICK_FIX_UNSPECIFIED": 0,
		"VSOCK_KICK_FIX_PRESENT":     1,
		"VSOCK_KICK_FIX_ABSENT":      2,
	}
)

func (x VsockKickFix) Enum() *VsockKickFix {
	p := new(VsockKickFix)
	*p = x
	return p
}

func (x VsockKickFix) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (VsockKickFix) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[0].Descriptor()
}

func (VsockKickFix) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[0]
}

func (x VsockKickFix) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use VsockKickFix.Descriptor instead.
func (VsockKickFix) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{0}
}

type VMState int32

const (
	VMState_VM_STATE_UNSPECIFIED VMState = 0
	VMState_VM_STATE_BOOTING     VMState = 1 // QEMU started, guest agent not answering yet
	VMState_VM_STATE_READY       VMState = 2 // guest agent answers; Exec and PutFile work
	VMState_VM_STATE_FAILED      VMState = 3 // boot failed or the VM died; see VM.error
	VMState_VM_STATE_STOPPING    VMState = 4 // StopVM in progress
	VMState_VM_STATE_STOPPED     VMState = 5 // no QEMU process; the disk is kept on this node
)

// Enum value maps for VMState.
var (
	VMState_name = map[int32]string{
		0: "VM_STATE_UNSPECIFIED",
		1: "VM_STATE_BOOTING",
		2: "VM_STATE_READY",
		3: "VM_STATE_FAILED",
		4: "VM_STATE_STOPPING",
		5: "VM_STATE_STOPPED",
	}
	VMState_value = map[string]int32{
		"VM_STATE_UNSPECIFIED": 0,
		"VM_STATE_BOOTING":     1,
		"VM_STATE_READY":       2,
		"VM_STATE_FAILED":      3,
		"VM_STATE_STOPPING":    4,
		"VM_STATE_STOPPED":     5,
	}
)

func (x VMState) Enum() *VMState {
	p := new(VMState)
	*p = x
	return p
}

func (x VMState) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (VMState) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[1].Descriptor()
}

func (VMState) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[1]
}

func (x VMState) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use VMState.Descriptor instead.
func (VMState) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{1}
}

type ProcessState int32

const (
	ProcessState_PROCESS_STATE_UNSPECIFIED ProcessState = 0
	ProcessState_PROCESS_STATE_RUNNING     ProcessState = 1
	ProcessState_PROCESS_STATE_EXITED      ProcessState = 2 // ended; exit is set
	ProcessState_PROCESS_STATE_LOST        ProcessState = 3 // ended without a recorded exit (VM stopped or died)
)

// Enum value maps for ProcessState.
var (
	ProcessState_name = map[int32]string{
		0: "PROCESS_STATE_UNSPECIFIED",
		1: "PROCESS_STATE_RUNNING",
		2: "PROCESS_STATE_EXITED",
		3: "PROCESS_STATE_LOST",
	}
	ProcessState_value = map[string]int32{
		"PROCESS_STATE_UNSPECIFIED": 0,
		"PROCESS_STATE_RUNNING":     1,
		"PROCESS_STATE_EXITED":      2,
		"PROCESS_STATE_LOST":        3,
	}
)

func (x ProcessState) Enum() *ProcessState {
	p := new(ProcessState)
	*p = x
	return p
}

func (x ProcessState) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (ProcessState) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[2].Descriptor()
}

func (ProcessState) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[2]
}

func (x ProcessState) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use ProcessState.Descriptor instead.
func (ProcessState) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{2}
}

type FileType int32

const (
	FileType_FILE_TYPE_UNSPECIFIED FileType = 0
	FileType_FILE_TYPE_REGULAR     FileType = 1
	FileType_FILE_TYPE_DIRECTORY   FileType = 2
	FileType_FILE_TYPE_OTHER       FileType = 3 // device, socket, fifo, or a dangling/escaping symlink
)

// Enum value maps for FileType.
var (
	FileType_name = map[int32]string{
		0: "FILE_TYPE_UNSPECIFIED",
		1: "FILE_TYPE_REGULAR",
		2: "FILE_TYPE_DIRECTORY",
		3: "FILE_TYPE_OTHER",
	}
	FileType_value = map[string]int32{
		"FILE_TYPE_UNSPECIFIED": 0,
		"FILE_TYPE_REGULAR":     1,
		"FILE_TYPE_DIRECTORY":   2,
		"FILE_TYPE_OTHER":       3,
	}
)

func (x FileType) Enum() *FileType {
	p := new(FileType)
	*p = x
	return p
}

func (x FileType) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (FileType) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[3].Descriptor()
}

func (FileType) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[3]
}

func (x FileType) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use FileType.Descriptor instead.
func (FileType) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{3}
}

type Protocol int32

const (
	Protocol_PROTOCOL_UNSPECIFIED Protocol = 0
	Protocol_PROTOCOL_TCP         Protocol = 1
	Protocol_PROTOCOL_UDP         Protocol = 2
)

// Enum value maps for Protocol.
var (
	Protocol_name = map[int32]string{
		0: "PROTOCOL_UNSPECIFIED",
		1: "PROTOCOL_TCP",
		2: "PROTOCOL_UDP",
	}
	Protocol_value = map[string]int32{
		"PROTOCOL_UNSPECIFIED": 0,
		"PROTOCOL_TCP":         1,
		"PROTOCOL_UDP":         2,
	}
)

func (x Protocol) Enum() *Protocol {
	p := new(Protocol)
	*p = x
	return p
}

func (x Protocol) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (Protocol) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[4].Descriptor()
}

func (Protocol) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[4]
}

func (x Protocol) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use Protocol.Descriptor instead.
func (Protocol) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{4}
}

// DesktopView is which screen EnsureDesktop starts.
type DesktopView int32

const (
	DesktopView_DESKTOP_VIEW_UNSPECIFIED DesktopView = 0 // DESKTOP
	DesktopView_DESKTOP_VIEW_DESKTOP     DesktopView = 1 // the full desktop (display :0)
	DesktopView_DESKTOP_VIEW_BROWSER     DesktopView = 2 // only Chromium, no clipboard (display :1)
)

// Enum value maps for DesktopView.
var (
	DesktopView_name = map[int32]string{
		0: "DESKTOP_VIEW_UNSPECIFIED",
		1: "DESKTOP_VIEW_DESKTOP",
		2: "DESKTOP_VIEW_BROWSER",
	}
	DesktopView_value = map[string]int32{
		"DESKTOP_VIEW_UNSPECIFIED": 0,
		"DESKTOP_VIEW_DESKTOP":     1,
		"DESKTOP_VIEW_BROWSER":     2,
	}
)

func (x DesktopView) Enum() *DesktopView {
	p := new(DesktopView)
	*p = x
	return p
}

func (x DesktopView) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (DesktopView) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[5].Descriptor()
}

func (DesktopView) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[5]
}

func (x DesktopView) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use DesktopView.Descriptor instead.
func (DesktopView) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{5}
}

type HealthState int32

const (
	HealthState_HEALTH_STATE_UNKNOWN  HealthState = 0 // not READY, or not probed yet
	HealthState_HEALTH_STATE_OK       HealthState = 1
	HealthState_HEALTH_STATE_DEGRADED HealthState = 2 // two probes in a row failed; see reason
)

// Enum value maps for HealthState.
var (
	HealthState_name = map[int32]string{
		0: "HEALTH_STATE_UNKNOWN",
		1: "HEALTH_STATE_OK",
		2: "HEALTH_STATE_DEGRADED",
	}
	HealthState_value = map[string]int32{
		"HEALTH_STATE_UNKNOWN":  0,
		"HEALTH_STATE_OK":       1,
		"HEALTH_STATE_DEGRADED": 2,
	}
)

func (x HealthState) Enum() *HealthState {
	p := new(HealthState)
	*p = x
	return p
}

func (x HealthState) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (HealthState) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[6].Descriptor()
}

func (HealthState) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[6]
}

func (x HealthState) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use HealthState.Descriptor instead.
func (HealthState) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{6}
}

type OutputStream int32

const (
	OutputStream_OUTPUT_STREAM_UNSPECIFIED OutputStream = 0
	OutputStream_OUTPUT_STREAM_STDOUT      OutputStream = 1
	OutputStream_OUTPUT_STREAM_STDERR      OutputStream = 2
)

// Enum value maps for OutputStream.
var (
	OutputStream_name = map[int32]string{
		0: "OUTPUT_STREAM_UNSPECIFIED",
		1: "OUTPUT_STREAM_STDOUT",
		2: "OUTPUT_STREAM_STDERR",
	}
	OutputStream_value = map[string]int32{
		"OUTPUT_STREAM_UNSPECIFIED": 0,
		"OUTPUT_STREAM_STDOUT":      1,
		"OUTPUT_STREAM_STDERR":      2,
	}
)

func (x OutputStream) Enum() *OutputStream {
	p := new(OutputStream)
	*p = x
	return p
}

func (x OutputStream) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (OutputStream) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[7].Descriptor()
}

func (OutputStream) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[7]
}

func (x OutputStream) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use OutputStream.Descriptor instead.
func (OutputStream) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{7}
}

// CommandStatus is how a captured command ended ("Command output" in the
// service says when each applies).
type CommandStatus int32

const (
	CommandStatus_COMMAND_STATUS_UNSPECIFIED CommandStatus = 0
	CommandStatus_COMMAND_STATUS_EXITED      CommandStatus = 1 // exit is set, also for a signal or a timeout
	CommandStatus_COMMAND_STATUS_KILLED      CommandStatus = 2 // the Exec's caller went away
	CommandStatus_COMMAND_STATUS_STOPPED     CommandStatus = 3 // the VM was stopped or deleted under it
	CommandStatus_COMMAND_STATUS_LOST        CommandStatus = 4 // nobody saw the end
)

// Enum value maps for CommandStatus.
var (
	CommandStatus_name = map[int32]string{
		0: "COMMAND_STATUS_UNSPECIFIED",
		1: "COMMAND_STATUS_EXITED",
		2: "COMMAND_STATUS_KILLED",
		3: "COMMAND_STATUS_STOPPED",
		4: "COMMAND_STATUS_LOST",
	}
	CommandStatus_value = map[string]int32{
		"COMMAND_STATUS_UNSPECIFIED": 0,
		"COMMAND_STATUS_EXITED":      1,
		"COMMAND_STATUS_KILLED":      2,
		"COMMAND_STATUS_STOPPED":     3,
		"COMMAND_STATUS_LOST":        4,
	}
)

func (x CommandStatus) Enum() *CommandStatus {
	p := new(CommandStatus)
	*p = x
	return p
}

func (x CommandStatus) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (CommandStatus) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[8].Descriptor()
}

func (CommandStatus) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[8]
}

func (x CommandStatus) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use CommandStatus.Descriptor instead.
func (CommandStatus) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{8}
}

type SkipReason int32

const (
	SkipReason_SKIP_REASON_UNSPECIFIED     SkipReason = 0
	SkipReason_SKIP_REASON_INVALID         SkipReason = 1 // empty, too long, NUL, or names /home/user itself
	SkipReason_SKIP_REASON_ABSOLUTE        SkipReason = 2
	SkipReason_SKIP_REASON_ESCAPES         SkipReason = 3 // leaves /home/user, by ".." or by a symlink
	SkipReason_SKIP_REASON_EXISTS          SkipReason = 4 // files: something of the user's is there
	SkipReason_SKIP_REASON_NOT_A_DIRECTORY SkipReason = 5 // a parent is not a directory
	SkipReason_SKIP_REASON_IS_A_DIRECTORY  SkipReason = 6 // scrub_paths: never removed
	SkipReason_SKIP_REASON_NOT_WRITABLE    SkipReason = 7 // read-only, full or failing file system
)

// Enum value maps for SkipReason.
var (
	SkipReason_name = map[int32]string{
		0: "SKIP_REASON_UNSPECIFIED",
		1: "SKIP_REASON_INVALID",
		2: "SKIP_REASON_ABSOLUTE",
		3: "SKIP_REASON_ESCAPES",
		4: "SKIP_REASON_EXISTS",
		5: "SKIP_REASON_NOT_A_DIRECTORY",
		6: "SKIP_REASON_IS_A_DIRECTORY",
		7: "SKIP_REASON_NOT_WRITABLE",
	}
	SkipReason_value = map[string]int32{
		"SKIP_REASON_UNSPECIFIED":     0,
		"SKIP_REASON_INVALID":         1,
		"SKIP_REASON_ABSOLUTE":        2,
		"SKIP_REASON_ESCAPES":         3,
		"SKIP_REASON_EXISTS":          4,
		"SKIP_REASON_NOT_A_DIRECTORY": 5,
		"SKIP_REASON_IS_A_DIRECTORY":  6,
		"SKIP_REASON_NOT_WRITABLE":    7,
	}
)

func (x SkipReason) Enum() *SkipReason {
	p := new(SkipReason)
	*p = x
	return p
}

func (x SkipReason) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (SkipReason) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[9].Descriptor()
}

func (SkipReason) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[9]
}

func (x SkipReason) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use SkipReason.Descriptor instead.
func (SkipReason) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{9}
}

// RestoredFrom is how a VM's boot began (VM.restored_from).
type RestoredFrom int32

const (
	RestoredFrom_RESTORED_FROM_UNSPECIFIED RestoredFrom = 0
	RestoredFrom_RESTORED_FROM_DISK        RestoredFrom = 1
	RestoredFrom_RESTORED_FROM_MEMORY      RestoredFrom = 2
)

// Enum value maps for RestoredFrom.
var (
	RestoredFrom_name = map[int32]string{
		0: "RESTORED_FROM_UNSPECIFIED",
		1: "RESTORED_FROM_DISK",
		2: "RESTORED_FROM_MEMORY",
	}
	RestoredFrom_value = map[string]int32{
		"RESTORED_FROM_UNSPECIFIED": 0,
		"RESTORED_FROM_DISK":        1,
		"RESTORED_FROM_MEMORY":      2,
	}
)

func (x RestoredFrom) Enum() *RestoredFrom {
	p := new(RestoredFrom)
	*p = x
	return p
}

func (x RestoredFrom) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (RestoredFrom) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[10].Descriptor()
}

func (RestoredFrom) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[10]
}

func (x RestoredFrom) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use RestoredFrom.Descriptor instead.
func (RestoredFrom) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{10}
}

// EntryKind is what an inspector entry is.
type EntryKind int32

const (
	EntryKind_ENTRY_KIND_UNSPECIFIED EntryKind = 0
	EntryKind_ENTRY_KIND_FILE        EntryKind = 1 // a regular file
	EntryKind_ENTRY_KIND_SYMLINK     EntryKind = 2 // a symlink, never followed
)

// Enum value maps for EntryKind.
var (
	EntryKind_name = map[int32]string{
		0: "ENTRY_KIND_UNSPECIFIED",
		1: "ENTRY_KIND_FILE",
		2: "ENTRY_KIND_SYMLINK",
	}
	EntryKind_value = map[string]int32{
		"ENTRY_KIND_UNSPECIFIED": 0,
		"ENTRY_KIND_FILE":        1,
		"ENTRY_KIND_SYMLINK":     2,
	}
)

func (x EntryKind) Enum() *EntryKind {
	p := new(EntryKind)
	*p = x
	return p
}

func (x EntryKind) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (EntryKind) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[11].Descriptor()
}

func (EntryKind) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[11]
}

func (x EntryKind) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use EntryKind.Descriptor instead.
func (EntryKind) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{11}
}

// InspectReason tells inspector errors with the same code apart. It travels
// in an InspectError in the gRPC status details.
type InspectReason int32

const (
	InspectReason_INSPECT_REASON_UNSPECIFIED       InspectReason = 0
	InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR InspectReason = 1 // NOT_FOUND
	InspectReason_INSPECT_REASON_NO_SUCH_PATH      InspectReason = 2 // NOT_FOUND
	InspectReason_INSPECT_REASON_BASE_IMAGE_FILE   InspectReason = 3 // FAILED_PRECONDITION
	InspectReason_INSPECT_REASON_IS_SYMLINK        InspectReason = 4 // FAILED_PRECONDITION
)

// Enum value maps for InspectReason.
var (
	InspectReason_name = map[int32]string{
		0: "INSPECT_REASON_UNSPECIFIED",
		1: "INSPECT_REASON_UNKNOWN_INSPECTOR",
		2: "INSPECT_REASON_NO_SUCH_PATH",
		3: "INSPECT_REASON_BASE_IMAGE_FILE",
		4: "INSPECT_REASON_IS_SYMLINK",
	}
	InspectReason_value = map[string]int32{
		"INSPECT_REASON_UNSPECIFIED":       0,
		"INSPECT_REASON_UNKNOWN_INSPECTOR": 1,
		"INSPECT_REASON_NO_SUCH_PATH":      2,
		"INSPECT_REASON_BASE_IMAGE_FILE":   3,
		"INSPECT_REASON_IS_SYMLINK":        4,
	}
)

func (x InspectReason) Enum() *InspectReason {
	p := new(InspectReason)
	*p = x
	return p
}

func (x InspectReason) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (InspectReason) Descriptor() protoreflect.EnumDescriptor {
	return file_bbraft_node_v1_node_proto_enumTypes[12].Descriptor()
}

func (InspectReason) Type() protoreflect.EnumType {
	return &file_bbraft_node_v1_node_proto_enumTypes[12]
}

func (x InspectReason) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use InspectReason.Descriptor instead.
func (InspectReason) EnumDescriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{12}
}

type InfoRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InfoRequest) Reset() {
	*x = InfoRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[0]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InfoRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InfoRequest) ProtoMessage() {}

func (x *InfoRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[0]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InfoRequest.ProtoReflect.Descriptor instead.
func (*InfoRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{0}
}

type InfoResponse struct {
	state  protoimpl.MessageState `protogen:"open.v1"`
	NodeId string                 `protobuf:"bytes,1,opt,name=node_id,json=nodeId,proto3" json:"node_id,omitempty"`
	// Total vCPU and memory offer after host reserve.
	Vcpus     uint32 `protobuf:"varint,2,opt,name=vcpus,proto3" json:"vcpus,omitempty"`
	MemoryMib uint64 `protobuf:"varint,3,opt,name=memory_mib,json=memoryMib,proto3" json:"memory_mib,omitempty"`
	// Disk still available to new sandboxes now, net of this node's own disk
	// reservations and capped by the node's offer.
	DiskFreeMib  uint64      `protobuf:"varint,4,opt,name=disk_free_mib,json=diskFreeMib,proto3" json:"disk_free_mib,omitempty"`
	CpuModel     string      `protobuf:"bytes,5,opt,name=cpu_model,json=cpuModel,proto3" json:"cpu_model,omitempty"`          // QEMU -cpu model, e.g. "Haswell-noTSX"
	QemuVersion  string      `protobuf:"bytes,6,opt,name=qemu_version,json=qemuVersion,proto3" json:"qemu_version,omitempty"` // e.g. "10.0.13"
	Images       []*Image    `protobuf:"bytes,7,rep,name=images,proto3" json:"images,omitempty"`
	Snapshots    []*Snapshot `protobuf:"bytes,8,rep,name=snapshots,proto3" json:"snapshots,omitempty"`
	DefaultImage string      `protobuf:"bytes,9,opt,name=default_image,json=defaultImage,proto3" json:"default_image,omitempty"`
	// Phase 2b: 0 = off; otherwise the node stops every running VM after this
	// many seconds without a server link (see the Phase 2b section above).
	SelfFenceSeconds uint32 `protobuf:"varint,10,opt,name=self_fence_seconds,json=selfFenceSeconds,proto3" json:"self_fence_seconds,omitempty"`
	// Phase 2b: manifest keys this node restored or wrote recently, most
	// recent first, at most 64. Their chunks are likely in its local cache.
	RecentManifests []string `protobuf:"bytes,11,rep,name=recent_manifests,json=recentManifests,proto3" json:"recent_manifests,omitempty"`
	// Phase 2b: whether CreateVM from_manifest restores lazily on this node.
	LazyRestore bool `protobuf:"varint,12,opt,name=lazy_restore,json=lazyRestore,proto3" json:"lazy_restore,omitempty"`
	// Phase 3 capabilities; false means the matching RPCs are UNIMPLEMENTED.
	PortStreams bool `protobuf:"varint,13,opt,name=port_streams,json=portStreams,proto3" json:"port_streams,omitempty"` // OpenPort (both localhost=false and true)
	GuestCalls  bool `protobuf:"varint,14,opt,name=guest_calls,json=guestCalls,proto3" json:"guest_calls,omitempty"`    // GuestCalls
	RawPorts    bool `protobuf:"varint,15,opt,name=raw_ports,json=rawPorts,proto3" json:"raw_ports,omitempty"`          // PublishPort, UnpublishPort
	Desktop     bool `protobuf:"varint,16,opt,name=desktop,proto3" json:"desktop,omitempty"`                            // EnsureDesktop (an image may still lack it)
	Health      bool `protobuf:"varint,17,opt,name=health,proto3" json:"health,omitempty"`                              // VM.health is probed
	// Phase 3: open OpenPort streams allowed per VM (RESOURCE_EXHAUSTED
	// above); 0 when port_streams is false.
	MaxPortStreamsPerVm uint32 `protobuf:"varint,18,opt,name=max_port_streams_per_vm,json=maxPortStreamsPerVm,proto3" json:"max_port_streams_per_vm,omitempty"`
	// Phase 4 capabilities; false means the matching RPCs are UNIMPLEMENTED
	// and the matching request fields are ignored.
	CommandOutput bool `protobuf:"varint,19,opt,name=command_output,json=commandOutput,proto3" json:"command_output,omitempty"` // Capture, CollectOutput, ReadCommandOutput
	Environment   bool `protobuf:"varint,20,opt,name=environment,proto3" json:"environment,omitempty"`                          // ApplyEnvironment, hold_ingress
	Processes     bool `protobuf:"varint,21,opt,name=processes,proto3" json:"processes,omitempty"`                              // ListProcesses, SandboxStats
	Erase         bool `protobuf:"varint,22,opt,name=erase,proto3" json:"erase,omitempty"`                                      // EraseSandbox, DropChunks
	// Phase 4: the last DropChunks epoch this node completed; 0 if none.
	CacheEpoch uint64 `protobuf:"varint,23,opt,name=cache_epoch,json=cacheEpoch,proto3" json:"cache_epoch,omitempty"`
	// Phase 4: disk space the output journals use now.
	JournalBytes uint64 `protobuf:"varint,24,opt,name=journal_bytes,json=journalBytes,proto3" json:"journal_bytes,omitempty"`
	// Phase 5 capabilities; false means the matching RPCs are UNIMPLEMENTED
	// and the matching request fields are ignored.
	MemorySnapshots bool `protobuf:"varint,25,opt,name=memory_snapshots,json=memorySnapshots,proto3" json:"memory_snapshots,omitempty"` // SuspendVM, DropMemory, StartVMRequest.memory
	// Phase 5: disk space the memory snapshots use now; disk_free_mib is net
	// of it.
	MemorySnapshotBytes uint64 `protobuf:"varint,26,opt,name=memory_snapshot_bytes,json=memorySnapshotBytes,proto3" json:"memory_snapshot_bytes,omitempty"`
	Assign              bool   `protobuf:"varint,27,opt,name=assign,proto3" json:"assign,omitempty"` // AssignVM, CreateVMRequest.pool, VM.pool
	// Phase 5: the public half of the node's memory key pair (X25519, 32
	// bytes), to which the server seals every MemoryKey for this node, and
	// its id (internal/memkey.KeyID). Empty without memory_snapshots. The pair
	// is made once per data directory and kept across restarts.
	MemoryKeyPublic []byte `protobuf:"bytes,28,opt,name=memory_key_public,json=memoryKeyPublic,proto3" json:"memory_key_public,omitempty"`
	MemoryKeyId     string `protobuf:"bytes,29,opt,name=memory_key_id,json=memoryKeyId,proto3" json:"memory_key_id,omitempty"`
	// Phase 7 capabilities; false means the matching RPCs are UNIMPLEMENTED
	// and the matching request fields are ignored.
	Inspector  bool `protobuf:"varint,30,opt,name=inspector,proto3" json:"inspector,omitempty"`                     // OpenInspector, CloseInspector, InspectTree, InspectRead
	FileSearch bool `protobuf:"varint,31,opt,name=file_search,json=fileSearch,proto3" json:"file_search,omitempty"` // SearchFiles, FindInFiles, ReplaceInFiles
	// Phase 7: inspectors the node holds at most at once (-node.inspectors-max);
	// 0 without inspector.
	InspectorsMax uint32 `protobuf:"varint,32,opt,name=inspectors_max,json=inspectorsMax,proto3" json:"inspectors_max,omitempty"`
	Logins        bool   `protobuf:"varint,33,opt,name=logins,proto3" json:"logins,omitempty"` // RemoveSSHKeys, ApplyEnvironmentRequest.wipe_creator_logins
	// Phase 6 (30-33 are another change's).
	DesktopViews bool `protobuf:"varint,34,opt,name=desktop_views,json=desktopViews,proto3" json:"desktop_views,omitempty"` // EnsureDesktopRequest.view and chrome_profile_dir honoured
	// Phase 7: SetSSHIngress and VM.ssh_ingress_closed. Without it a running
	// VM's SSH ingress cannot be closed: the server leaves it open (see
	// docs/node.md, "Closing the SSH ingress").
	SshIngress bool `protobuf:"varint,35,opt,name=ssh_ingress,json=sshIngress,proto3" json:"ssh_ingress,omitempty"`
	// Phase 7: the host kernel and whether its vhost_vsock has Linux commit
	// bb52825eddec ("vhost/vsock: re-scan TX virtqueue on device start", first
	// in Linux 7.4). Without it a guest can fall silent after a pause, and the
	// node fills its vsock ring to wake it (docs/node.md, "A guest that falls
	// silent after a pause"). Informational: no RPC depends on it.
	HostKernel   string       `protobuf:"bytes,36,opt,name=host_kernel,json=hostKernel,proto3" json:"host_kernel,omitempty"` // uname -r, e.g. "7.0.0-1021-aws"
	VsockKickFix VsockKickFix `protobuf:"varint,37,opt,name=vsock_kick_fix,json=vsockKickFix,proto3,enum=bbraft.node.v1.VsockKickFix" json:"vsock_kick_fix,omitempty"`
	// Phase 7: vsock ring fills since the node process started (all VMs), and
	// the times a silent guest was not filled because its VM had had its
	// fills for the hour. Both only grow while the process runs; a restart
	// starts them at 0.
	RingFills       uint64 `protobuf:"varint,38,opt,name=ring_fills,json=ringFills,proto3" json:"ring_fills,omitempty"`
	RingFillsCapped uint64 `protobuf:"varint,39,opt,name=ring_fills_capped,json=ringFillsCapped,proto3" json:"ring_fills_capped,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *InfoResponse) Reset() {
	*x = InfoResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[1]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InfoResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InfoResponse) ProtoMessage() {}

func (x *InfoResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[1]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InfoResponse.ProtoReflect.Descriptor instead.
func (*InfoResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{1}
}

func (x *InfoResponse) GetNodeId() string {
	if x != nil {
		return x.NodeId
	}
	return ""
}

func (x *InfoResponse) GetVcpus() uint32 {
	if x != nil {
		return x.Vcpus
	}
	return 0
}

func (x *InfoResponse) GetMemoryMib() uint64 {
	if x != nil {
		return x.MemoryMib
	}
	return 0
}

func (x *InfoResponse) GetDiskFreeMib() uint64 {
	if x != nil {
		return x.DiskFreeMib
	}
	return 0
}

func (x *InfoResponse) GetCpuModel() string {
	if x != nil {
		return x.CpuModel
	}
	return ""
}

func (x *InfoResponse) GetQemuVersion() string {
	if x != nil {
		return x.QemuVersion
	}
	return ""
}

func (x *InfoResponse) GetImages() []*Image {
	if x != nil {
		return x.Images
	}
	return nil
}

func (x *InfoResponse) GetSnapshots() []*Snapshot {
	if x != nil {
		return x.Snapshots
	}
	return nil
}

func (x *InfoResponse) GetDefaultImage() string {
	if x != nil {
		return x.DefaultImage
	}
	return ""
}

func (x *InfoResponse) GetSelfFenceSeconds() uint32 {
	if x != nil {
		return x.SelfFenceSeconds
	}
	return 0
}

func (x *InfoResponse) GetRecentManifests() []string {
	if x != nil {
		return x.RecentManifests
	}
	return nil
}

func (x *InfoResponse) GetLazyRestore() bool {
	if x != nil {
		return x.LazyRestore
	}
	return false
}

func (x *InfoResponse) GetPortStreams() bool {
	if x != nil {
		return x.PortStreams
	}
	return false
}

func (x *InfoResponse) GetGuestCalls() bool {
	if x != nil {
		return x.GuestCalls
	}
	return false
}

func (x *InfoResponse) GetRawPorts() bool {
	if x != nil {
		return x.RawPorts
	}
	return false
}

func (x *InfoResponse) GetDesktop() bool {
	if x != nil {
		return x.Desktop
	}
	return false
}

func (x *InfoResponse) GetHealth() bool {
	if x != nil {
		return x.Health
	}
	return false
}

func (x *InfoResponse) GetMaxPortStreamsPerVm() uint32 {
	if x != nil {
		return x.MaxPortStreamsPerVm
	}
	return 0
}

func (x *InfoResponse) GetCommandOutput() bool {
	if x != nil {
		return x.CommandOutput
	}
	return false
}

func (x *InfoResponse) GetEnvironment() bool {
	if x != nil {
		return x.Environment
	}
	return false
}

func (x *InfoResponse) GetProcesses() bool {
	if x != nil {
		return x.Processes
	}
	return false
}

func (x *InfoResponse) GetErase() bool {
	if x != nil {
		return x.Erase
	}
	return false
}

func (x *InfoResponse) GetCacheEpoch() uint64 {
	if x != nil {
		return x.CacheEpoch
	}
	return 0
}

func (x *InfoResponse) GetJournalBytes() uint64 {
	if x != nil {
		return x.JournalBytes
	}
	return 0
}

func (x *InfoResponse) GetMemorySnapshots() bool {
	if x != nil {
		return x.MemorySnapshots
	}
	return false
}

func (x *InfoResponse) GetMemorySnapshotBytes() uint64 {
	if x != nil {
		return x.MemorySnapshotBytes
	}
	return 0
}

func (x *InfoResponse) GetAssign() bool {
	if x != nil {
		return x.Assign
	}
	return false
}

func (x *InfoResponse) GetMemoryKeyPublic() []byte {
	if x != nil {
		return x.MemoryKeyPublic
	}
	return nil
}

func (x *InfoResponse) GetMemoryKeyId() string {
	if x != nil {
		return x.MemoryKeyId
	}
	return ""
}

func (x *InfoResponse) GetInspector() bool {
	if x != nil {
		return x.Inspector
	}
	return false
}

func (x *InfoResponse) GetFileSearch() bool {
	if x != nil {
		return x.FileSearch
	}
	return false
}

func (x *InfoResponse) GetInspectorsMax() uint32 {
	if x != nil {
		return x.InspectorsMax
	}
	return 0
}

func (x *InfoResponse) GetLogins() bool {
	if x != nil {
		return x.Logins
	}
	return false
}

func (x *InfoResponse) GetDesktopViews() bool {
	if x != nil {
		return x.DesktopViews
	}
	return false
}

func (x *InfoResponse) GetSshIngress() bool {
	if x != nil {
		return x.SshIngress
	}
	return false
}

func (x *InfoResponse) GetHostKernel() string {
	if x != nil {
		return x.HostKernel
	}
	return ""
}

func (x *InfoResponse) GetVsockKickFix() VsockKickFix {
	if x != nil {
		return x.VsockKickFix
	}
	return VsockKickFix_VSOCK_KICK_FIX_UNSPECIFIED
}

func (x *InfoResponse) GetRingFills() uint64 {
	if x != nil {
		return x.RingFills
	}
	return 0
}

func (x *InfoResponse) GetRingFillsCapped() uint64 {
	if x != nil {
		return x.RingFillsCapped
	}
	return 0
}

type Image struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Id            string                 `protobuf:"bytes,1,opt,name=id,proto3" json:"id,omitempty"` // version id, e.g. "ubuntu-24.04-v0"
	Sha256        string                 `protobuf:"bytes,2,opt,name=sha256,proto3" json:"sha256,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Image) Reset() {
	*x = Image{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[2]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Image) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Image) ProtoMessage() {}

func (x *Image) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[2]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Image.ProtoReflect.Descriptor instead.
func (*Image) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{2}
}

func (x *Image) GetId() string {
	if x != nil {
		return x.Id
	}
	return ""
}

func (x *Image) GetSha256() string {
	if x != nil {
		return x.Sha256
	}
	return ""
}

type Resources struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Vcpus         uint32                 `protobuf:"varint,1,opt,name=vcpus,proto3" json:"vcpus,omitempty"`
	MemoryMib     uint64                 `protobuf:"varint,2,opt,name=memory_mib,json=memoryMib,proto3" json:"memory_mib,omitempty"`
	DiskGib       uint64                 `protobuf:"varint,3,opt,name=disk_gib,json=diskGib,proto3" json:"disk_gib,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Resources) Reset() {
	*x = Resources{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[3]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Resources) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Resources) ProtoMessage() {}

func (x *Resources) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[3]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Resources.ProtoReflect.Descriptor instead.
func (*Resources) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{3}
}

func (x *Resources) GetVcpus() uint32 {
	if x != nil {
		return x.Vcpus
	}
	return 0
}

func (x *Resources) GetMemoryMib() uint64 {
	if x != nil {
		return x.MemoryMib
	}
	return 0
}

func (x *Resources) GetDiskGib() uint64 {
	if x != nil {
		return x.DiskGib
	}
	return 0
}

type CreateVMRequest struct {
	state        protoimpl.MessageState `protogen:"open.v1"`
	SandboxId    string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"` // bx_xxxxxxxx
	Resources    *Resources             `protobuf:"bytes,2,opt,name=resources,proto3" json:"resources,omitempty"`
	Image        string                 `protobuf:"bytes,3,opt,name=image,proto3" json:"image,omitempty"`                                                                       // empty: the node's default image
	FromSnapshot string                 `protobuf:"bytes,4,opt,name=from_snapshot,json=fromSnapshot,proto3" json:"from_snapshot,omitempty"`                                     // empty: a fresh disk from the image
	Env          map[string]string      `protobuf:"bytes,5,rep,name=env,proto3" json:"env,omitempty" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"` // set for every Exec (Exec's own env wins)
	Hostname     string                 `protobuf:"bytes,6,opt,name=hostname,proto3" json:"hostname,omitempty"`
	// Phase 2: an object-store manifest key (snapformat.ManifestKey) to restore
	// the disk from, on the manifest's image (image must then be empty or the
	// same, else INVALID_ARGUMENT). Exclusive with from_snapshot
	// (INVALID_ARGUMENT). NOT_FOUND when the manifest does not exist,
	// FAILED_PRECONDITION when its image is not on this node. resources.disk_gib
	// smaller than the manifest's disk is INVALID_ARGUMENT; larger grows it.
	FromManifest string `protobuf:"bytes,7,opt,name=from_manifest,json=fromManifest,proto3" json:"from_manifest,omitempty"`
	// Phase 2b: chunk indexes (snapformat Entry.Index) to fetch first, in this
	// order (a read order recorded by an earlier restore of the same manifest,
	// VM.hydration.read_order). Only with from_manifest (else
	// INVALID_ARGUMENT). An index that is not one of the manifest's entries, or
	// a repeated index, is INVALID_ARGUMENT; at most 65536 entries.
	// It changes only the fetch order, never the data.
	PrefetchChunks []uint32 `protobuf:"varint,8,rep,packed,name=prefetch_chunks,json=prefetchChunks,proto3" json:"prefetch_chunks,omitempty"`
	// Phase 2b: restore the whole disk before READY (the Phase 2a behaviour),
	// so the VM is hydrated at READY. Only with from_manifest (else
	// INVALID_ARGUMENT). A node without lazy support always restores eagerly.
	Eager bool `protobuf:"varint,9,opt,name=eager,proto3" json:"eager,omitempty"`
	// Phase 4: no SSH connection from outside reaches the VM until
	// ApplyEnvironment with open_ingress (VM.ingress_held). It holds from
	// before the guest boots and across node restarts and ResetVM, and fails
	// closed. AddSSHKey works meanwhile. Only SSH is held: every other way in
	// (OpenPort, PublishPort, Exec) is a call the server makes or not. Ignored
	// for a VM that already exists.
	HoldIngress bool `protobuf:"varint,10,opt,name=hold_ingress,json=holdIngress,proto3" json:"hold_ingress,omitempty"`
	// Phase 5: a VM for the warm pool (see "Warm pool" in the service): it
	// holds its ingress as with hold_ingress, has no hostname, and is
	// VM.pool until AssignVM. With a hostname: INVALID_ARGUMENT. Ignored for a
	// VM that already exists, and by a node without InfoResponse.assign.
	Pool bool `protobuf:"varint,11,opt,name=pool,proto3" json:"pool,omitempty"`
	// Phase 5: the guest's machine id, 32 lowercase hex digits, not all zeros
	// (otherwise INVALID_ARGUMENT). The server chooses it at random per
	// sandbox and sends the same value for every CreateVM of that sandbox, on
	// any node (a restore, a move after node loss); a fork gets a new one.
	// The node keeps it with the VM and passes it to the guest at every boot
	// (systemd.machine_id=), so systemd writes it to /etc/machine-id before
	// any unit starts. Empty: no machine id is passed and the guest keeps the
	// one on its disk (VMs from before Phase 5). Not secret, but never
	// derived from the sandbox id. Ignored for a VM that already exists, and
	// by a node without InfoResponse.assign (it passes none).
	MachineId     string `protobuf:"bytes,12,opt,name=machine_id,json=machineId,proto3" json:"machine_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CreateVMRequest) Reset() {
	*x = CreateVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[4]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CreateVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CreateVMRequest) ProtoMessage() {}

func (x *CreateVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[4]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CreateVMRequest.ProtoReflect.Descriptor instead.
func (*CreateVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{4}
}

func (x *CreateVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *CreateVMRequest) GetResources() *Resources {
	if x != nil {
		return x.Resources
	}
	return nil
}

func (x *CreateVMRequest) GetImage() string {
	if x != nil {
		return x.Image
	}
	return ""
}

func (x *CreateVMRequest) GetFromSnapshot() string {
	if x != nil {
		return x.FromSnapshot
	}
	return ""
}

func (x *CreateVMRequest) GetEnv() map[string]string {
	if x != nil {
		return x.Env
	}
	return nil
}

func (x *CreateVMRequest) GetHostname() string {
	if x != nil {
		return x.Hostname
	}
	return ""
}

func (x *CreateVMRequest) GetFromManifest() string {
	if x != nil {
		return x.FromManifest
	}
	return ""
}

func (x *CreateVMRequest) GetPrefetchChunks() []uint32 {
	if x != nil {
		return x.PrefetchChunks
	}
	return nil
}

func (x *CreateVMRequest) GetEager() bool {
	if x != nil {
		return x.Eager
	}
	return false
}

func (x *CreateVMRequest) GetHoldIngress() bool {
	if x != nil {
		return x.HoldIngress
	}
	return false
}

func (x *CreateVMRequest) GetPool() bool {
	if x != nil {
		return x.Pool
	}
	return false
}

func (x *CreateVMRequest) GetMachineId() string {
	if x != nil {
		return x.MachineId
	}
	return ""
}

type VM struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	SandboxId       string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	State           VMState                `protobuf:"varint,2,opt,name=state,proto3,enum=bbraft.node.v1.VMState" json:"state,omitempty"`
	Image           string                 `protobuf:"bytes,3,opt,name=image,proto3" json:"image,omitempty"`
	FromSnapshot    string                 `protobuf:"bytes,4,opt,name=from_snapshot,json=fromSnapshot,proto3" json:"from_snapshot,omitempty"`
	Resources       *Resources             `protobuf:"bytes,5,opt,name=resources,proto3" json:"resources,omitempty"`
	CreatedAtUnixMs int64                  `protobuf:"varint,6,opt,name=created_at_unix_ms,json=createdAtUnixMs,proto3" json:"created_at_unix_ms,omitempty"`
	Error           string                 `protobuf:"bytes,7,opt,name=error,proto3" json:"error,omitempty"` // why FAILED
	// When the VM last became READY (CreateVM or StartVM); 0 if never.
	StartedAtUnixMs int64  `protobuf:"varint,8,opt,name=started_at_unix_ms,json=startedAtUnixMs,proto3" json:"started_at_unix_ms,omitempty"`
	FromManifest    string `protobuf:"bytes,9,opt,name=from_manifest,json=fromManifest,proto3" json:"from_manifest,omitempty"` // Phase 2: as in CreateVMRequest
	// Phase 2: whether the disk is fully local. Always set. A VM not created
	// from a manifest is hydrated from the start. In Phase 2a restores are
	// eager, so a READY VM is always hydrated; Phase 2b makes them lazy.
	Hydration *Hydration `protobuf:"bytes,10,opt,name=hydration,proto3" json:"hydration,omitempty"`
	// Phase 2b: when the node's self-fence stopped this VM (it is then
	// STOPPED with its disk kept); 0 otherwise. StartVM clears it.
	FencedAtUnixMs int64 `protobuf:"varint,11,opt,name=fenced_at_unix_ms,json=fencedAtUnixMs,proto3" json:"fenced_at_unix_ms,omitempty"`
	// Phase 3: the VM's raw port publications (PublishPort), sorted by
	// protocol then guest_port. Empty unless READY.
	PublishedPorts []*PublishedPort `protobuf:"bytes,12,rep,name=published_ports,json=publishedPorts,proto3" json:"published_ports,omitempty"`
	// Phase 3: the node's view of the VM's health. Set when
	// InfoResponse.health is true; state UNKNOWN for any VM not READY.
	Health *Health `protobuf:"bytes,13,opt,name=health,proto3" json:"health,omitempty"`
	// Phase 4: the environment revision in force (ApplyEnvironment); 0 when
	// none is, and for any VM not READY.
	EnvironmentRevision uint64 `protobuf:"varint,14,opt,name=environment_revision,json=environmentRevision,proto3" json:"environment_revision,omitempty"`
	// Phase 4: SSH ingress is held (hold_ingress). False for a STOPPED VM: the
	// next StartVM decides anew.
	IngressHeld bool `protobuf:"varint,15,opt,name=ingress_held,json=ingressHeld,proto3" json:"ingress_held,omitempty"`
	// Phase 5: the memory snapshot this STOPPED VM holds (SuspendVM); unset
	// when it holds none, and for any VM that is not STOPPED.
	Memory *MemorySnapshot `protobuf:"bytes,16,opt,name=memory,proto3" json:"memory,omitempty"`
	// Phase 5: why the VM's RAM was not kept or not used, for the latest of: a
	// SuspendVM that kept none, a StartVM with memory that booted the disk, a
	// snapshot the node erased by itself. Empty after a SuspendVM that kept the
	// RAM, after a memory resume, and when none of these happened. DropMemory,
	// DeleteVM and EraseSandbox do not set it. Values:
	//   SuspendVM: "failed" (the VM was FAILED), "hydrating" (its disk is not
	//     all local yet), "nested_kvm" (the guest uses KVM), "no_space" (disk
	//     or the node's memory snapshot budget), "no_key" (key_id is not the
	//     node's current one, or the sealed key does not open), "guest" (the
	//     guest agent could not prepare, or predates it), "save_failed" (the
	//     save itself);
	//   StartVM: "missing" (no snapshot with that memory_id), "resources"
	//     (other vCPUs, memory or disk size), "version" (QEMU, CPU model,
	//     machine type or the node's key pair changed, or key_id is not the
	//     node's current one), "epoch" (the disk changed since), "corrupt"
	//     (the sealed key does not open, or the file failed authentication:
	//     wrong key, cut or altered), "load_failed" (QEMU did not load it),
	//     "guest" (the guest agent did not finish its resume);
	//   the node by itself: "version" (at its start, also for a lost or
	//     replaced key pair), "interrupted" (a node restart cut a load).
	// A node may add values; the server shows an unknown one as it is.
	MemoryRefused string `protobuf:"bytes,17,opt,name=memory_refused,json=memoryRefused,proto3" json:"memory_refused,omitempty"`
	// Phase 5: how the VM's current or last boot began: MEMORY after a StartVM
	// that resumed from a memory snapshot, DISK after any other boot. Kept
	// while the VM is STOPPED; UNSPECIFIED for a node without
	// InfoResponse.memory_snapshots.
	RestoredFrom RestoredFrom `protobuf:"varint,18,opt,name=restored_from,json=restoredFrom,proto3,enum=bbraft.node.v1.RestoredFrom" json:"restored_from,omitempty"`
	// Phase 5: created with CreateVMRequest.pool and not assigned yet
	// (AssignVM). Kept across StopVM, StartVM and node restarts.
	Pool bool `protobuf:"varint,19,opt,name=pool,proto3" json:"pool,omitempty"`
	// Phase 7: a SetSSHIngress closed the SSH ingress and none opened it since.
	// Kept across StopVM, StartVM and node restarts; false on a node without
	// InfoResponse.ssh_ingress.
	SshIngressClosed bool `protobuf:"varint,20,opt,name=ssh_ingress_closed,json=sshIngressClosed,proto3" json:"ssh_ingress_closed,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *VM) Reset() {
	*x = VM{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[5]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *VM) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*VM) ProtoMessage() {}

func (x *VM) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[5]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use VM.ProtoReflect.Descriptor instead.
func (*VM) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{5}
}

func (x *VM) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *VM) GetState() VMState {
	if x != nil {
		return x.State
	}
	return VMState_VM_STATE_UNSPECIFIED
}

func (x *VM) GetImage() string {
	if x != nil {
		return x.Image
	}
	return ""
}

func (x *VM) GetFromSnapshot() string {
	if x != nil {
		return x.FromSnapshot
	}
	return ""
}

func (x *VM) GetResources() *Resources {
	if x != nil {
		return x.Resources
	}
	return nil
}

func (x *VM) GetCreatedAtUnixMs() int64 {
	if x != nil {
		return x.CreatedAtUnixMs
	}
	return 0
}

func (x *VM) GetError() string {
	if x != nil {
		return x.Error
	}
	return ""
}

func (x *VM) GetStartedAtUnixMs() int64 {
	if x != nil {
		return x.StartedAtUnixMs
	}
	return 0
}

func (x *VM) GetFromManifest() string {
	if x != nil {
		return x.FromManifest
	}
	return ""
}

func (x *VM) GetHydration() *Hydration {
	if x != nil {
		return x.Hydration
	}
	return nil
}

func (x *VM) GetFencedAtUnixMs() int64 {
	if x != nil {
		return x.FencedAtUnixMs
	}
	return 0
}

func (x *VM) GetPublishedPorts() []*PublishedPort {
	if x != nil {
		return x.PublishedPorts
	}
	return nil
}

func (x *VM) GetHealth() *Health {
	if x != nil {
		return x.Health
	}
	return nil
}

func (x *VM) GetEnvironmentRevision() uint64 {
	if x != nil {
		return x.EnvironmentRevision
	}
	return 0
}

func (x *VM) GetIngressHeld() bool {
	if x != nil {
		return x.IngressHeld
	}
	return false
}

func (x *VM) GetMemory() *MemorySnapshot {
	if x != nil {
		return x.Memory
	}
	return nil
}

func (x *VM) GetMemoryRefused() string {
	if x != nil {
		return x.MemoryRefused
	}
	return ""
}

func (x *VM) GetRestoredFrom() RestoredFrom {
	if x != nil {
		return x.RestoredFrom
	}
	return RestoredFrom_RESTORED_FROM_UNSPECIFIED
}

func (x *VM) GetPool() bool {
	if x != nil {
		return x.Pool
	}
	return false
}

func (x *VM) GetSshIngressClosed() bool {
	if x != nil {
		return x.SshIngressClosed
	}
	return false
}

// Hydration is how much of a restored disk is local. Rules: hydrated never
// goes back to false for a VM; chunks_done <= chunks_total; hydrated implies
// chunks_done == chunks_total and hydrated_at_unix_ms != 0. chunks_total
// counts the manifest's data entries (zero entries need nothing). A VM not
// created from a manifest, or created eager, is hydrated at READY with an
// empty, final read_order.
type Hydration struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	Hydrated         bool                   `protobuf:"varint,1,opt,name=hydrated,proto3" json:"hydrated,omitempty"`
	HydratedAtUnixMs int64                  `protobuf:"varint,2,opt,name=hydrated_at_unix_ms,json=hydratedAtUnixMs,proto3" json:"hydrated_at_unix_ms,omitempty"` // 0 while not hydrated
	ChunksDone       uint64                 `protobuf:"varint,3,opt,name=chunks_done,json=chunksDone,proto3" json:"chunks_done,omitempty"`                       // of the manifest's chunks, local so far
	ChunksTotal      uint64                 `protobuf:"varint,4,opt,name=chunks_total,json=chunksTotal,proto3" json:"chunks_total,omitempty"`
	// Phase 2b: chunk indexes (snapformat Entry.Index) of the manifest's data
	// entries in the order the guest first read them after a lazy restore,
	// without repeats, at most 4096. Only guest reads count, not the
	// background copy.
	ReadOrder []uint32 `protobuf:"varint,5,rep,packed,name=read_order,json=readOrder,proto3" json:"read_order,omitempty"`
	// Phase 2b: recording ended (hydrated, or the node's recording window
	// passed); read_order no longer changes.
	ReadOrderFinal bool `protobuf:"varint,6,opt,name=read_order_final,json=readOrderFinal,proto3" json:"read_order_final,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *Hydration) Reset() {
	*x = Hydration{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[6]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Hydration) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Hydration) ProtoMessage() {}

func (x *Hydration) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[6]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Hydration.ProtoReflect.Descriptor instead.
func (*Hydration) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{6}
}

func (x *Hydration) GetHydrated() bool {
	if x != nil {
		return x.Hydrated
	}
	return false
}

func (x *Hydration) GetHydratedAtUnixMs() int64 {
	if x != nil {
		return x.HydratedAtUnixMs
	}
	return 0
}

func (x *Hydration) GetChunksDone() uint64 {
	if x != nil {
		return x.ChunksDone
	}
	return 0
}

func (x *Hydration) GetChunksTotal() uint64 {
	if x != nil {
		return x.ChunksTotal
	}
	return 0
}

func (x *Hydration) GetReadOrder() []uint32 {
	if x != nil {
		return x.ReadOrder
	}
	return nil
}

func (x *Hydration) GetReadOrderFinal() bool {
	if x != nil {
		return x.ReadOrderFinal
	}
	return false
}

type GetVMRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetVMRequest) Reset() {
	*x = GetVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[7]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetVMRequest) ProtoMessage() {}

func (x *GetVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[7]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetVMRequest.ProtoReflect.Descriptor instead.
func (*GetVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{7}
}

func (x *GetVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

type ListVMsRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListVMsRequest) Reset() {
	*x = ListVMsRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[8]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListVMsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListVMsRequest) ProtoMessage() {}

func (x *ListVMsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[8]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListVMsRequest.ProtoReflect.Descriptor instead.
func (*ListVMsRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{8}
}

type ListVMsResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Vms           []*VM                  `protobuf:"bytes,1,rep,name=vms,proto3" json:"vms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListVMsResponse) Reset() {
	*x = ListVMsResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[9]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListVMsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListVMsResponse) ProtoMessage() {}

func (x *ListVMsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[9]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListVMsResponse.ProtoReflect.Descriptor instead.
func (*ListVMsResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{9}
}

func (x *ListVMsResponse) GetVms() []*VM {
	if x != nil {
		return x.Vms
	}
	return nil
}

type DeleteVMRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteVMRequest) Reset() {
	*x = DeleteVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[10]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteVMRequest) ProtoMessage() {}

func (x *DeleteVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[10]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteVMRequest.ProtoReflect.Descriptor instead.
func (*DeleteVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{10}
}

func (x *DeleteVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

type DeleteVMResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteVMResponse) Reset() {
	*x = DeleteVMResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[11]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteVMResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteVMResponse) ProtoMessage() {}

func (x *DeleteVMResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[11]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteVMResponse.ProtoReflect.Descriptor instead.
func (*DeleteVMResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{11}
}

type ExecRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Command   string                 `protobuf:"bytes,2,opt,name=command,proto3" json:"command,omitempty"` // run by bash -lc
	// Relative to /home/user, or absolute. Empty: /home/user.
	Cwd string            `protobuf:"bytes,3,opt,name=cwd,proto3" json:"cwd,omitempty"`
	Env map[string]string `protobuf:"bytes,4,rep,name=env,proto3" json:"env,omitempty" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"`
	// 0: no limit. On expiry the process group is killed and exit.timed_out set.
	TimeoutSeconds uint32 `protobuf:"varint,5,opt,name=timeout_seconds,json=timeoutSeconds,proto3" json:"timeout_seconds,omitempty"`
	// Phase 4: names the command's journal; needed with capture.enabled,
	// ignored without. 1 to 64 characters of [A-Za-z0-9_-] (else
	// INVALID_ARGUMENT), chosen by the server, unique per sandbox and never
	// reused, not even for a retry. While the node holds a journal with this
	// id, Exec is ALREADY_EXISTS whatever the request says: a command never
	// runs twice under one id. A call that fails before the command starts
	// leaves no journal and no events.
	CommandId     string   `protobuf:"bytes,6,opt,name=command_id,json=commandId,proto3" json:"command_id,omitempty"`
	Capture       *Capture `protobuf:"bytes,7,opt,name=capture,proto3" json:"capture,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExecRequest) Reset() {
	*x = ExecRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[12]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExecRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExecRequest) ProtoMessage() {}

func (x *ExecRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[12]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExecRequest.ProtoReflect.Descriptor instead.
func (*ExecRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{12}
}

func (x *ExecRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ExecRequest) GetCommand() string {
	if x != nil {
		return x.Command
	}
	return ""
}

func (x *ExecRequest) GetCwd() string {
	if x != nil {
		return x.Cwd
	}
	return ""
}

func (x *ExecRequest) GetEnv() map[string]string {
	if x != nil {
		return x.Env
	}
	return nil
}

func (x *ExecRequest) GetTimeoutSeconds() uint32 {
	if x != nil {
		return x.TimeoutSeconds
	}
	return 0
}

func (x *ExecRequest) GetCommandId() string {
	if x != nil {
		return x.CommandId
	}
	return ""
}

func (x *ExecRequest) GetCapture() *Capture {
	if x != nil {
		return x.Capture
	}
	return nil
}

// Capture says whether and how much of a command's output the node keeps
// (Phase 4, "Command output" in the service).
type Capture struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// false or no Capture: no journal, no events, nothing on the node's disk.
	Enabled bool `protobuf:"varint,1,opt,name=enabled,proto3" json:"enabled,omitempty"`
	// Keep only the bytes of each stream below this offset; the rest is one
	// gap. The command and its live output go on. 0: no cap.
	MaxStreamBytes uint64 `protobuf:"varint,2,opt,name=max_stream_bytes,json=maxStreamBytes,proto3" json:"max_stream_bytes,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *Capture) Reset() {
	*x = Capture{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[13]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Capture) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Capture) ProtoMessage() {}

func (x *Capture) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[13]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Capture.ProtoReflect.Descriptor instead.
func (*Capture) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{13}
}

func (x *Capture) GetEnabled() bool {
	if x != nil {
		return x.Enabled
	}
	return false
}

func (x *Capture) GetMaxStreamBytes() uint64 {
	if x != nil {
		return x.MaxStreamBytes
	}
	return 0
}

type ExecEvent struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Event:
	//
	//	*ExecEvent_Started_
	//	*ExecEvent_Stdout
	//	*ExecEvent_Stderr
	//	*ExecEvent_Exit_
	Event         isExecEvent_Event `protobuf_oneof:"event"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExecEvent) Reset() {
	*x = ExecEvent{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[14]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExecEvent) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExecEvent) ProtoMessage() {}

func (x *ExecEvent) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[14]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExecEvent.ProtoReflect.Descriptor instead.
func (*ExecEvent) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{14}
}

func (x *ExecEvent) GetEvent() isExecEvent_Event {
	if x != nil {
		return x.Event
	}
	return nil
}

func (x *ExecEvent) GetStarted() *ExecEvent_Started {
	if x != nil {
		if x, ok := x.Event.(*ExecEvent_Started_); ok {
			return x.Started
		}
	}
	return nil
}

func (x *ExecEvent) GetStdout() []byte {
	if x != nil {
		if x, ok := x.Event.(*ExecEvent_Stdout); ok {
			return x.Stdout
		}
	}
	return nil
}

func (x *ExecEvent) GetStderr() []byte {
	if x != nil {
		if x, ok := x.Event.(*ExecEvent_Stderr); ok {
			return x.Stderr
		}
	}
	return nil
}

func (x *ExecEvent) GetExit() *ExecEvent_Exit {
	if x != nil {
		if x, ok := x.Event.(*ExecEvent_Exit_); ok {
			return x.Exit
		}
	}
	return nil
}

type isExecEvent_Event interface {
	isExecEvent_Event()
}

type ExecEvent_Started_ struct {
	Started *ExecEvent_Started `protobuf:"bytes,1,opt,name=started,proto3,oneof"`
}

type ExecEvent_Stdout struct {
	Stdout []byte `protobuf:"bytes,2,opt,name=stdout,proto3,oneof"`
}

type ExecEvent_Stderr struct {
	Stderr []byte `protobuf:"bytes,3,opt,name=stderr,proto3,oneof"`
}

type ExecEvent_Exit_ struct {
	Exit *ExecEvent_Exit `protobuf:"bytes,4,opt,name=exit,proto3,oneof"`
}

func (*ExecEvent_Started_) isExecEvent_Event() {}

func (*ExecEvent_Stdout) isExecEvent_Event() {}

func (*ExecEvent_Stderr) isExecEvent_Event() {}

func (*ExecEvent_Exit_) isExecEvent_Event() {}

type PutFileRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Part:
	//
	//	*PutFileRequest_Header_
	//	*PutFileRequest_Data
	Part          isPutFileRequest_Part `protobuf_oneof:"part"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PutFileRequest) Reset() {
	*x = PutFileRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[15]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PutFileRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PutFileRequest) ProtoMessage() {}

func (x *PutFileRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[15]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PutFileRequest.ProtoReflect.Descriptor instead.
func (*PutFileRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{15}
}

func (x *PutFileRequest) GetPart() isPutFileRequest_Part {
	if x != nil {
		return x.Part
	}
	return nil
}

func (x *PutFileRequest) GetHeader() *PutFileRequest_Header {
	if x != nil {
		if x, ok := x.Part.(*PutFileRequest_Header_); ok {
			return x.Header
		}
	}
	return nil
}

func (x *PutFileRequest) GetData() []byte {
	if x != nil {
		if x, ok := x.Part.(*PutFileRequest_Data); ok {
			return x.Data
		}
	}
	return nil
}

type isPutFileRequest_Part interface {
	isPutFileRequest_Part()
}

type PutFileRequest_Header_ struct {
	Header *PutFileRequest_Header `protobuf:"bytes,1,opt,name=header,proto3,oneof"`
}

type PutFileRequest_Data struct {
	Data []byte `protobuf:"bytes,2,opt,name=data,proto3,oneof"`
}

func (*PutFileRequest_Header_) isPutFileRequest_Part() {}

func (*PutFileRequest_Data) isPutFileRequest_Part() {}

type PutFileResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Path          string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"` // canonical absolute path
	Size          int64                  `protobuf:"varint,2,opt,name=size,proto3" json:"size,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PutFileResponse) Reset() {
	*x = PutFileResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[16]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PutFileResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PutFileResponse) ProtoMessage() {}

func (x *PutFileResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[16]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PutFileResponse.ProtoReflect.Descriptor instead.
func (*PutFileResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{16}
}

func (x *PutFileResponse) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *PutFileResponse) GetSize() int64 {
	if x != nil {
		return x.Size
	}
	return 0
}

type SaveSnapshotRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	SnapshotId    string                 `protobuf:"bytes,2,opt,name=snapshot_id,json=snapshotId,proto3" json:"snapshot_id,omitempty"` // chosen by the server, unique per node
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SaveSnapshotRequest) Reset() {
	*x = SaveSnapshotRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[17]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SaveSnapshotRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SaveSnapshotRequest) ProtoMessage() {}

func (x *SaveSnapshotRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[17]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SaveSnapshotRequest.ProtoReflect.Descriptor instead.
func (*SaveSnapshotRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{17}
}

func (x *SaveSnapshotRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *SaveSnapshotRequest) GetSnapshotId() string {
	if x != nil {
		return x.SnapshotId
	}
	return ""
}

type Snapshot struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	SnapshotId      string                 `protobuf:"bytes,1,opt,name=snapshot_id,json=snapshotId,proto3" json:"snapshot_id,omitempty"`
	SourceSandboxId string                 `protobuf:"bytes,2,opt,name=source_sandbox_id,json=sourceSandboxId,proto3" json:"source_sandbox_id,omitempty"`
	Image           string                 `protobuf:"bytes,3,opt,name=image,proto3" json:"image,omitempty"`
	SizeBytes       int64                  `protobuf:"varint,4,opt,name=size_bytes,json=sizeBytes,proto3" json:"size_bytes,omitempty"`
	CreatedAtUnixMs int64                  `protobuf:"varint,5,opt,name=created_at_unix_ms,json=createdAtUnixMs,proto3" json:"created_at_unix_ms,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *Snapshot) Reset() {
	*x = Snapshot{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[18]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Snapshot) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Snapshot) ProtoMessage() {}

func (x *Snapshot) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[18]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Snapshot.ProtoReflect.Descriptor instead.
func (*Snapshot) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{18}
}

func (x *Snapshot) GetSnapshotId() string {
	if x != nil {
		return x.SnapshotId
	}
	return ""
}

func (x *Snapshot) GetSourceSandboxId() string {
	if x != nil {
		return x.SourceSandboxId
	}
	return ""
}

func (x *Snapshot) GetImage() string {
	if x != nil {
		return x.Image
	}
	return ""
}

func (x *Snapshot) GetSizeBytes() int64 {
	if x != nil {
		return x.SizeBytes
	}
	return 0
}

func (x *Snapshot) GetCreatedAtUnixMs() int64 {
	if x != nil {
		return x.CreatedAtUnixMs
	}
	return 0
}

type DeleteSnapshotRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SnapshotId    string                 `protobuf:"bytes,1,opt,name=snapshot_id,json=snapshotId,proto3" json:"snapshot_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteSnapshotRequest) Reset() {
	*x = DeleteSnapshotRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[19]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteSnapshotRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteSnapshotRequest) ProtoMessage() {}

func (x *DeleteSnapshotRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[19]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteSnapshotRequest.ProtoReflect.Descriptor instead.
func (*DeleteSnapshotRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{19}
}

func (x *DeleteSnapshotRequest) GetSnapshotId() string {
	if x != nil {
		return x.SnapshotId
	}
	return ""
}

type DeleteSnapshotResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteSnapshotResponse) Reset() {
	*x = DeleteSnapshotResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[20]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteSnapshotResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteSnapshotResponse) ProtoMessage() {}

func (x *DeleteSnapshotResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[20]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteSnapshotResponse.ProtoReflect.Descriptor instead.
func (*DeleteSnapshotResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{20}
}

type StopVMRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	GraceSeconds  uint32                 `protobuf:"varint,2,opt,name=grace_seconds,json=graceSeconds,proto3" json:"grace_seconds,omitempty"` // 0: the node's default (30 s)
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StopVMRequest) Reset() {
	*x = StopVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[21]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StopVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StopVMRequest) ProtoMessage() {}

func (x *StopVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[21]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use StopVMRequest.ProtoReflect.Descriptor instead.
func (*StopVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{21}
}

func (x *StopVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *StopVMRequest) GetGraceSeconds() uint32 {
	if x != nil {
		return x.GraceSeconds
	}
	return 0
}

type StartVMRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Resources *Resources             `protobuf:"bytes,2,opt,name=resources,proto3" json:"resources,omitempty"`                                                               // unset: unchanged
	Env       map[string]string      `protobuf:"bytes,3,rep,name=env,proto3" json:"env,omitempty" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"` // replaces the VM's env
	// Empty: unchanged. Phase 5: a pool VM (VM.pool) gets its hostname only
	// through AssignVM, so a StartVM of a STOPPED pool VM with a hostname is
	// INVALID_ARGUMENT (nothing starts).
	Hostname string `protobuf:"bytes,4,opt,name=hostname,proto3" json:"hostname,omitempty"`
	// Phase 4: as CreateVMRequest.hold_ingress, for this boot. Ignored when the
	// VM is already READY or BOOTING. Phase 5: a pool VM boots with its
	// ingress held whatever this says, until AssignVM and ApplyEnvironment.
	HoldIngress bool `protobuf:"varint,5,opt,name=hold_ingress,json=holdIngress,proto3" json:"hold_ingress,omitempty"`
	// Phase 5: resume from this memory snapshot (StartVM). Ignored when the VM
	// is already READY or BOOTING, and by a node without
	// InfoResponse.memory_snapshots.
	Memory        *MemoryKey `protobuf:"bytes,6,opt,name=memory,proto3" json:"memory,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StartVMRequest) Reset() {
	*x = StartVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[22]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StartVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StartVMRequest) ProtoMessage() {}

func (x *StartVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[22]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use StartVMRequest.ProtoReflect.Descriptor instead.
func (*StartVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{22}
}

func (x *StartVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *StartVMRequest) GetResources() *Resources {
	if x != nil {
		return x.Resources
	}
	return nil
}

func (x *StartVMRequest) GetEnv() map[string]string {
	if x != nil {
		return x.Env
	}
	return nil
}

func (x *StartVMRequest) GetHostname() string {
	if x != nil {
		return x.Hostname
	}
	return ""
}

func (x *StartVMRequest) GetHoldIngress() bool {
	if x != nil {
		return x.HoldIngress
	}
	return false
}

func (x *StartVMRequest) GetMemory() *MemoryKey {
	if x != nil {
		return x.Memory
	}
	return nil
}

type Process struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	ProcessId uint32                 `protobuf:"varint,1,opt,name=process_id,json=processId,proto3" json:"process_id,omitempty"`
	Pid       int32                  `protobuf:"varint,2,opt,name=pid,proto3" json:"pid,omitempty"` // guest pid of the process group leader
	State     ProcessState           `protobuf:"varint,3,opt,name=state,proto3,enum=bbraft.node.v1.ProcessState" json:"state,omitempty"`
	// Set when EXITED, with ExecEvent.Exit's meaning (exit_code unset when a
	// signal ended it; timed_out is always false here).
	Exit             *ExecEvent_Exit `protobuf:"bytes,4,opt,name=exit,proto3" json:"exit,omitempty"`
	Command          string          `protobuf:"bytes,5,opt,name=command,proto3" json:"command,omitempty"`
	Cwd              string          `protobuf:"bytes,6,opt,name=cwd,proto3" json:"cwd,omitempty"` // canonical absolute working directory
	StartedAtUnixMs  int64           `protobuf:"varint,7,opt,name=started_at_unix_ms,json=startedAtUnixMs,proto3" json:"started_at_unix_ms,omitempty"`
	FinishedAtUnixMs int64           `protobuf:"varint,8,opt,name=finished_at_unix_ms,json=finishedAtUnixMs,proto3" json:"finished_at_unix_ms,omitempty"` // 0 while RUNNING or when LOST
	StdoutSize       int64           `protobuf:"varint,9,opt,name=stdout_size,json=stdoutSize,proto3" json:"stdout_size,omitempty"`                       // bytes written to the stdout log so far
	StderrSize       int64           `protobuf:"varint,10,opt,name=stderr_size,json=stderrSize,proto3" json:"stderr_size,omitempty"`
	LogPath          string          `protobuf:"bytes,11,opt,name=log_path,json=logPath,proto3" json:"log_path,omitempty"`            // absolute guest path of the stdout log
	ErrLogPath       string          `protobuf:"bytes,12,opt,name=err_log_path,json=errLogPath,proto3" json:"err_log_path,omitempty"` // absolute guest path of the stderr log
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *Process) Reset() {
	*x = Process{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[23]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Process) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Process) ProtoMessage() {}

func (x *Process) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[23]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Process.ProtoReflect.Descriptor instead.
func (*Process) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{23}
}

func (x *Process) GetProcessId() uint32 {
	if x != nil {
		return x.ProcessId
	}
	return 0
}

func (x *Process) GetPid() int32 {
	if x != nil {
		return x.Pid
	}
	return 0
}

func (x *Process) GetState() ProcessState {
	if x != nil {
		return x.State
	}
	return ProcessState_PROCESS_STATE_UNSPECIFIED
}

func (x *Process) GetExit() *ExecEvent_Exit {
	if x != nil {
		return x.Exit
	}
	return nil
}

func (x *Process) GetCommand() string {
	if x != nil {
		return x.Command
	}
	return ""
}

func (x *Process) GetCwd() string {
	if x != nil {
		return x.Cwd
	}
	return ""
}

func (x *Process) GetStartedAtUnixMs() int64 {
	if x != nil {
		return x.StartedAtUnixMs
	}
	return 0
}

func (x *Process) GetFinishedAtUnixMs() int64 {
	if x != nil {
		return x.FinishedAtUnixMs
	}
	return 0
}

func (x *Process) GetStdoutSize() int64 {
	if x != nil {
		return x.StdoutSize
	}
	return 0
}

func (x *Process) GetStderrSize() int64 {
	if x != nil {
		return x.StderrSize
	}
	return 0
}

func (x *Process) GetLogPath() string {
	if x != nil {
		return x.LogPath
	}
	return ""
}

func (x *Process) GetErrLogPath() string {
	if x != nil {
		return x.ErrLogPath
	}
	return ""
}

type StartProcessRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	ProcessId uint32                 `protobuf:"varint,2,opt,name=process_id,json=processId,proto3" json:"process_id,omitempty"`                                             // >= 1, chosen by the server
	Command   string                 `protobuf:"bytes,3,opt,name=command,proto3" json:"command,omitempty"`                                                                   // run by bash -lc
	Cwd       string                 `protobuf:"bytes,4,opt,name=cwd,proto3" json:"cwd,omitempty"`                                                                           // as ExecRequest.cwd
	Env       map[string]string      `protobuf:"bytes,5,rep,name=env,proto3" json:"env,omitempty" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"` // merged over the VM's env, like Exec
	// Phase 4: as ExecRequest.command_id, but StartProcess stays idempotent:
	// the same process_id with the same command_id returns the process. While
	// the node holds the journal of either one, a command_id used with another
	// process_id or command text, or a captured process_id sent with another
	// command_id, is ALREADY_EXISTS. Once the journal is gone only process_id
	// counts, as before.
	CommandId     string   `protobuf:"bytes,6,opt,name=command_id,json=commandId,proto3" json:"command_id,omitempty"`
	Capture       *Capture `protobuf:"bytes,7,opt,name=capture,proto3" json:"capture,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StartProcessRequest) Reset() {
	*x = StartProcessRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[24]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StartProcessRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StartProcessRequest) ProtoMessage() {}

func (x *StartProcessRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[24]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use StartProcessRequest.ProtoReflect.Descriptor instead.
func (*StartProcessRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{24}
}

func (x *StartProcessRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *StartProcessRequest) GetProcessId() uint32 {
	if x != nil {
		return x.ProcessId
	}
	return 0
}

func (x *StartProcessRequest) GetCommand() string {
	if x != nil {
		return x.Command
	}
	return ""
}

func (x *StartProcessRequest) GetCwd() string {
	if x != nil {
		return x.Cwd
	}
	return ""
}

func (x *StartProcessRequest) GetEnv() map[string]string {
	if x != nil {
		return x.Env
	}
	return nil
}

func (x *StartProcessRequest) GetCommandId() string {
	if x != nil {
		return x.CommandId
	}
	return ""
}

func (x *StartProcessRequest) GetCapture() *Capture {
	if x != nil {
		return x.Capture
	}
	return nil
}

// GetProcessRequest selects a window of each log.
//
// Without an offset for a stream, the window is the last limit_bytes of
// that log (truncated set when the log is longer). With an offset, it is
// the bytes from that offset, at most limit_bytes (more set when the log
// goes on). Offsets past the end return no data at the log's end.
type GetProcessRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	ProcessId     uint32                 `protobuf:"varint,2,opt,name=process_id,json=processId,proto3" json:"process_id,omitempty"`
	StdoutOffset  *int64                 `protobuf:"varint,3,opt,name=stdout_offset,json=stdoutOffset,proto3,oneof" json:"stdout_offset,omitempty"`
	StderrOffset  *int64                 `protobuf:"varint,4,opt,name=stderr_offset,json=stderrOffset,proto3,oneof" json:"stderr_offset,omitempty"`
	LimitBytes    uint32                 `protobuf:"varint,5,opt,name=limit_bytes,json=limitBytes,proto3" json:"limit_bytes,omitempty"` // per stream; 0: 1 MiB; at most 8 MiB (INVALID_ARGUMENT above)
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetProcessRequest) Reset() {
	*x = GetProcessRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[25]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetProcessRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetProcessRequest) ProtoMessage() {}

func (x *GetProcessRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[25]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetProcessRequest.ProtoReflect.Descriptor instead.
func (*GetProcessRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{25}
}

func (x *GetProcessRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *GetProcessRequest) GetProcessId() uint32 {
	if x != nil {
		return x.ProcessId
	}
	return 0
}

func (x *GetProcessRequest) GetStdoutOffset() int64 {
	if x != nil && x.StdoutOffset != nil {
		return *x.StdoutOffset
	}
	return 0
}

func (x *GetProcessRequest) GetStderrOffset() int64 {
	if x != nil && x.StderrOffset != nil {
		return *x.StderrOffset
	}
	return 0
}

func (x *GetProcessRequest) GetLimitBytes() uint32 {
	if x != nil {
		return x.LimitBytes
	}
	return 0
}

type ProcessOutput struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	Process         *Process               `protobuf:"bytes,1,opt,name=process,proto3" json:"process,omitempty"`
	Stdout          []byte                 `protobuf:"bytes,2,opt,name=stdout,proto3" json:"stdout,omitempty"`
	Stderr          []byte                 `protobuf:"bytes,3,opt,name=stderr,proto3" json:"stderr,omitempty"`
	StdoutOffset    int64                  `protobuf:"varint,4,opt,name=stdout_offset,json=stdoutOffset,proto3" json:"stdout_offset,omitempty"` // log offset of the first returned stdout byte
	StderrOffset    int64                  `protobuf:"varint,5,opt,name=stderr_offset,json=stderrOffset,proto3" json:"stderr_offset,omitempty"`
	StdoutTruncated bool                   `protobuf:"varint,6,opt,name=stdout_truncated,json=stdoutTruncated,proto3" json:"stdout_truncated,omitempty"` // tail mode: earlier output was left out
	StderrTruncated bool                   `protobuf:"varint,7,opt,name=stderr_truncated,json=stderrTruncated,proto3" json:"stderr_truncated,omitempty"`
	More            bool                   `protobuf:"varint,8,opt,name=more,proto3" json:"more,omitempty"` // offset mode: either log has bytes after the window
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *ProcessOutput) Reset() {
	*x = ProcessOutput{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[26]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ProcessOutput) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ProcessOutput) ProtoMessage() {}

func (x *ProcessOutput) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[26]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ProcessOutput.ProtoReflect.Descriptor instead.
func (*ProcessOutput) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{26}
}

func (x *ProcessOutput) GetProcess() *Process {
	if x != nil {
		return x.Process
	}
	return nil
}

func (x *ProcessOutput) GetStdout() []byte {
	if x != nil {
		return x.Stdout
	}
	return nil
}

func (x *ProcessOutput) GetStderr() []byte {
	if x != nil {
		return x.Stderr
	}
	return nil
}

func (x *ProcessOutput) GetStdoutOffset() int64 {
	if x != nil {
		return x.StdoutOffset
	}
	return 0
}

func (x *ProcessOutput) GetStderrOffset() int64 {
	if x != nil {
		return x.StderrOffset
	}
	return 0
}

func (x *ProcessOutput) GetStdoutTruncated() bool {
	if x != nil {
		return x.StdoutTruncated
	}
	return false
}

func (x *ProcessOutput) GetStderrTruncated() bool {
	if x != nil {
		return x.StderrTruncated
	}
	return false
}

func (x *ProcessOutput) GetMore() bool {
	if x != nil {
		return x.More
	}
	return false
}

type AttachProcessRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	ProcessId     uint32                 `protobuf:"varint,2,opt,name=process_id,json=processId,proto3" json:"process_id,omitempty"`
	StdoutOffset  int64                  `protobuf:"varint,3,opt,name=stdout_offset,json=stdoutOffset,proto3" json:"stdout_offset,omitempty"`
	StderrOffset  int64                  `protobuf:"varint,4,opt,name=stderr_offset,json=stderrOffset,proto3" json:"stderr_offset,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AttachProcessRequest) Reset() {
	*x = AttachProcessRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[27]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AttachProcessRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AttachProcessRequest) ProtoMessage() {}

func (x *AttachProcessRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[27]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AttachProcessRequest.ProtoReflect.Descriptor instead.
func (*AttachProcessRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{27}
}

func (x *AttachProcessRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *AttachProcessRequest) GetProcessId() uint32 {
	if x != nil {
		return x.ProcessId
	}
	return 0
}

func (x *AttachProcessRequest) GetStdoutOffset() int64 {
	if x != nil {
		return x.StdoutOffset
	}
	return 0
}

func (x *AttachProcessRequest) GetStderrOffset() int64 {
	if x != nil {
		return x.StderrOffset
	}
	return 0
}

type ProcessEvent struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Event:
	//
	//	*ProcessEvent_Attached_
	//	*ProcessEvent_Stdout
	//	*ProcessEvent_Stderr
	//	*ProcessEvent_Exit
	Event         isProcessEvent_Event `protobuf_oneof:"event"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ProcessEvent) Reset() {
	*x = ProcessEvent{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[28]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ProcessEvent) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ProcessEvent) ProtoMessage() {}

func (x *ProcessEvent) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[28]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ProcessEvent.ProtoReflect.Descriptor instead.
func (*ProcessEvent) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{28}
}

func (x *ProcessEvent) GetEvent() isProcessEvent_Event {
	if x != nil {
		return x.Event
	}
	return nil
}

func (x *ProcessEvent) GetAttached() *ProcessEvent_Attached {
	if x != nil {
		if x, ok := x.Event.(*ProcessEvent_Attached_); ok {
			return x.Attached
		}
	}
	return nil
}

func (x *ProcessEvent) GetStdout() *ProcessEvent_Chunk {
	if x != nil {
		if x, ok := x.Event.(*ProcessEvent_Stdout); ok {
			return x.Stdout
		}
	}
	return nil
}

func (x *ProcessEvent) GetStderr() *ProcessEvent_Chunk {
	if x != nil {
		if x, ok := x.Event.(*ProcessEvent_Stderr); ok {
			return x.Stderr
		}
	}
	return nil
}

func (x *ProcessEvent) GetExit() *Process {
	if x != nil {
		if x, ok := x.Event.(*ProcessEvent_Exit); ok {
			return x.Exit
		}
	}
	return nil
}

type isProcessEvent_Event interface {
	isProcessEvent_Event()
}

type ProcessEvent_Attached_ struct {
	Attached *ProcessEvent_Attached `protobuf:"bytes,1,opt,name=attached,proto3,oneof"`
}

type ProcessEvent_Stdout struct {
	Stdout *ProcessEvent_Chunk `protobuf:"bytes,2,opt,name=stdout,proto3,oneof"`
}

type ProcessEvent_Stderr struct {
	Stderr *ProcessEvent_Chunk `protobuf:"bytes,3,opt,name=stderr,proto3,oneof"`
}

type ProcessEvent_Exit struct {
	Exit *Process `protobuf:"bytes,4,opt,name=exit,proto3,oneof"` // the final process record; the last message
}

func (*ProcessEvent_Attached_) isProcessEvent_Event() {}

func (*ProcessEvent_Stdout) isProcessEvent_Event() {}

func (*ProcessEvent_Stderr) isProcessEvent_Event() {}

func (*ProcessEvent_Exit) isProcessEvent_Event() {}

type KillProcessRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	ProcessId     uint32                 `protobuf:"varint,2,opt,name=process_id,json=processId,proto3" json:"process_id,omitempty"`
	GraceSeconds  uint32                 `protobuf:"varint,3,opt,name=grace_seconds,json=graceSeconds,proto3" json:"grace_seconds,omitempty"` // 0: 5 s
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KillProcessRequest) Reset() {
	*x = KillProcessRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[29]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KillProcessRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KillProcessRequest) ProtoMessage() {}

func (x *KillProcessRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[29]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use KillProcessRequest.ProtoReflect.Descriptor instead.
func (*KillProcessRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{29}
}

func (x *KillProcessRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *KillProcessRequest) GetProcessId() uint32 {
	if x != nil {
		return x.ProcessId
	}
	return 0
}

func (x *KillProcessRequest) GetGraceSeconds() uint32 {
	if x != nil {
		return x.GraceSeconds
	}
	return 0
}

type KillProcessResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Process       *Process               `protobuf:"bytes,1,opt,name=process,proto3" json:"process,omitempty"`    // final state
	Signaled      bool                   `protobuf:"varint,2,opt,name=signaled,proto3" json:"signaled,omitempty"` // false when it had already ended
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KillProcessResponse) Reset() {
	*x = KillProcessResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[30]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KillProcessResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KillProcessResponse) ProtoMessage() {}

func (x *KillProcessResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[30]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use KillProcessResponse.ProtoReflect.Descriptor instead.
func (*KillProcessResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{30}
}

func (x *KillProcessResponse) GetProcess() *Process {
	if x != nil {
		return x.Process
	}
	return nil
}

func (x *KillProcessResponse) GetSignaled() bool {
	if x != nil {
		return x.Signaled
	}
	return false
}

// FileInfo describes a path. is_symlink reports the entry itself (lstat).
// For a symlink whose target resolves inside the allowed roots, type, size
// and mode describe the target; otherwise they describe the link (type
// OTHER).
type FileInfo struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	Path             string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"` // canonical absolute path of the entry (not the target)
	Name             string                 `protobuf:"bytes,2,opt,name=name,proto3" json:"name,omitempty"` // last path element
	Type             FileType               `protobuf:"varint,3,opt,name=type,proto3,enum=bbraft.node.v1.FileType" json:"type,omitempty"`
	IsSymlink        bool                   `protobuf:"varint,4,opt,name=is_symlink,json=isSymlink,proto3" json:"is_symlink,omitempty"`
	Size             int64                  `protobuf:"varint,5,opt,name=size,proto3" json:"size,omitempty"`
	Mode             uint32                 `protobuf:"varint,6,opt,name=mode,proto3" json:"mode,omitempty"` // permission bits incl. setuid/setgid/sticky (0o7777)
	ModifiedAtUnixMs int64                  `protobuf:"varint,7,opt,name=modified_at_unix_ms,json=modifiedAtUnixMs,proto3" json:"modified_at_unix_ms,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *FileInfo) Reset() {
	*x = FileInfo{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[31]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FileInfo) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FileInfo) ProtoMessage() {}

func (x *FileInfo) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[31]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FileInfo.ProtoReflect.Descriptor instead.
func (*FileInfo) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{31}
}

func (x *FileInfo) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *FileInfo) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *FileInfo) GetType() FileType {
	if x != nil {
		return x.Type
	}
	return FileType_FILE_TYPE_UNSPECIFIED
}

func (x *FileInfo) GetIsSymlink() bool {
	if x != nil {
		return x.IsSymlink
	}
	return false
}

func (x *FileInfo) GetSize() int64 {
	if x != nil {
		return x.Size
	}
	return 0
}

func (x *FileInfo) GetMode() uint32 {
	if x != nil {
		return x.Mode
	}
	return 0
}

func (x *FileInfo) GetModifiedAtUnixMs() int64 {
	if x != nil {
		return x.ModifiedAtUnixMs
	}
	return 0
}

type ReadFileRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	MaxBytes      int64                  `protobuf:"varint,3,opt,name=max_bytes,json=maxBytes,proto3" json:"max_bytes,omitempty"` // 0: no limit
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReadFileRequest) Reset() {
	*x = ReadFileRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[32]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReadFileRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReadFileRequest) ProtoMessage() {}

func (x *ReadFileRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[32]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReadFileRequest.ProtoReflect.Descriptor instead.
func (*ReadFileRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{32}
}

func (x *ReadFileRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ReadFileRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *ReadFileRequest) GetMaxBytes() int64 {
	if x != nil {
		return x.MaxBytes
	}
	return 0
}

type ReadFileResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Part:
	//
	//	*ReadFileResponse_Info
	//	*ReadFileResponse_Data
	Part          isReadFileResponse_Part `protobuf_oneof:"part"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReadFileResponse) Reset() {
	*x = ReadFileResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[33]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReadFileResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReadFileResponse) ProtoMessage() {}

func (x *ReadFileResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[33]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReadFileResponse.ProtoReflect.Descriptor instead.
func (*ReadFileResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{33}
}

func (x *ReadFileResponse) GetPart() isReadFileResponse_Part {
	if x != nil {
		return x.Part
	}
	return nil
}

func (x *ReadFileResponse) GetInfo() *FileInfo {
	if x != nil {
		if x, ok := x.Part.(*ReadFileResponse_Info); ok {
			return x.Info
		}
	}
	return nil
}

func (x *ReadFileResponse) GetData() []byte {
	if x != nil {
		if x, ok := x.Part.(*ReadFileResponse_Data); ok {
			return x.Data
		}
	}
	return nil
}

type isReadFileResponse_Part interface {
	isReadFileResponse_Part()
}

type ReadFileResponse_Info struct {
	Info *FileInfo `protobuf:"bytes,1,opt,name=info,proto3,oneof"` // first message
}

type ReadFileResponse_Data struct {
	Data []byte `protobuf:"bytes,2,opt,name=data,proto3,oneof"`
}

func (*ReadFileResponse_Info) isReadFileResponse_Part() {}

func (*ReadFileResponse_Data) isReadFileResponse_Part() {}

type StatFileRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StatFileRequest) Reset() {
	*x = StatFileRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[34]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StatFileRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StatFileRequest) ProtoMessage() {}

func (x *StatFileRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[34]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use StatFileRequest.ProtoReflect.Descriptor instead.
func (*StatFileRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{34}
}

func (x *StatFileRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *StatFileRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

type ListFilesRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	Limit         uint32                 `protobuf:"varint,3,opt,name=limit,proto3" json:"limit,omitempty"` // 0: 1000; at most 10000 (INVALID_ARGUMENT above)
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListFilesRequest) Reset() {
	*x = ListFilesRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[35]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListFilesRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListFilesRequest) ProtoMessage() {}

func (x *ListFilesRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[35]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListFilesRequest.ProtoReflect.Descriptor instead.
func (*ListFilesRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{35}
}

func (x *ListFilesRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ListFilesRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *ListFilesRequest) GetLimit() uint32 {
	if x != nil {
		return x.Limit
	}
	return 0
}

type ListFilesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Path          string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"` // canonical absolute directory path
	Entries       []*FileInfo            `protobuf:"bytes,2,rep,name=entries,proto3" json:"entries,omitempty"`
	Truncated     bool                   `protobuf:"varint,3,opt,name=truncated,proto3" json:"truncated,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListFilesResponse) Reset() {
	*x = ListFilesResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[36]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListFilesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListFilesResponse) ProtoMessage() {}

func (x *ListFilesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[36]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListFilesResponse.ProtoReflect.Descriptor instead.
func (*ListFilesResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{36}
}

func (x *ListFilesResponse) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *ListFilesResponse) GetEntries() []*FileInfo {
	if x != nil {
		return x.Entries
	}
	return nil
}

func (x *ListFilesResponse) GetTruncated() bool {
	if x != nil {
		return x.Truncated
	}
	return false
}

type DeleteFileRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	Recursive     bool                   `protobuf:"varint,3,opt,name=recursive,proto3" json:"recursive,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteFileRequest) Reset() {
	*x = DeleteFileRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[37]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteFileRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteFileRequest) ProtoMessage() {}

func (x *DeleteFileRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[37]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteFileRequest.ProtoReflect.Descriptor instead.
func (*DeleteFileRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{37}
}

func (x *DeleteFileRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *DeleteFileRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *DeleteFileRequest) GetRecursive() bool {
	if x != nil {
		return x.Recursive
	}
	return false
}

type DeleteFileResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Path          string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"` // canonical absolute path
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteFileResponse) Reset() {
	*x = DeleteFileResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[38]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteFileResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteFileResponse) ProtoMessage() {}

func (x *DeleteFileResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[38]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteFileResponse.ProtoReflect.Descriptor instead.
func (*DeleteFileResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{38}
}

func (x *DeleteFileResponse) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

type MakeDirRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	Mode          uint32                 `protobuf:"varint,3,opt,name=mode,proto3" json:"mode,omitempty"` // 0: 0755
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *MakeDirRequest) Reset() {
	*x = MakeDirRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[39]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *MakeDirRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*MakeDirRequest) ProtoMessage() {}

func (x *MakeDirRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[39]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use MakeDirRequest.ProtoReflect.Descriptor instead.
func (*MakeDirRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{39}
}

func (x *MakeDirRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *MakeDirRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *MakeDirRequest) GetMode() uint32 {
	if x != nil {
		return x.Mode
	}
	return 0
}

type MoveFileRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Source        string                 `protobuf:"bytes,2,opt,name=source,proto3" json:"source,omitempty"`
	Destination   string                 `protobuf:"bytes,3,opt,name=destination,proto3" json:"destination,omitempty"`
	Overwrite     bool                   `protobuf:"varint,4,opt,name=overwrite,proto3" json:"overwrite,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *MoveFileRequest) Reset() {
	*x = MoveFileRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[40]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *MoveFileRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*MoveFileRequest) ProtoMessage() {}

func (x *MoveFileRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[40]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use MoveFileRequest.ProtoReflect.Descriptor instead.
func (*MoveFileRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{40}
}

func (x *MoveFileRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *MoveFileRequest) GetSource() string {
	if x != nil {
		return x.Source
	}
	return ""
}

func (x *MoveFileRequest) GetDestination() string {
	if x != nil {
		return x.Destination
	}
	return ""
}

func (x *MoveFileRequest) GetOverwrite() bool {
	if x != nil {
		return x.Overwrite
	}
	return false
}

type MoveFileResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Source        string                 `protobuf:"bytes,1,opt,name=source,proto3" json:"source,omitempty"` // canonical absolute paths
	Destination   string                 `protobuf:"bytes,2,opt,name=destination,proto3" json:"destination,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *MoveFileResponse) Reset() {
	*x = MoveFileResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[41]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *MoveFileResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*MoveFileResponse) ProtoMessage() {}

func (x *MoveFileResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[41]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use MoveFileResponse.ProtoReflect.Descriptor instead.
func (*MoveFileResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{41}
}

func (x *MoveFileResponse) GetSource() string {
	if x != nil {
		return x.Source
	}
	return ""
}

func (x *MoveFileResponse) GetDestination() string {
	if x != nil {
		return x.Destination
	}
	return ""
}

type ChmodFileRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	Mode          uint32                 `protobuf:"varint,3,opt,name=mode,proto3" json:"mode,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ChmodFileRequest) Reset() {
	*x = ChmodFileRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[42]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ChmodFileRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ChmodFileRequest) ProtoMessage() {}

func (x *ChmodFileRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[42]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ChmodFileRequest.ProtoReflect.Descriptor instead.
func (*ChmodFileRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{42}
}

func (x *ChmodFileRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ChmodFileRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *ChmodFileRequest) GetMode() uint32 {
	if x != nil {
		return x.Mode
	}
	return 0
}

type AddSSHKeyRequest struct {
	state              protoimpl.MessageState `protogen:"open.v1"`
	SandboxId          string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	PublicKey          string                 `protobuf:"bytes,2,opt,name=public_key,json=publicKey,proto3" json:"public_key,omitempty"` // one authorized_keys line: type, base64, optional comment
	DenyPortForwarding bool                   `protobuf:"varint,3,opt,name=deny_port_forwarding,json=denyPortForwarding,proto3" json:"deny_port_forwarding,omitempty"`
	unknownFields      protoimpl.UnknownFields
	sizeCache          protoimpl.SizeCache
}

func (x *AddSSHKeyRequest) Reset() {
	*x = AddSSHKeyRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[43]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AddSSHKeyRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AddSSHKeyRequest) ProtoMessage() {}

func (x *AddSSHKeyRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[43]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AddSSHKeyRequest.ProtoReflect.Descriptor instead.
func (*AddSSHKeyRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{43}
}

func (x *AddSSHKeyRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *AddSSHKeyRequest) GetPublicKey() string {
	if x != nil {
		return x.PublicKey
	}
	return ""
}

func (x *AddSSHKeyRequest) GetDenyPortForwarding() bool {
	if x != nil {
		return x.DenyPortForwarding
	}
	return false
}

type SSHAccess struct {
	state   protoimpl.MessageState `protogen:"open.v1"`
	User    string                 `protobuf:"bytes,1,opt,name=user,proto3" json:"user,omitempty"` // "user"
	Host    string                 `protobuf:"bytes,2,opt,name=host,proto3" json:"host,omitempty"` // address to connect to
	Port    uint32                 `protobuf:"varint,3,opt,name=port,proto3" json:"port,omitempty"`
	HostKey string                 `protobuf:"bytes,4,opt,name=host_key,json=hostKey,proto3" json:"host_key,omitempty"` // the guest's ed25519 host public key, OpenSSH format
	// deny_port_forwarding was asked for and holds.
	PortForwardingDenied bool `protobuf:"varint,5,opt,name=port_forwarding_denied,json=portForwardingDenied,proto3" json:"port_forwarding_denied,omitempty"`
	unknownFields        protoimpl.UnknownFields
	sizeCache            protoimpl.SizeCache
}

func (x *SSHAccess) Reset() {
	*x = SSHAccess{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[44]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SSHAccess) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SSHAccess) ProtoMessage() {}

func (x *SSHAccess) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[44]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SSHAccess.ProtoReflect.Descriptor instead.
func (*SSHAccess) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{44}
}

func (x *SSHAccess) GetUser() string {
	if x != nil {
		return x.User
	}
	return ""
}

func (x *SSHAccess) GetHost() string {
	if x != nil {
		return x.Host
	}
	return ""
}

func (x *SSHAccess) GetPort() uint32 {
	if x != nil {
		return x.Port
	}
	return 0
}

func (x *SSHAccess) GetHostKey() string {
	if x != nil {
		return x.HostKey
	}
	return ""
}

func (x *SSHAccess) GetPortForwardingDenied() bool {
	if x != nil {
		return x.PortForwardingDenied
	}
	return false
}

type SnapshotVMRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	// The chain this generation belongs to (a UUID string chosen by the
	// server) and its position in it (0 = the chain's base).
	ChainId    string `protobuf:"bytes,2,opt,name=chain_id,json=chainId,proto3" json:"chain_id,omitempty"`
	Generation uint32 `protobuf:"varint,3,opt,name=generation,proto3" json:"generation,omitempty"`
	// Freeze the guest's file systems for the cut (default). false: crash
	// consistent only, for a guest that does not answer.
	Freeze        *bool `protobuf:"varint,4,opt,name=freeze,proto3,oneof" json:"freeze,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SnapshotVMRequest) Reset() {
	*x = SnapshotVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[45]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SnapshotVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SnapshotVMRequest) ProtoMessage() {}

func (x *SnapshotVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[45]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SnapshotVMRequest.ProtoReflect.Descriptor instead.
func (*SnapshotVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{45}
}

func (x *SnapshotVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *SnapshotVMRequest) GetChainId() string {
	if x != nil {
		return x.ChainId
	}
	return ""
}

func (x *SnapshotVMRequest) GetGeneration() uint32 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *SnapshotVMRequest) GetFreeze() bool {
	if x != nil && x.Freeze != nil {
		return *x.Freeze
	}
	return false
}

// Generation describes one written manifest.
type Generation struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	ManifestKey     string                 `protobuf:"bytes,1,opt,name=manifest_key,json=manifestKey,proto3" json:"manifest_key,omitempty"` // snapformat.ManifestKey(chain_id, generation)
	ChainId         string                 `protobuf:"bytes,2,opt,name=chain_id,json=chainId,proto3" json:"chain_id,omitempty"`
	Generation      uint32                 `protobuf:"varint,3,opt,name=generation,proto3" json:"generation,omitempty"`
	Image           string                 `protobuf:"bytes,4,opt,name=image,proto3" json:"image,omitempty"`                                                  // the base image the manifest sits on
	DiskBytes       uint64                 `protobuf:"varint,5,opt,name=disk_bytes,json=diskBytes,proto3" json:"disk_bytes,omitempty"`                        // virtual disk size
	Chunks          uint64                 `protobuf:"varint,6,opt,name=chunks,proto3" json:"chunks,omitempty"`                                               // chunks the manifest lists (zero chunks included)
	ChunksUploaded  uint64                 `protobuf:"varint,7,opt,name=chunks_uploaded,json=chunksUploaded,proto3" json:"chunks_uploaded,omitempty"`         // chunks this call put (not already in the store)
	BytesUploaded   uint64                 `protobuf:"varint,8,opt,name=bytes_uploaded,json=bytesUploaded,proto3" json:"bytes_uploaded,omitempty"`            // compressed bytes this call put, manifest included
	ContentBytes    uint64                 `protobuf:"varint,9,opt,name=content_bytes,json=contentBytes,proto3" json:"content_bytes,omitempty"`               // uncompressed bytes of the listed non-zero chunks
	CreatedAtUnixMs int64                  `protobuf:"varint,10,opt,name=created_at_unix_ms,json=createdAtUnixMs,proto3" json:"created_at_unix_ms,omitempty"` // the cut (freeze) time
	Frozen          bool                   `protobuf:"varint,11,opt,name=frozen,proto3" json:"frozen,omitempty"`                                              // the guest's file systems were frozen for the cut
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *Generation) Reset() {
	*x = Generation{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[46]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Generation) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Generation) ProtoMessage() {}

func (x *Generation) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[46]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Generation.ProtoReflect.Descriptor instead.
func (*Generation) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{46}
}

func (x *Generation) GetManifestKey() string {
	if x != nil {
		return x.ManifestKey
	}
	return ""
}

func (x *Generation) GetChainId() string {
	if x != nil {
		return x.ChainId
	}
	return ""
}

func (x *Generation) GetGeneration() uint32 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *Generation) GetImage() string {
	if x != nil {
		return x.Image
	}
	return ""
}

func (x *Generation) GetDiskBytes() uint64 {
	if x != nil {
		return x.DiskBytes
	}
	return 0
}

func (x *Generation) GetChunks() uint64 {
	if x != nil {
		return x.Chunks
	}
	return 0
}

func (x *Generation) GetChunksUploaded() uint64 {
	if x != nil {
		return x.ChunksUploaded
	}
	return 0
}

func (x *Generation) GetBytesUploaded() uint64 {
	if x != nil {
		return x.BytesUploaded
	}
	return 0
}

func (x *Generation) GetContentBytes() uint64 {
	if x != nil {
		return x.ContentBytes
	}
	return 0
}

func (x *Generation) GetCreatedAtUnixMs() int64 {
	if x != nil {
		return x.CreatedAtUnixMs
	}
	return 0
}

func (x *Generation) GetFrozen() bool {
	if x != nil {
		return x.Frozen
	}
	return false
}

type ResetVMRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ResetVMRequest) Reset() {
	*x = ResetVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[47]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ResetVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ResetVMRequest) ProtoMessage() {}

func (x *ResetVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[47]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ResetVMRequest.ProtoReflect.Descriptor instead.
func (*ResetVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{47}
}

func (x *ResetVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

// PortFrame is one message of an OpenPort stream (see OpenPort for the
// order in each direction).
type PortFrame struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Frame:
	//
	//	*PortFrame_Open
	//	*PortFrame_Opened
	//	*PortFrame_Data
	//	*PortFrame_CloseWrite
	Frame         isPortFrame_Frame `protobuf_oneof:"frame"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PortFrame) Reset() {
	*x = PortFrame{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[48]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PortFrame) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PortFrame) ProtoMessage() {}

func (x *PortFrame) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[48]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PortFrame.ProtoReflect.Descriptor instead.
func (*PortFrame) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{48}
}

func (x *PortFrame) GetFrame() isPortFrame_Frame {
	if x != nil {
		return x.Frame
	}
	return nil
}

func (x *PortFrame) GetOpen() *PortOpen {
	if x != nil {
		if x, ok := x.Frame.(*PortFrame_Open); ok {
			return x.Open
		}
	}
	return nil
}

func (x *PortFrame) GetOpened() *PortOpened {
	if x != nil {
		if x, ok := x.Frame.(*PortFrame_Opened); ok {
			return x.Opened
		}
	}
	return nil
}

func (x *PortFrame) GetData() []byte {
	if x != nil {
		if x, ok := x.Frame.(*PortFrame_Data); ok {
			return x.Data
		}
	}
	return nil
}

func (x *PortFrame) GetCloseWrite() bool {
	if x != nil {
		if x, ok := x.Frame.(*PortFrame_CloseWrite); ok {
			return x.CloseWrite
		}
	}
	return false
}

type isPortFrame_Frame interface {
	isPortFrame_Frame()
}

type PortFrame_Open struct {
	Open *PortOpen `protobuf:"bytes,1,opt,name=open,proto3,oneof"` // client, first and only once
}

type PortFrame_Opened struct {
	Opened *PortOpened `protobuf:"bytes,2,opt,name=opened,proto3,oneof"` // node, first and only once
}

type PortFrame_Data struct {
	Data []byte `protobuf:"bytes,3,opt,name=data,proto3,oneof"` // 1..65536 bytes
}

type PortFrame_CloseWrite struct {
	CloseWrite bool `protobuf:"varint,4,opt,name=close_write,json=closeWrite,proto3,oneof"` // client: no more data toward the target (true)
}

func (*PortFrame_Open) isPortFrame_Frame() {}

func (*PortFrame_Opened) isPortFrame_Frame() {}

func (*PortFrame_Data) isPortFrame_Frame() {}

func (*PortFrame_CloseWrite) isPortFrame_Frame() {}

type PortOpen struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Port      uint32                 `protobuf:"varint,2,opt,name=port,proto3" json:"port,omitempty"` // 1..65535
	// Dial the guest's loopback through the guest agent instead of the
	// guest's address from the node.
	Localhost     bool `protobuf:"varint,3,opt,name=localhost,proto3" json:"localhost,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PortOpen) Reset() {
	*x = PortOpen{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[49]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PortOpen) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PortOpen) ProtoMessage() {}

func (x *PortOpen) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[49]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PortOpen.ProtoReflect.Descriptor instead.
func (*PortOpen) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{49}
}

func (x *PortOpen) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *PortOpen) GetPort() uint32 {
	if x != nil {
		return x.Port
	}
	return 0
}

func (x *PortOpen) GetLocalhost() bool {
	if x != nil {
		return x.Localhost
	}
	return false
}

// PortOpened says the target accepted the connection.
type PortOpened struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PortOpened) Reset() {
	*x = PortOpened{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[50]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PortOpened) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PortOpened) ProtoMessage() {}

func (x *PortOpened) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[50]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PortOpened.ProtoReflect.Descriptor instead.
func (*PortOpened) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{50}
}

// GuestCall is one HTTP-shaped request an in-VM tool makes to the
// platform. The server executes it as the sandbox's owner, scoped to
// sandbox_id, against its own allowlist of routes.
type GuestCall struct {
	state  protoimpl.MessageState `protogen:"open.v1"`
	CallId uint64                 `protobuf:"varint,1,opt,name=call_id,json=callId,proto3" json:"call_id,omitempty"` // chosen by the node, unique per node
	// Set by the node from the guest connection the call came in on; any
	// value the guest put here is overwritten.
	SandboxId     string `protobuf:"bytes,2,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Method        string `protobuf:"bytes,3,opt,name=method,proto3" json:"method,omitempty"` // "GET", "POST", "DELETE", ...
	Path          string `protobuf:"bytes,4,opt,name=path,proto3" json:"path,omitempty"`     // e.g. /api/v1/sandboxes/self (query allowed)
	Body          []byte `protobuf:"bytes,5,opt,name=body,proto3" json:"body,omitempty"`     // at most 1 MiB; JSON when not empty
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GuestCall) Reset() {
	*x = GuestCall{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[51]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GuestCall) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GuestCall) ProtoMessage() {}

func (x *GuestCall) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[51]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GuestCall.ProtoReflect.Descriptor instead.
func (*GuestCall) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{51}
}

func (x *GuestCall) GetCallId() uint64 {
	if x != nil {
		return x.CallId
	}
	return 0
}

func (x *GuestCall) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *GuestCall) GetMethod() string {
	if x != nil {
		return x.Method
	}
	return ""
}

func (x *GuestCall) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *GuestCall) GetBody() []byte {
	if x != nil {
		return x.Body
	}
	return nil
}

// GuestCallResult answers one GuestCall.
type GuestCallResult struct {
	state       protoimpl.MessageState `protogen:"open.v1"`
	CallId      uint64                 `protobuf:"varint,1,opt,name=call_id,json=callId,proto3" json:"call_id,omitempty"`
	Status      uint32                 `protobuf:"varint,2,opt,name=status,proto3" json:"status,omitempty"` // HTTP status
	ContentType string                 `protobuf:"bytes,3,opt,name=content_type,json=contentType,proto3" json:"content_type,omitempty"`
	Body        []byte                 `protobuf:"bytes,4,opt,name=body,proto3" json:"body,omitempty"` // at most 1 MiB
	// Set only on the node → guest leg (bbraft.guest.v1.Guest.Calls) for a
	// call that failed before the server answered: a gRPC status code
	// (UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, INVALID_ARGUMENT,
	// INTERNAL) and a message; status is 0 then. The server leaves both
	// unset on GuestCalls, and the node ignores them there.
	Code          uint32 `protobuf:"varint,5,opt,name=code,proto3" json:"code,omitempty"`
	Message       string `protobuf:"bytes,6,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GuestCallResult) Reset() {
	*x = GuestCallResult{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[52]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GuestCallResult) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GuestCallResult) ProtoMessage() {}

func (x *GuestCallResult) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[52]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GuestCallResult.ProtoReflect.Descriptor instead.
func (*GuestCallResult) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{52}
}

func (x *GuestCallResult) GetCallId() uint64 {
	if x != nil {
		return x.CallId
	}
	return 0
}

func (x *GuestCallResult) GetStatus() uint32 {
	if x != nil {
		return x.Status
	}
	return 0
}

func (x *GuestCallResult) GetContentType() string {
	if x != nil {
		return x.ContentType
	}
	return ""
}

func (x *GuestCallResult) GetBody() []byte {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *GuestCallResult) GetCode() uint32 {
	if x != nil {
		return x.Code
	}
	return 0
}

func (x *GuestCallResult) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

type PublishPortRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	GuestPort     uint32                 `protobuf:"varint,2,opt,name=guest_port,json=guestPort,proto3" json:"guest_port,omitempty"` // 1..65535
	Protocol      Protocol               `protobuf:"varint,3,opt,name=protocol,proto3,enum=bbraft.node.v1.Protocol" json:"protocol,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PublishPortRequest) Reset() {
	*x = PublishPortRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[53]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PublishPortRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PublishPortRequest) ProtoMessage() {}

func (x *PublishPortRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[53]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PublishPortRequest.ProtoReflect.Descriptor instead.
func (*PublishPortRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{53}
}

func (x *PublishPortRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *PublishPortRequest) GetGuestPort() uint32 {
	if x != nil {
		return x.GuestPort
	}
	return 0
}

func (x *PublishPortRequest) GetProtocol() Protocol {
	if x != nil {
		return x.Protocol
	}
	return Protocol_PROTOCOL_UNSPECIFIED
}

// PublishedPort is one publication: host:port on the node's ingress
// address forwards to guest_port.
type PublishedPort struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	GuestPort     uint32                 `protobuf:"varint,1,opt,name=guest_port,json=guestPort,proto3" json:"guest_port,omitempty"`
	Protocol      Protocol               `protobuf:"varint,2,opt,name=protocol,proto3,enum=bbraft.node.v1.Protocol" json:"protocol,omitempty"`
	Host          string                 `protobuf:"bytes,3,opt,name=host,proto3" json:"host,omitempty"`  // the node's ingress address
	Port          uint32                 `protobuf:"varint,4,opt,name=port,proto3" json:"port,omitempty"` // from the node's raw-port pool
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PublishedPort) Reset() {
	*x = PublishedPort{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[54]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PublishedPort) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PublishedPort) ProtoMessage() {}

func (x *PublishedPort) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[54]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PublishedPort.ProtoReflect.Descriptor instead.
func (*PublishedPort) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{54}
}

func (x *PublishedPort) GetGuestPort() uint32 {
	if x != nil {
		return x.GuestPort
	}
	return 0
}

func (x *PublishedPort) GetProtocol() Protocol {
	if x != nil {
		return x.Protocol
	}
	return Protocol_PROTOCOL_UNSPECIFIED
}

func (x *PublishedPort) GetHost() string {
	if x != nil {
		return x.Host
	}
	return ""
}

func (x *PublishedPort) GetPort() uint32 {
	if x != nil {
		return x.Port
	}
	return 0
}

type UnpublishPortRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	GuestPort     uint32                 `protobuf:"varint,2,opt,name=guest_port,json=guestPort,proto3" json:"guest_port,omitempty"`
	Protocol      Protocol               `protobuf:"varint,3,opt,name=protocol,proto3,enum=bbraft.node.v1.Protocol" json:"protocol,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnpublishPortRequest) Reset() {
	*x = UnpublishPortRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[55]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnpublishPortRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnpublishPortRequest) ProtoMessage() {}

func (x *UnpublishPortRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[55]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use UnpublishPortRequest.ProtoReflect.Descriptor instead.
func (*UnpublishPortRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{55}
}

func (x *UnpublishPortRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *UnpublishPortRequest) GetGuestPort() uint32 {
	if x != nil {
		return x.GuestPort
	}
	return 0
}

func (x *UnpublishPortRequest) GetProtocol() Protocol {
	if x != nil {
		return x.Protocol
	}
	return Protocol_PROTOCOL_UNSPECIFIED
}

type UnpublishPortResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnpublishPortResponse) Reset() {
	*x = UnpublishPortResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[56]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnpublishPortResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnpublishPortResponse) ProtoMessage() {}

func (x *UnpublishPortResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[56]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use UnpublishPortResponse.ProtoReflect.Descriptor instead.
func (*UnpublishPortResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{56}
}

type EnsureDesktopRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	View      DesktopView            `protobuf:"varint,2,opt,name=view,proto3,enum=bbraft.node.v1.DesktopView" json:"view,omitempty"`
	// BROWSER only: absolute guest path of Chromium's profile directory; empty
	// means the default profile under the user's home.
	ChromeProfileDir string `protobuf:"bytes,3,opt,name=chrome_profile_dir,json=chromeProfileDir,proto3" json:"chrome_profile_dir,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *EnsureDesktopRequest) Reset() {
	*x = EnsureDesktopRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[57]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *EnsureDesktopRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*EnsureDesktopRequest) ProtoMessage() {}

func (x *EnsureDesktopRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[57]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use EnsureDesktopRequest.ProtoReflect.Descriptor instead.
func (*EnsureDesktopRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{57}
}

func (x *EnsureDesktopRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *EnsureDesktopRequest) GetView() DesktopView {
	if x != nil {
		return x.View
	}
	return DesktopView_DESKTOP_VIEW_UNSPECIFIED
}

func (x *EnsureDesktopRequest) GetChromeProfileDir() string {
	if x != nil {
		return x.ChromeProfileDir
	}
	return ""
}

// Desktop is the state of a VM's desktop.
type Desktop struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ready         bool                   `protobuf:"varint,1,opt,name=ready,proto3" json:"ready,omitempty"`    // false: starting, call EnsureDesktop again
	Port          uint32                 `protobuf:"varint,2,opt,name=port,proto3" json:"port,omitempty"`      // guest-loopback noVNC port when ready; 0 otherwise
	Message       string                 `protobuf:"bytes,3,opt,name=message,proto3" json:"message,omitempty"` // human-readable progress or detail; may be empty
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Desktop) Reset() {
	*x = Desktop{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[58]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Desktop) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Desktop) ProtoMessage() {}

func (x *Desktop) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[58]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Desktop.ProtoReflect.Descriptor instead.
func (*Desktop) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{58}
}

func (x *Desktop) GetReady() bool {
	if x != nil {
		return x.Ready
	}
	return false
}

func (x *Desktop) GetPort() uint32 {
	if x != nil {
		return x.Port
	}
	return 0
}

func (x *Desktop) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

// Health is the node's probe view of one VM.
type Health struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	State HealthState            `protobuf:"varint,1,opt,name=state,proto3,enum=bbraft.node.v1.HealthState" json:"state,omitempty"`
	// DEGRADED only: "network_unreachable" (the guest address does not
	// answer) or "guest_agent_unreachable" (the guest agent does not answer).
	Reason          string `protobuf:"bytes,2,opt,name=reason,proto3" json:"reason,omitempty"`
	SinceUnixMs     int64  `protobuf:"varint,3,opt,name=since_unix_ms,json=sinceUnixMs,proto3" json:"since_unix_ms,omitempty"`               // when state last changed; 0 if UNKNOWN
	CheckedAtUnixMs int64  `protobuf:"varint,4,opt,name=checked_at_unix_ms,json=checkedAtUnixMs,proto3" json:"checked_at_unix_ms,omitempty"` // the last probe; 0 if never
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *Health) Reset() {
	*x = Health{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[59]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Health) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Health) ProtoMessage() {}

func (x *Health) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[59]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Health.ProtoReflect.Descriptor instead.
func (*Health) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{59}
}

func (x *Health) GetState() HealthState {
	if x != nil {
		return x.State
	}
	return HealthState_HEALTH_STATE_UNKNOWN
}

func (x *Health) GetReason() string {
	if x != nil {
		return x.Reason
	}
	return ""
}

func (x *Health) GetSinceUnixMs() int64 {
	if x != nil {
		return x.SinceUnixMs
	}
	return 0
}

func (x *Health) GetCheckedAtUnixMs() int64 {
	if x != nil {
		return x.CheckedAtUnixMs
	}
	return 0
}

// OutputAck is one server message of a CollectOutput stream.
type OutputAck struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	CommandId string                 `protobuf:"bytes,2,opt,name=command_id,json=commandId,proto3" json:"command_id,omitempty"`
	// Cumulative; see CollectOutput.
	StdoutOffset int64 `protobuf:"varint,3,opt,name=stdout_offset,json=stdoutOffset,proto3" json:"stdout_offset,omitempty"`
	StderrOffset int64 `protobuf:"varint,4,opt,name=stderr_offset,json=stderrOffset,proto3" json:"stderr_offset,omitempty"`
	// The server durably recorded the command's end too. Takes effect only when
	// the command has ended and the acknowledged offsets reach stdout_bytes
	// and stderr_bytes (counting this ack); the node then drops the journal.
	// Otherwise only the offsets count, so a wrong ack never loses output.
	Finished bool `protobuf:"varint,5,opt,name=finished,proto3" json:"finished,omitempty"`
	// The server wants nothing of this command: it does not know it, or its
	// sandbox was erased. The node drops the journal at once and stops
	// capturing. A command that still runs goes on. The other fields are
	// ignored. This loses output for good.
	Discard       bool `protobuf:"varint,6,opt,name=discard,proto3" json:"discard,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OutputAck) Reset() {
	*x = OutputAck{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[60]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OutputAck) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OutputAck) ProtoMessage() {}

func (x *OutputAck) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[60]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OutputAck.ProtoReflect.Descriptor instead.
func (*OutputAck) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{60}
}

func (x *OutputAck) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *OutputAck) GetCommandId() string {
	if x != nil {
		return x.CommandId
	}
	return ""
}

func (x *OutputAck) GetStdoutOffset() int64 {
	if x != nil {
		return x.StdoutOffset
	}
	return 0
}

func (x *OutputAck) GetStderrOffset() int64 {
	if x != nil {
		return x.StderrOffset
	}
	return 0
}

func (x *OutputAck) GetFinished() bool {
	if x != nil {
		return x.Finished
	}
	return false
}

func (x *OutputAck) GetDiscard() bool {
	if x != nil {
		return x.Discard
	}
	return false
}

// OutputEvent is one node message of a CollectOutput stream.
type OutputEvent struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	CommandId string                 `protobuf:"bytes,2,opt,name=command_id,json=commandId,proto3" json:"command_id,omitempty"`
	// Types that are valid to be assigned to Event:
	//
	//	*OutputEvent_Started
	//	*OutputEvent_Chunk
	//	*OutputEvent_Gap
	//	*OutputEvent_Finished
	Event         isOutputEvent_Event `protobuf_oneof:"event"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OutputEvent) Reset() {
	*x = OutputEvent{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[61]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OutputEvent) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OutputEvent) ProtoMessage() {}

func (x *OutputEvent) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[61]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OutputEvent.ProtoReflect.Descriptor instead.
func (*OutputEvent) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{61}
}

func (x *OutputEvent) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *OutputEvent) GetCommandId() string {
	if x != nil {
		return x.CommandId
	}
	return ""
}

func (x *OutputEvent) GetEvent() isOutputEvent_Event {
	if x != nil {
		return x.Event
	}
	return nil
}

func (x *OutputEvent) GetStarted() *OutputStarted {
	if x != nil {
		if x, ok := x.Event.(*OutputEvent_Started); ok {
			return x.Started
		}
	}
	return nil
}

func (x *OutputEvent) GetChunk() *OutputChunk {
	if x != nil {
		if x, ok := x.Event.(*OutputEvent_Chunk); ok {
			return x.Chunk
		}
	}
	return nil
}

func (x *OutputEvent) GetGap() *OutputGap {
	if x != nil {
		if x, ok := x.Event.(*OutputEvent_Gap); ok {
			return x.Gap
		}
	}
	return nil
}

func (x *OutputEvent) GetFinished() *OutputFinished {
	if x != nil {
		if x, ok := x.Event.(*OutputEvent_Finished); ok {
			return x.Finished
		}
	}
	return nil
}

type isOutputEvent_Event interface {
	isOutputEvent_Event()
}

type OutputEvent_Started struct {
	Started *OutputStarted `protobuf:"bytes,3,opt,name=started,proto3,oneof"`
}

type OutputEvent_Chunk struct {
	Chunk *OutputChunk `protobuf:"bytes,4,opt,name=chunk,proto3,oneof"`
}

type OutputEvent_Gap struct {
	Gap *OutputGap `protobuf:"bytes,5,opt,name=gap,proto3,oneof"`
}

type OutputEvent_Finished struct {
	Finished *OutputFinished `protobuf:"bytes,6,opt,name=finished,proto3,oneof"`
}

func (*OutputEvent_Started) isOutputEvent_Event() {}

func (*OutputEvent_Chunk) isOutputEvent_Event() {}

func (*OutputEvent_Gap) isOutputEvent_Event() {}

func (*OutputEvent_Finished) isOutputEvent_Event() {}

// OutputStarted opens a command on a CollectOutput stream. It repeats on
// every new stream.
type OutputStarted struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	StartedAtUnixMs int64                  `protobuf:"varint,1,opt,name=started_at_unix_ms,json=startedAtUnixMs,proto3" json:"started_at_unix_ms,omitempty"`
	ProcessId       uint32                 `protobuf:"varint,2,opt,name=process_id,json=processId,proto3" json:"process_id,omitempty"` // 0 for an Exec
	// The acknowledged offsets: where this stream's chunks begin.
	StdoutOffset  int64 `protobuf:"varint,3,opt,name=stdout_offset,json=stdoutOffset,proto3" json:"stdout_offset,omitempty"`
	StderrOffset  int64 `protobuf:"varint,4,opt,name=stderr_offset,json=stderrOffset,proto3" json:"stderr_offset,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OutputStarted) Reset() {
	*x = OutputStarted{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[62]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OutputStarted) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OutputStarted) ProtoMessage() {}

func (x *OutputStarted) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[62]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OutputStarted.ProtoReflect.Descriptor instead.
func (*OutputStarted) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{62}
}

func (x *OutputStarted) GetStartedAtUnixMs() int64 {
	if x != nil {
		return x.StartedAtUnixMs
	}
	return 0
}

func (x *OutputStarted) GetProcessId() uint32 {
	if x != nil {
		return x.ProcessId
	}
	return 0
}

func (x *OutputStarted) GetStdoutOffset() int64 {
	if x != nil {
		return x.StdoutOffset
	}
	return 0
}

func (x *OutputStarted) GetStderrOffset() int64 {
	if x != nil {
		return x.StderrOffset
	}
	return 0
}

// OutputChunk is a run of kept bytes of one stream.
type OutputChunk struct {
	state  protoimpl.MessageState `protogen:"open.v1"`
	Stream OutputStream           `protobuf:"varint,1,opt,name=stream,proto3,enum=bbraft.node.v1.OutputStream" json:"stream,omitempty"`
	Offset int64                  `protobuf:"varint,2,opt,name=offset,proto3" json:"offset,omitempty"` // of the first byte
	Data   []byte                 `protobuf:"bytes,3,opt,name=data,proto3" json:"data,omitempty"`      // 1 to 256 KiB
	// When the node received the write that holds the first byte: a number that
	// counts the writes of both streams of this command from 1, and the time.
	// A chunk can span several writes. Both stay the same when the same offset
	// is sent again.
	Seq           uint64 `protobuf:"varint,4,opt,name=seq,proto3" json:"seq,omitempty"`
	AtUnixMs      int64  `protobuf:"varint,5,opt,name=at_unix_ms,json=atUnixMs,proto3" json:"at_unix_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OutputChunk) Reset() {
	*x = OutputChunk{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[63]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OutputChunk) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OutputChunk) ProtoMessage() {}

func (x *OutputChunk) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[63]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OutputChunk.ProtoReflect.Descriptor instead.
func (*OutputChunk) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{63}
}

func (x *OutputChunk) GetStream() OutputStream {
	if x != nil {
		return x.Stream
	}
	return OutputStream_OUTPUT_STREAM_UNSPECIFIED
}

func (x *OutputChunk) GetOffset() int64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *OutputChunk) GetData() []byte {
	if x != nil {
		return x.Data
	}
	return nil
}

func (x *OutputChunk) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *OutputChunk) GetAtUnixMs() int64 {
	if x != nil {
		return x.AtUnixMs
	}
	return 0
}

// OutputGap says that the bytes [from, to) of one stream were not kept.
type OutputGap struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Stream        OutputStream           `protobuf:"varint,1,opt,name=stream,proto3,enum=bbraft.node.v1.OutputStream" json:"stream,omitempty"`
	From          int64                  `protobuf:"varint,2,opt,name=from,proto3" json:"from,omitempty"`
	To            int64                  `protobuf:"varint,3,opt,name=to,proto3" json:"to,omitempty"` // > from
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OutputGap) Reset() {
	*x = OutputGap{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[64]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OutputGap) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OutputGap) ProtoMessage() {}

func (x *OutputGap) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[64]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OutputGap.ProtoReflect.Descriptor instead.
func (*OutputGap) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{64}
}

func (x *OutputGap) GetStream() OutputStream {
	if x != nil {
		return x.Stream
	}
	return OutputStream_OUTPUT_STREAM_UNSPECIFIED
}

func (x *OutputGap) GetFrom() int64 {
	if x != nil {
		return x.From
	}
	return 0
}

func (x *OutputGap) GetTo() int64 {
	if x != nil {
		return x.To
	}
	return 0
}

// OutputFinished closes a command.
type OutputFinished struct {
	state  protoimpl.MessageState `protogen:"open.v1"`
	Status CommandStatus          `protobuf:"varint,1,opt,name=status,proto3,enum=bbraft.node.v1.CommandStatus" json:"status,omitempty"`
	Exit   *ExecEvent_Exit        `protobuf:"bytes,2,opt,name=exit,proto3" json:"exit,omitempty"` // set only for EXITED
	// Where each stream ends, gaps included.
	StdoutBytes int64 `protobuf:"varint,3,opt,name=stdout_bytes,json=stdoutBytes,proto3" json:"stdout_bytes,omitempty"`
	StderrBytes int64 `protobuf:"varint,4,opt,name=stderr_bytes,json=stderrBytes,proto3" json:"stderr_bytes,omitempty"`
	// Output the command wrote is or may be missing: there was a gap, the
	// sandbox shortened its log, or the node can't rule out that the last
	// output before a STOPPED, KILLED or LOST end never reached it. Always set
	// after a host crash, and for an Exec that did not end by itself. For a
	// detached process a StopVM that drained in time does not set it.
	Truncated        bool  `protobuf:"varint,5,opt,name=truncated,proto3" json:"truncated,omitempty"`
	FinishedAtUnixMs int64 `protobuf:"varint,6,opt,name=finished_at_unix_ms,json=finishedAtUnixMs,proto3" json:"finished_at_unix_ms,omitempty"` // LOST: when the node found out
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *OutputFinished) Reset() {
	*x = OutputFinished{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[65]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OutputFinished) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OutputFinished) ProtoMessage() {}

func (x *OutputFinished) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[65]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OutputFinished.ProtoReflect.Descriptor instead.
func (*OutputFinished) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{65}
}

func (x *OutputFinished) GetStatus() CommandStatus {
	if x != nil {
		return x.Status
	}
	return CommandStatus_COMMAND_STATUS_UNSPECIFIED
}

func (x *OutputFinished) GetExit() *ExecEvent_Exit {
	if x != nil {
		return x.Exit
	}
	return nil
}

func (x *OutputFinished) GetStdoutBytes() int64 {
	if x != nil {
		return x.StdoutBytes
	}
	return 0
}

func (x *OutputFinished) GetStderrBytes() int64 {
	if x != nil {
		return x.StderrBytes
	}
	return 0
}

func (x *OutputFinished) GetTruncated() bool {
	if x != nil {
		return x.Truncated
	}
	return false
}

func (x *OutputFinished) GetFinishedAtUnixMs() int64 {
	if x != nil {
		return x.FinishedAtUnixMs
	}
	return 0
}

type ReadCommandOutputRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	CommandId     string                 `protobuf:"bytes,2,opt,name=command_id,json=commandId,proto3" json:"command_id,omitempty"`
	Stream        OutputStream           `protobuf:"varint,3,opt,name=stream,proto3,enum=bbraft.node.v1.OutputStream" json:"stream,omitempty"`
	Offset        int64                  `protobuf:"varint,4,opt,name=offset,proto3" json:"offset,omitempty"`
	Limit         uint32                 `protobuf:"varint,5,opt,name=limit,proto3" json:"limit,omitempty"` // 0: 1 MiB; at most 1 MiB
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReadCommandOutputRequest) Reset() {
	*x = ReadCommandOutputRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[66]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReadCommandOutputRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReadCommandOutputRequest) ProtoMessage() {}

func (x *ReadCommandOutputRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[66]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReadCommandOutputRequest.ProtoReflect.Descriptor instead.
func (*ReadCommandOutputRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{66}
}

func (x *ReadCommandOutputRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ReadCommandOutputRequest) GetCommandId() string {
	if x != nil {
		return x.CommandId
	}
	return ""
}

func (x *ReadCommandOutputRequest) GetStream() OutputStream {
	if x != nil {
		return x.Stream
	}
	return OutputStream_OUTPUT_STREAM_UNSPECIFIED
}

func (x *ReadCommandOutputRequest) GetOffset() int64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *ReadCommandOutputRequest) GetLimit() uint32 {
	if x != nil {
		return x.Limit
	}
	return 0
}

type ReadCommandOutputResponse struct {
	state  protoimpl.MessageState `protogen:"open.v1"`
	Data   []byte                 `protobuf:"bytes,1,opt,name=data,proto3" json:"data,omitempty"`
	Offset int64                  `protobuf:"varint,2,opt,name=offset,proto3" json:"offset,omitempty"` // of the first byte of data
	Size   int64                  `protobuf:"varint,3,opt,name=size,proto3" json:"size,omitempty"`     // the stream's end so far, gaps included
	// The command has ended and offset + len(data) == size: nothing follows.
	Done          bool `protobuf:"varint,4,opt,name=done,proto3" json:"done,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReadCommandOutputResponse) Reset() {
	*x = ReadCommandOutputResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[67]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReadCommandOutputResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReadCommandOutputResponse) ProtoMessage() {}

func (x *ReadCommandOutputResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[67]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReadCommandOutputResponse.ProtoReflect.Descriptor instead.
func (*ReadCommandOutputResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{67}
}

func (x *ReadCommandOutputResponse) GetData() []byte {
	if x != nil {
		return x.Data
	}
	return nil
}

func (x *ReadCommandOutputResponse) GetOffset() int64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *ReadCommandOutputResponse) GetSize() int64 {
	if x != nil {
		return x.Size
	}
	return 0
}

func (x *ReadCommandOutputResponse) GetDone() bool {
	if x != nil {
		return x.Done
	}
	return false
}

type ApplyEnvironmentRequest struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	SandboxId      string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Revision       uint64                 `protobuf:"varint,2,opt,name=revision,proto3" json:"revision,omitempty"`
	Env            map[string]string      `protobuf:"bytes,3,rep,name=env,proto3" json:"env,omitempty" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"`
	Files          []*SecretFile          `protobuf:"bytes,4,rep,name=files,proto3" json:"files,omitempty"`
	Scrub          bool                   `protobuf:"varint,5,opt,name=scrub,proto3" json:"scrub,omitempty"`
	ScrubPaths     []string               `protobuf:"bytes,6,rep,name=scrub_paths,json=scrubPaths,proto3" json:"scrub_paths,omitempty"` // relative to /home/user
	GitCredentials bool                   `protobuf:"varint,7,opt,name=git_credentials,json=gitCredentials,proto3" json:"git_credentials,omitempty"`
	OpenIngress    bool                   `protobuf:"varint,8,opt,name=open_ingress,json=openIngress,proto3" json:"open_ingress,omitempty"`
	// Phase 7: see ApplyEnvironment. Needs a revision above 0.
	WipeCreatorLogins bool `protobuf:"varint,9,opt,name=wipe_creator_logins,json=wipeCreatorLogins,proto3" json:"wipe_creator_logins,omitempty"`
	unknownFields     protoimpl.UnknownFields
	sizeCache         protoimpl.SizeCache
}

func (x *ApplyEnvironmentRequest) Reset() {
	*x = ApplyEnvironmentRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[68]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ApplyEnvironmentRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ApplyEnvironmentRequest) ProtoMessage() {}

func (x *ApplyEnvironmentRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[68]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ApplyEnvironmentRequest.ProtoReflect.Descriptor instead.
func (*ApplyEnvironmentRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{68}
}

func (x *ApplyEnvironmentRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ApplyEnvironmentRequest) GetRevision() uint64 {
	if x != nil {
		return x.Revision
	}
	return 0
}

func (x *ApplyEnvironmentRequest) GetEnv() map[string]string {
	if x != nil {
		return x.Env
	}
	return nil
}

func (x *ApplyEnvironmentRequest) GetFiles() []*SecretFile {
	if x != nil {
		return x.Files
	}
	return nil
}

func (x *ApplyEnvironmentRequest) GetScrub() bool {
	if x != nil {
		return x.Scrub
	}
	return false
}

func (x *ApplyEnvironmentRequest) GetScrubPaths() []string {
	if x != nil {
		return x.ScrubPaths
	}
	return nil
}

func (x *ApplyEnvironmentRequest) GetGitCredentials() bool {
	if x != nil {
		return x.GitCredentials
	}
	return false
}

func (x *ApplyEnvironmentRequest) GetOpenIngress() bool {
	if x != nil {
		return x.OpenIngress
	}
	return false
}

func (x *ApplyEnvironmentRequest) GetWipeCreatorLogins() bool {
	if x != nil {
		return x.WipeCreatorLogins
	}
	return false
}

type SecretFile struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Relative to /home/user. At most 1024 bytes.
	Path          string `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"`
	Contents      []byte `protobuf:"bytes,2,opt,name=contents,proto3" json:"contents,omitempty"`
	Mode          uint32 `protobuf:"varint,3,opt,name=mode,proto3" json:"mode,omitempty"` // permission bits; 0 means 0600
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SecretFile) Reset() {
	*x = SecretFile{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[69]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SecretFile) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SecretFile) ProtoMessage() {}

func (x *SecretFile) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[69]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SecretFile.ProtoReflect.Descriptor instead.
func (*SecretFile) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{69}
}

func (x *SecretFile) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *SecretFile) GetContents() []byte {
	if x != nil {
		return x.Contents
	}
	return nil
}

func (x *SecretFile) GetMode() uint32 {
	if x != nil {
		return x.Mode
	}
	return 0
}

type ApplyEnvironmentResponse struct {
	state    protoimpl.MessageState `protogen:"open.v1"`
	Revision uint64                 `protobuf:"varint,1,opt,name=revision,proto3" json:"revision,omitempty"` // in force after the call
	// Of `files` and then of scrub_paths, in request order.
	Skipped []*SkippedFile `protobuf:"bytes,2,rep,name=skipped,proto3" json:"skipped,omitempty"`
	// Phase 7: this call carried out wipe_creator_logins. Set by the guest
	// (bbraft.guest.v1.Guest.ApplyEnvironment) only when it applied the
	// revision; one that predates the wipe leaves it false, and the node then
	// fails the call (see ApplyEnvironment). An equal revision returns the
	// first result's value; a lower one false.
	Wiped         bool `protobuf:"varint,3,opt,name=wiped,proto3" json:"wiped,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ApplyEnvironmentResponse) Reset() {
	*x = ApplyEnvironmentResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[70]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ApplyEnvironmentResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ApplyEnvironmentResponse) ProtoMessage() {}

func (x *ApplyEnvironmentResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[70]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ApplyEnvironmentResponse.ProtoReflect.Descriptor instead.
func (*ApplyEnvironmentResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{70}
}

func (x *ApplyEnvironmentResponse) GetRevision() uint64 {
	if x != nil {
		return x.Revision
	}
	return 0
}

func (x *ApplyEnvironmentResponse) GetSkipped() []*SkippedFile {
	if x != nil {
		return x.Skipped
	}
	return nil
}

func (x *ApplyEnvironmentResponse) GetWiped() bool {
	if x != nil {
		return x.Wiped
	}
	return false
}

type SkippedFile struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Path          string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"` // as in the request
	Reason        SkipReason             `protobuf:"varint,2,opt,name=reason,proto3,enum=bbraft.node.v1.SkipReason" json:"reason,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SkippedFile) Reset() {
	*x = SkippedFile{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[71]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SkippedFile) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SkippedFile) ProtoMessage() {}

func (x *SkippedFile) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[71]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SkippedFile.ProtoReflect.Descriptor instead.
func (*SkippedFile) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{71}
}

func (x *SkippedFile) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *SkippedFile) GetReason() SkipReason {
	if x != nil {
		return x.Reason
	}
	return SkipReason_SKIP_REASON_UNSPECIFIED
}

type ListProcessesRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Limit         uint32                 `protobuf:"varint,2,opt,name=limit,proto3" json:"limit,omitempty"` // 0: 500; at most 500
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListProcessesRequest) Reset() {
	*x = ListProcessesRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[72]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListProcessesRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListProcessesRequest) ProtoMessage() {}

func (x *ListProcessesRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[72]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListProcessesRequest.ProtoReflect.Descriptor instead.
func (*ListProcessesRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{72}
}

func (x *ListProcessesRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ListProcessesRequest) GetLimit() uint32 {
	if x != nil {
		return x.Limit
	}
	return 0
}

type ProcessList struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	SampledAtUnixMs int64                  `protobuf:"varint,1,opt,name=sampled_at_unix_ms,json=sampledAtUnixMs,proto3" json:"sampled_at_unix_ms,omitempty"`
	Total           uint32                 `protobuf:"varint,2,opt,name=total,proto3" json:"total,omitempty"` // before the limit
	Processes       []*ProcessInfo         `protobuf:"bytes,3,rep,name=processes,proto3" json:"processes,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *ProcessList) Reset() {
	*x = ProcessList{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[73]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ProcessList) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ProcessList) ProtoMessage() {}

func (x *ProcessList) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[73]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ProcessList.ProtoReflect.Descriptor instead.
func (*ProcessList) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{73}
}

func (x *ProcessList) GetSampledAtUnixMs() int64 {
	if x != nil {
		return x.SampledAtUnixMs
	}
	return 0
}

func (x *ProcessList) GetTotal() uint32 {
	if x != nil {
		return x.Total
	}
	return 0
}

func (x *ProcessList) GetProcesses() []*ProcessInfo {
	if x != nil {
		return x.Processes
	}
	return nil
}

// ProcessInfo is one process of a guest.
type ProcessInfo struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	Pid       int32                  `protobuf:"varint,1,opt,name=pid,proto3" json:"pid,omitempty"`
	ParentPid int32                  `protobuf:"varint,2,opt,name=parent_pid,json=parentPid,proto3" json:"parent_pid,omitempty"`
	User      string                 `protobuf:"bytes,3,opt,name=user,proto3" json:"user,omitempty"`
	// Over the time since the previous sample, or since the process started;
	// 100 is one vCPU fully used.
	CpuPercent      float64 `protobuf:"fixed64,4,opt,name=cpu_percent,json=cpuPercent,proto3" json:"cpu_percent,omitempty"`
	MemoryBytes     uint64  `protobuf:"varint,5,opt,name=memory_bytes,json=memoryBytes,proto3" json:"memory_bytes,omitempty"` // resident
	StartedAtUnixMs int64   `protobuf:"varint,6,opt,name=started_at_unix_ms,json=startedAtUnixMs,proto3" json:"started_at_unix_ms,omitempty"`
	// The command line, or the name of a process without one. The first 1000
	// characters (120 in a SandboxSample), invalid UTF-8 replaced.
	Command  string `protobuf:"bytes,7,opt,name=command,proto3" json:"command,omitempty"`
	GroupPid int32  `protobuf:"varint,8,opt,name=group_pid,json=groupPid,proto3" json:"group_pid,omitempty"` // process group leader
	// Set by the node, never by the guest: the captured command whose process
	// group this is (ExecEvent.Started.pid, Process.pid); empty otherwise.
	CommandId     string `protobuf:"bytes,9,opt,name=command_id,json=commandId,proto3" json:"command_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ProcessInfo) Reset() {
	*x = ProcessInfo{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[74]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ProcessInfo) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ProcessInfo) ProtoMessage() {}

func (x *ProcessInfo) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[74]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ProcessInfo.ProtoReflect.Descriptor instead.
func (*ProcessInfo) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{74}
}

func (x *ProcessInfo) GetPid() int32 {
	if x != nil {
		return x.Pid
	}
	return 0
}

func (x *ProcessInfo) GetParentPid() int32 {
	if x != nil {
		return x.ParentPid
	}
	return 0
}

func (x *ProcessInfo) GetUser() string {
	if x != nil {
		return x.User
	}
	return ""
}

func (x *ProcessInfo) GetCpuPercent() float64 {
	if x != nil {
		return x.CpuPercent
	}
	return 0
}

func (x *ProcessInfo) GetMemoryBytes() uint64 {
	if x != nil {
		return x.MemoryBytes
	}
	return 0
}

func (x *ProcessInfo) GetStartedAtUnixMs() int64 {
	if x != nil {
		return x.StartedAtUnixMs
	}
	return 0
}

func (x *ProcessInfo) GetCommand() string {
	if x != nil {
		return x.Command
	}
	return ""
}

func (x *ProcessInfo) GetGroupPid() int32 {
	if x != nil {
		return x.GroupPid
	}
	return 0
}

func (x *ProcessInfo) GetCommandId() string {
	if x != nil {
		return x.CommandId
	}
	return ""
}

type SandboxStatsRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SandboxStatsRequest) Reset() {
	*x = SandboxStatsRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[75]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SandboxStatsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SandboxStatsRequest) ProtoMessage() {}

func (x *SandboxStatsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[75]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SandboxStatsRequest.ProtoReflect.Descriptor instead.
func (*SandboxStatsRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{75}
}

type SandboxStatsResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Samples       []*SandboxSample       `protobuf:"bytes,1,rep,name=samples,proto3" json:"samples,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SandboxStatsResponse) Reset() {
	*x = SandboxStatsResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[76]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SandboxStatsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SandboxStatsResponse) ProtoMessage() {}

func (x *SandboxStatsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[76]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SandboxStatsResponse.ProtoReflect.Descriptor instead.
func (*SandboxStatsResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{76}
}

func (x *SandboxStatsResponse) GetSamples() []*SandboxSample {
	if x != nil {
		return x.Samples
	}
	return nil
}

// SandboxSample is one VM's use of its resources.
type SandboxSample struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	SandboxId        string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	SampledAtUnixMs  int64                  `protobuf:"varint,2,opt,name=sampled_at_unix_ms,json=sampledAtUnixMs,proto3" json:"sampled_at_unix_ms,omitempty"`
	CpuPercent       float64                `protobuf:"fixed64,3,opt,name=cpu_percent,json=cpuPercent,proto3" json:"cpu_percent,omitempty"` // as ProcessInfo; at most 100 * vcpus
	Vcpus            uint32                 `protobuf:"varint,4,opt,name=vcpus,proto3" json:"vcpus,omitempty"`
	MemoryUsedBytes  uint64                 `protobuf:"varint,5,opt,name=memory_used_bytes,json=memoryUsedBytes,proto3" json:"memory_used_bytes,omitempty"` // without reclaimable caches
	MemoryTotalBytes uint64                 `protobuf:"varint,6,opt,name=memory_total_bytes,json=memoryTotalBytes,proto3" json:"memory_total_bytes,omitempty"`
	DiskUsedBytes    uint64                 `protobuf:"varint,7,opt,name=disk_used_bytes,json=diskUsedBytes,proto3" json:"disk_used_bytes,omitempty"` // the root file system
	DiskTotalBytes   uint64                 `protobuf:"varint,8,opt,name=disk_total_bytes,json=diskTotalBytes,proto3" json:"disk_total_bytes,omitempty"`
	// Share of the last 60 s in which a process waited for I/O (PSI "some").
	IoPressurePercent float64        `protobuf:"fixed64,9,opt,name=io_pressure_percent,json=ioPressurePercent,proto3" json:"io_pressure_percent,omitempty"`
	ProcessesTotal    uint32         `protobuf:"varint,10,opt,name=processes_total,json=processesTotal,proto3" json:"processes_total,omitempty"`
	Processes         []*ProcessInfo `protobuf:"bytes,11,rep,name=processes,proto3" json:"processes,omitempty"` // the 12 busiest
	unknownFields     protoimpl.UnknownFields
	sizeCache         protoimpl.SizeCache
}

func (x *SandboxSample) Reset() {
	*x = SandboxSample{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[77]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SandboxSample) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SandboxSample) ProtoMessage() {}

func (x *SandboxSample) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[77]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SandboxSample.ProtoReflect.Descriptor instead.
func (*SandboxSample) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{77}
}

func (x *SandboxSample) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *SandboxSample) GetSampledAtUnixMs() int64 {
	if x != nil {
		return x.SampledAtUnixMs
	}
	return 0
}

func (x *SandboxSample) GetCpuPercent() float64 {
	if x != nil {
		return x.CpuPercent
	}
	return 0
}

func (x *SandboxSample) GetVcpus() uint32 {
	if x != nil {
		return x.Vcpus
	}
	return 0
}

func (x *SandboxSample) GetMemoryUsedBytes() uint64 {
	if x != nil {
		return x.MemoryUsedBytes
	}
	return 0
}

func (x *SandboxSample) GetMemoryTotalBytes() uint64 {
	if x != nil {
		return x.MemoryTotalBytes
	}
	return 0
}

func (x *SandboxSample) GetDiskUsedBytes() uint64 {
	if x != nil {
		return x.DiskUsedBytes
	}
	return 0
}

func (x *SandboxSample) GetDiskTotalBytes() uint64 {
	if x != nil {
		return x.DiskTotalBytes
	}
	return 0
}

func (x *SandboxSample) GetIoPressurePercent() float64 {
	if x != nil {
		return x.IoPressurePercent
	}
	return 0
}

func (x *SandboxSample) GetProcessesTotal() uint32 {
	if x != nil {
		return x.ProcessesTotal
	}
	return 0
}

func (x *SandboxSample) GetProcesses() []*ProcessInfo {
	if x != nil {
		return x.Processes
	}
	return nil
}

type EraseSandboxRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *EraseSandboxRequest) Reset() {
	*x = EraseSandboxRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[78]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *EraseSandboxRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*EraseSandboxRequest) ProtoMessage() {}

func (x *EraseSandboxRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[78]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use EraseSandboxRequest.ProtoReflect.Descriptor instead.
func (*EraseSandboxRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{78}
}

func (x *EraseSandboxRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

type EraseSandboxResponse struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	RemainingItems uint32                 `protobuf:"varint,1,opt,name=remaining_items,json=remainingItems,proto3" json:"remaining_items,omitempty"` // found by the scan after removing
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *EraseSandboxResponse) Reset() {
	*x = EraseSandboxResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[79]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *EraseSandboxResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*EraseSandboxResponse) ProtoMessage() {}

func (x *EraseSandboxResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[79]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use EraseSandboxResponse.ProtoReflect.Descriptor instead.
func (*EraseSandboxResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{79}
}

func (x *EraseSandboxResponse) GetRemainingItems() uint32 {
	if x != nil {
		return x.RemainingItems
	}
	return 0
}

type DropChunksRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Epoch         uint64                 `protobuf:"varint,1,opt,name=epoch,proto3" json:"epoch,omitempty"`
	Hashes        [][]byte               `protobuf:"bytes,2,rep,name=hashes,proto3" json:"hashes,omitempty"` // SHA-256 of each uncompressed chunk, 32 bytes
	All           bool                   `protobuf:"varint,3,opt,name=all,proto3" json:"all,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DropChunksRequest) Reset() {
	*x = DropChunksRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[80]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropChunksRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropChunksRequest) ProtoMessage() {}

func (x *DropChunksRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[80]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropChunksRequest.ProtoReflect.Descriptor instead.
func (*DropChunksRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{80}
}

func (x *DropChunksRequest) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *DropChunksRequest) GetHashes() [][]byte {
	if x != nil {
		return x.Hashes
	}
	return nil
}

func (x *DropChunksRequest) GetAll() bool {
	if x != nil {
		return x.All
	}
	return false
}

type DropChunksResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Epoch         uint64                 `protobuf:"varint,1,opt,name=epoch,proto3" json:"epoch,omitempty"` // the node's cache_epoch after the call
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DropChunksResponse) Reset() {
	*x = DropChunksResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[81]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropChunksResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropChunksResponse) ProtoMessage() {}

func (x *DropChunksResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[81]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropChunksResponse.ProtoReflect.Descriptor instead.
func (*DropChunksResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{81}
}

func (x *DropChunksResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

// MemoryKey names a memory snapshot and carries its key, sealed to the
// node. The server makes a random 32-byte key per snapshot and never reuses
// it.
type MemoryKey struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Chosen by the server, unique per sandbox and never reused: 1 to 64
	// characters of [A-Za-z0-9_-].
	MemoryId string `protobuf:"bytes,1,opt,name=memory_id,json=memoryId,proto3" json:"memory_id,omitempty"`
	// internal/memkey.Seal(node's memory_key_public, sandbox_id, memory_id,
	// key): it opens only with the node's private key and only for this
	// sandbox_id and memory_id. At most 256 bytes. Never logged, stored or
	// quoted by the node. debug_redact is a marker only: protobuf-go's
	// String() and prototext still print the field, so no side ever formats
	// a message that carries it (SuspendVMRequest, StartVMRequest) or wraps it
	// into an error.
	SealedKey []byte `protobuf:"bytes,2,opt,name=sealed_key,json=sealedKey,proto3" json:"sealed_key,omitempty"`
	// InfoResponse.memory_key_id of the key pair it was sealed to.
	KeyId         string `protobuf:"bytes,3,opt,name=key_id,json=keyId,proto3" json:"key_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *MemoryKey) Reset() {
	*x = MemoryKey{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[82]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *MemoryKey) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*MemoryKey) ProtoMessage() {}

func (x *MemoryKey) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[82]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use MemoryKey.ProtoReflect.Descriptor instead.
func (*MemoryKey) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{82}
}

func (x *MemoryKey) GetMemoryId() string {
	if x != nil {
		return x.MemoryId
	}
	return ""
}

func (x *MemoryKey) GetSealedKey() []byte {
	if x != nil {
		return x.SealedKey
	}
	return nil
}

func (x *MemoryKey) GetKeyId() string {
	if x != nil {
		return x.KeyId
	}
	return ""
}

// MemorySnapshot describes the memory snapshot a STOPPED VM holds.
type MemorySnapshot struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	MemoryId        string                 `protobuf:"bytes,1,opt,name=memory_id,json=memoryId,proto3" json:"memory_id,omitempty"`
	SizeBytes       uint64                 `protobuf:"varint,2,opt,name=size_bytes,json=sizeBytes,proto3" json:"size_bytes,omitempty"` // the file on the node's disk
	CreatedAtUnixMs int64                  `protobuf:"varint,3,opt,name=created_at_unix_ms,json=createdAtUnixMs,proto3" json:"created_at_unix_ms,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *MemorySnapshot) Reset() {
	*x = MemorySnapshot{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[83]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *MemorySnapshot) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*MemorySnapshot) ProtoMessage() {}

func (x *MemorySnapshot) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[83]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use MemorySnapshot.ProtoReflect.Descriptor instead.
func (*MemorySnapshot) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{83}
}

func (x *MemorySnapshot) GetMemoryId() string {
	if x != nil {
		return x.MemoryId
	}
	return ""
}

func (x *MemorySnapshot) GetSizeBytes() uint64 {
	if x != nil {
		return x.SizeBytes
	}
	return 0
}

func (x *MemorySnapshot) GetCreatedAtUnixMs() int64 {
	if x != nil {
		return x.CreatedAtUnixMs
	}
	return 0
}

type SuspendVMRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	// For the stop when the RAM can't be kept, as StopVMRequest.grace_seconds.
	GraceSeconds  uint32     `protobuf:"varint,2,opt,name=grace_seconds,json=graceSeconds,proto3" json:"grace_seconds,omitempty"`
	Memory        *MemoryKey `protobuf:"bytes,3,opt,name=memory,proto3" json:"memory,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuspendVMRequest) Reset() {
	*x = SuspendVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[84]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuspendVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuspendVMRequest) ProtoMessage() {}

func (x *SuspendVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[84]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuspendVMRequest.ProtoReflect.Descriptor instead.
func (*SuspendVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{84}
}

func (x *SuspendVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *SuspendVMRequest) GetGraceSeconds() uint32 {
	if x != nil {
		return x.GraceSeconds
	}
	return 0
}

func (x *SuspendVMRequest) GetMemory() *MemoryKey {
	if x != nil {
		return x.Memory
	}
	return nil
}

type DropMemoryRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	MemoryId      string                 `protobuf:"bytes,2,opt,name=memory_id,json=memoryId,proto3" json:"memory_id,omitempty"` // empty: whatever snapshot the VM holds
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DropMemoryRequest) Reset() {
	*x = DropMemoryRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[85]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropMemoryRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropMemoryRequest) ProtoMessage() {}

func (x *DropMemoryRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[85]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropMemoryRequest.ProtoReflect.Descriptor instead.
func (*DropMemoryRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{85}
}

func (x *DropMemoryRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *DropMemoryRequest) GetMemoryId() string {
	if x != nil {
		return x.MemoryId
	}
	return ""
}

type DropMemoryResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Dropped       bool                   `protobuf:"varint,1,opt,name=dropped,proto3" json:"dropped,omitempty"` // this call erased a snapshot
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DropMemoryResponse) Reset() {
	*x = DropMemoryResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[86]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropMemoryResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropMemoryResponse) ProtoMessage() {}

func (x *DropMemoryResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[86]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropMemoryResponse.ProtoReflect.Descriptor instead.
func (*DropMemoryResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{86}
}

func (x *DropMemoryResponse) GetDropped() bool {
	if x != nil {
		return x.Dropped
	}
	return false
}

type AssignVMRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Hostname      string                 `protobuf:"bytes,2,opt,name=hostname,proto3" json:"hostname,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AssignVMRequest) Reset() {
	*x = AssignVMRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[87]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AssignVMRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AssignVMRequest) ProtoMessage() {}

func (x *AssignVMRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[87]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AssignVMRequest.ProtoReflect.Descriptor instead.
func (*AssignVMRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{87}
}

func (x *AssignVMRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *AssignVMRequest) GetHostname() string {
	if x != nil {
		return x.Hostname
	}
	return ""
}

type OpenInspectorRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Chosen by the server: 1 to 64 characters of [A-Za-z0-9_-].
	InspectorId string `protobuf:"bytes,1,opt,name=inspector_id,json=inspectorId,proto3" json:"inspector_id,omitempty"`
	// The manifest to read (snapformat.ManifestKey).
	ManifestKey string `protobuf:"bytes,2,opt,name=manifest_key,json=manifestKey,proto3" json:"manifest_key,omitempty"`
	// Empty: the manifest's image. Anything else must be the manifest's image
	// (INVALID_ARGUMENT otherwise): the inspector never uses another base.
	Image string `protobuf:"bytes,3,opt,name=image,proto3" json:"image,omitempty"`
	// 0: 300. At most 1800 (INVALID_ARGUMENT above).
	IdleSeconds uint32 `protobuf:"varint,4,opt,name=idle_seconds,json=idleSeconds,proto3" json:"idle_seconds,omitempty"`
	// As CreateVMRequest.prefetch_chunks: chunks to fetch first, for example
	// the ones an earlier walk of the same manifest read.
	PrefetchChunks []uint32 `protobuf:"varint,5,rep,packed,name=prefetch_chunks,json=prefetchChunks,proto3" json:"prefetch_chunks,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *OpenInspectorRequest) Reset() {
	*x = OpenInspectorRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[88]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OpenInspectorRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OpenInspectorRequest) ProtoMessage() {}

func (x *OpenInspectorRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[88]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OpenInspectorRequest.ProtoReflect.Descriptor instead.
func (*OpenInspectorRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{88}
}

func (x *OpenInspectorRequest) GetInspectorId() string {
	if x != nil {
		return x.InspectorId
	}
	return ""
}

func (x *OpenInspectorRequest) GetManifestKey() string {
	if x != nil {
		return x.ManifestKey
	}
	return ""
}

func (x *OpenInspectorRequest) GetImage() string {
	if x != nil {
		return x.Image
	}
	return ""
}

func (x *OpenInspectorRequest) GetIdleSeconds() uint32 {
	if x != nil {
		return x.IdleSeconds
	}
	return 0
}

func (x *OpenInspectorRequest) GetPrefetchChunks() []uint32 {
	if x != nil {
		return x.PrefetchChunks
	}
	return nil
}

// Inspector is an inspector that is ready.
type Inspector struct {
	state       protoimpl.MessageState `protogen:"open.v1"`
	InspectorId string                 `protobuf:"bytes,1,opt,name=inspector_id,json=inspectorId,proto3" json:"inspector_id,omitempty"`
	ManifestKey string                 `protobuf:"bytes,2,opt,name=manifest_key,json=manifestKey,proto3" json:"manifest_key,omitempty"`
	Image       string                 `protobuf:"bytes,3,opt,name=image,proto3" json:"image,omitempty"` // the base image it uses: the manifest's
	// When the node deletes it if no call comes before; each call moves it.
	IdleExpiresAtUnixMs int64 `protobuf:"varint,4,opt,name=idle_expires_at_unix_ms,json=idleExpiresAtUnixMs,proto3" json:"idle_expires_at_unix_ms,omitempty"`
	// When the node deletes it whatever its calls (30 minutes after ready).
	ExpiresAtUnixMs int64 `protobuf:"varint,5,opt,name=expires_at_unix_ms,json=expiresAtUnixMs,proto3" json:"expires_at_unix_ms,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *Inspector) Reset() {
	*x = Inspector{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[89]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Inspector) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Inspector) ProtoMessage() {}

func (x *Inspector) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[89]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Inspector.ProtoReflect.Descriptor instead.
func (*Inspector) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{89}
}

func (x *Inspector) GetInspectorId() string {
	if x != nil {
		return x.InspectorId
	}
	return ""
}

func (x *Inspector) GetManifestKey() string {
	if x != nil {
		return x.ManifestKey
	}
	return ""
}

func (x *Inspector) GetImage() string {
	if x != nil {
		return x.Image
	}
	return ""
}

func (x *Inspector) GetIdleExpiresAtUnixMs() int64 {
	if x != nil {
		return x.IdleExpiresAtUnixMs
	}
	return 0
}

func (x *Inspector) GetExpiresAtUnixMs() int64 {
	if x != nil {
		return x.ExpiresAtUnixMs
	}
	return 0
}

type CloseInspectorRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	InspectorId   string                 `protobuf:"bytes,1,opt,name=inspector_id,json=inspectorId,proto3" json:"inspector_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CloseInspectorRequest) Reset() {
	*x = CloseInspectorRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[90]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CloseInspectorRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CloseInspectorRequest) ProtoMessage() {}

func (x *CloseInspectorRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[90]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CloseInspectorRequest.ProtoReflect.Descriptor instead.
func (*CloseInspectorRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{90}
}

func (x *CloseInspectorRequest) GetInspectorId() string {
	if x != nil {
		return x.InspectorId
	}
	return ""
}

type CloseInspectorResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CloseInspectorResponse) Reset() {
	*x = CloseInspectorResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[91]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CloseInspectorResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CloseInspectorResponse) ProtoMessage() {}

func (x *CloseInspectorResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[91]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CloseInspectorResponse.ProtoReflect.Descriptor instead.
func (*CloseInspectorResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{91}
}

type InspectTreeRequest struct {
	state       protoimpl.MessageState `protogen:"open.v1"`
	InspectorId string                 `protobuf:"bytes,1,opt,name=inspector_id,json=inspectorId,proto3" json:"inspector_id,omitempty"`
	// 0: 1,000,000. At most 1,000,000 (INVALID_ARGUMENT above).
	MaxEntries    uint32 `protobuf:"varint,2,opt,name=max_entries,json=maxEntries,proto3" json:"max_entries,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectTreeRequest) Reset() {
	*x = InspectTreeRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[92]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectTreeRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectTreeRequest) ProtoMessage() {}

func (x *InspectTreeRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[92]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectTreeRequest.ProtoReflect.Descriptor instead.
func (*InspectTreeRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{92}
}

func (x *InspectTreeRequest) GetInspectorId() string {
	if x != nil {
		return x.InspectorId
	}
	return ""
}

func (x *InspectTreeRequest) GetMaxEntries() uint32 {
	if x != nil {
		return x.MaxEntries
	}
	return 0
}

// InspectEntry is one regular file or symlink of a snapshot that is user
// data.
type InspectEntry struct {
	state       protoimpl.MessageState `protogen:"open.v1"`
	Path        string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"` // absolute, as the inspector path rules say
	Kind        EntryKind              `protobuf:"varint,2,opt,name=kind,proto3,enum=bbraft.node.v1.EntryKind" json:"kind,omitempty"`
	Size        uint64                 `protobuf:"varint,3,opt,name=size,proto3" json:"size,omitempty"` // a symlink: the length of its target
	MtimeUnixNs int64                  `protobuf:"varint,4,opt,name=mtime_unix_ns,json=mtimeUnixNs,proto3" json:"mtime_unix_ns,omitempty"`
	CtimeUnixNs int64                  `protobuf:"varint,5,opt,name=ctime_unix_ns,json=ctimeUnixNs,proto3" json:"ctime_unix_ns,omitempty"`
	Mode        uint32                 `protobuf:"varint,6,opt,name=mode,proto3" json:"mode,omitempty"`                              // permission bits incl. setuid/setgid/sticky (0o7777)
	LinkTarget  string                 `protobuf:"bytes,7,opt,name=link_target,json=linkTarget,proto3" json:"link_target,omitempty"` // a symlink's target as stored; empty for a file
	// Set by the node, never by the guest: one of the files every first boot
	// writes (/etc/machine-id, /etc/.updated, /var/.updated,
	// /etc/ld.so.cache). They are real user data, sent like the others;
	// clients may fold them.
	System        bool `protobuf:"varint,8,opt,name=system,proto3" json:"system,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectEntry) Reset() {
	*x = InspectEntry{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[93]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectEntry) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectEntry) ProtoMessage() {}

func (x *InspectEntry) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[93]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectEntry.ProtoReflect.Descriptor instead.
func (*InspectEntry) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{93}
}

func (x *InspectEntry) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *InspectEntry) GetKind() EntryKind {
	if x != nil {
		return x.Kind
	}
	return EntryKind_ENTRY_KIND_UNSPECIFIED
}

func (x *InspectEntry) GetSize() uint64 {
	if x != nil {
		return x.Size
	}
	return 0
}

func (x *InspectEntry) GetMtimeUnixNs() int64 {
	if x != nil {
		return x.MtimeUnixNs
	}
	return 0
}

func (x *InspectEntry) GetCtimeUnixNs() int64 {
	if x != nil {
		return x.CtimeUnixNs
	}
	return 0
}

func (x *InspectEntry) GetMode() uint32 {
	if x != nil {
		return x.Mode
	}
	return 0
}

func (x *InspectEntry) GetLinkTarget() string {
	if x != nil {
		return x.LinkTarget
	}
	return ""
}

func (x *InspectEntry) GetSystem() bool {
	if x != nil {
		return x.System
	}
	return false
}

// InspectSummary ends an InspectTree stream.
type InspectSummary struct {
	state       protoimpl.MessageState `protogen:"open.v1"`
	FileCount   uint64                 `protobuf:"varint,1,opt,name=file_count,json=fileCount,proto3" json:"file_count,omitempty"`       // entries sent
	TotalBytes  uint64                 `protobuf:"varint,2,opt,name=total_bytes,json=totalBytes,proto3" json:"total_bytes,omitempty"`    // the sizes of the regular files sent
	SkippedBase uint64                 `protobuf:"varint,3,opt,name=skipped_base,json=skippedBase,proto3" json:"skipped_base,omitempty"` // base regular files and symlinks left out
	// Entries left out that are neither base nor sendable: devices, fifos,
	// sockets, and paths or link targets that are over 4096 bytes or not
	// valid UTF-8.
	SkippedOther  uint64 `protobuf:"varint,4,opt,name=skipped_other,json=skippedOther,proto3" json:"skipped_other,omitempty"`
	Unreadable    uint64 `protobuf:"varint,5,opt,name=unreadable,proto3" json:"unreadable,omitempty"` // directories the guest could not read
	Truncated     bool   `protobuf:"varint,6,opt,name=truncated,proto3" json:"truncated,omitempty"`   // the walk stopped at max_entries
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectSummary) Reset() {
	*x = InspectSummary{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[94]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectSummary) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectSummary) ProtoMessage() {}

func (x *InspectSummary) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[94]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectSummary.ProtoReflect.Descriptor instead.
func (*InspectSummary) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{94}
}

func (x *InspectSummary) GetFileCount() uint64 {
	if x != nil {
		return x.FileCount
	}
	return 0
}

func (x *InspectSummary) GetTotalBytes() uint64 {
	if x != nil {
		return x.TotalBytes
	}
	return 0
}

func (x *InspectSummary) GetSkippedBase() uint64 {
	if x != nil {
		return x.SkippedBase
	}
	return 0
}

func (x *InspectSummary) GetSkippedOther() uint64 {
	if x != nil {
		return x.SkippedOther
	}
	return 0
}

func (x *InspectSummary) GetUnreadable() uint64 {
	if x != nil {
		return x.Unreadable
	}
	return 0
}

func (x *InspectSummary) GetTruncated() bool {
	if x != nil {
		return x.Truncated
	}
	return false
}

type InspectTreeResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Part:
	//
	//	*InspectTreeResponse_Entry
	//	*InspectTreeResponse_Summary
	Part          isInspectTreeResponse_Part `protobuf_oneof:"part"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectTreeResponse) Reset() {
	*x = InspectTreeResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[95]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectTreeResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectTreeResponse) ProtoMessage() {}

func (x *InspectTreeResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[95]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectTreeResponse.ProtoReflect.Descriptor instead.
func (*InspectTreeResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{95}
}

func (x *InspectTreeResponse) GetPart() isInspectTreeResponse_Part {
	if x != nil {
		return x.Part
	}
	return nil
}

func (x *InspectTreeResponse) GetEntry() *InspectEntry {
	if x != nil {
		if x, ok := x.Part.(*InspectTreeResponse_Entry); ok {
			return x.Entry
		}
	}
	return nil
}

func (x *InspectTreeResponse) GetSummary() *InspectSummary {
	if x != nil {
		if x, ok := x.Part.(*InspectTreeResponse_Summary); ok {
			return x.Summary
		}
	}
	return nil
}

type isInspectTreeResponse_Part interface {
	isInspectTreeResponse_Part()
}

type InspectTreeResponse_Entry struct {
	Entry *InspectEntry `protobuf:"bytes,1,opt,name=entry,proto3,oneof"`
}

type InspectTreeResponse_Summary struct {
	Summary *InspectSummary `protobuf:"bytes,2,opt,name=summary,proto3,oneof"` // exactly one, the last message
}

func (*InspectTreeResponse_Entry) isInspectTreeResponse_Part() {}

func (*InspectTreeResponse_Summary) isInspectTreeResponse_Part() {}

type InspectReadRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	InspectorId   string                 `protobuf:"bytes,1,opt,name=inspector_id,json=inspectorId,proto3" json:"inspector_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`      // absolute, as the inspector path rules say
	Offset        uint64                 `protobuf:"varint,3,opt,name=offset,proto3" json:"offset,omitempty"` // a regular file only
	Length        uint64                 `protobuf:"varint,4,opt,name=length,proto3" json:"length,omitempty"` // a regular file only; 0: to the end
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectReadRequest) Reset() {
	*x = InspectReadRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[96]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectReadRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectReadRequest) ProtoMessage() {}

func (x *InspectReadRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[96]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectReadRequest.ProtoReflect.Descriptor instead.
func (*InspectReadRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{96}
}

func (x *InspectReadRequest) GetInspectorId() string {
	if x != nil {
		return x.InspectorId
	}
	return ""
}

func (x *InspectReadRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *InspectReadRequest) GetOffset() uint64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *InspectReadRequest) GetLength() uint64 {
	if x != nil {
		return x.Length
	}
	return 0
}

// InspectReadHeader is the first message of an InspectRead stream.
type InspectReadHeader struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// path and name as requested ("/" has the name "/"); type REGULAR or
	// DIRECTORY; is_symlink false. For a directory, size is total_bytes.
	Info *FileInfo `protobuf:"bytes,1,opt,name=info,proto3" json:"info,omitempty"`
	// A regular file: 1, its size and 0. A directory: what the tar archive
	// holds (files and symlinks; directories not counted), the sizes of its
	// regular files, and the base regular files and symlinks under it that
	// were left out.
	FileCount     uint64 `protobuf:"varint,2,opt,name=file_count,json=fileCount,proto3" json:"file_count,omitempty"`
	TotalBytes    uint64 `protobuf:"varint,3,opt,name=total_bytes,json=totalBytes,proto3" json:"total_bytes,omitempty"`
	SkippedBase   uint64 `protobuf:"varint,4,opt,name=skipped_base,json=skippedBase,proto3" json:"skipped_base,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectReadHeader) Reset() {
	*x = InspectReadHeader{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[97]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectReadHeader) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectReadHeader) ProtoMessage() {}

func (x *InspectReadHeader) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[97]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectReadHeader.ProtoReflect.Descriptor instead.
func (*InspectReadHeader) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{97}
}

func (x *InspectReadHeader) GetInfo() *FileInfo {
	if x != nil {
		return x.Info
	}
	return nil
}

func (x *InspectReadHeader) GetFileCount() uint64 {
	if x != nil {
		return x.FileCount
	}
	return 0
}

func (x *InspectReadHeader) GetTotalBytes() uint64 {
	if x != nil {
		return x.TotalBytes
	}
	return 0
}

func (x *InspectReadHeader) GetSkippedBase() uint64 {
	if x != nil {
		return x.SkippedBase
	}
	return 0
}

type InspectReadResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Part:
	//
	//	*InspectReadResponse_Header
	//	*InspectReadResponse_Data
	Part          isInspectReadResponse_Part `protobuf_oneof:"part"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectReadResponse) Reset() {
	*x = InspectReadResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[98]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectReadResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectReadResponse) ProtoMessage() {}

func (x *InspectReadResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[98]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectReadResponse.ProtoReflect.Descriptor instead.
func (*InspectReadResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{98}
}

func (x *InspectReadResponse) GetPart() isInspectReadResponse_Part {
	if x != nil {
		return x.Part
	}
	return nil
}

func (x *InspectReadResponse) GetHeader() *InspectReadHeader {
	if x != nil {
		if x, ok := x.Part.(*InspectReadResponse_Header); ok {
			return x.Header
		}
	}
	return nil
}

func (x *InspectReadResponse) GetData() []byte {
	if x != nil {
		if x, ok := x.Part.(*InspectReadResponse_Data); ok {
			return x.Data
		}
	}
	return nil
}

type isInspectReadResponse_Part interface {
	isInspectReadResponse_Part()
}

type InspectReadResponse_Header struct {
	Header *InspectReadHeader `protobuf:"bytes,1,opt,name=header,proto3,oneof"` // first message
}

type InspectReadResponse_Data struct {
	Data []byte `protobuf:"bytes,2,opt,name=data,proto3,oneof"`
}

func (*InspectReadResponse_Header) isInspectReadResponse_Part() {}

func (*InspectReadResponse_Data) isInspectReadResponse_Part() {}

// InspectError is the status detail of every inspector NOT_FOUND and
// FAILED_PRECONDITION that names a path (grpc-go: status.WithDetails).
type InspectError struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Reason        InspectReason          `protobuf:"varint,1,opt,name=reason,proto3,enum=bbraft.node.v1.InspectReason" json:"reason,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InspectError) Reset() {
	*x = InspectError{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[99]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InspectError) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InspectError) ProtoMessage() {}

func (x *InspectError) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[99]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InspectError.ProtoReflect.Descriptor instead.
func (*InspectError) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{99}
}

func (x *InspectError) GetReason() InspectReason {
	if x != nil {
		return x.Reason
	}
	return InspectReason_INSPECT_REASON_UNSPECIFIED
}

type SearchFilesRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`       // a directory; empty: /home/user
	Pattern       string                 `protobuf:"bytes,3,opt,name=pattern,proto3" json:"pattern,omitempty"` // glob on the name
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SearchFilesRequest) Reset() {
	*x = SearchFilesRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[100]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SearchFilesRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SearchFilesRequest) ProtoMessage() {}

func (x *SearchFilesRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[100]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SearchFilesRequest.ProtoReflect.Descriptor instead.
func (*SearchFilesRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{100}
}

func (x *SearchFilesRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *SearchFilesRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *SearchFilesRequest) GetPattern() string {
	if x != nil {
		return x.Pattern
	}
	return ""
}

type SearchFilesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Paths         []string               `protobuf:"bytes,1,rep,name=paths,proto3" json:"paths,omitempty"` // canonical absolute paths, at most 10,000
	Truncated     bool                   `protobuf:"varint,2,opt,name=truncated,proto3" json:"truncated,omitempty"`
	Errors        []string               `protobuf:"bytes,3,rep,name=errors,proto3" json:"errors,omitempty"` // what could not be searched; at most 100
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SearchFilesResponse) Reset() {
	*x = SearchFilesResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[101]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SearchFilesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SearchFilesResponse) ProtoMessage() {}

func (x *SearchFilesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[101]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SearchFilesResponse.ProtoReflect.Descriptor instead.
func (*SearchFilesResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{101}
}

func (x *SearchFilesResponse) GetPaths() []string {
	if x != nil {
		return x.Paths
	}
	return nil
}

func (x *SearchFilesResponse) GetTruncated() bool {
	if x != nil {
		return x.Truncated
	}
	return false
}

func (x *SearchFilesResponse) GetErrors() []string {
	if x != nil {
		return x.Errors
	}
	return nil
}

type FindInFilesRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"` // a directory or a regular file; empty: /home/user
	Pattern       string                 `protobuf:"bytes,3,opt,name=pattern,proto3" json:"pattern,omitempty"`
	Regex         bool                   `protobuf:"varint,4,opt,name=regex,proto3" json:"regex,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FindInFilesRequest) Reset() {
	*x = FindInFilesRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[102]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FindInFilesRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FindInFilesRequest) ProtoMessage() {}

func (x *FindInFilesRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[102]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FindInFilesRequest.ProtoReflect.Descriptor instead.
func (*FindInFilesRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{102}
}

func (x *FindInFilesRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *FindInFilesRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *FindInFilesRequest) GetPattern() string {
	if x != nil {
		return x.Pattern
	}
	return ""
}

func (x *FindInFilesRequest) GetRegex() bool {
	if x != nil {
		return x.Regex
	}
	return false
}

// FindMatch is one line that matched.
type FindMatch struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Path          string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"`       // canonical absolute path of the file
	Line          uint32                 `protobuf:"varint,2,opt,name=line,proto3" json:"line,omitempty"`      // from 1
	Content       string                 `protobuf:"bytes,3,opt,name=content,proto3" json:"content,omitempty"` // the line, at most 500 characters
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FindMatch) Reset() {
	*x = FindMatch{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[103]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FindMatch) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FindMatch) ProtoMessage() {}

func (x *FindMatch) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[103]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FindMatch.ProtoReflect.Descriptor instead.
func (*FindMatch) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{103}
}

func (x *FindMatch) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *FindMatch) GetLine() uint32 {
	if x != nil {
		return x.Line
	}
	return 0
}

func (x *FindMatch) GetContent() string {
	if x != nil {
		return x.Content
	}
	return ""
}

type FindInFilesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Matches       []*FindMatch           `protobuf:"bytes,1,rep,name=matches,proto3" json:"matches,omitempty"` // at most 1,000
	Truncated     bool                   `protobuf:"varint,2,opt,name=truncated,proto3" json:"truncated,omitempty"`
	Errors        []string               `protobuf:"bytes,3,rep,name=errors,proto3" json:"errors,omitempty"` // what could not be searched; at most 100
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FindInFilesResponse) Reset() {
	*x = FindInFilesResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[104]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FindInFilesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FindInFilesResponse) ProtoMessage() {}

func (x *FindInFilesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[104]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FindInFilesResponse.ProtoReflect.Descriptor instead.
func (*FindInFilesResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{104}
}

func (x *FindInFilesResponse) GetMatches() []*FindMatch {
	if x != nil {
		return x.Matches
	}
	return nil
}

func (x *FindInFilesResponse) GetTruncated() bool {
	if x != nil {
		return x.Truncated
	}
	return false
}

func (x *FindInFilesResponse) GetErrors() []string {
	if x != nil {
		return x.Errors
	}
	return nil
}

type ReplaceInFilesRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Paths         []string               `protobuf:"bytes,2,rep,name=paths,proto3" json:"paths,omitempty"` // 1 to 100; the same path twice gets two results
	Pattern       string                 `protobuf:"bytes,3,opt,name=pattern,proto3" json:"pattern,omitempty"`
	NewValue      string                 `protobuf:"bytes,4,opt,name=new_value,json=newValue,proto3" json:"new_value,omitempty"` // "" deletes the occurrences
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReplaceInFilesRequest) Reset() {
	*x = ReplaceInFilesRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[105]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReplaceInFilesRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReplaceInFilesRequest) ProtoMessage() {}

func (x *ReplaceInFilesRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[105]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReplaceInFilesRequest.ProtoReflect.Descriptor instead.
func (*ReplaceInFilesRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{105}
}

func (x *ReplaceInFilesRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *ReplaceInFilesRequest) GetPaths() []string {
	if x != nil {
		return x.Paths
	}
	return nil
}

func (x *ReplaceInFilesRequest) GetPattern() string {
	if x != nil {
		return x.Pattern
	}
	return ""
}

func (x *ReplaceInFilesRequest) GetNewValue() string {
	if x != nil {
		return x.NewValue
	}
	return ""
}

// ReplaceResult is the outcome for one path of ReplaceInFiles.
type ReplaceResult struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Path          string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"` // as in the request
	Ok            bool                   `protobuf:"varint,2,opt,name=ok,proto3" json:"ok,omitempty"`
	Replacements  uint32                 `protobuf:"varint,3,opt,name=replacements,proto3" json:"replacements,omitempty"`
	Error         string                 `protobuf:"bytes,4,opt,name=error,proto3" json:"error,omitempty"` // when not ok; see ReplaceInFiles
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReplaceResult) Reset() {
	*x = ReplaceResult{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[106]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReplaceResult) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReplaceResult) ProtoMessage() {}

func (x *ReplaceResult) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[106]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReplaceResult.ProtoReflect.Descriptor instead.
func (*ReplaceResult) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{106}
}

func (x *ReplaceResult) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *ReplaceResult) GetOk() bool {
	if x != nil {
		return x.Ok
	}
	return false
}

func (x *ReplaceResult) GetReplacements() uint32 {
	if x != nil {
		return x.Replacements
	}
	return 0
}

func (x *ReplaceResult) GetError() string {
	if x != nil {
		return x.Error
	}
	return ""
}

type ReplaceInFilesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Results       []*ReplaceResult       `protobuf:"bytes,1,rep,name=results,proto3" json:"results,omitempty"` // one per path, in request order
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReplaceInFilesResponse) Reset() {
	*x = ReplaceInFilesResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[107]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReplaceInFilesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReplaceInFilesResponse) ProtoMessage() {}

func (x *ReplaceInFilesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[107]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReplaceInFilesResponse.ProtoReflect.Descriptor instead.
func (*ReplaceInFilesResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{107}
}

func (x *ReplaceInFilesResponse) GetResults() []*ReplaceResult {
	if x != nil {
		return x.Results
	}
	return nil
}

type RemoveSSHKeysRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Fingerprints  []string               `protobuf:"bytes,2,rep,name=fingerprints,proto3" json:"fingerprints,omitempty"` // "SHA256:..."; at most 1024
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RemoveSSHKeysRequest) Reset() {
	*x = RemoveSSHKeysRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[108]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RemoveSSHKeysRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RemoveSSHKeysRequest) ProtoMessage() {}

func (x *RemoveSSHKeysRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[108]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RemoveSSHKeysRequest.ProtoReflect.Descriptor instead.
func (*RemoveSSHKeysRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{108}
}

func (x *RemoveSSHKeysRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *RemoveSSHKeysRequest) GetFingerprints() []string {
	if x != nil {
		return x.Fingerprints
	}
	return nil
}

type RemoveSSHKeysResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	RemovedLines  uint32                 `protobuf:"varint,1,opt,name=removed_lines,json=removedLines,proto3" json:"removed_lines,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RemoveSSHKeysResponse) Reset() {
	*x = RemoveSSHKeysResponse{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[109]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RemoveSSHKeysResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RemoveSSHKeysResponse) ProtoMessage() {}

func (x *RemoveSSHKeysResponse) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[109]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RemoveSSHKeysResponse.ProtoReflect.Descriptor instead.
func (*RemoveSSHKeysResponse) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{109}
}

func (x *RemoveSSHKeysResponse) GetRemovedLines() uint32 {
	if x != nil {
		return x.RemovedLines
	}
	return 0
}

type SetSSHIngressRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	SandboxId string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	// true opens the ingress again; false, the default, closes it.
	Open          bool `protobuf:"varint,2,opt,name=open,proto3" json:"open,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SetSSHIngressRequest) Reset() {
	*x = SetSSHIngressRequest{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[110]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetSSHIngressRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetSSHIngressRequest) ProtoMessage() {}

func (x *SetSSHIngressRequest) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[110]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SetSSHIngressRequest.ProtoReflect.Descriptor instead.
func (*SetSSHIngressRequest) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{110}
}

func (x *SetSSHIngressRequest) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *SetSSHIngressRequest) GetOpen() bool {
	if x != nil {
		return x.Open
	}
	return false
}

type ExecEvent_Started struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Pid           int32                  `protobuf:"varint,1,opt,name=pid,proto3" json:"pid,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExecEvent_Started) Reset() {
	*x = ExecEvent_Started{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[113]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExecEvent_Started) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExecEvent_Started) ProtoMessage() {}

func (x *ExecEvent_Started) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[113]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExecEvent_Started.ProtoReflect.Descriptor instead.
func (*ExecEvent_Started) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{14, 0}
}

func (x *ExecEvent_Started) GetPid() int32 {
	if x != nil {
		return x.Pid
	}
	return 0
}

type ExecEvent_Exit struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Unset when the command did not exit by itself (signal, timeout).
	ExitCode      *int32 `protobuf:"varint,1,opt,name=exit_code,json=exitCode,proto3,oneof" json:"exit_code,omitempty"`
	Signal        string `protobuf:"bytes,2,opt,name=signal,proto3" json:"signal,omitempty"` // e.g. "SIGKILL", empty when it exited
	TimedOut      bool   `protobuf:"varint,3,opt,name=timed_out,json=timedOut,proto3" json:"timed_out,omitempty"`
	OomKilled     bool   `protobuf:"varint,4,opt,name=oom_killed,json=oomKilled,proto3" json:"oom_killed,omitempty"`
	DurationMs    int64  `protobuf:"varint,5,opt,name=duration_ms,json=durationMs,proto3" json:"duration_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExecEvent_Exit) Reset() {
	*x = ExecEvent_Exit{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[114]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExecEvent_Exit) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExecEvent_Exit) ProtoMessage() {}

func (x *ExecEvent_Exit) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[114]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExecEvent_Exit.ProtoReflect.Descriptor instead.
func (*ExecEvent_Exit) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{14, 1}
}

func (x *ExecEvent_Exit) GetExitCode() int32 {
	if x != nil && x.ExitCode != nil {
		return *x.ExitCode
	}
	return 0
}

func (x *ExecEvent_Exit) GetSignal() string {
	if x != nil {
		return x.Signal
	}
	return ""
}

func (x *ExecEvent_Exit) GetTimedOut() bool {
	if x != nil {
		return x.TimedOut
	}
	return false
}

func (x *ExecEvent_Exit) GetOomKilled() bool {
	if x != nil {
		return x.OomKilled
	}
	return false
}

func (x *ExecEvent_Exit) GetDurationMs() int64 {
	if x != nil {
		return x.DurationMs
	}
	return 0
}

type PutFileRequest_Header struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	SandboxId     string                 `protobuf:"bytes,1,opt,name=sandbox_id,json=sandboxId,proto3" json:"sandbox_id,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	Mode          uint32                 `protobuf:"varint,3,opt,name=mode,proto3" json:"mode,omitempty"` // permission bits; 0 means 0644
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PutFileRequest_Header) Reset() {
	*x = PutFileRequest_Header{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[115]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PutFileRequest_Header) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PutFileRequest_Header) ProtoMessage() {}

func (x *PutFileRequest_Header) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[115]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PutFileRequest_Header.ProtoReflect.Descriptor instead.
func (*PutFileRequest_Header) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{15, 0}
}

func (x *PutFileRequest_Header) GetSandboxId() string {
	if x != nil {
		return x.SandboxId
	}
	return ""
}

func (x *PutFileRequest_Header) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *PutFileRequest_Header) GetMode() uint32 {
	if x != nil {
		return x.Mode
	}
	return 0
}

type ProcessEvent_Attached struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Process       *Process               `protobuf:"bytes,1,opt,name=process,proto3" json:"process,omitempty"`
	StdoutOffset  int64                  `protobuf:"varint,2,opt,name=stdout_offset,json=stdoutOffset,proto3" json:"stdout_offset,omitempty"` // where this stream's stdout starts
	StderrOffset  int64                  `protobuf:"varint,3,opt,name=stderr_offset,json=stderrOffset,proto3" json:"stderr_offset,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ProcessEvent_Attached) Reset() {
	*x = ProcessEvent_Attached{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[118]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ProcessEvent_Attached) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ProcessEvent_Attached) ProtoMessage() {}

func (x *ProcessEvent_Attached) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[118]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ProcessEvent_Attached.ProtoReflect.Descriptor instead.
func (*ProcessEvent_Attached) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{28, 0}
}

func (x *ProcessEvent_Attached) GetProcess() *Process {
	if x != nil {
		return x.Process
	}
	return nil
}

func (x *ProcessEvent_Attached) GetStdoutOffset() int64 {
	if x != nil {
		return x.StdoutOffset
	}
	return 0
}

func (x *ProcessEvent_Attached) GetStderrOffset() int64 {
	if x != nil {
		return x.StderrOffset
	}
	return 0
}

type ProcessEvent_Chunk struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Data          []byte                 `protobuf:"bytes,1,opt,name=data,proto3" json:"data,omitempty"`
	NextOffset    int64                  `protobuf:"varint,2,opt,name=next_offset,json=nextOffset,proto3" json:"next_offset,omitempty"` // log offset just after data
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ProcessEvent_Chunk) Reset() {
	*x = ProcessEvent_Chunk{}
	mi := &file_bbraft_node_v1_node_proto_msgTypes[119]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ProcessEvent_Chunk) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ProcessEvent_Chunk) ProtoMessage() {}

func (x *ProcessEvent_Chunk) ProtoReflect() protoreflect.Message {
	mi := &file_bbraft_node_v1_node_proto_msgTypes[119]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ProcessEvent_Chunk.ProtoReflect.Descriptor instead.
func (*ProcessEvent_Chunk) Descriptor() ([]byte, []int) {
	return file_bbraft_node_v1_node_proto_rawDescGZIP(), []int{28, 1}
}

func (x *ProcessEvent_Chunk) GetData() []byte {
	if x != nil {
		return x.Data
	}
	return nil
}

func (x *ProcessEvent_Chunk) GetNextOffset() int64 {
	if x != nil {
		return x.NextOffset
	}
	return 0
}

var File_bbraft_node_v1_node_proto protoreflect.FileDescriptor

const file_bbraft_node_v1_node_proto_rawDesc = "" +
	"\n" +
	"\x19bbraft/node/v1/node.proto\x12\x0ebbraft.node.v1\"\r\n" +
	"\vInfoRequest\"\x8f\v\n" +
	"\fInfoResponse\x12\x17\n" +
	"\anode_id\x18\x01 \x01(\tR\x06nodeId\x12\x14\n" +
	"\x05vcpus\x18\x02 \x01(\rR\x05vcpus\x12\x1d\n" +
	"\n" +
	"memory_mib\x18\x03 \x01(\x04R\tmemoryMib\x12\"\n" +
	"\rdisk_free_mib\x18\x04 \x01(\x04R\vdiskFreeMib\x12\x1b\n" +
	"\tcpu_model\x18\x05 \x01(\tR\bcpuModel\x12!\n" +
	"\fqemu_version\x18\x06 \x01(\tR\vqemuVersion\x12-\n" +
	"\x06images\x18\a \x03(\v2\x15.bbraft.node.v1.ImageR\x06images\x126\n" +
	"\tsnapshots\x18\b \x03(\v2\x18.bbraft.node.v1.SnapshotR\tsnapshots\x12#\n" +
	"\rdefault_image\x18\t \x01(\tR\fdefaultImage\x12,\n" +
	"\x12self_fence_seconds\x18\n" +
	" \x01(\rR\x10selfFenceSeconds\x12)\n" +
	"\x10recent_manifests\x18\v \x03(\tR\x0frecentManifests\x12!\n" +
	"\flazy_restore\x18\f \x01(\bR\vlazyRestore\x12!\n" +
	"\fport_streams\x18\r \x01(\bR\vportStreams\x12\x1f\n" +
	"\vguest_calls\x18\x0e \x01(\bR\n" +
	"guestCalls\x12\x1b\n" +
	"\traw_ports\x18\x0f \x01(\bR\brawPorts\x12\x18\n" +
	"\adesktop\x18\x10 \x01(\bR\adesktop\x12\x16\n" +
	"\x06health\x18\x11 \x01(\bR\x06health\x124\n" +
	"\x17max_port_streams_per_vm\x18\x12 \x01(\rR\x13maxPortStreamsPerVm\x12%\n" +
	"\x0ecommand_output\x18\x13 \x01(\bR\rcommandOutput\x12 \n" +
	"\venvironment\x18\x14 \x01(\bR\venvironment\x12\x1c\n" +
	"\tprocesses\x18\x15 \x01(\bR\tprocesses\x12\x14\n" +
	"\x05erase\x18\x16 \x01(\bR\x05erase\x12\x1f\n" +
	"\vcache_epoch\x18\x17 \x01(\x04R\n" +
	"cacheEpoch\x12#\n" +
	"\rjournal_bytes\x18\x18 \x01(\x04R\fjournalBytes\x12)\n" +
	"\x10memory_snapshots\x18\x19 \x01(\bR\x0fmemorySnapshots\x122\n" +
	"\x15memory_snapshot_bytes\x18\x1a \x01(\x04R\x13memorySnapshotBytes\x12\x16\n" +
	"\x06assign\x18\x1b \x01(\bR\x06assign\x12*\n" +
	"\x11memory_key_public\x18\x1c \x01(\fR\x0fmemoryKeyPublic\x12\"\n" +
	"\rmemory_key_id\x18\x1d \x01(\tR\vmemoryKeyId\x12\x1c\n" +
	"\tinspector\x18\x1e \x01(\bR\tinspector\x12\x1f\n" +
	"\vfile_search\x18\x1f \x01(\bR\n" +
	"fileSearch\x12%\n" +
	"\x0einspectors_max\x18  \x01(\rR\rinspectorsMax\x12\x16\n" +
	"\x06logins\x18! \x01(\bR\x06logins\x12#\n" +
	"\rdesktop_views\x18\" \x01(\bR\fdesktopViews\x12\x1f\n" +
	"\vssh_ingress\x18# \x01(\bR\n" +
	"sshIngress\x12\x1f\n" +
	"\vhost_kernel\x18$ \x01(\tR\n" +
	"hostKernel\x12B\n" +
	"\x0evsock_kick_fix\x18% \x01(\x0e2\x1c.bbraft.node.v1.VsockKickFixR\fvsockKickFix\x12\x1d\n" +
	"\n" +
	"ring_fills\x18& \x01(\x04R\tringFills\x12*\n" +
	"\x11ring_fills_capped\x18' \x01(\x04R\x0fringFillsCapped\"/\n" +
	"\x05Image\x12\x0e\n" +
	"\x02id\x18\x01 \x01(\tR\x02id\x12\x16\n" +
	"\x06sha256\x18\x02 \x01(\tR\x06sha256\"[\n" +
	"\tResources\x12\x14\n" +
	"\x05vcpus\x18\x01 \x01(\rR\x05vcpus\x12\x1d\n" +
	"\n" +
	"memory_mib\x18\x02 \x01(\x04R\tmemoryMib\x12\x19\n" +
	"\bdisk_gib\x18\x03 \x01(\x04R\adiskGib\"\xee\x03\n" +
	"\x0fCreateVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x127\n" +
	"\tresources\x18\x02 \x01(\v2\x19.bbraft.node.v1.ResourcesR\tresources\x12\x14\n" +
	"\x05image\x18\x03 \x01(\tR\x05image\x12#\n" +
	"\rfrom_snapshot\x18\x04 \x01(\tR\ffromSnapshot\x12:\n" +
	"\x03env\x18\x05 \x03(\v2(.bbraft.node.v1.CreateVMRequest.EnvEntryR\x03env\x12\x1a\n" +
	"\bhostname\x18\x06 \x01(\tR\bhostname\x12#\n" +
	"\rfrom_manifest\x18\a \x01(\tR\ffromManifest\x12'\n" +
	"\x0fprefetch_chunks\x18\b \x03(\rR\x0eprefetchChunks\x12\x14\n" +
	"\x05eager\x18\t \x01(\bR\x05eager\x12!\n" +
	"\fhold_ingress\x18\n" +
	" \x01(\bR\vholdIngress\x12\x12\n" +
	"\x04pool\x18\v \x01(\bR\x04pool\x12\x1d\n" +
	"\n" +
	"machine_id\x18\f \x01(\tR\tmachineId\x1a6\n" +
	"\bEnvEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05value\x18\x02 \x01(\tR\x05value:\x028\x01\"\xf1\x06\n" +
	"\x02VM\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12-\n" +
	"\x05state\x18\x02 \x01(\x0e2\x17.bbraft.node.v1.VMStateR\x05state\x12\x14\n" +
	"\x05image\x18\x03 \x01(\tR\x05image\x12#\n" +
	"\rfrom_snapshot\x18\x04 \x01(\tR\ffromSnapshot\x127\n" +
	"\tresources\x18\x05 \x01(\v2\x19.bbraft.node.v1.ResourcesR\tresources\x12+\n" +
	"\x12created_at_unix_ms\x18\x06 \x01(\x03R\x0fcreatedAtUnixMs\x12\x14\n" +
	"\x05error\x18\a \x01(\tR\x05error\x12+\n" +
	"\x12started_at_unix_ms\x18\b \x01(\x03R\x0fstartedAtUnixMs\x12#\n" +
	"\rfrom_manifest\x18\t \x01(\tR\ffromManifest\x127\n" +
	"\thydration\x18\n" +
	" \x01(\v2\x19.bbraft.node.v1.HydrationR\thydration\x12)\n" +
	"\x11fenced_at_unix_ms\x18\v \x01(\x03R\x0efencedAtUnixMs\x12F\n" +
	"\x0fpublished_ports\x18\f \x03(\v2\x1d.bbraft.node.v1.PublishedPortR\x0epublishedPorts\x12.\n" +
	"\x06health\x18\r \x01(\v2\x16.bbraft.node.v1.HealthR\x06health\x121\n" +
	"\x14environment_revision\x18\x0e \x01(\x04R\x13environmentRevision\x12!\n" +
	"\fingress_held\x18\x0f \x01(\bR\vingressHeld\x126\n" +
	"\x06memory\x18\x10 \x01(\v2\x1e.bbraft.node.v1.MemorySnapshotR\x06memory\x12%\n" +
	"\x0ememory_refused\x18\x11 \x01(\tR\rmemoryRefused\x12A\n" +
	"\rrestored_from\x18\x12 \x01(\x0e2\x1c.bbraft.node.v1.RestoredFromR\frestoredFrom\x12\x12\n" +
	"\x04pool\x18\x13 \x01(\bR\x04pool\x12,\n" +
	"\x12ssh_ingress_closed\x18\x14 \x01(\bR\x10sshIngressClosed\"\xe3\x01\n" +
	"\tHydration\x12\x1a\n" +
	"\bhydrated\x18\x01 \x01(\bR\bhydrated\x12-\n" +
	"\x13hydrated_at_unix_ms\x18\x02 \x01(\x03R\x10hydratedAtUnixMs\x12\x1f\n" +
	"\vchunks_done\x18\x03 \x01(\x04R\n" +
	"chunksDone\x12!\n" +
	"\fchunks_total\x18\x04 \x01(\x04R\vchunksTotal\x12\x1d\n" +
	"\n" +
	"read_order\x18\x05 \x03(\rR\treadOrder\x12(\n" +
	"\x10read_order_final\x18\x06 \x01(\bR\x0ereadOrderFinal\"-\n" +
	"\fGetVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\"\x10\n" +
	"\x0eListVMsRequest\"7\n" +
	"\x0fListVMsResponse\x12$\n" +
	"\x03vms\x18\x01 \x03(\v2\x12.bbraft.node.v1.VMR\x03vms\"0\n" +
	"\x0fDeleteVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\"\x12\n" +
	"\x10DeleteVMResponse\"\xc3\x02\n" +
	"\vExecRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x18\n" +
	"\acommand\x18\x02 \x01(\tR\acommand\x12\x10\n" +
	"\x03cwd\x18\x03 \x01(\tR\x03cwd\x126\n" +
	"\x03env\x18\x04 \x03(\v2$.bbraft.node.v1.ExecRequest.EnvEntryR\x03env\x12'\n" +
	"\x0ftimeout_seconds\x18\x05 \x01(\rR\x0etimeoutSeconds\x12\x1d\n" +
	"\n" +
	"command_id\x18\x06 \x01(\tR\tcommandId\x121\n" +
	"\acapture\x18\a \x01(\v2\x17.bbraft.node.v1.CaptureR\acapture\x1a6\n" +
	"\bEnvEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05value\x18\x02 \x01(\tR\x05value:\x028\x01\"M\n" +
	"\aCapture\x12\x18\n" +
	"\aenabled\x18\x01 \x01(\bR\aenabled\x12(\n" +
	"\x10max_stream_bytes\x18\x02 \x01(\x04R\x0emaxStreamBytes\"\x88\x03\n" +
	"\tExecEvent\x12=\n" +
	"\astarted\x18\x01 \x01(\v2!.bbraft.node.v1.ExecEvent.StartedH\x00R\astarted\x12\x18\n" +
	"\x06stdout\x18\x02 \x01(\fH\x00R\x06stdout\x12\x18\n" +
	"\x06stderr\x18\x03 \x01(\fH\x00R\x06stderr\x124\n" +
	"\x04exit\x18\x04 \x01(\v2\x1e.bbraft.node.v1.ExecEvent.ExitH\x00R\x04exit\x1a\x1b\n" +
	"\aStarted\x12\x10\n" +
	"\x03pid\x18\x01 \x01(\x05R\x03pid\x1a\xab\x01\n" +
	"\x04Exit\x12 \n" +
	"\texit_code\x18\x01 \x01(\x05H\x00R\bexitCode\x88\x01\x01\x12\x16\n" +
	"\x06signal\x18\x02 \x01(\tR\x06signal\x12\x1b\n" +
	"\ttimed_out\x18\x03 \x01(\bR\btimedOut\x12\x1d\n" +
	"\n" +
	"oom_killed\x18\x04 \x01(\bR\toomKilled\x12\x1f\n" +
	"\vduration_ms\x18\x05 \x01(\x03R\n" +
	"durationMsB\f\n" +
	"\n" +
	"_exit_codeB\a\n" +
	"\x05event\"\xc0\x01\n" +
	"\x0ePutFileRequest\x12?\n" +
	"\x06header\x18\x01 \x01(\v2%.bbraft.node.v1.PutFileRequest.HeaderH\x00R\x06header\x12\x14\n" +
	"\x04data\x18\x02 \x01(\fH\x00R\x04data\x1aO\n" +
	"\x06Header\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x12\n" +
	"\x04mode\x18\x03 \x01(\rR\x04modeB\x06\n" +
	"\x04part\"9\n" +
	"\x0fPutFileResponse\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12\x12\n" +
	"\x04size\x18\x02 \x01(\x03R\x04size\"U\n" +
	"\x13SaveSnapshotRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1f\n" +
	"\vsnapshot_id\x18\x02 \x01(\tR\n" +
	"snapshotId\"\xb9\x01\n" +
	"\bSnapshot\x12\x1f\n" +
	"\vsnapshot_id\x18\x01 \x01(\tR\n" +
	"snapshotId\x12*\n" +
	"\x11source_sandbox_id\x18\x02 \x01(\tR\x0fsourceSandboxId\x12\x14\n" +
	"\x05image\x18\x03 \x01(\tR\x05image\x12\x1d\n" +
	"\n" +
	"size_bytes\x18\x04 \x01(\x03R\tsizeBytes\x12+\n" +
	"\x12created_at_unix_ms\x18\x05 \x01(\x03R\x0fcreatedAtUnixMs\"8\n" +
	"\x15DeleteSnapshotRequest\x12\x1f\n" +
	"\vsnapshot_id\x18\x01 \x01(\tR\n" +
	"snapshotId\"\x18\n" +
	"\x16DeleteSnapshotResponse\"S\n" +
	"\rStopVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12#\n" +
	"\rgrace_seconds\x18\x02 \x01(\rR\fgraceSeconds\"\xcd\x02\n" +
	"\x0eStartVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x127\n" +
	"\tresources\x18\x02 \x01(\v2\x19.bbraft.node.v1.ResourcesR\tresources\x129\n" +
	"\x03env\x18\x03 \x03(\v2'.bbraft.node.v1.StartVMRequest.EnvEntryR\x03env\x12\x1a\n" +
	"\bhostname\x18\x04 \x01(\tR\bhostname\x12!\n" +
	"\fhold_ingress\x18\x05 \x01(\bR\vholdIngress\x121\n" +
	"\x06memory\x18\x06 \x01(\v2\x19.bbraft.node.v1.MemoryKeyR\x06memory\x1a6\n" +
	"\bEnvEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05value\x18\x02 \x01(\tR\x05value:\x028\x01\"\xa9\x03\n" +
	"\aProcess\x12\x1d\n" +
	"\n" +
	"process_id\x18\x01 \x01(\rR\tprocessId\x12\x10\n" +
	"\x03pid\x18\x02 \x01(\x05R\x03pid\x122\n" +
	"\x05state\x18\x03 \x01(\x0e2\x1c.bbraft.node.v1.ProcessStateR\x05state\x122\n" +
	"\x04exit\x18\x04 \x01(\v2\x1e.bbraft.node.v1.ExecEvent.ExitR\x04exit\x12\x18\n" +
	"\acommand\x18\x05 \x01(\tR\acommand\x12\x10\n" +
	"\x03cwd\x18\x06 \x01(\tR\x03cwd\x12+\n" +
	"\x12started_at_unix_ms\x18\a \x01(\x03R\x0fstartedAtUnixMs\x12-\n" +
	"\x13finished_at_unix_ms\x18\b \x01(\x03R\x10finishedAtUnixMs\x12\x1f\n" +
	"\vstdout_size\x18\t \x01(\x03R\n" +
	"stdoutSize\x12\x1f\n" +
	"\vstderr_size\x18\n" +
	" \x01(\x03R\n" +
	"stderrSize\x12\x19\n" +
	"\blog_path\x18\v \x01(\tR\alogPath\x12 \n" +
	"\ferr_log_path\x18\f \x01(\tR\n" +
	"errLogPath\"\xc9\x02\n" +
	"\x13StartProcessRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"process_id\x18\x02 \x01(\rR\tprocessId\x12\x18\n" +
	"\acommand\x18\x03 \x01(\tR\acommand\x12\x10\n" +
	"\x03cwd\x18\x04 \x01(\tR\x03cwd\x12>\n" +
	"\x03env\x18\x05 \x03(\v2,.bbraft.node.v1.StartProcessRequest.EnvEntryR\x03env\x12\x1d\n" +
	"\n" +
	"command_id\x18\x06 \x01(\tR\tcommandId\x121\n" +
	"\acapture\x18\a \x01(\v2\x17.bbraft.node.v1.CaptureR\acapture\x1a6\n" +
	"\bEnvEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05value\x18\x02 \x01(\tR\x05value:\x028\x01\"\xea\x01\n" +
	"\x11GetProcessRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"process_id\x18\x02 \x01(\rR\tprocessId\x12(\n" +
	"\rstdout_offset\x18\x03 \x01(\x03H\x00R\fstdoutOffset\x88\x01\x01\x12(\n" +
	"\rstderr_offset\x18\x04 \x01(\x03H\x01R\fstderrOffset\x88\x01\x01\x12\x1f\n" +
	"\vlimit_bytes\x18\x05 \x01(\rR\n" +
	"limitBytesB\x10\n" +
	"\x0e_stdout_offsetB\x10\n" +
	"\x0e_stderr_offset\"\xa6\x02\n" +
	"\rProcessOutput\x121\n" +
	"\aprocess\x18\x01 \x01(\v2\x17.bbraft.node.v1.ProcessR\aprocess\x12\x16\n" +
	"\x06stdout\x18\x02 \x01(\fR\x06stdout\x12\x16\n" +
	"\x06stderr\x18\x03 \x01(\fR\x06stderr\x12#\n" +
	"\rstdout_offset\x18\x04 \x01(\x03R\fstdoutOffset\x12#\n" +
	"\rstderr_offset\x18\x05 \x01(\x03R\fstderrOffset\x12)\n" +
	"\x10stdout_truncated\x18\x06 \x01(\bR\x0fstdoutTruncated\x12)\n" +
	"\x10stderr_truncated\x18\a \x01(\bR\x0fstderrTruncated\x12\x12\n" +
	"\x04more\x18\b \x01(\bR\x04more\"\x9e\x01\n" +
	"\x14AttachProcessRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"process_id\x18\x02 \x01(\rR\tprocessId\x12#\n" +
	"\rstdout_offset\x18\x03 \x01(\x03R\fstdoutOffset\x12#\n" +
	"\rstderr_offset\x18\x04 \x01(\x03R\fstderrOffset\"\xcf\x03\n" +
	"\fProcessEvent\x12C\n" +
	"\battached\x18\x01 \x01(\v2%.bbraft.node.v1.ProcessEvent.AttachedH\x00R\battached\x12<\n" +
	"\x06stdout\x18\x02 \x01(\v2\".bbraft.node.v1.ProcessEvent.ChunkH\x00R\x06stdout\x12<\n" +
	"\x06stderr\x18\x03 \x01(\v2\".bbraft.node.v1.ProcessEvent.ChunkH\x00R\x06stderr\x12-\n" +
	"\x04exit\x18\x04 \x01(\v2\x17.bbraft.node.v1.ProcessH\x00R\x04exit\x1a\x87\x01\n" +
	"\bAttached\x121\n" +
	"\aprocess\x18\x01 \x01(\v2\x17.bbraft.node.v1.ProcessR\aprocess\x12#\n" +
	"\rstdout_offset\x18\x02 \x01(\x03R\fstdoutOffset\x12#\n" +
	"\rstderr_offset\x18\x03 \x01(\x03R\fstderrOffset\x1a<\n" +
	"\x05Chunk\x12\x12\n" +
	"\x04data\x18\x01 \x01(\fR\x04data\x12\x1f\n" +
	"\vnext_offset\x18\x02 \x01(\x03R\n" +
	"nextOffsetB\a\n" +
	"\x05event\"w\n" +
	"\x12KillProcessRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"process_id\x18\x02 \x01(\rR\tprocessId\x12#\n" +
	"\rgrace_seconds\x18\x03 \x01(\rR\fgraceSeconds\"d\n" +
	"\x13KillProcessResponse\x121\n" +
	"\aprocess\x18\x01 \x01(\v2\x17.bbraft.node.v1.ProcessR\aprocess\x12\x1a\n" +
	"\bsignaled\x18\x02 \x01(\bR\bsignaled\"\xd6\x01\n" +
	"\bFileInfo\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12\x12\n" +
	"\x04name\x18\x02 \x01(\tR\x04name\x12,\n" +
	"\x04type\x18\x03 \x01(\x0e2\x18.bbraft.node.v1.FileTypeR\x04type\x12\x1d\n" +
	"\n" +
	"is_symlink\x18\x04 \x01(\bR\tisSymlink\x12\x12\n" +
	"\x04size\x18\x05 \x01(\x03R\x04size\x12\x12\n" +
	"\x04mode\x18\x06 \x01(\rR\x04mode\x12-\n" +
	"\x13modified_at_unix_ms\x18\a \x01(\x03R\x10modifiedAtUnixMs\"a\n" +
	"\x0fReadFileRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x1b\n" +
	"\tmax_bytes\x18\x03 \x01(\x03R\bmaxBytes\"`\n" +
	"\x10ReadFileResponse\x12.\n" +
	"\x04info\x18\x01 \x01(\v2\x18.bbraft.node.v1.FileInfoH\x00R\x04info\x12\x14\n" +
	"\x04data\x18\x02 \x01(\fH\x00R\x04dataB\x06\n" +
	"\x04part\"D\n" +
	"\x0fStatFileRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\"[\n" +
	"\x10ListFilesRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x14\n" +
	"\x05limit\x18\x03 \x01(\rR\x05limit\"y\n" +
	"\x11ListFilesResponse\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x122\n" +
	"\aentries\x18\x02 \x03(\v2\x18.bbraft.node.v1.FileInfoR\aentries\x12\x1c\n" +
	"\ttruncated\x18\x03 \x01(\bR\ttruncated\"d\n" +
	"\x11DeleteFileRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x1c\n" +
	"\trecursive\x18\x03 \x01(\bR\trecursive\"(\n" +
	"\x12DeleteFileResponse\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\"W\n" +
	"\x0eMakeDirRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x12\n" +
	"\x04mode\x18\x03 \x01(\rR\x04mode\"\x88\x01\n" +
	"\x0fMoveFileRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x16\n" +
	"\x06source\x18\x02 \x01(\tR\x06source\x12 \n" +
	"\vdestination\x18\x03 \x01(\tR\vdestination\x12\x1c\n" +
	"\toverwrite\x18\x04 \x01(\bR\toverwrite\"L\n" +
	"\x10MoveFileResponse\x12\x16\n" +
	"\x06source\x18\x01 \x01(\tR\x06source\x12 \n" +
	"\vdestination\x18\x02 \x01(\tR\vdestination\"Y\n" +
	"\x10ChmodFileRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x12\n" +
	"\x04mode\x18\x03 \x01(\rR\x04mode\"\x82\x01\n" +
	"\x10AddSSHKeyRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"public_key\x18\x02 \x01(\tR\tpublicKey\x120\n" +
	"\x14deny_port_forwarding\x18\x03 \x01(\bR\x12denyPortForwarding\"\x98\x01\n" +
	"\tSSHAccess\x12\x12\n" +
	"\x04user\x18\x01 \x01(\tR\x04user\x12\x12\n" +
	"\x04host\x18\x02 \x01(\tR\x04host\x12\x12\n" +
	"\x04port\x18\x03 \x01(\rR\x04port\x12\x19\n" +
	"\bhost_key\x18\x04 \x01(\tR\ahostKey\x124\n" +
	"\x16port_forwarding_denied\x18\x05 \x01(\bR\x14portForwardingDenied\"\x95\x01\n" +
	"\x11SnapshotVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x19\n" +
	"\bchain_id\x18\x02 \x01(\tR\achainId\x12\x1e\n" +
	"\n" +
	"generation\x18\x03 \x01(\rR\n" +
	"generation\x12\x1b\n" +
	"\x06freeze\x18\x04 \x01(\bH\x00R\x06freeze\x88\x01\x01B\t\n" +
	"\a_freeze\"\xf1\x02\n" +
	"\n" +
	"Generation\x12!\n" +
	"\fmanifest_key\x18\x01 \x01(\tR\vmanifestKey\x12\x19\n" +
	"\bchain_id\x18\x02 \x01(\tR\achainId\x12\x1e\n" +
	"\n" +
	"generation\x18\x03 \x01(\rR\n" +
	"generation\x12\x14\n" +
	"\x05image\x18\x04 \x01(\tR\x05image\x12\x1d\n" +
	"\n" +
	"disk_bytes\x18\x05 \x01(\x04R\tdiskBytes\x12\x16\n" +
	"\x06chunks\x18\x06 \x01(\x04R\x06chunks\x12'\n" +
	"\x0fchunks_uploaded\x18\a \x01(\x04R\x0echunksUploaded\x12%\n" +
	"\x0ebytes_uploaded\x18\b \x01(\x04R\rbytesUploaded\x12#\n" +
	"\rcontent_bytes\x18\t \x01(\x04R\fcontentBytes\x12+\n" +
	"\x12created_at_unix_ms\x18\n" +
	" \x01(\x03R\x0fcreatedAtUnixMs\x12\x16\n" +
	"\x06frozen\x18\v \x01(\bR\x06frozen\"/\n" +
	"\x0eResetVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\"\xb3\x01\n" +
	"\tPortFrame\x12.\n" +
	"\x04open\x18\x01 \x01(\v2\x18.bbraft.node.v1.PortOpenH\x00R\x04open\x124\n" +
	"\x06opened\x18\x02 \x01(\v2\x1a.bbraft.node.v1.PortOpenedH\x00R\x06opened\x12\x14\n" +
	"\x04data\x18\x03 \x01(\fH\x00R\x04data\x12!\n" +
	"\vclose_write\x18\x04 \x01(\bH\x00R\n" +
	"closeWriteB\a\n" +
	"\x05frame\"[\n" +
	"\bPortOpen\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04port\x18\x02 \x01(\rR\x04port\x12\x1c\n" +
	"\tlocalhost\x18\x03 \x01(\bR\tlocalhost\"\f\n" +
	"\n" +
	"PortOpened\"\x83\x01\n" +
	"\tGuestCall\x12\x17\n" +
	"\acall_id\x18\x01 \x01(\x04R\x06callId\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x02 \x01(\tR\tsandboxId\x12\x16\n" +
	"\x06method\x18\x03 \x01(\tR\x06method\x12\x12\n" +
	"\x04path\x18\x04 \x01(\tR\x04path\x12\x12\n" +
	"\x04body\x18\x05 \x01(\fR\x04body\"\xa7\x01\n" +
	"\x0fGuestCallResult\x12\x17\n" +
	"\acall_id\x18\x01 \x01(\x04R\x06callId\x12\x16\n" +
	"\x06status\x18\x02 \x01(\rR\x06status\x12!\n" +
	"\fcontent_type\x18\x03 \x01(\tR\vcontentType\x12\x12\n" +
	"\x04body\x18\x04 \x01(\fR\x04body\x12\x12\n" +
	"\x04code\x18\x05 \x01(\rR\x04code\x12\x18\n" +
	"\amessage\x18\x06 \x01(\tR\amessage\"\x88\x01\n" +
	"\x12PublishPortRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"guest_port\x18\x02 \x01(\rR\tguestPort\x124\n" +
	"\bprotocol\x18\x03 \x01(\x0e2\x18.bbraft.node.v1.ProtocolR\bprotocol\"\x8c\x01\n" +
	"\rPublishedPort\x12\x1d\n" +
	"\n" +
	"guest_port\x18\x01 \x01(\rR\tguestPort\x124\n" +
	"\bprotocol\x18\x02 \x01(\x0e2\x18.bbraft.node.v1.ProtocolR\bprotocol\x12\x12\n" +
	"\x04host\x18\x03 \x01(\tR\x04host\x12\x12\n" +
	"\x04port\x18\x04 \x01(\rR\x04port\"\x8a\x01\n" +
	"\x14UnpublishPortRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"guest_port\x18\x02 \x01(\rR\tguestPort\x124\n" +
	"\bprotocol\x18\x03 \x01(\x0e2\x18.bbraft.node.v1.ProtocolR\bprotocol\"\x17\n" +
	"\x15UnpublishPortResponse\"\x94\x01\n" +
	"\x14EnsureDesktopRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12/\n" +
	"\x04view\x18\x02 \x01(\x0e2\x1b.bbraft.node.v1.DesktopViewR\x04view\x12,\n" +
	"\x12chrome_profile_dir\x18\x03 \x01(\tR\x10chromeProfileDir\"M\n" +
	"\aDesktop\x12\x14\n" +
	"\x05ready\x18\x01 \x01(\bR\x05ready\x12\x12\n" +
	"\x04port\x18\x02 \x01(\rR\x04port\x12\x18\n" +
	"\amessage\x18\x03 \x01(\tR\amessage\"\xa4\x01\n" +
	"\x06Health\x121\n" +
	"\x05state\x18\x01 \x01(\x0e2\x1b.bbraft.node.v1.HealthStateR\x05state\x12\x16\n" +
	"\x06reason\x18\x02 \x01(\tR\x06reason\x12\"\n" +
	"\rsince_unix_ms\x18\x03 \x01(\x03R\vsinceUnixMs\x12+\n" +
	"\x12checked_at_unix_ms\x18\x04 \x01(\x03R\x0fcheckedAtUnixMs\"\xc9\x01\n" +
	"\tOutputAck\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"command_id\x18\x02 \x01(\tR\tcommandId\x12#\n" +
	"\rstdout_offset\x18\x03 \x01(\x03R\fstdoutOffset\x12#\n" +
	"\rstderr_offset\x18\x04 \x01(\x03R\fstderrOffset\x12\x1a\n" +
	"\bfinished\x18\x05 \x01(\bR\bfinished\x12\x18\n" +
	"\adiscard\x18\x06 \x01(\bR\adiscard\"\xb1\x02\n" +
	"\vOutputEvent\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"command_id\x18\x02 \x01(\tR\tcommandId\x129\n" +
	"\astarted\x18\x03 \x01(\v2\x1d.bbraft.node.v1.OutputStartedH\x00R\astarted\x123\n" +
	"\x05chunk\x18\x04 \x01(\v2\x1b.bbraft.node.v1.OutputChunkH\x00R\x05chunk\x12-\n" +
	"\x03gap\x18\x05 \x01(\v2\x19.bbraft.node.v1.OutputGapH\x00R\x03gap\x12<\n" +
	"\bfinished\x18\x06 \x01(\v2\x1e.bbraft.node.v1.OutputFinishedH\x00R\bfinishedB\a\n" +
	"\x05event\"\xa5\x01\n" +
	"\rOutputStarted\x12+\n" +
	"\x12started_at_unix_ms\x18\x01 \x01(\x03R\x0fstartedAtUnixMs\x12\x1d\n" +
	"\n" +
	"process_id\x18\x02 \x01(\rR\tprocessId\x12#\n" +
	"\rstdout_offset\x18\x03 \x01(\x03R\fstdoutOffset\x12#\n" +
	"\rstderr_offset\x18\x04 \x01(\x03R\fstderrOffset\"\x9f\x01\n" +
	"\vOutputChunk\x124\n" +
	"\x06stream\x18\x01 \x01(\x0e2\x1c.bbraft.node.v1.OutputStreamR\x06stream\x12\x16\n" +
	"\x06offset\x18\x02 \x01(\x03R\x06offset\x12\x12\n" +
	"\x04data\x18\x03 \x01(\fR\x04data\x12\x10\n" +
	"\x03seq\x18\x04 \x01(\x04R\x03seq\x12\x1c\n" +
	"\n" +
	"at_unix_ms\x18\x05 \x01(\x03R\batUnixMs\"e\n" +
	"\tOutputGap\x124\n" +
	"\x06stream\x18\x01 \x01(\x0e2\x1c.bbraft.node.v1.OutputStreamR\x06stream\x12\x12\n" +
	"\x04from\x18\x02 \x01(\x03R\x04from\x12\x0e\n" +
	"\x02to\x18\x03 \x01(\x03R\x02to\"\x8e\x02\n" +
	"\x0eOutputFinished\x125\n" +
	"\x06status\x18\x01 \x01(\x0e2\x1d.bbraft.node.v1.CommandStatusR\x06status\x122\n" +
	"\x04exit\x18\x02 \x01(\v2\x1e.bbraft.node.v1.ExecEvent.ExitR\x04exit\x12!\n" +
	"\fstdout_bytes\x18\x03 \x01(\x03R\vstdoutBytes\x12!\n" +
	"\fstderr_bytes\x18\x04 \x01(\x03R\vstderrBytes\x12\x1c\n" +
	"\ttruncated\x18\x05 \x01(\bR\ttruncated\x12-\n" +
	"\x13finished_at_unix_ms\x18\x06 \x01(\x03R\x10finishedAtUnixMs\"\xbc\x01\n" +
	"\x18ReadCommandOutputRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1d\n" +
	"\n" +
	"command_id\x18\x02 \x01(\tR\tcommandId\x124\n" +
	"\x06stream\x18\x03 \x01(\x0e2\x1c.bbraft.node.v1.OutputStreamR\x06stream\x12\x16\n" +
	"\x06offset\x18\x04 \x01(\x03R\x06offset\x12\x14\n" +
	"\x05limit\x18\x05 \x01(\rR\x05limit\"o\n" +
	"\x19ReadCommandOutputResponse\x12\x12\n" +
	"\x04data\x18\x01 \x01(\fR\x04data\x12\x16\n" +
	"\x06offset\x18\x02 \x01(\x03R\x06offset\x12\x12\n" +
	"\x04size\x18\x03 \x01(\x03R\x04size\x12\x12\n" +
	"\x04done\x18\x04 \x01(\bR\x04done\"\xb5\x03\n" +
	"\x17ApplyEnvironmentRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1a\n" +
	"\brevision\x18\x02 \x01(\x04R\brevision\x12B\n" +
	"\x03env\x18\x03 \x03(\v20.bbraft.node.v1.ApplyEnvironmentRequest.EnvEntryR\x03env\x120\n" +
	"\x05files\x18\x04 \x03(\v2\x1a.bbraft.node.v1.SecretFileR\x05files\x12\x14\n" +
	"\x05scrub\x18\x05 \x01(\bR\x05scrub\x12\x1f\n" +
	"\vscrub_paths\x18\x06 \x03(\tR\n" +
	"scrubPaths\x12'\n" +
	"\x0fgit_credentials\x18\a \x01(\bR\x0egitCredentials\x12!\n" +
	"\fopen_ingress\x18\b \x01(\bR\vopenIngress\x12.\n" +
	"\x13wipe_creator_logins\x18\t \x01(\bR\x11wipeCreatorLogins\x1a6\n" +
	"\bEnvEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05value\x18\x02 \x01(\tR\x05value:\x028\x01\"P\n" +
	"\n" +
	"SecretFile\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12\x1a\n" +
	"\bcontents\x18\x02 \x01(\fR\bcontents\x12\x12\n" +
	"\x04mode\x18\x03 \x01(\rR\x04mode\"\x83\x01\n" +
	"\x18ApplyEnvironmentResponse\x12\x1a\n" +
	"\brevision\x18\x01 \x01(\x04R\brevision\x125\n" +
	"\askipped\x18\x02 \x03(\v2\x1b.bbraft.node.v1.SkippedFileR\askipped\x12\x14\n" +
	"\x05wiped\x18\x03 \x01(\bR\x05wiped\"U\n" +
	"\vSkippedFile\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x122\n" +
	"\x06reason\x18\x02 \x01(\x0e2\x1a.bbraft.node.v1.SkipReasonR\x06reason\"K\n" +
	"\x14ListProcessesRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x14\n" +
	"\x05limit\x18\x02 \x01(\rR\x05limit\"\x8b\x01\n" +
	"\vProcessList\x12+\n" +
	"\x12sampled_at_unix_ms\x18\x01 \x01(\x03R\x0fsampledAtUnixMs\x12\x14\n" +
	"\x05total\x18\x02 \x01(\rR\x05total\x129\n" +
	"\tprocesses\x18\x03 \x03(\v2\x1b.bbraft.node.v1.ProcessInfoR\tprocesses\"\x99\x02\n" +
	"\vProcessInfo\x12\x10\n" +
	"\x03pid\x18\x01 \x01(\x05R\x03pid\x12\x1d\n" +
	"\n" +
	"parent_pid\x18\x02 \x01(\x05R\tparentPid\x12\x12\n" +
	"\x04user\x18\x03 \x01(\tR\x04user\x12\x1f\n" +
	"\vcpu_percent\x18\x04 \x01(\x01R\n" +
	"cpuPercent\x12!\n" +
	"\fmemory_bytes\x18\x05 \x01(\x04R\vmemoryBytes\x12+\n" +
	"\x12started_at_unix_ms\x18\x06 \x01(\x03R\x0fstartedAtUnixMs\x12\x18\n" +
	"\acommand\x18\a \x01(\tR\acommand\x12\x1b\n" +
	"\tgroup_pid\x18\b \x01(\x05R\bgroupPid\x12\x1d\n" +
	"\n" +
	"command_id\x18\t \x01(\tR\tcommandId\"\x15\n" +
	"\x13SandboxStatsRequest\"O\n" +
	"\x14SandboxStatsResponse\x127\n" +
	"\asamples\x18\x01 \x03(\v2\x1d.bbraft.node.v1.SandboxSampleR\asamples\"\xd2\x03\n" +
	"\rSandboxSample\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12+\n" +
	"\x12sampled_at_unix_ms\x18\x02 \x01(\x03R\x0fsampledAtUnixMs\x12\x1f\n" +
	"\vcpu_percent\x18\x03 \x01(\x01R\n" +
	"cpuPercent\x12\x14\n" +
	"\x05vcpus\x18\x04 \x01(\rR\x05vcpus\x12*\n" +
	"\x11memory_used_bytes\x18\x05 \x01(\x04R\x0fmemoryUsedBytes\x12,\n" +
	"\x12memory_total_bytes\x18\x06 \x01(\x04R\x10memoryTotalBytes\x12&\n" +
	"\x0fdisk_used_bytes\x18\a \x01(\x04R\rdiskUsedBytes\x12(\n" +
	"\x10disk_total_bytes\x18\b \x01(\x04R\x0ediskTotalBytes\x12.\n" +
	"\x13io_pressure_percent\x18\t \x01(\x01R\x11ioPressurePercent\x12'\n" +
	"\x0fprocesses_total\x18\n" +
	" \x01(\rR\x0eprocessesTotal\x129\n" +
	"\tprocesses\x18\v \x03(\v2\x1b.bbraft.node.v1.ProcessInfoR\tprocesses\"4\n" +
	"\x13EraseSandboxRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\"?\n" +
	"\x14EraseSandboxResponse\x12'\n" +
	"\x0fremaining_items\x18\x01 \x01(\rR\x0eremainingItems\"S\n" +
	"\x11DropChunksRequest\x12\x14\n" +
	"\x05epoch\x18\x01 \x01(\x04R\x05epoch\x12\x16\n" +
	"\x06hashes\x18\x02 \x03(\fR\x06hashes\x12\x10\n" +
	"\x03all\x18\x03 \x01(\bR\x03all\"*\n" +
	"\x12DropChunksResponse\x12\x14\n" +
	"\x05epoch\x18\x01 \x01(\x04R\x05epoch\"c\n" +
	"\tMemoryKey\x12\x1b\n" +
	"\tmemory_id\x18\x01 \x01(\tR\bmemoryId\x12\"\n" +
	"\n" +
	"sealed_key\x18\x02 \x01(\fB\x03\x80\x01\x01R\tsealedKey\x12\x15\n" +
	"\x06key_id\x18\x03 \x01(\tR\x05keyId\"y\n" +
	"\x0eMemorySnapshot\x12\x1b\n" +
	"\tmemory_id\x18\x01 \x01(\tR\bmemoryId\x12\x1d\n" +
	"\n" +
	"size_bytes\x18\x02 \x01(\x04R\tsizeBytes\x12+\n" +
	"\x12created_at_unix_ms\x18\x03 \x01(\x03R\x0fcreatedAtUnixMs\"\x89\x01\n" +
	"\x10SuspendVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12#\n" +
	"\rgrace_seconds\x18\x02 \x01(\rR\fgraceSeconds\x121\n" +
	"\x06memory\x18\x03 \x01(\v2\x19.bbraft.node.v1.MemoryKeyR\x06memory\"O\n" +
	"\x11DropMemoryRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1b\n" +
	"\tmemory_id\x18\x02 \x01(\tR\bmemoryId\".\n" +
	"\x12DropMemoryResponse\x12\x18\n" +
	"\adropped\x18\x01 \x01(\bR\adropped\"L\n" +
	"\x0fAssignVMRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x1a\n" +
	"\bhostname\x18\x02 \x01(\tR\bhostname\"\xbe\x01\n" +
	"\x14OpenInspectorRequest\x12!\n" +
	"\finspector_id\x18\x01 \x01(\tR\vinspectorId\x12!\n" +
	"\fmanifest_key\x18\x02 \x01(\tR\vmanifestKey\x12\x14\n" +
	"\x05image\x18\x03 \x01(\tR\x05image\x12!\n" +
	"\fidle_seconds\x18\x04 \x01(\rR\vidleSeconds\x12'\n" +
	"\x0fprefetch_chunks\x18\x05 \x03(\rR\x0eprefetchChunks\"\xca\x01\n" +
	"\tInspector\x12!\n" +
	"\finspector_id\x18\x01 \x01(\tR\vinspectorId\x12!\n" +
	"\fmanifest_key\x18\x02 \x01(\tR\vmanifestKey\x12\x14\n" +
	"\x05image\x18\x03 \x01(\tR\x05image\x124\n" +
	"\x17idle_expires_at_unix_ms\x18\x04 \x01(\x03R\x13idleExpiresAtUnixMs\x12+\n" +
	"\x12expires_at_unix_ms\x18\x05 \x01(\x03R\x0fexpiresAtUnixMs\":\n" +
	"\x15CloseInspectorRequest\x12!\n" +
	"\finspector_id\x18\x01 \x01(\tR\vinspectorId\"\x18\n" +
	"\x16CloseInspectorResponse\"X\n" +
	"\x12InspectTreeRequest\x12!\n" +
	"\finspector_id\x18\x01 \x01(\tR\vinspectorId\x12\x1f\n" +
	"\vmax_entries\x18\x02 \x01(\rR\n" +
	"maxEntries\"\xfa\x01\n" +
	"\fInspectEntry\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12-\n" +
	"\x04kind\x18\x02 \x01(\x0e2\x19.bbraft.node.v1.EntryKindR\x04kind\x12\x12\n" +
	"\x04size\x18\x03 \x01(\x04R\x04size\x12\"\n" +
	"\rmtime_unix_ns\x18\x04 \x01(\x03R\vmtimeUnixNs\x12\"\n" +
	"\rctime_unix_ns\x18\x05 \x01(\x03R\vctimeUnixNs\x12\x12\n" +
	"\x04mode\x18\x06 \x01(\rR\x04mode\x12\x1f\n" +
	"\vlink_target\x18\a \x01(\tR\n" +
	"linkTarget\x12\x16\n" +
	"\x06system\x18\b \x01(\bR\x06system\"\xd6\x01\n" +
	"\x0eInspectSummary\x12\x1d\n" +
	"\n" +
	"file_count\x18\x01 \x01(\x04R\tfileCount\x12\x1f\n" +
	"\vtotal_bytes\x18\x02 \x01(\x04R\n" +
	"totalBytes\x12!\n" +
	"\fskipped_base\x18\x03 \x01(\x04R\vskippedBase\x12#\n" +
	"\rskipped_other\x18\x04 \x01(\x04R\fskippedOther\x12\x1e\n" +
	"\n" +
	"unreadable\x18\x05 \x01(\x04R\n" +
	"unreadable\x12\x1c\n" +
	"\ttruncated\x18\x06 \x01(\bR\ttruncated\"\x8f\x01\n" +
	"\x13InspectTreeResponse\x124\n" +
	"\x05entry\x18\x01 \x01(\v2\x1c.bbraft.node.v1.InspectEntryH\x00R\x05entry\x12:\n" +
	"\asummary\x18\x02 \x01(\v2\x1e.bbraft.node.v1.InspectSummaryH\x00R\asummaryB\x06\n" +
	"\x04part\"{\n" +
	"\x12InspectReadRequest\x12!\n" +
	"\finspector_id\x18\x01 \x01(\tR\vinspectorId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x16\n" +
	"\x06offset\x18\x03 \x01(\x04R\x06offset\x12\x16\n" +
	"\x06length\x18\x04 \x01(\x04R\x06length\"\xa4\x01\n" +
	"\x11InspectReadHeader\x12,\n" +
	"\x04info\x18\x01 \x01(\v2\x18.bbraft.node.v1.FileInfoR\x04info\x12\x1d\n" +
	"\n" +
	"file_count\x18\x02 \x01(\x04R\tfileCount\x12\x1f\n" +
	"\vtotal_bytes\x18\x03 \x01(\x04R\n" +
	"totalBytes\x12!\n" +
	"\fskipped_base\x18\x04 \x01(\x04R\vskippedBase\"p\n" +
	"\x13InspectReadResponse\x12;\n" +
	"\x06header\x18\x01 \x01(\v2!.bbraft.node.v1.InspectReadHeaderH\x00R\x06header\x12\x14\n" +
	"\x04data\x18\x02 \x01(\fH\x00R\x04dataB\x06\n" +
	"\x04part\"E\n" +
	"\fInspectError\x125\n" +
	"\x06reason\x18\x01 \x01(\x0e2\x1d.bbraft.node.v1.InspectReasonR\x06reason\"a\n" +
	"\x12SearchFilesRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x18\n" +
	"\apattern\x18\x03 \x01(\tR\apattern\"a\n" +
	"\x13SearchFilesResponse\x12\x14\n" +
	"\x05paths\x18\x01 \x03(\tR\x05paths\x12\x1c\n" +
	"\ttruncated\x18\x02 \x01(\bR\ttruncated\x12\x16\n" +
	"\x06errors\x18\x03 \x03(\tR\x06errors\"w\n" +
	"\x12FindInFilesRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x18\n" +
	"\apattern\x18\x03 \x01(\tR\apattern\x12\x14\n" +
	"\x05regex\x18\x04 \x01(\bR\x05regex\"M\n" +
	"\tFindMatch\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12\x12\n" +
	"\x04line\x18\x02 \x01(\rR\x04line\x12\x18\n" +
	"\acontent\x18\x03 \x01(\tR\acontent\"\x80\x01\n" +
	"\x13FindInFilesResponse\x123\n" +
	"\amatches\x18\x01 \x03(\v2\x19.bbraft.node.v1.FindMatchR\amatches\x12\x1c\n" +
	"\ttruncated\x18\x02 \x01(\bR\ttruncated\x12\x16\n" +
	"\x06errors\x18\x03 \x03(\tR\x06errors\"\x83\x01\n" +
	"\x15ReplaceInFilesRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x14\n" +
	"\x05paths\x18\x02 \x03(\tR\x05paths\x12\x18\n" +
	"\apattern\x18\x03 \x01(\tR\apattern\x12\x1b\n" +
	"\tnew_value\x18\x04 \x01(\tR\bnewValue\"m\n" +
	"\rReplaceResult\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12\x0e\n" +
	"\x02ok\x18\x02 \x01(\bR\x02ok\x12\"\n" +
	"\freplacements\x18\x03 \x01(\rR\freplacements\x12\x14\n" +
	"\x05error\x18\x04 \x01(\tR\x05error\"Q\n" +
	"\x16ReplaceInFilesResponse\x127\n" +
	"\aresults\x18\x01 \x03(\v2\x1d.bbraft.node.v1.ReplaceResultR\aresults\"Y\n" +
	"\x14RemoveSSHKeysRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\"\n" +
	"\ffingerprints\x18\x02 \x03(\tR\ffingerprints\"<\n" +
	"\x15RemoveSSHKeysResponse\x12#\n" +
	"\rremoved_lines\x18\x01 \x01(\rR\fremovedLines\"I\n" +
	"\x14SetSSHIngressRequest\x12\x1d\n" +
	"\n" +
	"sandbox_id\x18\x01 \x01(\tR\tsandboxId\x12\x12\n" +
	"\x04open\x18\x02 \x01(\bR\x04open*e\n" +
	"\fVsockKickFix\x12\x1e\n" +
	"\x1aVSOCK_KICK_FIX_UNSPECIFIED\x10\x00\x12\x1a\n" +
	"\x16VSOCK_KICK_FIX_PRESENT\x10\x01\x12\x19\n" +
	"\x15VSOCK_KICK_FIX_ABSENT\x10\x02*\x8f\x01\n" +
	"\aVMState\x12\x18\n" +
	"\x14VM_STATE_UNSPECIFIED\x10\x00\x12\x14\n" +
	"\x10VM_STATE_BOOTING\x10\x01\x12\x12\n" +
	"\x0eVM_STATE_READY\x10\x02\x12\x13\n" +
	"\x0fVM_STATE_FAILED\x10\x03\x12\x15\n" +
	"\x11VM_STATE_STOPPING\x10\x04\x12\x14\n" +
	"\x10VM_STATE_STOPPED\x10\x05*z\n" +
	"\fProcessState\x12\x1d\n" +
	"\x19PROCESS_STATE_UNSPECIFIED\x10\x00\x12\x19\n" +
	"\x15PROCESS_STATE_RUNNING\x10\x01\x12\x18\n" +
	"\x14PROCESS_STATE_EXITED\x10\x02\x12\x16\n" +
	"\x12PROCESS_STATE_LOST\x10\x03*j\n" +
	"\bFileType\x12\x19\n" +
	"\x15FILE_TYPE_UNSPECIFIED\x10\x00\x12\x15\n" +
	"\x11FILE_TYPE_REGULAR\x10\x01\x12\x17\n" +
	"\x13FILE_TYPE_DIRECTORY\x10\x02\x12\x13\n" +
	"\x0fFILE_TYPE_OTHER\x10\x03*H\n" +
	"\bProtocol\x12\x18\n" +
	"\x14PROTOCOL_UNSPECIFIED\x10\x00\x12\x10\n" +
	"\fPROTOCOL_TCP\x10\x01\x12\x10\n" +
	"\fPROTOCOL_UDP\x10\x02*_\n" +
	"\vDesktopView\x12\x1c\n" +
	"\x18DESKTOP_VIEW_UNSPECIFIED\x10\x00\x12\x18\n" +
	"\x14DESKTOP_VIEW_DESKTOP\x10\x01\x12\x18\n" +
	"\x14DESKTOP_VIEW_BROWSER\x10\x02*W\n" +
	"\vHealthState\x12\x18\n" +
	"\x14HEALTH_STATE_UNKNOWN\x10\x00\x12\x13\n" +
	"\x0fHEALTH_STATE_OK\x10\x01\x12\x19\n" +
	"\x15HEALTH_STATE_DEGRADED\x10\x02*a\n" +
	"\fOutputStream\x12\x1d\n" +
	"\x19OUTPUT_STREAM_UNSPECIFIED\x10\x00\x12\x18\n" +
	"\x14OUTPUT_STREAM_STDOUT\x10\x01\x12\x18\n" +
	"\x14OUTPUT_STREAM_STDERR\x10\x02*\x9a\x01\n" +
	"\rCommandStatus\x12\x1e\n" +
	"\x1aCOMMAND_STATUS_UNSPECIFIED\x10\x00\x12\x19\n" +
	"\x15COMMAND_STATUS_EXITED\x10\x01\x12\x19\n" +
	"\x15COMMAND_STATUS_KILLED\x10\x02\x12\x1a\n" +
	"\x16COMMAND_STATUS_STOPPED\x10\x03\x12\x17\n" +
	"\x13COMMAND_STATUS_LOST\x10\x04*\xec\x01\n" +
	"\n" +
	"SkipReason\x12\x1b\n" +
	"\x17SKIP_REASON_UNSPECIFIED\x10\x00\x12\x17\n" +
	"\x13SKIP_REASON_INVALID\x10\x01\x12\x18\n" +
	"\x14SKIP_REASON_ABSOLUTE\x10\x02\x12\x17\n" +
	"\x13SKIP_REASON_ESCAPES\x10\x03\x12\x16\n" +
	"\x12SKIP_REASON_EXISTS\x10\x04\x12\x1f\n" +
	"\x1bSKIP_REASON_NOT_A_DIRECTORY\x10\x05\x12\x1e\n" +
	"\x1aSKIP_REASON_IS_A_DIRECTORY\x10\x06\x12\x1c\n" +
	"\x18SKIP_REASON_NOT_WRITABLE\x10\a*_\n" +
	"\fRestoredFrom\x12\x1d\n" +
	"\x19RESTORED_FROM_UNSPECIFIED\x10\x00\x12\x16\n" +
	"\x12RESTORED_FROM_DISK\x10\x01\x12\x18\n" +
	"\x14RESTORED_FROM_MEMORY\x10\x02*T\n" +
	"\tEntryKind\x12\x1a\n" +
	"\x16ENTRY_KIND_UNSPECIFIED\x10\x00\x12\x13\n" +
	"\x0fENTRY_KIND_FILE\x10\x01\x12\x16\n" +
	"\x12ENTRY_KIND_SYMLINK\x10\x02*\xb9\x01\n" +
	"\rInspectReason\x12\x1e\n" +
	"\x1aINSPECT_REASON_UNSPECIFIED\x10\x00\x12$\n" +
	" INSPECT_REASON_UNKNOWN_INSPECTOR\x10\x01\x12\x1f\n" +
	"\x1bINSPECT_REASON_NO_SUCH_PATH\x10\x02\x12\"\n" +
	"\x1eINSPECT_REASON_BASE_IMAGE_FILE\x10\x03\x12\x1d\n" +
	"\x19INSPECT_REASON_IS_SYMLINK\x10\x042\xe6\x1e\n" +
	"\x04Node\x12A\n" +
	"\x04Info\x12\x1b.bbraft.node.v1.InfoRequest\x1a\x1c.bbraft.node.v1.InfoResponse\x12?\n" +
	"\bCreateVM\x12\x1f.bbraft.node.v1.CreateVMRequest\x1a\x12.bbraft.node.v1.VM\x129\n" +
	"\x05GetVM\x12\x1c.bbraft.node.v1.GetVMRequest\x1a\x12.bbraft.node.v1.VM\x12J\n" +
	"\aListVMs\x12\x1e.bbraft.node.v1.ListVMsRequest\x1a\x1f.bbraft.node.v1.ListVMsResponse\x12M\n" +
	"\bDeleteVM\x12\x1f.bbraft.node.v1.DeleteVMRequest\x1a .bbraft.node.v1.DeleteVMResponse\x12@\n" +
	"\x04Exec\x12\x1b.bbraft.node.v1.ExecRequest\x1a\x19.bbraft.node.v1.ExecEvent0\x01\x12L\n" +
	"\aPutFile\x12\x1e.bbraft.node.v1.PutFileRequest\x1a\x1f.bbraft.node.v1.PutFileResponse(\x01\x12M\n" +
	"\fSaveSnapshot\x12#.bbraft.node.v1.SaveSnapshotRequest\x1a\x18.bbraft.node.v1.Snapshot\x12_\n" +
	"\x0eDeleteSnapshot\x12%.bbraft.node.v1.DeleteSnapshotRequest\x1a&.bbraft.node.v1.DeleteSnapshotResponse\x12;\n" +
	"\x06StopVM\x12\x1d.bbraft.node.v1.StopVMRequest\x1a\x12.bbraft.node.v1.VM\x12=\n" +
	"\aStartVM\x12\x1e.bbraft.node.v1.StartVMRequest\x1a\x12.bbraft.node.v1.VM\x12L\n" +
	"\fStartProcess\x12#.bbraft.node.v1.StartProcessRequest\x1a\x17.bbraft.node.v1.Process\x12N\n" +
	"\n" +
	"GetProcess\x12!.bbraft.node.v1.GetProcessRequest\x1a\x1d.bbraft.node.v1.ProcessOutput\x12U\n" +
	"\rAttachProcess\x12$.bbraft.node.v1.AttachProcessRequest\x1a\x1c.bbraft.node.v1.ProcessEvent0\x01\x12V\n" +
	"\vKillProcess\x12\".bbraft.node.v1.KillProcessRequest\x1a#.bbraft.node.v1.KillProcessResponse\x12O\n" +
	"\bReadFile\x12\x1f.bbraft.node.v1.ReadFileRequest\x1a .bbraft.node.v1.ReadFileResponse0\x01\x12E\n" +
	"\bStatFile\x12\x1f.bbraft.node.v1.StatFileRequest\x1a\x18.bbraft.node.v1.FileInfo\x12P\n" +
	"\tListFiles\x12 .bbraft.node.v1.ListFilesRequest\x1a!.bbraft.node.v1.ListFilesResponse\x12S\n" +
	"\n" +
	"DeleteFile\x12!.bbraft.node.v1.DeleteFileRequest\x1a\".bbraft.node.v1.DeleteFileResponse\x12C\n" +
	"\aMakeDir\x12\x1e.bbraft.node.v1.MakeDirRequest\x1a\x18.bbraft.node.v1.FileInfo\x12M\n" +
	"\bMoveFile\x12\x1f.bbraft.node.v1.MoveFileRequest\x1a .bbraft.node.v1.MoveFileResponse\x12G\n" +
	"\tChmodFile\x12 .bbraft.node.v1.ChmodFileRequest\x1a\x18.bbraft.node.v1.FileInfo\x12H\n" +
	"\tAddSSHKey\x12 .bbraft.node.v1.AddSSHKeyRequest\x1a\x19.bbraft.node.v1.SSHAccess\x12K\n" +
	"\n" +
	"SnapshotVM\x12!.bbraft.node.v1.SnapshotVMRequest\x1a\x1a.bbraft.node.v1.Generation\x12=\n" +
	"\aResetVM\x12\x1e.bbraft.node.v1.ResetVMRequest\x1a\x12.bbraft.node.v1.VM\x12D\n" +
	"\bOpenPort\x12\x19.bbraft.node.v1.PortFrame\x1a\x19.bbraft.node.v1.PortFrame(\x010\x01\x12L\n" +
	"\n" +
	"GuestCalls\x12\x1f.bbraft.node.v1.GuestCallResult\x1a\x19.bbraft.node.v1.GuestCall(\x010\x01\x12P\n" +
	"\vPublishPort\x12\".bbraft.node.v1.PublishPortRequest\x1a\x1d.bbraft.node.v1.PublishedPort\x12\\\n" +
	"\rUnpublishPort\x12$.bbraft.node.v1.UnpublishPortRequest\x1a%.bbraft.node.v1.UnpublishPortResponse\x12N\n" +
	"\rEnsureDesktop\x12$.bbraft.node.v1.EnsureDesktopRequest\x1a\x17.bbraft.node.v1.Desktop\x12K\n" +
	"\rCollectOutput\x12\x19.bbraft.node.v1.OutputAck\x1a\x1b.bbraft.node.v1.OutputEvent(\x010\x01\x12h\n" +
	"\x11ReadCommandOutput\x12(.bbraft.node.v1.ReadCommandOutputRequest\x1a).bbraft.node.v1.ReadCommandOutputResponse\x12e\n" +
	"\x10ApplyEnvironment\x12'.bbraft.node.v1.ApplyEnvironmentRequest\x1a(.bbraft.node.v1.ApplyEnvironmentResponse\x12R\n" +
	"\rListProcesses\x12$.bbraft.node.v1.ListProcessesRequest\x1a\x1b.bbraft.node.v1.ProcessList\x12Y\n" +
	"\fSandboxStats\x12#.bbraft.node.v1.SandboxStatsRequest\x1a$.bbraft.node.v1.SandboxStatsResponse\x12Y\n" +
	"\fEraseSandbox\x12#.bbraft.node.v1.EraseSandboxRequest\x1a$.bbraft.node.v1.EraseSandboxResponse\x12S\n" +
	"\n" +
	"DropChunks\x12!.bbraft.node.v1.DropChunksRequest\x1a\".bbraft.node.v1.DropChunksResponse\x12A\n" +
	"\tSuspendVM\x12 .bbraft.node.v1.SuspendVMRequest\x1a\x12.bbraft.node.v1.VM\x12S\n" +
	"\n" +
	"DropMemory\x12!.bbraft.node.v1.DropMemoryRequest\x1a\".bbraft.node.v1.DropMemoryResponse\x12?\n" +
	"\bAssignVM\x12\x1f.bbraft.node.v1.AssignVMRequest\x1a\x12.bbraft.node.v1.VM\x12P\n" +
	"\rOpenInspector\x12$.bbraft.node.v1.OpenInspectorRequest\x1a\x19.bbraft.node.v1.Inspector\x12_\n" +
	"\x0eCloseInspector\x12%.bbraft.node.v1.CloseInspectorRequest\x1a&.bbraft.node.v1.CloseInspectorResponse\x12X\n" +
	"\vInspectTree\x12\".bbraft.node.v1.InspectTreeRequest\x1a#.bbraft.node.v1.InspectTreeResponse0\x01\x12X\n" +
	"\vInspectRead\x12\".bbraft.node.v1.InspectReadRequest\x1a#.bbraft.node.v1.InspectReadResponse0\x01\x12V\n" +
	"\vSearchFiles\x12\".bbraft.node.v1.SearchFilesRequest\x1a#.bbraft.node.v1.SearchFilesResponse\x12V\n" +
	"\vFindInFiles\x12\".bbraft.node.v1.FindInFilesRequest\x1a#.bbraft.node.v1.FindInFilesResponse\x12_\n" +
	"\x0eReplaceInFiles\x12%.bbraft.node.v1.ReplaceInFilesRequest\x1a&.bbraft.node.v1.ReplaceInFilesResponse\x12\\\n" +
	"\rRemoveSSHKeys\x12$.bbraft.node.v1.RemoveSSHKeysRequest\x1a%.bbraft.node.v1.RemoveSSHKeysResponse\x12I\n" +
	"\rSetSSHIngress\x12$.bbraft.node.v1.SetSSHIngressRequest\x1a\x12.bbraft.node.v1.VMBCZAgithub.com/nathabonfim59/bamboo-raft/internal/proto/nodev1;nodev1b\x06proto3"

var (
	file_bbraft_node_v1_node_proto_rawDescOnce sync.Once
	file_bbraft_node_v1_node_proto_rawDescData []byte
)

func file_bbraft_node_v1_node_proto_rawDescGZIP() []byte {
	file_bbraft_node_v1_node_proto_rawDescOnce.Do(func() {
		file_bbraft_node_v1_node_proto_rawDescData = protoimpl.X.CompressGZIP(unsafe.Slice(unsafe.StringData(file_bbraft_node_v1_node_proto_rawDesc), len(file_bbraft_node_v1_node_proto_rawDesc)))
	})
	return file_bbraft_node_v1_node_proto_rawDescData
}

var file_bbraft_node_v1_node_proto_enumTypes = make([]protoimpl.EnumInfo, 13)
var file_bbraft_node_v1_node_proto_msgTypes = make([]protoimpl.MessageInfo, 121)
var file_bbraft_node_v1_node_proto_goTypes = []any{
	(VsockKickFix)(0),                 // 0: bbraft.node.v1.VsockKickFix
	(VMState)(0),                      // 1: bbraft.node.v1.VMState
	(ProcessState)(0),                 // 2: bbraft.node.v1.ProcessState
	(FileType)(0),                     // 3: bbraft.node.v1.FileType
	(Protocol)(0),                     // 4: bbraft.node.v1.Protocol
	(DesktopView)(0),                  // 5: bbraft.node.v1.DesktopView
	(HealthState)(0),                  // 6: bbraft.node.v1.HealthState
	(OutputStream)(0),                 // 7: bbraft.node.v1.OutputStream
	(CommandStatus)(0),                // 8: bbraft.node.v1.CommandStatus
	(SkipReason)(0),                   // 9: bbraft.node.v1.SkipReason
	(RestoredFrom)(0),                 // 10: bbraft.node.v1.RestoredFrom
	(EntryKind)(0),                    // 11: bbraft.node.v1.EntryKind
	(InspectReason)(0),                // 12: bbraft.node.v1.InspectReason
	(*InfoRequest)(nil),               // 13: bbraft.node.v1.InfoRequest
	(*InfoResponse)(nil),              // 14: bbraft.node.v1.InfoResponse
	(*Image)(nil),                     // 15: bbraft.node.v1.Image
	(*Resources)(nil),                 // 16: bbraft.node.v1.Resources
	(*CreateVMRequest)(nil),           // 17: bbraft.node.v1.CreateVMRequest
	(*VM)(nil),                        // 18: bbraft.node.v1.VM
	(*Hydration)(nil),                 // 19: bbraft.node.v1.Hydration
	(*GetVMRequest)(nil),              // 20: bbraft.node.v1.GetVMRequest
	(*ListVMsRequest)(nil),            // 21: bbraft.node.v1.ListVMsRequest
	(*ListVMsResponse)(nil),           // 22: bbraft.node.v1.ListVMsResponse
	(*DeleteVMRequest)(nil),           // 23: bbraft.node.v1.DeleteVMRequest
	(*DeleteVMResponse)(nil),          // 24: bbraft.node.v1.DeleteVMResponse
	(*ExecRequest)(nil),               // 25: bbraft.node.v1.ExecRequest
	(*Capture)(nil),                   // 26: bbraft.node.v1.Capture
	(*ExecEvent)(nil),                 // 27: bbraft.node.v1.ExecEvent
	(*PutFileRequest)(nil),            // 28: bbraft.node.v1.PutFileRequest
	(*PutFileResponse)(nil),           // 29: bbraft.node.v1.PutFileResponse
	(*SaveSnapshotRequest)(nil),       // 30: bbraft.node.v1.SaveSnapshotRequest
	(*Snapshot)(nil),                  // 31: bbraft.node.v1.Snapshot
	(*DeleteSnapshotRequest)(nil),     // 32: bbraft.node.v1.DeleteSnapshotRequest
	(*DeleteSnapshotResponse)(nil),    // 33: bbraft.node.v1.DeleteSnapshotResponse
	(*StopVMRequest)(nil),             // 34: bbraft.node.v1.StopVMRequest
	(*StartVMRequest)(nil),            // 35: bbraft.node.v1.StartVMRequest
	(*Process)(nil),                   // 36: bbraft.node.v1.Process
	(*StartProcessRequest)(nil),       // 37: bbraft.node.v1.StartProcessRequest
	(*GetProcessRequest)(nil),         // 38: bbraft.node.v1.GetProcessRequest
	(*ProcessOutput)(nil),             // 39: bbraft.node.v1.ProcessOutput
	(*AttachProcessRequest)(nil),      // 40: bbraft.node.v1.AttachProcessRequest
	(*ProcessEvent)(nil),              // 41: bbraft.node.v1.ProcessEvent
	(*KillProcessRequest)(nil),        // 42: bbraft.node.v1.KillProcessRequest
	(*KillProcessResponse)(nil),       // 43: bbraft.node.v1.KillProcessResponse
	(*FileInfo)(nil),                  // 44: bbraft.node.v1.FileInfo
	(*ReadFileRequest)(nil),           // 45: bbraft.node.v1.ReadFileRequest
	(*ReadFileResponse)(nil),          // 46: bbraft.node.v1.ReadFileResponse
	(*StatFileRequest)(nil),           // 47: bbraft.node.v1.StatFileRequest
	(*ListFilesRequest)(nil),          // 48: bbraft.node.v1.ListFilesRequest
	(*ListFilesResponse)(nil),         // 49: bbraft.node.v1.ListFilesResponse
	(*DeleteFileRequest)(nil),         // 50: bbraft.node.v1.DeleteFileRequest
	(*DeleteFileResponse)(nil),        // 51: bbraft.node.v1.DeleteFileResponse
	(*MakeDirRequest)(nil),            // 52: bbraft.node.v1.MakeDirRequest
	(*MoveFileRequest)(nil),           // 53: bbraft.node.v1.MoveFileRequest
	(*MoveFileResponse)(nil),          // 54: bbraft.node.v1.MoveFileResponse
	(*ChmodFileRequest)(nil),          // 55: bbraft.node.v1.ChmodFileRequest
	(*AddSSHKeyRequest)(nil),          // 56: bbraft.node.v1.AddSSHKeyRequest
	(*SSHAccess)(nil),                 // 57: bbraft.node.v1.SSHAccess
	(*SnapshotVMRequest)(nil),         // 58: bbraft.node.v1.SnapshotVMRequest
	(*Generation)(nil),                // 59: bbraft.node.v1.Generation
	(*ResetVMRequest)(nil),            // 60: bbraft.node.v1.ResetVMRequest
	(*PortFrame)(nil),                 // 61: bbraft.node.v1.PortFrame
	(*PortOpen)(nil),                  // 62: bbraft.node.v1.PortOpen
	(*PortOpened)(nil),                // 63: bbraft.node.v1.PortOpened
	(*GuestCall)(nil),                 // 64: bbraft.node.v1.GuestCall
	(*GuestCallResult)(nil),           // 65: bbraft.node.v1.GuestCallResult
	(*PublishPortRequest)(nil),        // 66: bbraft.node.v1.PublishPortRequest
	(*PublishedPort)(nil),             // 67: bbraft.node.v1.PublishedPort
	(*UnpublishPortRequest)(nil),      // 68: bbraft.node.v1.UnpublishPortRequest
	(*UnpublishPortResponse)(nil),     // 69: bbraft.node.v1.UnpublishPortResponse
	(*EnsureDesktopRequest)(nil),      // 70: bbraft.node.v1.EnsureDesktopRequest
	(*Desktop)(nil),                   // 71: bbraft.node.v1.Desktop
	(*Health)(nil),                    // 72: bbraft.node.v1.Health
	(*OutputAck)(nil),                 // 73: bbraft.node.v1.OutputAck
	(*OutputEvent)(nil),               // 74: bbraft.node.v1.OutputEvent
	(*OutputStarted)(nil),             // 75: bbraft.node.v1.OutputStarted
	(*OutputChunk)(nil),               // 76: bbraft.node.v1.OutputChunk
	(*OutputGap)(nil),                 // 77: bbraft.node.v1.OutputGap
	(*OutputFinished)(nil),            // 78: bbraft.node.v1.OutputFinished
	(*ReadCommandOutputRequest)(nil),  // 79: bbraft.node.v1.ReadCommandOutputRequest
	(*ReadCommandOutputResponse)(nil), // 80: bbraft.node.v1.ReadCommandOutputResponse
	(*ApplyEnvironmentRequest)(nil),   // 81: bbraft.node.v1.ApplyEnvironmentRequest
	(*SecretFile)(nil),                // 82: bbraft.node.v1.SecretFile
	(*ApplyEnvironmentResponse)(nil),  // 83: bbraft.node.v1.ApplyEnvironmentResponse
	(*SkippedFile)(nil),               // 84: bbraft.node.v1.SkippedFile
	(*ListProcessesRequest)(nil),      // 85: bbraft.node.v1.ListProcessesRequest
	(*ProcessList)(nil),               // 86: bbraft.node.v1.ProcessList
	(*ProcessInfo)(nil),               // 87: bbraft.node.v1.ProcessInfo
	(*SandboxStatsRequest)(nil),       // 88: bbraft.node.v1.SandboxStatsRequest
	(*SandboxStatsResponse)(nil),      // 89: bbraft.node.v1.SandboxStatsResponse
	(*SandboxSample)(nil),             // 90: bbraft.node.v1.SandboxSample
	(*EraseSandboxRequest)(nil),       // 91: bbraft.node.v1.EraseSandboxRequest
	(*EraseSandboxResponse)(nil),      // 92: bbraft.node.v1.EraseSandboxResponse
	(*DropChunksRequest)(nil),         // 93: bbraft.node.v1.DropChunksRequest
	(*DropChunksResponse)(nil),        // 94: bbraft.node.v1.DropChunksResponse
	(*MemoryKey)(nil),                 // 95: bbraft.node.v1.MemoryKey
	(*MemorySnapshot)(nil),            // 96: bbraft.node.v1.MemorySnapshot
	(*SuspendVMRequest)(nil),          // 97: bbraft.node.v1.SuspendVMRequest
	(*DropMemoryRequest)(nil),         // 98: bbraft.node.v1.DropMemoryRequest
	(*DropMemoryResponse)(nil),        // 99: bbraft.node.v1.DropMemoryResponse
	(*AssignVMRequest)(nil),           // 100: bbraft.node.v1.AssignVMRequest
	(*OpenInspectorRequest)(nil),      // 101: bbraft.node.v1.OpenInspectorRequest
	(*Inspector)(nil),                 // 102: bbraft.node.v1.Inspector
	(*CloseInspectorRequest)(nil),     // 103: bbraft.node.v1.CloseInspectorRequest
	(*CloseInspectorResponse)(nil),    // 104: bbraft.node.v1.CloseInspectorResponse
	(*InspectTreeRequest)(nil),        // 105: bbraft.node.v1.InspectTreeRequest
	(*InspectEntry)(nil),              // 106: bbraft.node.v1.InspectEntry
	(*InspectSummary)(nil),            // 107: bbraft.node.v1.InspectSummary
	(*InspectTreeResponse)(nil),       // 108: bbraft.node.v1.InspectTreeResponse
	(*InspectReadRequest)(nil),        // 109: bbraft.node.v1.InspectReadRequest
	(*InspectReadHeader)(nil),         // 110: bbraft.node.v1.InspectReadHeader
	(*InspectReadResponse)(nil),       // 111: bbraft.node.v1.InspectReadResponse
	(*InspectError)(nil),              // 112: bbraft.node.v1.InspectError
	(*SearchFilesRequest)(nil),        // 113: bbraft.node.v1.SearchFilesRequest
	(*SearchFilesResponse)(nil),       // 114: bbraft.node.v1.SearchFilesResponse
	(*FindInFilesRequest)(nil),        // 115: bbraft.node.v1.FindInFilesRequest
	(*FindMatch)(nil),                 // 116: bbraft.node.v1.FindMatch
	(*FindInFilesResponse)(nil),       // 117: bbraft.node.v1.FindInFilesResponse
	(*ReplaceInFilesRequest)(nil),     // 118: bbraft.node.v1.ReplaceInFilesRequest
	(*ReplaceResult)(nil),             // 119: bbraft.node.v1.ReplaceResult
	(*ReplaceInFilesResponse)(nil),    // 120: bbraft.node.v1.ReplaceInFilesResponse
	(*RemoveSSHKeysRequest)(nil),      // 121: bbraft.node.v1.RemoveSSHKeysRequest
	(*RemoveSSHKeysResponse)(nil),     // 122: bbraft.node.v1.RemoveSSHKeysResponse
	(*SetSSHIngressRequest)(nil),      // 123: bbraft.node.v1.SetSSHIngressRequest
	nil,                               // 124: bbraft.node.v1.CreateVMRequest.EnvEntry
	nil,                               // 125: bbraft.node.v1.ExecRequest.EnvEntry
	(*ExecEvent_Started)(nil),         // 126: bbraft.node.v1.ExecEvent.Started
	(*ExecEvent_Exit)(nil),            // 127: bbraft.node.v1.ExecEvent.Exit
	(*PutFileRequest_Header)(nil),     // 128: bbraft.node.v1.PutFileRequest.Header
	nil,                               // 129: bbraft.node.v1.StartVMRequest.EnvEntry
	nil,                               // 130: bbraft.node.v1.StartProcessRequest.EnvEntry
	(*ProcessEvent_Attached)(nil),     // 131: bbraft.node.v1.ProcessEvent.Attached
	(*ProcessEvent_Chunk)(nil),        // 132: bbraft.node.v1.ProcessEvent.Chunk
	nil,                               // 133: bbraft.node.v1.ApplyEnvironmentRequest.EnvEntry
}
var file_bbraft_node_v1_node_proto_depIdxs = []int32{
	15,  // 0: bbraft.node.v1.InfoResponse.images:type_name -> bbraft.node.v1.Image
	31,  // 1: bbraft.node.v1.InfoResponse.snapshots:type_name -> bbraft.node.v1.Snapshot
	0,   // 2: bbraft.node.v1.InfoResponse.vsock_kick_fix:type_name -> bbraft.node.v1.VsockKickFix
	16,  // 3: bbraft.node.v1.CreateVMRequest.resources:type_name -> bbraft.node.v1.Resources
	124, // 4: bbraft.node.v1.CreateVMRequest.env:type_name -> bbraft.node.v1.CreateVMRequest.EnvEntry
	1,   // 5: bbraft.node.v1.VM.state:type_name -> bbraft.node.v1.VMState
	16,  // 6: bbraft.node.v1.VM.resources:type_name -> bbraft.node.v1.Resources
	19,  // 7: bbraft.node.v1.VM.hydration:type_name -> bbraft.node.v1.Hydration
	67,  // 8: bbraft.node.v1.VM.published_ports:type_name -> bbraft.node.v1.PublishedPort
	72,  // 9: bbraft.node.v1.VM.health:type_name -> bbraft.node.v1.Health
	96,  // 10: bbraft.node.v1.VM.memory:type_name -> bbraft.node.v1.MemorySnapshot
	10,  // 11: bbraft.node.v1.VM.restored_from:type_name -> bbraft.node.v1.RestoredFrom
	18,  // 12: bbraft.node.v1.ListVMsResponse.vms:type_name -> bbraft.node.v1.VM
	125, // 13: bbraft.node.v1.ExecRequest.env:type_name -> bbraft.node.v1.ExecRequest.EnvEntry
	26,  // 14: bbraft.node.v1.ExecRequest.capture:type_name -> bbraft.node.v1.Capture
	126, // 15: bbraft.node.v1.ExecEvent.started:type_name -> bbraft.node.v1.ExecEvent.Started
	127, // 16: bbraft.node.v1.ExecEvent.exit:type_name -> bbraft.node.v1.ExecEvent.Exit
	128, // 17: bbraft.node.v1.PutFileRequest.header:type_name -> bbraft.node.v1.PutFileRequest.Header
	16,  // 18: bbraft.node.v1.StartVMRequest.resources:type_name -> bbraft.node.v1.Resources
	129, // 19: bbraft.node.v1.StartVMRequest.env:type_name -> bbraft.node.v1.StartVMRequest.EnvEntry
	95,  // 20: bbraft.node.v1.StartVMRequest.memory:type_name -> bbraft.node.v1.MemoryKey
	2,   // 21: bbraft.node.v1.Process.state:type_name -> bbraft.node.v1.ProcessState
	127, // 22: bbraft.node.v1.Process.exit:type_name -> bbraft.node.v1.ExecEvent.Exit
	130, // 23: bbraft.node.v1.StartProcessRequest.env:type_name -> bbraft.node.v1.StartProcessRequest.EnvEntry
	26,  // 24: bbraft.node.v1.StartProcessRequest.capture:type_name -> bbraft.node.v1.Capture
	36,  // 25: bbraft.node.v1.ProcessOutput.process:type_name -> bbraft.node.v1.Process
	131, // 26: bbraft.node.v1.ProcessEvent.attached:type_name -> bbraft.node.v1.ProcessEvent.Attached
	132, // 27: bbraft.node.v1.ProcessEvent.stdout:type_name -> bbraft.node.v1.ProcessEvent.Chunk
	132, // 28: bbraft.node.v1.ProcessEvent.stderr:type_name -> bbraft.node.v1.ProcessEvent.Chunk
	36,  // 29: bbraft.node.v1.ProcessEvent.exit:type_name -> bbraft.node.v1.Process
	36,  // 30: bbraft.node.v1.KillProcessResponse.process:type_name -> bbraft.node.v1.Process
	3,   // 31: bbraft.node.v1.FileInfo.type:type_name -> bbraft.node.v1.FileType
	44,  // 32: bbraft.node.v1.ReadFileResponse.info:type_name -> bbraft.node.v1.FileInfo
	44,  // 33: bbraft.node.v1.ListFilesResponse.entries:type_name -> bbraft.node.v1.FileInfo
	62,  // 34: bbraft.node.v1.PortFrame.open:type_name -> bbraft.node.v1.PortOpen
	63,  // 35: bbraft.node.v1.PortFrame.opened:type_name -> bbraft.node.v1.PortOpened
	4,   // 36: bbraft.node.v1.PublishPortRequest.protocol:type_name -> bbraft.node.v1.Protocol
	4,   // 37: bbraft.node.v1.PublishedPort.protocol:type_name -> bbraft.node.v1.Protocol
	4,   // 38: bbraft.node.v1.UnpublishPortRequest.protocol:type_name -> bbraft.node.v1.Protocol
	5,   // 39: bbraft.node.v1.EnsureDesktopRequest.view:type_name -> bbraft.node.v1.DesktopView
	6,   // 40: bbraft.node.v1.Health.state:type_name -> bbraft.node.v1.HealthState
	75,  // 41: bbraft.node.v1.OutputEvent.started:type_name -> bbraft.node.v1.OutputStarted
	76,  // 42: bbraft.node.v1.OutputEvent.chunk:type_name -> bbraft.node.v1.OutputChunk
	77,  // 43: bbraft.node.v1.OutputEvent.gap:type_name -> bbraft.node.v1.OutputGap
	78,  // 44: bbraft.node.v1.OutputEvent.finished:type_name -> bbraft.node.v1.OutputFinished
	7,   // 45: bbraft.node.v1.OutputChunk.stream:type_name -> bbraft.node.v1.OutputStream
	7,   // 46: bbraft.node.v1.OutputGap.stream:type_name -> bbraft.node.v1.OutputStream
	8,   // 47: bbraft.node.v1.OutputFinished.status:type_name -> bbraft.node.v1.CommandStatus
	127, // 48: bbraft.node.v1.OutputFinished.exit:type_name -> bbraft.node.v1.ExecEvent.Exit
	7,   // 49: bbraft.node.v1.ReadCommandOutputRequest.stream:type_name -> bbraft.node.v1.OutputStream
	133, // 50: bbraft.node.v1.ApplyEnvironmentRequest.env:type_name -> bbraft.node.v1.ApplyEnvironmentRequest.EnvEntry
	82,  // 51: bbraft.node.v1.ApplyEnvironmentRequest.files:type_name -> bbraft.node.v1.SecretFile
	84,  // 52: bbraft.node.v1.ApplyEnvironmentResponse.skipped:type_name -> bbraft.node.v1.SkippedFile
	9,   // 53: bbraft.node.v1.SkippedFile.reason:type_name -> bbraft.node.v1.SkipReason
	87,  // 54: bbraft.node.v1.ProcessList.processes:type_name -> bbraft.node.v1.ProcessInfo
	90,  // 55: bbraft.node.v1.SandboxStatsResponse.samples:type_name -> bbraft.node.v1.SandboxSample
	87,  // 56: bbraft.node.v1.SandboxSample.processes:type_name -> bbraft.node.v1.ProcessInfo
	95,  // 57: bbraft.node.v1.SuspendVMRequest.memory:type_name -> bbraft.node.v1.MemoryKey
	11,  // 58: bbraft.node.v1.InspectEntry.kind:type_name -> bbraft.node.v1.EntryKind
	106, // 59: bbraft.node.v1.InspectTreeResponse.entry:type_name -> bbraft.node.v1.InspectEntry
	107, // 60: bbraft.node.v1.InspectTreeResponse.summary:type_name -> bbraft.node.v1.InspectSummary
	44,  // 61: bbraft.node.v1.InspectReadHeader.info:type_name -> bbraft.node.v1.FileInfo
	110, // 62: bbraft.node.v1.InspectReadResponse.header:type_name -> bbraft.node.v1.InspectReadHeader
	12,  // 63: bbraft.node.v1.InspectError.reason:type_name -> bbraft.node.v1.InspectReason
	116, // 64: bbraft.node.v1.FindInFilesResponse.matches:type_name -> bbraft.node.v1.FindMatch
	119, // 65: bbraft.node.v1.ReplaceInFilesResponse.results:type_name -> bbraft.node.v1.ReplaceResult
	36,  // 66: bbraft.node.v1.ProcessEvent.Attached.process:type_name -> bbraft.node.v1.Process
	13,  // 67: bbraft.node.v1.Node.Info:input_type -> bbraft.node.v1.InfoRequest
	17,  // 68: bbraft.node.v1.Node.CreateVM:input_type -> bbraft.node.v1.CreateVMRequest
	20,  // 69: bbraft.node.v1.Node.GetVM:input_type -> bbraft.node.v1.GetVMRequest
	21,  // 70: bbraft.node.v1.Node.ListVMs:input_type -> bbraft.node.v1.ListVMsRequest
	23,  // 71: bbraft.node.v1.Node.DeleteVM:input_type -> bbraft.node.v1.DeleteVMRequest
	25,  // 72: bbraft.node.v1.Node.Exec:input_type -> bbraft.node.v1.ExecRequest
	28,  // 73: bbraft.node.v1.Node.PutFile:input_type -> bbraft.node.v1.PutFileRequest
	30,  // 74: bbraft.node.v1.Node.SaveSnapshot:input_type -> bbraft.node.v1.SaveSnapshotRequest
	32,  // 75: bbraft.node.v1.Node.DeleteSnapshot:input_type -> bbraft.node.v1.DeleteSnapshotRequest
	34,  // 76: bbraft.node.v1.Node.StopVM:input_type -> bbraft.node.v1.StopVMRequest
	35,  // 77: bbraft.node.v1.Node.StartVM:input_type -> bbraft.node.v1.StartVMRequest
	37,  // 78: bbraft.node.v1.Node.StartProcess:input_type -> bbraft.node.v1.StartProcessRequest
	38,  // 79: bbraft.node.v1.Node.GetProcess:input_type -> bbraft.node.v1.GetProcessRequest
	40,  // 80: bbraft.node.v1.Node.AttachProcess:input_type -> bbraft.node.v1.AttachProcessRequest
	42,  // 81: bbraft.node.v1.Node.KillProcess:input_type -> bbraft.node.v1.KillProcessRequest
	45,  // 82: bbraft.node.v1.Node.ReadFile:input_type -> bbraft.node.v1.ReadFileRequest
	47,  // 83: bbraft.node.v1.Node.StatFile:input_type -> bbraft.node.v1.StatFileRequest
	48,  // 84: bbraft.node.v1.Node.ListFiles:input_type -> bbraft.node.v1.ListFilesRequest
	50,  // 85: bbraft.node.v1.Node.DeleteFile:input_type -> bbraft.node.v1.DeleteFileRequest
	52,  // 86: bbraft.node.v1.Node.MakeDir:input_type -> bbraft.node.v1.MakeDirRequest
	53,  // 87: bbraft.node.v1.Node.MoveFile:input_type -> bbraft.node.v1.MoveFileRequest
	55,  // 88: bbraft.node.v1.Node.ChmodFile:input_type -> bbraft.node.v1.ChmodFileRequest
	56,  // 89: bbraft.node.v1.Node.AddSSHKey:input_type -> bbraft.node.v1.AddSSHKeyRequest
	58,  // 90: bbraft.node.v1.Node.SnapshotVM:input_type -> bbraft.node.v1.SnapshotVMRequest
	60,  // 91: bbraft.node.v1.Node.ResetVM:input_type -> bbraft.node.v1.ResetVMRequest
	61,  // 92: bbraft.node.v1.Node.OpenPort:input_type -> bbraft.node.v1.PortFrame
	65,  // 93: bbraft.node.v1.Node.GuestCalls:input_type -> bbraft.node.v1.GuestCallResult
	66,  // 94: bbraft.node.v1.Node.PublishPort:input_type -> bbraft.node.v1.PublishPortRequest
	68,  // 95: bbraft.node.v1.Node.UnpublishPort:input_type -> bbraft.node.v1.UnpublishPortRequest
	70,  // 96: bbraft.node.v1.Node.EnsureDesktop:input_type -> bbraft.node.v1.EnsureDesktopRequest
	73,  // 97: bbraft.node.v1.Node.CollectOutput:input_type -> bbraft.node.v1.OutputAck
	79,  // 98: bbraft.node.v1.Node.ReadCommandOutput:input_type -> bbraft.node.v1.ReadCommandOutputRequest
	81,  // 99: bbraft.node.v1.Node.ApplyEnvironment:input_type -> bbraft.node.v1.ApplyEnvironmentRequest
	85,  // 100: bbraft.node.v1.Node.ListProcesses:input_type -> bbraft.node.v1.ListProcessesRequest
	88,  // 101: bbraft.node.v1.Node.SandboxStats:input_type -> bbraft.node.v1.SandboxStatsRequest
	91,  // 102: bbraft.node.v1.Node.EraseSandbox:input_type -> bbraft.node.v1.EraseSandboxRequest
	93,  // 103: bbraft.node.v1.Node.DropChunks:input_type -> bbraft.node.v1.DropChunksRequest
	97,  // 104: bbraft.node.v1.Node.SuspendVM:input_type -> bbraft.node.v1.SuspendVMRequest
	98,  // 105: bbraft.node.v1.Node.DropMemory:input_type -> bbraft.node.v1.DropMemoryRequest
	100, // 106: bbraft.node.v1.Node.AssignVM:input_type -> bbraft.node.v1.AssignVMRequest
	101, // 107: bbraft.node.v1.Node.OpenInspector:input_type -> bbraft.node.v1.OpenInspectorRequest
	103, // 108: bbraft.node.v1.Node.CloseInspector:input_type -> bbraft.node.v1.CloseInspectorRequest
	105, // 109: bbraft.node.v1.Node.InspectTree:input_type -> bbraft.node.v1.InspectTreeRequest
	109, // 110: bbraft.node.v1.Node.InspectRead:input_type -> bbraft.node.v1.InspectReadRequest
	113, // 111: bbraft.node.v1.Node.SearchFiles:input_type -> bbraft.node.v1.SearchFilesRequest
	115, // 112: bbraft.node.v1.Node.FindInFiles:input_type -> bbraft.node.v1.FindInFilesRequest
	118, // 113: bbraft.node.v1.Node.ReplaceInFiles:input_type -> bbraft.node.v1.ReplaceInFilesRequest
	121, // 114: bbraft.node.v1.Node.RemoveSSHKeys:input_type -> bbraft.node.v1.RemoveSSHKeysRequest
	123, // 115: bbraft.node.v1.Node.SetSSHIngress:input_type -> bbraft.node.v1.SetSSHIngressRequest
	14,  // 116: bbraft.node.v1.Node.Info:output_type -> bbraft.node.v1.InfoResponse
	18,  // 117: bbraft.node.v1.Node.CreateVM:output_type -> bbraft.node.v1.VM
	18,  // 118: bbraft.node.v1.Node.GetVM:output_type -> bbraft.node.v1.VM
	22,  // 119: bbraft.node.v1.Node.ListVMs:output_type -> bbraft.node.v1.ListVMsResponse
	24,  // 120: bbraft.node.v1.Node.DeleteVM:output_type -> bbraft.node.v1.DeleteVMResponse
	27,  // 121: bbraft.node.v1.Node.Exec:output_type -> bbraft.node.v1.ExecEvent
	29,  // 122: bbraft.node.v1.Node.PutFile:output_type -> bbraft.node.v1.PutFileResponse
	31,  // 123: bbraft.node.v1.Node.SaveSnapshot:output_type -> bbraft.node.v1.Snapshot
	33,  // 124: bbraft.node.v1.Node.DeleteSnapshot:output_type -> bbraft.node.v1.DeleteSnapshotResponse
	18,  // 125: bbraft.node.v1.Node.StopVM:output_type -> bbraft.node.v1.VM
	18,  // 126: bbraft.node.v1.Node.StartVM:output_type -> bbraft.node.v1.VM
	36,  // 127: bbraft.node.v1.Node.StartProcess:output_type -> bbraft.node.v1.Process
	39,  // 128: bbraft.node.v1.Node.GetProcess:output_type -> bbraft.node.v1.ProcessOutput
	41,  // 129: bbraft.node.v1.Node.AttachProcess:output_type -> bbraft.node.v1.ProcessEvent
	43,  // 130: bbraft.node.v1.Node.KillProcess:output_type -> bbraft.node.v1.KillProcessResponse
	46,  // 131: bbraft.node.v1.Node.ReadFile:output_type -> bbraft.node.v1.ReadFileResponse
	44,  // 132: bbraft.node.v1.Node.StatFile:output_type -> bbraft.node.v1.FileInfo
	49,  // 133: bbraft.node.v1.Node.ListFiles:output_type -> bbraft.node.v1.ListFilesResponse
	51,  // 134: bbraft.node.v1.Node.DeleteFile:output_type -> bbraft.node.v1.DeleteFileResponse
	44,  // 135: bbraft.node.v1.Node.MakeDir:output_type -> bbraft.node.v1.FileInfo
	54,  // 136: bbraft.node.v1.Node.MoveFile:output_type -> bbraft.node.v1.MoveFileResponse
	44,  // 137: bbraft.node.v1.Node.ChmodFile:output_type -> bbraft.node.v1.FileInfo
	57,  // 138: bbraft.node.v1.Node.AddSSHKey:output_type -> bbraft.node.v1.SSHAccess
	59,  // 139: bbraft.node.v1.Node.SnapshotVM:output_type -> bbraft.node.v1.Generation
	18,  // 140: bbraft.node.v1.Node.ResetVM:output_type -> bbraft.node.v1.VM
	61,  // 141: bbraft.node.v1.Node.OpenPort:output_type -> bbraft.node.v1.PortFrame
	64,  // 142: bbraft.node.v1.Node.GuestCalls:output_type -> bbraft.node.v1.GuestCall
	67,  // 143: bbraft.node.v1.Node.PublishPort:output_type -> bbraft.node.v1.PublishedPort
	69,  // 144: bbraft.node.v1.Node.UnpublishPort:output_type -> bbraft.node.v1.UnpublishPortResponse
	71,  // 145: bbraft.node.v1.Node.EnsureDesktop:output_type -> bbraft.node.v1.Desktop
	74,  // 146: bbraft.node.v1.Node.CollectOutput:output_type -> bbraft.node.v1.OutputEvent
	80,  // 147: bbraft.node.v1.Node.ReadCommandOutput:output_type -> bbraft.node.v1.ReadCommandOutputResponse
	83,  // 148: bbraft.node.v1.Node.ApplyEnvironment:output_type -> bbraft.node.v1.ApplyEnvironmentResponse
	86,  // 149: bbraft.node.v1.Node.ListProcesses:output_type -> bbraft.node.v1.ProcessList
	89,  // 150: bbraft.node.v1.Node.SandboxStats:output_type -> bbraft.node.v1.SandboxStatsResponse
	92,  // 151: bbraft.node.v1.Node.EraseSandbox:output_type -> bbraft.node.v1.EraseSandboxResponse
	94,  // 152: bbraft.node.v1.Node.DropChunks:output_type -> bbraft.node.v1.DropChunksResponse
	18,  // 153: bbraft.node.v1.Node.SuspendVM:output_type -> bbraft.node.v1.VM
	99,  // 154: bbraft.node.v1.Node.DropMemory:output_type -> bbraft.node.v1.DropMemoryResponse
	18,  // 155: bbraft.node.v1.Node.AssignVM:output_type -> bbraft.node.v1.VM
	102, // 156: bbraft.node.v1.Node.OpenInspector:output_type -> bbraft.node.v1.Inspector
	104, // 157: bbraft.node.v1.Node.CloseInspector:output_type -> bbraft.node.v1.CloseInspectorResponse
	108, // 158: bbraft.node.v1.Node.InspectTree:output_type -> bbraft.node.v1.InspectTreeResponse
	111, // 159: bbraft.node.v1.Node.InspectRead:output_type -> bbraft.node.v1.InspectReadResponse
	114, // 160: bbraft.node.v1.Node.SearchFiles:output_type -> bbraft.node.v1.SearchFilesResponse
	117, // 161: bbraft.node.v1.Node.FindInFiles:output_type -> bbraft.node.v1.FindInFilesResponse
	120, // 162: bbraft.node.v1.Node.ReplaceInFiles:output_type -> bbraft.node.v1.ReplaceInFilesResponse
	122, // 163: bbraft.node.v1.Node.RemoveSSHKeys:output_type -> bbraft.node.v1.RemoveSSHKeysResponse
	18,  // 164: bbraft.node.v1.Node.SetSSHIngress:output_type -> bbraft.node.v1.VM
	116, // [116:165] is the sub-list for method output_type
	67,  // [67:116] is the sub-list for method input_type
	67,  // [67:67] is the sub-list for extension type_name
	67,  // [67:67] is the sub-list for extension extendee
	0,   // [0:67] is the sub-list for field type_name
}

func init() { file_bbraft_node_v1_node_proto_init() }
func file_bbraft_node_v1_node_proto_init() {
	if File_bbraft_node_v1_node_proto != nil {
		return
	}
	file_bbraft_node_v1_node_proto_msgTypes[14].OneofWrappers = []any{
		(*ExecEvent_Started_)(nil),
		(*ExecEvent_Stdout)(nil),
		(*ExecEvent_Stderr)(nil),
		(*ExecEvent_Exit_)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[15].OneofWrappers = []any{
		(*PutFileRequest_Header_)(nil),
		(*PutFileRequest_Data)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[25].OneofWrappers = []any{}
	file_bbraft_node_v1_node_proto_msgTypes[28].OneofWrappers = []any{
		(*ProcessEvent_Attached_)(nil),
		(*ProcessEvent_Stdout)(nil),
		(*ProcessEvent_Stderr)(nil),
		(*ProcessEvent_Exit)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[33].OneofWrappers = []any{
		(*ReadFileResponse_Info)(nil),
		(*ReadFileResponse_Data)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[45].OneofWrappers = []any{}
	file_bbraft_node_v1_node_proto_msgTypes[48].OneofWrappers = []any{
		(*PortFrame_Open)(nil),
		(*PortFrame_Opened)(nil),
		(*PortFrame_Data)(nil),
		(*PortFrame_CloseWrite)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[61].OneofWrappers = []any{
		(*OutputEvent_Started)(nil),
		(*OutputEvent_Chunk)(nil),
		(*OutputEvent_Gap)(nil),
		(*OutputEvent_Finished)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[95].OneofWrappers = []any{
		(*InspectTreeResponse_Entry)(nil),
		(*InspectTreeResponse_Summary)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[98].OneofWrappers = []any{
		(*InspectReadResponse_Header)(nil),
		(*InspectReadResponse_Data)(nil),
	}
	file_bbraft_node_v1_node_proto_msgTypes[114].OneofWrappers = []any{}
	type x struct{}
	out := protoimpl.TypeBuilder{
		File: protoimpl.DescBuilder{
			GoPackagePath: reflect.TypeOf(x{}).PkgPath(),
			RawDescriptor: unsafe.Slice(unsafe.StringData(file_bbraft_node_v1_node_proto_rawDesc), len(file_bbraft_node_v1_node_proto_rawDesc)),
			NumEnums:      13,
			NumMessages:   121,
			NumExtensions: 0,
			NumServices:   1,
		},
		GoTypes:           file_bbraft_node_v1_node_proto_goTypes,
		DependencyIndexes: file_bbraft_node_v1_node_proto_depIdxs,
		EnumInfos:         file_bbraft_node_v1_node_proto_enumTypes,
		MessageInfos:      file_bbraft_node_v1_node_proto_msgTypes,
	}.Build()
	File_bbraft_node_v1_node_proto = out.File
	file_bbraft_node_v1_node_proto_goTypes = nil
	file_bbraft_node_v1_node_proto_depIdxs = nil
}
