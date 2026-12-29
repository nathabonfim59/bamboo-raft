// Package guestv1_test pins the guest contract's mirror of the frozen
// nodev1 surface: the same operations minus sandbox routing fields,
// guest-owned request messages, nodev1 response types, and the guest-only
// SSH result (the node supplies host and port).
package guestv1_test

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	guestv1 "github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	nodev1 "github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// A server written before the Phase 1 methods still satisfies GuestServer:
// the embedded defaults cover the new RPCs.
var _ guestv1.GuestServer = stubServer{}

type stubServer struct {
	guestv1.UnimplementedGuestServer
}

func TestServiceShape(t *testing.T) {
	type want struct {
		in, out      protoreflect.FullName
		clientStream bool
		serverStream bool
	}
	methods := map[protoreflect.Name]want{
		"Ping":          {"bbraft.guest.v1.PingRequest", "bbraft.guest.v1.PingResponse", false, false},
		"Exec":          {"bbraft.guest.v1.ExecRequest", "bbraft.node.v1.ExecEvent", false, true},
		"PutFile":       {"bbraft.guest.v1.PutFileRequest", "bbraft.node.v1.PutFileResponse", true, false},
		"Freeze":        {"bbraft.guest.v1.FreezeRequest", "bbraft.guest.v1.FreezeResponse", false, false},
		"Thaw":          {"bbraft.guest.v1.ThawRequest", "bbraft.guest.v1.ThawResponse", false, false},
		"StartProcess":  {"bbraft.guest.v1.StartProcessRequest", "bbraft.node.v1.Process", false, false},
		"GetProcess":    {"bbraft.guest.v1.GetProcessRequest", "bbraft.node.v1.ProcessOutput", false, false},
		"AttachProcess": {"bbraft.guest.v1.AttachProcessRequest", "bbraft.node.v1.ProcessEvent", false, true},
		"KillProcess":   {"bbraft.guest.v1.KillProcessRequest", "bbraft.node.v1.KillProcessResponse", false, false},
		"ReadFile":      {"bbraft.guest.v1.ReadFileRequest", "bbraft.node.v1.ReadFileResponse", false, true},
		"StatFile":      {"bbraft.guest.v1.StatFileRequest", "bbraft.node.v1.FileInfo", false, false},
		"ListFiles":     {"bbraft.guest.v1.ListFilesRequest", "bbraft.node.v1.ListFilesResponse", false, false},
		"DeleteFile":    {"bbraft.guest.v1.DeleteFileRequest", "bbraft.node.v1.DeleteFileResponse", false, false},
		"MakeDir":       {"bbraft.guest.v1.MakeDirRequest", "bbraft.node.v1.FileInfo", false, false},
		"MoveFile":      {"bbraft.guest.v1.MoveFileRequest", "bbraft.node.v1.MoveFileResponse", false, false},
		"ChmodFile":     {"bbraft.guest.v1.ChmodFileRequest", "bbraft.node.v1.FileInfo", false, false},
		"AddSSHKey":     {"bbraft.guest.v1.AddSSHKeyRequest", "bbraft.guest.v1.AddSSHKeyResponse", false, false},
		"OpenPort":      {"bbraft.node.v1.PortFrame", "bbraft.node.v1.PortFrame", true, true},
		"Calls":         {"bbraft.node.v1.GuestCallResult", "bbraft.node.v1.GuestCall", true, true},
		"EnsureDesktop": {"bbraft.guest.v1.EnsureDesktopRequest", "bbraft.node.v1.Desktop", false, false},

		"ApplyEnvironment": {"bbraft.guest.v1.ApplyEnvironmentRequest", "bbraft.node.v1.ApplyEnvironmentResponse", false, false},
		"ListProcesses":    {"bbraft.guest.v1.ListProcessesRequest", "bbraft.node.v1.ProcessList", false, false},
		"Stats":            {"bbraft.guest.v1.StatsRequest", "bbraft.node.v1.SandboxSample", false, false},

		"PrepareSuspend": {"bbraft.guest.v1.PrepareSuspendRequest", "bbraft.guest.v1.PrepareSuspendResponse", false, false},
		"Resumed":        {"bbraft.guest.v1.ResumedRequest", "bbraft.guest.v1.ResumedResponse", false, false},
		"SetHostname":    {"bbraft.guest.v1.SetHostnameRequest", "bbraft.guest.v1.SetHostnameResponse", false, false},

		"SearchFiles":    {"bbraft.guest.v1.SearchFilesRequest", "bbraft.node.v1.SearchFilesResponse", false, false},
		"FindInFiles":    {"bbraft.guest.v1.FindInFilesRequest", "bbraft.node.v1.FindInFilesResponse", false, false},
		"ReplaceInFiles": {"bbraft.guest.v1.ReplaceInFilesRequest", "bbraft.node.v1.ReplaceInFilesResponse", false, false},
		"RemoveSSHKeys":  {"bbraft.guest.v1.RemoveSSHKeysRequest", "bbraft.node.v1.RemoveSSHKeysResponse", false, false},
	}

	svc := guestv1.File_bbraft_guest_v1_guest_proto.Services().ByName("Guest")
	if svc == nil {
		t.Fatal("service bbraft.guest.v1.Guest not found")
	}
	if got := svc.Methods().Len(); got != len(methods) {
		t.Errorf("Guest has %d methods, want %d", got, len(methods))
	}
	for name, w := range methods {
		m := svc.Methods().ByName(name)
		if m == nil {
			t.Errorf("Guest.%s: missing", name)
			continue
		}
		if got := m.Input().FullName(); got != w.in {
			t.Errorf("Guest.%s input %s, want %s", name, got, w.in)
		}
		if got := m.Output().FullName(); got != w.out {
			t.Errorf("Guest.%s output %s, want %s", name, got, w.out)
		}
		if m.IsStreamingClient() != w.clientStream || m.IsStreamingServer() != w.serverStream {
			t.Errorf("Guest.%s streaming client=%v server=%v, want client=%v server=%v",
				name, m.IsStreamingClient(), m.IsStreamingServer(), w.clientStream, w.serverStream)
		}
	}
}

// TestRequestsMirrorNodeWithoutSandboxID checks every guest request is a
// field-for-field mirror of its nodev1 counterpart with sandbox_id removed,
// and without the fields that are the node's own business.
func TestRequestsMirrorNodeWithoutSandboxID(t *testing.T) {
	guest := guestv1.File_bbraft_guest_v1_guest_proto.Messages()
	node := nodev1.File_bbraft_node_v1_node_proto.Messages()

	// guest message → nodev1 counterpart; ".Header" is the nested message.
	names := []string{
		"ExecRequest", "PutFileRequest", "PutFileRequest.Header",
		"StartProcessRequest", "GetProcessRequest", "AttachProcessRequest",
		"KillProcessRequest", "ReadFileRequest", "StatFileRequest",
		"ListFilesRequest", "DeleteFileRequest", "MakeDirRequest",
		"MoveFileRequest", "ChmodFileRequest", "AddSSHKeyRequest",
		"EnsureDesktopRequest", "ApplyEnvironmentRequest", "ListProcessesRequest",
		"SearchFilesRequest", "FindInFilesRequest", "ReplaceInFilesRequest",
		"RemoveSSHKeysRequest",
	}
	// Fields the node acts on itself and never passes to the guest: the
	// output journal (command_id, capture) and the SSH ingress.
	nodeOnly := map[string][]string{
		"ExecRequest":             {"command_id:string", "capture:message Capture,explicit"},
		"StartProcessRequest":     {"command_id:string", "capture:message Capture,explicit"},
		"ApplyEnvironmentRequest": {"open_ingress:bool"},
	}
	for _, name := range names {
		g, n := messageByPath(guest, name), messageByPath(node, name)
		if g == nil || n == nil {
			t.Errorf("%s: guest=%v node=%v, want both present", name, g != nil, n != nil)
			continue
		}
		want := sigs(n)
		for _, f := range nodeOnly[name] {
			i := slices.Index(want, f)
			if i < 0 {
				t.Errorf("nodev1 %s has no field %s", name, f)
				continue
			}
			want = slices.Delete(want, i, i+1)
		}
		if got := sigs(g); !slices.Equal(got, want) {
			t.Errorf("%s fields %v, want nodev1 minus sandbox_id and node-only fields %v", name, got, want)
		}
	}
}

// TestInspectorServiceShape pins the inspector-mode service: nodev1's
// InspectTree and InspectRead without the inspector id (one guest is one
// inspector), streaming nodev1's responses.
func TestInspectorServiceShape(t *testing.T) {
	svc := guestv1.File_bbraft_guest_v1_guest_proto.Services().ByName("Inspector")
	if svc == nil {
		t.Fatal("service bbraft.guest.v1.Inspector not found")
	}
	guest := guestv1.File_bbraft_guest_v1_guest_proto.Messages()
	node := nodev1.File_bbraft_node_v1_node_proto.Messages()
	tests := []struct {
		method          protoreflect.Name
		in, nodeIn, out protoreflect.Name
	}{
		{"Tree", "TreeRequest", "InspectTreeRequest", "InspectTreeResponse"},
		{"Read", "ReadRequest", "InspectReadRequest", "InspectReadResponse"},
	}
	if got := svc.Methods().Len(); got != len(tests) {
		t.Errorf("Inspector has %d methods, want %d", got, len(tests))
	}
	for _, tt := range tests {
		m := svc.Methods().ByName(tt.method)
		if m == nil {
			t.Errorf("Inspector.%s: missing", tt.method)
			continue
		}
		if got, want := m.Input().FullName(), "bbraft.guest.v1."+protoreflect.FullName(tt.in); got != want {
			t.Errorf("Inspector.%s input %s, want %s", tt.method, got, want)
		}
		if got, want := m.Output().FullName(), "bbraft.node.v1."+protoreflect.FullName(tt.out); got != want {
			t.Errorf("Inspector.%s output %s, want %s", tt.method, got, want)
		}
		if m.IsStreamingClient() || !m.IsStreamingServer() {
			t.Errorf("Inspector.%s streaming client=%v server=%v, want a server stream", tt.method, m.IsStreamingClient(), m.IsStreamingServer())
		}
		want := slices.DeleteFunc(sigs(node.ByName(tt.nodeIn)), func(s string) bool { return s == "inspector_id:string" })
		if got := sigs(guest.ByName(tt.in)); !slices.Equal(got, want) {
			t.Errorf("%s fields %v, want nodev1 %s minus inspector_id %v", tt.in, got, tt.nodeIn, want)
		}
	}
}

// TestNoSandboxRouting guards the contract rule that no guest message carries
// sandbox routing fields.
func TestNoSandboxRouting(t *testing.T) {
	msgs := guestv1.File_bbraft_guest_v1_guest_proto.Messages()
	for i := range msgs.Len() {
		m := msgs.Get(i)
		if f := m.Fields().ByName("sandbox_id"); f != nil {
			t.Errorf("%s has sandbox_id field %d", m.FullName(), f.Number())
		}
	}
}

// TestGetProcessRequestOffsetsAreOptional: the tail/offset window split needs
// explicit presence, not zero-means-unset.
func TestGetProcessRequestOffsetsAreOptional(t *testing.T) {
	m := guestv1.File_bbraft_guest_v1_guest_proto.Messages().ByName("GetProcessRequest")
	for _, name := range []protoreflect.Name{"stdout_offset", "stderr_offset"} {
		if f := m.Fields().ByName(name); f == nil || !f.HasPresence() {
			t.Errorf("GetProcessRequest.%s: presence=%v, want explicit optional", name, f != nil && f.HasPresence())
		}
	}
}

// TestAddSSHKeyResponseShape: the guest returns only what it knows; the node
// adds host and port. The bool says that the asked refusal of forwarding holds.
func TestAddSSHKeyResponseShape(t *testing.T) {
	m := guestv1.File_bbraft_guest_v1_guest_proto.Messages().ByName("AddSSHKeyResponse")
	if got, want := sigs(m), []string{"user:string", "host_key:string", "port_forwarding_denied:bool"}; !slices.Equal(got, want) {
		t.Errorf("AddSSHKeyResponse fields %v, want %v", got, want)
	}
}

// TestPingResponseShape: Phase 3 adds the health probe port to Ping, Phase 4
// the environment revision, Phase 6 the desktop views capability.
func TestPingResponseShape(t *testing.T) {
	m := guestv1.File_bbraft_guest_v1_guest_proto.Messages().ByName("PingResponse")
	if got, want := sigs(m), []string{"version:string", "health_port:uint32", "environment_revision:uint64", "desktop_views:bool"}; !slices.Equal(got, want) {
		t.Errorf("PingResponse fields %v, want %v", got, want)
	}
}

// messageByPath resolves "Name" or "Name.Nested" against a file's messages.
func messageByPath(msgs protoreflect.MessageDescriptors, path string) protoreflect.MessageDescriptor {
	name, rest, _ := strings.Cut(path, ".")
	m := msgs.ByName(protoreflect.Name(name))
	if m == nil || rest == "" {
		return m
	}
	return messageByPath(m.Messages(), rest)
}

// sigs returns one signature per field, skipping sandbox_id, so a guest
// message can be diffed against its nodev1 parent.
func sigs(md protoreflect.MessageDescriptor) []string {
	fs := md.Fields()
	out := make([]string, 0, fs.Len())
	for i := range fs.Len() {
		f := fs.Get(i)
		if f.Name() == "sandbox_id" {
			continue
		}
		out = append(out, sig(f))
	}
	return out
}

func sig(f protoreflect.FieldDescriptor) string {
	s := string(f.Name()) + ":"
	switch {
	case f.IsMap():
		s += "map<" + f.MapKey().Kind().String() + "," + f.MapValue().Kind().String() + ">"
	case f.IsList():
		s += "repeated " + f.Kind().String()
	case f.Kind() == protoreflect.MessageKind || f.Kind() == protoreflect.GroupKind:
		s += "message " + string(f.Message().Name())
	default:
		s += f.Kind().String()
	}
	if f.HasPresence() {
		s += ",explicit"
	}
	if o := f.ContainingOneof(); o != nil {
		s += ",oneof:" + string(o.Name())
	}
	return s
}
