package outjournal

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestReadCommandCodes: every code of the proto.
func TestReadCommandCodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("hello"))
		mustCreate(t, s, Spec{Command: "unstarted"})
		abandoned := mustCreate(t, s, Spec{Command: "abandoned"})
		abandoned.Abandon()
		out, errS := nodev1.OutputStream_OUTPUT_STREAM_STDOUT, nodev1.OutputStream_OUTPUT_STREAM_STDERR
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		tests := []struct {
			name string
			ctx  context.Context
			req  *nodev1.ReadCommandOutputRequest
			want codes.Code
		}{
			{"ok", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: out}, codes.OK},
			{"stderr", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: errS}, codes.OK},
			{"limit at the bound", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: out, Limit: MaxRead}, codes.OK},
			{"limit above", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: out, Limit: MaxRead + 1}, codes.InvalidArgument},
			{"stream unspecified", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1"}, codes.InvalidArgument},
			{"negative offset", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: out, Offset: -1}, codes.InvalidArgument},
			{"bad sandbox", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: "../x", CommandId: "c1", Stream: out}, codes.InvalidArgument},
			{"empty sandbox", t.Context(), &nodev1.ReadCommandOutputRequest{CommandId: "c1", Stream: out}, codes.InvalidArgument},
			{"bad command", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "a/b", Stream: out}, codes.InvalidArgument},
			{"empty command", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, Stream: out}, codes.InvalidArgument},
			{"unknown command", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "nope", Stream: out}, codes.NotFound},
			{"unknown sandbox", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbB, CommandId: "c1", Stream: out}, codes.NotFound},
			{"unstarted", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "unstarted", Stream: out}, codes.Unavailable},
			{"abandoned", t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "abandoned", Stream: out}, codes.NotFound},
			{"cancelled", cancelled, &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: out}, codes.Canceled},
		}
		for _, tt := range tests {
			_, err := s.ReadCommand(tt.ctx, tt.req)
			if got := status.Code(err); got != tt.want {
				t.Errorf("%s: %v, want %v", tt.name, err, tt.want)
			}
		}
		mustClose(t, s)
		if _, err := s.ReadCommand(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: out}); status.Code(err) == codes.OK {
			t.Errorf("read from a closed store succeeded")
		}
	})
}

// TestReadCommandData: unsynced bytes, limits, gaps, the end, done, and
// released bytes, over gRPC.
func TestReadCommandData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("0123456789"))
		read := func(offset int64, limit uint32) *nodev1.ReadCommandOutputResponse {
			t.Helper()
			r, err := env.cli.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{
				SandboxId: sbA, CommandId: "c1", Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT, Offset: offset, Limit: limit})
			if err != nil {
				t.Fatalf("read at %d: %v", offset, err)
			}
			return r
		}
		// Not yet synced, and the command still runs.
		if r := read(0, 0); string(r.Data) != "0123456789" || r.Offset != 0 || r.Size != 10 || r.Done {
			t.Fatalf("unsynced: %v", r)
		}
		if r := read(3, 4); string(r.Data) != "3456" || r.Offset != 3 || r.Size != 10 {
			t.Fatalf("limit: %v", r)
		}
		if r := read(10, 0); len(r.Data) != 0 || r.Offset != 10 || r.Size != 10 || r.Done {
			t.Fatalf("at the end: %v", r)
		}
		if r := read(99, 0); len(r.Data) != 0 || r.Offset != 10 || r.Size != 10 {
			t.Fatalf("past the end: %v", r)
		}
		j.Gap(Stdout, 30)
		j.Append(Stdout, []byte("tail"))
		// Data never spans a gap: it starts behind it.
		if r := read(5, 0); string(r.Data) != "56789" || r.Offset != 5 || r.Size != 34 || r.Done {
			t.Fatalf("before the gap: %v", r)
		}
		if r := read(10, 0); string(r.Data) != "tail" || r.Offset != 30 || r.Size != 34 {
			t.Fatalf("over the gap: %v", r)
		}
		j.Finish(exited)
		if r := read(30, 0); string(r.Data) != "tail" || !r.Done {
			t.Fatalf("done: %v", r)
		}
		if r := read(30, 2); string(r.Data) != "ta" || r.Done {
			t.Fatalf("not yet done: %v", r)
		}
		if r := read(34, 0); len(r.Data) != 0 || !r.Done {
			t.Fatalf("done at the end: %v", r)
		}
		// Many megabytes in one read: only the limit comes.
		big := pattern(5, 3<<20)
		j2 := mustCreate(t, s, Spec{Command: "big"})
		j2.Start(time.Now())
		j2.Append(Stdout, big)
		r, err := env.cli.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{
			SandboxId: sbA, CommandId: "big", Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT, Offset: 1000})
		if err != nil || len(r.Data) != MaxRead || !bytes.Equal(r.Data, big[1000:1000+MaxRead]) {
			t.Fatalf("1 MiB read: %v, %d bytes", err, len(r.GetData()))
		}
	})
}

// TestReadCommandReleased: bytes that were acknowledged and released answer
// NOT_FOUND.
func TestReadCommandReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.MaxBytes, opts.MaxSandboxBytes = 4<<20, 256<<10
		s := mustOpen(t, opts)
		t.Cleanup(func() { mustClose(t, s) })
		j := mustCreate(t, s, Spec{ProcessID: 1})
		log := pattern(1, 3<<20)
		var acked int64
		for off := 0; off < len(log); {
			n, _ := j.Offer(Stdout, log[off:])
			off += n
			acked = int64(off)
			synctest.Wait()
			j.Ack(acked, 0, false)
			settle()
		}
		j.Finish(exited)
		settle()
		_, err := s.ReadCommand(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: sbA, CommandId: "c1", Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("released bytes: %v", err)
		}
	})
}
