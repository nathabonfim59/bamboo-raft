package lifecycle_test

// Boot failure visibility: the node's message reaches the log and the
// state.error event, bounded, while error_reason keeps its fixed code. These
// tests need Postgres and skip unless BBRAFT_TEST_DATABASE_URL is set
// (dbtest.Open).

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestTerminalBootFailureKeepsNodeDetail: a CreateVM failing with a node
// message logs it at Warn with the sandbox id, stores it (bounded, control
// characters stripped) as the state.error event's detail, and leaves
// error_reason at boot_failed.
func TestTerminalBootFailureKeepsNodeDetail(t *testing.T) {
	const short = "boot timed out after 2m0s (waiting for the guest)"
	tests := []struct {
		name    string
		message string
		want    string
	}{
		{name: "short", message: short, want: short},
		{
			name:    "long",
			message: "line one\nline two " + strings.Repeat("ü", 600),
			want:    "line one line two " + strings.Repeat("ü", (512-18)/2),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newLifecycleEnv(t)
			e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
			n := e.startNode(t, "node-a")
			n.setCreateHook(func(context.Context, *nodev1.CreateVMRequest) (*nodev1.VM, error) {
				return nil, status.Error(codes.DeadlineExceeded, tc.message)
			})
			own := e.owner(t)
			res := e.createSandbox(t, own, "node-a", 1)
			logs := &genLogBuffer{}
			w := e.worker(t, lifecycle.Options{Logger: slog.New(slog.NewTextHandler(logs, nil))})
			if !mustProcess(t, w) {
				t.Fatal("provision job was not claimed")
			}

			sbx := e.sandbox(t, own, res.Sandbox.ID)
			if sbx.State != db.StateError || sbx.ErrorReason != "boot_failed" {
				t.Fatalf("sandbox after failure: state=%s reason=%q", sbx.State, sbx.ErrorReason)
			}
			var detail *string
			if err := e.store.Pool().QueryRow(t.Context(),
				`SELECT data->>'detail' FROM sandbox_events WHERE sandbox_id = $1 AND type = 'state.error'`,
				res.Sandbox.ID).Scan(&detail); err != nil {
				t.Fatalf("state.error event: %v", err)
			}
			if detail == nil || *detail != tc.want {
				t.Fatalf("event detail = %v, want %q", detail, tc.want)
			}
			if len(*detail) > 512 || !utf8.ValidString(*detail) {
				t.Fatalf("event detail of %d bytes", len(*detail))
			}
			if logs.count(`level=WARN msg="sandbox boot failed"`) != 1 ||
				logs.count("sandbox_id="+res.Sandbox.ID) == 0 || logs.count("detail="+strconv.Quote(tc.want)) != 1 {
				t.Fatalf("no Warn line with the sandbox id and the detail:\n%s", logs.bootDetailText())
			}
			var lastError string
			if err := e.store.Pool().QueryRow(t.Context(),
				`SELECT last_error FROM jobs WHERE id = $1`, res.Job.ID).Scan(&lastError); err != nil {
				t.Fatal(err)
			}
			if lastError != "boot_failed" {
				t.Fatalf("job last_error = %q, want the fixed reason", lastError)
			}
		})
	}
}

// bootDetailText returns everything logged so far.
func (b *genLogBuffer) bootDetailText() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestTerminalResumeFailureKeepsNodeDetail: a StartVM failing for good logs
// the node's message at Warn with the sandbox id and keeps it, bounded and
// stripped of control characters, as the resume.failed event's detail;
// error_reason stays boot_failed.
func TestTerminalResumeFailureKeepsNodeDetail(t *testing.T) {
	tests := []struct {
		name    string
		code    codes.Code
		message string
		want    string
	}{
		{
			name:    "definitive refusal, long",
			code:    codes.InvalidArgument,
			message: "line one\nline two " + strings.Repeat("ü", 600),
			want:    "line one line two " + strings.Repeat("ü", (512-18)/2),
		},
		{
			name:    "failed vm",
			code:    codes.FailedPrecondition,
			message: "sandbox is FAILED; stop it first",
			want:    "sandbox is FAILED; stop it first",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newLifecycleEnv(t)
			e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
			n := e.startNode(t, "node-a")
			own := e.owner(t)
			res := e.createSandbox(t, own, "node-a", 3)
			w := provisionReady(t, e, own, res)
			stopThroughWorker(t, e, own, res, w)

			n.setStartHook(func(context.Context, *nodev1.StartVMRequest) (*nodev1.VM, error) {
				return nil, status.Error(tc.code, tc.message)
			})
			if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{
				Owner: own, SandboxID: res.Sandbox.ID,
			}); err != nil {
				t.Fatal(err)
			}
			logs := &genLogBuffer{}
			wl := e.worker(t, lifecycle.Options{Logger: slog.New(slog.NewTextHandler(logs, nil))})
			if !mustProcess(t, wl) {
				t.Fatal("resume job not claimed")
			}

			sbx := e.sandbox(t, own, res.Sandbox.ID)
			if sbx.State != db.StateArchived || sbx.ErrorReason != "boot_failed" {
				t.Fatalf("sandbox after failed resume: state=%s reason=%q", sbx.State, sbx.ErrorReason)
			}
			var detail *string
			if err := e.store.Pool().QueryRow(t.Context(),
				`SELECT data->>'detail' FROM sandbox_events WHERE sandbox_id = $1 AND type = 'resume.failed'`,
				res.Sandbox.ID).Scan(&detail); err != nil {
				t.Fatalf("resume.failed event: %v", err)
			}
			if detail == nil || *detail != tc.want {
				t.Fatalf("event detail = %v, want %q", detail, tc.want)
			}
			if len(*detail) > 512 || !utf8.ValidString(*detail) {
				t.Fatalf("event detail of %d bytes", len(*detail))
			}
			if logs.count(`level=WARN msg="sandbox start failed"`) != 1 ||
				logs.count("sandbox_id="+res.Sandbox.ID) == 0 || logs.count("detail="+strconv.Quote(tc.want)) != 1 {
				t.Fatalf("no Warn line with the sandbox id and the detail:\n%s", logs.bootDetailText())
			}
		})
	}
}
