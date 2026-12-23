package node

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// snapshotWarnRecorder keeps every record of the node's logger.
type snapshotWarnRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (r *snapshotWarnRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *snapshotWarnRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec.Clone())
	return nil
}

func (r *snapshotWarnRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *snapshotWarnRecorder) WithGroup(string) slog.Handler      { return r }

// snapshotWarn is one "node: snapshot failed" record: its level and its
// attributes by key.
type snapshotWarn struct {
	level slog.Level
	attrs map[string]slog.Value
}

// warns returns the "node: snapshot failed" records so far.
func (r *snapshotWarnRecorder) warns() []snapshotWarn {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []snapshotWarn
	for _, rec := range r.records {
		if rec.Message != "node: snapshot failed" {
			continue
		}
		w := snapshotWarn{level: rec.Level, attrs: map[string]slog.Value{}}
		rec.Attrs(func(a slog.Attr) bool {
			w.attrs[a.Key] = a.Value
			return true
		})
		out = append(out, w)
	}
	return out
}

// check compares one WARN with what a failed call must log: every key, the
// error as the caller got it, and an elapsed of at least minElapsed.
func (w snapshotWarn) check(t *testing.T, want map[string]string, callErr error, minElapsed time.Duration) {
	t.Helper()
	if w.level != slog.LevelWarn {
		t.Errorf("level %s, want WARN", w.level)
	}
	for key, value := range want {
		if got, ok := w.attrs[key]; !ok || got.String() != value {
			t.Errorf("%s = %q (present %v), want %q", key, got.String(), ok, value)
		}
	}
	if got, ok := w.attrs["error"]; !ok || got.String() != callErr.Error() {
		t.Errorf("error = %q, want the caller's %q", got.String(), callErr.Error())
	}
	if got, ok := w.attrs["elapsed"]; !ok || got.Kind() != slog.KindDuration || got.Duration() < minElapsed {
		t.Errorf("elapsed = %v, want a duration of at least %v", got, minElapsed)
	}
	if len(w.attrs) != len(want)+2 {
		t.Errorf("keys %v, want exactly those of %v, error and elapsed", w.attrs, want)
	}
}

// snapshotWarnGuest answers the first Freeze and none after it before the
// call's deadline: the guest of the jailed run whose lease check hung.
type snapshotWarnGuest struct {
	guestv1.GuestServer
	freezes atomic.Int32
}

func (g *snapshotWarnGuest) Freeze(ctx context.Context, req *guestv1.FreezeRequest) (*guestv1.FreezeResponse, error) {
	if g.freezes.Add(1) > 1 {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return g.GuestServer.Freeze(ctx, req)
}

// TestSaveSnapshotFailureLogsOneWarn: a SaveSnapshot whose lease check after
// the copy gets no answer logs one WARN naming the step, with the error the
// caller gets; refused requests log none.
func TestSaveSnapshotFailureLogsOneWarn(t *testing.T) {
	const cleanup = 300 * time.Millisecond
	logs := &snapshotWarnRecorder{}
	h := newHarness(t, harnessOptions{
		wrapGuest: func(base guestv1.GuestServer) guestv1.GuestServer { return &snapshotWarnGuest{GuestServer: base} },
		configure: func(cfg *Config) {
			cfg.SnapshotCleanupTimeout = cleanup
			cfg.Log = slog.New(logs)
		},
	})
	id := h.create("bx_33333333", snapshotResources(1)).GetSandboxId()
	for _, refused := range []struct {
		sandbox, snapshot string
		want              codes.Code
	}{
		{id, "", codes.InvalidArgument},
		{ids.Sandbox(), "warn-unknown", codes.NotFound},
	} {
		if err := saveSnapshot(t.Context(), h.mg, refused.sandbox, refused.snapshot); status.Code(err) != refused.want {
			t.Fatalf("SaveSnapshot(%s, %q) = %v, want %s", refused.sandbox, refused.snapshot, err, refused.want)
		}
	}
	if got := logs.warns(); len(got) != 0 {
		t.Fatalf("refused requests logged %d snapshot WARNs: %v", len(got), got)
	}

	err := saveSnapshot(t.Context(), h.mg, id, "warn-hang")
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("SaveSnapshot with a hung lease check = %v, want DEADLINE_EXCEEDED", err)
	}
	got := logs.warns()
	if len(got) != 1 {
		t.Fatalf("%d snapshot WARNs, want 1: %v", len(got), got)
	}
	got[0].check(t, map[string]string{"rpc": "SaveSnapshot", "sandbox": id, "snapshot": "warn-hang", "step": "verify-lease"}, err, cleanup)
}

// TestSnapshotVMFailureLogsOneWarn: a SnapshotVM whose upload fails logs one
// WARN naming the step and the manifest key, with the error the caller gets;
// refused requests log none.
func TestSnapshotVMFailureLogsOneWarn(t *testing.T) {
	logs := &snapshotWarnRecorder{}
	env := snapvmSetup(t, func(cfg *Config) { cfg.Log = slog.New(logs) })
	chain := uuid.NewV7().String()
	for _, refused := range []struct {
		req  *nodev1.SnapshotVMRequest
		want codes.Code
	}{
		{&nodev1.SnapshotVMRequest{SandboxId: env.id, ChainId: "not a chain"}, codes.InvalidArgument},
		{&nodev1.SnapshotVMRequest{SandboxId: ids.Sandbox(), ChainId: chain}, codes.NotFound},
	} {
		if _, err := env.h.mg.SnapshotVM(t.Context(), refused.req); status.Code(err) != refused.want {
			t.Fatalf("SnapshotVM(%v) = %v, want %s", refused.req, err, refused.want)
		}
	}
	if got := logs.warns(); len(got) != 0 {
		t.Fatalf("refused requests logged %d snapshot WARNs: %v", len(got), got)
	}

	env.h.mg.cfg.Store = &snapvmStore{Store: env.store, failAfter: 1}
	_, err := env.snapshot(t, 0, chain, nil)
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "injected store outage") {
		t.Fatalf("SnapshotVM with a store outage = %v, want UNAVAILABLE", err)
	}
	got := logs.warns()
	if len(got) != 1 {
		t.Fatalf("%d snapshot WARNs, want 1: %v", len(got), got)
	}
	got[0].check(t, map[string]string{"rpc": "SnapshotVM", "sandbox": env.id, "snapshot": snapformat.ManifestKey(chain, 0), "step": "upload"}, err, 0)
}
