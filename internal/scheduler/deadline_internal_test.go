package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// lateContext is a context whose deadline has passed but whose timer, on a
// busy machine, fires a moment later.
type lateContext struct {
	context.Context
	deadline time.Time
}

func (c lateContext) Deadline() (time.Time, bool) { return c.deadline, true }

func newLateContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	t.Cleanup(cancel)
	return lateContext{Context: ctx, deadline: time.Now()}
}

// lateAnswerNode is a node that ended the call at the deadline it was sent.
type lateAnswerNode struct{}

func (lateAnswerNode) Info(context.Context, *nodev1.InfoRequest, ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
}

// TestDeadlineAnsweredByTheNodeFirst: the node keeps the deadline too, and its
// answer can arrive before the scheduler's own context has ended. Every
// admission still reports the deadline, and a keyed duplicate still gets its
// replay.
func TestDeadlineAnsweredByTheNodeFirst(t *testing.T) {
	need := db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}
	restore := &db.SnapshotSource{NodeID: "node-a"}
	scheduler := func(t *testing.T, store Store) *Scheduler {
		t.Helper()
		s, err := New(Options{
			Store: store,
			Log:   slog.New(slog.DiscardHandler),
			Dial: func(string) (NodeClient, io.Closer, error) {
				return lateAnswerNode{}, io.NopCloser(nil), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	for name, admit := range map[string]func(*Scheduler, context.Context) error{
		"place": func(s *Scheduler, ctx context.Context) error {
			_, err := s.Place(ctx, PlaceRequest{Reserve: need})
			return err
		},
		"create from a saved disk": func(s *Scheduler, ctx context.Context) error {
			_, err := s.admitRestore(ctx, t.Context(), AdmitRequest{Restore: restore, MachineType: "default"}, false)
			return err
		},
		"batch from a saved disk": func(s *Scheduler, ctx context.Context) error {
			_, err := s.admitLegacyBatch(ctx, batchRequests(uuid.NewV7(), 2), *restore)
			return err
		},
		"resume": func(s *Scheduler, ctx context.Context) error {
			_, err := s.resumeSameNode(ctx, t.Context(), ResumeRequest{}, failFastArchived(), 0)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := scheduler(t, &roomStore{nodes: []db.Node{{ID: "node-a"}}})
			err := admit(s, newLateContext(t))
			if !errors.Is(err, ErrNoNode) || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("error = %v, want ErrNoNode joined with the deadline", err)
			}
		})
	}

	t.Run("keyed duplicate", func(t *testing.T) {
		// The store answers the second lookup, if its context lives.
		store := &cancelReplayStore{replays: 1, hit: db.CreateSandboxResult{
			Sandbox: db.Sandbox{ID: "bx_replayed"}, Replayed: true,
		}}
		ctx := newLateContext(t)
		lookup := &deadlineReplayStore{cancelReplayStore: store}
		res, err := scheduler(t, lookup).admitRestore(ctx, t.Context(), AdmitRequest{
			Restore: restore, MachineType: "default", IdempotencyKey: "key", RequestSHA256: []byte{1},
		}, false)
		if err != nil || !res.Replayed {
			t.Errorf("admit = %+v, %v; want the replay", res, err)
		}
	})
}

// deadlineReplayStore fails a lookup that has no time left, as a database does.
type deadlineReplayStore struct {
	*cancelReplayStore
}

func (s *deadlineReplayStore) ReplayCreateSandbox(ctx context.Context, owner uuid.UUID, key string, sum []byte) (db.CreateSandboxResult, bool, error) {
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return db.CreateSandboxResult{}, false, context.DeadlineExceeded
	}
	return s.cancelReplayStore.ReplayCreateSandbox(ctx, owner, key, sum)
}
