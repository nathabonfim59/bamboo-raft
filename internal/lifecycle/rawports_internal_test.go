package lifecycle

// Unit tests of the re-publish step over an in-memory store and a fake node;
// they need no PostgreSQL. rawports_integration_test.go drives it through the
// real jobs.

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const rawPortUnitSandbox = "bx_23456789"

// rawPortUnitStore implements only what re-publishing uses.
type rawPortUnitStore struct {
	Store // nil: any other call panics

	sandbox   db.Sandbox
	ports     []db.RawPort
	suspended bool // the sandbox's account
	// setErr is returned by SetRawPortPublished instead of recording.
	setErr   error
	recorded []db.RawPortPublication
	cleared  []int
}

func (s *rawPortUnitStore) SandboxAny(context.Context, uuid.UUID, string) (db.Sandbox, error) {
	return s.sandbox, nil
}

func (s *rawPortUnitStore) RawPorts(context.Context, uuid.UUID, string) ([]db.RawPort, error) {
	return slices.Clone(s.ports), nil
}

func (s *rawPortUnitStore) AccountSuspended(context.Context, uuid.UUID) (bool, error) {
	return s.suspended, nil
}

func (s *rawPortUnitStore) SetRawPortPublished(_ context.Context, p db.RawPortPublication) (db.RawPort, error) {
	if s.setErr != nil {
		return db.RawPort{}, s.setErr
	}
	s.recorded = append(s.recorded, p)
	return db.RawPort{}, nil
}

func (s *rawPortUnitStore) ClearRawPortPublished(_ context.Context, _ uuid.UUID, _, _ string, _ int64, guestPort int, _ string) error {
	s.cleared = append(s.cleared, guestPort)
	return nil
}

// rawPortUnitNode is a node client over a fake node. A guest port in fail
// answers that error.
type rawPortUnitNode struct {
	NodeClient // the other methods are not used
	fake       *nodefake.Node

	fail        map[uint32]error
	publishes   []uint32
	unpublishes []uint32
}

func (n *rawPortUnitNode) PublishPort(ctx context.Context, req *nodev1.PublishPortRequest, _ ...grpc.CallOption) (*nodev1.PublishedPort, error) {
	n.publishes = append(n.publishes, req.GetGuestPort())
	if err := n.fail[req.GetGuestPort()]; err != nil {
		return nil, err
	}
	return n.fake.PublishPort(ctx, req)
}

func (n *rawPortUnitNode) UnpublishPort(ctx context.Context, req *nodev1.UnpublishPortRequest, _ ...grpc.CallOption) (*nodev1.UnpublishPortResponse, error) {
	n.unpublishes = append(n.unpublishes, req.GetGuestPort())
	return n.fake.UnpublishPort(ctx, req)
}

type rawPortUnitEnv struct {
	store  *rawPortUnitStore
	node   *rawPortUnitNode
	worker *Worker
	dials  int
}

func newRawPortUnitEnv(t *testing.T) *rawPortUnitEnv {
	t.Helper()
	fake := nodefake.New("node-a", t.TempDir())
	if _, err := fake.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: rawPortUnitSandbox,
		Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatalf("create fake VM: %v", err)
	}
	t.Cleanup(func() {
		_, _ = fake.DeleteVM(context.WithoutCancel(t.Context()), &nodev1.DeleteVMRequest{SandboxId: rawPortUnitSandbox})
	})
	e := &rawPortUnitEnv{
		store: &rawPortUnitStore{
			sandbox: db.Sandbox{
				ID: rawPortUnitSandbox, OwnerID: uuid.NewV7(), State: db.StateReady,
				NodeID: new("node-a"), LifecycleGeneration: 3,
			},
			ports: []db.RawPort{
				{GuestPort: 53, Protocol: db.ProtocolUDP},
				{GuestPort: 5432, Protocol: db.ProtocolTCP},
			},
		},
		node: &rawPortUnitNode{fake: fake, fail: map[uint32]error{}},
	}
	e.worker = &Worker{
		store: e.store,
		log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		dial: func(string) (NodeClient, io.Closer, error) {
			e.dials++
			return e.node, io.NopCloser(nil), nil
		},
	}
	return e
}

func (e *rawPortUnitEnv) run(t *testing.T) {
	t.Helper()
	e.worker.republishRawPorts(t.Context(), e.store.sandbox.OwnerID, rawPortUnitSandbox)
}

func TestRepublishRawPortsRecordsEveryPort(t *testing.T) {
	e := newRawPortUnitEnv(t)
	e.run(t)

	if !slices.Equal(e.node.publishes, []uint32{53, 5432}) {
		t.Fatalf("publish calls: %v", e.node.publishes)
	}
	if len(e.store.recorded) != 2 {
		t.Fatalf("recorded: %+v", e.store.recorded)
	}
	for _, p := range e.store.recorded {
		if p.NodeID != "node-a" || p.Generation != 3 || p.Host != nodefake.IngressHost || p.HostPort == 0 {
			t.Errorf("recorded without the boot fence or address: %+v", p)
		}
	}
	vm, err := e.node.fake.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: rawPortUnitSandbox})
	if err != nil {
		t.Fatal(err)
	}
	published := vm.GetPublishedPorts()
	if len(published) != 2 || published[0].GetProtocol() != nodev1.Protocol_PROTOCOL_TCP ||
		published[1].GetProtocol() != nodev1.Protocol_PROTOCOL_UDP {
		t.Fatalf("node publications: %v", published)
	}
}

// One port that cannot be published does not stop the others, and loses an
// address left over from before.
func TestRepublishRawPortsContinuesPastAFailure(t *testing.T) {
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable, codes.Unimplemented} {
		t.Run(code.String(), func(t *testing.T) {
			e := newRawPortUnitEnv(t)
			e.store.ports[0].Host, e.store.ports[0].HostPort = new("203.0.113.10"), new(40000)
			e.node.fail[53] = status.Error(code, "node text")
			e.run(t)

			if len(e.store.recorded) != 1 || e.store.recorded[0].GuestPort != 5432 {
				t.Errorf("recorded: %+v", e.store.recorded)
			}
			if !slices.Equal(e.store.cleared, []int{53}) {
				t.Errorf("cleared: %v", e.store.cleared)
			}
		})
	}
}

// The ports of a suspended account are taken back after a boot, not published.
func TestRepublishRawPortsOfSuspendedAccount(t *testing.T) {
	e := newRawPortUnitEnv(t)
	e.store.suspended = true
	e.store.ports[0].Host, e.store.ports[0].HostPort = new("203.0.113.10"), new(40000)
	e.run(t)
	if len(e.node.publishes) != 0 {
		t.Errorf("published for a suspended account: %v", e.node.publishes)
	}
	if !slices.Equal(e.node.unpublishes, []uint32{53, 5432}) || !slices.Equal(e.store.cleared, []int{53}) {
		t.Errorf("taken back %v, cleared %v, want both ports and the recorded address", e.node.unpublishes, e.store.cleared)
	}
}

func TestRepublishRawPortsStopsWhenTheBootEnded(t *testing.T) {
	e := newRawPortUnitEnv(t)
	e.store.setErr = db.ErrRawPortStale
	e.run(t)
	if len(e.node.publishes) != 1 {
		t.Errorf("publish calls after a stale write: %v", e.node.publishes)
	}
}

func TestRepublishRawPortsTakesBackAClosedPort(t *testing.T) {
	e := newRawPortUnitEnv(t)
	e.store.setErr = db.ErrRawPortNotFound
	e.run(t)
	if !slices.Equal(e.node.unpublishes, []uint32{53, 5432}) {
		t.Errorf("unpublish calls: %v", e.node.unpublishes)
	}
}

func TestRepublishRawPortsSkipsWithoutWork(t *testing.T) {
	tests := map[string]func(*rawPortUnitStore){
		"no ports":    func(s *rawPortUnitStore) { s.ports = nil },
		"not running": func(s *rawPortUnitStore) { s.sandbox.State = db.StateArchiving },
		"no node":     func(s *rawPortUnitStore) { s.sandbox.NodeID = nil },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			e := newRawPortUnitEnv(t)
			change(e.store)
			e.run(t)
			if e.dials != 0 {
				t.Errorf("dials = %d, want 0", e.dials)
			}
		})
	}
}
