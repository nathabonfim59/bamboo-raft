package node

import (
	"context"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	nodenet "github.com/nathabonfim59/bamboo-raft/internal/node/net"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The scripted network fakes of the other tests have no raw port pool.

func (f *fakeNetwork) RawIngress() (netip.Addr, bool) { return netip.Addr{}, false }

func (f *fakeNetwork) Publish(context.Context, string, uint16, string) (nodenet.Publication, error) {
	return nodenet.Publication{}, nodenet.ErrRawPortsDisabled
}

func (f *fakeNetwork) Unpublish(context.Context, string, uint16, string) error {
	return nodenet.ErrRawPortsDisabled
}

func (n *sshTestNetwork) RawIngress() (netip.Addr, bool) { return netip.Addr{}, false }

func (n *sshTestNetwork) Publish(context.Context, string, uint16, string) (nodenet.Publication, error) {
	return nodenet.Publication{}, nodenet.ErrRawPortsDisabled
}

func (n *sshTestNetwork) Unpublish(context.Context, string, uint16, string) error {
	return nodenet.ErrRawPortsDisabled
}

// rawPortHost is a fake host under a real nodenet.Manager: it emulates the
// links the manager inspects and keeps the ruleset nft installed last.
type rawPortHost struct {
	mu    sync.Mutex
	links map[string]string // name -> alias
	kinds map[string]string // name -> kind
	rules string
	// holdNft, when set, runs once before the next ruleset is installed.
	holdNft func()
}

func (h *rawPortHost) Run(ctx context.Context, name string, args []string, stdin []byte) error {
	if name == "nft" {
		h.mu.Lock()
		hold := h.holdNft
		h.holdNft = nil
		h.mu.Unlock()
		if hold != nil {
			hold()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case name == "nft":
		h.rules = string(stdin)
	case len(args) == 5 && args[0] == "link" && args[1] == "add":
		h.kinds[args[2]] = args[4]
	case len(args) == 4 && args[0] == "link" && args[1] == "del":
		delete(h.kinds, args[3])
		delete(h.links, args[3])
	case len(args) == 6 && args[0] == "link" && args[1] == "set" && args[4] == "alias":
		h.links[args[3]] = args[5]
	}
	return nil
}

func (h *rawPortHost) Output(_ context.Context, name string, args []string) ([]byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	link := func(dev string) string {
		return fmt.Sprintf(`{"ifname":%q,"ifalias":%q,"linkinfo":{"info_kind":%q}}`, dev, h.links[dev], h.kinds[dev])
	}
	switch command := strings.Join(args, " "); {
	case command == "-j -4 addr show":
		return []byte("[]"), nil
	case command == "-j -d link show":
		var out []string
		for _, dev := range slices.Sorted(maps.Keys(h.kinds)) {
			out = append(out, link(dev))
		}
		return []byte("[" + strings.Join(out, ",") + "]"), nil
	case strings.HasPrefix(command, "-j -d link show dev "):
		dev := args[len(args)-1]
		if _, ok := h.kinds[dev]; !ok {
			return nil, &nodenet.CommandError{Name: name, Args: args, ExitCode: 1, Stderr: "Device does not exist."}
		}
		return []byte("[" + link(dev) + "]"), nil
	default:
		return nil, fmt.Errorf("raw port host: unexpected command %s %s", name, command)
	}
}

func (h *rawPortHost) OpenTap(_ context.Context, name string) (*os.File, error) {
	h.mu.Lock()
	h.kinds[name] = "tun"
	h.mu.Unlock()
	return os.Open(os.DevNull)
}

func (h *rawPortHost) PersistTap(context.Context, *os.File) error { return nil }

func (h *rawPortHost) OpenVhostNet(context.Context) (*os.File, error) { return os.Open(os.DevNull) }

// rawForwards returns the installed DNAT rules that are not SSH ingress.
func (h *rawPortHost) rawForwards() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for line := range strings.SplitSeq(h.rules, "\n") {
		if strings.Contains(line, "dnat ip to") && !strings.HasSuffix(line, ":22") {
			out = append(out, strings.TrimSpace(line))
		}
	}
	return out
}

// rawPortNetwork is the real network manager with one-shot holds that stage
// races.
type rawPortNetwork struct {
	*nodenet.Manager

	mu sync.Mutex
	// holdPublish runs before the next Publish reaches the manager, and
	// holdAllocations after the next Allocations has read its answer.
	holdPublish     func()
	holdAllocations func()
}

func (n *rawPortNetwork) take(hold *func()) func() {
	n.mu.Lock()
	defer n.mu.Unlock()
	f := *hold
	*hold = nil
	return f
}

func (n *rawPortNetwork) Publish(ctx context.Context, id string, port uint16, protocol string) (nodenet.Publication, error) {
	if hold := n.take(&n.holdPublish); hold != nil {
		hold()
	}
	return n.Manager.Publish(ctx, id, port, protocol)
}

func (n *rawPortNetwork) Allocations() []nodenet.Allocation {
	out := n.Manager.Allocations()
	if hold := n.take(&n.holdAllocations); hold != nil {
		hold()
	}
	return out
}

// rawPortGate returns a hold that reports when it is reached and blocks until
// released.
func rawPortGate(t *testing.T) (hold func(), reached <-chan struct{}, release func()) {
	t.Helper()
	in, out := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(out) })
	t.Cleanup(release)
	return func() { close(in); <-out }, in, release
}

func rawPortAwait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatal("the hold was never reached")
	}
}

type rawPortEnv struct {
	t    *testing.T
	h    *harness
	net  *rawPortNetwork
	host *rawPortHost
}

// rawPortSetup builds a node in tap mode on a real network manager with the
// given raw pool.
func rawPortSetup(t *testing.T, rawPorts nodenet.PortRange, opts harnessOptions) *rawPortEnv {
	t.Helper()
	host := &rawPortHost{links: map[string]string{}, kinds: map[string]string{}}
	manager, err := nodenet.New(nodenet.Config{
		Bridge:      "bbraft0",
		Prefix:      netip.MustParsePrefix("10.42.0.0/24"),
		Gateway:     netip.MustParseAddr("10.42.0.1"),
		Resolvers:   []netip.Addr{netip.MustParseAddr("1.1.1.1")},
		IngressAddr: netip.MustParseAddr("203.0.113.10"),
		SSHPorts:    nodenet.PortRange{Min: 30000, Max: 30009},
		RawPorts:    rawPorts,
		StateDir:    t.TempDir(),
	}, nodenet.Deps{Runner: host, Taps: host})
	if err != nil {
		t.Fatalf("nodenet.New: %v", err)
	}
	// Registered before the harness, so it runs after the node's shutdown.
	t.Cleanup(func() {
		if err := manager.Close(); err != nil {
			t.Errorf("close network: %v", err)
		}
	})
	network := &rawPortNetwork{Manager: manager}
	opts.network = network
	return &rawPortEnv{t: t, h: newHarness(t, opts), net: network, host: host}
}

var rawPortPool = nodenet.PortRange{Min: 40000, Max: 40009}

func (e *rawPortEnv) create() string {
	e.t.Helper()
	id := ids.Sandbox()
	e.h.create(id, nil)
	return id
}

func (e *rawPortEnv) publish(id string, port uint32, protocol nodev1.Protocol) (*nodev1.PublishedPort, error) {
	return e.h.mg.PublishPort(e.t.Context(), &nodev1.PublishPortRequest{SandboxId: id, GuestPort: port, Protocol: protocol})
}

func (e *rawPortEnv) mustPublish(id string, port uint32, protocol nodev1.Protocol) *nodev1.PublishedPort {
	e.t.Helper()
	p, err := e.publish(id, port, protocol)
	if err != nil {
		e.t.Fatalf("PublishPort(%d/%s): %v", port, protocol, err)
	}
	return p
}

func (e *rawPortEnv) unpublish(id string, port uint32, protocol nodev1.Protocol) error {
	_, err := e.h.mg.UnpublishPort(e.t.Context(), &nodev1.UnpublishPortRequest{SandboxId: id, GuestPort: port, Protocol: protocol})
	return err
}

func (e *rawPortEnv) stop(id string) {
	e.t.Helper()
	vm, err := e.h.mg.StopVM(e.t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1})
	if err != nil {
		e.t.Fatalf("StopVM: %v", err)
	}
	if len(vm.GetPublishedPorts()) != 0 {
		e.t.Errorf("StopVM returned published_ports %v", rawPortStrings(vm.GetPublishedPorts()))
	}
}

func (e *rawPortEnv) start(id string) {
	e.t.Helper()
	if _, err := e.h.mg.StartVM(e.t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		e.t.Fatalf("StartVM: %v", err)
	}
}

// want asserts the VM's published_ports through GetVM and ListVMs, and that
// the node forwards exactly that many raw ports.
func (e *rawPortEnv) want(id string, ports ...string) {
	e.t.Helper()
	vm, err := e.h.mg.GetVM(e.t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		e.t.Fatalf("GetVM: %v", err)
	}
	if got := rawPortStrings(vm.GetPublishedPorts()); !slices.Equal(got, ports) {
		e.t.Errorf("GetVM published_ports = %v, want %v", got, ports)
	}
	list, err := e.h.mg.ListVMs(e.t.Context(), &nodev1.ListVMsRequest{})
	if err != nil {
		e.t.Fatalf("ListVMs: %v", err)
	}
	for _, listed := range list.GetVms() {
		if listed.GetSandboxId() == id {
			if got := rawPortStrings(listed.GetPublishedPorts()); !slices.Equal(got, ports) {
				e.t.Errorf("ListVMs published_ports = %v, want %v", got, ports)
			}
		}
	}
	if got := e.host.rawForwards(); len(got) != len(ports) {
		e.t.Errorf("forwarding rules = %q, want %d", got, len(ports))
	}
}

func rawPortStrings(ports []*nodev1.PublishedPort) []string {
	var out []string
	for _, p := range ports {
		out = append(out, rawPortString(p))
	}
	return out
}

func rawPortString(p *nodev1.PublishedPort) string {
	return fmt.Sprintf("%s %d %s:%d", p.GetProtocol(), p.GetGuestPort(), p.GetHost(), p.GetPort())
}

const (
	rawTCP = nodev1.Protocol_PROTOCOL_TCP
	rawUDP = nodev1.Protocol_PROTOCOL_UDP
)

func TestRawPortsPublishAndUnpublish(t *testing.T) {
	e := rawPortSetup(t, rawPortPool, harnessOptions{})
	info, err := e.h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || !info.GetRawPorts() {
		t.Fatalf("Info.raw_ports = %v, %v; want true", info.GetRawPorts(), err)
	}
	id := e.create()
	e.want(id)

	udp := e.mustPublish(id, 8080, rawUDP)
	tcp := e.mustPublish(id, 8080, rawTCP)
	if again := e.mustPublish(id, 8080, rawTCP); rawPortString(again) != rawPortString(tcp) {
		t.Errorf("publishing again = %s, want %s", rawPortString(again), rawPortString(tcp))
	}
	low := e.mustPublish(id, 80, rawTCP)
	for got, want := range map[*nodev1.PublishedPort]string{
		udp: "PROTOCOL_UDP 8080 203.0.113.10:40000",
		tcp: "PROTOCOL_TCP 8080 203.0.113.10:40001",
		low: "PROTOCOL_TCP 80 203.0.113.10:40002",
	} {
		if rawPortString(got) != want {
			t.Errorf("PublishPort = %s, want %s", rawPortString(got), want)
		}
	}
	// Protocol first, then guest port, whatever the publication order.
	e.want(id, rawPortString(low), rawPortString(tcp), rawPortString(udp))

	for range 2 {
		if err := e.unpublish(id, 8080, rawTCP); err != nil {
			t.Fatalf("UnpublishPort: %v", err)
		}
	}
	e.want(id, rawPortString(low), rawPortString(udp))
}

func TestRawPortsCodes(t *testing.T) {
	// A pool of one port, so the second publication finds it empty.
	e := rawPortSetup(t, nodenet.PortRange{Min: 40000, Max: 40000}, harnessOptions{})
	id := e.create()
	stopped := e.create()
	e.stop(stopped)

	for _, tc := range []struct {
		name     string
		id       string
		port     uint32
		protocol nodev1.Protocol
		want     codes.Code
	}{
		{"port zero", id, 0, rawTCP, codes.InvalidArgument},
		{"port above 65535", id, 65536, rawTCP, codes.InvalidArgument},
		{"port that truncates to a valid one", id, 65536 + 80, rawUDP, codes.InvalidArgument},
		{"protocol unspecified", id, 80, nodev1.Protocol_PROTOCOL_UNSPECIFIED, codes.InvalidArgument},
		{"unknown protocol", id, 80, nodev1.Protocol(7), codes.InvalidArgument},
		{"unknown sandbox", ids.Sandbox(), 80, rawTCP, codes.NotFound},
		{"malformed sandbox id", "nope", 80, rawTCP, codes.NotFound},
		{"stopped sandbox", stopped, 80, rawTCP, codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := e.publish(tc.id, tc.port, tc.protocol); status.Code(err) != tc.want {
				t.Errorf("PublishPort = %v, want %s", err, tc.want)
			}
			if err := e.unpublish(tc.id, tc.port, tc.protocol); status.Code(err) != tc.want {
				t.Errorf("UnpublishPort = %v, want %s", err, tc.want)
			}
		})
	}
	e.want(id)

	first := e.mustPublish(id, 80, rawTCP)
	if _, err := e.publish(id, 80, rawUDP); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("PublishPort on an empty pool = %v, want RESOURCE_EXHAUSTED", err)
	}
	e.mustPublish(id, 80, rawTCP) // a published port needs no new one
	e.want(id, rawPortString(first))
}

func TestRawPortsUnimplemented(t *testing.T) {
	for name, build := range map[string]func(t *testing.T) *harness{
		"user-mode networking": func(t *testing.T) *harness {
			return newHarness(t, harnessOptions{})
		},
		"tap networking without a raw pool": func(t *testing.T) *harness {
			return rawPortSetup(t, nodenet.PortRange{}, harnessOptions{}).h
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := build(t)
			info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
			if err != nil || info.GetRawPorts() {
				t.Fatalf("Info.raw_ports = %v, %v; want false", info.GetRawPorts(), err)
			}
			id := ids.Sandbox()
			h.create(id, nil)
			_, err = h.mg.PublishPort(t.Context(), &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 80, Protocol: rawTCP})
			if status.Code(err) != codes.Unimplemented {
				t.Errorf("PublishPort = %v, want UNIMPLEMENTED", err)
			}
			_, err = h.mg.UnpublishPort(t.Context(), &nodev1.UnpublishPortRequest{SandboxId: id, GuestPort: 80, Protocol: rawTCP})
			if status.Code(err) != codes.Unimplemented {
				t.Errorf("UnpublishPort = %v, want UNIMPLEMENTED", err)
			}
		})
	}
}

func TestRawPortsKeptByResetEndedByStop(t *testing.T) {
	srv := startFakeQMP(t, "guest")
	launcher := &fakeLauncher{}
	launcher.wrapProcess = func(p VMProcess) VMProcess {
		client, err := qmp.Dial(t.Context(), srv.path, quietLog())
		if err != nil {
			t.Errorf("qmp dial: %v", err)
			return p
		}
		return &qmpFakeProcess{fakeProcess: p.(*fakeProcess), client: client}
	}
	e := rawPortSetup(t, rawPortPool, harnessOptions{launcher: launcher})
	id := e.create()
	p := e.mustPublish(id, 9000, rawTCP)

	vm, err := e.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("ResetVM: %v", err)
	}
	if got := rawPortStrings(vm.GetPublishedPorts()); !slices.Equal(got, []string{rawPortString(p)}) {
		t.Errorf("ResetVM published_ports = %v, want [%s]", got, rawPortString(p))
	}
	e.want(id, rawPortString(p))

	e.stop(id)
	e.want(id)
	e.start(id)
	e.want(id)
}

// TestRawPortsPublishRacingStop runs publications against a stop with no
// staging: however they interleave, the STOPPED VM lists nothing and the node
// forwards nothing.
func TestRawPortsPublishRacingStop(t *testing.T) {
	e := rawPortSetup(t, rawPortPool, harnessOptions{})
	id := e.create()

	var wg sync.WaitGroup
	for i := range 6 {
		wg.Go(func() {
			_, err := e.publish(id, uint32(8000+i), rawTCP)
			switch status.Code(err) {
			case codes.OK, codes.FailedPrecondition, codes.Unavailable:
			default:
				t.Errorf("PublishPort racing StopVM = %v", err)
			}
		})
		if i == 2 {
			wg.Go(func() { e.stop(id) })
		}
	}
	wg.Wait()

	e.want(id)
	if a, ok := e.net.Allocation(id); ok {
		t.Errorf("stopped VM still has an allocation: %+v", a)
	}
	e.start(id)
	e.want(id)
}

// TestRawPortsPublishRacingStopStaged forces the three interleavings that
// matter.
func TestRawPortsPublishRacingStopStaged(t *testing.T) {
	publishAsync := func(e *rawPortEnv, id string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := e.publish(id, 80, rawTCP)
			done <- err
		}()
		return done
	}

	t.Run("publish reaches the network after a stop and a start", func(t *testing.T) {
		e := rawPortSetup(t, rawPortPool, harnessOptions{})
		id := e.create()
		hold, reached, release := rawPortGate(t)
		e.net.holdPublish = hold
		done := publishAsync(e, id)
		rawPortAwait(t, reached)
		e.stop(id)
		e.start(id)
		release()
		if err := <-done; status.Code(err) != codes.Unavailable {
			t.Errorf("stale PublishPort = %v, want UNAVAILABLE", err)
		}
		// Nothing leaked into the new boot's allocation.
		e.want(id)
	})

	t.Run("record is updated after a stop and a start", func(t *testing.T) {
		e := rawPortSetup(t, rawPortPool, harnessOptions{})
		id := e.create()
		// The publication commits; its copy into the record is then held
		// holding the allocation as it was before the stop.
		hold, reached, release := rawPortGate(t)
		e.net.holdAllocations = hold
		done := publishAsync(e, id)
		rawPortAwait(t, reached)
		e.stop(id)
		e.start(id)
		release()
		if err := <-done; err != nil {
			t.Errorf("PublishPort that committed before the stop = %v", err)
		}
		e.want(id)
	})

	t.Run("stop while the rules are being installed", func(t *testing.T) {
		e := rawPortSetup(t, rawPortPool, harnessOptions{})
		id := e.create()
		hold, reached, release := rawPortGate(t)
		e.host.mu.Lock()
		e.host.holdNft = hold
		e.host.mu.Unlock()
		done := publishAsync(e, id)
		rawPortAwait(t, reached)
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			e.stop(id)
		}()
		// The stop cancels the session, then waits for the network.
		awaitCond(t, 10*time.Second, func() bool {
			_, err := e.h.mg.readySession(id)
			return err != nil
		}, "StopVM never left READY")
		release()
		if err := <-done; status.Code(err) != codes.Unavailable {
			t.Errorf("PublishPort interrupted by StopVM = %v, want UNAVAILABLE", err)
		}
		<-stopped
		e.want(id)
	})
}

// TestRawPortsListedAfterAdoption: a restarted node that adopts a running VM
// lists the publications its allocation holds.
func TestRawPortsListedAfterAdoption(t *testing.T) {
	const id = "bx_55555555"
	dataDir := networkShortDataDir(t)
	imageDir := t.TempDir()
	network := newFakeNetwork()
	alloc := network.seed(id)
	alloc.Published = []nodenet.Publication{{GuestPort: 80, Protocol: nodenet.ProtocolUDP, HostPort: 40000}}
	network.allocs[id] = alloc
	pinned, qmpPath, _ := spawnIdentityHelper(t, dataDir, imageDir, id, alloc, nil)
	cfg := directNetworkConfig(t, dataDir, imageDir, network, pingOnlyGuest{})
	cfg.findProcess = func(m storage.VMMeta) (*pinnedProc, error) {
		if m.SandboxID == id {
			return pinned, nil
		}
		return nil, nil
	}
	cfg.verifyProc = func(ctx context.Context, _ *pinnedProc, _ storage.VMMeta) (*qmp.Client, error) {
		return qmp.Dial(ctx, qmpPath, quietLog())
	}
	m, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := m.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	vm, err := m.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("adopted VM = %v, %v; want READY", vm, err)
	}
	want := []string{"PROTOCOL_UDP 80 192.0.2.10:40000"}
	if got := rawPortStrings(vm.GetPublishedPorts()); !slices.Equal(got, want) {
		t.Errorf("published_ports = %v, want %v", got, want)
	}
}
