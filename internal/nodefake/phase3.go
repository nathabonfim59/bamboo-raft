package nodefake

// Phase 3: port streams, guest calls, raw ports, the desktop and health.
//
// A fake VM has no network of its own. Tests open "guest services" with
// ListenVM: each is a real TCP listener on the host's loopback, registered
// under (sandbox, guest port), and OpenPort connects to it. A listener made
// with localhost=true stands for a service bound to the guest's loopback:
// only OpenPort{localhost:true} reaches it. Guest calls are made with
// GuestCall, which plays the in-VM tool. Raw port publications come from
// IngressHost and a counter, and forward nothing. The desktop is a stub
// HTTP server on a guest-loopback port. Health is OK for every READY VM
// until SetHealth says otherwise.
//
// StopVM, ResetVM, DeleteVM and Fence end what a real VM's processes would
// lose: open port streams (UNAVAILABLE), the VM's listeners, the desktop,
// guest calls in flight (UNAVAILABLE) and the health record. StopVM,
// DeleteVM and Fence also end publications; ResetVM keeps them.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/desktopview"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Limits and fixed values of the Phase 3 contract (node.proto).
const (
	// MaxPortFrame bounds PortFrame.data.
	MaxPortFrame = 64 << 10
	// MaxGuestCallBody bounds GuestCall.body and GuestCallResult.body.
	MaxGuestCallBody = 1 << 20
	// MaxGuestCallsInFlight bounds a VM's guest calls waiting for a result.
	MaxGuestCallsInFlight = 8
	// MaxGuestCallsPerSecond bounds a VM's guest calls delivered per second.
	MaxGuestCallsPerSecond = 10
	// PortConnectTimeout bounds OpenPort's connect.
	PortConnectTimeout = 10 * time.Second
	// IngressHost is the address the fake's publications report.
	IngressHost = "203.0.113.10"
	// DesktopPort is the guest-loopback port of the fake desktop.
	DesktopPort = 6080
	// BrowserPort is the guest-loopback port of the fake browser view, distinct
	// from DesktopPort.
	BrowserPort = 6081
)

// phase3 is the fake's Phase 3 state, embedded in Node. Maps are guarded by
// Node.mu.
type phase3 struct {
	// MaxPortStreams is Info.max_port_streams_per_vm and the per-VM bound of
	// OpenPort. Set before use.
	MaxPortStreams uint32
	// RawPortBase and RawPortCount are the raw-port pool. Set before use.
	RawPortBase, RawPortCount uint32
	// GuestCallTimeout bounds each guest call. Set before use.
	GuestCallTimeout time.Duration
	// OldDesktopViews makes the fake behave as a node that predates
	// EnsureDesktopRequest.view: InfoResponse.desktop_views is false, view
	// and chrome_profile_dir are ignored and every request gets DesktopPort.
	// Set before use.
	OldDesktopViews bool

	listeners map[string]map[uint32]*vmListener   // sandbox → guest port
	streams   map[string]map[*portStream]struct{} // open OpenPort streams
	published map[string]map[pubKey]*nodev1.PublishedPort
	rawUsed   map[uint32]bool
	desktops  map[string]map[nodev1.DesktopView]*desktop // per VM and view
	health    map[string]*nodev1.Health                  // READY VMs with a SetHealth record

	callStreams []*callStream // open GuestCalls streams, oldest first
	nextCall    uint64
	vmCalls     map[string]*vmCalls
}

func newPhase3() phase3 {
	return phase3{
		MaxPortStreams:   128,
		RawPortBase:      40000,
		RawPortCount:     1000,
		GuestCallTimeout: 30 * time.Second,
		listeners:        map[string]map[uint32]*vmListener{},
		streams:          map[string]map[*portStream]struct{}{},
		published:        map[string]map[pubKey]*nodev1.PublishedPort{},
		rawUsed:          map[uint32]bool{},
		desktops:         map[string]map[nodev1.DesktopView]*desktop{},
		health:           map[string]*nodev1.Health{},
		vmCalls:          map[string]*vmCalls{},
	}
}

// readyLocked checks that id is a READY VM. Callers hold n.mu.
func (n *Node) readyLocked(id string) error {
	vm, ok := n.vms[id]
	if !ok {
		return status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY {
		return status.Errorf(codes.FailedPrecondition, "sandbox %s is %s", id, vm.State)
	}
	return nil
}

// endPhase3 ends what a VM loses when its processes end (see the file
// comment); unpublish also ends its publications. Call it after the VM
// left READY (or was removed), so nothing new can start meanwhile.
func (n *Node) endPhase3(id string, unpublish bool) {
	n.mu.Lock()
	var closers []func()
	for _, l := range n.listeners[id] {
		closers = append(closers, func() { l.inner.Close() })
	}
	delete(n.listeners, id)
	for ps := range n.streams[id] {
		ps.kill(status.Errorf(codes.Unavailable, "sandbox %s stopped", id))
	}
	delete(n.streams, id)
	for _, d := range n.desktops[id] {
		if d.srv != nil {
			closers = append(closers, func() { d.srv.Close() })
		}
	}
	delete(n.desktops, id)
	delete(n.health, id)
	for _, cs := range n.callStreams {
		for callID, p := range cs.pending {
			if p.sandbox == id {
				p.ch <- callOutcome{err: status.Errorf(codes.Unavailable, "sandbox %s stopped", id)}
				delete(cs.pending, callID)
			}
		}
	}
	if unpublish {
		for _, p := range n.published[id] {
			delete(n.rawUsed, p.Port)
		}
		delete(n.published, id)
	}
	n.mu.Unlock()
	for _, c := range closers {
		c()
	}
}

// phase3ViewLocked adds the Phase 3 fields to a copy of a VM. Callers hold
// n.mu.
func (n *Node) phase3ViewLocked(out *nodev1.VM) {
	if out.State != nodev1.VMState_VM_STATE_READY {
		out.Health = &nodev1.Health{State: nodev1.HealthState_HEALTH_STATE_UNKNOWN}
		out.PublishedPorts = nil
		return
	}
	now := time.Now().UnixMilli()
	if h := n.health[out.SandboxId]; h != nil {
		out.Health = &nodev1.Health{State: h.State, Reason: h.Reason, SinceUnixMs: h.SinceUnixMs, CheckedAtUnixMs: now}
	} else {
		out.Health = &nodev1.Health{State: nodev1.HealthState_HEALTH_STATE_OK, SinceUnixMs: out.StartedAtUnixMs, CheckedAtUnixMs: now}
	}
	pubs := slices.SortedFunc(maps.Values(n.published[out.SandboxId]), func(a, b *nodev1.PublishedPort) int {
		return cmp.Or(cmp.Compare(a.Protocol, b.Protocol), cmp.Compare(a.GuestPort, b.GuestPort))
	})
	out.PublishedPorts = nil
	for _, p := range pubs {
		out.PublishedPorts = append(out.PublishedPorts, &nodev1.PublishedPort{GuestPort: p.GuestPort, Protocol: p.Protocol, Host: p.Host, Port: p.Port})
	}
}

// --- Listeners and OpenPort --------------------------------------------------

// vmListener is a guest service: a host loopback listener registered under
// a VM's guest port.
type vmListener struct {
	inner     net.Listener
	n         *Node
	id        string
	port      uint32
	localhost bool
}

func (l *vmListener) Accept() (net.Conn, error) { return l.inner.Accept() }
func (l *vmListener) Addr() net.Addr            { return l.inner.Addr() }

// Close unregisters the guest port and closes the host listener.
func (l *vmListener) Close() error {
	l.n.mu.Lock()
	if l.n.listeners[l.id][l.port] == l {
		delete(l.n.listeners[l.id], l.port)
	}
	l.n.mu.Unlock()
	return l.inner.Close()
}

// ListenVM opens a guest service on port of a READY VM: OpenPort to that
// port connects to the returned listener. localhost=true stands for a
// service bound to the guest's loopback, reachable only with
// OpenPort{localhost:true}; localhost=false for one bound to every
// address, reachable both ways. The caller accepts and serves connections
// and closes the listener; StopVM, ResetVM and DeleteVM close it too. A
// port already in use is an error.
func (n *Node) ListenVM(sandboxID string, port uint32, localhost bool) (net.Listener, error) {
	if port == 0 || port > 65535 {
		return nil, fmt.Errorf("nodefake: listen %s:%d: bad port", sandboxID, port)
	}
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("nodefake: listen %s:%d: %w", sandboxID, port, err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.readyLocked(sandboxID); err != nil {
		inner.Close()
		return nil, fmt.Errorf("nodefake: listen %s:%d: %w", sandboxID, port, err)
	}
	if _, ok := n.listeners[sandboxID][port]; ok {
		inner.Close()
		return nil, fmt.Errorf("nodefake: listen %s:%d: address in use", sandboxID, port)
	}
	l := &vmListener{inner: inner, n: n, id: sandboxID, port: port, localhost: localhost}
	if n.listeners[sandboxID] == nil {
		n.listeners[sandboxID] = map[uint32]*vmListener{}
	}
	n.listeners[sandboxID][port] = l
	return l, nil
}

// portStream is one open OpenPort stream.
type portStream struct {
	cancel context.CancelCauseFunc
}

// kill ends the stream with err as its status.
func (ps *portStream) kill(err error) { ps.cancel(err) }

// closeWriter is a connection that can half-close.
type closeWriter interface{ CloseWrite() error }

// OpenPort implements nodev1.NodeServer (node.proto: OpenPort).
func (n *Node) OpenPort(stream grpc.BidiStreamingServer[nodev1.PortFrame, nodev1.PortFrame]) error {
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return status.Error(codes.InvalidArgument, "OpenPort: stream ended before open")
	}
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil {
		return status.Error(codes.InvalidArgument, "OpenPort: the first frame must be open")
	}
	id, port := open.GetSandboxId(), open.GetPort()

	ctx, cancel := context.WithCancelCause(stream.Context())
	defer cancel(nil)
	ps := &portStream{cancel: cancel}
	n.mu.Lock()
	if err := n.readyLocked(id); err != nil {
		n.mu.Unlock()
		return err
	}
	if port == 0 || port > 65535 {
		n.mu.Unlock()
		return status.Errorf(codes.InvalidArgument, "OpenPort: port %d out of 1..65535", port)
	}
	if uint32(len(n.streams[id])) >= n.MaxPortStreams {
		n.mu.Unlock()
		return status.Errorf(codes.ResourceExhausted, "OpenPort: sandbox %s has %d streams open", id, n.MaxPortStreams)
	}
	l := n.listeners[id][port]
	if n.streams[id] == nil {
		n.streams[id] = map[*portStream]struct{}{}
	}
	n.streams[id][ps] = struct{}{}
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		delete(n.streams[id], ps)
		n.mu.Unlock()
	}()

	if l == nil || (l.localhost && !open.GetLocalhost()) {
		return status.Errorf(codes.Unavailable, "OpenPort: %s port %d: connection refused", id, port)
	}
	dctx, dcancel := context.WithTimeout(ctx, PortConnectTimeout)
	conn, err := (&net.Dialer{}).DialContext(dctx, "tcp", l.inner.Addr().String())
	dcancel()
	if err != nil {
		switch {
		case context.Cause(ctx) != nil:
			return causeStatus(ctx)
		case errors.Is(err, context.DeadlineExceeded):
			return status.Errorf(codes.DeadlineExceeded, "OpenPort: %s port %d: connect timed out", id, port)
		}
		return status.Errorf(codes.Unavailable, "OpenPort: %s port %d: %v", id, port, err)
	}
	defer conn.Close()
	stopClose := context.AfterFunc(ctx, func() { conn.Close() })
	defer stopClose()

	if err := stream.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Opened{Opened: &nodev1.PortOpened{}}}); err != nil {
		return err
	}

	// Client → target. It stops at the client's half-close; errors end the
	// whole stream through cancel.
	go func() {
		closed := false
		for {
			f, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				if !closed {
					conn.(closeWriter).CloseWrite()
				}
				return
			}
			if err != nil {
				cancel(err)
				return
			}
			if closed {
				cancel(status.Error(codes.InvalidArgument, "OpenPort: frame after close_write"))
				return
			}
			switch fr := f.Frame.(type) {
			case *nodev1.PortFrame_Data:
				if len(fr.Data) > MaxPortFrame {
					cancel(status.Errorf(codes.InvalidArgument, "OpenPort: data frame of %d bytes, at most %d", len(fr.Data), MaxPortFrame))
					return
				}
				if _, err := conn.Write(fr.Data); err != nil {
					cancel(status.Errorf(codes.Unavailable, "OpenPort: write: %v", err))
					return
				}
			case *nodev1.PortFrame_CloseWrite:
				closed = true
				conn.(closeWriter).CloseWrite()
			default:
				cancel(status.Errorf(codes.InvalidArgument, "OpenPort: unexpected %T frame", f.Frame))
				return
			}
		}
	}()

	// Target → client, in this goroutine: the target's EOF ends the RPC.
	buf := make([]byte, MaxPortFrame)
	for {
		k, rerr := conn.Read(buf)
		if k > 0 {
			if err := stream.Send(&nodev1.PortFrame{Frame: &nodev1.PortFrame_Data{Data: buf[:k]}}); err != nil {
				return err
			}
		}
		if context.Cause(ctx) != nil {
			return causeStatus(ctx)
		}
		if errors.Is(rerr, io.EOF) {
			return nil
		}
		if rerr != nil {
			return status.Errorf(codes.Unavailable, "OpenPort: read: %v", rerr)
		}
	}
}

// causeStatus turns the reason ctx ended into a status error.
func causeStatus(ctx context.Context) error {
	cause := context.Cause(ctx)
	if _, ok := status.FromError(cause); ok {
		return cause
	}
	return status.FromContextError(cause).Err()
}

// --- Guest calls ---------------------------------------------------------------

// callStream is one open GuestCalls stream.
type callStream struct {
	sendMu  sync.Mutex // one Send at a time
	stream  grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]
	pending map[uint64]*pendingCall // guarded by Node.mu
}

// pendingCall is a delivered call waiting for its result.
type pendingCall struct {
	sandbox string
	ch      chan callOutcome // buffered 1; written once, under Node.mu
}

type callOutcome struct {
	res *nodev1.GuestCallResult
	err error
}

// vmCalls is one VM's guest-call accounting.
type vmCalls struct {
	inFlight  int
	delivered []time.Time // within the last second
}

// GuestCalls implements nodev1.NodeServer (node.proto: GuestCalls).
func (n *Node) GuestCalls(stream grpc.BidiStreamingServer[nodev1.GuestCallResult, nodev1.GuestCall]) error {
	cs := &callStream{stream: stream, pending: map[uint64]*pendingCall{}}
	n.mu.Lock()
	n.callStreams = append(n.callStreams, cs)
	life := n.life
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		n.callStreams = slices.DeleteFunc(n.callStreams, func(c *callStream) bool { return c == cs })
		for callID, p := range cs.pending {
			p.ch <- callOutcome{err: status.Error(codes.Unavailable, "guest call: the server stream ended before the result")}
			delete(cs.pending, callID)
		}
		n.mu.Unlock()
	}()
	ended := make(chan error, 1)
	go func() { ended <- n.guestCallResults(cs) }()
	select {
	case err := <-ended:
		return err
	case <-life.Done(): // RestartNode, CrashNode
		return causeStatus(life)
	}
}

// guestCallResults hands a stream's results to the waiting calls until the
// server ends the stream.
func (n *Node) guestCallResults(cs *callStream) error {
	for {
		res, err := cs.stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		n.mu.Lock()
		if p := cs.pending[res.GetCallId()]; p != nil {
			delete(cs.pending, res.GetCallId())
			p.ch <- callOutcome{res: res}
		}
		n.mu.Unlock()
	}
}

// GuestCall plays the in-VM tool: it makes one guest call from a READY VM
// and returns the server's result, or the error the guest would get
// (node.proto: GuestCalls): UNAVAILABLE without an open stream or when the
// stream ends first, DEADLINE_EXCEEDED after GuestCallTimeout,
// RESOURCE_EXHAUSTED over the VM's limits, INVALID_ARGUMENT for a body over
// 1 MiB, INTERNAL for a result body over 1 MiB, NOT_FOUND or
// FAILED_PRECONDITION for a VM that is unknown or not READY. The call
// carries sandboxID as its sandbox_id: the fake has no guest data to
// distrust. A call is never re-sent.
func (n *Node) GuestCall(ctx context.Context, sandboxID, method, path string, body []byte) (*nodev1.GuestCallResult, error) {
	if len(body) > MaxGuestCallBody {
		return nil, status.Errorf(codes.InvalidArgument, "guest call: body of %d bytes, at most %d", len(body), MaxGuestCallBody)
	}
	n.mu.Lock()
	if err := n.readyLocked(sandboxID); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	if len(n.callStreams) == 0 {
		n.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "guest call: no server stream open")
	}
	vc := n.vmCalls[sandboxID]
	if vc == nil {
		vc = &vmCalls{}
		n.vmCalls[sandboxID] = vc
	}
	now := time.Now()
	vc.delivered = slices.DeleteFunc(vc.delivered, func(t time.Time) bool { return now.Sub(t) >= time.Second })
	if vc.inFlight >= MaxGuestCallsInFlight {
		n.mu.Unlock()
		return nil, status.Errorf(codes.ResourceExhausted, "guest call: %d calls in flight", MaxGuestCallsInFlight)
	}
	if len(vc.delivered) >= MaxGuestCallsPerSecond {
		n.mu.Unlock()
		return nil, status.Errorf(codes.ResourceExhausted, "guest call: more than %d calls per second", MaxGuestCallsPerSecond)
	}
	vc.inFlight++
	vc.delivered = append(vc.delivered, now)
	cs := n.callStreams[len(n.callStreams)-1] // the newest stream
	n.nextCall++
	callID := n.nextCall
	p := &pendingCall{sandbox: sandboxID, ch: make(chan callOutcome, 1)}
	cs.pending[callID] = p
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		vc.inFlight--
		delete(cs.pending, callID)
		n.mu.Unlock()
	}()

	cs.sendMu.Lock()
	err := cs.stream.Send(&nodev1.GuestCall{CallId: callID, SandboxId: sandboxID, Method: method, Path: path, Body: body})
	cs.sendMu.Unlock()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "guest call: send to the server: %v", err)
	}
	timer := time.NewTimer(n.GuestCallTimeout)
	defer timer.Stop()
	select {
	case out := <-p.ch:
		if out.err != nil {
			return nil, out.err
		}
		if len(out.res.GetBody()) > MaxGuestCallBody {
			return nil, status.Errorf(codes.Internal, "guest call: result body of %d bytes, at most %d", len(out.res.GetBody()), MaxGuestCallBody)
		}
		return out.res, nil
	case <-timer.C:
		return nil, status.Error(codes.DeadlineExceeded, "guest call: no result in time")
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// --- Raw ports -------------------------------------------------------------------

type pubKey struct {
	port  uint32
	proto nodev1.Protocol
}

func checkPublish(port uint32, proto nodev1.Protocol) error {
	if port == 0 || port > 65535 {
		return status.Errorf(codes.InvalidArgument, "guest_port %d out of 1..65535", port)
	}
	if proto != nodev1.Protocol_PROTOCOL_TCP && proto != nodev1.Protocol_PROTOCOL_UDP {
		return status.Errorf(codes.InvalidArgument, "protocol %s is not TCP or UDP", proto)
	}
	return nil
}

// PublishPort implements nodev1.NodeServer (node.proto: PublishPort).
func (n *Node) PublishPort(_ context.Context, req *nodev1.PublishPortRequest) (*nodev1.PublishedPort, error) {
	id := req.GetSandboxId()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.readyLocked(id); err != nil {
		return nil, err
	}
	if err := checkPublish(req.GetGuestPort(), req.GetProtocol()); err != nil {
		return nil, err
	}
	key := pubKey{req.GetGuestPort(), req.GetProtocol()}
	if p := n.published[id][key]; p != nil {
		return &nodev1.PublishedPort{GuestPort: p.GuestPort, Protocol: p.Protocol, Host: p.Host, Port: p.Port}, nil
	}
	for i := range n.RawPortCount {
		port := n.RawPortBase + i
		if n.rawUsed[port] {
			continue
		}
		n.rawUsed[port] = true
		p := &nodev1.PublishedPort{GuestPort: key.port, Protocol: key.proto, Host: IngressHost, Port: port}
		if n.published[id] == nil {
			n.published[id] = map[pubKey]*nodev1.PublishedPort{}
		}
		n.published[id][key] = p
		return &nodev1.PublishedPort{GuestPort: p.GuestPort, Protocol: p.Protocol, Host: p.Host, Port: p.Port}, nil
	}
	return nil, status.Error(codes.ResourceExhausted, "raw port pool is empty")
}

// UnpublishPort implements nodev1.NodeServer (node.proto: UnpublishPort).
func (n *Node) UnpublishPort(_ context.Context, req *nodev1.UnpublishPortRequest) (*nodev1.UnpublishPortResponse, error) {
	id := req.GetSandboxId()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.readyLocked(id); err != nil {
		return nil, err
	}
	if err := checkPublish(req.GetGuestPort(), req.GetProtocol()); err != nil {
		return nil, err
	}
	key := pubKey{req.GetGuestPort(), req.GetProtocol()}
	if p := n.published[id][key]; p != nil {
		delete(n.rawUsed, p.Port)
		delete(n.published[id], key)
	}
	return &nodev1.UnpublishPortResponse{}, nil
}

// --- Desktop -----------------------------------------------------------------------

// desktop is one VM's fake desktop: started by the first EnsureDesktop,
// ready (serving) from the second.
type desktop struct {
	srv *http.Server // nil while starting
}

// EnsureDesktop implements nodev1.NodeServer (node.proto: EnsureDesktop).
// The first call per view reports ready=false; the next one starts a stub
// HTTP server (DesktopPort for DESKTOP, BrowserPort for BROWSER, guest
// loopback) and reports it ready. With OldDesktopViews the view and the
// profile directory are ignored.
func (n *Node) EnsureDesktop(_ context.Context, req *nodev1.EnsureDesktopRequest) (*nodev1.Desktop, error) {
	id := req.GetSandboxId()
	view := nodev1.DesktopView_DESKTOP_VIEW_DESKTOP
	if !n.OldDesktopViews {
		if err := desktopview.Validate(req.GetView(), req.GetChromeProfileDir()); err != nil {
			return nil, err
		}
		view = desktopview.Normalize(req.GetView())
	}
	port := uint32(DesktopPort)
	if view == nodev1.DesktopView_DESKTOP_VIEW_BROWSER {
		port = BrowserPort
	}
	n.mu.Lock()
	if err := n.readyLocked(id); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	d := n.desktops[id][view]
	switch {
	case d == nil:
		if n.desktops[id] == nil {
			n.desktops[id] = map[nodev1.DesktopView]*desktop{}
		}
		n.desktops[id][view] = &desktop{}
		n.mu.Unlock()
		return &nodev1.Desktop{Message: "starting the desktop"}, nil
	case d.srv != nil:
		n.mu.Unlock()
		return &nodev1.Desktop{Ready: true, Port: port}, nil
	}
	n.mu.Unlock()

	ln, err := n.ListenVM(id, port, true)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "desktop: %v", err)
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			io.WriteString(w, "<!doctype html><title>noVNC (nodefake stub)</title>\n")
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}
	n.mu.Lock()
	if n.desktops[id][view] != d { // the VM stopped meanwhile
		n.mu.Unlock()
		ln.Close()
		return nil, status.Errorf(codes.FailedPrecondition, "sandbox %s stopped", id)
	}
	d.srv = srv
	n.mu.Unlock()
	go srv.Serve(ln)
	return &nodev1.Desktop{Ready: true, Port: port}, nil
}

// --- Health ----------------------------------------------------------------------------

// SetHealth sets what VM.health reports for a READY VM, as the node's
// probes would: state OK or DEGRADED (with a reason such as
// "network_unreachable"). since_unix_ms moves only when the state changes.
// The record lasts until the VM stops, resets or is deleted; until then a
// READY VM is OK since it became READY.
func (n *Node) SetHealth(sandboxID string, state nodev1.HealthState, reason string) error {
	if state != nodev1.HealthState_HEALTH_STATE_OK && state != nodev1.HealthState_HEALTH_STATE_DEGRADED {
		return fmt.Errorf("nodefake: SetHealth %s: state %s", sandboxID, state)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.readyLocked(sandboxID); err != nil {
		return fmt.Errorf("nodefake: SetHealth: %w", err)
	}
	if state == nodev1.HealthState_HEALTH_STATE_OK {
		reason = ""
	}
	h := n.health[sandboxID]
	if h == nil {
		h = &nodev1.Health{State: nodev1.HealthState_HEALTH_STATE_OK, SinceUnixMs: n.vms[sandboxID].StartedAtUnixMs}
		n.health[sandboxID] = h
	}
	if h.State != state {
		h.SinceUnixMs = time.Now().UnixMilli()
	}
	h.State, h.Reason = state, reason
	return nil
}
