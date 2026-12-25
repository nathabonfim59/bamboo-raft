package server

// The SSH ingress of a suspended account through the real roles: the
// sandbox.access job, the starts and VM reconciliation, against the fake node.
// The evidence is the fake's VM and the calls it got. They need
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it). Every helper carries
// the sshIngressRun prefix.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// sshIngressRunWait bounds every wait for the job queue or the reaper.
const sshIngressRunWait = 30 * time.Second

// sshIngressRunFallback is the start of the warning of a node that cannot close
// the SSH ingress (internal/lifecycle/access.go).
const sshIngressRunFallback = "the node cannot close the SSH ingress"

// sshIngressRunNode is the fake node with hooks, logging per sandbox each
// SetSSHIngress ("set open=<bool>") and each open of the hold that worked
// ("open"), in the order the node saw them.
type sshIngressRunNode struct {
	*shareRunNode

	mu     sync.Mutex
	calls  map[string][]string
	onOpen func(sandboxID string) // runs before an open reaches the fake
}

func (n *sshIngressRunNode) record(sandboxID, call string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls[sandboxID] = append(n.calls[sandboxID], call)
}

// log is a copy of the calls for sandboxID.
func (n *sshIngressRunNode) log(sandboxID string) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.calls[sandboxID])
}

func (n *sshIngressRunNode) setOnOpen(hook func(string)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onOpen = hook
}

func (n *sshIngressRunNode) SetSSHIngress(ctx context.Context, req *nodev1.SetSSHIngressRequest) (*nodev1.VM, error) {
	n.record(req.GetSandboxId(), fmt.Sprintf("set open=%t", req.GetOpen()))
	return n.shareRunNode.SetSSHIngress(ctx, req)
}

func (n *sshIngressRunNode) ApplyEnvironment(ctx context.Context, req *nodev1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	if !req.GetOpenIngress() {
		return n.shareRunNode.ApplyEnvironment(ctx, req)
	}
	n.mu.Lock()
	hook := n.onOpen
	n.mu.Unlock()
	if hook != nil {
		hook(req.GetSandboxId())
	}
	resp, err := n.shareRunNode.ApplyEnvironment(ctx, req)
	if err == nil {
		n.record(req.GetSandboxId(), "open")
	}
	return resp, err
}

// sshIngressRunStart is shareRunStart with the logging node; old makes the fake
// a node without SetSSHIngress.
func sshIngressRunStart(t *testing.T, tweak func(*config.Config), old bool) (accessRun, *sshIngressRunNode) {
	t.Helper()
	var node *sshIngressRunNode
	r := accessRunStartNode(t, tweak, func(env *runEnv) {
		env.nodeRoot = t.TempDir()
		env.node = nodefake.New(runTestNodeID, env.nodeRoot)
		env.node.DisableSSHIngress = old
		node = &sshIngressRunNode{shareRunNode: &shareRunNode{Node: env.node, root: env.nodeRoot}, calls: map[string][]string{}}
		server := grpc.NewServer(nodelink.ServerOptions()...)
		nodev1.RegisterNodeServer(server, node)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = nodelink.Serve(ctx, nodelink.DialConfig{
				Addr: env.listeners.Node.Addr().String(), NodeID: runTestNodeID, Token: env.nodeToken,
				Log: testLogger(), MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
			}, server)
		}()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("the node did not stop")
			}
		})
	})
	return r, node
}

// sshIngressRunClosed reports whether the fake has the VM's SSH ingress closed.
func sshIngressRunClosed(r accessRun, id string) bool {
	r.t.Helper()
	vm, err := r.node.GetVM(r.t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		r.t.Fatalf("the fake's VM %s: %v", id, err)
	}
	return vm.GetSshIngressClosed()
}

// sshIngressRunWaitState waits, through the store (the API refuses a suspended
// wallet), until the org's sandbox is in one of states.
func sshIngressRunWaitState(r accessRun, id string, states ...db.SandboxState) {
	r.t.Helper()
	r.waitFor(sshIngressRunWait, fmt.Sprintf("sandbox %s in %v", id, states), func() bool {
		sbx, err := r.store.SandboxAny(r.t.Context(), r.org.ID, id)
		return err == nil && slices.Contains(states, sbx.State)
	})
}

// sshIngressRunSandbox makes a ready sandbox of the person with key in the
// org's wallet.
func sshIngressRunSandbox(r accessRun, key string) string {
	r.t.Helper()
	id := r.create(key, shareRunBody(r, "shared"), nil)
	sshIngressRunWaitState(r, id, db.StateReady, db.StateIdle)
	return id
}

// sshIngressRunSuspend suspends the account, or lifts its suspension.
func sshIngressRunSuspend(r accessRun, account uuid.UUID, suspended bool) {
	r.t.Helper()
	if _, err := r.store.SetSuspended(r.t.Context(), account, suspended); err != nil {
		r.t.Fatalf("set suspended %t: %v", suspended, err)
	}
}

// sshIngressRunNodeHas reports whether the node's row has feature.
func sshIngressRunNodeHas(r accessRun, feature string) bool {
	r.t.Helper()
	row, err := r.store.Node(r.t.Context(), runTestNodeID)
	if err != nil {
		r.t.Fatal(err)
	}
	return row.Has(feature)
}

// sshIngressRunWaitClosed waits until the VM's SSH ingress is closed (want) or
// open.
func sshIngressRunWaitClosed(r accessRun, id string, want bool, what string) {
	r.t.Helper()
	r.waitFor(sshIngressRunWait, what, func() bool { return sshIngressRunClosed(r, id) == want })
}

// sshIngressRunCount is how many times call is in the log of id.
func sshIngressRunCount(node *sshIngressRunNode, id, call string) int {
	n := 0
	for _, c := range node.log(id) {
		if c == call {
			n++
		}
	}
	return n
}

// TestRunSSHIngressOrgSuspended: a suspended org's running sandbox, a member's,
// has its SSH ingress closed by the access job, and the lift opens it again.
func TestRunSSHIngressOrgSuspended(t *testing.T) {
	r, node := sshIngressRunStart(t, nil, false)
	id := sshIngressRunSandbox(r, r.mateKey)
	if sshIngressRunClosed(r, id) {
		t.Fatal("control: the VM is closed before any suspension")
	}
	sshIngressRunSuspend(r, r.org.ID, true)
	sshIngressRunWaitClosed(r, id, true, "the suspended org's VM to have its SSH ingress closed")
	opens := sshIngressRunCount(node, id, "set open=true")
	sshIngressRunSuspend(r, r.org.ID, false)
	sshIngressRunWaitClosed(r, id, false, "the VM to have its SSH ingress open again after the lift")
	if sshIngressRunCount(node, id, "set open=true") <= opens {
		t.Errorf("calls %v: the lift sent no SetSSHIngress(open true)", node.log(id))
	}
	if !sshIngressRunNodeHas(r, db.FeatureSSHIngress) {
		t.Error("the node's row lacks the ssh_ingress feature")
	}
}

// TestRunSSHIngressCreatorSuspended: a suspended creator of an org's sandbox
// loses their SSH keys on it, but the org is not suspended, so its SSH ingress
// stays open.
func TestRunSSHIngressCreatorSuspended(t *testing.T) {
	r, node := sshIngressRunStart(t, nil, false)
	id := sshIngressRunSandbox(r, r.mateKey)
	shareRunAdd(r, r.mateKey, id, shareRunMateKey)
	shareRunAdd(r, r.key, id, shareRunPersonKey)
	before := sshIngressRunCount(node, id, "set open=true")
	sshIngressRunSuspend(r, r.mate.ID, true)
	r.waitFor(sshIngressRunWait, "the access job to set the SSH ingress", func() bool {
		return sshIngressRunCount(node, id, "set open=true") > before
	})
	if keys := shareRunAuthorized(r, id); strings.Contains(keys, shareRunMateKey) || !strings.Contains(keys, shareRunPersonKey) {
		t.Errorf("after the creator's suspension the VM has the keys %q; want the creator's gone and the other's kept", keys)
	}
	if slices.Contains(node.log(id), "set open=false") {
		t.Errorf("a suspended creator closed the SSH ingress of an org's sandbox: %v", node.log(id))
	}
	if sshIngressRunClosed(r, id) {
		t.Error("the org's sandbox has its SSH ingress closed although the org is not suspended")
	}
}

// TestRunSSHIngressSuspendedDuringStart: a suspension that lands after a start
// sent SetSSHIngress(open true) and before its open returned. The access job
// that the suspension queued waits for the start's guard and closes the VM
// after the open. The reaper runs only once, before the sandbox exists, so VM
// reconciliation cannot do it instead.
func TestRunSSHIngressSuspendedDuringStart(t *testing.T) {
	r, node := sshIngressRunStart(t, func(cfg *config.Config) { cfg.Lifecycle.ReaperSeconds = 60 }, false)
	var once sync.Once
	fired := make(chan struct{})
	node.setOnOpen(func(string) {
		once.Do(func() {
			if _, err := r.store.SetSuspended(context.Background(), r.org.ID, true); err != nil {
				t.Errorf("suspend during the start: %v", err)
			}
			close(fired)
		})
	})
	id := r.create(r.mateKey, shareRunBody(r, "shared"), nil)
	select {
	case <-fired:
	case <-time.After(sshIngressRunWait):
		t.Fatal("control: the start opened no ingress")
	}
	sshIngressRunWaitClosed(r, id, true, "the access job to close the SSH ingress after the start")
	calls := node.log(id)
	open := slices.Index(calls, "open")
	firstClose, lastClose := slices.Index(calls, "set open=false"), -1
	for i, c := range calls {
		if c == "set open=false" {
			lastClose = i
		}
	}
	if open < 0 || slices.Index(calls, "set open=true") > open || firstClose < open || lastClose < open {
		t.Errorf("calls %v, want the start's SetSSHIngress(open true), its open, then the job's SetSSHIngress(open false)", calls)
	}
}

// TestRunSSHIngressLiftOpensAtNextStart: a VM closed while its org was
// suspended stays closed on the node while stopped; the first start after the
// lift opens it before its hold ends.
func TestRunSSHIngressLiftOpensAtNextStart(t *testing.T) {
	r, node := sshIngressRunStart(t, nil, false)
	id := sshIngressRunSandbox(r, r.mateKey)
	sshIngressRunSuspend(r, r.org.ID, true)
	sshIngressRunWaitClosed(r, id, true, "the suspended org's VM to have its SSH ingress closed")
	if _, _, _, _, err := r.store.AcceptSandboxStop(t.Context(), r.org.ID, id, false); err != nil {
		t.Fatalf("stop: %v", err)
	}
	sshIngressRunWaitState(r, id, db.StateArchived)
	sshIngressRunSuspend(r, r.org.ID, false)
	if !sshIngressRunClosed(r, id) {
		t.Fatal("control: the stopped VM lost its closed SSH ingress on the node")
	}
	before := len(node.log(id))
	shareRunResume(r, r.mateKey, id)
	if sshIngressRunClosed(r, id) {
		t.Errorf("the first start after the lift left the SSH ingress closed: %v", node.log(id)[before:])
	}
	if after := node.log(id)[before:]; !slices.Equal(after, []string{"set open=true", "open"}) {
		t.Errorf("the start's calls %v, want SetSSHIngress(open true) before its open", after)
	}
}

// TestRunSSHIngressDrift: a VM whose SSH ingress was opened on the node behind
// the server's back while its org is suspended is closed again by VM
// reconciliation, and one closed behind its back after the lift is opened again.
func TestRunSSHIngressDrift(t *testing.T) {
	r, node := sshIngressRunStart(t, nil, false)
	id := sshIngressRunSandbox(r, r.mateKey)
	sshIngressRunSuspend(r, r.org.ID, true)
	sshIngressRunWaitClosed(r, id, true, "the suspended org's VM to have its SSH ingress closed")
	closes := sshIngressRunCount(node, id, "set open=false")
	if _, err := r.node.SetSSHIngress(t.Context(), &nodev1.SetSSHIngressRequest{SandboxId: id, Open: true}); err != nil {
		t.Fatal(err)
	}
	sshIngressRunWaitClosed(r, id, true, "VM reconciliation to close the SSH ingress opened behind the server's back")
	if got := sshIngressRunCount(node, id, "set open=false"); got <= closes {
		t.Errorf("%d closes, want more than %d: the server did not close it again", got, closes)
	}

	sshIngressRunSuspend(r, r.org.ID, false)
	sshIngressRunWaitClosed(r, id, false, "the VM to have its SSH ingress open again after the lift")
	opens := sshIngressRunCount(node, id, "set open=true")
	if _, err := r.node.SetSSHIngress(t.Context(), &nodev1.SetSSHIngressRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	sshIngressRunWaitClosed(r, id, false, "VM reconciliation to open the SSH ingress closed behind the server's back")
	if got := sshIngressRunCount(node, id, "set open=true"); got <= opens {
		t.Errorf("%d opens, want more than %d: the server did not open it again", got, opens)
	}
}

// TestRunSSHIngressOldNode: on a node without SetSSHIngress, starts work and the
// SSH ingress of a suspended org's sandbox stays open, as docs/accounts.md
// says, with a warning that names the sandbox and the node.
func TestRunSSHIngressOldNode(t *testing.T) {
	r, _ := sshIngressRunStart(t, nil, true)
	id := sshIngressRunSandbox(r, r.mateKey)
	sshIngressRunSuspend(r, r.org.ID, true)
	r.waitFor(sshIngressRunWait, "the fallback warning for "+id, func() bool {
		for line := range strings.Lines(r.logs.String()) {
			if strings.Contains(line, sshIngressRunFallback) && strings.Contains(line, id) && strings.Contains(line, runTestNodeID) {
				return true
			}
		}
		return false
	})
	if sshIngressRunClosed(r, id) {
		t.Error("a node without SetSSHIngress reports the SSH ingress closed")
	}
	if sshIngressRunNodeHas(r, db.FeatureSSHIngress) {
		t.Error("the row of a node without SetSSHIngress has the ssh_ingress feature")
	}
}
