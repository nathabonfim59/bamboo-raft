package lifecycle

// The SSH ingress of a suspended account (access.go) against the fake node: a
// start sets it while the VM is held, and the sandbox.access job sets it on a
// running VM. The same through the job queue and the API is in
// internal/server/sshingress_integration_test.go.

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// sshIngressFallbackLog is the start of the warning of a node that cannot close
// the SSH ingress.
const sshIngressFallbackLog = "the node cannot close the SSH ingress"

// sshIngressClosed reports whether the fake node has the rig's VM closed.
func sshIngressClosed(t *testing.T, r *envRig) bool {
	t.Helper()
	vm, err := r.client.n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: envSandbox})
	if err != nil {
		t.Fatal(err)
	}
	return vm.GetSshIngressClosed()
}

// TestStartClosesIngressOfSuspended: a start of a sandbox whose wallet is
// suspended closes its SSH ingress while the VM is held, before the open.
func TestStartClosesIngressOfSuspended(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.suspended = true
	r.client.onSetSSHIngress = func(*nodev1.SetSSHIngressRequest) error {
		if !r.env(t).IngressHeld {
			t.Error("SetSSHIngress came after the hold ended")
		}
		return nil
	}
	if _, err := r.start(t); err != nil {
		t.Fatalf("the start ended with %v", err)
	}
	r.inForce(t)
	if want := []string{"set open=false", "open"}; !slices.Equal(r.client.ingressCalls, want) {
		t.Errorf("calls %v, want SetSSHIngress(open false) before the open", r.client.ingressCalls)
	}
	if !sshIngressClosed(t, r) {
		t.Error("the suspended account's VM has its SSH ingress open after the start")
	}
}

// TestStartOpensIngressNotSuspended: a VM closed while its account was
// suspended is opened by the first start after the lift, before its hold ends.
func TestStartOpensIngressNotSuspended(t *testing.T) {
	r := newEnvRig(t, true)
	if _, err := r.client.n.SetSSHIngress(t.Context(), &nodev1.SetSSHIngressRequest{SandboxId: envSandbox}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.start(t); err != nil {
		t.Fatalf("the start ended with %v", err)
	}
	r.inForce(t)
	if want := []string{"set open=true", "open"}; !slices.Equal(r.client.ingressCalls, want) {
		t.Errorf("calls %v, want SetSSHIngress(open true) before the open", r.client.ingressCalls)
	}
	if sshIngressClosed(t, r) {
		t.Error("the VM's SSH ingress is still closed after a start of an account that is not suspended")
	}
}

// TestStartSSHIngressAnswers: what a start does with each answer of the node. A
// node without the call opens as before, with one warning per start when the
// account is suspended; any other failure keeps the ingress held.
func TestStartSSHIngressAnswers(t *testing.T) {
	for _, tt := range []struct {
		name      string
		suspended bool
		code      codes.Code
		// retryOpen makes the first open fail once, so that the start tries again.
		retryOpen bool
		want      error // nil: in force and open; errEnvRetry: any RetryError
		warns     int
	}{
		{name: "unimplemented, suspended", suspended: true, code: codes.Unimplemented, retryOpen: true, warns: 1},
		{name: "unimplemented, not suspended", code: codes.Unimplemented, retryOpen: true},
		{name: "unavailable", suspended: true, code: codes.Unavailable, want: errEnvRetry},
		{name: "failed precondition", suspended: true, code: codes.FailedPrecondition, want: errBootEnded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.store.suspended = tt.suspended
			stopped := false
			r.client.onSetSSHIngress = func(*nodev1.SetSSHIngressRequest) error {
				if tt.code == codes.FailedPrecondition && !stopped {
					stopped = true
					envReboot(t, r, false) // the VM stopped: bootLost finds it so
				}
				return envStatus(tt.code)
			}
			failed := false
			r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				if req.GetOpenIngress() && tt.retryOpen && !failed {
					failed = true
					return nil, envStatus(codes.Unavailable)
				}
				return do()
			}
			_, err := r.start(t)
			_, again := errors.AsType[*RetryError](err)
			if !errors.Is(err, tt.want) && (tt.want != errEnvRetry || !again) {
				t.Fatalf("the start ended with %v, want %v", err, tt.want)
			}
			if got := strings.Count(r.logs.String(), sshIngressFallbackLog); got != tt.warns {
				t.Errorf("%d fallback warnings, want %d:\n%s", got, tt.warns, r.logs)
			}
			if tt.want == nil {
				r.inForce(t)
				if tt.retryOpen && len(r.client.opens) != 2 {
					t.Errorf("%d opens, want 2 (the first failed)", len(r.client.opens))
				}
				return
			}
			if len(r.client.opens) != 0 {
				t.Errorf("%d opens were sent although the SSH ingress could not be set", len(r.client.opens))
			}
			if tt.want == errEnvRetry && !r.env(t).IngressHeld {
				t.Error("the ingress is not held after the SSH ingress could not be set")
			}
		})
	}
}

// TestStartSSHIngressMemoryResume: a resume from memory, which applies nothing
// again, closes the SSH ingress of a suspended account before its open as well.
func TestStartSSHIngressMemoryResume(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.suspended = true
	r.store.sbx.EnvDelivery = db.EnvDeliveryCall // nothing is applied: straight to the open
	r.boot.sbx = r.store.sbx
	r.boot.fromMemory = true
	if _, err := r.start(t); err != nil {
		t.Fatalf("the resume ended with %v", err)
	}
	if len(r.client.applies) != 0 {
		t.Fatalf("control: the resume applied %d sets; it was meant to go straight to the open", len(r.client.applies))
	}
	if want := []string{"set open=false", "open"}; !slices.Equal(r.client.ingressCalls, want) {
		t.Errorf("calls %v, want SetSSHIngress(open false) before the open of a resume from memory", r.client.ingressCalls)
	}
	if !sshIngressClosed(t, r) {
		t.Error("a resume from memory left the suspended account's SSH ingress open")
	}
}

// TestEnforceSSHIngress: the sandbox.access job closes the SSH ingress of a
// running sandbox whose wallet is suspended and opens it after the lift. A VM
// that is gone and a node without the call end the job; anything else is tried
// again.
func TestEnforceSSHIngress(t *testing.T) {
	for _, tt := range []struct {
		name      string
		suspended bool
		code      codes.Code // the node's answer; OK: the fake's own
		retried   bool       // an error comes back for the job to try again
		closed    bool       // the VM afterwards
		warns     int
	}{
		{name: "suspended", suspended: true, closed: true},
		{name: "lifted"},
		{name: "not found", suspended: true, code: codes.NotFound},
		{name: "unimplemented, suspended", suspended: true, code: codes.Unimplemented, warns: 1},
		{name: "unimplemented, lifted", code: codes.Unimplemented},
		{name: "failed precondition", suspended: true, code: codes.FailedPrecondition, retried: true},
		{name: "unavailable", suspended: true, code: codes.Unavailable, retried: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newEnvRig(t, false)
			if !tt.suspended {
				// The lift: the VM was closed while the account was suspended.
				if _, err := r.client.n.SetSSHIngress(t.Context(), &nodev1.SetSSHIngressRequest{SandboxId: envSandbox}); err != nil {
					t.Fatal(err)
				}
			}
			var sent []bool
			r.client.onSetSSHIngress = func(req *nodev1.SetSSHIngressRequest) error {
				sent = append(sent, req.GetOpen())
				if tt.code != codes.OK {
					return envStatus(tt.code)
				}
				return nil
			}
			err := r.w.enforceSSHIngress(t.Context(), r.client, r.store.sbx, tt.suspended)
			if (err != nil) != tt.retried {
				t.Errorf("enforceSSHIngress = %v, want an error for the job to try again: %v", err, tt.retried)
			}
			if !slices.Equal(sent, []bool{!tt.suspended}) {
				t.Errorf("SetSSHIngress open values %v, want [%v]", sent, !tt.suspended)
			}
			if got := sshIngressClosed(t, r); tt.code == codes.OK && got != tt.closed {
				t.Errorf("the VM's SSH ingress closed=%v after the job, want %v", got, tt.closed)
			}
			if got := strings.Count(r.logs.String(), sshIngressFallbackLog); got != tt.warns {
				t.Errorf("%d fallback warnings, want %d:\n%s", got, tt.warns, r.logs)
			}
		})
	}
}
