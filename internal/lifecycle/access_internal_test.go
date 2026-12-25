package lifecycle

// What a start does before it opens a sandbox to people (access.go) and to
// teammates (the wipe, environment.go), against the fake node. The same through the
// API and the job queue is in internal/server/share_integration_test.go.

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// accessReason is the reason of an error that ends a start, "" for any other.
func accessReason(err error) string {
	if failed, ok := errors.AsType[*environmentError](err); ok {
		return failed.reason
	}
	return ""
}

// TestStartRemovesDueKeys: a start removes the keys that are due while the ingress
// is held, one by one or, when the guest cannot, all of them with a command. While
// neither works it does not open.
func TestStartRemovesDueKeys(t *testing.T) {
	refuse := func(code codes.Code) func(*nodev1.RemoveSSHKeysRequest) error {
		return func(*nodev1.RemoveSSHKeysRequest) error { return envStatus(code) }
	}
	for _, tt := range []struct {
		name   string
		answer func(*nodev1.RemoveSSHKeysRequest) error
		// broken makes the command fail too.
		broken bool
		gone   []bool // the records: whether all keys went
		reason string // of the start that ends; "" with nothing gone is a retry
	}{
		{name: "one by one", gone: []bool{false}},
		{name: "the guest predates the call", answer: refuse(codes.Unimplemented), gone: []bool{true}},
		{name: "a link in the way", answer: refuse(codes.InvalidArgument), gone: []bool{true}},
		{name: "neither works", answer: refuse(codes.Unimplemented), broken: true, reason: reasonSSHKeysNotRemoved},
		{name: "no answer", answer: refuse(codes.Unavailable)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.store.due = []string{"SHA256:due"}
			file := r.plant(t, ".ssh/authorized_keys")
			r.client.onRemoveKeys = func(req *nodev1.RemoveSSHKeysRequest) error {
				if !r.env(t).IngressHeld {
					t.Error("a key was removed after the ingress opened")
				}
				if !slices.Equal(req.GetFingerprints(), []string{"SHA256:due"}) {
					t.Errorf("asked to remove %v", req.GetFingerprints())
				}
				if tt.answer == nil {
					return nil
				}
				return tt.answer(req)
			}
			r.client.onExec = func(req *nodev1.ExecRequest) []*nodev1.ExecEvent {
				if !r.env(t).IngressHeld {
					t.Error("the keys' file was removed after the ingress opened")
				}
				if tt.broken {
					return nil
				}
				return oldGuestExec(t, r.home, req)
			}
			_, err := r.start(t)
			if !slices.Equal(r.store.keysGone, tt.gone) {
				t.Errorf("recorded removals %v, want %v", r.store.keysGone, tt.gone)
			}
			if tt.gone != nil {
				if err != nil {
					t.Fatalf("the start ended with %v", err)
				}
				r.inForce(t)
				if all := tt.gone[0]; there(file) == all {
					t.Errorf("the keys' file is there: %v, want %v", !all, all)
				}
				return
			}
			if !r.env(t).IngressHeld || len(r.client.opens) != 0 {
				t.Error("the ingress opened although a key is due")
			}
			_, again := errors.AsType[*RetryError](err)
			if got := accessReason(err); got != tt.reason || again != (tt.reason == "") {
				t.Errorf("the start ended with %v, want reason %q", err, tt.reason)
			}
		})
	}
}

// TestRemoveSSHKeyFileScript: the command removes the file with the keys or the
// link that stands in its place, and never what a link points to.
func TestRemoveSSHKeyFileScript(t *testing.T) {
	for _, tt := range []struct {
		name string
		make func(t *testing.T, home, outside string) error
	}{
		{"nothing there", func(*testing.T, string, string) error { return nil }},
		{"a file", func(_ *testing.T, home, _ string) error {
			return errors.Join(os.Mkdir(filepath.Join(home, ".ssh"), 0o700),
				os.WriteFile(filepath.Join(home, ".ssh", "authorized_keys"), []byte("key"), 0o600))
		}},
		{"a link to a file", func(_ *testing.T, home, outside string) error {
			return errors.Join(os.Mkdir(filepath.Join(home, ".ssh"), 0o700),
				os.Symlink(filepath.Join(outside, "authorized_keys"), filepath.Join(home, ".ssh", "authorized_keys")))
		}},
		{"a link to a directory", func(_ *testing.T, home, outside string) error {
			return os.Symlink(outside, filepath.Join(home, ".ssh"))
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			home, outside := t.TempDir(), t.TempDir()
			target := filepath.Join(outside, "authorized_keys")
			if err := errors.Join(os.WriteFile(target, []byte("outside"), 0o600), tt.make(t, home, outside)); err != nil {
				t.Fatal(err)
			}
			client := &envClient{onExec: func(req *nodev1.ExecRequest) []*nodev1.ExecEvent { return oldGuestExec(t, home, req) }}
			if err := execOldGuest(t.Context(), client, envSandbox, map[string]string{"BBRAFT_SCRIPT": removeSSHKeyFileScript}); err != nil {
				t.Fatal(err)
			}
			if there(filepath.Join(home, ".ssh", "authorized_keys")) {
				t.Error("the guest still reads keys")
			}
			if !there(target) {
				t.Error("the target of a link is gone")
			}
		})
	}
}

// TestKeysStay: a running sandbox is only stopped for a key when the guest refused
// both ways, or gives no answer at the last attempt while its VM runs.
func TestKeysStay(t *testing.T) {
	for _, tt := range []struct {
		name     string
		err      error
		attempts int
		stopped  bool
		want     bool
	}{
		{name: "refused", err: errOldGuestScrub, attempts: 1, want: true},
		{name: "no answer, tries left", err: envStatus(codes.Unavailable), attempts: 4},
		{name: "no answer, last try", err: envStatus(codes.Unavailable), attempts: 5, want: true},
		{name: "no answer, last try, no VM runs", err: envStatus(codes.Unavailable), attempts: 5, stopped: true},
		{name: "the database", err: errors.New("db: read due ssh keys"), attempts: 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			if tt.stopped {
				if _, err := r.client.n.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: envSandbox}); err != nil {
					t.Fatal(err)
				}
			}
			job := db.Job{Attempts: tt.attempts, MaxAttempts: 5}
			if got := r.w.keysStay(t.Context(), r.client, r.store.sbx, job, tt.err); got != tt.want {
				t.Errorf("keysStay = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestStartWipes: a start that must wipe the creator's logins opens only on the
// node's answer that it did. Without it the start ends: the revision is in force in
// that guest, and a repeat would be answered as done.
func TestStartWipes(t *testing.T) {
	type apply = func() (*nodev1.ApplyEnvironmentResponse, error)
	for _, tt := range []struct {
		name   string
		answer func(do apply) (*nodev1.ApplyEnvironmentResponse, error)
		wiped  bool
	}{
		{"wiped", func(do apply) (*nodev1.ApplyEnvironmentResponse, error) { return do() }, true},
		{"the guest predates it", func(do apply) (*nodev1.ApplyEnvironmentResponse, error) {
			_, err := do()
			return nil, errors.Join(err, envStatus(codes.Unimplemented))
		}, false},
		{"not said", func(do apply) (*nodev1.ApplyEnvironmentResponse, error) {
			resp, err := do()
			if err == nil {
				resp.Wiped = false
			}
			return resp, err
		}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.store.plan.Scrub, r.store.plan.Wipe = true, true
			r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				if req.GetRevision() == 0 {
					return do()
				}
				if !req.GetWipeCreatorLogins() || req.GetOpenIngress() {
					t.Errorf("wipe %v, open %v; want a wipe with the ingress held", req.GetWipeCreatorLogins(), req.GetOpenIngress())
				}
				return tt.answer(do)
			}
			cleaned, err := r.w.startEnvironment(t.Context(), r.boot.lease.Context(), r.boot)
			if n := len(r.client.applies); n != 1 {
				t.Errorf("%d calls with a revision, want 1", n)
			}
			if tt.wiped {
				if err != nil || !cleaned.wiped {
					t.Fatalf("wiped %v, %v", cleaned.wiped, err)
				}
				r.inForce(t)
				return
			}
			if got := accessReason(err); got != reasonLoginsNotWiped || cleaned.wiped {
				t.Errorf("the start ended with %v, wiped %v; want reason %s", err, cleaned.wiped, reasonLoginsNotWiped)
			}
			if !r.env(t).IngressHeld || len(r.client.opens) != 0 {
				t.Error("the ingress opened although the logins are still there")
			}
		})
	}
}

// TestBootOptionsWipe: a node that cannot wipe logins boots no sandbox that waits
// for it, except for the creator alone.
func TestBootOptionsWipe(t *testing.T) {
	for _, tt := range []struct {
		name     string
		sbx      db.Sandbox
		noLogins bool
		reason   string
	}{
		{"shared", db.Sandbox{Visibility: db.VisibilityShared, WipePending: true}, true, reasonLoginsNotWiped},
		{"shared, a node that can", db.Sandbox{Visibility: db.VisibilityShared, WipePending: true}, false, ""},
		{"private", db.Sandbox{Visibility: db.VisibilityPrivate, WipePending: true}, true, ""},
		{"private, somebody else's logins",
			db.Sandbox{Visibility: db.VisibilityPrivate, WipePending: true, ForeignLogins: true}, true, reasonLoginsNotWiped},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.client.noLogins = tt.noLogins
			_, err := r.w.bootOptions(t.Context(), r.client, tt.sbx)
			if got := accessReason(err); got != tt.reason || tt.reason == "" && err != nil {
				t.Errorf("bootOptions = %v (code %s), want reason %q", err, status.Code(err), tt.reason)
			}
		})
	}
}
