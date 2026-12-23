package guest_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// hostnameRecorder stands in for sethostname(2) so the tests run unprivileged.
type hostnameRecorder struct {
	mu    sync.Mutex
	calls []string
	err   error
}

func (r *hostnameRecorder) Sethostname(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, name)
	return r.err
}

func (r *hostnameRecorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

// hostnameHarness starts a service whose /etc is a temporary directory and
// whose sethostname is a recorder.
func hostnameHarness(t *testing.T) (*harness, *hostnameRecorder, string) {
	t.Helper()
	etc := t.TempDir()
	rec := &hostnameRecorder{}
	h := newHarness(t, func(c *guest.Config) {
		c.EtcDir = etc
		c.Hostname = rec
	})
	return h, rec, etc
}

func TestSetHostnameValid(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"a", "box", "bx-123", "Bx-ABC", "a.b.c", "host.example.com", "0abc", "a-b",
		strings.Repeat("a", 63), strings.Repeat("a", 31) + "." + strings.Repeat("b", 32),
	} {
		h, rec, etc := hostnameHarness(t)
		if _, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: name}); err != nil {
			t.Errorf("SetHostname(%q): %v", name, err)
			continue
		}
		if got := rec.names(); len(got) != 1 || got[0] != name {
			t.Errorf("SetHostname(%q): sethostname calls = %q", name, got)
		}
		b, err := os.ReadFile(filepath.Join(etc, "hostname"))
		if err != nil || string(b) != name+"\n" {
			t.Errorf("SetHostname(%q): /etc/hostname = %q, %v", name, b, err)
		}
		assertNoHostnameTemp(t, etc)
	}
}

func TestSetHostnameInvalid(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"", "bad host name", "-a", "a-", ".a", "a.", "a..b", "a_b", "a/b", "a\nb", "é",
		strings.Repeat("a", 64), strings.Repeat("a", 65), strings.Repeat("a", 32) + "." + strings.Repeat("b", 32),
		strings.Repeat("a", 30) + "." + strings.Repeat("b", 30) + "." + strings.Repeat("c", 10),
		"a.-b", "a-.b",
	} {
		h, rec, etc := hostnameHarness(t)
		_, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: name})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("SetHostname(%q) = %v, want InvalidArgument", name, err)
			continue
		}
		if len(err.Error()) > 120 {
			t.Errorf("SetHostname(%q): error is %d bytes long: %q", name, len(err.Error()), err)
		}
		if got := rec.names(); len(got) != 0 {
			t.Errorf("SetHostname(%q): sethostname was called: %q", name, got)
		}
		if _, err := os.Stat(filepath.Join(etc, "hostname")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("SetHostname(%q): /etc/hostname written (stat err %v)", name, err)
		}
	}
}

func TestSetHostnameIdempotent(t *testing.T) {
	t.Parallel()
	h, rec, etc := hostnameHarness(t)
	for range 3 {
		if _, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: "bx-one"}); err != nil {
			t.Fatalf("SetHostname: %v", err)
		}
	}
	b, err := os.ReadFile(filepath.Join(etc, "hostname"))
	if err != nil || string(b) != "bx-one\n" {
		t.Fatalf("/etc/hostname = %q, %v", b, err)
	}
	// The kernel call is repeated: it is cheap and always right.
	if got := rec.names(); len(got) != 3 {
		t.Errorf("sethostname calls = %q, want 3", got)
	}
	// A different name replaces the file.
	if _, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: "bx-two"}); err != nil {
		t.Fatalf("SetHostname: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(etc, "hostname")); string(b) != "bx-two\n" {
		t.Errorf("/etc/hostname = %q after rename", b)
	}
	assertNoHostnameTemp(t, etc)
}

// TestSetHostnameFailureLeavesNoTemp makes the final rename fail (the target
// is a non-empty directory) and checks the temporary file is gone and the
// error does not leak the path.
func TestSetHostnameFailureLeavesNoTemp(t *testing.T) {
	t.Parallel()
	h, _, etc := hostnameHarness(t)
	target := filepath.Join(etc, "hostname")
	if err := os.MkdirAll(filepath.Join(target, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: "bx-fail"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("SetHostname = %v, want Internal", err)
	}
	if strings.Contains(err.Error(), etc) {
		t.Errorf("error leaks the path: %v", err)
	}
	assertNoHostnameTemp(t, etc)
}

// TestSetHostnameStaleTemp checks a temp file left by a crashed earlier call
// does not block the next one.
func TestSetHostnameStaleTemp(t *testing.T) {
	t.Parallel()
	h, _, etc := hostnameHarness(t)
	if err := os.WriteFile(filepath.Join(etc, ".hostname.bbraft-tmp"), []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: "bx-ok"}); err != nil {
		t.Fatalf("SetHostname: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(etc, "hostname")); string(b) != "bx-ok\n" {
		t.Errorf("/etc/hostname = %q", b)
	}
	assertNoHostnameTemp(t, etc)
}

func TestSetHostnameSyscallFailure(t *testing.T) {
	t.Parallel()
	h, rec, etc := hostnameHarness(t)
	rec.err = errors.New("EPERM")
	_, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: "bx-eperm"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("SetHostname = %v, want Internal", err)
	}
	if _, err := os.Stat(filepath.Join(etc, "hostname")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("/etc/hostname written although sethostname failed (stat err %v)", err)
	}
}

// TestSetHostnameConcurrent runs eight calls with two names at once. Without
// the service's hostname mutex they race on the fixed temp file name; with it
// the end state is consistent: /etc/hostname holds the name the kernel saw last.
func TestSetHostnameConcurrent(t *testing.T) {
	t.Parallel()
	h, rec, etc := hostnameHarness(t)
	names := [2]string{"bx-aaa", "bx-bbb"}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Go(func() {
			_, err := h.c.SetHostname(t.Context(), &guestv1.SetHostnameRequest{Hostname: names[i%2]})
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("SetHostname: %v", err)
		}
	}
	calls := rec.names()
	if len(calls) != 8 {
		t.Fatalf("sethostname calls = %q, want 8", calls)
	}
	b, err := os.ReadFile(filepath.Join(etc, "hostname"))
	if err != nil || string(b) != calls[len(calls)-1]+"\n" {
		t.Errorf("/etc/hostname = %q, %v; kernel saw %q last", b, err, calls[len(calls)-1])
	}
	assertNoHostnameTemp(t, etc)
}

func assertNoHostnameTemp(t *testing.T, etc string) {
	t.Helper()
	entries, err := os.ReadDir(etc)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "hostname" {
			t.Errorf("unexpected leftover in etc dir: %s", e.Name())
		}
	}
}
