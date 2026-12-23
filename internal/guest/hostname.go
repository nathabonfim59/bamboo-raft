package guest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

const (
	defaultEtcDir     = "/etc"
	hostnameFile      = "hostname"
	hostnameTempFile  = ".hostname.bbraft-tmp"
	maxHostnameLength = 64
)

// hostnameSyscall sets the running system's hostname. The real one is
// sethostname(2); tests inject a recorder so they run unprivileged.
type hostnameSyscall interface {
	Sethostname(name string) error
}

type kernelHostname struct{}

func (kernelHostname) Sethostname(name string) error { return syscall.Sethostname([]byte(name)) }

// SetHostname sets the guest's hostname: the running system's through
// sethostname(2) and the persistent one in /etc/hostname, which
// systemd-hostnamed reports as the static hostname. Calling it again with the
// same name changes nothing.
func (s *Service) SetHostname(_ context.Context, req *guestv1.SetHostnameRequest) (*guestv1.SetHostnameResponse, error) {
	name := req.GetHostname()
	if err := validateHostname(name); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := s.applyHostname(name); err != nil {
		s.log.Error("set hostname failed", "err", err)
		return nil, status.Error(codes.Internal, "set hostname failed")
	}
	return &guestv1.SetHostnameResponse{}, nil
}

// applyHostname sets the kernel hostname and writes the file. The kernel is
// set first: if the file write then fails the caller retries the whole call.
func (s *Service) applyHostname(name string) error {
	s.hostnameMu.Lock()
	defer s.hostnameMu.Unlock()
	if err := s.hostnameSys.Sethostname(name); err != nil {
		return fmt.Errorf("guest: sethostname: %w", err)
	}
	root, err := os.OpenRoot(s.etcDir)
	if err != nil {
		return fmt.Errorf("guest: open %s: %w", s.etcDir, err)
	}
	defer root.Close()
	return writeHostnameFile(root, name+"\n")
}

// writeHostnameFile replaces <root>/hostname with content atomically: a
// temporary file in the same directory, fsynced, renamed over the target, then
// the directory fsynced. A failure removes the temporary file.
func writeHostnameFile(root *os.Root, content string) (err error) {
	if cur, rerr := root.ReadFile(hostnameFile); rerr == nil && string(cur) == content {
		return nil // already in place
	}
	// A leftover of a crashed earlier call must not make O_EXCL fail forever.
	if rerr := root.Remove(hostnameTempFile); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
		return fmt.Errorf("guest: remove stale %s: %w", hostnameTempFile, rerr)
	}
	f, err := root.OpenFile(hostnameTempFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("guest: create %s: %w", hostnameTempFile, err)
	}
	defer func() {
		if err != nil {
			f.Close()
			_ = root.Remove(hostnameTempFile) // best effort: err already reports the failure
		}
	}()
	if _, err = f.WriteString(content); err != nil {
		return fmt.Errorf("guest: write %s: %w", hostnameTempFile, err)
	}
	if err = f.Sync(); err != nil {
		return fmt.Errorf("guest: sync %s: %w", hostnameTempFile, err)
	}
	if err = f.Close(); err != nil {
		return fmt.Errorf("guest: close %s: %w", hostnameTempFile, err)
	}
	if err = root.Rename(hostnameTempFile, hostnameFile); err != nil {
		return fmt.Errorf("guest: rename to %s: %w", hostnameFile, err)
	}
	dir, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("guest: open directory: %w", err)
	}
	defer dir.Close()
	if err = dir.Sync(); err != nil {
		return fmt.Errorf("guest: sync directory: %w", err)
	}
	return nil
}

// validateHostname applies the node's rule (internal/node validHostname) to
// a non-empty name: at most 64 bytes, dot-separated labels of 1 to 63 letters,
// digits and hyphens, none starting or ending with a hyphen. Unlike the node,
// where an empty hostname means "unset", an empty name is refused here: there
// is nothing to set.
func validateHostname(s string) error {
	if s == "" {
		return errors.New("hostname is empty")
	}
	if len(s) > maxHostnameLength || s[0] == '.' || s[0] == '-' || s[len(s)-1] == '.' || s[len(s)-1] == '-' {
		return errors.New("invalid hostname")
	}
	for label := range strings.SplitSeq(s, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return errors.New("invalid hostname")
		}
		for i := range len(label) {
			c := label[i]
			if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' {
				continue
			}
			return errors.New("invalid hostname")
		}
	}
	return nil
}
