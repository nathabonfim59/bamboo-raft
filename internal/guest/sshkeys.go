package guest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"strings"

	"golang.org/x/crypto/ssh"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// maxSSHFingerprints is the most fingerprints one RemoveSSHKeys takes.
const maxSSHFingerprints = 1024

// RemoveSSHKeys removes every line of the sandbox user's authorized_keys whose
// key has one of the fingerprints, whatever its options and comment
// (node.proto: RemoveSSHKeys).
//
// The other lines keep their bytes. A line that is no key for the x/crypto
// parser stays too: a comment, or a key of a type the parser does not know,
// whose fingerprint nobody can compare. Like AddSSHKey, whose gate it shares,
// it works as the sandbox user and replaces the file as a whole, with mode
// 0600, and only when a line goes. SSH sessions already open go on.
func (s *Service) RemoveSSHKeys(ctx context.Context, req *guestv1.RemoveSSHKeysRequest) (*nodev1.RemoveSSHKeysResponse, error) {
	if n := len(req.GetFingerprints()); n > maxSSHFingerprints {
		return nil, status.Errorf(codes.InvalidArgument, "%d fingerprints, at most %d", n, maxSSHFingerprints)
	}
	remove := make(map[string]bool, len(req.GetFingerprints()))
	for i, fp := range req.GetFingerprints() {
		if !validSSHFingerprint(fp) {
			return nil, status.Errorf(codes.InvalidArgument, "fingerprint %d is not SHA256: and 43 characters of base64", i)
		}
		remove[fp] = true
	}
	if len(remove) == 0 {
		return &nodev1.RemoveSSHKeysResponse{}, nil
	}
	if err := s.ssh.gate.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.ssh.gate.release()
	there, err := s.authorizedKeysThere(ctx)
	if err != nil || !there {
		return &nodev1.RemoveSSHKeysResponse{}, err
	}
	data, _, err := s.readAuthorizedKeys(ctx)
	if err != nil {
		return nil, err
	}
	kept, removed := removeAuthorizedKeys(data, remove)
	if removed > 0 {
		if err := s.writeAuthorizedKeys(ctx, kept); err != nil {
			return nil, err
		}
	}
	return &nodev1.RemoveSSHKeysResponse{RemovedLines: removed}, nil
}

// validSSHFingerprint reports whether fp is a SHA-256 fingerprint as
// ssh-keygen -l prints it.
func validSSHFingerprint(fp string) bool {
	rest, ok := strings.CutPrefix(fp, "SHA256:")
	if !ok || len(rest) != base64.RawStdEncoding.EncodedLen(sha256.Size) {
		return false
	}
	// Strict: the last character has spare bits, and a fingerprint that sets
	// them would match no key.
	sum, err := base64.RawStdEncoding.Strict().DecodeString(rest)
	return err == nil && len(sum) == sha256.Size
}

// authorizedKeysThere reports whether there is an authorized_keys file. It is
// the one place that decides about symlinks: .ssh or the file being one is
// INVALID_ARGUMENT, as for AddSSHKey. sshd may follow the link, so saying that
// the key is gone would be wrong, and a link is never written through. Without
// a directory .ssh or a regular file, sshd reads no key.
func (s *Service) authorizedKeysThere(ctx context.Context) (bool, error) {
	for _, want := range []struct {
		spec string
		kind nodev1.FileType
	}{
		{sshDirSpec, nodev1.FileType_FILE_TYPE_DIRECTORY},
		{sshAuthorizedKeysSpec, nodev1.FileType_FILE_TYPE_REGULAR},
	} {
		fi, err := s.files.statFile(ctx, want.spec)
		switch {
		case status.Code(err) == codes.NotFound:
			return false, nil
		case err != nil:
			return false, err
		case fi.GetIsSymlink():
			return false, status.Errorf(codes.InvalidArgument, "%s is a symbolic link; refusing to remove keys through it", want.spec)
		case fi.GetType() != want.kind:
			return false, nil
		}
	}
	return true, nil
}

// removeAuthorizedKeys returns data without the lines whose key has a
// fingerprint in remove, and how many those were.
func removeAuthorizedKeys(data []byte, remove map[string]bool) (kept []byte, removed uint32) {
	for line := range bytes.Lines(data) {
		key, _, _, _, err := ssh.ParseAuthorizedKey(line)
		if err == nil && remove[ssh.FingerprintSHA256(key)] {
			removed++
			continue
		}
		kept = append(kept, line...)
	}
	return kept, removed
}
