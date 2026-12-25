package guest

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"path"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Limits of ApplyEnvironment (node.proto).
const (
	maxEnvVars         = 1024
	maxEnvVarBytes     = 128<<10 - 2 // name plus value: one execve string with '=' and NUL
	maxEnvBytes        = 1 << 20
	maxSecretFiles     = 128
	maxSecretFileBytes = 2 << 20 // all contents together
	maxSecretPath      = 1024
	maxScrubPaths      = 256
)

// checkEnvironment validates a request. Its errors quote nothing of the
// request but valid variable names: a name that is not one may be a misplaced
// value.
func checkEnvironment(req *guestv1.ApplyEnvironmentRequest) error {
	bad := func(format string, args ...any) error {
		return status.Errorf(codes.InvalidArgument, "ApplyEnvironment: "+format, args...)
	}
	if req.GetRevision() == 0 {
		return bad("revision is required")
	}
	if n := len(req.GetEnv()); n > maxEnvVars {
		return bad("%d variables, at most %d", n, maxEnvVars)
	}
	total := 0
	for k, v := range req.GetEnv() {
		if !session.ValidName(k) {
			return bad("a variable has a bad name")
		}
		if strings.ContainsRune(v, 0) {
			return bad("a variable contains NUL")
		}
		if len(k)+len(v) > maxEnvVarBytes {
			return bad("a variable is larger than %d bytes", maxEnvVarBytes)
		}
		total += len(k) + len(v)
	}
	if total > maxEnvBytes {
		return bad("variables of %d bytes together, at most %d", total, maxEnvBytes)
	}
	if n := len(req.GetFiles()); n > maxSecretFiles {
		return bad("%d files, at most %d", n, maxSecretFiles)
	}
	total = 0
	seen := map[string]bool{}
	for i, f := range req.GetFiles() {
		p := path.Clean(f.GetPath())
		if seen[p] {
			return bad("the path of file %d is there twice", i)
		}
		seen[p] = true
		if f.GetMode() > 0o777 {
			return bad("mode %#o is above 0777", f.GetMode())
		}
		total += len(f.GetContents())
	}
	if total > maxSecretFileBytes {
		return bad("files of %d bytes together, at most %d", total, maxSecretFileBytes)
	}
	if n := len(req.GetScrubPaths()); n > maxScrubPaths {
		return bad("%d scrub_paths, at most %d", n, maxScrubPaths)
	}
	if len(req.GetScrubPaths()) > 0 && !req.GetScrub() {
		return bad("scrub_paths needs scrub")
	}
	return nil
}

// checkSecretPath checks a path's text: UNSPECIFIED means it can be used.
func checkSecretPath(p string) nodev1.SkipReason {
	c := path.Clean(p)
	switch {
	case p == "" || len(p) > maxSecretPath || strings.ContainsRune(p, 0) || c == ".",
		slices.ContainsFunc(strings.Split(c, "/"), func(name string) bool { return len(name) > maxNameLen }):
		return nodev1.SkipReason_SKIP_REASON_INVALID
	case path.IsAbs(p):
		return nodev1.SkipReason_SKIP_REASON_ABSOLUTE
	case c == ".." || strings.HasPrefix(c, "../"):
		return nodev1.SkipReason_SKIP_REASON_ESCAPES
	}
	return nodev1.SkipReason_SKIP_REASON_UNSPECIFIED
}

// envDigestKeySize is the size of the random key in front of a digest.
const envDigestKeySize = 32

// newEnvDigest returns a digest of what a repeated revision must not change
// (env, files, git_credentials; not a scrub or a wipe), keyed with fresh random bytes it starts with.
// It lets the store recognize the same request without a copy of it, also
// after the user edited a secret file. Only root can read it.
func newEnvDigest(req *guestv1.ApplyEnvironmentRequest) []byte {
	key := make([]byte, envDigestKeySize)
	rand.Read(key) // never fails
	return envDigest(key, req)
}

// matchesEnvDigest reports whether digest is of req's content.
func matchesEnvDigest(digest []byte, req *guestv1.ApplyEnvironmentRequest) bool {
	return len(digest) == envDigestKeySize+sha256.Size && hmac.Equal(digest, envDigest(digest[:envDigestKeySize], req))
}

func envDigest(key []byte, req *guestv1.ApplyEnvironmentRequest) []byte {
	mac := hmac.New(sha256.New, key)
	number := func(n uint64) { mac.Write(binary.BigEndian.AppendUint64(nil, n)) }
	text := func(s string) { number(uint64(len(s))); mac.Write([]byte(s)) }
	number(uint64(len(req.GetEnv())))
	for _, k := range slices.Sorted(maps.Keys(req.GetEnv())) {
		text(k)
		text(req.GetEnv()[k])
	}
	number(uint64(len(req.GetFiles())))
	for _, f := range req.GetFiles() {
		text(f.GetPath())
		number(uint64(f.GetMode()))
		number(uint64(len(f.GetContents())))
		mac.Write(f.GetContents())
	}
	if req.GetGitCredentials() {
		number(1)
	} else {
		number(0)
	}
	return mac.Sum(slices.Clone(key))
}
