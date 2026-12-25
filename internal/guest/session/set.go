// Package session holds the two halves of a guest environment that run
// outside the guest agent: the reader of the environment store, which the
// agent shares, and the wrapper sshd runs for every SSH session.
//
// The store is a directory in guest RAM (a tmpfs at [DefaultDir]) that only
// root writes. Each applied revision is one directory, built completely and
// then published by one rename of the "current" symlink:
//
//	current -> rev-7-K3J...     the revision in force
//	applying -> broken          only while the agent applies a revision
//	rev-7-K3J.../manifest       what the set holds: names and sizes, no values
//	rev-7-K3J.../env            NAME=value entries, each ending in NUL
//	rev-7-K3J.../env.sh         the same for /etc/profile.d
//	rev-7-K3J.../files/...      the secret files, owned by the sandbox user
//
// A "current" that points to [BrokenTarget] says that an apply failed: there
// was an environment, and nothing of it can be used.
package session

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Names inside the store.
const (
	// DefaultDir is where the guest agent mounts the store.
	DefaultDir = "/run/bbraft/env"
	// CurrentLink names the symlink to the revision in force.
	CurrentLink = "current"
	// BrokenTarget is what CurrentLink points to after a failed apply. No
	// entry of that name ever exists.
	BrokenTarget = "broken"
	// ManifestFile, EnvFile and ShellFile are the files of a revision, and
	// FilesDir is the directory with its secret files.
	ManifestFile = "manifest"
	EnvFile      = "env"
	ShellFile    = "env.sh"
	FilesDir     = "files"
)

const (
	// maxManifest bounds reading a manifest: 1024 names and 128 paths, whose
	// lengths the agent limits, stay far below it.
	maxManifest = 8 << 20
	// maxEnv bounds reading a set's variables (1 MiB plus separators).
	maxEnv = 2 << 20
	// loadTimeout bounds how long Load follows a store that keeps changing.
	loadTimeout = 5 * time.Second
	// loadPause is how long Load waits before it starts again.
	loadPause = 2 * time.Millisecond
)

// ErrBroken is returned by [Load] for a set that exists and can't be used as a
// whole. Errors that wrap it name no variable and quote no value.
var ErrBroken = errors.New("the sandbox environment is incomplete")

// Manifest describes a revision without any value in it. It is written last,
// so a revision that has one was built completely; [Load] also checks the
// variables against it. The secret files belong to the user, who may have
// edited them since: their sizes are those that were applied.
type Manifest struct {
	Revision       uint64  `json:"revision"`
	GitCredentials bool    `json:"gitCredentials"`
	Vars           []Entry `json:"vars"`
	Files          []Entry `json:"files"`
	Skipped        []Skip  `json:"skipped"`
	// Wiped says that applying the revision removed the creator's logins.
	Wiped bool `json:"wiped,omitzero"`
}

// Entry is a variable (its name) or a secret file (its path under the home
// directory) and the size of its value.
type Entry struct {
	Name string `json:"name"`
	Size int    `json:"size"`
}

// Skip is a path that was not used, with its nodev1.SkipReason.
type Skip struct {
	Path   string `json:"path"`
	Reason int32  `json:"reason"`
}

// Set is one complete revision.
type Set struct {
	Manifest Manifest
	// Env holds the variables as NAME=value, sorted by name.
	Env []string
}

var namePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ValidName reports whether name can be a variable of an environment.
func ValidName(name string) bool { return namePattern.MatchString(name) }

// Load reads the set in force from the store at dir. It returns nil and no
// error when there is none, and an error wrapping [ErrBroken] when there is
// one that can't be used. It reads one revision through one open directory and
// starts again when another was published meanwhile, so the result is never a
// mix, and never a set that was already withdrawn when Load looked last.
func Load(dir string) (*Set, error) {
	deadline := time.Now().Add(loadTimeout)
	current := filepath.Join(dir, CurrentLink)
	for {
		target, err := os.Readlink(current)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, broken("its current revision is unreadable")
		}
		set, loadErr := loadRevision(dir, target)
		if again, err := os.Readlink(current); err == nil && again == target {
			return set, loadErr
		}
		if time.Now().After(deadline) {
			return nil, broken("it keeps changing")
		}
		time.Sleep(loadPause)
	}
}

func broken(why string) error { return fmt.Errorf("%w: %s", ErrBroken, why) }

// loadRevision reads the revision directory target in dir.
func loadRevision(dir, target string) (*Set, error) {
	if target == BrokenTarget {
		return nil, broken("applying it failed")
	}
	if target != filepath.Base(target) || target == "." || target == ".." {
		return nil, broken("its current revision is not in the store")
	}
	root, err := os.OpenRoot(filepath.Join(dir, target))
	if err != nil {
		return nil, broken("its directory is unreadable")
	}
	defer root.Close()
	raw, err := readBounded(root, ManifestFile, maxManifest)
	if err != nil {
		return nil, broken("its manifest is unreadable")
	}
	set := &Set{}
	if err := json.Unmarshal(raw, &set.Manifest); err != nil || set.Manifest.Revision == 0 {
		return nil, broken("its manifest is malformed")
	}
	raw, err = readBounded(root, EnvFile, maxEnv)
	if err != nil {
		return nil, broken("its variables are unreadable")
	}
	for _, v := range set.Manifest.Vars {
		entry, rest, ok := bytes.Cut(raw, []byte{0})
		name, value, isVar := strings.Cut(string(entry), "=")
		if !ok || !isVar || name != v.Name || len(value) != v.Size || !ValidName(name) {
			return nil, broken("its variables don't match the manifest")
		}
		set.Env = append(set.Env, string(entry))
		raw = rest
	}
	if len(raw) > 0 {
		return nil, broken("its variables don't match the manifest")
	}
	return set, nil
}

// readBounded reads a whole file of at most limit bytes.
func readBounded(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err == nil && int64(len(data)) > limit {
		err = errors.New("file too large")
	}
	return data, err
}
