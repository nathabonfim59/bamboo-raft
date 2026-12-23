package guest

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

// EnvMounter provides the unswapped tmpfs of the environment store. The real
// implementation needs root; tests inject one that uses a plain directory.
type EnvMounter interface {
	// Mounted reports whether the store's own filesystem is mounted at dir. A
	// filesystem there that is not the store's is an error.
	Mounted(dir string) (bool, error)
	// Mount mounts a new, empty store at dir, creating the directory.
	Mount(dir string) error
}

const (
	// envMountSource names the store's tmpfs in mountinfo.
	envMountSource = "bbraft-env"
	// envMountSize holds two of the largest revisions (variables twice, the
	// second time quoted for the shell, and the secret files) with room to
	// spare.
	envMountSize = "32m"
	// envMountInodes holds two revisions of 128 files the same way.
	envMountInodes = "4096"
)

// tmpfsMounter mounts the real store.
type tmpfsMounter struct{}

// Mount implements [EnvMounter]. A kernel that refuses noswap fails the
// mount: the store never falls back to memory that can reach a swap device.
func (tmpfsMounter) Mount(dir string) error {
	parent := filepath.Dir(dir)
	if _, err := os.Stat(parent); errors.Is(err, fs.ErrNotExist) {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return err
		}
		// The umask must not keep the sandbox user out.
		if err := os.Chmod(parent, 0o755); err != nil {
			return err
		}
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	err := unix.Mount(envMountSource, dir, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV,
		"noswap,mode=0755,uid=0,gid=0,size="+envMountSize+",nr_inodes="+envMountInodes)
	if err != nil {
		return fmt.Errorf("mount an unswapped tmpfs at %s: %w", dir, err)
	}
	return nil
}

// Mounted implements [EnvMounter].
func (tmpfsMounter) Mounted(dir string) (bool, error) {
	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	mounted, err := envMountInfo(string(info), dir)
	if err != nil || !mounted {
		return false, err
	}
	var st unix.Stat_t
	if err := unix.Lstat(dir, &st); err != nil {
		return false, err
	}
	if st.Uid != 0 || st.Gid != 0 || st.Mode != unix.S_IFDIR|0o755 {
		return false, fmt.Errorf("the filesystem at %s is not owned by root with mode 0755", dir)
	}
	return true, nil
}

// envMountInfo looks dir up in the text of mountinfo(5). The last mount on a
// path is the visible one.
func envMountInfo(info, dir string) (bool, error) {
	var found []string
	for line := range strings.Lines(info) {
		if f := strings.Fields(line); len(f) > 4 && f[4] == dir {
			found = f
		}
	}
	if found == nil {
		return false, nil
	}
	sep := slices.Index(found, "-")
	if sep < 6 || len(found) < sep+4 {
		return false, fmt.Errorf("malformed mountinfo line for %s", dir)
	}
	options := strings.Split(found[5], ",")
	super := strings.Split(found[sep+3], ",")
	if found[sep+1] != "tmpfs" || found[sep+2] != envMountSource || !slices.Contains(super, "noswap") ||
		!slices.Contains(options, "nosuid") || !slices.Contains(options, "nodev") {
		return false, fmt.Errorf("the filesystem at %s is not the environment store", dir)
	}
	return true, nil
}
