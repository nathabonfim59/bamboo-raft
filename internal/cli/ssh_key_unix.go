//go:build !windows

package cli

import (
	"io/fs"
	"os"
	"syscall"
)

// sshKeyOpenFlags makes opening the managed key fail on a symlink (ELOOP) and
// return instead of blocking on a FIFO.
const sshKeyOpenFlags = syscall.O_NOFOLLOW | syscall.O_NONBLOCK

// sshKeyHasModeBits reports that the platform has Unix permission bits, so a
// permissive key can be repaired to 0600.
const sshKeyHasModeBits = true

// refuseSSHKeySymlink is a no-op on Unix: sshKeyOpenFlags already refuses a
// symlink at open time, without a separate check that could race.
func refuseSSHKeySymlink(*os.Root) error { return nil }

// sshKeyOwnedByCurrentUser reports whether the file's owner is the effective
// user.
func sshKeyOwnedByCurrentUser(info fs.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(stat.Uid) == os.Geteuid()
}

// sshKeySingleLink reports whether the file has exactly one name, so changing
// its mode cannot change another path.
func sshKeySingleLink(info fs.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Nlink == 1
}
