//go:build windows

package cli

import (
	"io/fs"
	"os"
)

// sshKeyOpenFlags is empty on Windows, which has neither O_NOFOLLOW nor FIFOs
// in the file system; refuseSSHKeySymlink covers symlinks instead.
const sshKeyOpenFlags = 0

// sshKeyHasModeBits is false: Windows has no Unix permission bits. The key is
// created inside the user's profile, whose ACL already keeps other users out,
// and OpenSSH for Windows checks that ACL itself.
const sshKeyHasModeBits = false

// refuseSSHKeySymlink refuses a managed key name that is a symlink or any
// other non-regular file, before it is opened.
func refuseSSHKeySymlink(root *os.Root) error {
	info, err := root.Lstat(sshKeyFileName)
	if err != nil {
		return nil // a missing key is handled by the open that follows
	}
	if !info.Mode().IsRegular() {
		return sshKeyInvalid("existing ssh key path is not a regular file")
	}
	return nil
}

// sshKeyOwnedByCurrentUser accepts the file: Windows ownership is an ACL on
// the user's profile directory, not a uid on the file (see sshKeyHasModeBits).
func sshKeyOwnedByCurrentUser(fs.FileInfo) bool { return true }

// sshKeySingleLink is never consulted on Windows, where the key's mode is not
// repaired; it answers true for completeness.
func sshKeySingleLink(fs.FileInfo) bool { return true }
