package memhelper

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
)

const (
	keyDirMode  = 0o700
	keyFileMode = 0o600
	keyName     = "node-key"
)

var errNoKeyFile = errors.New("no key file")

// doKeygen makes the node's key pair if it is missing, or reads it, and
// returns only the public half and its id. A key file that exists but is
// not a valid key, or has another owner or mode, is CodeInternal: it is
// never overwritten.
func doKeygen(dataDir string) status {
	dir, err := openKeyDir(dataDir, true)
	if err != nil {
		return fail(CodeInternal, "%v", err)
	}
	defer closeFiles(dir)
	private, err := readKeyAt(dir)
	if errors.Is(err, errNoKeyFile) {
		private, err = createKeyAt(dir)
	}
	if err != nil {
		return fail(CodeInternal, "%v", err)
	}
	defer clear(private)
	public, err := memkey.PublicKey(private)
	if err != nil {
		return fail(CodeInternal, "the key file holds no valid key")
	}
	return status{OK: true, PublicKey: public, KeyID: memkey.KeyID(public)}
}

// readKeyFile reads the private key of the node in dataDir: errNoKeyFile
// when the directory or the file is missing.
func readKeyFile(dataDir string) ([]byte, error) {
	dir, err := openKeyDir(dataDir, false)
	if err != nil {
		return nil, err
	}
	defer closeFiles(dir)
	return readKeyAt(dir)
}

// openKeyDir opens <dataDir>/memory without following a symlink, making it
// (0700) when create is set, and checks it is a directory owned by this
// process's uid with no group or other access.
func openKeyDir(dataDir string, create bool) (*os.File, error) {
	if dataDir == "" || !filepath.IsAbs(dataDir) {
		return nil, errors.New("the data directory must be an absolute path")
	}
	path := filepath.Join(dataDir, filepath.Dir(KeyFile))
	if create {
		if err := os.Mkdir(path, keyDirMode); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("make the key directory: %w", err)
		}
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) && !create {
			return nil, errNoKeyFile
		}
		return nil, fmt.Errorf("open the key directory %s: %w", path, err)
	}
	dir := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		closeFiles(dir)
		return nil, fmt.Errorf("stat the key directory: %w", err)
	}
	if int(st.Uid) != os.Geteuid() || st.Mode&0o077 != 0 {
		closeFiles(dir)
		return nil, fmt.Errorf("the key directory %s has another owner or allows group or other access", path)
	}
	return dir, nil
}

// readKeyAt reads keyName in dir: errNoKeyFile when it is missing; an error
// for a symlink, a file of another owner, a mode other than 0600 or a size
// other than memkey.PrivateKeySize.
func readKeyAt(dir *os.File) ([]byte, error) {
	fd, err := unix.Openat(int(dir.Fd()), keyName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, errNoKeyFile
		}
		return nil, fmt.Errorf("open the key file: %w", err)
	}
	f := os.NewFile(uintptr(fd), keyName)
	defer closeFiles(f)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, fmt.Errorf("stat the key file: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, errors.New("the key file is not a regular file")
	}
	if int(st.Uid) != os.Geteuid() || st.Mode&0o7777 != keyFileMode {
		return nil, errors.New("the key file has another owner or a mode other than 0600")
	}
	buf := make([]byte, memkey.PrivateKeySize+1)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		clear(buf)
		return nil, fmt.Errorf("read the key file: %w", err)
	}
	if n != memkey.PrivateKeySize {
		clear(buf)
		return nil, errors.New("the key file holds no valid key")
	}
	return buf[:n], nil
}

// createKeyAt makes a key pair and stores the private half as keyName in dir:
// a temporary file, fsync, a rename that never replaces an existing file,
// fsync of the directory. When another helper stored one first, that one is
// read and returned.
func createKeyAt(dir *os.File) ([]byte, error) {
	private, _, err := memkey.GenerateKey()
	if err != nil {
		return nil, err
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		clear(private)
		return nil, fmt.Errorf("temporary name: %w", err)
	}
	tmp := keyName + ".tmp-" + hex.EncodeToString(suffix[:])
	dfd := int(dir.Fd())
	fd, err := unix.Openat(dfd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, keyFileMode)
	if err != nil {
		clear(private)
		return nil, fmt.Errorf("create the key file: %w", err)
	}
	f := os.NewFile(uintptr(fd), tmp)
	werr := writeAndSync(f, private)
	closeFiles(f)
	if werr == nil {
		// The umask may have narrowed the mode; set it exactly.
		werr = unix.Fchmodat(dfd, tmp, keyFileMode, 0)
	}
	if werr == nil {
		werr = unix.Renameat2(dfd, tmp, dfd, keyName, unix.RENAME_NOREPLACE)
		if errors.Is(werr, unix.EEXIST) {
			_ = unix.Unlinkat(dfd, tmp, 0)
			clear(private)
			return readKeyAt(dir)
		}
	}
	if werr != nil {
		_ = unix.Unlinkat(dfd, tmp, 0)
		clear(private)
		return nil, fmt.Errorf("store the key file: %w", werr)
	}
	if err := unix.Fsync(dfd); err != nil {
		clear(private)
		return nil, fmt.Errorf("sync the key directory: %w", err)
	}
	return private, nil
}

func writeAndSync(f *os.File, b []byte) error {
	if _, err := f.Write(b); err != nil {
		return err
	}
	return f.Sync()
}
