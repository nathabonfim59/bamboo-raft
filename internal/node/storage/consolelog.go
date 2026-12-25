package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const (
	// SerialLogName is a non-jailed VM's console log inside vms/<id>; a jailed
	// VM's is ConsoleLogName.
	SerialLogName = "serial.log"
	// ConsoleOldSuffix ends the name of a console log's older half
	// (console.log.1, serial.log.1).
	ConsoleOldSuffix = ".1"
)

// ConsoleLogSize returns the size of the console log name of VM id, without
// changing anything. A missing log is an error matching fs.ErrNotExist.
func (s *Store) ConsoleLogSize(id, name string) (int64, error) {
	rel, err := consoleLogPath(id, name)
	if err != nil {
		return 0, err
	}
	info, err := s.root.Lstat(rel)
	if err != nil {
		return 0, fmt.Errorf("storage: vm %s: %w", id, err)
	}
	return info.Size(), nil
}

// consoleLogPath is the path of the console log name of VM id under the data
// directory.
func consoleLogPath(id, name string) (string, error) {
	if !ids.ValidSandbox(id) {
		return "", fmt.Errorf("storage: %q is not a sandbox id", id)
	}
	if name != ConsoleLogName && name != SerialLogName {
		return "", fmt.Errorf("storage: %q is not a console log", name)
	}
	return path.Join(vmsDir, id, name), nil
}

// OpenConsoleLog opens the console log name (ConsoleLogName or SerialLogName)
// of VM id and its older half, both for reading and appending. The older half
// is created when it is missing. The log itself is created only with create:
// a jailed VM's log is a recorded inode (VMMeta.Console) that only the launch
// may make, so without create a missing log is an error matching
// fs.ErrNotExist. Neither name may be a link or anything but a regular file.
// The caller closes both files.
func (s *Store) OpenConsoleLog(id, name string, create bool) (cur, old *os.File, err error) {
	rel, err := consoleLogPath(id, name)
	if err != nil {
		return nil, nil, err
	}
	if create {
		cur, err = createAppend(s.root, rel)
	} else {
		cur, err = openChecked(s.root, rel, os.O_RDWR|os.O_APPEND, false)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("storage: vm %s: open %s: %w", id, name, err)
	}
	old, err = createAppend(s.root, rel+ConsoleOldSuffix)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("storage: vm %s: open %s: %w", id, name+ConsoleOldSuffix, err), cur.Close())
	}
	return cur, old, nil
}

// createAppend opens a regular file for reading and appending, mode 0600 when
// it has to be created. The create is exclusive, which refuses a symlink;
// without it os.Root would follow one. An existing file goes through
// openChecked.
func createAppend(root *os.Root, name string) (*os.File, error) {
	f, err := root.OpenFile(name, os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return openChecked(root, name, os.O_RDWR|os.O_APPEND, false)
	}
	return f, err
}
