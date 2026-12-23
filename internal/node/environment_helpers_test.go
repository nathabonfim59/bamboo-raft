package node

import (
	"errors"
	"io/fs"
	"os"
)

// nodeEnvPlainDir is the in-process guest's environment store without a
// tmpfs (which needs root): a plain directory, mounted once it exists. Lost
// with the VM's directory, like the RAM it stands for.
type nodeEnvPlainDir struct{}

// Mounted reports whether the store directory exists.
func (nodeEnvPlainDir) Mounted(dir string) (bool, error) {
	_, err := os.Stat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// Mount creates the store directory.
func (nodeEnvPlainDir) Mount(dir string) error { return os.Mkdir(dir, 0o755) }
