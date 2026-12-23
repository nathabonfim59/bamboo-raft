package jailer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// StateDir is the directory that holds the records and the jails.
func (m *Manager) StateDir() string { return m.cfg.StateDir }

// EraseLeftovers removes the temporary record files that crashed writes left
// for sandboxID (records/<id>.json.tmp-*). It refuses, removing nothing,
// while the id still has a record, a jail directory or a cgroup: those go
// only through a release that proves the process dead, and a jail or cgroup
// without a record is not one this manager can prove.
func (m *Manager) EraseLeftovers(ctx context.Context, sandboxID string) error {
	if !ids.ValidSandbox(sandboxID) {
		return fmt.Errorf("jailer: %q is not a sandbox id", sandboxID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if rec, ok := m.records[sandboxID]; ok {
		return fmt.Errorf("jailer: %s still has a reservation (attempt %s)", sandboxID, rec.Attempt)
	}
	switch _, err := m.root.Lstat(path.Join(jailsDir, sandboxID)); {
	case err == nil:
		return fmt.Errorf("jailer: %s has a jail directory without a record; resolve it by hand", sandboxID)
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("jailer: inspect jail of %s: %w", sandboxID, err)
	}
	groups, err := m.cgroups.List()
	if err != nil {
		return err
	}
	if slices.Contains(groups, cgroupName(sandboxID)) {
		return fmt.Errorf("jailer: %s has a cgroup without a record; resolve it by hand", sandboxID)
	}
	dir, err := m.root.Open(recordsDir)
	if err != nil {
		return fmt.Errorf("jailer: open records: %w", err)
	}
	names, readErr := dir.Readdirnames(-1)
	if err := errors.Join(readErr, dir.Close()); err != nil {
		return fmt.Errorf("jailer: read records: %w", err)
	}
	removed := false
	for _, name := range names {
		if !strings.HasPrefix(name, sandboxID+".json.tmp-") {
			continue
		}
		// Remove unlinks the name: a symlink is never followed.
		if err := m.root.Remove(path.Join(recordsDir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("jailer: remove a temporary record of %s: %w", sandboxID, err)
		}
		removed = true
	}
	if removed {
		return syncDirectory(m.root, recordsDir)
	}
	return nil
}

// CgroupExists reports whether the cgroup of sandboxID exists, read again
// from the cgroup tree.
func (m *Manager) CgroupExists(sandboxID string) (bool, error) {
	if !ids.ValidSandbox(sandboxID) {
		return false, fmt.Errorf("jailer: %q is not a sandbox id", sandboxID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return false, ErrClosed
	}
	groups, err := m.cgroups.List()
	if err != nil {
		return false, err
	}
	return slices.Contains(groups, cgroupName(sandboxID)), nil
}
