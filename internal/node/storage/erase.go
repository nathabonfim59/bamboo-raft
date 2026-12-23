package storage

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// removingDir holds directories set aside for removal. A directory is renamed
// here in one step before anything inside it is removed, so a crash never
// leaves a half-removed vms/<id> for the next start to read as a corrupt VM.
// Names are "<id>-<unix>-<hex>", as under orphans/. Nothing at start reads
// it; the erase of the id removes what a crash left.
const removingDir = "removing"

// Copy is one copy of a sandbox's files on the node: vms/<id>, a quarantined
// orphans/<id>-*, or a removing/<id>-* that a crash left half removed.
type Copy struct {
	dir, name string
}

// String is the copy's path below the data directory.
func (c Copy) String() string { return path.Join(c.dir, c.name) }

// Kind names the copy for an operator: "vm directory" or "copy".
func (c Copy) Kind() string {
	if c.dir == vmsDir {
		return "vm directory"
	}
	return "copy"
}

// Copies lists the copies of sandbox id. Only names that are the id, or
// begin with the id and a dash, count: bx_a is not bx_ab-1. A name under
// orphans/ or removing/ that names no valid sandbox id is returned in
// unparseable and left alone.
func (s *Store) Copies(id string) (copies []Copy, unparseable []string, err error) {
	if !ids.ValidSandbox(id) {
		return nil, nil, fmt.Errorf("storage: %q is not a sandbox id", id)
	}
	switch _, err := s.root.Lstat(path.Join(vmsDir, id)); {
	case err == nil:
		copies = append(copies, Copy{vmsDir, id})
	case !errors.Is(err, fs.ErrNotExist):
		return nil, nil, fmt.Errorf("storage: copies of %s: %w", id, err)
	}
	for _, dir := range []string{orphansDir, removingDir} {
		names, err := s.listNames(dir)
		if err != nil {
			return nil, nil, fmt.Errorf("storage: copies of %s: %w", id, err)
		}
		for _, name := range names {
			owner, _, _ := strings.Cut(name, "-")
			switch {
			case owner == id:
				copies = append(copies, Copy{dir, name})
			case !ids.ValidSandbox(owner):
				unparseable = append(unparseable, path.Join(dir, name))
			}
		}
	}
	return copies, unparseable, nil
}

// listNames returns the names in a directory of the data root. A missing
// directory is empty.
func (s *Store) listNames(dir string) ([]string, error) {
	d, err := s.root.Open(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	names, readErr := d.Readdirnames(-1)
	if err := errors.Join(readErr, d.Close()); err != nil {
		return nil, err
	}
	return names, nil
}

// RemoveCopy removes one copy and syncs its parent directory. A symlink is
// removed, never followed. vms/<id> is set aside under removing/ first. A
// copy that a jailed tool still holds is left in place and the error wraps
// [ErrToolRetained]. A copy that is already gone is success. The caller has
// proven that no process uses it.
func (s *Store) RemoveCopy(ctx context.Context, c Copy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	owner, _, _ := strings.Cut(c.name, "-")
	if !ids.ValidSandbox(owner) || (c.dir == vmsDir && c.name != owner) ||
		(c.dir != vmsDir && c.dir != orphansDir && c.dir != removingDir) {
		return fmt.Errorf("storage: %s is not a copy of a sandbox", c)
	}
	if s.dirHeld(c.String()) {
		return fmt.Errorf("storage: %s: a jailed tool still holds it: %w", c, ErrToolRetained)
	}
	if c.dir == vmsDir {
		aside, err := s.setAside(owner)
		if err != nil || aside == "" {
			return err
		}
		c = Copy{removingDir, aside}
	}
	if err := s.root.RemoveAll(c.String()); err != nil {
		return fmt.Errorf("storage: remove %s: %w", c, err)
	}
	if err := syncDir(s.root, c.dir); err != nil {
		return fmt.Errorf("storage: remove %s: %w", c, err)
	}
	return nil
}

// dirHeld is treeHeld for a directory. Anything else (a symlink, a file) is
// never walked: its name is removed, not what it points to.
func (s *Store) dirHeld(rel string) bool {
	info, err := s.root.Lstat(rel)
	if errors.Is(err, fs.ErrNotExist) || (err == nil && !info.IsDir()) {
		return false
	}
	return err != nil || s.treeHeld(rel)
}

// setAside renames vms/<id> to removing/<id>-<unix>-<hex> and syncs both
// directories. It returns the new name, or "" when vms/<id> does not exist.
func (s *Store) setAside(id string) (string, error) {
	if err := s.root.Mkdir(removingDir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("storage: create %s: %w", removingDir, err)
	}
	name := fmt.Sprintf("%s-%d-%s", id, time.Now().Unix(), randomSuffix())
	err := s.root.Rename(path.Join(vmsDir, id), path.Join(removingDir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("storage: set vm %s aside: %w", id, err)
	}
	if err := errors.Join(syncDir(s.root, vmsDir), syncDir(s.root, removingDir)); err != nil {
		return name, fmt.Errorf("storage: set vm %s aside: %w", id, err)
	}
	return name, nil
}

// StageInfo is one snapshot stage: Key is its directory name, Source the
// sandbox its snapshot.json names, "" when that can't be read.
type StageInfo struct {
	Key    string
	Source string
}

// Stages lists the snapshot stages. A stage is a SaveSnapshot that is
// running or that a failure or a crash abandoned; foreign names are skipped.
func (s *Store) Stages() ([]StageInfo, error) {
	names, err := s.listNames(snapshotStagingDir)
	if err != nil {
		return nil, fmt.Errorf("storage: list snapshot stages: %w", err)
	}
	var stages []StageInfo
	for _, key := range names {
		if !validSnapshotKey(key) {
			continue
		}
		stages = append(stages, StageInfo{Key: key, Source: s.stageSource(key)})
	}
	return stages, nil
}

// stageSource is the source sandbox a stage's snapshot.json names, or "".
func (s *Store) stageSource(key string) string {
	f, err := openNoFollow(s.root, path.Join(snapshotStagingDir, key, snapshotManifestName))
	if err != nil {
		return ""
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, 1<<20))
	if errors.Join(readErr, f.Close()) != nil {
		return ""
	}
	var meta SnapshotMeta
	if json.Unmarshal(raw, &meta) != nil || !ids.ValidSandbox(meta.SourceSandboxID) {
		return ""
	}
	return meta.SourceSandboxID
}

// RemoveStage removes the snapshot stage key and syncs the staging
// directory. A stage that a jailed tool still holds stays and the error
// wraps [ErrToolRetained]. A stage that is gone is success. The caller makes
// sure that no SaveSnapshot owns it.
func (s *Store) RemoveStage(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !validSnapshotKey(key) {
		return fmt.Errorf("storage: %q is not a snapshot stage", key)
	}
	rel := path.Join(snapshotStagingDir, key)
	if s.dirHeld(rel) {
		return fmt.Errorf("storage: snapshot stage: a jailed tool still holds it: %w", ErrToolRetained)
	}
	if err := s.root.RemoveAll(rel); err != nil {
		return fmt.Errorf("storage: remove snapshot stage: %w", err)
	}
	return s.cfg.Snapshots.SyncDir(s.root, snapshotStagingDir)
}
