package storage

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// The node-wide recent-manifests file (D14), in phase2/ next to the fleece
// templates: the manifest keys this node restored or wrote recently, most
// recent first. It is advisory (it suggests which chunks the local cache may
// hold), so a file that cannot be trusted is dropped and replaced, never
// repaired.
const (
	// MaxRecentManifests bounds the recent manifests the node keeps, the
	// contract limit of InfoResponse.recent_manifests.
	MaxRecentManifests = 64
	// recentManifestsName is the file under [phase2Dir].
	recentManifestsName = "recent-manifests.json"
	// recentManifestsSchema is the file's schema version. Version 1 had no
	// sandbox per key; such a file is read as an empty list.
	recentManifestsSchema = 2
	// recentManifestsMaxSize bounds the file; 64 keys are far smaller.
	recentManifestsMaxSize = 64 << 10
)

// RecentManifest is one entry of the recent manifests: a manifest key and the
// sandbox that noted it last, whose erase removes the entry.
type RecentManifest struct {
	Key     string `json:"key"`
	Sandbox string `json:"sandbox"`
}

// recentManifestsFile is the encoded recent-manifests.json: the schema
// version and the entries, most recent first.
type recentManifestsFile struct {
	Version   int              `json:"version"`
	Manifests []RecentManifest `json:"manifests"`
}

// recentManifestsPath is the file's path relative to the data root.
func recentManifestsPath() string { return path.Join(phase2Dir, recentManifestsName) }

// ReadRecentManifests returns the manifests this node restored or wrote
// recently, most recent first. A missing file, or one of schema version 1,
// is an empty list; a file that does not decode, has an unknown member, more
// than [MaxRecentManifests] entries, a key that is not a manifest key or a
// sandbox that is not a sandbox id is an error the caller logs: the node
// keeps running with an empty list and overwrites the file on its next note.
func (s *Store) ReadRecentManifests() ([]RecentManifest, error) {
	raw, err := s.readRecentManifestsFile()
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, nil
	}
	var version struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(raw, &version); err == nil && version.Version == 1 {
		return nil, nil
	}
	var st recentManifestsFile
	if err := json.Unmarshal(raw, &st, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("storage: %s: %w", recentManifestsPath(), err)
	}
	if st.Version != recentManifestsSchema {
		return nil, fmt.Errorf("storage: %s version %d, want %d", recentManifestsPath(), st.Version, recentManifestsSchema)
	}
	if len(st.Manifests) > MaxRecentManifests {
		return nil, fmt.Errorf("storage: %s has %d keys, at most %d", recentManifestsPath(), len(st.Manifests), MaxRecentManifests)
	}
	if err := checkRecentKeys(st.Manifests); err != nil {
		return nil, fmt.Errorf("storage: %s: %w", recentManifestsPath(), err)
	}
	return st.Manifests, nil
}

// checkRecentKeys checks every key is a manifest key and appears once (the
// contract's recent manifests list has no repeats) and every sandbox is a
// sandbox id.
func checkRecentKeys(entries []RecentManifest) error {
	seen := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		if _, _, err := snapformat.ParseManifestKey(e.Key); err != nil {
			return err
		}
		if _, dup := seen[e.Key]; dup {
			return fmt.Errorf("manifest key %q repeats", e.Key)
		}
		if !ids.ValidSandbox(e.Sandbox) {
			return fmt.Errorf("manifest key %q has no valid sandbox", e.Key)
		}
		seen[e.Key] = struct{}{}
	}
	return nil
}

// readRecentManifestsFile reads phase2/recent-manifests.json without
// following a symlink, at most [recentManifestsMaxSize] bytes. A missing file
// returns nil, nil.
func (s *Store) readRecentManifestsFile() ([]byte, error) {
	rel := recentManifestsPath()
	f, err := s.root.OpenFile(rel, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", rel, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("storage: stat %s: %w", rel, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("storage: %s is not a regular file", rel)
	}
	if info.Size() > recentManifestsMaxSize {
		return nil, fmt.Errorf("storage: %s is %d bytes, over %d", rel, info.Size(), recentManifestsMaxSize)
	}
	raw := make([]byte, info.Size())
	if _, err := f.ReadAt(raw, 0); err != nil && info.Size() > 0 {
		return nil, fmt.Errorf("storage: read %s: %w", rel, err)
	}
	return raw, nil
}

// WriteRecentManifests replaces phase2/recent-manifests.json with keys, most
// recent first. The file is written atomically and mode 0600, like every
// other store file; a temporary file a crash left is replaced. Every key must
// be a manifest key, every sandbox a sandbox id, and at most
// [MaxRecentManifests] are accepted.
func (s *Store) WriteRecentManifests(keys []RecentManifest) error {
	if len(keys) > MaxRecentManifests {
		return fmt.Errorf("storage: recent manifests has %d keys, at most %d", len(keys), MaxRecentManifests)
	}
	if err := checkRecentKeys(keys); err != nil {
		return fmt.Errorf("storage: recent manifests: %w", err)
	}
	raw, err := json.Marshal(recentManifestsFile{Version: recentManifestsSchema, Manifests: keys})
	if err != nil {
		return fmt.Errorf("storage: encode %s: %w", recentManifestsPath(), err)
	}
	// phase2/ is created lazily by the fleece templates; creating it here
	// keeps the file's first write independent of any snapshot.
	if err := s.root.Mkdir(phase2Dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("storage: create %s: %w", phase2Dir, err)
	}
	root, err := s.root.OpenRoot(phase2Dir)
	if err != nil {
		return fmt.Errorf("storage: open %s: %w", phase2Dir, err)
	}
	defer root.Close()
	if err := s.writeFileAtomic(root, recentManifestsName, raw); err != nil {
		return fmt.Errorf("storage: recent manifests: %w", err)
	}
	return nil
}
