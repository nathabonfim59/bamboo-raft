package storage

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"syscall"
)

// The chunk cache's epoch (node.proto: DropChunks), in a file of its own in
// the data directory, beside the cache: a node without a cache records it too.
const (
	chunkEpochName   = "chunk-epoch.json"
	chunkEpochSchema = 1
	// chunkEpochMaxSize bounds the file; it holds two numbers.
	chunkEpochMaxSize = 4 << 10
)

type chunkEpochFile struct {
	Version int `json:"version"`
	// Epoch is a pointer so that a file without it is an error, not 0.
	Epoch *uint64 `json:"epoch"`
}

// ReadChunkEpoch returns the last epoch WriteChunkEpoch recorded, 0 when there
// is no file. A file that can't be read or understood is an error: the epoch
// is unknown then, and nothing may be concluded from it.
func (s *Store) ReadChunkEpoch() (uint64, error) {
	info, err := s.root.Lstat(chunkEpochName)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("storage: chunk epoch: %w", err)
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("storage: %s is not a regular file", chunkEpochName)
	}
	f, err := s.root.OpenFile(chunkEpochName, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return 0, fmt.Errorf("storage: chunk epoch: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, chunkEpochMaxSize+1))
	if err != nil {
		return 0, fmt.Errorf("storage: read %s: %w", chunkEpochName, err)
	}
	if len(raw) > chunkEpochMaxSize {
		return 0, fmt.Errorf("storage: %s is over %d bytes", chunkEpochName, chunkEpochMaxSize)
	}
	var st chunkEpochFile
	if err := json.Unmarshal(raw, &st, json.RejectUnknownMembers(true)); err != nil {
		return 0, fmt.Errorf("storage: %s: %w", chunkEpochName, err)
	}
	if st.Version != chunkEpochSchema || st.Epoch == nil {
		return 0, fmt.Errorf("storage: %s has version %d or no epoch, want version %d with one", chunkEpochName, st.Version, chunkEpochSchema)
	}
	return *st.Epoch, nil
}

// WriteChunkEpoch records epoch durably. The caller has made what it stands
// for durable before.
func (s *Store) WriteChunkEpoch(epoch uint64) error {
	raw, err := json.Marshal(chunkEpochFile{Version: chunkEpochSchema, Epoch: &epoch})
	if err != nil {
		return fmt.Errorf("storage: encode %s: %w", chunkEpochName, err)
	}
	if err := s.writeFileAtomic(s.root, chunkEpochName, raw); err != nil {
		return fmt.Errorf("storage: chunk epoch: %w", err)
	}
	return nil
}
