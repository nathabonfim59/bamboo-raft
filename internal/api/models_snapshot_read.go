package api

// The answers of the snapshot reads: tree and download. The files route answers
// bytes.

// Types of the snapshot reads' answers.
const (
	TypeSnapshotTree     = "snapshot.tree"
	TypeSnapshotDownload = "snapshot.download"
)

// SnapshotEntryKind is what a tree entry is.
type SnapshotEntryKind string

// The kinds of a tree entry.
const (
	SnapshotEntryFile    SnapshotEntryKind = "file"
	SnapshotEntryDir     SnapshotEntryKind = "dir"
	SnapshotEntrySymlink SnapshotEntryKind = "symlink"
)

// Reasons of a snapshot that no node can read: the tree's reason and the files
// route's error.details.reason.
const (
	// SnapshotReasonInspector: no node can open snapshots.
	SnapshotReasonInspector = "inspector_unavailable"
	// SnapshotReasonImage: no node has the base image the snapshot was taken over.
	SnapshotReasonImage = "image_unavailable"
)

// SnapshotTreeEntry is one file, symlink or directory of a snapshot.
type SnapshotTreeEntry struct {
	// Path is relative to /home/user for what is under it and absolute for
	// everything else.
	Path string            `json:"path"`
	Kind SnapshotEntryKind `json:"kind"`
	// Size is the bytes of a file or the length of a symlink's target; nil for a
	// directory.
	Size *uint64 `json:"size,omitzero"`
}

// SnapshotTreeResponse answers GET /snapshots/{snapshotId}/tree.
type SnapshotTreeResponse struct {
	SuccessBase
	SnapshotID    string `json:"snapshotId"`
	SandboxID     string `json:"sandboxId"`
	Generation    uint32 `json:"generation"`
	TreeAvailable bool   `json:"treeAvailable"`
	// Truncated: the snapshot holds more than Entries.
	Truncated bool `json:"truncated"`
	// FileCount and TotalSizeBytes cover the listed entries: files and symlinks,
	// and the bytes of the files.
	FileCount      int                 `json:"fileCount"`
	TotalSizeBytes uint64              `json:"totalSizeBytes"`
	Entries        []SnapshotTreeEntry `json:"entries"`
	// Reason is set when TreeAvailable is false.
	Reason string `json:"reason,omitempty"`
}

// SnapshotChunk is one stored chunk of a snapshot's disk.
type SnapshotChunk struct {
	SnapshotID string `json:"snapshotId"`
	Generation uint32 `json:"generation"`
	// ChunkIndex is the chunk's position on the disk, in units of
	// snapformat.ChunkSize.
	ChunkIndex uint64 `json:"chunkIndex"`
	// Key is the object's key; the member keeps the v1 API's name.
	Key string `json:"r2Key"`
	// SizeBytes is the stored size, always null: the manifest does not hold it.
	SizeBytes *int64 `json:"sizeBytes"`
	// SHA256 is the hash of the decompressed chunk.
	SHA256    string `json:"sha256"`
	SignedURL string `json:"signedUrl"`
}

// SnapshotInventory is the snapshot's manifest in the object store.
type SnapshotInventory struct {
	Key       string `json:"r2Key"`
	SignedURL string `json:"signedUrl"`
}

// SnapshotDownloadResponse answers GET /snapshots/{snapshotId}/download. The
// handler writes it member by member, because a large disk has tens of thousands
// of chunks; this type is what a client decodes.
type SnapshotDownloadResponse struct {
	SuccessBase
	SnapshotID       string             `json:"snapshotId"`
	SandboxID        string             `json:"sandboxId"`
	Kind             string             `json:"kind"`
	Generation       uint32             `json:"generation"`
	ExpiresInSeconds int                `json:"expiresInSeconds"`
	Reconstruct      string             `json:"reconstruct"`
	Inventory        *SnapshotInventory `json:"inventory"`
	Chunks           []SnapshotChunk    `json:"chunks"`
}
