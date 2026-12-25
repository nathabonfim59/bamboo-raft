package api

// GET /snapshots/{snapshotId}/tree: the user's files in a snapshot. The node
// sends files and symlinks only; the folders are made from their paths here.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// DefaultMaxTreeEntries bounds the entries of a tree, folders included.
	DefaultMaxTreeEntries = 100_000
	// DefaultMaxTreePathBytes bounds the bytes of the paths of a tree.
	DefaultMaxTreePathBytes = 32 << 20
)

// snapshotHome is the folder that relative snapshot paths start at.
const snapshotHome = "/home/user"

// tree serves GET /api/v1/snapshots/{snapshotId}/tree. The whole list is
// collected before anything is written, so a node that fails halfway is an error
// answer or a second try, never a short list.
func (h *SnapshotReadHandlers) tree(w http.ResponseWriter, r *http.Request) {
	read, ok := h.begin(w, r, false, DefaultSnapshotTreeTotal)
	if !ok {
		return
	}
	defer read.done()

	answer := SnapshotTreeResponse{
		SuccessBase: success(TypeSnapshotTree),
		SnapshotID:  read.gen.ID.String(),
		SandboxID:   read.gen.SandboxID,
		Generation:  read.gen.Number,
		Entries:     []SnapshotTreeEntry{},
	}
	var list *treeList
	release, err := h.inspect(read.ctx, read.gen, func(ctx context.Context, client nodev1.NodeClient, inspectorID string) error {
		var err error
		list, err = h.collectTree(ctx, client, inspectorID)
		return err
	})
	if reason, unreadable := errors.AsType[snapshotUnreadableError](err); unreadable {
		answer.Reason = string(reason)
	} else if err != nil {
		h.fail(w, r, read.ctx, err)
		return
	} else {
		release()
		answer.TreeAvailable = true
		answer.Truncated = list.truncated
		answer.FileCount, answer.TotalSizeBytes = list.files, list.bytes
		answer.Entries = list.entries
	}
	if r.Context().Err() != nil {
		return
	}
	out := newDeadlineResponse(w, h.writeTimeout, DefaultSnapshotTreeTotal)
	apierr.Write(out, http.StatusOK, TypeSnapshotTree, answer)
	if err := out.finish(); err != nil {
		panic(http.ErrAbortHandler) // a cut list must not look complete
	}
}

// collectTree reads one InspectTree stream to its end, or until the list is
// full.
func (h *SnapshotReadHandlers) collectTree(ctx context.Context, client nodev1.NodeClient, inspectorID string) (*treeList, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // ends the node's walk when the list is full
	stream, err := client.InspectTree(ctx, &nodev1.InspectTreeRequest{
		InspectorId: inspectorID, MaxEntries: uint32(min(h.maxTreeEntries, 1_000_000)),
	})
	if err != nil {
		return nil, err
	}
	list := &treeList{
		entries: []SnapshotTreeEntry{}, dirs: map[string]struct{}{},
		maxEntries: h.maxTreeEntries, maxPathBytes: h.maxTreePathBytes,
	}
	for {
		message, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil, errSnapshotProtocol // no summary
		}
		if err != nil {
			return nil, err
		}
		if summary := message.GetSummary(); summary != nil {
			if summary.GetFileCount() != uint64(list.files) || summary.GetTotalBytes() != list.bytes {
				return nil, errSnapshotProtocol
			}
			if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
				if err == nil {
					err = errSnapshotProtocol
				}
				return nil, err
			}
			list.truncated = summary.GetTruncated()
			return list, nil
		}
		if err := list.add(message.GetEntry()); err != nil {
			return nil, err
		}
		if list.truncated {
			return list, nil
		}
	}
}

// treeList is the list being made. The node sends entries depth first, so a
// folder is listed right before the first thing under it.
type treeList struct {
	entries []SnapshotTreeEntry
	files   int    // files and symlinks
	bytes   uint64 // of the files
	// truncated: the next entry did not fit.
	truncated bool

	dirs                     map[string]struct{} // absolute paths of the folders listed
	pathBytes                int
	maxEntries, maxPathBytes int
}

// add lists e with the folders on its way that are not listed yet, or marks the
// list truncated when they do not fit.
func (l *treeList) add(e *nodev1.InspectEntry) error {
	p := e.GetPath()
	if !strings.HasPrefix(p, "/") || p == "/" || path.Clean(p) != p {
		return errSnapshotProtocol
	}
	var kind SnapshotEntryKind
	switch e.GetKind() {
	case nodev1.EntryKind_ENTRY_KIND_FILE:
		kind = SnapshotEntryFile
	case nodev1.EntryKind_ENTRY_KIND_SYMLINK:
		kind = SnapshotEntrySymlink
	default:
		return errSnapshotProtocol
	}

	added := make([]SnapshotTreeEntry, 0, 4)
	var dirs []string
	size := 0
	// Below /home/user the list starts there: /home and /home/user themselves are
	// listed only for the sake of something else under them.
	start := 1
	if strings.HasPrefix(p, snapshotHome+"/") {
		start = len(snapshotHome) + 1
	}
	for i := start; i < len(p); i++ {
		if p[i] != '/' {
			continue
		}
		dir := p[:i]
		if _, listed := l.dirs[dir]; listed {
			continue
		}
		wire := snapshotWirePath(dir)
		dirs = append(dirs, dir)
		added = append(added, SnapshotTreeEntry{Path: wire, Kind: SnapshotEntryDir})
		size += len(wire)
	}
	wire := snapshotWirePath(p)
	added = append(added, SnapshotTreeEntry{Path: wire, Kind: kind, Size: new(e.GetSize())})
	size += len(wire)
	if len(l.entries)+len(added) > l.maxEntries || l.pathBytes+size > l.maxPathBytes {
		l.truncated = true
		return nil
	}

	l.entries = append(l.entries, added...)
	l.pathBytes += size
	for _, dir := range dirs {
		l.dirs[dir] = struct{}{}
	}
	l.files++
	if kind == SnapshotEntryFile {
		l.bytes += e.GetSize()
	}
	return nil
}

// snapshotWirePath is how the API names an absolute path of a snapshot: relative
// to /home/user below it, absolute elsewhere. [snapshotReadPath] takes it back.
func snapshotWirePath(p string) string {
	if rel, ok := strings.CutPrefix(p, snapshotHome+"/"); ok {
		return rel
	}
	return p
}
