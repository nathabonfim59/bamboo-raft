package node

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// maxInspectEntries is InspectTree's largest and default max_entries.
	maxInspectEntries = 1_000_000
	// maxInspectPath bounds an inspector path and a link target, in bytes.
	maxInspectPath = 4096
)

// inspectSystemFile reports whether p is one of the files every first boot
// writes, which InspectEntry.system marks (node.proto).
func inspectSystemFile(p string) bool {
	switch p {
	case "/etc/machine-id", "/etc/.updated", "/var/.updated", "/etc/ld.so.cache":
		return true
	}
	return false
}

// InspectTree implements nodev1.NodeServer. The guest walks; the node checks
// every message before it forwards it, and forwards nothing it did not check.
func (m *Manager) InspectTree(req *nodev1.InspectTreeRequest, stream grpc.ServerStreamingServer[nodev1.InspectTreeResponse]) error {
	if err := m.checkInspectors("InspectTree"); err != nil {
		return err
	}
	if n := req.GetMaxEntries(); n > maxInspectEntries {
		return status.Errorf(codes.InvalidArgument, "max_entries %d is above %d", n, maxInspectEntries)
	}
	ins, release, err := m.useInspector(req.GetInspectorId())
	if err != nil {
		return err
	}
	defer release()
	ctx, cancel := ins.callContext(stream.Context())
	defer cancel()
	limit := cmp.Or(req.GetMaxEntries(), maxInspectEntries)
	guest, err := ins.client.Tree(ctx, &guestv1.TreeRequest{MaxEntries: limit})
	if err != nil {
		return ins.callError(ctx, err)
	}
	check := treeCheck{limit: uint64(limit)}
	for {
		msg, err := guest.Recv()
		if errors.Is(err, io.EOF) {
			if check.summary == nil {
				return badGuest(ins.id, errors.New("the tree ended without a summary"))
			}
			// The summary waited for the end: nothing may come after it.
			return stream.Send(&nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Summary{Summary: check.summary}})
		}
		if err != nil || ctx.Err() != nil {
			return ins.callError(ctx, err)
		}
		entry, err := check.next(msg)
		if err != nil {
			return badGuest(ins.id, err)
		}
		if entry == nil {
			continue
		}
		if err := stream.Send(&nodev1.InspectTreeResponse{Part: &nodev1.InspectTreeResponse_Entry{Entry: entry}}); err != nil {
			return err
		}
	}
}

// badGuest is the INTERNAL of an answer that breaks the contract. err never
// quotes the guest.
func badGuest(id string, err error) error {
	return status.Errorf(codes.Internal, "inspector %s: bad answer of its guest: %v", id, err)
}

// treeCheck holds a guest's Tree stream to node.proto. The guest kernel read a
// disk a sandbox's root could write, so nothing it says is taken as given.
type treeCheck struct {
	limit   uint64
	count   uint64
	bytes   uint64
	last    string
	summary *nodev1.InspectSummary
}

// next checks one message. It returns the entry to forward, or nil for the
// summary, which it keeps. What it returns is built from the checked fields
// alone, so an unknown field of the guest's message goes nowhere.
func (c *treeCheck) next(msg *nodev1.InspectTreeResponse) (*nodev1.InspectEntry, error) {
	if c.summary != nil {
		return nil, errors.New("a message after the summary")
	}
	switch part := msg.GetPart().(type) {
	case *nodev1.InspectTreeResponse_Entry:
		return c.entry(part.Entry)
	case *nodev1.InspectTreeResponse_Summary:
		return nil, c.end(part.Summary)
	}
	return nil, errors.New("a message that is neither an entry nor a summary")
}

func (c *treeCheck) entry(e *nodev1.InspectEntry) (*nodev1.InspectEntry, error) {
	if c.count == c.limit {
		return nil, fmt.Errorf("more than %d entries", c.limit)
	}
	p, target := e.GetPath(), e.GetLinkTarget()
	switch {
	case p == "/" || !validInspectPath(p):
		return nil, errors.New("an entry with a bad path")
	case c.last != "" && compareWalk(c.last, p) >= 0:
		return nil, errors.New("entries out of order or repeated")
	case strings.HasPrefix(p, c.last+"/") && c.last != "":
		return nil, errors.New("an entry below another entry")
	case e.GetMode() > 0o7777:
		return nil, errors.New("an entry with a bad mode")
	case e.GetSize() > math.MaxInt64:
		return nil, errors.New("an entry with a bad size")
	}
	switch e.GetKind() {
	case nodev1.EntryKind_ENTRY_KIND_FILE:
		if target != "" {
			return nil, errors.New("a regular file with a link target")
		}
		c.bytes = addSaturated(c.bytes, e.GetSize())
	case nodev1.EntryKind_ENTRY_KIND_SYMLINK:
		if target == "" || len(target) > maxInspectPath || !utf8.ValidString(target) || strings.ContainsRune(target, 0) {
			return nil, errors.New("a symlink with a bad target")
		}
		if e.GetSize() != uint64(len(target)) {
			return nil, errors.New("a symlink whose size is not its target's")
		}
	default:
		return nil, errors.New("an entry of an unknown kind")
	}
	c.count++
	c.last = p
	return &nodev1.InspectEntry{
		Path:        p,
		Kind:        e.GetKind(),
		Size:        e.GetSize(),
		MtimeUnixNs: e.GetMtimeUnixNs(),
		CtimeUnixNs: e.GetCtimeUnixNs(),
		Mode:        e.GetMode(),
		LinkTarget:  target,
		System:      inspectSystemFile(p),
	}, nil
}

func (c *treeCheck) end(s *nodev1.InspectSummary) error {
	switch {
	case s.GetFileCount() != c.count:
		return errors.New("a summary with another number of entries")
	case s.GetTotalBytes() != c.bytes:
		return errors.New("a summary with another number of bytes")
	case s.GetTruncated() && c.count != c.limit:
		return errors.New("a tree truncated before max_entries")
	}
	c.summary = &nodev1.InspectSummary{
		FileCount:    s.GetFileCount(),
		TotalBytes:   s.GetTotalBytes(),
		SkippedBase:  s.GetSkippedBase(),
		SkippedOther: s.GetSkippedOther(),
		Unreadable:   s.GetUnreadable(),
		Truncated:    s.GetTruncated(),
	}
	return nil
}

// validInspectPath applies the inspector path rules of node.proto.
func validInspectPath(p string) bool {
	return strings.HasPrefix(p, "/") && len(p) <= maxInspectPath && path.Clean(p) == p &&
		!strings.ContainsRune(p, 0) && utf8.ValidString(p)
}

// compareWalk orders two paths as a depth-first walk that takes the names of
// each directory in byte order meets them: byte order, with "/" before every
// other byte.
func compareWalk(a, b string) int {
	for i := range min(len(a), len(b)) {
		if a[i] == b[i] {
			continue
		}
		switch {
		case a[i] == '/':
			return -1
		case b[i] == '/':
			return 1
		}
		return cmp.Compare(a[i], b[i])
	}
	return cmp.Compare(len(a), len(b))
}

// addSaturated is a+b, or the largest value when that overflows: the sizes are
// what the disk says, and a sparse file's can be anything.
func addSaturated(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}
