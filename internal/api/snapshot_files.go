package api

// GET /snapshots/{snapshotId}/files: one file's bytes, or a folder as a tar
// archive, streamed from the node to the client.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// DefaultMaxFolderBytes bounds the files of one folder archive. An archive
	// that breaks off starts again from nothing, so a larger one is asked for in
	// parts. A single file has no limit: Range reads it on.
	DefaultMaxFolderBytes = 20 << 30
	// maxSnapshotPathBytes is the inspector's path limit (node.proto).
	maxSnapshotPathBytes = 4096
)

// Headers of the files route.
const (
	HeaderSnapshotEntryKind   = "X-Snapshot-Entry-Kind"
	HeaderSnapshotFileCount   = "X-Snapshot-File-Count"
	HeaderSnapshotTotalBytes  = "X-Snapshot-Total-Size-Bytes"
	HeaderSnapshotSkippedBase = "X-Snapshot-Skipped-Base-Image-Files"
)

// file serves GET /api/v1/snapshots/{snapshotId}/files.
//
// The node's first message is checked before any header is written, so a refusal
// is a JSON error. After that every failure aborts the connection: the client
// sees a file short of its Content-Length or an archive without its end, never a
// complete answer with wrong contents.
func (h *SnapshotReadHandlers) file(w http.ResponseWriter, r *http.Request) {
	read, ok := h.begin(w, r, true, DefaultSnapshotReadTotal)
	if !ok {
		return
	}
	defer read.done()
	target, ok := snapshotReadPath(read.query.path)
	if !ok {
		apierr.WriteError(w, r, fileInvalidPathMessage(
			"path must be relative to /home/user, without leaving it, or absolute, in at most 4096 bytes of UTF-8"))
		return
	}
	wanted, ranged := parseByteRange(r)

	var (
		body          *inspectReadBody
		offset        int64
		partial       bool
		unsatisfiable bool
	)
	release, err := h.inspect(read.ctx, read.gen, func(ctx context.Context, client nodev1.NodeClient, inspectorID string) error {
		offset, partial, unsatisfiable = 0, false, false
		var err error
		// Only the header tells a file from a folder, and its size.
		if body, err = openSnapshotBody(ctx, client, inspectorID, target, 0, 0); err != nil || !ranged || body.dir {
			return err
		}
		start, length, ok := wanted.within(body.size)
		switch {
		case !ok:
			unsatisfiable = true
			return nil
		case start == 0 && length == body.size:
			partial = true
			return nil
		}
		size := body.size
		body.cancel()
		if body, err = openSnapshotBody(ctx, client, inspectorID, target, start, length); err != nil {
			return err
		}
		if body.dir || body.size != size {
			return errSnapshotProtocol
		}
		offset, partial, body.want = start, true, length
		return nil
	})
	if err != nil {
		h.fail(w, r, read.ctx, err)
		return
	}
	defer release()
	defer body.cancel()
	if r.Context().Err() != nil {
		return
	}

	header := w.Header()
	switch {
	case unsatisfiable:
		header.Set("Content-Range", fmt.Sprintf("bytes */%d", body.size))
		apierr.WriteError(w, r, apierr.New(http.StatusRequestedRangeNotSatisfiable, apierr.CodeRangeNotSatisfiable,
			"the range starts past the end of the file"))
		return
	case body.dir && body.header.GetTotalBytes() > h.maxFolderBytes:
		apierr.WriteError(w, r, apierr.New(http.StatusRequestEntityTooLarge, apierr.CodeFileTooLarge,
			"the folder is too large for one archive; ask for its parts").
			WithDetail("maxBytes", h.maxFolderBytes).WithDetail("sizeBytes", body.header.GetTotalBytes()))
		return
	}
	header.Set("X-Content-Type-Options", "nosniff")
	code := http.StatusOK
	if body.dir {
		name := path.Base(target)
		if target == "/" {
			name = "snapshot"
		}
		header.Set("Content-Type", "application/x-tar")
		header.Set("Content-Disposition", downloadContentDisposition("/"+name+".tar"))
		header.Set(HeaderSnapshotEntryKind, string(SnapshotEntryDir))
		header.Set(HeaderSnapshotFileCount, strconv.FormatUint(body.header.GetFileCount(), 10))
		header.Set(HeaderSnapshotTotalBytes, strconv.FormatUint(body.header.GetTotalBytes(), 10))
		header.Set(HeaderSnapshotSkippedBase, strconv.FormatUint(body.header.GetSkippedBase(), 10))
	} else {
		header.Set("Content-Type", "application/octet-stream")
		header.Set("Content-Disposition", downloadContentDisposition(target))
		header.Set(HeaderSnapshotEntryKind, string(SnapshotEntryFile))
		header.Set("Accept-Ranges", "bytes")
		header.Set("Content-Length", strconv.FormatInt(body.want, 10))
		if partial {
			code = http.StatusPartialContent
			header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+body.want-1, body.size))
		}
	}
	w.WriteHeader(code)
	if r.Method == http.MethodHead {
		return
	}
	if err := h.sendSnapshotBody(read.ctx, w, body); err != nil {
		h.logger.DebugContext(r.Context(), "api: snapshot read cut", "error", downloadErrorName(err))
		panic(http.ErrAbortHandler)
	}
}

// inspectReadBody is an InspectRead stream whose header arrived.
type inspectReadBody struct {
	stream grpc.ServerStreamingClient[nodev1.InspectReadResponse]
	cancel context.CancelFunc
	header *nodev1.InspectReadHeader
	dir    bool
	// size is the whole size of a file and want how many bytes of it the stream
	// must bring. An archive's length is not known: want is negative.
	size, want int64
}

// openSnapshotBody starts reading target and checks the node's header.
func openSnapshotBody(ctx context.Context, client nodev1.NodeClient, inspectorID, target string, offset, length int64) (_ *inspectReadBody, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		if err != nil {
			cancel()
		}
	}()
	stream, err := client.InspectRead(ctx, &nodev1.InspectReadRequest{
		InspectorId: inspectorID, Path: target, Offset: uint64(offset), Length: uint64(length),
	})
	if err != nil {
		return nil, err
	}
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil, errSnapshotProtocol
	}
	if err != nil {
		return nil, err
	}
	header := first.GetHeader()
	info := header.GetInfo()
	if info == nil || info.GetPath() != target || info.GetSize() < 0 {
		return nil, errSnapshotProtocol
	}
	body := &inspectReadBody{stream: stream, cancel: cancel, header: header, size: info.GetSize(), want: info.GetSize()}
	switch info.GetType() {
	case nodev1.FileType_FILE_TYPE_REGULAR:
	case nodev1.FileType_FILE_TYPE_DIRECTORY:
		body.dir, body.want = true, -1
	default:
		return nil, errSnapshotProtocol
	}
	return body, nil
}

// sendSnapshotBody copies the stream to the client, one message at a time, so a
// slow client slows the node down. Only the end of the stream, with the expected
// number of bytes for a file, is success.
func (h *SnapshotReadHandlers) sendSnapshotBody(ctx context.Context, w http.ResponseWriter, body *inspectReadBody) error {
	deadlines := newWriteDeadlines(w, h.writeTimeout, DefaultSnapshotReadTotal)
	var sent int64
	for {
		message, err := body.stream.Recv()
		if ctx.Err() != nil {
			// It may have raced the end of the stream; never call that complete.
			return ctx.Err()
		}
		if errors.Is(err, io.EOF) {
			if body.want >= 0 && sent != body.want {
				return errSnapshotProtocol
			}
			return nil
		}
		if err != nil {
			return err
		}
		part, ok := message.GetPart().(*nodev1.InspectReadResponse_Data)
		if !ok || part == nil || len(part.Data) > maxDownloadChunkBytes {
			return errSnapshotProtocol
		}
		if len(part.Data) == 0 {
			continue
		}
		if sent += int64(len(part.Data)); body.want >= 0 && sent > body.want {
			return errSnapshotProtocol
		}
		if err := deadlines.arm(); err != nil {
			return err
		}
		if _, err := w.Write(part.Data); err != nil {
			return err
		}
		if err := deadlines.flush(); err != nil {
			return err
		}
		if err := deadlines.clear(); err != nil {
			return err
		}
	}
}

// snapshotReadPath turns the path of a request into the inspector's: absolute
// and clean. Empty or "/" is the whole disk, a relative path starts at
// /home/user and may not leave it.
func snapshotReadPath(raw string) (string, bool) {
	if strings.ContainsRune(raw, 0) || !utf8.ValidString(raw) {
		return "", false
	}
	var p string
	switch {
	case raw == "":
		p = "/"
	case path.IsAbs(raw):
		p = path.Clean(raw)
	default:
		p = path.Join(snapshotHome, raw)
		if p != snapshotHome && !strings.HasPrefix(p, snapshotHome+"/") {
			return "", false
		}
	}
	return p, len(p) <= maxSnapshotPathBytes
}

// byteRange is a single "bytes=" range: first-last, first- (last is -1), or the
// final suffix bytes.
type byteRange struct {
	first, last, suffix int64
	isSuffix            bool
}

// parseByteRange reads the Range header. A request without one, with one that is
// malformed or names several ranges, or with If-Range (no answer carries a
// validator it could match) is for the whole file.
func parseByteRange(r *http.Request) (byteRange, bool) {
	values := r.Header.Values("Range")
	if len(values) != 1 || r.Header.Get("If-Range") != "" {
		return byteRange{}, false
	}
	unit, spec, ok := strings.Cut(values[0], "=")
	if !ok || !strings.EqualFold(strings.TrimSpace(unit), "bytes") {
		return byteRange{}, false
	}
	first, last, ok := strings.Cut(strings.TrimSpace(spec), "-")
	if !ok {
		return byteRange{}, false
	}
	if first == "" {
		n, ok := parseRangeNumber(last)
		return byteRange{suffix: n, isSuffix: true}, ok
	}
	out := byteRange{last: -1}
	if out.first, ok = parseRangeNumber(first); !ok {
		return byteRange{}, false
	}
	if last != "" {
		if out.last, ok = parseRangeNumber(last); !ok || out.last < out.first {
			return byteRange{}, false
		}
	}
	return out, true
}

// parseRangeNumber parses digits only: no sign, no space, no second range.
func parseRangeNumber(s string) (int64, bool) {
	if s == "" || strings.Trim(s, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// within is the part of a file of size bytes that b asks for, or false when
// there is none.
func (b byteRange) within(size int64) (start, length int64, ok bool) {
	if b.isSuffix {
		length = min(b.suffix, size)
		return size - length, length, length > 0
	}
	if b.first >= size {
		return 0, 0, false
	}
	end := size - 1
	if b.last >= 0 {
		end = min(b.last, end)
	}
	return b.first, end - b.first + 1, true
}
