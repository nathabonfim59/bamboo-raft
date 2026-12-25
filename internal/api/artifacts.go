package api

// GET /sandboxes/{sandboxId}/artifacts: one file of a running sandbox as raw
// bytes, streamed from the node to the client.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// ArtifactPath is artifact (GET), as api/bbraft-v1.yaml has it.
const ArtifactPath = "/api/v1/sandboxes/{sandboxId}/artifacts"

// ArtifactLimitBytes is the largest file the artifact route sends. A larger one
// takes a signed URL.
const ArtifactLimitBytes int64 = 50 << 20

// DefaultArtifactTotal bounds one artifact read, so that a client that takes a
// few bytes at a time cannot hold a node stream for hours.
const DefaultArtifactTotal = 15 * time.Minute

// errArtifactStream reports a node stream that breaks the ReadFile contract or
// brings more than ArtifactLimitBytes.
var errArtifactStream = errors.New("api: artifact stream is invalid")

// artifact serves GET ArtifactPath.
//
// Everything up to the file's first byte is checked before a header is written,
// so a refusal is a JSON error. After that every failure aborts the connection:
// the answer has no Content-Length (a live file can change while it is read),
// and a cut one must not look complete.
func (s *filesService) artifact(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	request, ok := s.openRequest(w, r)
	if !ok {
		return
	}
	query, apiErr := fileParseQuery(r, true, false, false)
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	canonical, apiErr := fileRequiredQueryPath(query)
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	// The wait for a starting sandbox is watched too: a key revoked meanwhile
	// reads nothing.
	watched, stopWatch := auth.WatchKey(r.Context())
	defer stopWatch()
	target, apiErr, proceed := s.resolveTarget(watched, request.owner, request.sandboxID)
	if watched.Err() != nil {
		artifactKeyEnded(w, r)
		return
	}
	if !fileRespondTarget(w, r, apiErr, proceed) {
		return
	}
	client, closeClient, ok := s.dialForRequest(w, r, target.NodeID)
	if !ok {
		return
	}
	defer s.closeClient(closeClient)
	ctx, cancel := context.WithTimeout(watched, DefaultArtifactTotal)
	defer cancel()

	stream, first, apiErr := s.openArtifact(ctx, client, request.sandboxID, canonical)
	if watched.Err() != nil {
		artifactKeyEnded(w, r)
		return
	}
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	header := w.Header()
	header.Set("Content-Type", "application/octet-stream")
	header.Set("Content-Disposition", downloadContentDisposition(canonical))
	header.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	if err := sendArtifact(ctx, w, stream, first); err != nil {
		s.logger.DebugContext(r.Context(), "api: artifact read cut",
			"sandbox_id", request.sandboxID, "error", downloadErrorName(err))
		panic(http.ErrAbortHandler)
	}
}

// artifactKeyEnded answers a read whose watched context ended before its first
// byte: 401 when the key did, nothing when the caller left.
func artifactKeyEnded(w http.ResponseWriter, r *http.Request) {
	if r.Context().Err() == nil {
		fileWriteError(w, r, fileUnauthorized())
	}
}

// openArtifact starts reading a file and returns its stream with the first data,
// which is nil for an empty file.
func (s *filesService) openArtifact(ctx context.Context, client nodev1.NodeClient, sandboxID, canonical string) (grpc.ServerStreamingClient[nodev1.ReadFileResponse], []byte, *apierr.Error) {
	refused := func(err error) *apierr.Error {
		if status.Code(err) == codes.OutOfRange {
			return artifactTooLarge(s.sizeAbove(ctx, client, sandboxID, canonical, ArtifactLimitBytes))
		}
		return s.mapNodeError(ctx, fileOpRead, sandboxID, err)
	}
	stream, err := client.ReadFile(ctx, &nodev1.ReadFileRequest{
		SandboxId: sandboxID, Path: canonical, MaxBytes: ArtifactLimitBytes,
	})
	if err != nil {
		return nil, nil, refused(err)
	}
	if stream == nil {
		return nil, nil, s.readContractViolation(ctx, sandboxID, "nil_stream")
	}
	message, err := stream.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, nil, refused(err)
	}
	info, ok := downloadFirstInfo(message, canonical)
	if err != nil || !ok {
		return nil, nil, s.readContractViolation(ctx, sandboxID, "info")
	}
	if info.GetSize() > ArtifactLimitBytes {
		return nil, nil, artifactTooLarge(info.GetSize(), true)
	}
	first, err := nextArtifactData(stream)
	switch {
	case errors.Is(err, io.EOF):
		return stream, nil, nil
	case errors.Is(err, errArtifactStream):
		return nil, nil, s.readContractViolation(ctx, sandboxID, "data")
	case err != nil:
		return nil, nil, refused(err)
	}
	return stream, first, nil
}

// nextArtifactData returns the next data that is not empty, or io.EOF at the end
// of the file.
func nextArtifactData(stream grpc.ServerStreamingClient[nodev1.ReadFileResponse]) ([]byte, error) {
	for {
		message, err := stream.Recv()
		if err != nil {
			return nil, err
		}
		data, ok := downloadChunkData(message)
		if !ok {
			return nil, errArtifactStream
		}
		if len(data) > 0 {
			return data, nil
		}
	}
}

// sendArtifact copies the stream to the client, one message at a time, so a slow
// client slows the node down. Only the end of the stream is success.
func sendArtifact(ctx context.Context, w http.ResponseWriter, stream grpc.ServerStreamingClient[nodev1.ReadFileResponse], data []byte) error {
	deadlines := newWriteDeadlines(w, defaultDownloadWriteDeadline, DefaultArtifactTotal)
	var sent int64
	for len(data) > 0 {
		// The node checks the limit too; a file that grows is cut here at the latest.
		if sent += int64(len(data)); sent > ArtifactLimitBytes {
			return errArtifactStream
		}
		if err := deadlines.arm(); err != nil {
			return err
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
		if err := deadlines.flush(); err != nil {
			return err
		}
		if err := deadlines.clear(); err != nil {
			return err
		}
		var err error
		data, err = nextArtifactData(stream)
		if ctx.Err() != nil {
			// It may have raced the end of the stream; never call that complete.
			return ctx.Err()
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
	}
	return ctx.Err()
}

// artifactTooLarge is the 413 of a file over ArtifactLimitBytes.
func artifactTooLarge(size int64, known bool) *apierr.Error {
	out := apierr.New(http.StatusRequestEntityTooLarge, apierr.CodeFileTooLarge,
		"file is larger than 50 MiB; use a signed download URL").WithDetail("maxBytes", ArtifactLimitBytes)
	if known {
		out.WithDetail("sizeBytes", size)
	}
	return out
}
