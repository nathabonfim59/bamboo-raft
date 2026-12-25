package api

// GET /snapshots/{snapshotId}/download: signed object-store URLs of a snapshot's
// chunks and manifest. A signed URL is a secret until it expires: none is ever
// logged, and an error of the store is logged by its type only.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// SnapshotURLTTL is how long the signed URLs of a snapshot work.
const SnapshotURLTTL = time.Hour

// download serves GET /api/v1/snapshots/{snapshotId}/download.
//
// The answer is written as it is made. The manifest's URL is signed before the
// first byte, so a store that cannot sign is a 409; a failure after that cuts
// the answer.
func (h *SnapshotReadHandlers) download(w http.ResponseWriter, r *http.Request) {
	read, ok := h.begin(w, r, false, DefaultSnapshotReadTotal)
	if !ok {
		return
	}
	defer read.done()
	if h.objects == nil || !h.downloadURLs {
		apierr.WriteError(w, r, downloadUnavailable())
		return
	}
	ctx, gen := read.ctx, read.gen
	manifest, err := h.manifest(ctx, gen)
	if errors.Is(err, objstore.ErrNotFound) {
		h.fail(w, r, ctx, db.ErrNotFound) // purged since the lookup
		return
	}
	var inventory SnapshotInventory
	if err == nil {
		inventory.Key = gen.ManifestKey
		inventory.SignedURL, err = h.objects.Presign(ctx, http.MethodGet, gen.ManifestKey, SnapshotURLTTL)
	}
	if errors.Is(err, objstore.ErrPresignUnsupported) {
		apierr.WriteError(w, r, downloadUnavailable())
		return
	}
	if err != nil {
		if r.Context().Err() == nil {
			h.logger.ErrorContext(ctx, "api: snapshot download failed", "error", coreErrorName(err))
			apierr.WriteError(w, r, coreInternal())
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	out := newDeadlineResponse(w, h.writeTimeout, DefaultSnapshotReadTotal)
	out.WriteHeader(http.StatusOK)
	err = h.writeDownload(ctx, out, gen, manifest, inventory)
	if finishErr := out.finish(); err == nil {
		err = finishErr
	}
	if err != nil {
		h.logger.DebugContext(ctx, "api: snapshot download cut", "error", coreErrorName(err))
		panic(http.ErrAbortHandler)
	}
}

// manifest reads gen's manifest from the object store.
func (h *SnapshotReadHandlers) manifest(ctx context.Context, gen db.Generation) (*snapformat.Manifest, error) {
	object, err := h.objects.Get(ctx, gen.ManifestKey, 0, -1)
	if err != nil {
		return nil, err
	}
	defer object.Close()
	raw, err := io.ReadAll(io.LimitReader(object, snapformat.MaxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > snapformat.MaxManifestBytes {
		return nil, errors.New("api: the snapshot's manifest is too large")
	}
	manifest, err := snapformat.DecodeManifest(raw)
	if err != nil {
		return nil, err
	}
	if manifest.ChainID != gen.ChainID.String() || manifest.Generation != gen.Number {
		return nil, errors.New("api: the snapshot's manifest is another snapshot's")
	}
	return manifest, nil
}

// writeDownload writes a [SnapshotDownloadResponse], signing each chunk's URL as
// it goes. A chunk of zeroes has no object, so only the manifest names it.
func (h *SnapshotReadHandlers) writeDownload(ctx context.Context, w io.Writer, gen db.Generation, manifest *snapformat.Manifest, inventory SnapshotInventory) error {
	enc := jsontext.NewEncoder(w)
	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return err
	}
	snapshotID := gen.ID.String()
	for _, member := range []struct {
		name  string
		value any
	}{
		{"ok", true},
		{"type", TypeSnapshotDownload},
		{"snapshotId", snapshotID},
		{"sandboxId", gen.SandboxID},
		{"kind", gen.Kind()},
		{"generation", gen.Number},
		{"expiresInSeconds", int(SnapshotURLTTL / time.Second)},
		{"reconstruct", reconstructText(manifest)},
		{"inventory", inventory},
	} {
		if err := enc.WriteToken(jsontext.String(member.name)); err != nil {
			return err
		}
		if err := json.MarshalEncode(enc, member.value); err != nil {
			return err
		}
	}
	if err := enc.WriteToken(jsontext.String("chunks")); err != nil {
		return err
	}
	if err := enc.WriteToken(jsontext.BeginArray); err != nil {
		return err
	}
	for _, entry := range manifest.Chunks {
		if entry.Zero {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		key := snapformat.ChunkKey(entry.Hash)
		signed, err := h.objects.Presign(ctx, http.MethodGet, key, SnapshotURLTTL)
		if err != nil {
			return err
		}
		if err := json.MarshalEncode(enc, SnapshotChunk{
			SnapshotID: snapshotID, Generation: gen.Number, ChunkIndex: entry.Index,
			Key: key, SHA256: entry.Hash.String(), SignedURL: signed,
		}); err != nil {
			return err
		}
	}
	if err := enc.WriteToken(jsontext.EndArray); err != nil {
		return err
	}
	return enc.WriteToken(jsontext.EndObject)
}

// reconstructText says how the chunks make the snapshot's disk.
func reconstructText(m *snapformat.Manifest) string {
	return fmt.Sprintf("The chunks are blocks of a raw disk of %d bytes that lies over the base image %q; they are not archives. "+
		"Start from that image as a raw file grown to the disk's size. Download each chunk, decompress it with zstd, "+
		"check that its SHA-256 is sha256, and write it at byte chunkIndex * %d. "+
		"The inventory (zstd-compressed JSON) also lists the blocks of zeroes, as entries with \"z\": true and their position \"i\": write zeroes there. "+
		"Every other block keeps the base image's bytes. To get files instead, use GET /snapshots/{snapshotId}/files.",
		m.DiskBytes, m.Image, snapformat.ChunkSize)
}

// downloadUnavailable is the answer of a server that signs no URLs. It does not
// say which of the reasons holds.
func downloadUnavailable() *apierr.Error {
	return apierr.New(http.StatusConflict, apierr.CodeDownloadUnavailable,
		"this server hands out no signed URLs of snapshots; read the files with GET /snapshots/{snapshotId}/files")
}
