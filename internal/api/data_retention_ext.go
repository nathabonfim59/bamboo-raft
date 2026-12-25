package api

// Two extensions of the account's data retention (api/bbraft-ext.yaml): what
// enabling zero data retention would delete, so a client can say it before the
// confirmation, and the deletions that zero data retention accepted.

import (
	"encoding/base64"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Routes of the retention extensions.
const (
	PathDataRetentionImpact     = "/api/bbraft/data-retention/impact"
	PathDataRetentionOperations = "/api/bbraft/data-retention/operations"
)

// Success discriminators of the retention extensions.
const (
	TypeDataRetentionImpact     = "data_retention.impact"
	TypeDataRetentionOperations = "data_retention.operations"
)

// DataRetentionImpactResponse answers [PathDataRetentionImpact].
type DataRetentionImpactResponse struct {
	SuccessBase
	ArchivedSandboxes int64 `json:"archivedSandboxes"`
	SavedSnapshots    int64 `json:"savedSnapshots"`
}

// DataRetentionOperation is one deletion that zero data retention accepted.
// It names no sandbox's name, label or other content, only its id.
type DataRetentionOperation struct {
	ID          string         `json:"id"`
	TargetID    string         `json:"targetId"`
	Kind        DeletionKind   `json:"kind"`
	Status      DeletionStatus `json:"status"`
	Stage       *DeletionStage `json:"stage"`
	RequestedAt time.Time      `json:"requestedAt"`
	CompletedAt *time.Time     `json:"completedAt"`
}

// DataRetentionOperationsResponse answers [PathDataRetentionOperations].
type DataRetentionOperationsResponse struct {
	SuccessBase
	Operations []DataRetentionOperation `json:"operations"`
	NextCursor *string                  `json:"nextCursor"`
}

// The limits of one page of [PathDataRetentionOperations]; the CLI checks and
// documents its --limit from them.
const (
	// DataRetentionOperationsDefaultLimit is how many operations a page holds
	// without a limit.
	DataRetentionOperationsDefaultLimit = 50
	// DataRetentionOperationsMaxLimit is the most operations one page holds.
	DataRetentionOperationsMaxLimit = 200
)

// impact serves GET /api/bbraft/data-retention/impact.
func (h *DataRetentionHandlers) impact(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := retentionOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	out, err := h.store.RetentionImpact(r.Context(), owner)
	if err != nil {
		h.fail(w, r, "count data retention impact", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeDataRetentionImpact, DataRetentionImpactResponse{
		SuccessBase: success(TypeDataRetentionImpact), ArchivedSandboxes: out.ArchivedSandboxes, SavedSnapshots: out.SavedSnapshots,
	})
}

// operations serves GET /api/bbraft/data-retention/operations.
func (h *DataRetentionHandlers) operations(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := retentionOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	limit := DataRetentionOperationsDefaultLimit
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > DataRetentionOperationsMaxLimit {
			apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidQuery,
				"limit must be between 1 and "+strconv.Itoa(DataRetentionOperationsMaxLimit)))
			return
		}
		limit = n
	}
	var after *db.ZDRCursor
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		c, ok := parseRetentionCursor(raw)
		if !ok {
			apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidQuery, "cursor is not valid"))
			return
		}
		after = &c
	}
	scope, apiErr := listScope(r, false)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	ops, next, err := h.store.ZDROperations(r.Context(), owner, scope, after, limit)
	if err != nil {
		h.fail(w, r, "list data retention operations", err)
		return
	}
	resp := DataRetentionOperationsResponse{
		SuccessBase: success(TypeDataRetentionOperations),
		Operations:  make([]DataRetentionOperation, 0, len(ops)),
	}
	for _, op := range ops {
		wire := deletionOperationFromRow(op)
		resp.Operations = append(resp.Operations, DataRetentionOperation{
			ID: wire.ID, TargetID: wire.TargetID, Kind: wire.Kind, Status: wire.Status,
			Stage: wire.Stage, RequestedAt: wire.RequestedAt, CompletedAt: wire.CompletedAt,
		})
	}
	if next != nil {
		resp.NextCursor = new(formatRetentionCursor(*next))
	}
	apierr.Write(w, http.StatusOK, TypeDataRetentionOperations, resp)
}

// formatRetentionCursor encodes the position of a page: the request time and
// the id of its last operation.
func formatRetentionCursor(c db.ZDRCursor) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(c.RequestedAt.UnixMicro(), 10) + "|" + c.ID))
}

// parseRetentionCursor decodes [formatRetentionCursor].
func parseRetentionCursor(raw string) (db.ZDRCursor, bool) {
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return db.ZDRCursor{}, false
	}
	micros, id, ok := strings.Cut(string(decoded), "|")
	if !ok || !ValidDeletionOperationID(id) {
		return db.ZDRCursor{}, false
	}
	n, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return db.ZDRCursor{}, false
	}
	return db.ZDRCursor{RequestedAt: time.UnixMicro(n).UTC(), ID: id}, true
}
