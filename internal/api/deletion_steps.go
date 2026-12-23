package api

// GET /api/bbraft/deletion-operations/{operationId}: a deletion operation with
// its steps and their evidence (api/bbraft-ext.yaml). The v1 poll answers the
// operation alone; this extension says what each step proved. Evidence holds
// counts, times and kinds only, and a node step names its node by an ordinal,
// never by the installation's node id.

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// PathDeletionSteps is the route of a deletion operation with its steps.
const PathDeletionSteps = "/api/bbraft/deletion-operations/{operationId}"

// TypeDeletionSteps is the success discriminator of [PathDeletionSteps].
const TypeDeletionSteps = "deletion.steps"

// DeletionStepsStore is what the route needs of the database.
type DeletionStepsStore interface {
	DeletionOperation(ctx context.Context, owner uuid.UUID, id string) (db.DeletionOperation, error)
	DeletionSteps(ctx context.Context, owner uuid.UUID, opID string) ([]db.DeletionStep, error)
}

var _ DeletionStepsStore = (*db.Store)(nil)

// DeletionStep is one step of a deletion on the wire.
type DeletionStep struct {
	// Step is node, memory, output, records, sink, snapshots or caches.
	Step string `json:"step"`
	// Target names the node of a step that targets one: "node-1",
	// "node-2"..., one number per node over the operation (the node ids are
	// not shown); empty otherwise.
	Target string `json:"target"`
	// Status is pending or done.
	Status string `json:"status"`
	// Wait is why a pending step waits: due, time, dependency, offline,
	// upgrade or failed. Absent once done.
	Wait     string `json:"wait,omitzero"`
	Attempts int    `json:"attempts"`
	// Evidence is what the step proved, a JSON object; null until done.
	Evidence jsontext.Value `json:"evidence"`
	DoneAt   *time.Time     `json:"doneAt"`
}

// DeletionStepsResponse is the answer of [PathDeletionSteps].
type DeletionStepsResponse struct {
	SuccessBase
	Operation DeletionOperation `json:"operation"`
	Steps     []DeletionStep    `json:"steps"`
}

// DeletionStepsOptions configures the route.
type DeletionStepsOptions struct {
	// Store is required.
	Store DeletionStepsStore
	// Logger receives storage failures. Nil discards.
	Logger *slog.Logger
}

// DeletionStepsHandler serves [PathDeletionSteps].
type DeletionStepsHandler struct {
	store  DeletionStepsStore
	logger *slog.Logger
}

// NewDeletionStepsHandler validates options. Register the route with
// [RegisterDeletionSteps].
func NewDeletionStepsHandler(o DeletionStepsOptions) (*DeletionStepsHandler, error) {
	if o.Store == nil {
		return nil, errors.New("api: deletion steps need a store")
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &DeletionStepsHandler{store: o.Store, logger: logger}, nil
}

// RegisterDeletionSteps adds the route to mux. The server owns the
// middleware stack (bearer).
func RegisterDeletionSteps(mux authz.Mux, h *DeletionStepsHandler) {
	mux.HandleFunc("GET "+PathDeletionSteps, h.get)
}

// get answers one owner's operation. Every answer, errors included, carries
// Cache-Control: no-store: it changes while the steps run.
func (h *DeletionStepsHandler) get(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	id := r.PathValue(ParamOperationID)
	op, err := h.store.DeletionOperation(r.Context(), owner, id)
	if err == nil {
		var steps []db.DeletionStep
		steps, err = h.store.DeletionSteps(r.Context(), owner, id)
		if err == nil {
			apierr.Write(w, http.StatusOK, TypeDeletionSteps, DeletionStepsResponse{
				SuccessBase: success(TypeDeletionSteps),
				Operation:   deletionOperationFromRow(op),
				Steps:       deletionStepsFromRows(steps),
			})
			return
		}
	}
	if r.Context().Err() != nil {
		return
	}
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, coreNotFound())
		return
	}
	h.logger.ErrorContext(r.Context(), "api: read deletion steps failed", "error", coreErrorName(err))
	apierr.WriteError(w, r, coreInternal())
}

// deletionStepsFromRows converts step rows (in the order of
// db.Store.DeletionSteps) and replaces node ids by ordinals: one number per
// node over the whole operation, in the order the node first appears, so a
// node is node-N in every step that targets it.
func deletionStepsFromRows(rows []db.DeletionStep) []DeletionStep {
	out := make([]DeletionStep, len(rows))
	ordinal := map[string]int{}
	for i, st := range rows {
		target := ""
		if st.Target != "" {
			n, ok := ordinal[st.Target]
			if !ok {
				n = len(ordinal) + 1
				ordinal[st.Target] = n
			}
			target = "node-" + strconv.Itoa(n)
		}
		step := DeletionStep{
			Step: string(st.Kind), Target: target, Status: "pending",
			Attempts: st.Attempts, Evidence: jsontext.Value("null"),
		}
		if st.Done {
			step.Status = "done"
			if len(st.Evidence) > 0 {
				step.Evidence = jsontext.Value(st.Evidence)
			}
			if st.DoneAt != nil {
				step.DoneAt = new(st.DoneAt.UTC())
			}
		} else {
			step.Wait = string(st.Wait)
		}
		out[i] = step
	}
	return out
}
