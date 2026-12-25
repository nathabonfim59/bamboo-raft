package api

// Reading a snapshot without its sandbox: GET /snapshots/{snapshotId}/tree,
// /files and /download. The first two go through an inspector, a small VM a node
// boots over the snapshot's disk (node.proto, OpenInspector); the last signs
// object-store URLs and asks no node.
//
// An inspector is shared by every request for its snapshot, of every api
// instance, without any state in the server: its id is made from the snapshot
// and the time (see inspectorID), and opening one that exists returns it. No
// request closes it, since another may be reading through it; the node deletes
// it after its idle time.

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// Routes of the snapshot reads.
const (
	PathSnapshotTree     = PathSnapshot + "/tree"
	PathSnapshotFiles    = PathSnapshot + "/files"
	PathSnapshotDownload = PathSnapshot + "/download"
)

const (
	// inspectorWindow is how long one inspector id is used for new requests. The
	// node ends an inspector 30 minutes after it became ready, whatever its
	// calls, so a request always has at least the rest left.
	inspectorWindow = 15 * time.Minute
	// DefaultSnapshotReadTotal is the most time a snapshot read may take in all.
	// It must not pass 30 minutes minus inspectorWindow.
	DefaultSnapshotReadTotal = 15 * time.Minute
	// DefaultSnapshotTreeTotal is the most time listing a snapshot may take.
	DefaultSnapshotTreeTotal = 2 * time.Minute
	// inspectorIdleSeconds is how long an unused inspector keeps its room.
	inspectorIdleSeconds = 60
	// inspectorOpenTimeout bounds one OpenInspector (about 2 s when all is well).
	inspectorOpenTimeout = time.Minute

	// DefaultSnapshotReadsPerAccount and DefaultSnapshotReads are how many
	// snapshot reads one account and one api instance may have open.
	DefaultSnapshotReadsPerAccount = 4
	DefaultSnapshotReads           = 16
	// snapshotReadRetryAfter is the retry hint, in seconds, of a read that found
	// no place or no node with room.
	snapshotReadRetryAfter = 5

	// maxInspectorHints bounds the memory of which node read which snapshot.
	maxInspectorHints = 1024
)

// SnapshotReadStore finds a snapshot and its sandbox for their owner.
// [*db.Store] satisfies it.
type SnapshotReadStore interface {
	SnapshotLookup
	// Sandbox returns a sandbox that is not deleted.
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
}

// InspectorPlacer lists the nodes that can open a snapshot, best first.
// [*scheduler.Scheduler] satisfies it.
type InspectorPlacer interface {
	InspectorNodes(ctx context.Context, req scheduler.InspectorRequest) ([]scheduler.Candidate, error)
}

var (
	_ SnapshotReadStore = (*db.Store)(nil)
	_ InspectorPlacer   = (*scheduler.Scheduler)(nil)
)

// SnapshotReadOptions configures the snapshot reads. Store, Nodes and Clients
// are required; a zero limit is its default.
type SnapshotReadOptions struct {
	Store   SnapshotReadStore
	Nodes   InspectorPlacer
	Clients NodeClientFactory
	// Objects signs the download's URLs and holds the manifests; nil without an
	// object store, and then there is no download.
	Objects objstore.Store
	// DownloadURLs allows the download to hand out signed URLs
	// (-api.snapshot-download).
	DownloadURLs bool
	Logger       *slog.Logger

	// PerAccount and PerInstance bound the reads open at once.
	PerAccount, PerInstance int
	// MaxTreeEntries bounds the entries of a tree, MaxTreePathBytes the bytes of
	// their paths.
	MaxTreeEntries, MaxTreePathBytes int
	// MaxFolderBytes bounds the files of one folder archive.
	MaxFolderBytes uint64
	// WriteTimeout bounds one write to the client.
	WriteTimeout time.Duration
	// Now is the clock.
	Now func() time.Time
}

// SnapshotReadHandlers serves the snapshot reads.
type SnapshotReadHandlers struct {
	core         *coreHandlers
	store        SnapshotReadStore
	nodes        InspectorPlacer
	clients      NodeClientFactory
	objects      objstore.Store
	downloadURLs bool
	logger       *slog.Logger
	limits       *streamLimits

	maxTreeEntries, maxTreePathBytes int
	maxFolderBytes                   uint64
	writeTimeout                     time.Duration
	now                              func() time.Time

	// hints remembers which node opened a snapshot, so that the next request
	// asks it first. Losing one only costs a second inspector.
	mu    sync.Mutex
	hints map[uuid.UUID]inspectorHint
}

// inspectorHint is a node that lately held an inspector of a snapshot.
type inspectorHint struct {
	node  string
	until time.Time
}

// NewSnapshotReadHandlers validates options and returns the handlers.
func NewSnapshotReadHandlers(options SnapshotReadOptions) (*SnapshotReadHandlers, error) {
	switch {
	case options.Store == nil:
		return nil, errors.New("api: snapshot reads need a store")
	case options.Nodes == nil:
		return nil, errors.New("api: snapshot reads need a node placer")
	case options.Clients == nil:
		return nil, errors.New("api: snapshot reads need a node-client factory")
	case options.PerAccount < 0, options.PerInstance < 0, options.MaxTreeEntries < 0,
		options.MaxTreePathBytes < 0, options.WriteTimeout < 0:
		return nil, errors.New("api: snapshot read limits must not be negative")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &SnapshotReadHandlers{
		core:         &coreHandlers{logger: logger},
		store:        options.Store,
		nodes:        options.Nodes,
		clients:      options.Clients,
		objects:      options.Objects,
		downloadURLs: options.DownloadURLs,
		logger:       logger,
		limits: newStreamLimits(cmp.Or(options.PerAccount, DefaultSnapshotReadsPerAccount),
			cmp.Or(options.PerInstance, DefaultSnapshotReads)),
		maxTreeEntries:   cmp.Or(options.MaxTreeEntries, DefaultMaxTreeEntries),
		maxTreePathBytes: cmp.Or(options.MaxTreePathBytes, DefaultMaxTreePathBytes),
		maxFolderBytes:   cmp.Or(options.MaxFolderBytes, DefaultMaxFolderBytes),
		writeTimeout:     cmp.Or(options.WriteTimeout, defaultDownloadWriteDeadline),
		now:              now,
		hints:            map[uuid.UUID]inspectorHint{},
	}, nil
}

// RegisterSnapshotReads adds the three routes to mux. The server owns the
// middleware stack (bearer, access).
func RegisterSnapshotReads(mux authz.Mux, h *SnapshotReadHandlers) {
	mux.HandleFunc("GET "+PathSnapshotTree, h.tree)
	mux.HandleFunc("GET "+PathSnapshotFiles, h.file)
	mux.HandleFunc("GET "+PathSnapshotDownload, h.download)
}

// snapshotRead is one request that found its snapshot and has a place.
type snapshotRead struct {
	gen   db.Generation
	query fileQuery
	// ctx ends with the request, its key, or its total time.
	ctx  context.Context
	done func()
}

// begin finds the snapshot of the request, takes a place and starts its clock.
// It writes the refusal itself and then returns false.
func (h *SnapshotReadHandlers) begin(w http.ResponseWriter, r *http.Request, allowPath bool, total time.Duration) (snapshotRead, bool) {
	refuse := func(apiErr *apierr.Error) (snapshotRead, bool) {
		if apiErr != nil {
			apierr.WriteError(w, r, apiErr)
		}
		return snapshotRead{}, false
	}
	w.Header().Set("Cache-Control", "no-store") // private files and signed URLs
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		return refuse(apiErr)
	}
	query, apiErr := fileParseQuery(r, allowPath, false, false)
	if apiErr != nil {
		return refuse(apiErr)
	}
	gen, apiErr := h.generation(r.Context(), owner, r.PathValue(ParamSnapshotID))
	if apiErr != nil || r.Context().Err() != nil {
		return refuse(apiErr)
	}
	release, ok := h.limits.acquire(owner)
	if !ok {
		return refuse(tooManySnapshotReads())
	}
	watched, stopWatch := auth.WatchKey(r.Context())
	ctx, cancel := context.WithTimeout(watched, total)
	return snapshotRead{gen: gen, query: query, ctx: ctx, done: func() {
		cancel()
		stopWatch()
		release()
	}}, true
}

// generation returns the owner's snapshot as the listings show it: completed,
// its data stored, not deleted, of a sandbox that is not deleted. Everything
// else is one 404. A nil error with a canceled ctx means the caller left.
func (h *SnapshotReadHandlers) generation(ctx context.Context, owner uuid.UUID, raw string) (db.Generation, *apierr.Error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() {
		return db.Generation{}, coreNotFound()
	}
	gen, err := h.store.ForkGeneration(ctx, owner, id)
	if err == nil {
		_, err = h.store.Sandbox(ctx, owner, gen.SandboxID)
	}
	switch {
	case errors.Is(err, db.ErrNotFound):
		return db.Generation{}, coreNotFound()
	case err != nil:
		return db.Generation{}, h.core.storeFailure(ctx, "read snapshot", err)
	case gen.ID != id || gen.OwnerID != owner:
		// The lookup contract makes this unreachable; fail closed.
		h.logger.ErrorContext(ctx, "api: snapshot lookup returned another generation")
		return db.Generation{}, coreInternal()
	case gen.Status != db.GenerationCompleted, gen.PurgedAt != nil, gen.DeletedAt != nil:
		return db.Generation{}, coreNotFound()
	}
	return gen, nil
}

// Errors of opening a snapshot, besides [db.ErrNotFound] for data that is gone.
var (
	// errSnapshotNodesBusy: asking again can help.
	errSnapshotNodesBusy = errors.New("api: no node has room to open the snapshot")
	// errSnapshotNodeFailed: the nodes that should open it failed.
	errSnapshotNodeFailed = errors.New("api: opening the snapshot failed")
	// errSnapshotProtocol: a node broke the inspector contract.
	errSnapshotProtocol = errors.New("api: the node broke the inspector contract")
)

// snapshotUnreadableError means that no node can read the snapshot. Its value is
// the reason.
type snapshotUnreadableError string

func (e snapshotUnreadableError) Error() string {
	return "api: no node can read the snapshot: " + string(e)
}

// inspectorConn is an open inspector with the client that reaches its node.
type inspectorConn struct {
	node, id string
	client   nodev1.NodeClient
	release  func()
}

// inspectorID names the inspector of gen that requests at now share.
func inspectorID(gen uuid.UUID, now time.Time) string {
	window := now.Unix() / int64(inspectorWindow/time.Second)
	return strings.ReplaceAll(gen.String(), "-", "") + "-" + strconv.FormatInt(window, 10)
}

// inspect opens gen and runs call on it. call returns nil once it holds
// everything it needs to start an answer; the caller then reads on and calls
// release. Nothing has been written to the client before that, so an inspector
// that went away, or a node that did, is tried once more: the same node may open
// the inspector again, a node that failed is not asked twice.
//
// Its other errors are those of opening, or call's own.
func (h *SnapshotReadHandlers) inspect(ctx context.Context, gen db.Generation,
	call func(ctx context.Context, client nodev1.NodeClient, inspectorID string) error,
) (release func(), err error) {
	var (
		avoid []string
		last  error
	)
	for range 2 {
		conn, err := h.open(ctx, gen, avoid)
		if err != nil {
			return nil, cmp.Or(last, err)
		}
		err = call(ctx, conn.client, conn.id)
		if err == nil {
			return conn.release, nil
		}
		conn.release()
		switch {
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case inspectReason(err) == nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR:
		case status.Code(err) == codes.Unavailable:
			avoid = append(avoid, conn.node)
		default:
			return nil, err
		}
		h.forgetNode(gen.ID)
		last = err
	}
	return nil, last
}

// open opens the inspector of gen on the first node that takes it: the one that
// lately had it, then the placer's candidates outside avoid. A node without room
// or without what the manifest needs is passed over; two that fail otherwise end
// the search.
func (h *SnapshotReadHandlers) open(ctx context.Context, gen db.Generation, avoid []string) (*inspectorConn, error) {
	var (
		id            = inspectorID(gen.ID, h.now())
		tried         = slices.Clone(avoid)
		busy, refused bool
		failures      int
	)
	// try returns an inspector, a final error, or neither to go on.
	try := func(node string) (*inspectorConn, error) {
		tried = append(tried, node)
		conn, err := h.openOn(ctx, node, id, gen)
		if ctx.Err() != nil {
			if conn != nil {
				conn.release()
			}
			return nil, ctx.Err()
		}
		switch status.Code(err) {
		case codes.OK:
			h.rememberNode(gen.ID, node)
			return conn, nil
		case codes.NotFound: // the manifest was deleted since the lookup
			return nil, db.ErrNotFound
		case codes.ResourceExhausted:
			busy = true
			return nil, nil
		case codes.FailedPrecondition, codes.Unimplemented:
			refused = true
			return nil, nil
		}
		h.logger.WarnContext(ctx, "api: open snapshot failed", "node_id", node, "error", downloadErrorName(err))
		if failures++; failures > 1 {
			return nil, errSnapshotNodeFailed
		}
		return nil, nil
	}

	if node := h.hintedNode(gen.ID); node != "" && !slices.Contains(tried, node) {
		if conn, err := try(node); conn != nil || err != nil {
			return conn, err
		}
	}
	candidates, err := h.nodes.InspectorNodes(ctx, scheduler.InspectorRequest{
		Image: gen.Image, Manifest: gen.ManifestKey, Exclude: tried,
	})
	for _, c := range candidates {
		if conn, err := try(c.Node.ID); conn != nil || err != nil {
			return conn, err
		}
	}
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case busy, errors.Is(err, scheduler.ErrNoCapacity) && failures == 0:
		return nil, errSnapshotNodesBusy
	case failures > 0:
		return nil, errSnapshotNodeFailed
	case refused, errors.Is(err, scheduler.ErrNoInspectorImage):
		return nil, snapshotUnreadableError(SnapshotReasonImage)
	case errors.Is(err, scheduler.ErrNoInspector):
		return nil, snapshotUnreadableError(SnapshotReasonInspector)
	}
	return nil, err
}

// openOn opens the inspector id of gen on one node.
func (h *SnapshotReadHandlers) openOn(ctx context.Context, node, id string, gen db.Generation) (*inspectorConn, error) {
	client, closeClient, err := h.clients(node)
	if err != nil {
		return nil, err
	}
	release := sync.OnceFunc(func() {
		if closeClient == nil {
			return
		}
		if err := closeClient(); err != nil {
			h.logger.Debug("api: close snapshot node client", "error", downloadErrorName(err))
		}
	})
	if client == nil {
		release()
		return nil, errSnapshotProtocol
	}
	octx, cancel := context.WithTimeout(ctx, inspectorOpenTimeout)
	defer cancel()
	if _, err := client.OpenInspector(octx, &nodev1.OpenInspectorRequest{
		InspectorId: id, ManifestKey: gen.ManifestKey, IdleSeconds: inspectorIdleSeconds,
	}); err != nil {
		release()
		return nil, err
	}
	return &inspectorConn{node: node, id: id, client: client, release: release}, nil
}

// hintedNode is the node that lately opened gen, or "".
func (h *SnapshotReadHandlers) hintedNode(gen uuid.UUID) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	hint, ok := h.hints[gen]
	if !ok || !h.now().Before(hint.until) {
		delete(h.hints, gen)
		return ""
	}
	return hint.node
}

// rememberNode records that node opened gen just now.
func (h *SnapshotReadHandlers) rememberNode(gen uuid.UUID, node string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	if len(h.hints) >= maxInspectorHints {
		for id, hint := range h.hints {
			if !now.Before(hint.until) {
				delete(h.hints, id)
			}
		}
		if len(h.hints) >= maxInspectorHints {
			clear(h.hints)
		}
	}
	h.hints[gen] = inspectorHint{node: node, until: now.Add(inspectorWindow)}
}

// forgetNode drops the hint of gen.
func (h *SnapshotReadHandlers) forgetNode(gen uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.hints, gen)
}

// inspectReason is the inspector's reason in err's details, or unspecified.
func inspectReason(err error) nodev1.InspectReason {
	for _, detail := range status.Convert(err).Details() {
		if d, ok := detail.(*nodev1.InspectError); ok {
			return d.GetReason()
		}
	}
	return nodev1.InspectReason_INSPECT_REASON_UNSPECIFIED
}

// fail answers a snapshot read that ended before its first byte. A caller that
// left gets nothing. Node text never reaches the client or the log, which name
// the gRPC code or the error's type.
func (h *SnapshotReadHandlers) fail(w http.ResponseWriter, r *http.Request, ctx context.Context, err error) {
	if r.Context().Err() != nil {
		return
	}
	if apiErr := h.readError(ctx, err); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
	}
}

// readError maps the error of a snapshot read to its answer.
func (h *SnapshotReadHandlers) readError(ctx context.Context, err error) *apierr.Error {
	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		// The request is alive, so its key ended: revoked, expired, or its access
		// was taken away.
		return coreUnauthorized()
	}
	if reason, ok := errors.AsType[snapshotUnreadableError](err); ok {
		return apierr.New(http.StatusConflict, apierr.CodeSnapshotUnreadable,
			"no node of this server can read the snapshot").WithDetail("reason", string(reason))
	}
	switch {
	case errors.Is(err, db.ErrNotFound):
		return coreNotFound()
	case errors.Is(err, errSnapshotNodesBusy):
		out := apierr.New(http.StatusServiceUnavailable, apierr.CodeOutOfCapacity,
			"no node has room to open the snapshot right now").Retryable(true).RetryAfterSeconds(snapshotReadRetryAfter)
		out.RetryAfter = snapshotReadRetryAfter
		return out
	case errors.Is(err, errSnapshotNodeFailed), errors.Is(err, errSnapshotProtocol), errors.Is(err, context.DeadlineExceeded):
		return h.nodeFailed(ctx, err)
	}
	switch inspectReason(err) {
	case nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH:
		return apierr.New(http.StatusNotFound, apierr.CodeNotFound, "no such path in this snapshot")
	case nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE:
		return apierr.New(http.StatusConflict, apierr.CodeBaseImageFile,
			"the file is unchanged from the base image, which a snapshot does not hold")
	case nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK:
		return apierr.New(http.StatusConflict, apierr.CodeIsSymlink,
			"the path is a symlink or goes through one; ask for its target")
	}
	st, ok := status.FromError(err)
	switch {
	case !ok:
		h.logger.ErrorContext(ctx, "api: read snapshot failed", "error", coreErrorName(err))
		return coreInternal()
	case st.Code() == codes.InvalidArgument:
		return fileInvalidPathMessage("the path is not a file or a folder of the snapshot")
	}
	return h.nodeFailed(ctx, err)
}

// nodeFailed logs a node's failure and returns its answer.
func (h *SnapshotReadHandlers) nodeFailed(ctx context.Context, err error) *apierr.Error {
	h.logger.WarnContext(ctx, "api: snapshot node call failed", "error", downloadErrorName(err))
	return apierr.New(http.StatusBadGateway, apierr.CodeSandboxDirectFailed,
		"reading the snapshot failed on its node").Retryable(true)
}

// tooManySnapshotReads is the answer of a read over a limit.
func tooManySnapshotReads() *apierr.Error {
	out := apierr.New(http.StatusTooManyRequests, apierr.CodeRateLimited,
		"too many snapshot reads are open; wait for one to end").RetryAfterSeconds(snapshotReadRetryAfter)
	out.RetryAfter = snapshotReadRetryAfter
	return out
}
