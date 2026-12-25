package api

// Command history (operations commandHistory, getCommand and commandLogs):
// the list of a sandbox's commands, one record, and the stored output of one
// stream. They read what the collector stored and, for what it has not stored
// yet, the node's journal (internal/cmdlog/reader); they never touch the
// guest, so they work while the sandbox is stopped. A sandbox with monitoring
// off answers 409 monitoring_off before anything is read.

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
)

// Route patterns of the command history.
const (
	// PathCommandHistory lists a sandbox's commands.
	PathCommandHistory = "/api/v1/sandboxes/{sandboxId}/command-history"
	// PathCommandHistoryItem is one command of the history.
	PathCommandHistoryItem = "/api/v1/sandboxes/{sandboxId}/command-history/{commandId}"
	// PathCommandHistoryLogs reads the stored output of one command.
	PathCommandHistoryLogs = "/api/v1/sandboxes/{sandboxId}/command-history/{commandId}/logs"
)

// ParamCommandID is the path parameter of the history item routes.
const ParamCommandID = "commandId"

// Success envelope discriminators of the history operations.
const (
	// TypeCommandList is the type of the history list.
	TypeCommandList = "command.list"
	// TypeCommandInfo is the type of one history record.
	TypeCommandInfo = "command.info"
	// TypeCommandLogs is the type of a read of stored output.
	TypeCommandLogs = "command.logs"
)

// Limits of the history operations (the v1 API).
const (
	// HistoryDefaultLimit is how many records a list returns without a limit.
	HistoryDefaultLimit = 20
	// HistoryMaxLimit is the most records one page of the list holds.
	HistoryMaxLimit = 100
	// HistoryMaxQuery is the most characters (runes) of the list's text filter.
	HistoryMaxQuery = 200
	// HistoryLogsMaxLimit is the most bytes one logs read returns.
	HistoryLogsMaxLimit = reader.MaxRead
	// historyMaxCursor bounds a cursor before it is decoded.
	historyMaxCursor = 256
)

var historyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// CommandListResponse is the 200 envelope of the history list.
type CommandListResponse struct {
	SuccessBase
	// Commands is newest first.
	Commands []CommandRecord `json:"commands"`
	// NextCursor is the cursor of the next page, null on the last.
	NextCursor *string `json:"nextCursor"`
}

// CommandInfoResponse is the 200 envelope of one history record.
type CommandInfoResponse struct {
	SuccessBase
	Command CommandRecord `json:"command"`
}

// CommandLogsResponse is the 200 envelope of a read of stored output. Data is
// text (encoding utf8) or the exact bytes (encoding base64). Offset is the
// position of the first byte of the data, larger than the requested offset
// only when the bytes in between were not kept; NextOffset is where to read
// on; Done: the command ended and the read reached the end of the stream.
type CommandLogsResponse struct {
	SuccessBase
	CommandID  string `json:"commandId"`
	Stream     string `json:"stream"`
	Offset     int64  `json:"offset"`
	NextOffset int64  `json:"nextOffset"`
	Size       int64  `json:"size"`
	Encoding   string `json:"encoding"`
	Data       string `json:"data"`
	Done       bool   `json:"done"`
}

// HistoryStore is the part of the database the history operations use.
type HistoryStore interface {
	// SandboxMonitoring answers db.ErrNotFound for an unknown, foreign or
	// deleted sandbox.
	SandboxMonitoring(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error)
	CommandHistory(ctx context.Context, owner uuid.UUID, p db.CommandHistoryParams) ([]db.CommandRecord, *db.HistoryCursor, error)
	CommandByID(ctx context.Context, owner uuid.UUID, sandboxID, commandID string) (db.CommandRecord, error)
	SegmentsFrom(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, offset, before int64, limit int) ([]db.OutputSegment, error)
}

// HistoryOutput reads stored command output; *reader.Reader implements it.
type HistoryOutput interface {
	Read(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, stream db.OutputStream, offset int64, limit int) (reader.Result, error)
}

// HistoryOptions are the dependencies of the history handlers.
type HistoryOptions struct {
	// Store is required.
	Store HistoryStore
	// Objects is the object store of the install; nil when there is none.
	Objects objstore.Store
	// Clients opens clients for nodes; nil reads stored output only.
	Clients NodeClientFactory
	// Output replaces the reader the handlers build from Store, Objects and
	// Clients. A test seam.
	Output HistoryOutput
	// Logger receives operational failures, never output or command text.
	// Nil discards them.
	Logger *slog.Logger
	// AnswerWriteTimeout is how long one piece (16 KiB) of an answer may take
	// to be accepted by the client; the deadline restarts with each piece. Zero
	// uses DefaultCommandAnswerWriteTimeout; a negative value sets none.
	AnswerWriteTimeout time.Duration
	// AnswerTotalTimeout is the most time writing one answer may take in all.
	// Zero uses DefaultCommandAnswerTotalTimeout; a negative value sets none.
	AnswerTotalTimeout time.Duration
	// LogsMaxReads is how many logs reads (reading and decoding, not writing to
	// the client) run at once in this process. Zero uses DefaultLogsMaxReads.
	LogsMaxReads int
	// LogsMaxReadsPerAccount is how many of them one account may hold. Zero
	// uses DefaultLogsMaxReadsPerAccount.
	LogsMaxReadsPerAccount int
	// LogsWait is how long a read that finds no place waits for one before the
	// 429 rate_limited answer. Zero uses DefaultLogsWait.
	LogsWait time.Duration
}

// HistoryHandlers are the three history routes.
type HistoryHandlers struct {
	List http.HandlerFunc
	Get  http.HandlerFunc
	Logs http.HandlerFunc
}

type historyHandler struct {
	store  HistoryStore
	output HistoryOutput
	logger *slog.Logger
	// answerTimeout is the deadline of one piece of an answer, answerTotal that of
	// the whole answer; logsLimit caps the logs reads at once.
	answerTimeout, answerTotal time.Duration
	logsLimit                  *logsLimiter
}

// NewHistoryHandlers returns the history handlers.
func NewHistoryHandlers(opts HistoryOptions) (HistoryHandlers, error) {
	if opts.Store == nil {
		return HistoryHandlers{}, errors.New("api: history handlers need a store")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	out := opts.Output
	if out == nil {
		cfg := reader.Config{Store: opts.Store, Logger: logger}
		if opts.Objects != nil {
			cfg.Objects = opts.Objects
		}
		if opts.Clients != nil {
			cfg.Nodes = historyNodes{clients: opts.Clients}
		}
		rd, err := reader.New(cfg)
		if err != nil {
			return HistoryHandlers{}, err
		}
		out = rd
	}
	h := &historyHandler{
		store: opts.Store, output: out, logger: logger,
		answerTimeout: cmp.Or(opts.AnswerWriteTimeout, DefaultCommandAnswerWriteTimeout),
		answerTotal:   cmp.Or(opts.AnswerTotalTimeout, DefaultCommandAnswerTotalTimeout),
		logsLimit: newLogsLimiter(
			cmp.Or(opts.LogsMaxReads, DefaultLogsMaxReads),
			cmp.Or(opts.LogsMaxReadsPerAccount, DefaultLogsMaxReadsPerAccount),
			cmp.Or(opts.LogsWait, DefaultLogsWait)),
	}
	return HistoryHandlers{List: h.list, Get: h.get, Logs: h.logs}, nil
}

// RegisterHistory adds the history routes to mux. A nil handler leaves its
// route unregistered.
func RegisterHistory(mux authz.Mux, h HistoryHandlers) {
	handle := func(pattern string, handler http.HandlerFunc) {
		if handler != nil {
			mux.HandleFunc(pattern, handler)
		}
	}
	handle("GET "+PathCommandHistory, h.List)
	handle("GET "+PathCommandHistoryItem, h.Get)
	handle("GET "+PathCommandHistoryLogs, h.Logs)
}

// --- shared steps ---------------------------------------------------------------------

// begin authenticates, validates the ids and checks that the sandbox exists
// and records history. It writes the error itself and returns false when the
// request is over.
func (h *historyHandler) begin(w http.ResponseWriter, r *http.Request, needCommand bool) (owner uuid.UUID, sandboxID, commandID string, ok bool) {
	identity, has := auth.IdentityFrom(r.Context())
	if !has || identity.Owner == "" {
		apierr.WriteError(w, r, apierr.New(http.StatusUnauthorized, apierr.CodeUnauthorized, "unauthorized"))
		return uuid.UUID{}, "", "", false
	}
	owner, err := uuid.Parse(identity.Owner)
	if err != nil || owner == uuid.Nil() {
		apierr.WriteError(w, r, apierr.New(http.StatusUnauthorized, apierr.CodeUnauthorized, "unauthorized"))
		return uuid.UUID{}, "", "", false
	}
	sandboxID = r.PathValue(ParamSandboxID)
	commandID = r.PathValue(ParamCommandID)
	if !historyIDPattern.MatchString(sandboxID) || (needCommand && !historyIDPattern.MatchString(commandID)) {
		// The same 404 as an unknown id; nothing is looked up.
		apierr.WriteError(w, r, commandNotFound())
		return uuid.UUID{}, "", "", false
	}
	return owner, sandboxID, commandID, true
}

// monitoring answers 404 for an unknown sandbox and 409 monitoring_off. It
// returns true when history may be read.
func (h *historyHandler) monitoring(w http.ResponseWriter, r *http.Request, owner uuid.UUID, sandboxID string) bool {
	on, err := h.store.SandboxMonitoring(r.Context(), owner, sandboxID)
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, commandNotFound())
		return false
	case err != nil:
		h.fail(w, r, "monitoring", err)
		return false
	case !on:
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeMonitoringOff,
			"monitoring is off for this sandbox").Retryable(false))
		return false
	}
	return true
}

// fail answers an internal fault (or nothing, when the client went away).
func (h *historyHandler) fail(w http.ResponseWriter, r *http.Request, step string, err error) {
	if r.Context().Err() != nil {
		return
	}
	h.logger.ErrorContext(r.Context(), "api: command history failed",
		"step", step, "error", commandErrorName(err))
	apierr.WriteError(w, r, commandInternal())
}

// record reads one history record: a command that never left the starting
// state is not history, and a private one is history for the sandbox's creator
// alone.
func (h *historyHandler) record(w http.ResponseWriter, r *http.Request, owner uuid.UUID, sandboxID, commandID string) (db.CommandRecord, bool) {
	rec, err := h.store.CommandByID(r.Context(), owner, sandboxID, commandID)
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, commandNotFound())
		return db.CommandRecord{}, false
	case err != nil:
		h.fail(w, r, "command", err)
		return db.CommandRecord{}, false
	case rec.Status == db.CommandStarting, rec.Private && !readsPrivate(r.Context()):
		apierr.WriteError(w, r, commandNotFound())
		return db.CommandRecord{}, false
	}
	return rec, true
}

// --- list -------------------------------------------------------------------------------

func (h *historyHandler) list(w http.ResponseWriter, r *http.Request) {
	owner, sandboxID, _, ok := h.begin(w, r, false)
	if !ok {
		return
	}
	q, apiErr := parseHistoryQuery(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !h.monitoring(w, r, owner, sandboxID) {
		return
	}
	recs, next, err := h.store.CommandHistory(r.Context(), owner, db.CommandHistoryParams{
		SandboxID: sandboxID, Modes: q.modes, Q: q.q, Limit: q.limit, After: q.after,
		HidePrivate: !readsPrivate(r.Context()),
	})
	if errors.Is(err, db.ErrNotFound) {
		apierr.WriteError(w, r, commandNotFound())
		return
	}
	if err != nil {
		h.fail(w, r, "list", err)
		return
	}
	resp := CommandListResponse{
		SuccessBase: success(TypeCommandList),
		Commands:    make([]CommandRecord, 0, len(recs)),
	}
	for _, rec := range recs {
		resp.Commands = append(resp.Commands, commandRecordWire(rec))
	}
	if next != nil {
		resp.NextCursor = new(encodeHistoryCursor(*next))
	}
	h.writeAnswer(w, TypeCommandList, resp)
}

// writeAnswer writes a success envelope under the write deadlines: a piece at a
// time, each with a fresh deadline, and the whole within the total one. A write
// that fails or runs out of time ends the answer without a second one.
func (h *historyHandler) writeAnswer(w http.ResponseWriter, typ string, v any) {
	out := newDeadlineResponse(w, h.answerTimeout, h.answerTotal)
	apierr.Write(out, http.StatusOK, typ, v)
	_ = out.finish()
}

// historyQuery is the validated query of the list.
type historyQuery struct {
	modes []db.CommandMode
	q     string
	limit int
	after *db.HistoryCursor
}

// parseHistoryQuery is strict: unknown and repeated parameters, empty modes
// and values out of range are invalid_query.
func parseHistoryQuery(r *http.Request) (historyQuery, *apierr.Error) {
	q := historyQuery{limit: HistoryDefaultLimit}
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return q, apiErr
	}
	if apiErr := historyCheckNames(values, "mode", "q", "limit", "cursor"); apiErr != nil {
		return q, apiErr
	}
	if v, ok := values["mode"]; ok {
		modes, valid := parseHistoryModes(v[0])
		if !valid {
			return q, coreInvalidQuery("mode", "must be a comma-separated list of sync, stream, detached, process or commands")
		}
		q.modes = modes
	}
	if v, ok := values["q"]; ok {
		if utf8.RuneCountInString(v[0]) > HistoryMaxQuery || !utf8.ValidString(v[0]) || strings.IndexByte(v[0], 0) >= 0 {
			return q, coreInvalidQuery("q", "must be valid text of at most 200 characters")
		}
		q.q = v[0]
	}
	if v, ok := values["limit"]; ok {
		n, valid := parseStrictInt(v[0], 1, HistoryMaxLimit)
		if !valid {
			return q, coreInvalidQuery("limit", "must be an integer from 1 to 100")
		}
		q.limit = int(n)
	}
	if v, ok := values["cursor"]; ok {
		c, valid := decodeHistoryCursor(v[0])
		if !valid {
			return q, coreInvalidQuery("cursor", "is not a cursor of this list")
		}
		q.after = &c
	}
	return q, nil
}

// historyCheckNames rejects names outside allowed and repeated names, the
// first in sorted order.
func historyCheckNames(values url.Values, allowed ...string) *apierr.Error {
	for _, name := range slices.Sorted(maps.Keys(values)) {
		if !slices.Contains(allowed, name) {
			return coreInvalidQuery(name, "unsupported query parameter")
		}
		if len(values[name]) != 1 {
			return coreInvalidQuery(name, "must appear at most once")
		}
	}
	return nil
}

// parseStrictInt parses a decimal integer made of digits only, in [lo, hi].
func parseStrictInt(s string, lo, hi int64) (int64, bool) {
	if s == "" || len(s) > 19 {
		return 0, false
	}
	var n int64
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
		if n < 0 {
			return 0, false
		}
	}
	return n, n >= lo && n <= hi
}

// parseHistoryModes reads the comma-separated mode list; commands stands for
// sync, stream and detached. Empty items are invalid.
func parseHistoryModes(s string) ([]db.CommandMode, bool) {
	var modes []db.CommandMode
	for item := range strings.SplitSeq(s, ",") {
		switch item {
		case "commands":
			modes = append(modes, db.CommandModeSync, db.CommandModeStream, db.CommandModeDetached)
		case "sync", "stream", "detached", "process":
			modes = append(modes, db.CommandMode(item))
		default:
			return nil, false
		}
	}
	slices.Sort(modes)
	return slices.Compact(modes), true
}

// A cursor is the creation time and id of the last row of a page, so rows
// added meanwhile do not move the next page.
func encodeHistoryCursor(c db.HistoryCursor) string {
	raw := c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeHistoryCursor(s string) (db.HistoryCursor, bool) {
	if s == "" || len(s) > historyMaxCursor {
		return db.HistoryCursor{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return db.HistoryCursor{}, false
	}
	at, id, found := strings.Cut(string(raw), "|")
	if !found || !historyIDPattern.MatchString(id) {
		return db.HistoryCursor{}, false
	}
	created, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return db.HistoryCursor{}, false
	}
	return db.HistoryCursor{CreatedAt: created, ID: id}, true
}

// --- one record -------------------------------------------------------------------------

func (h *historyHandler) get(w http.ResponseWriter, r *http.Request) {
	owner, sandboxID, commandID, ok := h.begin(w, r, true)
	if !ok {
		return
	}
	values, apiErr := coreParseQuery(r)
	if apiErr == nil {
		apiErr = coreRejectUnknownQuery(values)
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !h.monitoring(w, r, owner, sandboxID) {
		return
	}
	rec, ok := h.record(w, r, owner, sandboxID, commandID)
	if !ok {
		return
	}
	h.writeAnswer(w, TypeCommandInfo, CommandInfoResponse{
		SuccessBase: success(TypeCommandInfo),
		Command:     commandRecordWire(rec),
	})
}
