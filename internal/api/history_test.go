package api_test

// Tests of the command-history operations (list, one record, stored output)
// over an in-memory stand-in for the database and the node
// (internal/cmdlog/readertest). Every answer is validated against
// api/bbraft-v1.yaml. The real SQL (keyset paging, the monitoring column) is
// covered by internal/server/history_integration_test.go, which needs Postgres.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/readertest"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// historyFake is the history store over a readertest.World: the world holds
// the output of one command (world.Command); recs hold the listed records.
type historyFake struct {
	*readertest.World

	mu         sync.Mutex
	monitoring bool
	gone       bool // the sandbox is deleted
	recs       []db.CommandRecord
	reads      int // calls that read commands, records or segments
}

func newHistoryFake(t *testing.T) *historyFake {
	t.Helper()
	return &historyFake{World: readertest.NewWorld(t), monitoring: true}
}

func (f *historyFake) check(owner uuid.UUID, sandbox string) error {
	if owner != f.Owner || sandbox != f.World.Sandbox || f.gone {
		return db.ErrNotFound
	}
	return nil
}

func (f *historyFake) SandboxMonitoring(_ context.Context, owner uuid.UUID, sandbox string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(owner, sandbox); err != nil {
		return false, err
	}
	return f.monitoring, nil
}

func (f *historyFake) CommandByID(ctx context.Context, owner uuid.UUID, sandbox, command string) (db.CommandRecord, error) {
	f.mu.Lock()
	f.reads++
	for _, r := range f.recs {
		if r.CommandID == command && f.check(owner, sandbox) == nil {
			f.mu.Unlock()
			return r, nil
		}
	}
	f.mu.Unlock()
	if f.gone {
		return db.CommandRecord{}, db.ErrNotFound
	}
	return f.World.CommandByID(ctx, owner, sandbox, command)
}

func (f *historyFake) SegmentsFrom(ctx context.Context, owner uuid.UUID, sandbox, command string, s db.OutputStream, offset, before int64, limit int) ([]db.OutputSegment, error) {
	f.mu.Lock()
	f.reads++
	f.mu.Unlock()
	return f.World.SegmentsFrom(ctx, owner, sandbox, command, s, offset, before, limit)
}

// CommandHistory has the semantics of the SQL: newest first by (created, id),
// "starting" rows are not history, q is a case-insensitive substring, After
// is exclusive.
func (f *historyFake) CommandHistory(_ context.Context, owner uuid.UUID, p db.CommandHistoryParams) ([]db.CommandRecord, *db.HistoryCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if err := f.check(owner, p.SandboxID); err != nil {
		return nil, nil, err
	}
	limit := p.Limit
	if limit < 1 || limit > 100 {
		limit = 20
	}
	rows := slices.Clone(f.recs)
	slices.SortFunc(rows, func(a, b db.CommandRecord) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(b.CommandID, a.CommandID)
	})
	var out []db.CommandRecord
	for _, r := range rows {
		switch {
		case r.Status == db.CommandStarting,
			len(p.Modes) > 0 && !slices.Contains(p.Modes, r.Mode),
			p.Q != "" && !strings.Contains(strings.ToLower(r.Command), strings.ToLower(p.Q)),
			p.After != nil && !(r.CreatedAt.Before(p.After.CreatedAt) || (r.CreatedAt.Equal(p.After.CreatedAt) && r.CommandID < p.After.ID)):
			continue
		}
		out = append(out, r)
		if len(out) == limit+1 {
			break
		}
	}
	var next *db.HistoryCursor
	if len(out) > limit {
		out = out[:limit]
		next = &db.HistoryCursor{CreatedAt: out[limit-1].CreatedAt, ID: out[limit-1].CommandID}
	}
	return out, next, nil
}

func (f *historyFake) addRecord(id string, mode db.CommandMode, command string, created time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recs = append(f.recs, db.CommandRecord{
		CommandID: id, OwnerID: f.Owner, SandboxID: f.World.Sandbox, Mode: mode, Command: command,
		Status: db.CommandExited, StartedAt: created, CreatedAt: created,
	})
}

func (f *historyFake) readCount() int { f.mu.Lock(); defer f.mu.Unlock(); return f.reads }

// historyEnv is a handler over a fake plus a validator of every answer.
type historyEnv struct {
	t     *testing.T
	f     *historyFake
	mux   *http.ServeMux
	spec  *compat.Validator
	logs  *bytes.Buffer
	owner string
}

func newHistoryEnv(t *testing.T, mutate func(*api.HistoryOptions)) *historyEnv {
	t.Helper()
	f := newHistoryFake(t)
	logs := &bytes.Buffer{}
	opts := api.HistoryOptions{
		Store: f, Objects: f.Objects,
		Clients: func(string) (nodev1.NodeClient, func() error, error) { return f.NodeClient(), nil, nil },
		Logger:  slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if mutate != nil {
		mutate(&opts)
	}
	h, err := api.NewHistoryHandlers(opts)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterHistory(mux, h)
	return &historyEnv{t: t, f: f, mux: mux, spec: historySpecFor(t), logs: logs, owner: f.Owner.String()}
}

// historySpecs shares one loaded spec between the subtests of a test; the
// parent test registers it with historyShareSpec.
var historySpecs sync.Map // *testing.T (parent) -> *compat.Validator

func historyShareSpec(t *testing.T) {
	t.Helper()
	historySpecs.Store(t.Name(), compat.Load(t))
	t.Cleanup(func() { historySpecs.Delete(t.Name()) })
}

func historySpecFor(t *testing.T) *compat.Validator {
	t.Helper()
	name := t.Name()
	for {
		if v, ok := historySpecs.Load(name); ok {
			return v.(*compat.Validator)
		}
		i := strings.LastIndexByte(name, '/')
		if i < 0 {
			return compat.Load(t)
		}
		name = name[:i]
	}
}

// do serves one GET as owner (empty: the environment's) and validates the
// answer against the spec.
func (e *historyEnv) do(path string, owner ...string) *httptest.ResponseRecorder {
	e.t.Helper()
	o := e.owner
	if len(owner) > 0 {
		o = owner[0]
	}
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if o != "-" {
		req = req.WithContext(auth.WithIdentity(req.Context(), auth.Identity{Owner: o, KeyID: "key_test"}))
	}
	rec := httptest.NewRecorder()
	e.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		if op := historyOperation(path); op != "" {
			if err := e.spec.Response(op, rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
				e.t.Errorf("GET %s: answer does not validate: %v\nbody: %.300s", path, err, rec.Body.String())
			}
		}
	}
	return rec
}

func historyOperation(path string) string {
	p, _, _ := strings.Cut(path, "?")
	switch parts := strings.Split(strings.Trim(p, "/"), "/"); {
	case len(parts) == 5 && parts[4] == "command-history":
		return "commandHistory"
	case len(parts) == 6 && parts[4] == "command-history":
		return "getCommand"
	case len(parts) == 7 && parts[4] == "command-history" && parts[6] == "logs":
		return "commandLogs"
	}
	return ""
}

func (e *historyEnv) listPath(query string) string {
	p := "/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history"
	if query != "" {
		p += "?" + query
	}
	return p
}

func (e *historyEnv) logsPath(command, query string) string {
	p := "/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/" + command + "/logs"
	if query != "" {
		p += "?" + query
	}
	return p
}

func historyDecode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode: %v\n%s", err, rec.Body.String())
	}
	return v
}

// historyErr returns status and code of an error answer.
func historyErr(t *testing.T, rec *httptest.ResponseRecorder) (int, string) {
	t.Helper()
	var v struct {
		OK   bool   `json:"ok"`
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil || v.OK {
		t.Fatalf("not an error answer (%d): %s", rec.Code, rec.Body.String())
	}
	return rec.Code, v.Code
}

// collapse turns every run of U+FFFD into one.
func collapse(s string) string {
	for strings.Contains(s, "\uFFFD\uFFFD") {
		s = strings.ReplaceAll(s, "\uFFFD\uFFFD", "\uFFFD")
	}
	return s
}

func TestHistoryRoutesAreInTheSpec(t *testing.T) {
	spec := compat.Load(t)
	for _, p := range []string{api.PathCommandHistory, api.PathCommandHistoryItem, api.PathCommandHistoryLogs} {
		if !spec.HasOperation(http.MethodGet, p) {
			t.Errorf("GET %s is registered but absent from api/bbraft-v1.yaml", p)
		}
	}
}

// TestHistoryListQuery: the list's parameters and limits; unknown and
// repeated parameters are 400 invalid_query.
func TestHistoryListQuery(t *testing.T) {
	e := newHistoryEnv(t, nil)
	long := func(n int, r string) string { return strings.Repeat(r, n) }
	for _, tc := range []struct {
		query string
		code  int // 200 or 400
	}{
		{"", 200},
		{"limit=1", 200}, {"limit=100", 200}, {"limit=20", 200},
		{"limit=0", 400}, {"limit=101", 400}, {"limit=-1", 400}, {"limit=abc", 400}, {"limit=", 400},
		{"limit=%2B5", 400}, {"limit=1.5", 400}, {"limit=1e1", 400}, {"limit=+5", 400}, {"limit=%201", 400},
		{"limit=99999999999999999999", 400}, {"limit=5&limit=6", 400},
		{"mode=sync", 200}, {"mode=stream", 200}, {"mode=detached", 200}, {"mode=process", 200}, {"mode=commands", 200},
		{"mode=sync,detached", 200}, {"mode=commands,process", 200}, {"mode=sync,sync", 200},
		{"mode=", 400}, {"mode=,", 400}, {"mode=sync,", 400}, {"mode=sync,,stream", 400}, {"mode=Sync", 400}, {"mode=all", 400},
		{"mode=sync&mode=stream", 400}, {"mode=%20sync", 400},
		{"q=npm", 200}, {"q=", 200}, {"q=" + long(200, "a"), 200}, {"q=" + long(201, "a"), 400},
		{"q=" + url.QueryEscape(long(200, "é")), 200}, {"q=" + url.QueryEscape(long(201, "é")), 400},
		{"q=%FF", 400}, {"q=a%00b", 400}, {"q=a&q=b", 400},
		{"cursor=", 400}, {"cursor=!!!", 400}, {"cursor=" + base64.RawURLEncoding.EncodeToString([]byte("nonsense")), 400},
		{"cursor=" + long(300, "A"), 400}, {"cursor=a&cursor=b", 400},
		{"sort=asc", 400}, {"Limit=5", 400}, {"limit=5&bogus=1", 400}, {"%zz=1", 400},
	} {
		rec := e.do(e.listPath(tc.query))
		if rec.Code != tc.code {
			t.Errorf("?%s: status %d, want %d: %s", tc.query, rec.Code, tc.code, rec.Body.String())
			continue
		}
		if tc.code == 400 {
			if _, code := historyErr(t, rec); code != "invalid_query" {
				t.Errorf("?%s: code %q, want invalid_query", tc.query, code)
			}
		}
	}
}

// TestHistoryListFilters: modes, the text filter and the shape of an empty
// list.
func TestHistoryListFilters(t *testing.T) {
	e := newHistoryEnv(t, nil)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for i, m := range []struct {
		mode db.CommandMode
		cmd  string
	}{
		{db.CommandModeSync, "npm run build"}, {db.CommandModeStream, "tail -f log"}, {db.CommandModeDetached, "NPM test"},
		{db.CommandModeProcess, "setup.sh"}, {db.CommandModeSync, "echo 100%_done"},
	} {
		e.f.addRecord(fmt.Sprintf("cmd_%02d", i), m.mode, m.cmd, base.Add(time.Duration(i)*time.Second))
	}
	list := func(q string) []string {
		resp := historyDecode[api.CommandListResponse](t, e.do(e.listPath(q)))
		var ids []string
		for _, c := range resp.Commands {
			ids = append(ids, c.CommandID)
		}
		return ids
	}
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{"", []string{"cmd_04", "cmd_03", "cmd_02", "cmd_01", "cmd_00"}},
		{"mode=commands", []string{"cmd_04", "cmd_02", "cmd_01", "cmd_00"}},
		{"mode=process", []string{"cmd_03"}},
		{"mode=sync,detached", []string{"cmd_04", "cmd_02", "cmd_00"}},
		{"mode=sync&limit=1", []string{"cmd_04"}},
		{"q=npm", []string{"cmd_02", "cmd_00"}},
		{"q=NpM+Run", []string{"cmd_00"}},
		{"q=100%25_", []string{"cmd_04"}},
		{"q=nothing", nil},
	} {
		if got := list(tc.query); !slices.Equal(got, tc.want) {
			t.Errorf("?%s = %v, want %v", tc.query, got, tc.want)
		}
	}
	rec := e.do(e.listPath("q=nothing"))
	if !strings.Contains(rec.Body.String(), `"commands":[]`) || !strings.Contains(rec.Body.String(), `"nextCursor":null`) {
		t.Errorf("empty list shape: %s", rec.Body.String())
	}
	// A record that never left the starting state is not history.
	e.f.mu.Lock()
	e.f.recs = append(e.f.recs, db.CommandRecord{CommandID: "cmd_zz", OwnerID: e.f.Owner, SandboxID: e.f.World.Sandbox, Mode: db.CommandModeSync, Command: "x", Status: db.CommandStarting, CreatedAt: base.Add(time.Hour)})
	e.f.mu.Unlock()
	if got := list(""); len(got) != 5 {
		t.Errorf("starting row listed: %v", got)
	}
	if rec := e.do(e.listPath("") + "/../cmd_zz"); rec.Code == http.StatusOK {
		t.Errorf("path trick: %d", rec.Code)
	}
	if rec := e.do("/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/cmd_zz"); rec.Code != http.StatusNotFound {
		t.Errorf("starting record by id: %d", rec.Code)
	}
}

// TestHistoryCursorPaging: a cursor stays valid while rows are added, and the
// pages together are exactly the rows that existed when the first page was
// read, with no repeat and no skip.
func TestHistoryCursorPaging(t *testing.T) {
	e := newHistoryEnv(t, nil)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for i := range 25 {
		// Some rows share a creation time: the id breaks the tie.
		e.f.addRecord(fmt.Sprintf("cmd_%02d", i), db.CommandModeSync, "c"+strconv.Itoa(i), base.Add(time.Duration(i/3)*time.Second))
	}
	var got []string
	cursor, page := "", 0
	for {
		q := "limit=10"
		if cursor != "" {
			q += "&cursor=" + url.QueryEscape(cursor)
		}
		resp := historyDecode[api.CommandListResponse](t, e.do(e.listPath(q)))
		for _, c := range resp.Commands {
			got = append(got, c.CommandID)
		}
		page++
		if page == 1 {
			// Rows added between the pages are newer than the cursor.
			for i := range 4 {
				e.f.addRecord(fmt.Sprintf("cmd_new%d", i), db.CommandModeSync, "late", base.Add(time.Hour+time.Duration(i)*time.Second))
			}
		}
		if resp.NextCursor == nil {
			break
		}
		cursor = *resp.NextCursor
		if page > 10 {
			t.Fatal("too many pages")
		}
	}
	if len(got) != 25 || page != 3 {
		t.Fatalf("%d rows in %d pages: %v", len(got), page, got)
	}
	seen := map[string]bool{}
	for _, id := range got {
		if seen[id] || strings.HasPrefix(id, "cmd_new") {
			t.Fatalf("repeat or late row %s in %v", id, got)
		}
		seen[id] = true
	}
	if !slices.IsSortedFunc(got, func(a, b string) int { return strings.Compare(b, a) }) {
		t.Fatalf("not newest first: %v", got)
	}
	// A page exactly at the end has no cursor.
	e2 := newHistoryEnv(t, nil)
	for i := range 3 {
		e2.f.addRecord(fmt.Sprintf("cmd_%d", i), db.CommandModeSync, "x", base.Add(time.Duration(i)*time.Second))
	}
	if resp := historyDecode[api.CommandListResponse](t, e2.do(e2.listPath("limit=3"))); resp.NextCursor != nil || len(resp.Commands) != 3 {
		t.Fatalf("last page: %+v", resp)
	}
}

// TestHistoryNotFoundAndMonitoring: foreign, deleted and unknown ids are the
// same 404; monitoring off is 409 before anything is read.
func TestHistoryNotFoundAndMonitoring(t *testing.T) {
	e := newHistoryEnv(t, nil)
	e.f.addRecord("cmd_one", db.CommandModeSync, "echo", time.Now())
	e.f.IndexData(db.StreamStdout, []byte("hello"))
	e.f.End()
	cmd := e.f.Command
	foreign := uuid.New().String()

	normalize := func(rec *httptest.ResponseRecorder) string {
		var v map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
			t.Fatalf("body: %s", rec.Body.String())
		}
		delete(v, "requestId")
		b, _ := json.Marshal(v, json.Deterministic(true))
		return fmt.Sprintf("%d %s", rec.Code, b)
	}
	var want string
	for name, rec := range map[string]*httptest.ResponseRecorder{
		"list, unknown sandbox": e.do("/api/v1/sandboxes/bx_unknown/command-history"),
		"list, foreign owner":   e.do(e.listPath(""), foreign),
		"get, unknown sandbox":  e.do("/api/v1/sandboxes/bx_unknown/command-history/cmd_one"),
		"get, foreign owner":    e.do("/api/v1/sandboxes/"+e.f.World.Sandbox+"/command-history/cmd_one", foreign),
		"get, unknown command":  e.do("/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/cmd_nope"),
		"get, odd command id":   e.do("/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/a%00b"),
		"get, long command id":  e.do("/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/" + strings.Repeat("a", 200)),
		"logs, unknown command": e.do(e.logsPath("cmd_nope", "")),
		"logs, foreign owner":   e.do(e.logsPath(cmd, ""), foreign),
		"logs, unknown sandbox": e.do("/api/v1/sandboxes/bx_unknown/command-history/" + cmd + "/logs"),
		"logs, odd sandbox id":  e.do("/api/v1/sandboxes/a%00b/command-history/" + cmd + "/logs"),
	} {
		got := normalize(rec)
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s: %s", name, got)
			continue
		}
		if want == "" {
			want = got
		}
		if got != want {
			t.Errorf("%s: %s\n differs from %s", name, got, want)
		}
	}
	// A deleted sandbox.
	e.f.mu.Lock()
	e.f.gone = true
	e.f.mu.Unlock()
	for _, p := range []string{e.listPath(""), "/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/cmd_one", e.logsPath(cmd, "")} {
		if got := normalize(e.do(p)); got != want {
			t.Errorf("deleted sandbox %s: %s", p, got)
		}
	}
	e.f.mu.Lock()
	e.f.gone, e.f.monitoring = false, false
	e.f.mu.Unlock()

	// Monitoring off: 409 for the three, nothing read.
	before := e.f.readCount()
	for _, p := range []string{e.listPath(""), e.listPath("limit=3"), "/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/cmd_one", e.logsPath(cmd, ""), e.logsPath(cmd, "encoding=base64")} {
		rec := e.do(p)
		if status, code := historyErr(t, rec); status != http.StatusConflict || code != "monitoring_off" {
			t.Errorf("%s: %d %s", p, status, code)
		}
	}
	if n := e.f.readCount() - before; n != 0 {
		t.Errorf("monitoring off, yet %d reads of commands, records or segments", n)
	}
	// An unknown sandbox is still 404, not 409; a bad query is 400 first.
	if rec := e.do("/api/v1/sandboxes/bx_unknown/command-history"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown sandbox: %d", rec.Code)
	}
	if rec := e.do(e.listPath("limit=0")); rec.Code != http.StatusBadRequest {
		t.Errorf("bad query with monitoring off: %d", rec.Code)
	}
	// Without identity: 401 and nothing read.
	if rec := e.do(e.listPath(""), "-"); rec.Code != http.StatusUnauthorized {
		t.Errorf("no identity: %d", rec.Code)
	}
}

// TestHistoryLogsQuery: the logs parameters.
func TestHistoryLogsQuery(t *testing.T) {
	e := newHistoryEnv(t, nil)
	e.f.IndexData(db.StreamStdout, []byte("hello"))
	e.f.End()
	if err := e.f.Complete(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		query string
		code  int
	}{
		{"", 200}, {"stream=stdout", 200}, {"stream=stderr", 200}, {"stream=both", 400}, {"stream=", 400}, {"stream=STDOUT", 400},
		{"offset=0", 200}, {"offset=5", 200}, {"offset=99999", 200}, {"offset=-1", 400}, {"offset=x", 400}, {"offset=", 400}, {"offset=1.0", 400},
		{"offset=9223372036854775808", 400}, {"offset=4611686018427387905", 400},
		{"limit=1", 200}, {"limit=1048576", 200}, {"limit=1048577", 400}, {"limit=0", 400}, {"limit=", 400}, {"limit=-3", 400},
		{"encoding=utf8", 200}, {"encoding=base64", 200}, {"encoding=hex", 400}, {"encoding=", 400}, {"encoding=BASE64", 400},
		{"stream=stdout&stream=stderr", 400}, {"offset=1&offset=2", 400}, {"limit=1&limit=2", 400}, {"encoding=utf8&encoding=utf8", 400},
		{"tail=5", 400}, {"stdoutOffset=0", 400},
	} {
		rec := e.do(e.logsPath(e.f.Command, tc.query))
		if rec.Code != tc.code {
			t.Errorf("?%s: status %d, want %d: %s", tc.query, rec.Code, tc.code, rec.Body.String())
			continue
		}
		if tc.code == 400 {
			if _, code := historyErr(t, rec); code != "invalid_query" {
				t.Errorf("?%s: code %q", tc.query, code)
			}
		}
	}
	// The record endpoint takes no parameters either.
	if rec := e.do("/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/" + e.f.Command + "?x=1"); rec.Code != http.StatusBadRequest {
		t.Errorf("record with a parameter: %d", rec.Code)
	}
	// Defaults: stdout, offset 0, utf8.
	resp := historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, "")))
	if resp.Stream != "stdout" || resp.Encoding != "utf8" || resp.Data != "hello" || resp.Offset != 0 || resp.NextOffset != 5 || resp.Size != 5 || !resp.Done || resp.CommandID != e.f.Command {
		t.Errorf("defaults: %+v", resp)
	}
}

// historyReadAll follows nextOffset with the given parameters and returns the
// decoded bytes. It fails if a read neither moves nextOffset nor is done.
func historyReadAll(t *testing.T, e *historyEnv, query string, limit int) (raw []byte, text string, reads int) {
	t.Helper()
	var offset int64
	for {
		reads++
		if reads > 1_000_000 {
			t.Fatal("no end")
		}
		q := fmt.Sprintf("%s&offset=%d&limit=%d", query, offset, limit)
		resp := historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, q)))
		if resp.Offset < offset || resp.NextOffset < resp.Offset || resp.Size < resp.NextOffset {
			t.Fatalf("offsets: asked %d, got offset %d next %d size %d", offset, resp.Offset, resp.NextOffset, resp.Size)
		}
		if strings.Contains(query, "base64") {
			b, err := base64.StdEncoding.DecodeString(resp.Data)
			if err != nil {
				t.Fatal(err)
			}
			if int64(len(b)) != resp.NextOffset-resp.Offset {
				t.Fatalf("base64: %d bytes for offsets %d..%d", len(b), resp.Offset, resp.NextOffset)
			}
			raw = append(raw, b...)
		} else {
			if !utf8.ValidString(resp.Data) {
				t.Fatalf("invalid UTF-8 at offset %d", offset)
			}
			text += resp.Data
		}
		if resp.Done {
			return raw, text, reads
		}
		if resp.NextOffset == offset {
			t.Fatalf("no progress at offset %d (limit %d), not done", offset, limit)
		}
		offset = resp.NextOffset
	}
}

// TestHistoryLogsBase64IsExact: base64 returns the bytes as stored, in pages
// of 1, 4095 and 1 MiB, from the index, the journal and both.
func TestHistoryLogsBase64IsExact(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		page int
	}{{"page1", 1500, 1}, {"page4095", 300_000, 4095}, {"page1MiB", 3 << 20, 1 << 20}} {
		t.Run(tc.name, func(t *testing.T) {
			size := tc.size
			if testing.Short() {
				size = min(size, 400_000)
			}
			src := make([]byte, size)
			for i := range src {
				src[i] = byte(i*7 + i>>8) // all byte values
			}
			e := newHistoryEnv(t, nil)
			for _, p := range slices.Collect(slices.Chunk(src[:size/3], 4000)) {
				e.f.IndexData(db.StreamStdout, p)
			}
			for _, p := range slices.Collect(slices.Chunk(src[size/3:size/2], 200_000)) {
				e.f.IndexData(db.StreamStdout, p)
			}
			e.f.JournalData(db.StreamStdout, src[size/2:])
			e.f.End()
			raw, _, _ := historyReadAll(t, e, "encoding=base64", tc.page)
			if sha256.Sum256(raw) != sha256.Sum256(src) {
				t.Fatalf("%d bytes read, hash differs from the %d-byte source", len(raw), len(src))
			}
		})
	}
}

// TestHistoryLogsUTF8: invalid bytes become U+FFFD (a run is one), offsets
// count raw bytes, and a rune the page cut is finished, never split.
func TestHistoryLogsUTF8(t *testing.T) {
	historyShareSpec(t)
	inIndex := func(e *historyEnv, b []byte) { e.f.IndexData(db.StreamStdout, b) }
	inJournal := func(e *historyEnv, b []byte) { e.f.JournalData(db.StreamStdout, b) }
	for _, tc := range []struct {
		name  string
		input string
		want  string
	}{
		{"ascii", "hello", "hello"},
		{"two byte", "aéb", "aéb"},
		{"three byte", "a€b", "a€b"},
		{"four byte", "a😀b", "a😀b"},
		{"only a rune", "😀", "😀"},
		{"lone invalid", "a\xffb", "a\uFFFDb"},
		{"a run of invalid is one", "a\xff\xfe\xfdb", "a\uFFFDb"},
		{"overlong", "a\xc0\x80b", "a\uFFFDb"},
		{"surrogate", "a\xed\xa0\x80b", "a\uFFFDb"},
		{"cut then ascii", "a\xe2\x82b", "a\uFFFDb"},
		{"cut then rune", "a\xf0\x9f😀", "a\uFFFD😀"},
		{"continuation alone", "\x80\x80", "\uFFFD"},
		{"partial at the end", "ab\xe2\x82", "ab\uFFFD"},
		{"partial 4-byte at the end", "ab\xf0\x9f\x98", "ab\uFFFD"},
	} {
		for _, lay := range []struct {
			name string
			// split puts the first k bytes in the index and the rest in the journal.
			split func(input string) int
		}{
			{"index", func(s string) int { return len(s) }},
			{"journal", func(string) int { return 0 }},
			{"half", func(s string) int { return len(s) / 2 }},
			{"split 1", func(s string) int { return min(1, len(s)) }},
			{"split 2", func(s string) int { return min(2, len(s)) }},
			{"split 3", func(s string) int { return min(3, len(s)) }},
			{"split 4", func(s string) int { return min(4, len(s)) }},
			{"split 5", func(s string) int { return min(5, len(s)) }},
		} {
			for _, limit := range []int{1, 2, 3, 4, 5, 1000} {
				t.Run(fmt.Sprintf("%s/%s/limit%d", tc.name, lay.name, limit), func(t *testing.T) {
					e := newHistoryEnv(t, nil)
					k := lay.split(tc.input)
					if k > 0 {
						inIndex(e, []byte(tc.input[:k]))
					}
					if k < len(tc.input) {
						inJournal(e, []byte(tc.input[k:]))
					}
					e.f.End()
					_, text, _ := historyReadAll(t, e, "encoding=utf8", limit)
					// A run of invalid bytes is one U+FFFD within a page; pages
					// that cut the run give one each.
					if collapse(text) != collapse(tc.want) || (limit == 1000 && lay.name == "index" && text != tc.want) {
						t.Fatalf("text %q, want %q", text, tc.want)
					}
				})
			}
		}
	}
}

// TestHistoryLogsRuneAcrossGaps: every split of a 4-byte rune over index,
// journal and gaps, with limit 1, 2 and 3: a reader that follows nextOffset
// always gets to the end, never splits the rune it can finish, and turns a
// rune that a gap or the end of the output cut into U+FFFD.
func TestHistoryLogsRuneAcrossGaps(t *testing.T) {
	historyShareSpec(t)
	rune4 := []byte("😀") // F0 9F 98 80
	// Every way to cut the rune in two at cut (1..3): head in the index, tail in
	// the journal, with and without a gap between them or after.
	for cut := 1; cut <= 3; cut++ {
		for _, limit := range []int{1, 2, 3} {
			for _, tc := range []struct {
				name  string
				build func(e *historyEnv)
				want  string
			}{
				{"head index, tail journal", func(e *historyEnv) {
					e.f.IndexData(db.StreamStdout, rune4[:cut])
					e.f.JournalData(db.StreamStdout, rune4[cut:])
				}, "😀"},
				{"head index, tail index", func(e *historyEnv) {
					e.f.IndexData(db.StreamStdout, rune4[:cut])
					e.f.IndexData(db.StreamStdout, rune4[cut:])
				}, "😀"},
				{"head journal, tail journal", func(e *historyEnv) {
					e.f.JournalData(db.StreamStdout, rune4[:cut])
					e.f.JournalData(db.StreamStdout, rune4[cut:])
				}, "😀"},
				{"head index, index gap, tail journal", func(e *historyEnv) {
					e.f.IndexData(db.StreamStdout, rune4[:cut])
					e.f.IndexGap(db.StreamStdout, 5)
					e.f.JournalData(db.StreamStdout, rune4[cut:])
				}, "\uFFFD" + string(rune4[cut:])},
				{"head index, journal gap, tail journal", func(e *historyEnv) {
					e.f.IndexData(db.StreamStdout, rune4[:cut])
					e.f.JournalGap(db.StreamStdout, 5)
					e.f.JournalData(db.StreamStdout, []byte("z"))
				}, "\uFFFDz"},
				{"head, gap, then a whole rune", func(e *historyEnv) {
					e.f.IndexData(db.StreamStdout, rune4[:cut])
					e.f.IndexGap(db.StreamStdout, 3)
					e.f.IndexData(db.StreamStdout, rune4)
				}, "\uFFFD😀"},
				{"head then the end", func(e *historyEnv) {
					e.f.IndexData(db.StreamStdout, rune4[:cut])
				}, "\uFFFD"},
				{"head in the journal then the end", func(e *historyEnv) {
					e.f.JournalData(db.StreamStdout, rune4[:cut])
				}, "\uFFFD"},
			} {
				t.Run(fmt.Sprintf("cut%d/limit%d/%s", cut, limit, tc.name), func(t *testing.T) {
					e := newHistoryEnv(t, nil)
					tc.build(e)
					e.f.End()
					_, text, _ := historyReadAll(t, e, "encoding=utf8", limit)
					// A stray continuation byte left after a gap is invalid on
					// its own: compare after collapsing, as the API does.
					if strings.ToValidUTF8(text, "\uFFFD") != text {
						t.Fatalf("invalid text %q", text)
					}
					want := strings.ToValidUTF8(tc.want, "\uFFFD")
					if collapse(text) != collapse(want) {
						t.Fatalf("text %q, want %q", text, want)
					}
				})
			}
		}
	}
}

// TestHistoryLogsRuneStillArriving: a rune that is cut because its end has not
// arrived yet is not consumed; once it arrives it is whole.
func TestHistoryLogsRuneStillArriving(t *testing.T) {
	e := newHistoryEnv(t, nil) // the command is running
	e.f.JournalData(db.StreamStdout, []byte("a\xf0\x9f"))
	get := func(offset, limit int) api.CommandLogsResponse {
		return historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, fmt.Sprintf("offset=%d&limit=%d", offset, limit))))
	}
	r := get(0, 100)
	if r.Data != "a" || r.NextOffset != 1 || r.Done {
		t.Fatalf("partial rune consumed: %+v", r)
	}
	r = get(1, 1)
	if r.Data != "" || r.NextOffset != 1 || r.Done || r.Offset != 1 {
		t.Fatalf("limit 1 in front of a rune that is still arriving: %+v", r)
	}
	e.f.JournalData(db.StreamStdout, []byte("\x98\x80"))
	r = get(1, 1)
	if r.Data != "😀" || r.NextOffset != 5 || r.Done {
		t.Fatalf("after the rest arrived: %+v", r)
	}
	// The collector moves it into the index and the command ends: same bytes.
	e.f.MoveAll(3)
	e.f.End()
	if err := e.f.Complete(); err != nil {
		t.Fatal(err)
	}
	if r = get(1, 1); r.Data != "😀" || r.NextOffset != 5 || !r.Done {
		t.Fatalf("after completion: %+v", r)
	}
}

// TestHistoryLogsSizeCoversOffsetInBothEncodings: the index ends below the
// asked offset and nothing is known beyond it; the node cannot be asked. Both
// encodings answer the same offsets and size, and the size is not below the
// offset.
func TestHistoryLogsSizeCoversOffsetInBothEncodings(t *testing.T) {
	e := newHistoryEnv(t, nil)
	e.f.IndexData(db.StreamStdout, []byte("0123456789"))
	e.f.SetNode(readertest.NodeDown)
	var got [2]api.CommandLogsResponse
	for i, enc := range []string{"utf8", "base64"} {
		got[i] = historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, "offset=50&limit=10&encoding="+enc)))
		r := got[i]
		if r.Data != "" || r.Done || r.Offset != 50 || r.NextOffset != 50 || r.Size != 50 {
			t.Fatalf("%s: %+v, want no data, offset, nextOffset and size 50, not done", enc, r)
		}
	}
	if got[0].Size != got[1].Size {
		t.Fatalf("sizes differ: utf8 %d, base64 %d", got[0].Size, got[1].Size)
	}
}

// TestHistoryLogsNodeAndStoreFailures: a node that cannot be asked gives what
// is stored; a corrupt object is a 500, with no output in body or logs.
func TestHistoryLogsNodeAndStoreFailures(t *testing.T) {
	const marker = "SECRET-OUTPUT-1d4e"
	e := newHistoryEnv(t, nil)
	e.f.IndexData(db.StreamStdout, []byte(marker))
	e.f.JournalData(db.StreamStdout, []byte("more"))
	e.f.End()
	e.f.SetNode(readertest.NodeDown)
	resp := historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, "")))
	if resp.Data != marker || resp.Done {
		t.Fatalf("node down: %+v", resp)
	}
	resp = historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, "offset="+strconv.Itoa(len(marker)))))
	if resp.Data != "" || resp.Done || resp.NextOffset != int64(len(marker)) {
		t.Fatalf("node down, past the index: %+v", resp)
	}

	// A corrupt object.
	e2 := newHistoryEnv(t, nil)
	big := bytes.Repeat([]byte(marker), 4000)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range big {
		big[i] ^= byte(rng.UintN(256)) // incompressible, so the segment is an object
	}
	copy(big, marker)
	seg := e2.f.IndexData(db.StreamStdout, big)
	if seg.ObjectKey == "" {
		t.Fatal("expected an object")
	}
	_ = e2.f.Objects.Delete(t.Context(), seg.ObjectKey)
	_ = e2.f.Objects.PutIfAbsent(t.Context(), seg.ObjectKey, strings.NewReader("garbage that is not a segment"), 29)
	e2.f.End()
	rec := e2.do(e2.logsPath(e2.f.Command, ""))
	if status, code := historyErr(t, rec); status != http.StatusInternalServerError || code != "http_500" {
		t.Fatalf("corrupt object: %d %s", status, code)
	}
	rec = e2.do(e2.logsPath(e2.f.Command, "encoding=base64"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("corrupt object, base64: %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), marker) || strings.Contains(e2.logs.String(), marker) {
		t.Fatalf("output in the answer or logs:\n%s\n%s", rec.Body.String(), e2.logs.String())
	}
}

// TestHistoryNoOutputOrCommandInLogs: whatever happens, the logs hold neither
// output bytes nor command text.
func TestHistoryNoOutputOrCommandInLogs(t *testing.T) {
	const out, cmd = "OUTPUT-MARKER-77aa", "COMMAND-MARKER-91bc"
	e := newHistoryEnv(t, nil)
	e.f.addRecord("cmd_x", db.CommandModeSync, cmd+" --token=hunter2", time.Now())
	e.f.IndexData(db.StreamStdout, []byte(out))
	e.f.JournalData(db.StreamStdout, []byte(out))
	e.f.End()
	for _, p := range []string{
		e.listPath(""), e.listPath("q=" + cmd), e.listPath("q=%FF"), "/api/v1/sandboxes/" + e.f.World.Sandbox + "/command-history/cmd_x",
		e.logsPath(e.f.Command, ""), e.logsPath(e.f.Command, "offset=3&limit=2"), e.logsPath(e.f.Command, "encoding=base64"),
		e.logsPath(e.f.Command, "stream=nope"),
	} {
		e.do(p)
	}
	e.f.SetNode(readertest.NodeDown)
	e.do(e.logsPath(e.f.Command, "offset=40"))
	e.f.SetNode(readertest.NodeUp)
	e.f.NodeNotFound(5)
	e.do(e.logsPath(e.f.Command, "offset=40"))
	e.f.mu.Lock()
	e.f.monitoring = false
	e.f.mu.Unlock()
	e.do(e.listPath("q=" + cmd))
	for _, m := range []string{out, cmd, "hunter2"} {
		if strings.Contains(e.logs.String(), m) {
			t.Errorf("logs contain %q:\n%s", m, e.logs.String())
		}
	}
}

// TestHistoryNodeLookup (condition d): the journal is on the node in the command's
// record (the store has no way to say where the sandbox is now); without one only
// the index is read.
func TestHistoryNodeLookup(t *testing.T) {
	for _, tc := range []struct {
		name, node string // "" = no node asked
	}{
		{"a record with a node", "node-a"},
		{"a record without a node", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var asked []string
			e := newHistoryEnv(t, func(o *api.HistoryOptions) {
				o.Clients = func(id string) (nodev1.NodeClient, func() error, error) {
					asked = append(asked, id)
					return nil, nil, fmt.Errorf("no such node")
				}
			})
			e.f.NodeID = tc.node
			e.f.IndexData(db.StreamStdout, []byte("abc"))
			e.f.JournalData(db.StreamStdout, []byte("def"))
			resp := historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, "")))
			if resp.Data != "abc" || resp.Done {
				t.Fatalf("%+v", resp)
			}
			resp = historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, "offset=3")))
			if resp.Data != "" || resp.Done || resp.NextOffset != 3 {
				t.Fatalf("%+v", resp)
			}
			if tc.node == "" && len(asked) != 0 || tc.node != "" && (len(asked) == 0 || asked[0] != tc.node) {
				t.Fatalf("asked %v, want %q", asked, tc.node)
			}
		})
	}
	// With a working node the journal bytes arrive.
	e := newHistoryEnv(t, nil)
	e.f.IndexData(db.StreamStdout, []byte("abc"))
	e.f.JournalData(db.StreamStdout, []byte("def"))
	e.f.End()
	_, text, _ := historyReadAll(t, e, "encoding=utf8", 2)
	if text != "abcdef" {
		t.Fatalf("text %q", text)
	}
}

// TestHistoryAfterAMove (condition d): the sandbox moved while the output of its
// command was still on the old node. It is read from there while that node is
// connected; while it is away the read ends at what is stored, without done.
func TestHistoryAfterAMove(t *testing.T) {
	var e *historyEnv
	e = newHistoryEnv(t, func(o *api.HistoryOptions) {
		o.Clients = func(id string) (nodev1.NodeClient, func() error, error) {
			if id != "node-old" {
				return nil, nil, fmt.Errorf("asked %s", id)
			}
			return e.f.NodeClient(), nil, nil
		}
	})
	e.f.NodeID = "node-old"
	e.f.IndexData(db.StreamStdout, []byte("abc"))
	e.f.JournalData(db.StreamStdout, []byte("def"))
	e.f.End()
	e.f.SetNode(readertest.NodeDown)
	resp := historyDecode[api.CommandLogsResponse](t, e.do(e.logsPath(e.f.Command, "offset=3")))
	if resp.Data != "" || resp.Done || resp.NextOffset != 3 {
		t.Errorf("old node away: %+v", resp)
	}
	e.f.SetNode(readertest.NodeUp)
	if _, text, _ := historyReadAll(t, e, "encoding=utf8", 2); text != "abcdef" {
		t.Errorf("old node connected: %q", text)
	}
}

// TestHistoryRecordAnswer: the record's wire shape and the done/size of an
// uncaptured command.
func TestHistoryRecordAnswer(t *testing.T) {
	e := newHistoryEnv(t, nil)
	started := time.Date(2026, 12, 2, 3, 4, 5, 0, time.UTC)
	e.f.addRecord("cmd_a", db.CommandModeDetached, "make", started)
	e.f.mu.Lock()
	e.f.recs[0].ProcessID = 7
	e.f.recs[0].OutputTruncated = true
	e.f.recs[0].StdoutBytes = 12
	e.f.mu.Unlock()
	resp := historyDecode[api.CommandInfoResponse](t, e.do("/api/v1/sandboxes/"+e.f.World.Sandbox+"/command-history/cmd_a"))
	c := resp.Command
	if c.CommandID != "cmd_a" || c.Mode != "detached" || c.ProcessID == nil || *c.ProcessID != 7 || !c.OutputTruncated || c.StdoutBytes != 12 || c.Status != "exited" {
		t.Fatalf("%+v", c)
	}
	// An uncaptured command reads as one gap up to what it wrote.
	e2 := newHistoryEnv(t, nil)
	e2.f.Uncaptured(40, 0)
	e2.f.End()
	r := historyDecode[api.CommandLogsResponse](t, e2.do(e2.logsPath(e2.f.Command, "")))
	if r.Data != "" || r.Offset != 40 || r.NextOffset != 40 || r.Size != 40 || !r.Done {
		t.Fatalf("uncaptured: %+v", r)
	}
}

func TestHistoryNeedsAStore(t *testing.T) {
	if _, err := api.NewHistoryHandlers(api.HistoryOptions{}); err == nil {
		t.Fatal("no error without a store")
	}
}

var _ reader.Store = (*historyFake)(nil)
var _ api.HistoryStore = (*historyFake)(nil)
