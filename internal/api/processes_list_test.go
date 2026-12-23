package api_test

// Tests of the process list (operation processes) over in-memory stand-ins for
// the database, the target lookup and the node. Every answer is validated
// against api/bbraft-v1.yaml. The SQL under it (samples, command ids) is covered
// by internal/db/process_samples_test.go, which needs Postgres.

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// procSecret is in a command line of these tests; no log may hold it.
const procSecret = "planted-secret-b81d"

var (
	procNow     = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	procOwner   = uuid.NewV7()
	procSandbox = "bx_aaaaaaaa"
	procCmdID   = "cmd_k3v9x2mq7tbw"
)

type procStore struct {
	mu         sync.Mutex
	monitoring bool
	notFound   bool // unknown, foreign or deleted
	sample     *db.ProcessSample
	sampleErr  error
	notBefore  time.Time
	known      map[string]struct{}
	knownErr   error
	calls      []string
}

func (s *procStore) note(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call)
}

func (s *procStore) SandboxMonitoring(_ context.Context, owner uuid.UUID, id string) (bool, error) {
	s.note("monitoring")
	if s.notFound || owner != procOwner || id != procSandbox {
		return false, db.ErrNotFound
	}
	return s.monitoring, nil
}

func (s *procStore) LastProcessSample(_ context.Context, _ uuid.UUID, _ string, notBefore time.Time) (db.ProcessSample, error) {
	s.note("sample")
	s.mu.Lock()
	s.notBefore = notBefore
	s.mu.Unlock()
	if s.sampleErr != nil {
		return db.ProcessSample{}, s.sampleErr
	}
	if s.sample == nil || s.sample.SampledAt.Before(notBefore) {
		return db.ProcessSample{}, db.ErrNotFound
	}
	return *s.sample, nil
}

func (s *procStore) CommandIDsOf(_ context.Context, _ uuid.UUID, _ string, ids []string) (map[string]struct{}, error) {
	s.note("command ids")
	if s.knownErr != nil {
		return nil, s.knownErr
	}
	out := map[string]struct{}{}
	for _, id := range ids {
		if _, ok := s.known[id]; ok {
			out[id] = struct{}{}
		}
	}
	return out, nil
}

func (s *procStore) called(call string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if c == call {
			n++
		}
	}
	return n
}

type procLookup struct {
	mu     sync.Mutex
	target api.CommandTarget
	err    error
	calls  int
}

func (l *procLookup) TargetLookup(context.Context, string, string) (api.CommandTarget, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls++
	return l.target, l.err
}

type procNode struct {
	nodev1.NodeClient
	list  *nodev1.ProcessList
	err   error
	block bool // waits for the caller's deadline
	mu    sync.Mutex
	asked []*nodev1.ListProcessesRequest
}

func (n *procNode) ListProcesses(ctx context.Context, req *nodev1.ListProcessesRequest, _ ...grpc.CallOption) (*nodev1.ProcessList, error) {
	n.mu.Lock()
	n.asked = append(n.asked, req)
	n.mu.Unlock()
	if n.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return n.list, n.err
}

type procEnv struct {
	t       *testing.T
	store   *procStore
	lookup  *procLookup
	node    *procNode
	clients func(string) (nodev1.NodeClient, func() error, error)
	logs    *lockedLog
	h       http.HandlerFunc
	spec    *compat.Validator
}

type lockedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// newProcEnv is a running sandbox with monitoring on and a node that answers.
func newProcEnv(t *testing.T) *procEnv {
	t.Helper()
	e := &procEnv{
		t:      t,
		store:  &procStore{monitoring: true, known: map[string]struct{}{procCmdID: {}}},
		lookup: &procLookup{target: api.CommandTarget{NodeID: "node-a", State: api.StateRunning}},
		node:   &procNode{list: &nodev1.ProcessList{SampledAtUnixMs: procNow.UnixMilli(), Total: 1, Processes: []*nodev1.ProcessInfo{{Pid: 1, Command: "init"}}}},
		logs:   &lockedLog{},
		spec:   compat.Load(t),
	}
	e.clients = func(string) (nodev1.NodeClient, func() error, error) { return e.node, nil, nil }
	e.build()
	return e
}

func (e *procEnv) build() {
	e.t.Helper()
	h, err := api.NewProcessesHandler(api.ProcessesOptions{
		Store: e.store, Lookup: e.lookup,
		Clients:     func(id string) (nodev1.NodeClient, func() error, error) { return e.clients(id) },
		Logger:      slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		LiveTimeout: 100 * time.Millisecond,
		Now:         func() time.Time { return procNow },
	})
	if err != nil {
		e.t.Fatal(err)
	}
	e.h = h
}

// get serves the route as the owner (or as nobody for "-") and validates the
// answer against the spec.
func (e *procEnv) get(id string, who ...string) *httptest.ResponseRecorder {
	e.t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/sandboxes/x/processes", nil)
	req.SetPathValue(api.ParamSandboxID, id)
	owner := procOwner.String()
	if len(who) > 0 {
		owner = who[0]
	}
	if owner != "-" {
		req = req.WithContext(auth.WithIdentity(req.Context(), auth.Identity{Owner: owner, KeyID: "key_test"}))
	}
	rec := httptest.NewRecorder()
	e.h(rec, req)
	if rec.Code != http.StatusUnauthorized {
		if err := e.spec.Response("processes", rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
			e.t.Errorf("the answer does not validate: %v\nbody: %.400s", err, rec.Body.String())
		}
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		e.t.Errorf("Cache-Control %q, want no-store (status %d)", cc, rec.Code)
	}
	return rec
}

type procAnswer struct {
	OK        bool             `json:"ok"`
	Type      string           `json:"type"`
	Live      bool             `json:"live"`
	SampledAt *time.Time       `json:"sampledAt"`
	Total     int              `json:"total"`
	Processes []map[string]any `json:"processes"`
}

func procDecode(t *testing.T, rec *httptest.ResponseRecorder) procAnswer {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var a procAnswer
	if err := json.Unmarshal(rec.Body.Bytes(), &a); err != nil {
		t.Fatalf("decode: %v\n%s", err, rec.Body.String())
	}
	if !a.OK || a.Type != "process.list" || a.Processes == nil {
		t.Fatalf("envelope: %s", rec.Body.String())
	}
	return a
}

func procErr(t *testing.T, rec *httptest.ResponseRecorder) (int, string) {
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

// procSample is a stored sample taken at the time.
func procSample(at time.Time) *db.ProcessSample {
	return &db.ProcessSample{
		SandboxID: procSandbox, OwnerID: procOwner, NodeID: "node-a", SampledAt: at, ProcessesTotal: 40,
		Processes: []db.SampleProcess{
			{PID: 7, CPUPercent: 55.5, MemoryBytes: 3 << 20, Command: "node server.js"},
			{PID: 9, CPUPercent: 1, MemoryBytes: 1572864, Command: "sleep 100"},
		},
	}
}

func TestProcessesRouteIsInTheSpec(t *testing.T) {
	if !compat.Load(t).HasOperation(http.MethodGet, api.PathSandboxProcesses) {
		t.Fatalf("GET %s is registered but absent from api/bbraft-v1.yaml", api.PathSandboxProcesses)
	}
}

// TestProcessesLiveAnswer: a running sandbox whose node answers: live, every
// field, the request asks the sandbox for 500.
func TestProcessesLiveAnswer(t *testing.T) {
	e := newProcEnv(t)
	started := procNow.Add(-time.Hour)
	e.node.list = &nodev1.ProcessList{
		SampledAtUnixMs: procNow.Add(-time.Second).UnixMilli(), Total: 321,
		Processes: []*nodev1.ProcessInfo{
			{Pid: 12, ParentPid: 1, User: "user", CpuPercent: 12.5, MemoryBytes: 1572864, StartedAtUnixMs: started.UnixMilli(),
				Command: "sleep 100", GroupPid: 12, CommandId: procCmdID},
			{Pid: 13, ParentPid: 12, User: "root", Command: "init"},
		},
	}
	a := procDecode(t, e.get(procSandbox))
	if !a.Live || a.Total != 321 || len(a.Processes) != 2 || a.SampledAt == nil || !a.SampledAt.Equal(procNow.Add(-time.Second)) {
		t.Fatalf("%+v", a)
	}
	first, second := a.Processes[0], a.Processes[1]
	if first["pid"] != 12.0 || first["parentPid"] != 1.0 || first["user"] != "user" || first["cpuPercent"] != 12.5 ||
		first["memoryMB"] != 1.5 || first["command"] != "sleep 100" || first["commandId"] != procCmdID {
		t.Fatalf("first process: %v", first)
	}
	if ts, _ := first["startedAt"].(string); ts == "" {
		t.Fatalf("no startedAt: %v", first)
	}
	// A process without a captured command has commandId null, present.
	if v, present := second["commandId"]; !present || v != nil {
		t.Fatalf("commandId of a process without a record: %v present=%v", v, present)
	}
	if _, present := second["startedAt"]; present {
		t.Fatalf("startedAt of a process the node gave no time for: %v", second)
	}
	e.node.mu.Lock()
	defer e.node.mu.Unlock()
	if len(e.node.asked) != 1 || e.node.asked[0].GetSandboxId() != procSandbox || e.node.asked[0].GetLimit() != 500 {
		t.Fatalf("the node was asked %v", e.node.asked)
	}
}

// TestProcessesMemoryMBIsMebibytes: memoryMB is bytes / 1048576, not rounded.
func TestProcessesMemoryMBIsMebibytes(t *testing.T) {
	e := newProcEnv(t)
	e.node.list = &nodev1.ProcessList{Total: 4, Processes: []*nodev1.ProcessInfo{
		{Pid: 1, MemoryBytes: 1572864}, {Pid: 2, MemoryBytes: 1 << 20}, {Pid: 3, MemoryBytes: 1000 * 1000}, {Pid: 4, MemoryBytes: 0},
	}}
	live := procDecode(t, e.get(procSandbox))
	want := []float64{1.5, 1, 1000 * 1000 / 1048576.0, 0}
	for i, p := range live.Processes {
		if p["memoryMB"] != want[i] {
			t.Errorf("live process %d: memoryMB %v, want %v", i, p["memoryMB"], want[i])
		}
	}
	// The stored sample says the same.
	e.lookup.target.State = api.StateArchived
	e.store.sample = procSample(procNow.Add(-time.Hour))
	stored := procDecode(t, e.get(procSandbox))
	if stored.Processes[1]["memoryMB"] != 1.5 || stored.Processes[0]["memoryMB"] != 3.0 {
		t.Fatalf("stored: %v", stored.Processes)
	}
}

// TestProcessesCommandIDOnlyWhenTheSandboxHasIt: a command id the node gives is
// checked in one query for all of them (with owner and sandbox); one that is not
// a record of this sandbox, or not shaped like one, is null; a failing query
// makes all null.
func TestProcessesCommandIDOnlyWhenTheSandboxHasIt(t *testing.T) {
	list := func() *nodev1.ProcessList {
		return &nodev1.ProcessList{Total: 4, Processes: []*nodev1.ProcessInfo{
			{Pid: 1, CommandId: procCmdID},
			{Pid: 2, CommandId: "cmd_aaaaaaaaaaaa"}, // shaped right, not ours
			{Pid: 3, CommandId: "not a command id\x00"},
			{Pid: 4, CommandId: procCmdID}, // the same record twice is fine
		}}
	}
	ids := func(a procAnswer) []any {
		out := make([]any, len(a.Processes))
		for i, p := range a.Processes {
			out[i] = p["commandId"]
		}
		return out
	}
	e := newProcEnv(t)
	e.node.list = list()
	got := ids(procDecode(t, e.get(procSandbox)))
	if got[0] != procCmdID || got[1] != nil || got[2] != nil || got[3] != procCmdID {
		t.Fatalf("command ids %v", got)
	}
	if n := e.store.called("command ids"); n != 1 {
		t.Fatalf("%d queries for the command ids, want 1", n)
	}

	e = newProcEnv(t)
	e.node.list = list()
	e.store.knownErr = errors.New("connection to host=db password=hunter2")
	got = ids(procDecode(t, e.get(procSandbox)))
	for i, id := range got {
		if id != nil {
			t.Fatalf("process %d has command id %v with the check failing", i, id)
		}
	}
	if strings.Contains(e.logs.String(), "hunter2") {
		t.Fatalf("the store error's text is in the log:\n%s", e.logs.String())
	}

	// No id to check: no query.
	e = newProcEnv(t)
	procDecode(t, e.get(procSandbox))
	if n := e.store.called("command ids"); n != 0 {
		t.Fatalf("%d queries with no command id", n)
	}
}

// TestProcessesLiveCapAndCleaning: at most 500 processes, whatever the node
// sends, and every text and number from the guest is clean (N3).
func TestProcessesLiveCapAndCleaning(t *testing.T) {
	e := newProcEnv(t)
	var in []*nodev1.ProcessInfo
	for i := range 800 {
		in = append(in, &nodev1.ProcessInfo{Pid: int32(i + 1), Command: "p"})
	}
	e.node.list = &nodev1.ProcessList{Total: 800, Processes: in}
	a := procDecode(t, e.get(procSandbox))
	if len(a.Processes) != 500 || a.Total != 800 {
		t.Fatalf("%d processes, total %d", len(a.Processes), a.Total)
	}

	future := procNow.Add(time.Hour).UnixMilli()
	e = newProcEnv(t)
	e.node.list = &nodev1.ProcessList{Total: 1, SampledAtUnixMs: future, Processes: []*nodev1.ProcessInfo{
		{Pid: 0, Command: "no pid"},
		{Pid: -1, Command: "negative pid"},
		{Pid: 5, ParentPid: -3, User: strings.Repeat("u", 5000) + "\xff", CpuPercent: math.NaN(), MemoryBytes: math.MaxUint64,
			Command: "a\x00b\xff" + strings.Repeat("é", 3000), StartedAtUnixMs: future},
		{Pid: 6, CpuPercent: math.Inf(1), StartedAtUnixMs: -5, Command: "x"},
		{Pid: 7, CpuPercent: -4, Command: "y"},
	}}
	rec := e.get(procSandbox)
	a = procDecode(t, rec)
	if !jsontext.Value(rec.Body.Bytes()).IsValid() || !utf8.Valid(rec.Body.Bytes()) {
		t.Fatalf("the answer is not valid JSON/UTF-8: %q", rec.Body.String())
	}
	if len(a.Processes) != 3 || a.Total != 3 {
		t.Fatalf("%d processes, total %d (the two without a pid are dropped, the total is at least the list)", len(a.Processes), a.Total)
	}
	p := a.Processes[0]
	command, _ := p["command"].(string)
	user, _ := p["user"].(string)
	if utf8.RuneCountInString(command) != 1000 || strings.ContainsRune(command, 0) || utf8.RuneCountInString(user) != 64 {
		t.Fatalf("command %d characters, user %d", utf8.RuneCountInString(command), utf8.RuneCountInString(user))
	}
	if p["cpuPercent"] != 0.0 {
		t.Fatalf("cpuPercent %v for NaN", p["cpuPercent"])
	}
	if mb, _ := p["memoryMB"].(float64); math.IsNaN(mb) || math.IsInf(mb, 0) || mb <= 0 {
		t.Fatalf("memoryMB %v", p["memoryMB"])
	}
	for _, key := range []string{"startedAt", "parentPid"} {
		if _, present := p[key]; present {
			t.Errorf("%s is present for a value that cannot be one: %v", key, p[key])
		}
	}
	for _, p := range a.Processes[1:] {
		if p["cpuPercent"] != 0.0 {
			t.Errorf("cpuPercent %v for an infinite or negative number", p["cpuPercent"])
		}
		if _, present := p["startedAt"]; present {
			t.Errorf("startedAt %v for a time before 1970", p["startedAt"])
		}
	}
	// A sample time in the future is the server's now.
	if a.SampledAt == nil || !a.SampledAt.Equal(procNow) {
		t.Fatalf("sampledAt %v for a node time in the future", a.SampledAt)
	}
}

// TestProcessesAnswerTable: each row of the table of the document: the answer
// for every kind of sandbox and every way the live read can fail.
func TestProcessesAnswerTable(t *testing.T) {
	sampleAt := procNow.Add(-90 * time.Second)
	for _, tc := range []struct {
		name   string
		setup  func(e *procEnv)
		live   bool
		sample bool // the answer carries the sample
		empty  bool // no sample: null time, total 0, no processes
	}{
		{"running, node answers", func(e *procEnv) {}, true, false, false},
		{"stopped, with a sample", func(e *procEnv) { e.lookup.target.State = api.StateArchived }, false, true, false},
		{"stopped, no sample", func(e *procEnv) { e.lookup.target.State = api.StateArchived; e.store.sample = nil }, false, false, true},
		{"starting", func(e *procEnv) { e.lookup.target.State = api.StateProvisioning }, false, true, false},
		{"in error", func(e *procEnv) { e.lookup.target.State = api.StateError }, false, true, false},
		{"running, no node", func(e *procEnv) { e.lookup.target.NodeID = "" }, false, true, false},
		{"running, node without the feature", func(e *procEnv) { e.node.err = status.Error(codes.Unimplemented, "no "+procSecret) }, false, true, false},
		{"running, old guest", func(e *procEnv) { e.node.err = status.Error(codes.Unimplemented, "guest") }, false, true, false},
		{"running, vm not ready", func(e *procEnv) { e.node.err = status.Error(codes.FailedPrecondition, "booting") }, false, true, false},
		{"running, node unreachable", func(e *procEnv) { e.node.err = status.Error(codes.Unavailable, "down") }, false, true, false},
		{"running, node has no such vm", func(e *procEnv) { e.node.err = status.Error(codes.NotFound, "gone") }, false, true, false},
		{"running, node fails", func(e *procEnv) { e.node.err = status.Error(codes.Internal, procSecret) }, false, true, false},
		{"running, no answer in time", func(e *procEnv) { e.node.block = true }, false, true, false},
		{"running, no client", func(e *procEnv) {
			e.clients = func(string) (nodev1.NodeClient, func() error, error) {
				return nil, nil, errors.New("dial " + procSecret)
			}
		}, false, true, false},
		{"running, a nil client", func(e *procEnv) {
			e.clients = func(string) (nodev1.NodeClient, func() error, error) { return nil, nil, nil }
		}, false, true, false},
		{"running, empty answer", func(e *procEnv) { e.node.list = nil }, false, true, false},
		{"running, no answer and no sample", func(e *procEnv) { e.node.err = status.Error(codes.Unavailable, "x"); e.store.sample = nil }, false, false, true},
		{"sample older than 7 days", func(e *procEnv) {
			e.lookup.target.State = api.StateArchived
			e.store.sample = procSample(procNow.Add(-db.ProcessSampleKeep - time.Second))
		}, false, false, true},
		{"sample just inside 7 days", func(e *procEnv) {
			e.lookup.target.State = api.StateArchived
			e.store.sample = procSample(procNow.Add(-db.ProcessSampleKeep))
		}, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newProcEnv(t)
			e.store.sample = procSample(sampleAt)
			tc.setup(e)
			e.build()
			rec := e.get(procSandbox)
			a := procDecode(t, rec)
			if a.Live != tc.live {
				t.Fatalf("live %v, want %v: %s", a.Live, tc.live, rec.Body.String())
			}
			switch {
			case tc.sample:
				if a.SampledAt == nil || a.Total != 40 || len(a.Processes) != 2 {
					t.Fatalf("not the sample: %s", rec.Body.String())
				}
				for _, p := range a.Processes {
					for _, key := range []string{"parentPid", "user", "startedAt", "commandId"} {
						if _, present := p[key]; present {
							t.Errorf("a stored process has %s: %v", key, p)
						}
					}
					if p["pid"] == nil || p["cpuPercent"] == nil || p["memoryMB"] == nil || p["command"] == nil {
						t.Errorf("a stored process lacks a field: %v", p)
					}
				}
			case tc.empty:
				if a.SampledAt != nil || a.Total != 0 || len(a.Processes) != 0 {
					t.Fatalf("not empty: %s", rec.Body.String())
				}
				if !strings.Contains(rec.Body.String(), `"sampledAt":null`) || !strings.Contains(rec.Body.String(), `"processes":[]`) {
					t.Fatalf("null and [] are written out: %s", rec.Body.String())
				}
			}
			if strings.Contains(e.logs.String(), procSecret) {
				t.Fatalf("a secret is in the log:\n%s", e.logs.String())
			}
		})
	}
}

// TestProcessesEarlierRunSample (F): a running sandbox that cannot answer shows
// the last sample, however old (up to 7 days) and from whatever run, with
// live false and the sample's own time.
func TestProcessesEarlierRunSample(t *testing.T) {
	e := newProcEnv(t)
	at := procNow.Add(-3 * time.Hour)
	e.store.sample = procSample(at)
	e.node.err = status.Error(codes.FailedPrecondition, "booting")
	a := procDecode(t, e.get(procSandbox))
	if a.Live || a.SampledAt == nil || !a.SampledAt.Equal(at) || a.Total != 40 {
		t.Fatalf("%+v", a)
	}
}

// TestProcessesNotFound: unknown, foreign, deleted and ill-shaped ids are the
// same 404, and nothing else is read for the last.
func TestProcessesNotFound(t *testing.T) {
	for _, tc := range []struct {
		name  string
		id    string
		who   string
		setup func(e *procEnv)
		reads bool // SandboxMonitoring is asked
	}{
		{"unknown or deleted", procSandbox, "", func(e *procEnv) { e.store.notFound = true }, true},
		{"foreign", procSandbox, uuid.NewV7().String(), func(e *procEnv) {}, true},
		{"another id", "bx_bbbbbbbb", "", func(e *procEnv) {}, true},
		{"ill-shaped", "bad id!", "", func(e *procEnv) {}, false},
		{"too long", strings.Repeat("a", 65), "", func(e *procEnv) {}, false},
		{"target gone after the flag was read", procSandbox, "", func(e *procEnv) { e.lookup.err = api.ErrCommandTargetNotFound }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newProcEnv(t)
			e.store.sample = procSample(procNow)
			tc.setup(e)
			who := []string{}
			if tc.who != "" {
				who = append(who, tc.who)
			}
			status, code := procErr(t, e.get(tc.id, who...))
			if status != http.StatusNotFound || code != "not_found" {
				t.Fatalf("%d %s", status, code)
			}
			if got := e.store.called("monitoring") > 0; got != tc.reads {
				t.Fatalf("SandboxMonitoring asked: %v, want %v", got, tc.reads)
			}
			if e.store.called("sample")+e.store.called("command ids") != 0 || len(e.node.asked) != 0 {
				t.Fatal("something was read for a sandbox that is not the caller's")
			}
		})
	}
}

// TestProcessesMonitoringOffIs409BeforeAnythingIsRead: 409 monitoring_off, and
// neither the target, the node nor the samples are touched.
func TestProcessesMonitoringOffIs409BeforeAnythingIsRead(t *testing.T) {
	for _, state := range []api.SandboxState{api.StateRunning, api.StateArchived} {
		e := newProcEnv(t)
		e.store.monitoring = false
		e.store.sample = procSample(procNow)
		e.lookup.target.State = state
		status, code := procErr(t, e.get(procSandbox))
		if status != http.StatusConflict || code != "monitoring_off" {
			t.Fatalf("%s: %d %s", state, status, code)
		}
		e.lookup.mu.Lock()
		lookups := e.lookup.calls
		e.lookup.mu.Unlock()
		if lookups != 0 || len(e.node.asked) != 0 || e.store.called("sample") != 0 || e.store.called("command ids") != 0 {
			t.Fatalf("%s: something was read before the 409 (lookups %d, node %d)", state, lookups, len(e.node.asked))
		}
	}
}

// TestProcessesSampleReadWindow: the read asks for samples no older than 7
// days before now.
func TestProcessesSampleReadWindow(t *testing.T) {
	e := newProcEnv(t)
	e.lookup.target.State = api.StateArchived
	procDecode(t, e.get(procSandbox))
	e.store.mu.Lock()
	defer e.store.mu.Unlock()
	if want := procNow.Add(-7 * 24 * time.Hour); !e.store.notBefore.Equal(want) {
		t.Fatalf("notBefore %v, want %v", e.store.notBefore, want)
	}
}

// TestProcessesInternalFaults: a failing store is the standing 500, whose log
// line has a kind and no text.
func TestProcessesInternalFaults(t *testing.T) {
	boom := errors.New("connection to host=db.internal password=hunter2 " + procSecret)
	for _, tc := range []struct {
		name  string
		setup func(e *procEnv)
	}{
		{"flag", func(e *procEnv) { e.store.monitoring = true; e.store.notFound = false; e.lookup.err = boom }},
		{"sample", func(e *procEnv) { e.lookup.target.State = api.StateArchived; e.store.sampleErr = boom }},
		{"sample after a failed live read", func(e *procEnv) { e.node.err = status.Error(codes.Unavailable, "x"); e.store.sampleErr = boom }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newProcEnv(t)
			tc.setup(e)
			status, code := procErr(t, e.get(procSandbox))
			if status != http.StatusInternalServerError || code != "http_500" {
				t.Fatalf("%d %s", status, code)
			}
			if s := e.logs.String(); strings.Contains(s, "hunter2") || strings.Contains(s, "db.internal") || strings.Contains(s, procSecret) {
				t.Fatalf("the text of an error is in the log:\n%s", s)
			}
		})
	}
}

// TestProcessesUnauthorized: no identity is 401 and nothing is read.
func TestProcessesUnauthorized(t *testing.T) {
	e := newProcEnv(t)
	rec := e.get(procSandbox, "-")
	if rec.Code != http.StatusUnauthorized || e.store.called("monitoring") != 0 {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	rec = e.get(procSandbox, "not-a-uuid")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("%d", rec.Code)
	}
}

// TestProcessesLogsHoldNoCommandLine (N5): every path logs, at debug level, and
// the planted command line of a live process, a stored sample and a failing
// node is in none of it; the control shows the search finds a logged one.
func TestProcessesLogsHoldNoCommandLine(t *testing.T) {
	e := newProcEnv(t)
	line := "curl -H 'Authorization: Bearer " + procSecret + "'"
	e.node.list = &nodev1.ProcessList{Total: 1, Processes: []*nodev1.ProcessInfo{{Pid: 3, Command: line, CommandId: procCmdID}}}
	rec := e.get(procSandbox)
	if !strings.Contains(rec.Body.String(), procSecret) {
		t.Fatal("the live answer lacks the command line: the test proves nothing")
	}
	e.node.err = status.Error(codes.Internal, line)
	e.store.sample = procSample(procNow)
	e.store.sample.Processes[0].Command = line
	e.build()
	rec = e.get(procSandbox)
	if !strings.Contains(rec.Body.String(), procSecret) {
		t.Fatal("the stored answer lacks the command line")
	}
	if strings.Contains(e.logs.String(), procSecret) {
		t.Fatalf("the command line is in the log:\n%s", e.logs.String())
	}
	control := &lockedLog{}
	slog.New(slog.NewTextHandler(control, nil)).Info("control", "command", line)
	if !strings.Contains(control.String(), procSecret) {
		t.Fatal("the search does not find a logged command line")
	}
}
