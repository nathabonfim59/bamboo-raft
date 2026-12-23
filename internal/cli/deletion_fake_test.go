package cli

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
)

// Planted ids and values of the deletion tests.
const (
	delSandbox   = "bx_23456789"
	delSandbox2  = "bx_98765432"
	delSnapA     = "0190a5f0-7c3e-7d2a-9b1e-4f6a8c2d1e30"
	delSnapB     = "0190a5f0-7c3e-7d2a-9b1e-4f6a8c2d1e31"
	delSnapC     = "0190a5f0-7c3e-7d2a-9b1e-4f6a8c2d1e32"
	delOpID      = "bdop_0123456789abcdef0123456789abcdef"
	delOpID2     = "bdop_fedcba9876543210fedcba9876543210"
	delPlantStep = "PLANTED-EVIDENCE-5e1d3a"
)

// delCLIRequest is one request the fake saw.
type delCLIRequest struct {
	Method, Path, Query, Body string
	// Confirm is the X-Ascii-Confirm-Delete header, and Confirmed whether it was sent.
	Confirm   string
	Confirmed bool
}

// delCLIOp is one deletion operation of the fake. onPoll runs at each read of
// the operation, with the number of reads so far, and moves it along.
type delCLIOp struct {
	op     api.DeletionOperation
	steps  []api.DeletionStep
	polls  int
	onPoll func(n int, o *delCLIOp)
}

// delCLIFake is an in-memory server for the snapshot delete, deletion steps and
// data retention routes. It records every request and checks every answer
// against the API documents.
type delCLIFake struct {
	t  *testing.T
	mu sync.Mutex

	reqs []delCLIRequest
	v1   *compat.Validator
	ext  *compat.Validator

	// noSteps makes the steps route a plain 404, as on a server without it.
	noSteps bool

	sandboxes map[string]bool
	// snapshots maps a live snapshot id to its sandbox, newest first in order.
	snapshots map[string]string
	order     []string
	byTarget  map[string]*delCLIOp
	ops       map[string]*delCLIOp
	next      int
	// unvalidated skips the check of answers against the documents, for a test
	// that has the server say what the documents do not allow.
	unvalidated bool
	// forgetOp makes a sandbox delete answer an operation that no route knows.
	forgetOp bool
	// newSandboxOp is the operation a sandbox delete creates.
	newSandboxOp func(id string) *delCLIOp

	// retention
	ret           api.DataRetentionResponse
	impact        api.DataRetentionImpactResponse
	impactStatus  int
	patchStatus   int
	forbidden     bool
	busy          int
	retOps        [][]api.DataRetentionOperation
	cursorLoop    bool
	operationsErr int
}

// newDelCLIFake returns a fake with one sandbox holding three snapshots and
// another sandbox holding none.
func newDelCLIFake(t *testing.T) *delCLIFake {
	t.Helper()
	f := &delCLIFake{
		t:         t,
		v1:        compat.Load(t),
		ext:       compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml")),
		sandboxes: map[string]bool{delSandbox: true, delSandbox2: true},
		snapshots: map[string]string{delSnapA: delSandbox, delSnapB: delSandbox, delSnapC: delSandbox},
		order:     []string{delSnapC, delSnapB, delSnapA},
		byTarget:  map[string]*delCLIOp{},
		ops:       map[string]*delCLIOp{},
		impact:    api.DataRetentionImpactResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeDataRetentionImpact}, ArchivedSandboxes: 12, SavedSnapshots: 3},
	}
	f.ret = api.DataRetentionResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeDataRetentionInfo}}
	return f
}

// env builds an App against the fake.
func (f *delCLIFake) env(t *testing.T, tty bool, stdin string, mutate func(*Options)) *cliTestEnv {
	t.Helper()
	return cliTestNew(t, f.serve, func(o *Options) {
		o.IsTTY = func(io.Writer) bool { return tty }
		o.Stdin = strings.NewReader(stdin)
		o.BusyRetryUnit = time.Millisecond
		if mutate != nil {
			mutate(o)
		}
	})
}

// requests returns a copy of what the fake saw.
func (f *delCLIFake) requests() []delCLIRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reqs)
}

// calls returns the requests whose method and path match.
func (f *delCLIFake) calls(method, path string) []delCLIRequest {
	var out []delCLIRequest
	for _, r := range f.requests() {
		if r.Method == method && r.Path == path {
			out = append(out, r)
		}
	}
	return out
}

// write answers with a body that it checks against the document.
func (f *delCLIFake) write(w http.ResponseWriter, spec *compat.Validator, operation string, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		f.t.Errorf("fake: marshal: %v", err)
		return
	}
	if spec != nil && operation != "" && !f.unvalidated {
		header := http.Header{"Content-Type": []string{"application/json"}}
		if status == http.StatusOK && operation != "deleteSnapshot" {
			header.Set("Cache-Control", "no-store")
		}
		if err := spec.Response(operation, status, header, raw); err != nil {
			f.t.Errorf("fake: %s answer does not match the document: %v", operation, err)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func (f *delCLIFake) fail(w http.ResponseWriter, status int, code, message string) {
	f.write(w, nil, "", status, cliTestErrorEnvelope(status, code, message))
}

// newOp creates an operation for a target.
func (f *delCLIFake) newOp(kind api.DeletionKind, target string) *delCLIOp {
	f.next++
	id := "bdop_" + strings.Repeat("0", 31) + strconv.FormatInt(int64(f.next), 16)
	if f.next == 1 {
		id = delOpID
	}
	o := &delCLIOp{op: api.DeletionOperation{
		ID: id, Kind: kind, TargetID: target, Reason: api.DeletionReasonExplicit,
		Status: api.DeletionPending, RequestedAt: cliTestTime,
	}}
	f.ops[id] = o
	f.byTarget[string(kind)+"/"+target] = o
	return o
}

// serve is the http handler of the fake.
func (f *delCLIFake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	confirm, confirmed := r.Header[http.CanonicalHeaderKey(confirmHeader)]
	req := delCLIRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Body: string(body), Confirmed: confirmed}
	if confirmed {
		req.Confirm = confirm[0]
	}
	f.reqs = append(f.reqs, req)
	path := r.URL.Path
	switch {
	case path == api.PathDataRetention:
		f.retentionRoute(w, r, body)
	case path == api.PathDataRetentionImpact:
		f.impactRoute(w)
	case path == api.PathDataRetentionOperations:
		f.operationsRoute(w, r)
	case strings.HasPrefix(path, "/api/bbraft/deletion-operations/"):
		f.stepsRoute(w, strings.TrimPrefix(path, "/api/bbraft/deletion-operations/"))
	case strings.HasPrefix(path, "/api/v1/deletion-operations/"):
		f.v1OperationRoute(w, strings.TrimPrefix(path, "/api/v1/deletion-operations/"))
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/api/v1/snapshots/"):
		f.deleteSnapshot(w, strings.TrimPrefix(path, "/api/v1/snapshots/"), req)
	case r.Method == http.MethodDelete && strings.HasSuffix(path, "/snapshots") && strings.HasPrefix(path, "/api/v1/sandboxes/"):
		f.deleteSandboxSnapshots(w, strings.TrimSuffix(strings.TrimPrefix(path, "/api/v1/sandboxes/"), "/snapshots"), req)
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/api/v1/sandboxes/"):
		f.deleteSandbox(w, strings.TrimPrefix(path, "/api/v1/sandboxes/"), req)
	default:
		f.fail(w, 404, "not_found", "no such route")
	}
}

// confirmed reports whether the delete carried the exact id; it answers 409
// itself when it did not.
func (f *delCLIFake) confirmedID(w http.ResponseWriter, id string, req delCLIRequest) bool {
	if !req.Confirmed || req.Confirm != id {
		f.fail(w, 409, "conflict", "deletion confirmation is required")
		return false
	}
	return true
}

func (f *delCLIFake) deleteSnapshot(w http.ResponseWriter, id string, req delCLIRequest) {
	if f.busy > 0 {
		f.busy--
		f.write(w, nil, "", 503, cliTestErrorEnvelopeWithDetails(503, "sandbox_busy", "another change is in progress", map[string]any{"retryAfterSeconds": 1}))
		return
	}
	if !f.confirmedID(w, id, req) {
		return
	}
	if o, ok := f.byTarget["snapshot/"+id]; ok {
		f.write(w, f.v1, "deleteSnapshot", 202, api.DeletionOperationResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSnapshotDeleting}, Operation: o.op})
		return
	}
	if _, ok := f.snapshots[id]; !ok {
		f.fail(w, 404, "not_found", "no such snapshot")
		return
	}
	delete(f.snapshots, id)
	o := f.newOp(api.DeletionKindSnapshot, id)
	f.write(w, f.v1, "deleteSnapshot", 202, api.DeletionOperationResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSnapshotDeleting}, Operation: o.op})
}

func (f *delCLIFake) deleteSandboxSnapshots(w http.ResponseWriter, sandbox string, req delCLIRequest) {
	if !f.confirmedID(w, sandbox, req) {
		return
	}
	if !f.sandboxes[sandbox] {
		f.fail(w, 404, "not_found", "no such sandbox")
		return
	}
	out := api.DeletionOperationListResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSnapshotDeleting}, Operations: []api.DeletionOperation{}}
	for _, id := range f.order {
		if f.snapshots[id] != sandbox {
			continue
		}
		delete(f.snapshots, id)
		out.Operations = append(out.Operations, f.newOp(api.DeletionKindSnapshot, id).op)
	}
	f.write(w, f.v1, "deleteSandboxSnapshots", 202, out)
}

func (f *delCLIFake) deleteSandbox(w http.ResponseWriter, id string, req delCLIRequest) {
	if !f.confirmedID(w, id, req) {
		return
	}
	if !f.sandboxes[id] {
		f.fail(w, 404, "not_found", "no such sandbox")
		return
	}
	delete(f.sandboxes, id)
	var o *delCLIOp
	if f.newSandboxOp != nil {
		o = f.newSandboxOp(id)
	} else {
		o = f.newOp(api.DeletionKindSandbox, id)
	}
	if f.forgetOp {
		delete(f.ops, o.op.ID)
	}
	f.write(w, f.v1, "deleteSandbox", 202, api.NewSandboxDeletingResponse(o.op))
}

// poll moves an operation along and returns it.
func (f *delCLIFake) poll(id string) (*delCLIOp, bool) {
	o, ok := f.ops[id]
	if !ok {
		return nil, false
	}
	o.polls++
	if o.onPoll != nil {
		o.onPoll(o.polls, o)
	}
	return o, true
}

func (f *delCLIFake) stepsRoute(w http.ResponseWriter, id string) {
	if f.noSteps {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	o, ok := f.poll(id)
	if !ok {
		f.fail(w, 404, "not_found", "no such operation")
		return
	}
	steps := o.steps
	if steps == nil {
		steps = []api.DeletionStep{}
	}
	f.write(w, f.ext, "bbraftGetDeletionSteps", 200, api.DeletionStepsResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeDeletionSteps}, Operation: o.op, Steps: steps,
	})
}

func (f *delCLIFake) v1OperationRoute(w http.ResponseWriter, id string) {
	o, ok := f.poll(id)
	if !ok {
		f.fail(w, 404, "not_found", "no such operation")
		return
	}
	f.write(w, f.v1, "getDeletionOperation", 200, api.NewDeletionOperationResponse(o.op))
}

func (f *delCLIFake) retentionRoute(w http.ResponseWriter, r *http.Request, body []byte) {
	if f.forbidden {
		f.fail(w, 403, "forbidden", "not allowed from inside a sandbox")
		return
	}
	switch r.Method {
	case http.MethodGet:
		resp := f.ret
		resp.Type = api.TypeDataRetentionInfo
		f.write(w, f.v1, "getDataRetention", 200, resp)
	case http.MethodPatch:
		if f.busy > 0 {
			f.busy--
			f.write(w, nil, "", 503, cliTestErrorEnvelopeWithDetails(503, "sandbox_busy", "another change is in progress", map[string]any{"retryAfterSeconds": 1}))
			return
		}
		if f.patchStatus != 0 {
			f.fail(w, f.patchStatus, "conflict", "the request was refused")
			return
		}
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			f.fail(w, 400, "invalid_json", "not json")
			return
		}
		now := cliTestTime
		resp := f.ret
		resp.Type = api.TypeDataRetentionUpdated
		queued := 0
		switch {
		case m["enabled"] == true:
			if m["confirmation"] != api.DataRetentionConfirmation {
				f.fail(w, 409, "conflict", "enabling zero data retention needs the exact confirmation phrase")
				return
			}
			resp.Enabled, resp.EnabledAt = true, &now
			queued = int(f.impact.ArchivedSandboxes)
		case m["enabled"] == false:
			if _, has := m["confirmation"]; has {
				f.fail(w, 400, "invalid_json", "confirmation is only for enabling")
				return
			}
			resp.Enabled, resp.EnabledAt = false, nil
		case m["snapshotsOff"] != nil:
			on, _ := m["snapshotsOff"].(bool)
			resp.SnapshotsOff, resp.SnapshotsOffAt = on, map[bool]*time.Time{true: &now}[on]
		case m["monitoringOff"] != nil:
			on, _ := m["monitoringOff"].(bool)
			resp.MonitoringOff, resp.MonitoringOffAt = on, map[bool]*time.Time{true: &now}[on]
		default:
			f.fail(w, 400, "invalid_json", "pass exactly one setting")
			return
		}
		f.ret = resp
		f.ret.Type = api.TypeDataRetentionInfo
		resp.QueuedSandboxes = &queued
		resp.AcceptedDeletionOperationsIrreversible = new(true)
		f.write(w, f.v1, "updateDataRetention", 200, resp)
	default:
		f.fail(w, 405, "method_not_allowed", "no such method")
	}
}

func (f *delCLIFake) impactRoute(w http.ResponseWriter) {
	if f.impactStatus != 0 {
		f.fail(w, f.impactStatus, "internal_error", "the request failed")
		return
	}
	if f.forbidden {
		f.fail(w, 403, "forbidden", "not allowed from inside a sandbox")
		return
	}
	f.write(w, f.ext, "bbraftDataRetentionImpact", 200, f.impact)
}

func (f *delCLIFake) operationsRoute(w http.ResponseWriter, r *http.Request) {
	if f.forbidden {
		f.fail(w, 403, "forbidden", "not allowed from inside a sandbox")
		return
	}
	if f.operationsErr != 0 {
		f.fail(w, f.operationsErr, "internal_error", "the request failed")
		return
	}
	page := 0
	if c := r.URL.Query().Get("cursor"); c != "" {
		n, err := strconv.Atoi(strings.TrimPrefix(c, "p"))
		if err != nil || n < 1 || n >= len(f.retOps) {
			f.fail(w, 400, "invalid_query", "the cursor is not valid")
			return
		}
		page = n
	}
	resp := api.DataRetentionOperationsResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeDataRetentionOperations}, Operations: []api.DataRetentionOperation{}}
	if page < len(f.retOps) {
		resp.Operations = f.retOps[page]
	}
	switch {
	case f.cursorLoop:
		resp.NextCursor = new("p1")
	case page+1 < len(f.retOps):
		resp.NextCursor = new("p" + strconv.Itoa(page+1))
	}
	f.write(w, f.ext, "bbraftDataRetentionOperations", 200, resp)
}

// delCLIRetOp builds a retention operation of a sandbox.
func delCLIRetOp(n int, status api.DeletionStatus) api.DataRetentionOperation {
	stage := api.DeletionStageRemoving
	var done *time.Time
	if status == api.DeletionCompleted {
		stage = api.DeletionStageCompleted
		done = new(cliTestTime.Add(time.Minute))
	}
	return api.DataRetentionOperation{
		ID: "bdop_" + strings.Repeat("0", 30) + strconv.FormatInt(int64(0x10+n), 16), TargetID: "bx_2345678" + strconv.Itoa(n%10),
		Kind: api.DeletionKindSandbox, Status: status, Stage: &stage, RequestedAt: cliTestTime, CompletedAt: done,
	}
}

// delCLIStep builds a step.
func delCLIStep(step, target, status string) api.DeletionStep {
	s := api.DeletionStep{Step: step, Target: target, Status: status, Attempts: 1}
	if status == "done" {
		s.DoneAt = new(cliTestTime.Add(time.Minute))
		s.Evidence = []byte(`{"kind":"erase","remaining":0}`)
	} else {
		s.Wait = "time"
	}
	return s
}
