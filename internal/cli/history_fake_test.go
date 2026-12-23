package cli

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
)

// Planted values. None of them may appear anywhere a command does not print it
// on purpose: the command output only in the stdout of `history output`, a header
// value nowhere at all.
const (
	histSandbox      = "bx_23456789"
	histPlantOutput  = "PLANTED-OUTPUT-4c1e9d7a"
	histPlantCommand = "PLANTED-COMMAND-b82f0e53"
	telPlantValue1   = "plant-header-value-7f3a9c1e5d"
	telPlantValue2   = "plant-header-value-2b6d8e04aa"
	telPlantValue3   = "plant-header-value-91c0d3f7e8"
)

// histCLIFake is an in-memory server for the history, process and telemetry
// routes. It records every request and can be told to misbehave in the ways the
// commands must survive.
type histCLIFake struct {
	t  *testing.T
	mu sync.Mutex

	reqs []envCLIRequest

	// monitoringOff answers every history and process route with 409.
	monitoringOff bool
	commands      []api.CommandRecord
	// output is the stored bytes by command id and stream.
	output map[string]map[string][]byte
	// pageMax caps the bytes of one logs answer, so that a read takes several.
	pageMax int
	// gapAt and gapLen: the bytes [gapAt, gapAt+gapLen) of every stream were not kept.
	gapAt, gapLen int64
	// tailLost: the last bytes of every stream are not stored although the
	// command ended; size still counts them.
	tailLost int64
	// running: the command has not ended, no answer is done.
	running bool
	// cursorLoop makes every page answer the same next cursor.
	cursorLoop bool
	// badLength and badBase64 corrupt the data of every answer.
	badLength, badBase64 bool
	// backwards answers an offset before the one asked.
	backwards bool
	// rateLimited is how many logs reads are turned away with 429 first.
	rateLimited int
	logsReads   int
	// afterLogs is called after each logs answer with the number of reads so far.
	afterLogs func(reads int)

	procs api.ProcessListResponse

	tel        *api.TelemetryConfig
	telHeaders map[string]string
	telTest    api.TelemetryTestResult
	// telBusy is how many telemetry writes are answered 503 sandbox_busy first.
	telBusy int
	// telForbidden answers every telemetry route 403.
	telForbidden bool
	// telFailStatus answers every telemetry route with this error status.
	telFailStatus int
	// telLeak answers GET with the header values, a shape the API never has.
	telLeak bool

	validator *compat.Validator
}

// histRecord returns a finished record.
func histRecord(id, command, mode string) api.CommandRecord {
	exit := 0
	finished := cliTestTime.Add(1500 * time.Millisecond)
	return api.CommandRecord{
		CommandID: id, SandboxID: histSandbox, Command: command, Mode: mode, Status: "exited",
		ExitCode: &exit, StdoutBytes: 10, StderrBytes: 3, StartedAt: cliTestTime, FinishedAt: &finished,
	}
}

// newHistCLIFake returns a fake with 45 commands (newest first) and the stored
// output of the first.
func newHistCLIFake(t *testing.T) *histCLIFake {
	t.Helper()
	f := &histCLIFake{t: t, validator: compat.Load(t), output: map[string]map[string][]byte{}}
	modes := []string{"sync", "stream", "detached", "process", "sync"}
	for i := range 45 {
		id := "cmd_" + strconv.Itoa(1000+i)
		f.commands = append(f.commands, histRecord(id, "echo "+strconv.Itoa(i), modes[i%len(modes)]))
	}
	f.commands[0].Command = "make " + histPlantCommand + "\nsecond line"
	f.telTest = api.TelemetryTestResult{OK: true, Status: new(200)}
	return f
}

// histCommandID is the id of the command at index i of the default list.
func histCommandID(i int) string { return "cmd_" + strconv.Itoa(1000+i) }

// setOutput stores the bytes of a stream of a command.
func (f *histCLIFake) setOutput(id, stream string, data []byte) {
	if f.output[id] == nil {
		f.output[id] = map[string][]byte{}
	}
	f.output[id][stream] = data
}

// newHistCLIEnv builds an App against the fake.
func newHistCLIEnv(t *testing.T, f *histCLIFake, tty bool, stdin string, term Terminal) *cliTestEnv {
	t.Helper()
	return cliTestNew(t, f.serve, func(o *Options) {
		o.IsTTY = func(io.Writer) bool { return tty }
		o.Stdin = strings.NewReader(stdin)
		o.Terminal = term
		o.BusyRetryUnit = time.Millisecond
	})
}

// requests returns a copy of what the fake saw.
func (f *histCLIFake) requests() []envCLIRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reqs)
}

// find returns the requests of one method whose path ends with suffix.
func (f *histCLIFake) find(method, suffix string) []envCLIRequest {
	var out []envCLIRequest
	for _, r := range f.requests() {
		if r.Method == method && strings.HasSuffix(r.Path, suffix) {
			out = append(out, r)
		}
	}
	return out
}

// write answers with a pinned-shaped body, which it checks against the pin.
func (f *histCLIFake) write(w http.ResponseWriter, operation string, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		f.t.Errorf("fake: marshal: %v", err)
		return
	}
	if operation != "" {
		header := http.Header{"Content-Type": []string{"application/json"}}
		if err := f.validator.Response(operation, status, header, raw); err != nil {
			f.t.Errorf("fake: %s answer does not match the pin: %v", operation, err)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func (f *histCLIFake) fail(w http.ResponseWriter, status int, code, message string) {
	f.write(w, "", status, cliTestErrorEnvelope(status, code, message))
}

func (f *histCLIFake) failRetry(w http.ResponseWriter, status int, code, message string, seconds int) {
	f.write(w, "", status, cliTestErrorEnvelopeWithDetails(status, code, message, map[string]any{"retryAfterSeconds": seconds}))
}

// serve is the http.Handler of the fake.
func (f *histCLIFake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, envCLIRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Body: string(body)})
	path := r.URL.Path
	switch {
	case path == api.PathTelemetry:
		f.telemetryRoute(w, r, body)
	case strings.HasPrefix(path, "/api/v1/sandboxes/"+histSandbox+"/"):
		rest := strings.TrimPrefix(path, "/api/v1/sandboxes/"+histSandbox+"/")
		if f.monitoringOff {
			f.fail(w, 409, "monitoring_off", "this sandbox keeps no history")
			return
		}
		switch {
		case rest == "processes" && r.Method == http.MethodGet:
			f.write(w, "processes", 200, f.procs)
		case rest == "command-history" && r.Method == http.MethodGet:
			f.list(w, r.URL.Query())
		case strings.HasPrefix(rest, "command-history/"):
			parts := strings.Split(strings.TrimPrefix(rest, "command-history/"), "/")
			f.item(w, r, parts)
		default:
			f.fail(w, 404, "not_found", "no such route")
		}
	default:
		f.fail(w, 404, "not_found", "no such sandbox")
	}
}

func (f *histCLIFake) list(w http.ResponseWriter, q url.Values) {
	var match []api.CommandRecord
	modes := map[string]bool{}
	if m := q.Get("mode"); m != "" {
		for _, item := range strings.Split(m, ",") {
			switch item {
			case "commands":
				modes["sync"], modes["stream"], modes["detached"] = true, true, true
			case "sync", "stream", "detached", "process":
				modes[item] = true
			default:
				f.fail(w, 400, "invalid_query", "mode is not valid")
				return
			}
		}
	}
	for _, c := range f.commands {
		if len(modes) > 0 && !modes[c.Mode] {
			continue
		}
		if s := q.Get("q"); s != "" && !strings.Contains(strings.ToLower(c.Command), strings.ToLower(s)) {
			continue
		}
		match = append(match, c)
	}
	limit := 20
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > 100 {
			f.fail(w, 400, "invalid_query", "limit is not valid")
			return
		}
		limit = n
	}
	start := 0
	if c := q.Get("cursor"); c != "" {
		n, err := strconv.Atoi(strings.TrimPrefix(c, "after-"))
		if c == "loop" {
			n, err = 0, nil
		} else if err != nil || !strings.HasPrefix(c, "after-") {
			f.fail(w, 400, "invalid_query", "cursor is not valid")
			return
		}
		start = n
	}
	start = min(start, len(match))
	end := min(start+limit, len(match))
	resp := api.CommandListResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeCommandList}, Commands: match[start:end]}
	if resp.Commands == nil {
		resp.Commands = []api.CommandRecord{}
	}
	if end < len(match) {
		resp.NextCursor = new("after-" + strconv.Itoa(end))
	}
	if f.cursorLoop {
		resp.NextCursor = new("loop")
	}
	f.write(w, "commandHistory", 200, resp)
}

func (f *histCLIFake) item(w http.ResponseWriter, r *http.Request, parts []string) {
	var rec *api.CommandRecord
	for i := range f.commands {
		if f.commands[i].CommandID == parts[0] {
			rec = &f.commands[i]
		}
	}
	if rec == nil {
		f.fail(w, 404, "not_found", "no such command")
		return
	}
	if len(parts) == 1 {
		f.write(w, "getCommand", 200, api.CommandInfoResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeCommandInfo}, Command: *rec})
		return
	}
	f.logs(w, r.URL.Query(), rec.CommandID)
}

// logs answers a read of stored output.
func (f *histCLIFake) logs(w http.ResponseWriter, q url.Values, id string) {
	f.logsReads++
	if f.logsReads <= f.rateLimited {
		f.failRetry(w, 429, "rate_limited", "too many logs reads at once; retry shortly", 1)
		return
	}
	stream := cmpOr(q.Get("stream"), "stdout")
	if q.Get("encoding") != "base64" {
		f.t.Errorf("fake: logs read without encoding=base64: %q", q.Get("encoding"))
	}
	offset, err := strconv.ParseInt(cmpOr(q.Get("offset"), "0"), 10, 64)
	if err != nil {
		f.fail(w, 400, "invalid_query", "offset is not valid")
		return
	}
	limit, err := strconv.Atoi(cmpOr(q.Get("limit"), "1048576"))
	if err != nil || limit < 1 || limit > 1048576 {
		f.fail(w, 400, "invalid_query", "limit is not valid")
		return
	}
	limit = min(limit, cmpOrInt(f.pageMax, limit))
	data := f.output[id][stream]
	size := int64(len(data))
	stored := size - f.tailLost
	var page []byte
	start, next := offset, offset
	if offset < stored {
		if f.gapLen > 0 && start >= f.gapAt && start < f.gapAt+f.gapLen {
			start = f.gapAt + f.gapLen
		}
		end := min(start+int64(limit), stored)
		if f.gapLen > 0 && start < f.gapAt {
			end = min(end, f.gapAt)
		}
		if start < end {
			page = data[start:end]
		}
		start = min(start, stored)
		next = start + int64(len(page))
	}
	done := !f.running && next >= stored
	wire := page
	if f.badLength && len(wire) > 0 {
		wire = wire[:len(wire)-1]
	}
	enc := base64.StdEncoding.EncodeToString(wire)
	if f.badBase64 {
		enc = "!!not base64!!"
	}
	if f.backwards && offset > 0 {
		start = offset - 1
	}
	resp := api.CommandLogsResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeCommandLogs},
		CommandID:   id, Stream: stream, Offset: start, NextOffset: next, Size: size,
		Encoding: "base64", Data: enc, Done: done,
	}
	f.write(w, "commandLogs", 200, resp)
	if f.afterLogs != nil {
		f.afterLogs(f.logsReads)
	}
}

func (f *histCLIFake) telemetryRoute(w http.ResponseWriter, r *http.Request, body []byte) {
	if f.telForbidden {
		f.fail(w, 403, "forbidden", "not allowed from inside a sandbox")
		return
	}
	if f.telFailStatus != 0 {
		f.fail(w, f.telFailStatus, "internal_error", "the request failed")
		return
	}
	switch r.Method {
	case http.MethodGet:
		f.telGet(w)
	case http.MethodPut, http.MethodDelete:
		if f.telBusy > 0 {
			f.telBusy--
			f.failRetry(w, 503, "sandbox_busy", "another change is in progress", 1)
			return
		}
		if r.Method == http.MethodDelete {
			if f.tel == nil {
				f.fail(w, 404, "not_found", "no telemetry destination")
				return
			}
			f.tel, f.telHeaders = nil, nil
			f.write(w, "deleteTelemetry", 200, api.TelemetryResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeTelemetryInfo}})
			return
		}
		var req struct {
			Endpoint string            `json:"endpoint"`
			Headers  map[string]string `json:"headers"`
		}
		if err := json.Unmarshal(body, &req); err != nil || !strings.HasPrefix(req.Endpoint, "https://") {
			f.fail(w, 400, "invalid_url", "the endpoint is not acceptable")
			return
		}
		names := make([]string, 0, len(req.Headers))
		for k := range req.Headers {
			names = append(names, k)
		}
		slices.Sort(names)
		f.telHeaders = req.Headers
		f.tel = &api.TelemetryConfig{Endpoint: req.Endpoint, Headers: names, CreatedAt: cliTestTime}
		f.write(w, "setTelemetry", 200, api.TelemetrySetResponse{
			SuccessBase: api.SuccessBase{OK: true, Type: api.TypeTelemetryUpdated}, Telemetry: f.tel, Test: f.telTest,
		})
	default:
		f.fail(w, 405, "method_not_allowed", "no such method")
	}
}

func (f *histCLIFake) telGet(w http.ResponseWriter) {
	if f.telLeak && f.tel != nil {
		// The shape the API never answers: the values with the names.
		f.write(w, "", 200, map[string]any{
			"ok": true, "type": api.TypeTelemetryInfo,
			"telemetry": map[string]any{"endpoint": f.tel.Endpoint, "headers": f.telHeaders, "createdAt": cliTestTime},
		})
		return
	}
	f.write(w, "getTelemetry", 200, api.TelemetryResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeTelemetryInfo}, Telemetry: f.tel})
}

// cmpOr returns v, or def when v is empty.
func cmpOr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// cmpOrInt returns v, or def when v is zero.
func cmpOrInt(v, def int) int {
	if v == 0 {
		return def
	}
	return v
}

// histTerminal is a Terminal that answers the secret prompts from a list.
type histTerminal struct {
	mu      sync.Mutex
	answers []string
	asked   int
}

func (t *histTerminal) ReadLine(context.Context) (string, error) { return "", io.EOF }

func (t *histTerminal) ReadSecret(context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.asked >= len(t.answers) {
		return "", io.EOF
	}
	t.asked++
	return t.answers[t.asked-1], nil
}

// histNoPlants fails when any text holds one of the planted values.
func histNoPlants(t *testing.T, what string, text string, plants ...string) {
	t.Helper()
	for _, p := range plants {
		if strings.Contains(text, p) {
			t.Errorf("%s holds the planted value %q", what, p)
		}
	}
}

// histBytes is a byte string with everything a terminal or an encoder could
// harm: invalid UTF-8, NUL, CR LF, an escape sequence, and no final newline.
func histBytes() []byte {
	var b bytes.Buffer
	b.WriteString(histPlantOutput)
	b.WriteString("\r\n\x00\xff\xfe\x1b[31mred\x1b[0m\n")
	b.WriteString("café \xc3")
	return b.Bytes()
}
