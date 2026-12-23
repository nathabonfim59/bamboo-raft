package cli

import (
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// psLive is a live list: one process holds a history record, one has a command
// line of 300 characters, one an escape sequence in its name.
func psLive() api.ProcessListResponse {
	return api.ProcessListResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeProcessList},
		Live:        true, SampledAt: new(cliTestTime), Total: 3,
		Processes: []api.SandboxProcess{
			{PID: 412, ParentPID: new(int32(1)), User: new("user"), CPUPercent: 93.25, MemoryMB: 512.5, StartedAt: new(cliTestTime),
				Command: "node server.js", CommandID: api.Some("cmd_1000")},
			{PID: 7, ParentPID: new(int32(1)), User: new("root"), CPUPercent: 0.04, MemoryMB: 1.2, StartedAt: new(cliTestTime),
				Command: strings.Repeat("x", 300), CommandID: api.Null[string]()},
			{PID: 9, ParentPID: new(int32(1)), User: new("user"), StartedAt: new(cliTestTime), Command: "sh -c \x1b]0;owned\x07"},
		},
	}
}

func TestPsLive(t *testing.T) {
	f := newHistCLIFake(t)
	f.procs = psLive()
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "ps", histSandbox); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	out := e.stdout.String()
	for _, want := range []string{"PID", "PPID", "USER", "CPU%", "MEM(MB)", "STARTED", "HISTORY", "COMMAND",
		"412", "93.2", "512.5", "node server.js", "cmd_1000", "3 processes", strings.Repeat("x", 100) + "…"} {
		if !strings.Contains(out, want) {
			t.Errorf("table lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, strings.Repeat("x", 101)) {
		t.Errorf("a long command line was not cut:\n%s", out)
	}
	if strings.ContainsAny(out, "\x1b\x07") {
		t.Errorf("a control character reached the terminal: %q", out)
	}
	if e.stderr.Len() != 0 {
		t.Errorf("a live list has no note: %q", e.stderr.String())
	}
	e = newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "ps", histSandbox, "--full"); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(e.stdout.String(), strings.Repeat("x", 300)) {
		t.Errorf("--full cut the command line")
	}
}

func TestPsStoredSample(t *testing.T) {
	f := newHistCLIFake(t)
	f.procs = api.ProcessListResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeProcessList},
		SampledAt:   new(cliTestTime), Total: 40,
		Processes: []api.SandboxProcess{{PID: 5, CPUPercent: 10, MemoryMB: 20, Command: "sleep 100"}},
	}
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "ps", histSandbox); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if got := e.stderr.String(); got != "not live: the last sample, taken at 2026-11-08T12:00:00Z\n" {
		t.Errorf("stderr %q", got)
	}
	out := e.stdout.String()
	if !strings.Contains(out, "showing 1 of 40 processes") || strings.Contains(out, "HISTORY") {
		t.Errorf("table:\n%s", out)
	}
	row := strings.Fields(strings.Split(out, "\n")[1])
	if len(row) < 8 || row[0] != "5" || row[1] != "-" || row[2] != "-" || row[5] != "-" {
		t.Errorf("a stored row shows %v, want dashes for the fields it lacks", row)
	}
}

func TestPsNoSample(t *testing.T) {
	f := newHistCLIFake(t)
	f.procs = api.ProcessListResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeProcessList}, Processes: []api.SandboxProcess{}}
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "ps", histSandbox); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if e.stdout.String() != "no processes\n" || e.stderr.String() != "not live: no sample younger than 7 days\n" {
		t.Errorf("stdout %q stderr %q", e.stdout.String(), e.stderr.String())
	}
}

func TestPsJSONIsTheAnswer(t *testing.T) {
	f := newHistCLIFake(t)
	f.procs = psLive()
	e := newHistCLIEnv(t, f, false, "", nil)
	if code := e.run(t, "ps", histSandbox); code != 0 {
		t.Fatalf("exit %d", code)
	}
	var resp api.ProcessListResponse
	if err := json.Unmarshal(e.stdout.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Live || len(resp.Processes) != 3 || resp.Processes[0].CommandID.Value == nil || *resp.Processes[0].CommandID.Value != "cmd_1000" {
		t.Errorf("answer %+v", resp)
	}
}
