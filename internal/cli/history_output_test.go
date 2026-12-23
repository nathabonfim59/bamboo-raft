package cli

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// histOutputRun runs `history output` for the first command of the fake.
func histOutputRun(t *testing.T, f *histCLIFake, tty bool, extra ...string) (*cliTestEnv, int) {
	t.Helper()
	e := newHistCLIEnv(t, f, tty, "", nil)
	args := append([]string{"history", "output", histSandbox, histCommandID(0)}, extra...)
	return e, e.run(t, args...)
}

// TestHistoryOutputBytes is the byte-exact case: whatever the page size, the
// stdout holds exactly the stored bytes, in a pipe and in a terminal.
func TestHistoryOutputBytes(t *testing.T) {
	want := histBytes()
	for _, tc := range []struct {
		name    string
		pageMax int
		tty     bool
		data    []byte
	}{
		{"one page, pipe", 0, false, want},
		{"one page, terminal", 0, true, want},
		{"many pages", 7, false, want},
		{"one byte pages", 1, true, want},
		{"empty output", 0, false, nil},
		{"no final newline", 0, false, []byte("a")},
		{"only a newline", 0, false, []byte("\n")},
		{"invalid UTF-8 only", 0, false, []byte{0xff, 0xfe, 0x00}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHistCLIFake(t)
			f.pageMax = tc.pageMax
			f.setOutput(histCommandID(0), "stdout", tc.data)
			e, code := histOutputRun(t, f, tc.tty)
			if code != 0 {
				t.Fatalf("exit %d, stderr %q", code, e.stderr.String())
			}
			if !bytes.Equal(e.stdout.Bytes(), tc.data) {
				t.Errorf("stdout %q, want %q", e.stdout.Bytes(), tc.data)
			}
			if e.stderr.Len() != 0 {
				t.Errorf("stderr %q", e.stderr.String())
			}
			var next int
			for i, r := range f.find("GET", "/logs") {
				q, _ := url.ParseQuery(r.Query)
				if q.Get("encoding") != "base64" || q.Get("limit") != "1048576" || q.Get("stream") != "stdout" {
					t.Errorf("read %d asked %q", i, r.Query)
				}
				if q.Get("offset") != strconv.Itoa(next) {
					t.Errorf("read %d at offset %s, want %d", i, q.Get("offset"), next)
				}
				next += cmpOrInt(tc.pageMax, len(tc.data))
			}
		})
	}
}

func TestHistoryOutputStreamAndOffset(t *testing.T) {
	f := newHistCLIFake(t)
	f.setOutput(histCommandID(0), "stdout", []byte("out-bytes"))
	f.setOutput(histCommandID(0), "stderr", []byte("err-bytes"))
	e, code := histOutputRun(t, f, false, "--stream", "stderr", "--offset", "4")
	if code != 0 || e.stdout.String() != "bytes" {
		t.Errorf("exit %d stdout %q stderr %q", code, e.stdout.String(), e.stderr.String())
	}
	// An offset past the end is an empty output, not a failure.
	e, code = histOutputRun(t, f, false, "--offset", "100")
	if code != 0 || e.stdout.Len() != 0 || e.stderr.Len() != 0 {
		t.Errorf("past the end: exit %d stdout %q stderr %q", code, e.stdout.String(), e.stderr.String())
	}
}

// TestHistoryOutputSeveralMiB reads an output of more than two pages of the
// real size.
func TestHistoryOutputSeveralMiB(t *testing.T) {
	data := make([]byte, 2*1048576+12345)
	for i := range data {
		data[i] = byte(i * 7)
	}
	f := newHistCLIFake(t)
	f.setOutput(histCommandID(0), "stdout", data)
	e, code := histOutputRun(t, f, false)
	if code != 0 || !bytes.Equal(e.stdout.Bytes(), data) {
		t.Fatalf("exit %d, %d bytes (want %d)", code, e.stdout.Len(), len(data))
	}
	if n := len(f.find("GET", "/logs")); n != 3 {
		t.Errorf("%d reads, want 3", n)
	}
}

func TestHistoryOutputUsage(t *testing.T) {
	for _, args := range [][]string{{"--stream", "both"}, {"--offset", "-1"}} {
		f := newHistCLIFake(t)
		if e, code := histOutputRun(t, f, true, args...); code != 2 || len(f.requests()) != 0 {
			t.Errorf("%v: exit %d, %d requests, stderr %q", args, code, len(f.requests()), e.stderr.String())
		}
	}
}

// TestHistoryOutputIncomplete is the loud failure: the bytes that were read stay
// written, the exit status is 1, the reason is on stderr, and the output itself
// is in no message.
func TestHistoryOutputIncomplete(t *testing.T) {
	data := histBytes()
	cases := []struct {
		name      string
		setup     func(*histCLIFake)
		wantOut   []byte
		wantInErr string
		wantCode  string
	}{
		{
			"bytes not kept", func(f *histCLIFake) { f.gapAt, f.gapLen = 5, 4 },
			append(append([]byte{}, data[:5]...), data[9:]...), "4 bytes were not kept (the first at offset 5)", "incomplete",
		},
		{
			"missing end", func(f *histCLIFake) { f.tailLost = 6 },
			data[:len(data)-6], "the last 6 bytes are missing", "incomplete",
		},
		{
			"still running", func(f *histCLIFake) { f.running = true },
			data, "the command has not ended", "incomplete",
		},
		{
			"length does not match", func(f *histCLIFake) { f.badLength = true },
			nil, "its length does not match its offsets", "invalid_response",
		},
		{
			"not base64", func(f *histCLIFake) { f.badBase64 = true },
			nil, "its data is not base64", "invalid_response",
		},
	}
	for _, tc := range cases {
		for _, pageMax := range []int{0, 7} {
			t.Run(tc.name+" pages "+strconv.Itoa(pageMax), func(t *testing.T) {
				f := newHistCLIFake(t)
				f.pageMax = pageMax
				f.setOutput(histCommandID(0), "stdout", data)
				tc.setup(f)
				e, code := histOutputRun(t, f, false)
				if code != 1 {
					t.Fatalf("exit %d, want 1", code)
				}
				if tc.wantOut != nil && !bytes.Equal(e.stdout.Bytes(), tc.wantOut) {
					t.Errorf("stdout %q, want %q", e.stdout.Bytes(), tc.wantOut)
				}
				if tc.wantCode == "invalid_response" && e.stdout.Len() != 0 && pageMax == 0 {
					t.Errorf("a refused page was written: %q", e.stdout.Bytes())
				}
				if !strings.Contains(e.stderr.String(), tc.wantInErr) || !strings.HasPrefix(e.stderr.String(), "bbraft: ") {
					t.Errorf("stderr %q lacks %q", e.stderr.String(), tc.wantInErr)
				}
				histNoPlants(t, "stderr", e.stderr.String(), histPlantOutput)
				// The same in JSON: the code is in the last line.
				je := newHistCLIEnv(t, f, false, "", nil)
				f.logsReads = 0
				if code := je.run(t, "history", "output", histSandbox, histCommandID(0), "--json"); code != 1 {
					t.Fatalf("json exit %d", code)
				}
				lines := cliTestJSONLines(t, je.stdout)
				last := lines[len(lines)-1]
				if last["event"] != "error" || last["code"] != tc.wantCode {
					t.Errorf("last JSON line %v, want code %s", last, tc.wantCode)
				}
				histNoPlants(t, "JSON error line", je.stderr.String(), histPlantOutput)
				if msg, _ := last["error"].(string); strings.Contains(msg, histPlantOutput) {
					t.Errorf("the error message holds the output: %q", msg)
				}
			})
		}
	}
}

func TestHistoryOutputBackwardsAnswer(t *testing.T) {
	f := newHistCLIFake(t)
	f.pageMax = 5
	f.backwards = true
	f.setOutput(histCommandID(0), "stdout", histBytes())
	e, code := histOutputRun(t, f, false)
	if code != 1 || !strings.Contains(e.stderr.String(), "starts before the offset asked for") {
		t.Errorf("exit %d stderr %q", code, e.stderr.String())
	}
	if n := len(f.find("GET", "/logs")); n > 3 {
		t.Errorf("%d reads: a backwards answer did not stop the loop", n)
	}
}

func TestHistoryOutputCancelled(t *testing.T) {
	f := newHistCLIFake(t)
	f.pageMax = 4
	data := histBytes()
	f.setOutput(histCommandID(0), "stdout", data)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.afterLogs = func(n int) {
		if n == 2 {
			cancel()
		}
	}
	e := newHistCLIEnv(t, f, false, "", nil)
	e.app.SetArgs([]string{"history", "output", histSandbox, histCommandID(0)})
	if code := e.app.Run(ctx); code != 1 {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(e.stderr.String(), "cancelled") {
		t.Errorf("stderr %q", e.stderr.String())
	}
	if !bytes.HasPrefix(data, e.stdout.Bytes()) || e.stdout.Len() == 0 {
		t.Errorf("stdout %q is not the start of the output", e.stdout.Bytes())
	}
	histNoPlants(t, "stderr", e.stderr.String(), histPlantOutput)
}

func TestHistoryOutputRateLimited(t *testing.T) {
	data := []byte("some output")
	t.Run("repeated until it works", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.setOutput(histCommandID(0), "stdout", data)
		f.rateLimited = 3
		e, code := histOutputRun(t, f, false)
		if code != 0 || !bytes.Equal(e.stdout.Bytes(), data) {
			t.Fatalf("exit %d stdout %q stderr %q", code, e.stdout.Bytes(), e.stderr.String())
		}
		if n := len(f.find("GET", "/logs")); n != 4 {
			t.Errorf("%d reads, want 4", n)
		}
	})
	t.Run("ten repeats and no more", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.setOutput(histCommandID(0), "stdout", data)
		f.rateLimited = 1000
		e, code := histOutputRun(t, f, false)
		if code != 1 || e.stdout.Len() != 0 || !strings.Contains(e.stderr.String(), "too many logs reads") {
			t.Fatalf("exit %d stdout %q stderr %q", code, e.stdout.Bytes(), e.stderr.String())
		}
		if n := len(f.find("GET", "/logs")); n != 11 {
			t.Errorf("%d reads, want 11 (the first and ten repeats)", n)
		}
	})
}

// histFailingWriter fails every write after the first n bytes.
type histFailingWriter struct {
	n   int
	buf bytes.Buffer
}

func (w *histFailingWriter) Write(p []byte) (int, error) {
	if w.buf.Len()+len(p) > w.n {
		return 0, errors.New("write failed: " + string(p))
	}
	return w.buf.Write(p)
}

func TestHistoryOutputWriteFailure(t *testing.T) {
	f := newHistCLIFake(t)
	f.pageMax = 4
	f.setOutput(histCommandID(0), "stdout", histBytes())
	w := &histFailingWriter{n: 8}
	e := cliTestNew(t, f.serve, func(o *Options) {
		o.Stdout = w
		o.Stdin = strings.NewReader("")
		o.BusyRetryUnit = time.Millisecond
	})
	if code := e.run(t, "history", "output", histSandbox, histCommandID(0)); code != 1 {
		t.Fatalf("exit %d", code)
	}
	if got := e.stderr.String(); got != "bbraft: write output failed\n" {
		t.Errorf("stderr %q: the writer's error, which holds the output, must not be shown", got)
	}
	if n := len(f.find("GET", "/logs")); n > 3 {
		t.Errorf("%d reads after the write failed", n)
	}
}

func TestHistoryOutputJSONPages(t *testing.T) {
	f := newHistCLIFake(t)
	f.pageMax = 9
	data := histBytes()
	f.setOutput(histCommandID(0), "stdout", data)
	e, code := histOutputRun(t, f, true, "--json")
	if code != 0 {
		t.Fatalf("exit %d", code)
	}
	var got []byte
	for _, line := range cliTestJSONLines(t, e.stdout) {
		if line["type"] != "command.logs" || line["encoding"] != "base64" {
			t.Fatalf("line %v", line)
		}
		raw, err := base64.StdEncoding.DecodeString(line["data"].(string))
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, raw...)
	}
	if !bytes.Equal(got, data) {
		t.Errorf("decoded pages %q, want %q", got, data)
	}
}

// TestHistoryOutputErrorNeverEntersTheStream: a failure in a pipe is text on
// stderr, never a JSON line in the bytes the user is saving.
func TestHistoryOutputErrorNeverEntersTheStream(t *testing.T) {
	f := newHistCLIFake(t)
	f.monitoringOff = true
	e, code := histOutputRun(t, f, false)
	if code != 1 || e.stdout.Len() != 0 || !strings.HasPrefix(e.stderr.String(), "bbraft: ") {
		t.Errorf("exit %d stdout %q stderr %q", code, e.stdout.String(), e.stderr.String())
	}
	f = newHistCLIFake(t)
	f.setOutput(histCommandID(0), "stdout", histBytes())
	f.tailLost = 3
	e, code = histOutputRun(t, f, false)
	if code != 1 || !bytes.Equal(e.stdout.Bytes(), histBytes()[:len(histBytes())-3]) {
		t.Errorf("exit %d stdout %q", code, e.stdout.Bytes())
	}
}

func TestHistoryOutputAlias(t *testing.T) {
	f := newHistCLIFake(t)
	f.setOutput(histCommandID(0), "stdout", []byte("x"))
	e := newHistCLIEnv(t, f, false, "", nil)
	if code := e.run(t, "history", "logs", histSandbox, histCommandID(0)); code != 0 || e.stdout.String() != "x" {
		t.Errorf("exit %d stdout %q", code, e.stdout.String())
	}
}

// TestPlantedOutputOnlyInHistoryOutput plants command output in the fake and
// searches every other command and every failure of this one for it.
func TestPlantedOutputOnlyInHistoryOutput(t *testing.T) {
	data := histBytes()
	setup := func(f *histCLIFake) {
		f.setOutput(histCommandID(0), "stdout", data)
		f.setOutput(histCommandID(0), "stderr", data)
		f.procs = psLive()
	}
	for _, args := range [][]string{
		{"history", "list", histSandbox},
		{"history", "list", histSandbox, "--json", "--all"},
		{"history", "show", histSandbox, histCommandID(0)},
		{"history", "show", histSandbox, histCommandID(0), "--json"},
		{"ps", histSandbox},
		{"ps", histSandbox, "--json"},
		{"telemetry", "show"},
		{"history", "output", histSandbox, "cmd_missing"},
	} {
		for _, tty := range []bool{true, false} {
			f := newHistCLIFake(t)
			setup(f)
			e := newHistCLIEnv(t, f, tty, "", nil)
			e.run(t, args...)
			histNoPlants(t, strings.Join(args, " ")+" stdout", e.stdout.String(), histPlantOutput)
			histNoPlants(t, strings.Join(args, " ")+" stderr", e.stderr.String(), histPlantOutput)
		}
	}
	// And the failures of the output command itself.
	for _, mutate := range []func(*histCLIFake){
		func(f *histCLIFake) { f.gapAt, f.gapLen = 3, 3 },
		func(f *histCLIFake) { f.tailLost = 5 },
		func(f *histCLIFake) { f.running = true },
		func(f *histCLIFake) { f.badLength = true },
		func(f *histCLIFake) { f.badBase64 = true },
		func(f *histCLIFake) { f.rateLimited = 100 },
	} {
		f := newHistCLIFake(t)
		setup(f)
		mutate(f)
		e, _ := histOutputRun(t, f, false)
		histNoPlants(t, "output error stderr", e.stderr.String(), histPlantOutput)
	}
	// The output itself is where it belongs, once.
	f := newHistCLIFake(t)
	setup(f)
	e, code := histOutputRun(t, f, false)
	if code != 0 || strings.Count(e.stdout.String(), histPlantOutput) != 1 || e.stderr.Len() != 0 {
		t.Errorf("exit %d, stdout holds the plant %d times, stderr %q", code, strings.Count(e.stdout.String(), histPlantOutput), e.stderr.String())
	}
	var _ io.Writer = e.stdout
}
