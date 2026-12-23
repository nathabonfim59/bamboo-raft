package cli

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

const telEndpoint = "https://otlp.example.com"

// telWriteFile writes a header file and returns its path.
func telWriteFile(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "headers.txt")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// telSentHeaders returns the headers of the only PUT the fake saw.
func telSentHeaders(t *testing.T, f *histCLIFake) map[string]string {
	t.Helper()
	puts := f.find("PUT", "/telemetry")
	if len(puts) != 1 {
		t.Fatalf("%d PUT requests, want 1", len(puts))
	}
	var body struct {
		Endpoint string            `json:"endpoint"`
		Headers  map[string]string `json:"headers"`
	}
	if err := json.Unmarshal([]byte(puts[0].Body), &body); err != nil {
		t.Fatalf("PUT body: %v", err)
	}
	if body.Endpoint != telEndpoint {
		t.Errorf("endpoint %q", body.Endpoint)
	}
	return body.Headers
}

func TestTelemetrySetHeaderFile(t *testing.T) {
	text := "# the receiver's key\r\n\r\nX-Api-Key: " + telPlantValue1 + "\r\n" +
		"Authorization:\tBearer " + telPlantValue2 + ":with:colons\n" +
		"  x-no-space:" + telPlantValue3 + "\n"
	f := newHistCLIFake(t)
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "telemetry", "set", telEndpoint, "--header-file", telWriteFile(t, text)); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	got := telSentHeaders(t, f)
	want := map[string]string{"x-api-key": telPlantValue1, "authorization": "Bearer " + telPlantValue2 + ":with:colons", "x-no-space": telPlantValue3}
	if len(got) != len(want) {
		t.Fatalf("headers %v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("header %s = %q, want %q", k, got[k], v)
		}
	}
	out := e.stdout.String()
	for _, wantText := range []string{"saved " + telEndpoint, "headers: authorization, x-api-key, x-no-space", "test: ok (HTTP 200)"} {
		if !strings.Contains(out, wantText) {
			t.Errorf("stdout lacks %q:\n%s", wantText, out)
		}
	}
	histNoPlants(t, "output", out+e.stderr.String(), telPlantValue1, telPlantValue2, telPlantValue3)
}

func TestTelemetrySetHeaderFileFromStdinAndTwoFiles(t *testing.T) {
	f := newHistCLIFake(t)
	e := newHistCLIEnv(t, f, false, "x-one: "+telPlantValue1+"\n", nil)
	second := telWriteFile(t, "x-two: "+telPlantValue2)
	if code := e.run(t, "telemetry", "set", telEndpoint, "--header-file", "-", "--header-file", second); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	got := telSentHeaders(t, f)
	if got["x-one"] != telPlantValue1 || got["x-two"] != telPlantValue2 || len(got) != 2 {
		t.Errorf("headers %v", got)
	}
}

func TestTelemetrySetPrompt(t *testing.T) {
	f := newHistCLIFake(t)
	term := &histTerminal{answers: []string{telPlantValue3, telPlantValue1}}
	e := newHistCLIEnv(t, f, true, "", term)
	if code := e.run(t, "telemetry", "set", telEndpoint, "--header", "X-Token", "--header", "x-other"); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	got := telSentHeaders(t, f)
	if got["x-token"] != telPlantValue3 || got["x-other"] != telPlantValue1 {
		t.Errorf("headers %v", got)
	}
	if !strings.Contains(e.stderr.String(), "value of header x-token (not shown): ") {
		t.Errorf("prompt text on stderr: %q", e.stderr.String())
	}
	histNoPlants(t, "output", e.stdout.String()+e.stderr.String(), telPlantValue1, telPlantValue3)

	// Without a terminal the prompt is a usage error that names the file option.
	f = newHistCLIFake(t)
	e = newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "telemetry", "set", telEndpoint, "--header", "x-key"); code != 2 || len(f.requests()) != 0 {
		t.Errorf("no terminal: exit %d, %d requests", code, len(f.requests()))
	}
	if !strings.Contains(e.stderr.String(), "--header-file") {
		t.Errorf("stderr %q does not name --header-file", e.stderr.String())
	}
}

func TestTelemetrySetPromptAndFile(t *testing.T) {
	f := newHistCLIFake(t)
	term := &histTerminal{answers: []string{telPlantValue2}}
	e := newHistCLIEnv(t, f, true, "", term)
	file := telWriteFile(t, "x-from-file: "+telPlantValue1)
	if code := e.run(t, "telemetry", "set", telEndpoint, "--header-file", file, "--header", "x-asked"); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	got := telSentHeaders(t, f)
	if got["x-from-file"] != telPlantValue1 || got["x-asked"] != telPlantValue2 {
		t.Errorf("headers %v", got)
	}
}

// TestTelemetrySetRefusals: what the server would refuse, and every misuse, is a
// usage error before any request, and no refusal repeats a value or a line.
func TestTelemetrySetRefusals(t *testing.T) {
	many := new(strings.Builder)
	for i := range 21 {
		many.WriteString("x-h" + string(rune('a'+i)) + ": " + telPlantValue1 + "\n")
	}
	cases := []struct {
		name     string
		endpoint string
		file     string // header file text; empty: none
		extra    []string
		stdin    string
		want     string
	}{
		{"reserved host", telEndpoint, "Host: " + telPlantValue1, nil, "", "header host is set by the exporter"},
		{"reserved content-type", telEndpoint, "Content-Type: " + telPlantValue1, nil, "", "content-type"},
		{"reserved proxy prefix", telEndpoint, "Proxy-Authorization: " + telPlantValue1, nil, "", "proxy-authorization"},
		{"duplicate in other case", telEndpoint, "X-Key: " + telPlantValue1 + "\nx-key: " + telPlantValue2, nil, "", "header x-key is given twice"},
		{"21 headers", telEndpoint, many.String(), nil, "", "at most 20 headers"},
		{"value too long", telEndpoint, "x-long: " + telPlantValue1 + strings.Repeat("a", 8200), nil, "", "must be 1 to 8192"},
		{"empty value", telEndpoint, "x-empty:", nil, "", "must be 1 to 8192"},
		{"non-ASCII value", telEndpoint, "x-utf: " + telPlantValue1 + "é", nil, "", "must be printable ASCII"},
		{"line without a colon", telEndpoint, "x-ok: 1\n" + telPlantValue1, nil, "", "line 2 is not"},
		{"empty name", telEndpoint, ": " + telPlantValue1, nil, "", "line 1 is not"},
		{"bad name", telEndpoint, "x api key: " + telPlantValue1, nil, "", "must be an HTTP token"},
		{"NAME=VALUE as a header option", telEndpoint, "", []string{"--header", "x-key=" + telPlantValue1}, "", "must be an HTTP token"},
		{"stdin twice", telEndpoint, "", []string{"--header-file", "-", "--header-file", "-"}, "x: 1", "standard input is already used"},
		{"no headers with a file", telEndpoint, "x-a: 1", []string{"--no-headers"}, "", "cannot be used with"},
		{"http endpoint", "http://otlp.example.com/" + telPlantValue1, "", []string{"--no-headers"}, "", "url must use https"},
		{"empty endpoint", "", "", []string{"--no-headers"}, "", "ENDPOINT is not acceptable"},
		{"a query", "https://otlp.example.com/?key=" + telPlantValue1, "", []string{"--no-headers"}, "", "url must not contain a query"},
		{"a user name", "https://user:" + telPlantValue1 + "@otlp.example.com", "", []string{"--no-headers"}, "", "must not contain a user name"},
		{"a fragment", "https://otlp.example.com/#" + telPlantValue1, "", []string{"--no-headers"}, "", "must not contain a fragment"},
		{"NUL in the file", telEndpoint, "x-a: 1\x00" + telPlantValue1, nil, "", "NUL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHistCLIFake(t)
			e := newHistCLIEnv(t, f, false, tc.stdin, nil)
			args := []string{"telemetry", "set", tc.endpoint}
			if tc.file != "" {
				args = append(args, "--header-file", telWriteFile(t, tc.file))
			}
			args = append(args, tc.extra...)
			if code := e.run(t, args...); code != 2 {
				t.Fatalf("exit %d, want 2; stderr %q", code, e.stderr.String())
			}
			if n := len(f.requests()); n != 0 {
				t.Errorf("%d requests were sent", n)
			}
			if !strings.Contains(e.stderr.String(), tc.want) {
				t.Errorf("stderr %q lacks %q", e.stderr.String(), tc.want)
			}
			histNoPlants(t, "stderr", e.stderr.String()+e.stdout.String(), telPlantValue1, telPlantValue2, "otlp.example.com")
		})
	}
}

// TestTelemetrySetEndpointAsGiven: the local check is the server's rules with
// private targets allowed, so only what every server refuses is refused here,
// and what passes is sent as given (the server normalizes it).
func TestTelemetrySetEndpointAsGiven(t *testing.T) {
	for _, endpoint := range []string{
		"https://otlp.example.com:4318/v1/metrics",
		"https://otlp.example.com/v1/logs/",
		"https://OTLP.example.com:443",
		// A server that allows private targets takes any port: this one decides.
		"https://otlp.example.com:8080",
	} {
		f := newHistCLIFake(t)
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "set", endpoint, "--no-headers"); code != 0 {
			t.Fatalf("%s: exit %d: %s", endpoint, code, e.stderr.String())
		}
		puts := f.find("PUT", "/telemetry")
		var body struct{ Endpoint string }
		if len(puts) != 1 || json.Unmarshal([]byte(puts[0].Body), &body, json.MatchCaseInsensitiveNames(true)) != nil || body.Endpoint != endpoint {
			t.Errorf("%s: sent %v", endpoint, puts)
		}
	}
}

func TestTelemetrySetMissingFile(t *testing.T) {
	f := newHistCLIFake(t)
	e := newHistCLIEnv(t, f, false, "", nil)
	if code := e.run(t, "telemetry", "set", telEndpoint, "--header-file", filepath.Join(t.TempDir(), "absent")); code != 2 {
		t.Fatalf("exit %d", code)
	}
	if got := e.stderr.String(); got != "bbraft: --header-file: cannot open the file\n" {
		t.Errorf("stderr %q", got)
	}
}

// TestTelemetrySetRefusesToDropHeaders: the server replaces all headers and
// never returns a value, so a set without header options must not drop them.
func TestTelemetrySetRefusesToDropHeaders(t *testing.T) {
	saved := &api.TelemetryConfig{Endpoint: telEndpoint, Headers: []string{"x-api-key", "x-team"}, CreatedAt: cliTestTime}
	t.Run("refused", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "set", telEndpoint); code != 2 {
			t.Fatalf("exit %d, want 2", code)
		}
		if len(f.find("PUT", "/telemetry")) != 0 || len(f.find("GET", "/telemetry")) != 1 {
			t.Errorf("requests %v", f.requests())
		}
		for _, want := range []string{"x-api-key, x-team", "--header-file", "--no-headers"} {
			if !strings.Contains(e.stderr.String(), want) {
				t.Errorf("stderr %q lacks %q", e.stderr.String(), want)
			}
		}
	})
	t.Run("--no-headers drops them on purpose", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "set", telEndpoint, "--no-headers"); code != 0 {
			t.Fatalf("exit %d: %s", code, e.stderr.String())
		}
		if len(f.find("GET", "/telemetry")) != 0 {
			t.Errorf("--no-headers needs no read first")
		}
		if got := telSentHeaders(t, f); len(got) != 0 {
			t.Errorf("headers %v were sent", got)
		}
	})
	t.Run("nothing to drop", func(t *testing.T) {
		for _, current := range []*api.TelemetryConfig{nil, {Endpoint: telEndpoint, Headers: []string{}, CreatedAt: cliTestTime}} {
			f := newHistCLIFake(t)
			f.tel = current
			e := newHistCLIEnv(t, f, false, "", nil)
			if code := e.run(t, "telemetry", "set", telEndpoint); code != 0 {
				t.Fatalf("exit %d: %s", code, e.stderr.String())
			}
			if got := telSentHeaders(t, f); len(got) != 0 {
				t.Errorf("headers %v", got)
			}
		}
	})
}

func TestTelemetrySetTestResult(t *testing.T) {
	cases := []struct {
		name     string
		result   api.TelemetryTestResult
		wantExit int
		wantOut  string
		wantErr  string
	}{
		{"ok", api.TelemetryTestResult{OK: true, Status: new(200)}, 0, "test: ok (HTTP 200)\n", ""},
		{"ok with a note", api.TelemetryTestResult{OK: true, Status: new(200), Message: new("the receiver rejected 2 records")}, 0, "test: ok (HTTP 200): the receiver rejected 2 records\n", ""},
		{"refused", api.TelemetryTestResult{Status: new(401), Message: new("the receiver refused the credentials")}, 1,
			"test: FAILED (HTTP 401): the receiver refused the credentials\n", "the destination is saved, but the test export failed (the receiver refused the credentials, HTTP 401)"},
		{"no answer", api.TelemetryTestResult{Message: new("the receiver could not be reached")}, 1,
			"test: FAILED: the receiver could not be reached\n", "the destination is saved, but the test export failed (the receiver could not be reached)"},
		{"no message", api.TelemetryTestResult{}, 1, "test: FAILED: the receiver did not accept the export\n", "saved, but the test export failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHistCLIFake(t)
			f.telTest = tc.result
			e := newHistCLIEnv(t, f, true, "", nil)
			if code := e.run(t, "telemetry", "set", telEndpoint, "--no-headers"); code != tc.wantExit {
				t.Fatalf("exit %d, want %d; stderr %q", code, tc.wantExit, e.stderr.String())
			}
			if !strings.HasSuffix(e.stdout.String(), tc.wantOut) || !strings.HasPrefix(e.stdout.String(), "saved "+telEndpoint+"\nheaders: none\n") {
				t.Errorf("stdout %q", e.stdout.String())
			}
			if tc.wantErr == "" && e.stderr.Len() != 0 || !strings.Contains(e.stderr.String(), tc.wantErr) {
				t.Errorf("stderr %q, want it to hold %q", e.stderr.String(), tc.wantErr)
			}
			if f.tel == nil {
				t.Errorf("the destination was not saved")
			}
		})
	}
	t.Run("json", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.telTest = api.TelemetryTestResult{Status: new(502), Message: new("the receiver is not able to take requests now")}
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "set", telEndpoint, "--no-headers", "--json"); code != 1 {
			t.Fatalf("exit %d", code)
		}
		lines := cliTestJSONLines(t, e.stdout)
		if len(lines) != 2 || lines[0]["type"] != "telemetry.updated" || lines[1]["event"] != "error" || lines[1]["code"] != "test_failed" {
			t.Errorf("stdout %q", e.stdout.String())
		}
	})
}

func TestTelemetrySetRetriesWhenBusy(t *testing.T) {
	f := newHistCLIFake(t)
	f.telBusy = 2
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "telemetry", "set", telEndpoint, "--no-headers"); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	if n := len(f.find("PUT", "/telemetry")); n != 3 {
		t.Errorf("%d PUT requests, want 3", n)
	}
}

func TestTelemetryShow(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		f := newHistCLIFake(t)
		e := newHistCLIEnv(t, f, true, "", nil)
		if code := e.run(t, "telemetry", "show"); code != 0 || e.stdout.String() != "no telemetry destination is set\n" {
			t.Errorf("exit %d stdout %q", code, e.stdout.String())
		}
		e = newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "show"); code != 0 {
			t.Fatalf("exit %d", code)
		}
		var resp api.TelemetryResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &resp); err != nil || resp.Telemetry != nil || resp.Type != api.TypeTelemetryInfo {
			t.Errorf("answer %q (%v)", e.stdout.String(), err)
		}
	})
	t.Run("set", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = &api.TelemetryConfig{
			Endpoint: telEndpoint, Headers: []string{"x-api-key", "x-team"}, CreatedAt: cliTestTime,
			LastExportAt: new(cliTestTime.Add(time.Minute)),
			LastError:    &api.TelemetryLastError{Message: "the receiver refused the credentials", Status: new(401), At: cliTestTime},
		}
		e := newHistCLIEnv(t, f, true, "", nil)
		if code := e.run(t, "telemetry", "show"); code != 0 {
			t.Fatalf("exit %d", code)
		}
		want := "endpoint: " + telEndpoint + "\nheaders: x-api-key, x-team\nlast export: 2026-11-08T12:01:00Z\n" +
			"last error: the receiver refused the credentials (HTTP 401) at 2026-11-08T12:00:00Z\ncreated: 2026-11-08T12:00:00Z\n"
		if e.stdout.String() != want {
			t.Errorf("stdout:\n%s\nwant:\n%s", e.stdout.String(), want)
		}
	})
}

func TestTelemetryDelete(t *testing.T) {
	saved := func() *api.TelemetryConfig {
		return &api.TelemetryConfig{Endpoint: telEndpoint, Headers: []string{}, CreatedAt: cliTestTime}
	}
	t.Run("needs --yes without a terminal", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved()
		e := newHistCLIEnv(t, f, false, "y\n", nil)
		if code := e.run(t, "telemetry", "delete"); code != 2 || len(f.requests()) != 0 {
			t.Errorf("exit %d, %d requests", code, len(f.requests()))
		}
	})
	t.Run("--yes", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved()
		e := newHistCLIEnv(t, f, true, "", nil)
		if code := e.run(t, "telemetry", "delete", "--yes"); code != 0 || e.stdout.String() != "removed the telemetry destination\n" || f.tel != nil {
			t.Errorf("exit %d stdout %q", code, e.stdout.String())
		}
	})
	t.Run("confirmed in a terminal", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved()
		e := newHistCLIEnv(t, f, true, "y\n", nil)
		if code := e.run(t, "telemetry", "delete"); code != 0 || f.tel != nil {
			t.Errorf("exit %d", code)
		}
	})
	t.Run("declined in a terminal", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved()
		e := newHistCLIEnv(t, f, true, "n\n", nil)
		if code := e.run(t, "telemetry", "delete"); code != 1 || f.tel == nil || len(f.requests()) != 0 {
			t.Errorf("exit %d, %d requests", code, len(f.requests()))
		}
	})
	t.Run("none is set", func(t *testing.T) {
		f := newHistCLIFake(t)
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "delete", "--yes", "--json"); code != 1 {
			t.Fatalf("exit %d", code)
		}
		if lines := cliTestJSONLines(t, e.stdout); len(lines) != 1 || lines[0]["code"] != "not_found" {
			t.Errorf("stdout %q", e.stdout.String())
		}
	})
	t.Run("json", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved()
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "delete", "--yes"); code != 0 {
			t.Fatalf("exit %d", code)
		}
		var resp api.TelemetryResponse
		if err := json.Unmarshal(e.stdout.Bytes(), &resp); err != nil || resp.Telemetry != nil {
			t.Errorf("answer %q (%v)", e.stdout.String(), err)
		}
	})
	t.Run("busy is repeated", func(t *testing.T) {
		f := newHistCLIFake(t)
		f.tel = saved()
		f.telBusy = 1
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, "telemetry", "delete", "--yes"); code != 0 || len(f.find("DELETE", "/telemetry")) != 2 {
			t.Errorf("exit %d, requests %v", code, f.requests())
		}
	})
}

func TestTelemetryForbiddenInsideASandbox(t *testing.T) {
	for _, args := range [][]string{{"telemetry", "show"}, {"telemetry", "set", telEndpoint, "--no-headers"}, {"telemetry", "delete", "--yes"}} {
		f := newHistCLIFake(t)
		f.telForbidden = true
		e := newHistCLIEnv(t, f, false, "", nil)
		if code := e.run(t, append(args, "--json")...); code != 1 {
			t.Fatalf("%v: exit %d", args, code)
		}
		if lines := cliTestJSONLines(t, e.stdout); len(lines) != 1 || lines[0]["code"] != "forbidden" || lines[0]["status"] != float64(403) {
			t.Errorf("%v: stdout %q", args, e.stdout.String())
		}
	}
}
