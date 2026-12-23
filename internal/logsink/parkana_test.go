package logsink

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestParkana pushes events and command output to a real parkana 1.2.2 and
// reads them back over its query API: 100 equal lines give 100 rows and a
// repeated push adds none.
//
// Integration test. It skips unless BBRAFT_TEST_PARKANA names the parkana
// binary (the path is only ever taken from the variable); with
// BBRAFT_TEST_REQUIRE_ALL=1 a missing variable fails instead. The binary runs
// on a loopback port with its working directory and data in t.TempDir(), and
// must report version 1.2.2 on /loki/api/v1/status/buildinfo.
func TestParkana(t *testing.T) {
	bin := os.Getenv("BBRAFT_TEST_PARKANA")
	if bin == "" {
		if os.Getenv("BBRAFT_TEST_REQUIRE_ALL") == "1" {
			t.Fatal("BBRAFT_TEST_PARKANA is not set (BBRAFT_TEST_REQUIRE_ALL=1)")
		}
		t.Skip("BBRAFT_TEST_PARKANA is not set: it names a parkana 1.2.2 binary")
	}

	base := startParkana(t, bin)
	if v := parkanaVersion(t, base); !strings.Contains(v, "1.2.2") {
		t.Fatalf("parkana reports version %q, want 1.2.2", v)
	}

	s, err := New(Config{URL: base})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Run(ctx) }()
	defer func() { cancel(); <-done }()
	flushNow := func() {
		t.Helper()
		fctx, fcancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer fcancel()
		if err := s.Flush(fctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}

	labels := map[string]string{"service_name": "bbraft-logsink-test"}
	at := time.Now().Add(-time.Minute).Truncate(time.Microsecond)

	// Events: unique by their own time and line.
	for i := range 5 {
		s.Push(Entry{Time: at.Add(time.Duration(i) * time.Millisecond), Labels: labels,
			Meta: map[string]string{"sandbox_id": "bx_test", "kind": "event"}, Line: "event " + strconv.Itoa(i)})
	}
	// Output: 100 equal lines, told apart by their offsets.
	chunk := OutputChunk{Labels: labels, Meta: map[string]string{"sandbox_id": "bx_test"},
		CommandID: "cmd_test", Stream: "stdout", Data: []byte(strings.Repeat("same\n", 100)), At: at.Add(time.Second)}
	s.Push(OutputEntries(chunk)...)
	flushNow()
	waitParkanaCount(t, base, "same", 100, 3*time.Minute)

	// The same chunk again, then a marker: when the marker is visible the
	// repeated rows have had their chance to show.
	s.Push(OutputEntries(chunk)...)
	s.Push(Entry{Time: at.Add(2 * time.Second), Labels: labels, Line: "marker"})
	flushNow()
	waitParkanaCount(t, base, "marker", 1, 3*time.Minute)
	if got := parkanaCount(t, base, "same"); got != 100 {
		t.Fatalf("after a repeated push: %d rows with the line, want 100", got)
	}
	if got := parkanaCount(t, base, "event [0-4]"); got != 5 {
		t.Fatalf("%d event rows, want 5", got)
	}
	if st := s.Stats(); st.Rejected != 0 || st.Dropped != 0 || st.Failing {
		t.Fatalf("stats = %+v", st)
	}
}

// startParkana runs the binary on a free loopback port and returns its URL.
func startParkana(t *testing.T, bin string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	dir := t.TempDir()
	logFile, err := os.Create(dir + "/parkana.log")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { logFile.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, bin,
		"-http.addr", addr,
		"-data.dir", dir+"/data",
		"-ingest.flush-interval", "1s",
		"-ingest.upload-interval", "1s",
		"-ingest.upload-max-age", "1s",
	)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start parkana: %v", err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-exited:
		case <-time.After(20 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
		}
		if t.Failed() {
			if b, err := os.ReadFile(dir + "/parkana.log"); err == nil {
				t.Logf("parkana log tail:\n%s", tail(string(b), 4000))
			}
		}
	})

	base := "http://" + addr
	deadline := time.Now().Add(60 * time.Second)
	for {
		resp, err := http.Get(base + "/ready")
		if err == nil {
			ok := resp.StatusCode == http.StatusOK
			resp.Body.Close()
			if ok {
				return base
			}
		}
		select {
		case <-exited:
			t.Fatal("parkana exited before it was ready")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("parkana was not ready in 60 s")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

func parkanaVersion(t *testing.T, base string) string {
	t.Helper()
	resp, err := http.Get(base + "/loki/api/v1/status/buildinfo")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var info struct {
		ParkanaVersion string `json:"parkanaVersion"`
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err := json.Unmarshal(b, &info); err != nil {
		t.Fatalf("buildinfo: %v", err)
	}
	return info.ParkanaVersion
}

// parkanaCount returns how many rows of the test stream match the line regexp.
func parkanaCount(t *testing.T, base, lineRE string) int {
	t.Helper()
	q := url.Values{}
	q.Set("query", fmt.Sprintf(`{service_name="bbraft-logsink-test"} |~ %q`, "^("+lineRE+")$"))
	q.Set("start", strconv.FormatInt(time.Now().Add(-time.Hour).UnixNano(), 10))
	q.Set("end", strconv.FormatInt(time.Now().Add(time.Hour).UnixNano(), 10))
	q.Set("limit", "5000")
	q.Set("direction", "forward")
	resp, err := http.Get(base + "/loki/api/v1/query_range?" + q.Encode())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("query_range answered %d: %.200s", resp.StatusCode, b)
	}
	var out struct {
		Data struct {
			Result []struct {
				Values [][]jsontext.Value `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("query_range body: %v", err)
	}
	n := 0
	for _, r := range out.Data.Result {
		n += len(r.Values)
	}
	return n
}

func waitParkanaCount(t *testing.T, base, lineRE string, want int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		got := parkanaCount(t, base, lineRE)
		if got == want {
			return
		}
		if got > want || time.Now().After(deadline) {
			t.Fatalf("%d rows match %q, want %d", got, lineRE, want)
		}
		time.Sleep(time.Second)
	}
}
