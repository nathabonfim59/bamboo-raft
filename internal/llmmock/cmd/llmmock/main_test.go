package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// cmdStart runs the command with args and returns its address and a stop
// function that ends it and returns its error.
func cmdStart(t *testing.T, args ...string) (addr string, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := run(ctx, args, pw, io.Discard)
		_ = pw.CloseWithError(err)
		done <- err
	}()
	line, err := bufio.NewReader(pr).ReadString('\n')
	if err != nil {
		t.Fatalf("no address on stdout: %v (run: %v)", err, <-done)
	}
	return strings.TrimSpace(line), func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("run did not return after cancel")
			return nil
		}
	}
}

func TestRun(t *testing.T) {
	const key = "sk-cmd-secret-456"
	const prompt = "a private prompt"
	tests := []struct {
		name       string
		withBodies bool
	}{
		{"metadata only", false},
		{"with bodies", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			script := filepath.Join(dir, "script.json")
			if err := os.WriteFile(script, []byte(`{"steps":[{"text":"served by the command"}]}`), 0o600); err != nil {
				t.Fatal(err)
			}
			record := filepath.Join(dir, "requests.jsonl")
			args := []string{"-addr", "127.0.0.1:0", "-script", script, "-record", record}
			if tc.withBodies {
				args = append(args, "-record-bodies")
			}
			addr, stop := cmdStart(t, args...)

			body := `{"model":"claude-test","messages":[{"role":"user","content":"` + prompt + `"}]}`
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/anthropic/v1/messages", strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Api-Key", key)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "served by the command") {
				t.Fatalf("status %d, body %s", resp.StatusCode, raw)
			}

			if err := stop(); err != nil {
				t.Fatalf("run returned %v after cancel", err)
			}
			data, err := os.ReadFile(record)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(data, []byte(key)) {
				t.Error("the record file holds the key")
			}
			lines := strings.Split(strings.TrimSpace(string(data)), "\n")
			if len(lines) != 1 {
				t.Fatalf("record file has %d lines: %s", len(lines), data)
			}
			var rec map[string]any
			if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
				t.Fatalf("record line is not JSON: %v", err)
			}
			if rec["path"] != "/anthropic/v1/messages" || rec["authHeader"] != "x-api-key" || rec["model"] != "claude-test" || rec["status"] != 200.0 {
				t.Errorf("record = %v", rec)
			}
			_, hasBody := rec["body"]
			if hasBody != tc.withBodies {
				t.Errorf("body recorded = %v, want %v", hasBody, tc.withBodies)
			}
			if got := strings.Contains(string(data), prompt); got != tc.withBodies {
				t.Errorf("prompt in the record file = %v, want %v", got, tc.withBodies)
			}
		})
	}
}

func TestRunDefaultScript(t *testing.T) {
	addr, stop := cmdStart(t)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/openai/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer k")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"content":"ok"`) {
		t.Errorf("status %d, body %s", resp.StatusCode, raw)
	}
	if err := stop(); err != nil {
		t.Errorf("run returned %v", err)
	}
}

func TestRunErrors(t *testing.T) {
	dir := t.TempDir()
	badScript := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badScript, []byte(`{"steps":[{"status":200}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
	}{
		{"unknown flag", []string{"-nope"}},
		{"extra argument", []string{"extra"}},
		{"missing script", []string{"-script", filepath.Join(dir, "missing.json")}},
		{"invalid script", []string{"-script", badScript}},
		{"unusable address", []string{"-addr", "not-an-address"}},
		{"record file in a missing directory", []string{"-record", filepath.Join(dir, "no", "such", "r.jsonl")}},
	}
	for _, tc := range tests {
		var out bytes.Buffer
		if err := run(t.Context(), tc.args, &out, io.Discard); err == nil {
			t.Errorf("%s: run succeeded", tc.name)
		}
		if out.Len() != 0 {
			t.Errorf("%s: wrote %q to stdout before failing", tc.name, out.String())
		}
	}
}
