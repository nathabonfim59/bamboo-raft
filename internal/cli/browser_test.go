package cli

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// browserTestURL is the pinned secret-bearing browser view URL.
const browserTestURL = "https://brisk-amber-otter-browser.on.example.com/vnc.html?autoconnect=1&resize=remote#token=tok_secret"

var browserTestURLResponse = api.BrowserURLResponse{
	SuccessBase: api.SuccessBase{OK: true, Type: api.TypeBrowserURL},
	Success:     true,
	BrowserURL:  browserTestURL,
}

var browserTestProvisioningResponse = api.DesktopProvisioningResponse{
	SuccessBase:  api.SuccessBase{OK: true, Type: api.TypeBrowserProvisioning},
	Provisioning: true,
	Message:      "starting the browser view",
}

// browserTestHandler checks method and path, then the body assertion, and
// writes the response.
func browserTestHandler(t *testing.T, checkBody func(map[string]any), status int, value any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/bbraft/sandboxes/"+cliTestSandboxID+"/browser" || r.URL.RawQuery != "" {
			t.Errorf("request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if checkBody != nil {
			checkBody(cliTestRequestBody(t, r))
		}
		cliTestWriteJSON(t, w, status, value)
	}
}

func TestBrowserPrintsURL(t *testing.T) {
	t.Run("human prints the URL and sends the profile", func(t *testing.T) {
		env := cliTestNew(t, browserTestHandler(t, func(body map[string]any) {
			if body["chromeProfileDir"] != "/home/user/profile" || body["publicAccess"] != false {
				t.Errorf("body = %v", body)
			}
		}, http.StatusOK, browserTestURLResponse), func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "browser", cliTestSandboxID, "--profile", "/home/user/profile"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := env.stdout.String(); got != browserTestURL+"\n" {
			t.Fatalf("stdout = %q", got)
		}
	})
	t.Run("no profile sends none", func(t *testing.T) {
		env := cliTestNew(t, browserTestHandler(t, func(body map[string]any) {
			if _, has := body["chromeProfileDir"]; has {
				t.Errorf("body = %v, want no chromeProfileDir", body)
			}
		}, http.StatusOK, browserTestURLResponse), nil)
		if status := env.run(t, "browser", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
	})
	t.Run("public", func(t *testing.T) {
		env := cliTestNew(t, browserTestHandler(t, func(body map[string]any) {
			if body["publicAccess"] != true {
				t.Errorf("body = %v", body)
			}
		}, http.StatusOK, browserTestURLResponse), nil)
		if status := env.run(t, "browser", cliTestSandboxID, "--public"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
	})
	t.Run("json", func(t *testing.T) {
		env := cliTestNew(t, browserTestHandler(t, nil, http.StatusOK, browserTestURLResponse), nil)
		if status := env.run(t, "browser", cliTestSandboxID, "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypeBrowserURL || lines[0]["browserUrl"] != browserTestURL {
			t.Fatalf("lines = %v", lines)
		}
	})
}

func TestBrowserPollsWhileProvisioning(t *testing.T) {
	var calls atomic.Int64
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) < 3 {
			cliTestWriteJSON(t, w, http.StatusOK, browserTestProvisioningResponse)
			return
		}
		cliTestWriteJSON(t, w, http.StatusOK, browserTestURLResponse)
	}, nil)
	if status := env.run(t, "browser", cliTestSandboxID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if calls.Load() != 3 {
		t.Fatalf("requests = %d, want 3", calls.Load())
	}
}

func TestBrowserWaitTimeout(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		cliTestWriteJSON(t, w, http.StatusOK, browserTestProvisioningResponse)
	}, func(opts *Options) {
		opts.IsTTY = func(io.Writer) bool { return true }
	})
	if status := env.run(t, "browser", cliTestSandboxID, "--wait", "30ms"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if !strings.Contains(env.stderr.String(), "browser view still starting") {
		t.Errorf("stderr = %q", env.stderr)
	}
}

func TestBrowserOpen(t *testing.T) {
	var calls []ProcessCommand
	env := cliTestNew(t, browserTestHandler(t, nil, http.StatusOK, browserTestURLResponse), func(opts *Options) {
		opts.RunProcess = func(_ context.Context, command ProcessCommand) (int, error) {
			calls = append(calls, command)
			return 0, nil
		}
	})
	if status := env.run(t, "browser", cliTestSandboxID, "--open"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if len(calls) != 1 || len(calls[0].Args) != 1 || calls[0].Args[0] != browserTestURL {
		t.Fatalf("process calls = %+v, want one with only the URL", calls)
	}
}

func TestBrowserAPIErrors(t *testing.T) {
	for _, tt := range []struct {
		status int
		code   string
	}{
		{http.StatusConflict, "browser_view_unsupported"},
		{http.StatusConflict, "desktop_unavailable"},
		{http.StatusConflict, "sandbox_not_ready"},
		{http.StatusBadRequest, "invalid_chrome_profile_dir"},
	} {
		t.Run(tt.code, func(t *testing.T) {
			env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
				cliTestWriteJSON(t, w, tt.status, cliTestErrorEnvelope(tt.status, tt.code, "not available"))
			}, func(opts *Options) {
				opts.IsTTY = func(io.Writer) bool { return true }
			})
			if status := env.run(t, "browser", cliTestSandboxID); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if !strings.Contains(env.stderr.String(), tt.code) {
				t.Fatalf("stderr = %q", env.stderr)
			}
		})
	}
}

func TestBrowserUsageErrorsMakeNoRequest(t *testing.T) {
	for _, args := range [][]string{
		{"browser"},
		{"browser", cliTestSandboxID, "extra"},
		{"browser", cliTestSandboxID, "--wait", "0"},
		{"browser", cliTestSandboxID, "--profile"},
	} {
		var hits atomic.Int64
		env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
		if status := env.run(t, args...); status != 2 {
			t.Fatalf("args %v: exit status = %d, want 2", args, status)
		}
		if hits.Load() != 0 {
			t.Fatalf("args %v: server received %d requests, want 0", args, hits.Load())
		}
	}
}
