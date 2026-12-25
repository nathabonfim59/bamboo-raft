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

// desktopTestURL is the pinned secret-bearing noVNC URL.
const desktopTestURL = "https://brisk-amber-otter-desktop.on.example.com/vnc.html?autoconnect=1&resize=remote#token=tok_secret"

// desktopTestURLResponse is the pinned desktop.url answer.
var desktopTestURLResponse = api.DesktopURLResponse{
	SuccessBase:  api.SuccessBase{OK: true, Type: api.TypeDesktopURL},
	Success:      true,
	DesktopURL:   desktopTestURL,
	Mode:         "vnc",
	Provisioning: false,
	PublicAccess: false,
}

// desktopTestProvisioningResponse is the pinned desktop.provisioning answer.
var desktopTestProvisioningResponse = api.DesktopProvisioningResponse{
	SuccessBase:  api.SuccessBase{OK: true, Type: api.TypeDesktopProvisioning},
	Provisioning: true,
	Message:      "starting the desktop",
}

// desktopTestHandler checks method, path and the ?vnc=1 query, then calls the
// body assertion and writes the response.
func desktopTestHandler(t *testing.T, checkBody func(map[string]any), status int, value any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost ||
			r.URL.Path != "/api/v1/sandboxes/"+cliTestSandboxID+"/desktop" ||
			r.URL.Query().Get("vnc") != "1" {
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

func TestDesktopPrintsURL(t *testing.T) {
	t.Run("human prints the URL", func(t *testing.T) {
		env := cliTestNew(t, desktopTestHandler(t, func(body map[string]any) {
			if body["publicAccess"] != false {
				t.Errorf("body = %v", body)
			}
		}, http.StatusOK, desktopTestURLResponse), func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "desktop", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := env.stdout.String(); got != desktopTestURL+"\n" {
			t.Fatalf("stdout = %q, want exactly the URL", got)
		}
	})

	t.Run("--public sets publicAccess", func(t *testing.T) {
		env := cliTestNew(t, desktopTestHandler(t, func(body map[string]any) {
			if body["publicAccess"] != true {
				t.Errorf("body = %v", body)
			}
		}, http.StatusOK, desktopTestURLResponse), nil)
		if status := env.run(t, "desktop", cliTestSandboxID, "--public"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
	})

	t.Run("json prints the response object", func(t *testing.T) {
		env := cliTestNew(t, desktopTestHandler(t, nil, http.StatusOK, desktopTestURLResponse), nil)
		if status := env.run(t, "desktop", cliTestSandboxID, "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypeDesktopURL ||
			lines[0]["desktopUrl"] != desktopTestURL {
			t.Fatalf("lines = %v", lines)
		}
	})
}

// TestDesktopPollsWhileProvisioning posts twice while the desktop starts and
// prints the URL of the third answer.
func TestDesktopPollsWhileProvisioning(t *testing.T) {
	var calls atomic.Int64
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) < 3 {
			cliTestWriteJSON(t, w, http.StatusOK, desktopTestProvisioningResponse)
			return
		}
		cliTestWriteJSON(t, w, http.StatusOK, desktopTestURLResponse)
	}, nil)
	if status := env.run(t, "desktop", cliTestSandboxID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if calls.Load() != 3 {
		t.Fatalf("requests = %d, want 3", calls.Load())
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeDesktopURL {
		t.Fatalf("lines = %v", lines)
	}
}

// TestDesktopWaitTimeout gives up after --wait while the desktop is still
// starting.
func TestDesktopWaitTimeout(t *testing.T) {
	var calls atomic.Int64
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		cliTestWriteJSON(t, w, http.StatusOK, desktopTestProvisioningResponse)
	}, func(opts *Options) {
		opts.IsTTY = func(io.Writer) bool { return true }
	})
	if status := env.run(t, "desktop", cliTestSandboxID, "--wait", "30ms"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if calls.Load() < 2 {
		t.Fatalf("requests = %d, want at least 2", calls.Load())
	}
	if env.stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", env.stdout)
	}
	if !strings.Contains(env.stderr.String(), "desktop still starting") {
		t.Fatalf("stderr = %q", env.stderr)
	}
}

// TestDesktopOpen runs the browser opener exactly once with the URL as its
// only argument, and proves nothing is launched without --open.
func TestDesktopOpen(t *testing.T) {
	t.Run("--open runs the opener once with the URL", func(t *testing.T) {
		var calls []ProcessCommand
		env := cliTestNew(t, desktopTestHandler(t, nil, http.StatusOK, desktopTestURLResponse),
			func(opts *Options) {
				opts.IsTTY = func(io.Writer) bool { return true }
				opts.RunProcess = func(_ context.Context, command ProcessCommand) (int, error) {
					calls = append(calls, command)
					return 0, nil
				}
			})
		if status := env.run(t, "desktop", cliTestSandboxID, "--open"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if len(calls) != 1 {
			t.Fatalf("process calls = %d, want 1", len(calls))
		}
		if calls[0].Path != "xdg-open" && calls[0].Path != "open" {
			t.Fatalf("opener = %q", calls[0].Path)
		}
		if len(calls[0].Args) != 1 || calls[0].Args[0] != desktopTestURL {
			t.Fatalf("args = %v, want only the URL", calls[0].Args)
		}
		if got := env.stdout.String(); got != desktopTestURL+"\n" {
			t.Fatalf("stdout = %q, want the URL first", got)
		}
	})

	t.Run("without --open nothing is launched", func(t *testing.T) {
		env := cliTestNew(t, desktopTestHandler(t, nil, http.StatusOK, desktopTestURLResponse),
			func(opts *Options) {
				opts.RunProcess = func(context.Context, ProcessCommand) (int, error) {
					t.Error("RunProcess called without --open")
					return 0, nil
				}
			})
		if status := env.run(t, "desktop", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
	})

	t.Run("opener failure is an error", func(t *testing.T) {
		env := cliTestNew(t, desktopTestHandler(t, nil, http.StatusOK, desktopTestURLResponse),
			func(opts *Options) {
				opts.RunProcess = func(context.Context, ProcessCommand) (int, error) {
					return 3, nil
				}
			})
		if status := env.run(t, "desktop", cliTestSandboxID, "--open"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
	})
}

func TestDesktopAPIErrors(t *testing.T) {
	for _, code := range []string{"sandbox_not_ready", "desktop_unavailable", "hosting_disabled"} {
		t.Run(code, func(t *testing.T) {
			env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
				cliTestWriteJSON(t, w, http.StatusConflict, cliTestErrorEnvelope(
					http.StatusConflict, code, "the desktop is not available"))
			}, func(opts *Options) {
				opts.IsTTY = func(io.Writer) bool { return true }
			})
			if status := env.run(t, "desktop", cliTestSandboxID); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			stderr := strings.TrimRight(env.stderr.String(), "\n")
			if strings.Contains(stderr, "\n") || !strings.Contains(stderr, code) {
				t.Fatalf("stderr = %q", stderr)
			}
			// Only a server without an edge domain is helped by the SSH way.
			hint := "bbraft desktop " + cliTestSandboxID + " --forward"
			if got, want := strings.Contains(stderr, hint), code == "hosting_disabled"; got != want {
				t.Errorf("stderr names --forward = %v, want %v: %q", got, want, stderr)
			}
		})
	}
}

func TestDesktopUsageErrorsMakeNoRequest(t *testing.T) {
	for _, args := range [][]string{
		{"desktop"},
		{"desktop", cliTestSandboxID, "extra"},
		{"desktop", cliTestSandboxID, "--wait", "0"},
		{"desktop", cliTestSandboxID, "--wait", "-5s"},
		{"desktop", cliTestSandboxID, "--local", "7000"},
		{"desktop", cliTestSandboxID, "--forward", "--public"},
		{"desktop", cliTestSandboxID, "--forward", "--local", "0"},
		{"desktop", cliTestSandboxID, "--forward", "--local", "65536"},
		{"desktop", "not-an-id", "--forward"},
		{"browser", cliTestSandboxID, "--local", "7000"},
		{"browser", cliTestSandboxID, "--forward", "--public"},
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
