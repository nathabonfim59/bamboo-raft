package cli

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// hostTestURL is a hosted-port URL whose token member is pinned in tests.
const hostTestURL = "https://brisk-amber-otter-3000.on.example.com/?_token=tok_secret"

// hostTestResponse is the pinned port.hosted answer of `bbraft host`.
var hostTestResponse = api.HostPortResponse{
	SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortHosted},
	Success:     true,
	Port:        3000,
	URL:         hostTestURL,
	IsProtected: true,
	Access:      "private",
	Localhost:   false,
}

// cliTestRequestBody decodes a JSON request body inside a handler.
func cliTestRequestBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.UnmarshalRead(r.Body, &body); err != nil {
		t.Errorf("decode request body: %v", err)
		return nil
	}
	return body
}

func TestHostPostsPortAndPrintsURL(t *testing.T) {
	t.Run("human prints only the URL", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/api/v1/sandboxes/"+cliTestSandboxID+"/host" {
				t.Errorf("request = %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			body := cliTestRequestBody(t, r)
			if body["port"] != float64(3000) || body["public"] != false || body["localhost"] != false {
				t.Errorf("body = %v", body)
			}
			if _, ok := body["title"]; ok {
				t.Errorf("body carried an unset title: %v", body)
			}
			cliTestWriteJSON(t, w, http.StatusOK, hostTestResponse)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", cliTestSandboxID, "3000"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := env.stdout.String(); got != hostTestURL+"\n" {
			t.Fatalf("stdout = %q, want exactly the URL", got)
		}
	})

	t.Run("flags reach the request body", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			body := cliTestRequestBody(t, r)
			if body["public"] != true || body["localhost"] != true || body["title"] != "web" {
				t.Errorf("body = %v", body)
			}
			cliTestWriteJSON(t, w, http.StatusOK, hostTestResponse)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", cliTestSandboxID, "3000",
			"--public", "--localhost", "--title", "web"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
	})

	t.Run("--private alone still sends public false", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			body := cliTestRequestBody(t, r)
			if body["public"] != false {
				t.Errorf("body = %v", body)
			}
			cliTestWriteJSON(t, w, http.StatusOK, hostTestResponse)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", cliTestSandboxID, "3000", "--private"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
	})

	t.Run("json prints the response object", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, hostTestResponse)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", cliTestSandboxID, "3000", "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypePortHosted ||
			lines[0]["url"] != hostTestURL || lines[0]["port"] != float64(3000) {
			t.Fatalf("lines = %v", lines)
		}
	})
}

func TestHostUsageErrorsMakeNoRequest(t *testing.T) {
	for _, args := range [][]string{
		{"host"},
		{"host", cliTestSandboxID},
		{"host", cliTestSandboxID, "3000", "extra"},
		{"host", cliTestSandboxID, "0"},
		{"host", cliTestSandboxID, "65536"},
		{"host", cliTestSandboxID, "abc"},
		{"host", cliTestSandboxID, "3000", "--private", "--public"},
		{"host", "list"},
		{"host", "hide", cliTestSandboxID},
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

// TestHostListSubcommandLeavesBareForm proves the list subcommand and the
// bare `host ID PORT` action coexist: list needs its own ID argument, and a
// first argument that is not a subcommand name still reaches the host action.
// A sandbox id can never collide because ids start with bx_.
func TestHostListSubcommandLeavesBareForm(t *testing.T) {
	var hits atomic.Int64
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		cliTestWriteJSON(t, w, http.StatusOK, hostTestResponse)
	}, nil)
	if status := env.run(t, "host", cliTestSandboxID, "3000"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if hits.Load() != 1 {
		t.Fatalf("requests = %d, want 1", hits.Load())
	}
}

func TestHostListTable(t *testing.T) {
	title := "web"
	response := api.HostedPortListResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeHostsList},
		SandboxID:   cliTestSandboxID,
		Hosts: []api.HostedPortEntry{
			{
				Port: 5173, Title: nil, Access: "public", IsProtected: false,
				Localhost: true, URL: "https://brisk-amber-otter-5173.on.example.com/",
				CreatedAt: cliTestTime, UpdatedAt: cliTestTime,
			},
			{
				Port: 3000, Title: &title, Access: "private", IsProtected: true,
				Localhost: false, URL: "https://brisk-amber-otter-3000.on.example.com/",
				CreatedAt: cliTestTime, UpdatedAt: cliTestTime,
			},
		},
	}

	t.Run("human table sorted by port without tokens", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/api/bbraft/sandboxes/"+cliTestSandboxID+"/hosts" {
				t.Errorf("request = %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			cliTestWriteJSON(t, w, http.StatusOK, response)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", "list", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		out := env.stdout.String()
		if strings.Contains(out, "_token") {
			t.Fatalf("stdout leaked a token: %q", out)
		}
		lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
		if lines[0] != "PORT  ACCESS          LOCALHOST  TITLE  URL" &&
			!strings.HasPrefix(lines[0], "PORT") {
			t.Fatalf("header = %q", lines[0])
		}
		if len(lines) != 3 {
			t.Fatalf("lines = %v", lines)
		}
		if !strings.HasPrefix(lines[1], "3000") || !strings.Contains(lines[1], "private (gated)") ||
			!strings.Contains(lines[1], "web") {
			t.Fatalf("first row = %q", lines[1])
		}
		if !strings.HasPrefix(lines[2], "5173") || !strings.Contains(lines[2], "public") ||
			!strings.Contains(lines[2], "yes") {
			t.Fatalf("second row = %q", lines[2])
		}
	})

	t.Run("json prints the response object", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, response)
		}, nil)
		if status := env.run(t, "host", "list", cliTestSandboxID, "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypeHostsList {
			t.Fatalf("lines = %v", lines)
		}
		hosts, ok := lines[0]["hosts"].([]any)
		if !ok || len(hosts) != 2 {
			t.Fatalf("hosts = %v", lines[0]["hosts"])
		}
		if strings.Contains(env.stdout.String(), "_token") {
			t.Fatalf("stdout leaked a token: %q", env.stdout)
		}
	})

	t.Run("empty list prints the header only", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, api.HostedPortListResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypeHostsList},
				SandboxID:   cliTestSandboxID,
				Hosts:       []api.HostedPortEntry{},
			})
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", "list", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := strings.Split(strings.TrimRight(env.stdout.String(), "\n"), "\n")
		if len(lines) != 1 || !strings.HasPrefix(lines[0], "PORT") {
			t.Fatalf("stdout = %q", env.stdout)
		}
	})
}

func TestHostHide(t *testing.T) {
	t.Run("human prints hidden port", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodDelete ||
				r.URL.Path != "/api/bbraft/sandboxes/"+cliTestSandboxID+"/hosts/3000" {
				t.Errorf("request = %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			cliTestWriteJSON(t, w, http.StatusOK, api.HostedPortHiddenResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortHidden},
				SandboxID:   cliTestSandboxID,
				Port:        3000,
				Hidden:      true,
			})
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", "hide", cliTestSandboxID, "3000"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := strings.TrimSpace(env.stdout.String()); got != "hidden 3000" {
			t.Fatalf("stdout = %q, want %q", got, "hidden 3000")
		}
	})

	t.Run("json prints the response object", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, api.HostedPortHiddenResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortHidden},
				SandboxID:   cliTestSandboxID,
				Port:        3000,
				Hidden:      true,
			})
		}, nil)
		if status := env.run(t, "host", "hide", cliTestSandboxID, "3000", "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypePortHidden || lines[0]["port"] != float64(3000) {
			t.Fatalf("lines = %v", lines)
		}
	})

	t.Run("unhosted port is one clear error line", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(
				http.StatusNotFound, "hosted_port_not_found",
				"Port 3000 is not hosted on this sandbox."))
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "host", "hide", cliTestSandboxID, "3000"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		if env.stdout.Len() != 0 {
			t.Fatalf("stdout = %q, want empty", env.stdout)
		}
		stderr := strings.TrimRight(env.stderr.String(), "\n")
		if strings.Contains(stderr, "\n") ||
			!strings.Contains(stderr, "hosted_port_not_found") ||
			!strings.Contains(stderr, "not hosted") {
			t.Fatalf("stderr = %q", stderr)
		}
	})

	t.Run("bad port is a usage error", func(t *testing.T) {
		var hits atomic.Int64
		env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
		if status := env.run(t, "host", "hide", cliTestSandboxID, "nope"); status != 2 {
			t.Fatalf("exit status = %d, want 2", status)
		}
		if hits.Load() != 0 {
			t.Fatalf("server received %d requests, want 0", hits.Load())
		}
	})
}

func TestHostConflictErrorIsOneClearLine(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		cliTestWriteJSON(t, w, http.StatusConflict, cliTestErrorEnvelope(
			http.StatusConflict, "hosting_disabled", "this server cannot host ports"))
	}, func(opts *Options) {
		opts.IsTTY = func(io.Writer) bool { return true }
	})
	if status := env.run(t, "host", cliTestSandboxID, "3000"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	stderr := strings.TrimRight(env.stderr.String(), "\n")
	if strings.Contains(stderr, "\n") || !strings.Contains(stderr, "hosting_disabled") {
		t.Fatalf("stderr = %q", stderr)
	}
}

// TestPhase3CommandsHaveHelp asserts every Phase 3 command and subcommand
// carries a one-line Short, a Long and an Example. Adding a command without
// help fails this table.
func TestPhase3CommandsHaveHelp(t *testing.T) {
	env := cliTestNew(t, func(http.ResponseWriter, *http.Request) {}, nil)
	for _, path := range [][]string{
		{"host"}, {"host", "list"}, {"host", "hide"},
		{"desktop"}, {"browser"},
		{"port"}, {"port", "open"}, {"port", "list"}, {"port", "close"},
		{"events"},
		{"webhook"}, {"webhook", "create"}, {"webhook", "list"},
		{"webhook", "rotate"}, {"webhook", "remove"},
		{"forward"},
		{"limits"},
	} {
		cmd, _, err := env.app.root.Find(path)
		if err != nil {
			t.Fatalf("find %v: %v", path, err)
		}
		if cmd == nil {
			t.Fatalf("%v: no command", path)
		}
		if cmd.Short == "" || strings.Contains(cmd.Short, "\n") {
			t.Fatalf("%v: Short = %q", path, cmd.Short)
		}
		if cmd.Long == "" {
			t.Fatalf("%v: no Long help", path)
		}
		if cmd.Example == "" {
			t.Fatalf("%v: no Example help", path)
		}
	}
}
