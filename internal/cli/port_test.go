package cli

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// portTestResponse is the pinned port.published answer of `bbraft port open`.
var portTestResponse = api.RawPortResponse{
	SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortPublished},
	SandboxID:   cliTestSandboxID,
	Port: api.RawPort{
		Port: 8080, Protocol: "tcp",
		Host: new("203.0.113.10"), HostPort: new(41000),
		Published: true,
	},
}

func TestPortOpen(t *testing.T) {
	t.Run("human prints the published address", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/api/bbraft/sandboxes/"+cliTestSandboxID+"/ports" {
				t.Errorf("request = %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			body := cliTestRequestBody(t, r)
			if body["port"] != float64(8080) || body["protocol"] != "tcp" {
				t.Errorf("body = %v", body)
			}
			cliTestWriteJSON(t, w, http.StatusOK, portTestResponse)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "port", "open", cliTestSandboxID, "8080"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := strings.TrimSpace(env.stdout.String()); got != "tcp 8080 -> 203.0.113.10:41000" {
			t.Fatalf("stdout = %q", got)
		}
	})

	t.Run("--udp sends protocol udp", func(t *testing.T) {
		response := portTestResponse
		response.Port.Protocol = "udp"
		response.Port.Port = 53
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			body := cliTestRequestBody(t, r)
			if body["protocol"] != "udp" {
				t.Errorf("body = %v", body)
			}
			cliTestWriteJSON(t, w, http.StatusOK, response)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "port", "open", cliTestSandboxID, "53", "--udp"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := strings.TrimSpace(env.stdout.String()); got != "udp 53 -> 203.0.113.10:41000" {
			t.Fatalf("stdout = %q", got)
		}
	})

	t.Run("unpublished port says so", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, api.RawPortResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortPublished},
				SandboxID:   cliTestSandboxID,
				Port:        api.RawPort{Port: 8080, Protocol: "tcp", Published: false},
			})
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "port", "open", cliTestSandboxID, "8080"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := strings.TrimSpace(env.stdout.String()); got != "tcp 8080 (not published: sandbox not running)" {
			t.Fatalf("stdout = %q", got)
		}
	})

	t.Run("json prints the response object", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, portTestResponse)
		}, nil)
		if status := env.run(t, "port", "open", cliTestSandboxID, "8080", "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypePortPublished {
			t.Fatalf("lines = %v", lines)
		}
	})

	t.Run("409 raw_ports_unavailable is one clear error line", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusConflict, cliTestErrorEnvelope(
				http.StatusConflict, "raw_ports_unavailable",
				"the machine running this sandbox cannot publish raw ports"))
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "port", "open", cliTestSandboxID, "8080"); status != 1 {
			t.Fatalf("exit status = %d, want 1", status)
		}
		if env.stdout.Len() != 0 {
			t.Fatalf("stdout = %q, want empty", env.stdout)
		}
		stderr := strings.TrimRight(env.stderr.String(), "\n")
		if strings.Contains(stderr, "\n") || !strings.Contains(stderr, "raw_ports_unavailable") {
			t.Fatalf("stderr = %q", stderr)
		}
	})
}

func TestPortList(t *testing.T) {
	response := api.RawPortListResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortsList},
		SandboxID:   cliTestSandboxID,
		Ports: []api.RawPort{
			{Port: 5432, Protocol: "tcp", Host: new("203.0.113.10"), HostPort: new(40000), Published: true},
			{Port: 53, Protocol: "udp", Host: new("203.0.113.10"), HostPort: new(40001), Published: true},
			{Port: 9, Protocol: "tcp", Published: false},
		},
	}

	t.Run("human table sorted by port", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/api/bbraft/sandboxes/"+cliTestSandboxID+"/ports" {
				t.Errorf("request = %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			cliTestWriteJSON(t, w, http.StatusOK, response)
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "port", "list", cliTestSandboxID); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := strings.Split(strings.TrimRight(env.stdout.String(), "\n"), "\n")
		if len(lines) != 4 || !strings.HasPrefix(lines[0], "PROTO") {
			t.Fatalf("stdout = %q", env.stdout)
		}
		if !strings.HasPrefix(lines[1], "tcp") || !strings.Contains(lines[1], "9") ||
			!strings.HasSuffix(lines[1], "-") {
			t.Fatalf("unpublished row = %q", lines[1])
		}
		if !strings.HasPrefix(lines[2], "udp") || !strings.Contains(lines[2], "203.0.113.10:40001") {
			t.Fatalf("udp row = %q", lines[2])
		}
		if !strings.HasPrefix(lines[3], "tcp") || !strings.Contains(lines[3], "203.0.113.10:40000") {
			t.Fatalf("tcp row = %q", lines[3])
		}
	})

	t.Run("json prints the response object", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, response)
		}, nil)
		if status := env.run(t, "port", "list", cliTestSandboxID, "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypePortsList {
			t.Fatalf("lines = %v", lines)
		}
		if ports, ok := lines[0]["ports"].([]any); !ok || len(ports) != 3 {
			t.Fatalf("ports = %v", lines[0]["ports"])
		}
	})
}

func TestPortClose(t *testing.T) {
	t.Run("human prints closed", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodDelete ||
				r.URL.Path != "/api/bbraft/sandboxes/"+cliTestSandboxID+"/ports/tcp/8080" {
				t.Errorf("request = %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			cliTestWriteJSON(t, w, http.StatusOK, api.RawPortClosedResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortClosed},
				SandboxID:   cliTestSandboxID,
				Port:        8080, Protocol: "tcp",
			})
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "port", "close", cliTestSandboxID, "8080"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := strings.TrimSpace(env.stdout.String()); got != "closed tcp 8080" {
			t.Fatalf("stdout = %q", got)
		}
	})

	t.Run("--udp closes the udp port", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/bbraft/sandboxes/"+cliTestSandboxID+"/ports/udp/53" {
				t.Errorf("request path = %s", r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			cliTestWriteJSON(t, w, http.StatusOK, api.RawPortClosedResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortClosed},
				SandboxID:   cliTestSandboxID,
				Port:        53, Protocol: "udp",
			})
		}, func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "port", "close", cliTestSandboxID, "53", "--udp"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if got := strings.TrimSpace(env.stdout.String()); got != "closed udp 53" {
			t.Fatalf("stdout = %q", got)
		}
	})

	t.Run("json prints the response object", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			cliTestWriteJSON(t, w, http.StatusOK, api.RawPortClosedResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypePortClosed},
				SandboxID:   cliTestSandboxID,
				Port:        8080, Protocol: "tcp",
			})
		}, nil)
		if status := env.run(t, "port", "close", cliTestSandboxID, "8080", "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypePortClosed {
			t.Fatalf("lines = %v", lines)
		}
	})
}

func TestPortUsageErrorsMakeNoRequest(t *testing.T) {
	for _, args := range [][]string{
		{"port"},
		{"port", "open"},
		{"port", "open", cliTestSandboxID},
		{"port", "open", cliTestSandboxID, "0"},
		{"port", "open", cliTestSandboxID, "abc"},
		{"port", "list"},
		{"port", "close", cliTestSandboxID},
		{"port", "close", cliTestSandboxID, "70000"},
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
