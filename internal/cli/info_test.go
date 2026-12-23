package cli

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

func TestInfoDecodesPinnedDTO(t *testing.T) {
	ip := "203.0.113.10"
	ttl := 3600
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/sandboxes/"+cliTestSandboxID {
			t.Errorf("path = %q", r.URL.Path)
		}
		sandbox := cliTestSandbox(cliTestSandboxID, api.StateIdle)
		sandbox.Name = "one"
		sandbox.Type = "small"
		sandbox.IP = &ip
		sandbox.TTLSeconds = &ttl
		cliTestWriteJSON(t, w, http.StatusOK, api.NewSandboxInfoResponse(sandbox))
	}, nil)
	if status := env.run(t, "info", cliTestSandboxID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if lines[0]["type"] != api.TypeSandboxInfo {
		t.Fatalf("type = %v, want %s", lines[0]["type"], api.TypeSandboxInfo)
	}
	sandbox := lines[0]["sandbox"].(map[string]any)
	if sandbox["id"] != cliTestSandboxID || sandbox["ip"] != ip || sandbox["ttlSeconds"] != float64(ttl) {
		t.Fatalf("sandbox = %v", sandbox)
	}
}

func TestInfoHumanOutput(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		sandbox := cliTestSandbox(cliTestSandboxID, api.StateIdle)
		sandbox.Name = "one"
		cliTestWriteJSON(t, w, http.StatusOK, api.NewSandboxInfoResponse(sandbox))
	}, func(opts *Options) {
		opts.IsTTY = func(io.Writer) bool { return true }
	})
	if status := env.run(t, "info", cliTestSandboxID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if !strings.Contains(env.stdout.String(), "state:        idle") {
		t.Fatalf("stdout = %q, want the human state line", env.stdout)
	}
}

func TestInfoHumanHydration(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*api.Sandbox)
		want    string
		notWant string
	}{
		{
			name:   "hydrated",
			mutate: func(sandbox *api.Sandbox) { sandbox.Hydrated = true },
			want:   "hydrated:     yes",
		},
		{
			name: "hydrating",
			mutate: func(sandbox *api.Sandbox) {
				sandbox.Hydration = &api.Hydration{
					Phase: api.HydrationPhaseHydrating, EntriesDone: 412, EntriesTotal: 1024, Percent: 40,
				}
			},
			want: "hydrated:     no (412/1024 chunks, 40%)",
		},
		{
			name:   "pending without progress",
			mutate: func(*api.Sandbox) {},
			want:   "hydrated:     no",
			// No stale progress may leak in when the API sent null.
			notWant: "chunks",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				sandbox := cliTestSandbox(cliTestSandboxID, api.StateIdle)
				sandbox.Name = "one"
				test.mutate(&sandbox)
				cliTestWriteJSON(t, w, http.StatusOK, api.NewSandboxInfoResponse(sandbox))
			}, func(opts *Options) {
				opts.IsTTY = func(io.Writer) bool { return true }
			})
			if status := env.run(t, "info", cliTestSandboxID); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			stdout := env.stdout.String()
			if !strings.Contains(stdout, test.want) {
				t.Errorf("stdout = %q, want %q", stdout, test.want)
			}
			if test.notWant != "" && strings.Contains(stdout, test.notWant) {
				t.Errorf("stdout = %q, must not contain %q", stdout, test.notWant)
			}
		})
	}
}

// TestInfoShowsEnvironmentAndMonitoring proves the environment, its version and
// the monitoring setting are in the human block when the API sends them, and
// left out when it does not.
func TestInfoShowsEnvironmentAndMonitoring(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*api.Sandbox)
		want    []string
		notWant []string
	}{
		{
			name: "both",
			mutate: func(s *api.Sandbox) {
				s.Environment, s.EnvironmentVersion, s.Monitoring = new("staging"), new(4), new(false)
			},
			want: []string{"environment:  staging (version 4)", "monitoring:   off"},
		},
		{
			name:   "monitoring on, no environment",
			mutate: func(s *api.Sandbox) { s.Monitoring = new(true) },
			want:   []string{"monitoring:   on"}, notWant: []string{"environment:"},
		},
		{name: "neither", mutate: func(*api.Sandbox) {}, notWant: []string{"environment:", "monitoring:"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				sandbox := cliTestSandbox(cliTestSandboxID, api.StateIdle)
				test.mutate(&sandbox)
				cliTestWriteJSON(t, w, http.StatusOK, api.NewSandboxInfoResponse(sandbox))
			}, func(opts *Options) { opts.IsTTY = func(io.Writer) bool { return true } })
			if status := env.run(t, "info", cliTestSandboxID); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			for _, want := range test.want {
				if !strings.Contains(env.stdout.String(), want) {
					t.Errorf("stdout = %q, want %q", env.stdout, want)
				}
			}
			for _, not := range test.notWant {
				if strings.Contains(env.stdout.String(), not) {
					t.Errorf("stdout = %q, must not contain %q", env.stdout, not)
				}
			}
		})
	}
}
