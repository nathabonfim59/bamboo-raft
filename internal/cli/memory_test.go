package cli

// `bbraft stop --memory` and `bbraft resume --from-disk` (Phase 5 B7) against
// fake servers. Helpers carry the memCLI prefix.

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// memCLILog records the requests a fake server saw, in order.
type memCLILog struct {
	mu    sync.Mutex
	lines []string
}

func (l *memCLILog) add(r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, r.Method+" "+r.URL.Path)
}

func (l *memCLILog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

func memCLIView(mem *api.MemorySnapshot, refused *api.MemoryRefusal) api.SandboxMemoryResponse {
	return api.SandboxMemoryResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSandboxMemory},
		SandboxID:   cliTestSandboxID, Memory: mem, Refused: refused, SuspendedCommands: []api.SuspendedCommand{},
	}
}

func memCLIKept() api.SandboxMemoryResponse {
	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	return memCLIView(&api.MemorySnapshot{
		MemoryID: "mem_1", State: "kept", SizeBytes: new(int64(256 << 20)),
		CreatedAt: at, KeptAt: &at, ExpiresAt: at.Add(72 * time.Hour),
	}, nil)
}

// memCLIStopServer serves a suspend whose stop is pending once, then
// completed, and the given memory view.
func memCLIStopServer(t *testing.T, log *memCLILog, view api.SandboxMemoryResponse) http.HandlerFunc {
	var polls int
	var mu sync.Mutex
	return func(w http.ResponseWriter, r *http.Request) {
		log.add(r)
		base := "/api/bbraft/sandboxes/" + cliTestSandboxID
		switch {
		case r.Method == http.MethodPost && r.URL.Path == base+"/suspend":
			cliTestWriteJSON(t, w, http.StatusAccepted,
				lifecycleTestStopAction(api.TypeSandboxStopping, "archiving", api.StateArchiving, lifecycleTestStop(api.StopPending), false))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/stops/"+lifecycleTestStopID):
			mu.Lock()
			polls++
			status := api.StopPending
			if polls > 1 {
				status = api.StopCompleted
			}
			mu.Unlock()
			cliTestWriteJSON(t, w, http.StatusOK, api.NewStopOperationResponse(cliTestSandboxID, lifecycleTestStop(status)))
		case r.Method == http.MethodGet && r.URL.Path == base+"/memory":
			cliTestWriteJSON(t, w, http.StatusOK, view)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}
}

// memCLIWithSuspended is the kept view with n open commands.
func memCLIWithSuspended(n int) api.SandboxMemoryResponse {
	v := memCLIKept()
	for i := range n {
		v.SuspendedCommands = append(v.SuspendedCommands, api.SuspendedCommand{
			CommandID: fmt.Sprintf("cmd_%d", i), Command: "sleep 3600",
			StartedAt: time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC),
		})
	}
	return v
}

func memCLITTY(opts *Options) { opts.IsTTY = func(io.Writer) bool { return true } }

// TestMemCLIStopMemory: the suspend route, the wait for the stop, then one
// line: kept with size and expiry, or not kept with the reason.
func TestMemCLIStopMemory(t *testing.T) {
	for _, tc := range []struct {
		name string
		view api.SandboxMemoryResponse
		want string
	}{
		{"kept", memCLIKept(), "memory kept: 256 MiB, expires 2026-12-19T10:00:00Z"},
		{"kept with a suspended command", memCLIWithSuspended(1), "memory kept: 256 MiB, expires 2026-12-19T10:00:00Z (1 command suspended)"},
		{"kept with suspended commands", memCLIWithSuspended(3), "memory kept: 256 MiB, expires 2026-12-19T10:00:00Z (3 commands suspended)"},
		{"refused", memCLIView(nil, &api.MemoryRefusal{Reason: "unsupported", During: "suspend"}), "memory not kept: unsupported (during suspend)"},
		{"no reason", memCLIView(nil, nil), "memory not kept: no reason recorded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &memCLILog{}
			env := cliTestNew(t, memCLIStopServer(t, log, tc.view), memCLITTY)
			if status := env.run(t, "stop", cliTestSandboxID, "--memory"); status != 0 {
				t.Fatalf("exit %d, stderr %q", status, env.stderr)
			}
			lines := strings.Split(strings.TrimSpace(env.stdout.String()), "\n")
			if got := lines[len(lines)-1]; got != tc.want {
				t.Errorf("last line %q, want %q", got, tc.want)
			}
			got := log.all()
			if len(got) < 4 || !strings.HasSuffix(got[0], "/suspend") || !strings.HasSuffix(got[len(got)-1], "/memory") {
				t.Errorf("requests %v: want suspend first, the stop polled to completion, memory last", got)
			}
			for _, line := range got {
				if strings.Contains(line, "/api/v1/") && !strings.Contains(line, "/stops/") {
					t.Errorf("a v1 stop was sent: %s", line)
				}
			}
		})
	}
	t.Run("json", func(t *testing.T) {
		env := cliTestNew(t, memCLIStopServer(t, &memCLILog{}, memCLIKept()), nil)
		if status := env.run(t, "stop", cliTestSandboxID, "--memory"); status != 0 {
			t.Fatalf("exit %d, stderr %q", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 2 || lines[1]["type"] != api.TypeSandboxMemory {
			t.Errorf("lines %v, want the stop then the memory view", lines)
		}
	})
}

// TestMemCLIStopMemoryForce: --force goes into the suspend body.
func TestMemCLIStopMemoryForce(t *testing.T) {
	var sent map[string]any
	inner := memCLIStopServer(t, &memCLILog{}, memCLIKept())
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			sent = lifecycleTestDecodeBody(t, r)
		}
		inner(w, r)
	}, memCLITTY)
	if status := env.run(t, "stop", cliTestSandboxID, "--memory", "--force"); status != 0 {
		t.Fatalf("exit %d, stderr %q", status, env.stderr)
	}
	if len(sent) != 1 || sent["force"] != true {
		t.Errorf("suspend body %v, want force=true", sent)
	}
}

// TestMemCLIStopMemoryRefused: a 409 prints its message, exits 1 and waits for
// nothing; --memory with --status is a usage error and sends nothing.
func TestMemCLIStopMemoryRefused(t *testing.T) {
	for _, code := range []string{"memory_snapshots_disabled", "memory_not_allowed"} {
		t.Run(code, func(t *testing.T) {
			log := &memCLILog{}
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				log.add(r)
				cliTestWriteJSON(t, w, http.StatusConflict, cliTestErrorEnvelope(409, code, "turn memory snapshots on, or stop without --memory"))
			}, nil)
			if status := env.run(t, "stop", cliTestSandboxID, "--memory"); status != 1 {
				t.Fatalf("exit %d, want 1", status)
			}
			if out := env.stdout.String() + env.stderr.String(); !strings.Contains(out, "stop without --memory") || !strings.Contains(out, code) {
				t.Errorf("output %q lacks the message or the code", out)
			}
			if n := len(log.all()); n != 1 {
				t.Errorf("requests %v, want only the suspend", log.all())
			}
		})
	}
	t.Run("status", func(t *testing.T) {
		env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected HTTP request") }, nil)
		if status := env.run(t, "stop", cliTestSandboxID, "--memory", "--status", lifecycleTestStopID); status != 2 {
			t.Fatalf("exit %d, want 2", status)
		}
	})
}

// memCLIResumeServer is the server of resume --from-disk over a real mux: it
// has the v1 resume and, when withMemory, the memory route; every other path
// is the mux's own plain 404, as an old server answers.
func memCLIResumeServer(t *testing.T, log *memCLILog, withMemory bool, erase func(w http.ResponseWriter)) http.HandlerFunc {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathSandboxResume, func(w http.ResponseWriter, r *http.Request) {
		log.add(r)
		cliTestWriteJSON(t, w, http.StatusAccepted, resumeTestAccepted(api.StateProvisioning))
	})
	if withMemory {
		mux.HandleFunc("DELETE "+api.PathSandboxMemory, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			erase(w)
		})
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if !withMemory && r.Method == http.MethodDelete {
			log.add(r) // an old server still sees the DELETE
		}
		mux.ServeHTTP(w, r)
	}
}

// TestMemCLIResumeFromDisk: the DELETE goes first, then the resume; an old
// server's plain 404 is told and the resume still happens; the sandbox's own
// 404 is an error and nothing is resumed.
func TestMemCLIResumeFromDisk(t *testing.T) {
	t.Run("erase then resume", func(t *testing.T) {
		log := &memCLILog{}
		env := cliTestNew(t, memCLIResumeServer(t, log, true, func(w http.ResponseWriter) {
			cliTestWriteJSON(t, w, http.StatusOK, memCLIView(nil, &api.MemoryRefusal{Reason: "erased", During: "erase"}))
		}), memCLITTY)
		if status := env.run(t, "resume", cliTestSandboxID, "--from-disk", "--no-wait"); status != 0 {
			t.Fatalf("exit %d, stderr %q", status, env.stderr)
		}
		want := []string{"DELETE /api/bbraft/sandboxes/" + cliTestSandboxID + "/memory", "POST /api/v1/sandboxes/" + cliTestSandboxID + "/resume"}
		if got := log.all(); strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("requests %v, want %v", got, want)
		}
	})
	t.Run("old server", func(t *testing.T) {
		log := &memCLILog{}
		env := cliTestNew(t, memCLIResumeServer(t, log, false, nil), memCLITTY)
		if status := env.run(t, "resume", cliTestSandboxID, "--from-disk", "--no-wait"); status != 0 {
			t.Fatalf("exit %d, stderr %q", status, env.stderr)
		}
		if !strings.Contains(env.stdout.String(), "this server keeps no memory snapshots; resuming from disk") {
			t.Errorf("stdout %q lacks the notice", env.stdout)
		}
		got := log.all()
		if len(got) != 2 || !strings.HasPrefix(got[0], "DELETE ") || !strings.HasPrefix(got[1], "POST ") {
			t.Errorf("requests %v, want the DELETE then the resume", got)
		}
	})
	t.Run("sandbox not found", func(t *testing.T) {
		log := &memCLILog{}
		env := cliTestNew(t, memCLIResumeServer(t, log, true, func(w http.ResponseWriter) {
			cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(404, "not_found", "not found"))
		}), memCLITTY)
		if status := env.run(t, "resume", cliTestSandboxID, "--from-disk", "--no-wait"); status != 1 {
			t.Fatalf("exit %d, want 1", status)
		}
		if got := log.all(); len(got) != 1 || !strings.HasPrefix(got[0], "DELETE ") {
			t.Errorf("requests %v, want only the DELETE", got)
		}
		if strings.Contains(env.stdout.String(), "keeps no memory snapshots") {
			t.Error("a sandbox 404 was taken for an old server")
		}
	})
	t.Run("without the flag", func(t *testing.T) {
		log := &memCLILog{}
		env := cliTestNew(t, memCLIResumeServer(t, log, true, nil), memCLITTY)
		if status := env.run(t, "resume", cliTestSandboxID, "--no-wait"); status != 0 {
			t.Fatalf("exit %d, stderr %q", status, env.stderr)
		}
		if got := log.all(); len(got) != 1 || !strings.HasPrefix(got[0], "POST ") {
			t.Errorf("requests %v, want only the resume", got)
		}
	})
}

func TestMemCLIHumanSize(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1 KiB", 1536: "1.5 KiB", 256 << 20: "256 MiB", 3 << 30: "3 GiB", 5 << 40: "5 TiB"} {
		if got := memoryHumanSize(n); got != want {
			t.Errorf("memoryHumanSize(%d) = %q, want %q", n, got, want)
		}
	}
}
