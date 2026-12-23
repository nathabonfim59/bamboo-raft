package cli

// stop, resume and delete send their request again, and only that request,
// while the server answers 503 sandbox_busy. The retry unit is shortened so a
// "1 second" hint takes a millisecond.

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// busyTestWrite answers one request with the sandbox_busy envelope.
func busyTestWrite(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	w.Header().Set("Retry-After", "1")
	cliTestWriteJSON(t, w, http.StatusServiceUnavailable, cliTestErrorEnvelopeWithDetails(
		http.StatusServiceUnavailable, "sandbox_busy",
		"other work on the sandbox is still running; try again",
		map[string]any{"retryable": true, "retryAfterSeconds": 1}))
}

// busyTestOptions shortens the retry unit and the polls.
func busyTestOptions(unit, wait time.Duration) func(*Options) {
	return func(opts *Options) {
		opts.BusyRetryUnit = unit
		opts.PollInterval = time.Millisecond
		opts.WaitTimeout = wait
	}
}

// busyTestCommand is one command under test: its arguments, the method and
// path of the request that can be busy, and its success answer.
type busyTestCommand struct {
	name    string
	args    []string
	method  string
	path    string
	success func(t *testing.T, w http.ResponseWriter)
}

func busyTestCommands() []busyTestCommand {
	return []busyTestCommand{
		{
			name: "stop", args: []string{"stop", cliTestSandboxID},
			method: http.MethodPost, path: "/api/v1/sandboxes/" + cliTestSandboxID + "/stop",
			success: func(t *testing.T, w http.ResponseWriter) {
				cliTestWriteJSON(t, w, http.StatusAccepted, lifecycleTestStopAction(
					api.TypeSandboxStopping, "archiving", api.StateArchiving, lifecycleTestStop(api.StopPending), false))
			},
		},
		{
			name: "resume no-wait", args: []string{"resume", cliTestSandboxID, "--no-wait"},
			method: http.MethodPost, path: "/api/v1/sandboxes/" + cliTestSandboxID + "/resume",
			success: func(t *testing.T, w http.ResponseWriter) {
				cliTestWriteJSON(t, w, http.StatusAccepted, resumeTestAccepted(api.StateProvisioning))
			},
		},
		{
			name: "delete", args: []string{"delete", cliTestSandboxID, "--yes"},
			method: http.MethodDelete, path: "/api/v1/sandboxes/" + cliTestSandboxID,
			success: func(t *testing.T, w http.ResponseWriter) {
				cliTestWriteJSON(t, w, http.StatusAccepted, api.NewSandboxDeletingResponse(
					cliTestDeletion(cliTestOperationID, cliTestSandboxID, api.DeletionPending)))
			},
		},
	}
}

// busyTestEnv serves tc: the first busy requests are answered sandbox_busy,
// then the success answer. calls counts the requests that reached the path.
func busyTestEnv(t *testing.T, tc busyTestCommand, busy int, calls *atomic.Int64, mutate func(*Options)) *cliTestEnv {
	t.Helper()
	return cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != tc.method || r.URL.Path != tc.path {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			return
		}
		if int(calls.Add(1)) <= busy {
			busyTestWrite(t, w)
			return
		}
		tc.success(t, w)
	}, mutate)
}

// TestBusyThenAccepted: busy twice, accepted at the third try; the output is
// exactly that of a request that was accepted at once.
func TestBusyThenAccepted(t *testing.T) {
	for _, tc := range busyTestCommands() {
		t.Run(tc.name, func(t *testing.T) {
			var cleanCalls atomic.Int64
			clean := busyTestEnv(t, tc, 0, &cleanCalls, busyTestOptions(time.Millisecond, 5*time.Second))
			if status := clean.run(t, tc.args...); status != 0 {
				t.Fatalf("clean run: status %d, stderr %q", status, clean.stderr)
			}

			var calls atomic.Int64
			env := busyTestEnv(t, tc, 2, &calls, busyTestOptions(time.Millisecond, 5*time.Second))
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("status %d, stderr %q", status, env.stderr)
			}
			if calls.Load() != 3 {
				t.Fatalf("requests = %d, want 3", calls.Load())
			}
			if env.stdout.String() != clean.stdout.String() || env.stderr.String() != clean.stderr.String() {
				t.Fatalf("output differs from a request accepted at once:\nstdout %q vs %q\nstderr %q vs %q",
					env.stdout, clean.stdout, env.stderr, clean.stderr)
			}
		})
	}
}

// TestBusyUntilTheLimit: busy for as long as the wait limit lasts, the command
// fails with the last sandbox_busy answer and not with a timeout.
func TestBusyUntilTheLimit(t *testing.T) {
	for _, tc := range busyTestCommands() {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			env := busyTestEnv(t, tc, 1<<30, &calls, busyTestOptions(time.Millisecond, 150*time.Millisecond))
			start := time.Now()
			if status := env.run(t, tc.args...); status != 1 {
				t.Fatalf("status = %d, want 1", status)
			}
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("took %v with a 150ms limit", took)
			}
			output := env.stdout.String() + env.stderr.String()
			if !strings.Contains(output, "sandbox_busy") || strings.Contains(output, "timeout") || strings.Contains(output, "timed out") {
				t.Fatalf("output = %q, want the sandbox_busy error and no timeout", output)
			}
			if calls.Load() < 2 {
				t.Fatalf("requests = %d, want it repeated", calls.Load())
			}
		})
	}
}

// TestBusyNeverRepeatsOtherAnswers: no_ready_machine (also a 503), a plain
// 500 and a 409 are sent once and reported.
func TestBusyNeverRepeatsOtherAnswers(t *testing.T) {
	answers := []struct {
		name    string
		status  int
		code    string
		details map[string]any
	}{
		{"no_ready_machine", http.StatusServiceUnavailable, "no_ready_machine", map[string]any{"retryable": true, "retryAfterSeconds": 1}},
		{"http_500", http.StatusInternalServerError, "http_500", nil},
		{"conflict", http.StatusConflict, "sandbox_stopping", map[string]any{"retryable": true}},
		{"other 503", http.StatusServiceUnavailable, "out_of_capacity", map[string]any{"retryable": true, "retryAfterSeconds": 1}},
	}
	for _, tc := range busyTestCommands() {
		for _, answer := range answers {
			t.Run(tc.name+" "+answer.name, func(t *testing.T) {
				var calls atomic.Int64
				env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
					calls.Add(1)
					cliTestWriteJSON(t, w, answer.status, cliTestErrorEnvelopeWithDetails(answer.status, answer.code, "refused", answer.details))
				}, busyTestOptions(time.Millisecond, 5*time.Second))
				if status := env.run(t, tc.args...); status != 1 {
					t.Fatalf("status = %d, want 1", status)
				}
				if calls.Load() != 1 {
					t.Fatalf("requests = %d, want exactly 1", calls.Load())
				}
			})
		}
	}
}

// TestBusyCancelDuringTheWait: an interrupted context ends the wait at once,
// with the interruption and not with the busy answer.
func TestBusyCancelDuringTheWait(t *testing.T) {
	for _, tc := range busyTestCommands() {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				busyTestWrite(t, w)
				// The command is now in its wait: a retry unit of an hour makes
				// the wait last until the cancel.
				go func() {
					time.Sleep(20 * time.Millisecond)
					cancel()
				}()
			}, busyTestOptions(time.Hour, time.Hour))
			done := make(chan int, 1)
			go func() { done <- env.runContext(ctx, tc.args...) }()
			select {
			case status := <-done:
				if status == 0 {
					t.Fatal("a cancelled command succeeded")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the command did not stop after the cancel")
			}
			if calls.Load() != 1 {
				t.Fatalf("requests = %d, want 1", calls.Load())
			}
			if strings.Contains(env.stdout.String()+env.stderr.String(), "sandbox_busy") {
				t.Fatalf("output = %q%q, want the interruption, not the busy answer", env.stdout, env.stderr)
			}
		})
	}
}

// TestBusyResumeSharesOneWaitContext: the repeated request, the polls and the
// probe of one resume all run inside the one wait context that began before the
// first request, so a whole resume stays inside WaitTimeout.
func TestBusyResumeSharesOneWaitContext(t *testing.T) {
	recorder := &resumeTestDeadlineRecorder{}
	var posts atomic.Int64
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/resume"):
			if posts.Add(1) == 1 {
				busyTestWrite(t, w)
				return
			}
			cliTestWriteJSON(t, w, http.StatusAccepted, resumeTestAccepted(api.StateProvisioning))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sandboxes/"+cliTestSandboxID:
			cliTestWriteJSON(t, w, http.StatusOK,
				api.NewSandboxInfoResponse(lifecycleTestSandbox(cliTestSandboxID, api.StateReady)))
		case strings.HasSuffix(r.URL.Path, "/commands"):
			cliTestWriteJSON(t, w, http.StatusOK, resumeTestCommand())
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	}, func(opts *Options) {
		busyTestOptions(time.Millisecond, 5*time.Second)(opts)
		recorder.base = opts.HTTPClient.Transport
		clone := *opts.HTTPClient
		clone.Transport = recorder
		opts.HTTPClient = &clone
	})
	if status := env.run(t, "resume", cliTestSandboxID); status != 0 {
		t.Fatalf("status %d, stderr %q", status, env.stderr)
	}
	if posts.Load() != 2 {
		t.Fatalf("resume requests = %d, want 2", posts.Load())
	}
	post, okPost := recorder.deadline("/api/v1/sandboxes/" + cliTestSandboxID + "/resume")
	poll, okPoll := recorder.deadline("/api/v1/sandboxes/" + cliTestSandboxID)
	if !okPost || !okPoll {
		t.Fatalf("deadlines recorded: resume %v, poll %v", okPost, okPoll)
	}
	if !post.Equal(poll) {
		t.Fatalf("the resume request and the poll have different deadlines: %v vs %v", post, poll)
	}
}

// TestBusyResumeWholeCommandInsideWaitTimeout: busy until the limit on a
// waiting resume ends at the limit, not later.
func TestBusyResumeWholeCommandInsideWaitTimeout(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		busyTestWrite(t, w)
	}, busyTestOptions(time.Millisecond, 200*time.Millisecond))
	start := time.Now()
	if status := env.run(t, "resume", cliTestSandboxID); status != 1 {
		t.Fatalf("status = %d, want 1", status)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("a resume with a 200ms limit took %v", took)
	}
	if !strings.Contains(env.stdout.String()+env.stderr.String(), "sandbox_busy") {
		t.Fatalf("output = %q%q, want sandbox_busy", env.stdout, env.stderr)
	}
}

// TestBusyRunCleanupDelete: the delete that cleans up a run is repeated while
// the sandbox is busy, inside the cleanup limit, and a sandbox that stays busy
// is reported as busy, not as a cleanup timeout.
func TestBusyRunCleanupDelete(t *testing.T) {
	t.Run("busy then deleted", func(t *testing.T) {
		var deletes atomic.Int64
		env := cliTestNew(t, delCLINoSteps(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodDelete:
				if deletes.Add(1) == 1 {
					busyTestWrite(t, w)
					return
				}
				cliTestWriteJSON(t, w, http.StatusAccepted, api.NewSandboxDeletingResponse(
					cliTestDeletion(cliTestOperationID, cliTestSandboxID, api.DeletionPending)))
			case http.MethodGet:
				cliTestWriteJSON(t, w, http.StatusOK, api.NewDeletionOperationResponse(
					cliTestDeletion(cliTestOperationID, cliTestSandboxID, api.DeletionCompleted)))
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			}
		}), busyTestOptions(time.Millisecond, 5*time.Second))
		client, err := NewClient(env.server.URL, "test-key", env.server.Client())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeoutCause(t.Context(), 5*time.Second, errRunCleanupTimeout)
		defer cancel()
		deleted, err := env.app.runDeleteSandbox(ctx, client, cliTestSandboxID)
		if err != nil || !deleted {
			t.Fatalf("cleanup: deleted=%v err=%v", deleted, err)
		}
		if deletes.Load() != 2 {
			t.Fatalf("delete requests = %d, want 2", deletes.Load())
		}
	})

	t.Run("busy until the cleanup limit", func(t *testing.T) {
		env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
			busyTestWrite(t, w)
		}, busyTestOptions(time.Millisecond, 5*time.Second))
		client, err := NewClient(env.server.URL, "test-key", env.server.Client())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeoutCause(t.Context(), 100*time.Millisecond, errRunCleanupTimeout)
		defer cancel()
		deleted, err := env.app.runDeleteSandbox(ctx, client, cliTestSandboxID)
		if deleted {
			t.Fatal("a busy sandbox was reported deleted")
		}
		if _, busy := sandboxBusyError(err); !busy {
			t.Fatalf("cleanup error = %v, want the sandbox_busy answer", err)
		}
	})
}
