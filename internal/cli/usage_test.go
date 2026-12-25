package cli

// `bbraft usage` and the cost in the summary of `bbraft run`. Helpers carry
// the m3CLI prefix.

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

const m3CLIUsagePath = api.PathSandboxes + "/" + cliTestSandboxID + "/usage"

// m3CLIUsage is an answer of the usage route for the fixture sandbox: 3723
// billable seconds of a size at x2, at perDollar seconds a dollar.
func m3CLIUsage(perDollar int64, dollars float64) api.SandboxUsageResponse {
	return api.SandboxUsageResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeSandboxUsage},
		SandboxID:   cliTestSandboxID, SandboxType: "large", BillingMultiplier: 2,
		Since:   time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		Until:   time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC),
		Seconds: 3723, Dollars: dollars, SecondsPerDollar: perDollar,
	}
}

func TestSandboxUsageCommand(t *testing.T) {
	const window = "window:       2026-12-01T00:00:00Z to 2026-12-02T10:30:00Z\n"
	head := "sandbox:      " + cliTestSandboxID + "\ntype:         large (x2)\n" +
		"machine time: 1h 2m 3s (3723 billable seconds)\n"
	running := m3CLIUsage(36000, 0.103417)
	running.Running = true
	for _, tc := range []struct {
		name   string
		answer api.SandboxUsageResponse
		args   []string
		query  string
		want   string
	}{
		{"priced", running, nil, "", head + "cost:         $0.1034\n" + window + "running:      yes\n"},
		{
			"no price", m3CLIUsage(0, 0), nil, "",
			head + "cost:         $0 (this server has no price set)\n" + window + "running:      no\n",
		},
		{
			"a window", m3CLIUsage(36000, 0.103417),
			[]string{"--since", "2026-12-01", "--until", "2026-12-02T12:30:00+02:00"},
			"since=2026-12-01&until=2026-12-02T12%3A30%3A00%2B02%3A00",
			head + "cost:         $0.1034\n" + window + "running:      no\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var query string
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != m3CLIUsagePath {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				query = r.URL.RawQuery
				cliTestWriteJSON(t, w, http.StatusOK, tc.answer)
			}, func(opts *Options) { opts.IsTTY = func(io.Writer) bool { return true } })
			if status := env.run(t, append([]string{"usage", cliTestSandboxID}, tc.args...)...); status != 0 {
				t.Fatalf("status = %d, stderr %q", status, env.stderr)
			}
			if got := env.stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if query != tc.query {
				t.Errorf("query = %q, want %q", query, tc.query)
			}
		})
	}
}

func TestSandboxUsageCommandOutputAndRefusals(t *testing.T) {
	requests := 0
	env := func() *cliTestEnv {
		return cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			requests++
			if r.URL.Path != m3CLIUsagePath {
				cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(http.StatusNotFound, "not_found", "sandbox not found"))
				return
			}
			cliTestWriteJSON(t, w, http.StatusOK, m3CLIUsage(0, 0))
		}, nil)
	}

	e := env()
	if status := e.run(t, "usage", cliTestSandboxID, "--json"); status != 0 {
		t.Fatalf("--json: status = %d, stderr %q", status, e.stderr)
	}
	lines := cliTestJSONLines(t, e.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeSandboxUsage || lines[0]["seconds"] != float64(3723) ||
		lines[0]["dollars"] != float64(0) || lines[0]["secondsPerDollar"] != float64(0) {
		t.Errorf("--json: lines = %v", lines)
	}

	e = env()
	if status := e.run(t, "usage", "bx_99999999"); status != 1 || !strings.Contains(e.stderr.String()+e.stdout.String(), "sandbox not found") {
		t.Errorf("another sandbox: status = %d, stdout %q, stderr %q", status, e.stdout, e.stderr)
	}

	requests = 0
	e = env()
	if status := e.run(t, "usage", ".."); status != 2 || requests != 0 {
		t.Errorf("a bad id: status = %d with %d requests, want 2 with none", status, requests)
	}
}

// TestSandboxUsageOfCurrent: `current` is the shell's current sandbox, as for
// the other commands.
func TestSandboxUsageOfCurrent(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != m3CLIUsagePath {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		cliTestWriteJSON(t, w, http.StatusOK, m3CLIUsage(0, 0))
	}, func(opts *Options) {
		base := opts.Getenv
		opts.Getenv = func(key string) string {
			if key == shellIDEnv {
				return shellTestA
			}
			return base(key)
		}
	})
	env.app.setCurrentSandbox(t.Context(), cliTestSandboxID)
	if status := env.run(t, "usage", "current"); status != 0 {
		t.Fatalf("status = %d, stderr %q", status, env.stderr)
	}
}

// TestRunSummaryCost: the summary says what the server said the sandbox cost,
// read before the delete. Without a price the text line says so, and it does
// not write a cost that could not be read as 0. The JSON line keeps its six
// members, with dollars a number: 0 in both those cases.
func TestRunSummaryCost(t *testing.T) {
	answer := func(u api.SandboxUsageResponse) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { cliTestWriteJSON(t, w, http.StatusOK, u) }
	}
	other := m3CLIUsage(36000, 0.5)
	other.SandboxID = "bx_99999999"
	for _, tc := range []struct {
		name    string
		usage   http.HandlerFunc
		keep    bool
		text    string
		dollars float64
	}{
		{name: "priced", usage: answer(m3CLIUsage(36000, 0.014)), text: "$0.0140", dollars: 0.014},
		{name: "priced and kept", usage: answer(m3CLIUsage(36000, 0.014)), keep: true, text: "$0.0140", dollars: 0.014},
		{name: "no price", usage: answer(m3CLIUsage(0, 0)), text: "$0 (no price set)"},
		{
			name: "a server without the route",
			usage: func(w http.ResponseWriter, _ *http.Request) {
				cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(http.StatusNotFound, "not_found", "no such route"))
			},
			text: "cost unknown",
		},
		{name: "another sandbox's answer", usage: answer(other), text: "cost unknown"},
		{
			// The read gives up, and the delete still happens.
			name:  "a server that does not answer",
			usage: func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
			text:  "cost unknown",
		},
	} {
		for _, asJSON := range []bool{false, true} {
			// The wait for a server that does not answer is paid once.
			if asJSON && tc.name == "a server that does not answer" {
				continue
			}
			mode := map[bool]string{false: "text", true: "json"}[asJSON]
			t.Run(tc.name+" "+mode, func(t *testing.T) {
				fake := runTestNewAPI(t)
				// --keep needs a server that runs detached commands.
				fake.infoFunc = func(w http.ResponseWriter, _ *http.Request) { runTestWriteInfo(t, w, 7200, true) }
				var reads, deletedAtRead atomic.Int32
				env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && r.URL.Path == m3CLIUsagePath {
						reads.Add(1)
						deletedAtRead.Add(int32(len(fake.deleteRequests())))
						tc.usage(w, r)
						return
					}
					fake.serveHTTP(w, r)
				}, nil)
				args := []string{"run", "--timeout", "30"}
				if tc.keep {
					args = append(args, "--keep")
				}
				if asJSON {
					args = append(args, "--json")
				}
				if status := env.run(t, append(args, "--", "true")...); status != 0 {
					t.Fatalf("status = %d, stderr %q", status, env.stderr)
				}
				if reads.Load() != 1 || deletedAtRead.Load() != 0 {
					t.Errorf("usage reads = %d, deletes before it = %d; want 1 read before any delete", reads.Load(), deletedAtRead.Load())
				}
				if got, want := len(fake.deleteRequests()), map[bool]int{false: 1, true: 0}[tc.keep]; got != want {
					t.Errorf("deletes = %d, want %d", got, want)
				}
				if !asJSON {
					lines := runTestSummaryLines(env.stderr.String())
					if len(lines) != 1 || !strings.Contains(lines[0], " · "+tc.text+" · ") {
						t.Errorf("summary = %q, want the cost %q", lines, tc.text)
					}
					return
				}
				lines := cliTestJSONLines(t, env.stdout)
				summary := lines[len(lines)-1]
				if len(summary) != 6 || summary["event"] != "summary" || summary["dollars"] != tc.dollars {
					t.Errorf("summary = %v, want the six members with dollars %v", summary, tc.dollars)
				}
			})
		}
	}
}
