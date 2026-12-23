package cli

import (
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// limitsTestUsage is a capped account with 2 of 3 starts a minute used.
func limitsTestUsage() quota.Usage {
	return quota.Usage{
		Profile: quota.Profile{
			Name: "team", ActiveSandboxes: 5, StartsPerMinute: 3, StartsPerDay: new(40),
			MachineTypes: []string{"small", "default"}, MaxTTLSeconds: new(7200), MaxSnapshots: new(9),
		},
		Active:    2,
		StartAges: []time.Duration{time.Second, 2 * time.Second},
	}
}

// limitsTestUnlimited is an account without limits.
func limitsTestUnlimited() quota.Usage {
	return quota.Usage{Profile: quota.Profile{Name: quota.UnlimitedName, Unlimited: true}, Active: 4}
}

// limitsTestServer asserts the request and answers the limits.info envelope
// of usage.
func limitsTestServer(t *testing.T, usage quota.Usage) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/limits" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		cliTestWriteJSON(t, w, http.StatusOK, api.NewLimitsResponse(usage))
	}
}

func TestLimitsTable(t *testing.T) {
	t.Run("limited account", func(t *testing.T) {
		env := cliTestNew(t, limitsTestServer(t, limitsTestUsage()), func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "limits"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := strings.Split(strings.TrimRight(env.stdout.String(), "\n"), "\n")
		if len(lines) != 2 {
			t.Fatalf("stdout = %q", env.stdout)
		}
		if !strings.HasPrefix(lines[0], "ACTIVE SANDBOXES") || !strings.Contains(lines[0], "STARTS LEFT MINUTE") ||
			!strings.Contains(lines[0], "MAX TTL") || !strings.Contains(lines[0], "MAX SNAPSHOTS") {
			t.Fatalf("header = %q", lines[0])
		}
		if row, want := strings.Fields(lines[1]),
			[]string{"2/5", "1", "-", "38", "small,default", "2h", "9"}; !slices.Equal(row, want) {
			t.Fatalf("row = %q", lines[1])
		}
	})

	t.Run("unlimited account", func(t *testing.T) {
		env := cliTestNew(t, limitsTestServer(t, limitsTestUnlimited()), func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "limits"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := strings.Split(strings.TrimRight(env.stdout.String(), "\n"), "\n")
		if len(lines) != 2 {
			t.Fatalf("stdout = %q", env.stdout)
		}
		if !strings.Contains(lines[1], "4/unlimited") || !strings.Contains(lines[1], "all") {
			t.Fatalf("row = %q", lines[1])
		}
		// No window, TTL or snapshot is limited: each column is a dash.
		row := strings.Fields(lines[1])
		if len(row) != 7 || row[1] != "-" || row[2] != "-" || row[3] != "-" ||
			row[5] != "-" || row[6] != "-" {
			t.Fatalf("row = %q", lines[1])
		}
	})

	t.Run("blocked start prints the reason", func(t *testing.T) {
		usage := limitsTestUsage()
		usage.Active = 5
		env := cliTestNew(t, limitsTestServer(t, usage), func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "limits"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if !strings.Contains(env.stdout.String(), "starts blocked: the active sandbox limit is reached") {
			t.Fatalf("stdout = %q", env.stdout)
		}
	})
}

func TestLimitsAll(t *testing.T) {
	t.Run("every member as key: value", func(t *testing.T) {
		env := cliTestNew(t, limitsTestServer(t, limitsTestUsage()), func(opts *Options) {
			opts.IsTTY = func(io.Writer) bool { return true }
		})
		if status := env.run(t, "limits", "--all"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		out := env.stdout.String()
		for _, want := range []string{
			"type: limits.info",
			"activeSandboxes: 2",
			"maxActiveSandboxes: 5",
			"starts.minute.remaining: 1",
			"starts.hour: null",
			"starts.day.remaining: 38",
			"machineTypes.0.type: small",
			"machineTypes.0.available: true",
			"maxTtlSeconds: 7200",
			"maxSnapshots: 9",
			"wallet: null",
			"unlimited: false",
		} {
			if !strings.Contains(out, want+"\n") {
				t.Fatalf("stdout misses %q:\n%s", want, out)
			}
		}
		if strings.ContainsAny(out, "{}[]") {
			t.Fatalf("--all output is not flat key: value lines: %q", out)
		}
	})

	t.Run("--all wins over piped output but not --json", func(t *testing.T) {
		env := cliTestNew(t, limitsTestServer(t, limitsTestUsage()), nil)
		if status := env.run(t, "limits", "--all"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		if !strings.Contains(env.stdout.String(), "activeSandboxes: 2\n") {
			t.Fatalf("piped --all = %q, want key: value lines", env.stdout)
		}

		env = cliTestNew(t, limitsTestServer(t, limitsTestUsage()), nil)
		if status := env.run(t, "limits", "--all", "--json"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
		}
		lines := cliTestJSONLines(t, env.stdout)
		if len(lines) != 1 || lines[0]["type"] != api.TypeLimitsInfo {
			t.Fatalf("lines = %v", lines)
		}
	})
}

func TestLimitsJSON(t *testing.T) {
	env := cliTestNew(t, limitsTestServer(t, limitsTestUsage()), func(opts *Options) {
		opts.IsTTY = func(io.Writer) bool { return true }
	})
	if status := env.run(t, "limits", "--json"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["type"] != api.TypeLimitsInfo ||
		lines[0]["maxTtlSeconds"] != float64(7200) || lines[0]["maxSnapshots"] != float64(9) {
		t.Fatalf("lines = %v", lines)
	}
}
