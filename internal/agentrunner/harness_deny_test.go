package agentrunner

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// TestDenyEnvParse reads the providers of BBRAFT_AGENTS_DENY: aliases and
// any case are accepted, unknown names and empty items are ignored, and the
// last variable wins.
func TestDenyEnvParse(t *testing.T) {
	tests := []struct {
		name string
		env  []string
		want []agentwire.Provider
	}{
		{"unset", []string{"PATH=/usr/bin"}, nil},
		{"empty", []string{DenyEnv + "="}, nil},
		{"one", []string{DenyEnv + "=claude"}, []agentwire.Provider{agentwire.ProviderClaude}},
		{"alias, case, spaces", []string{DenyEnv + "= Claude-Code , PI "},
			[]agentwire.Provider{agentwire.ProviderClaude, agentwire.ProviderPi}},
		{"unknown and empty items", []string{DenyEnv + "=bogus,,codex,"}, []agentwire.Provider{agentwire.ProviderCodex}},
		{"last wins", []string{DenyEnv + "=claude", DenyEnv + "=pi"}, []agentwire.Provider{agentwire.ProviderPi}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []agentwire.Provider
			for p, denied := range denyFromEnv(tt.env) {
				if denied {
					got = append(got, p)
				}
			}
			slices.Sort(got)
			want := slices.Clone(tt.want)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("denied = %v, want %v", got, want)
			}
		})
	}
}

// TestDenyHarness checks the guard: a disabled provider is reported as not
// installed without being detected, its runs fail at once without Detect,
// Install or Start, its install commands are refused, other providers are
// unaffected, and a change of the variable reaches the next run.
func TestDenyHarness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		deny := " Claude-Code , nope"
		loadEnv := func() ([]string, error) {
			mu.Lock()
			defer mu.Unlock()
			return []string{"PATH=/usr/bin", DenyEnv + "=" + deny}, nil
		}
		cp := newFakeControlPlane()
		claude := newFakeHarness(agentwire.ProviderClaude, true)
		claude.installed, claude.login = false, true
		pi := newFakeHarness(agentwire.ProviderPi, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{claude, pi}, LoadEnv: loadEnv})

		hellos, _, _ := cp.snapshot()
		var states []agentwire.HarnessState
		if len(hellos) > 0 {
			states = hellos[0].Harnesses
		}
		wantStates := []agentwire.HarnessState{
			{Provider: agentwire.ProviderClaude},
			{Provider: agentwire.ProviderPi, Installed: true, Version: "1.0.0"},
		}
		if !slices.Equal(states, wantStates) {
			t.Fatalf("hello harnesses = %+v, want %+v", states, wantStates)
		}

		// A run for the disabled provider fails at once.
		e.prompt("p1", coreConv(), true, "do the work", agentwire.ProviderClaude)
		coreSettle()
		_, _, items := cp.snapshot()
		runs := coreRuns(items, "p1")
		if want := "failed:the claude harness is disabled in this sandbox"; len(runs) == 0 || runs[len(runs)-1] != want {
			t.Fatalf("runs = %q, want the last to be %q", runs, want)
		}
		coreNoTurn(t, claude)

		// Its install command is refused; another provider's is accepted.
		status, body := e.command(agentwire.Command{ID: "i1", Kind: agentwire.CommandInstall,
			Install: &agentwire.InstallCommand{Provider: agentwire.ProviderClaude}})
		if status != http.StatusForbidden || !strings.Contains(string(body), "harness_disabled") ||
			!strings.Contains(string(body), "the claude harness is disabled in this sandbox") {
			t.Fatalf("install of a disabled harness: %d %s", status, body)
		}
		status, body = e.command(agentwire.Command{ID: "i2", Kind: agentwire.CommandInstall,
			Install: &agentwire.InstallCommand{Provider: agentwire.ProviderPi}})
		if status != http.StatusAccepted {
			t.Fatalf("install of another harness: %d %s", status, body)
		}
		synctest.Wait()

		claude.mu.Lock()
		installs, detects, starts := claude.installs, claude.detects, claude.starts
		claude.mu.Unlock()
		if installs != 0 || detects != 0 || starts != 0 {
			t.Fatalf("the disabled harness was used: %d installs, %d detects, %d starts", installs, detects, starts)
		}

		// Another provider runs.
		e.prompt("p2", coreConv(), true, "other work", agentwire.ProviderPi)
		tr := coreNextTurn(t, pi)
		tr.finish()
		coreSettle()
		_, _, items = cp.snapshot()
		if got := coreRuns(items, "p2"); !slices.Equal(got, []string{"running", "finished"}) {
			t.Fatalf("runs of the other provider = %q", got)
		}

		// The variable is read at every run: enabled again, the next run
		// installs and starts the harness.
		mu.Lock()
		deny = ""
		mu.Unlock()
		e.prompt("p3", coreConv(), true, "again", agentwire.ProviderClaude)
		tr = coreNextTurn(t, claude)
		tr.finish()
		coreSettle()
		claude.mu.Lock()
		installs = claude.installs
		claude.mu.Unlock()
		if installs != 1 {
			t.Fatalf("installs after the harness was enabled = %d, want 1", installs)
		}
	})
}

// denyEnvState is an environment store the test changes while the runner runs.
type denyEnvState struct {
	mu     sync.Mutex
	broken bool
	deny   string
}

func (s *denyEnvState) load() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken {
		return nil, errors.New("the store cannot be read")
	}
	return []string{"PATH=/usr/bin", DenyEnv + "=" + s.deny}, nil
}

func (s *denyEnvState) set(f func(*denyEnvState)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
}

// TestDenyCannotBeLiftedByTheStore keeps a provider the agent server's own
// environment disables disabled although the sandbox environment store sets
// the variable to something else.
func TestDenyCannotBeLiftedByTheStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		claude := newFakeHarness(agentwire.ProviderClaude, true)
		claude.installed = false
		store := &denyEnvState{deny: ""}
		e := coreStart(t, cp, "", Options{
			Harnesses:  []Harness{claude},
			LoadEnv:    store.load,
			ProcessEnv: func() []string { return []string{DenyEnv + "=claude"} },
		})
		e.prompt("p1", coreConv(), true, "do the work", agentwire.ProviderClaude)
		coreSettle()
		_, _, items := cp.snapshot()
		runs := coreRuns(items, "p1")
		if want := "failed:the claude harness is disabled in this sandbox"; len(runs) == 0 || runs[len(runs)-1] != want {
			t.Fatalf("runs = %q, want the last to be %q", runs, want)
		}
		status, _ := e.command(agentwire.Command{ID: "i1", Kind: agentwire.CommandInstall,
			Install: &agentwire.InstallCommand{Provider: agentwire.ProviderClaude}})
		if status != http.StatusForbidden {
			t.Fatalf("install of a harness the server disables: %d", status)
		}
		claude.mu.Lock()
		defer claude.mu.Unlock()
		if claude.installs != 0 || claude.detects != 0 || claude.starts != 0 {
			t.Fatalf("the disabled harness was used: %d installs, %d detects, %d starts", claude.installs, claude.detects, claude.starts)
		}
	})
}

// TestHelloWithUnreadableEnvironment reports every harness as not installed,
// without detecting any, when it cannot tell which are disabled.
func TestHelloWithUnreadableEnvironment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		claude := newFakeHarness(agentwire.ProviderClaude, true)
		pi := newFakeHarness(agentwire.ProviderPi, true)
		store := &denyEnvState{broken: true}
		coreStart(t, cp, "", Options{Harnesses: []Harness{claude, pi}, LoadEnv: store.load})
		hellos, _, _ := cp.snapshot()
		if len(hellos) == 0 {
			t.Fatal("no hello")
		}
		want := []agentwire.HarnessState{{Provider: agentwire.ProviderClaude}, {Provider: agentwire.ProviderPi}}
		if !slices.Equal(hellos[0].Harnesses, want) {
			t.Fatalf("hello harnesses = %+v, want %+v", hellos[0].Harnesses, want)
		}
		for _, h := range []*fakeHarness{claude, pi} {
			h.mu.Lock()
			if h.detects != 0 {
				t.Fatalf("%s was detected %d times", h.provider, h.detects)
			}
			h.mu.Unlock()
		}
	})
}

// TestCommandAnswerOf5xxIsNotRemembered lets a retry of a command id run
// again after a server-side failure, while 2xx and 4xx answers stay
// remembered for the id.
func TestCommandAnswerOf5xxIsNotRemembered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		pi := newFakeHarness(agentwire.ProviderPi, true)
		claude := newFakeHarness(agentwire.ProviderClaude, true)
		store := &denyEnvState{}
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{pi, claude}, LoadEnv: store.load})
		install := func(id string, p agentwire.Provider) int {
			status, _ := e.command(agentwire.Command{ID: id, Kind: agentwire.CommandInstall,
				Install: &agentwire.InstallCommand{Provider: p}})
			synctest.Wait()
			return status
		}

		store.set(func(s *denyEnvState) { s.broken = true })
		if got := install("i1", agentwire.ProviderPi); got != http.StatusServiceUnavailable {
			t.Fatalf("install with an unreadable environment: %d", got)
		}
		store.set(func(s *denyEnvState) { s.broken = false })
		if got := install("i1", agentwire.ProviderPi); got != http.StatusAccepted {
			t.Fatalf("retry of the id after the failure: %d, want 202", got)
		}
		if got := install("i1", agentwire.ProviderPi); got != http.StatusAccepted {
			t.Fatalf("repeat of the id: %d, want 202", got)
		}

		store.set(func(s *denyEnvState) { s.deny = "claude" })
		if got := install("d1", agentwire.ProviderClaude); got != http.StatusForbidden {
			t.Fatalf("install of a disabled harness: %d", got)
		}
		store.set(func(s *denyEnvState) { s.deny = "" })
		if got := install("d1", agentwire.ProviderClaude); got != http.StatusForbidden {
			t.Fatalf("repeat of the refused id: %d, want the first answer, 403", got)
		}
	})
}
