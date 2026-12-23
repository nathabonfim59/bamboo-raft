package cli

import (
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// completionIDs strips the tab-separated descriptions from candidates.
func completionIDs(candidates []string) []string {
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		id, _, _ := strings.Cut(c, "\t")
		ids = append(ids, id)
	}
	return ids
}

func TestCompleteSandboxIDs(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/sandboxes" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		cliTestWriteJSON(t, w, http.StatusOK, api.NewSandboxListResponse([]api.Sandbox{
			cliTestSandbox(cliTestSandboxID, api.StateReady),
			cliTestSandbox(cliTestSandboxID2, api.StateRunning),
		}, api.NewPageInfo(nil, 200)))
	}, nil)
	for _, path := range [][]string{
		{"host"}, {"host", "list"}, {"host", "hide"},
		{"desktop"}, {"browser"},
		{"port", "open"}, {"port", "list"}, {"port", "close"},
		{"events"}, {"forward"},
		{"prompt"}, {"conversations"}, {"steer"}, {"interrupt"},
	} {
		cmd, _, err := env.app.root.Find(path)
		if err != nil {
			t.Fatalf("find %v: %v", path, err)
		}
		if cmd.ValidArgsFunction == nil {
			t.Fatalf("%v has no ValidArgsFunction", path)
		}
		got, directive := cmd.ValidArgsFunction(cmd, nil, "")
		if directive != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("%v directive = %v", path, directive)
		}
		if ids := completionIDs(got); !slices.Equal(ids, []string{cliTestSandboxID, cliTestSandboxID2}) {
			t.Fatalf("%v completions = %v", path, got)
		}
	}
}

// TestCompleteSandboxIDsOnlyFirstArg proves the PORT and later arguments get
// no candidates and make no request.
func TestCompleteSandboxIDsOnlyFirstArg(t *testing.T) {
	var hits atomic.Int64
	env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
	cmd, _, err := env.app.root.Find([]string{"host"})
	if err != nil {
		t.Fatalf("find host: %v", err)
	}
	if got, _ := cmd.ValidArgsFunction(cmd, []string{cliTestSandboxID}, ""); len(got) != 0 {
		t.Fatalf("second-arg completions = %v, want none", got)
	}
	if hits.Load() != 0 {
		t.Fatalf("server received %d requests, want 0", hits.Load())
	}
}

// TestCompleteSandboxIDsAPIError proves a failing request completes nothing
// and does not fall back to file completion.
func TestCompleteSandboxIDsAPIError(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		cliTestWriteJSON(t, w, http.StatusInternalServerError, cliTestErrorEnvelope(
			http.StatusInternalServerError, "internal", "fault"))
	}, nil)
	cmd, _, err := env.app.root.Find([]string{"desktop"})
	if err != nil {
		t.Fatalf("find desktop: %v", err)
	}
	got, directive := cmd.ValidArgsFunction(cmd, nil, "")
	if len(got) != 0 || directive != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("completions = %v, directive = %v", got, directive)
	}
}

func TestCompleteWebhookIDs(t *testing.T) {
	hook := api.Webhook{ID: "wh_0123456789abcdef01234567", URL: "https://example.com/hooks",
		Events: []string{"sandbox.ready"}, CreatedAt: cliTestTime, UpdatedAt: cliTestTime}
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/webhooks" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		cliTestWriteJSON(t, w, http.StatusOK, api.WebhookListResponse{
			SuccessBase: api.SuccessBase{OK: true, Type: api.TypeWebhookList},
			Webhooks:    []api.Webhook{hook},
		})
	}, nil)
	for _, path := range [][]string{{"webhook", "rotate"}, {"webhook", "remove"}} {
		cmd, _, err := env.app.root.Find(path)
		if err != nil {
			t.Fatalf("find %v: %v", path, err)
		}
		got, directive := cmd.ValidArgsFunction(cmd, nil, "")
		if directive != cobra.ShellCompDirectiveNoFileComp {
			t.Fatalf("%v directive = %v", path, directive)
		}
		if ids := completionIDs(got); !slices.Equal(ids, []string{"wh_0123456789abcdef01234567"}) {
			t.Fatalf("%v completions = %v", path, got)
		}
	}
}

func TestCompleteEventFlag(t *testing.T) {
	env := cliTestNew(t, func(http.ResponseWriter, *http.Request) {}, nil)
	cmd, _, err := env.app.root.Find([]string{"webhook", "create"})
	if err != nil {
		t.Fatalf("find webhook create: %v", err)
	}
	fn, ok := cmd.GetFlagCompletionFunc("event")
	if !ok {
		t.Fatal("webhook create --event has no completion func")
	}
	got, directive := fn(cmd, nil, "")
	if directive != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("directive = %v", directive)
	}
	if want := webhooks.EventTypes(); !slices.Equal(got, want) || len(want) != 6 {
		t.Fatalf("event completions = %v, want %v", got, want)
	}
}
