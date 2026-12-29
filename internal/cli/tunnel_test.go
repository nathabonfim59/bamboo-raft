package cli

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestTunnelCommands: what each command asks and prints.
func TestTunnelCommands(t *testing.T) {
	const path = "/api/bbraft/sandboxes/" + cliTestSandboxID + "/tunnels"
	const address = "https://some-words.trycloudflare.com"
	ok := func(kind string) api.SuccessBase { return api.SuccessBase{OK: true, Type: kind} }
	for _, tt := range []struct {
		args          []string
		request, want string
		answer        any
	}{
		{[]string{"open", cliTestSandboxID, "3000"}, "POST " + path, address,
			api.TunnelResponse{SuccessBase: ok(api.TypeTunnelOpened), Tunnel: api.Tunnel{Port: 3000, URL: new(address), Running: true}}},
		{[]string{"list", cliTestSandboxID}, "GET " + path, "PORT  ADDRESS\n80    -\n3000  " + address,
			api.TunnelListResponse{SuccessBase: ok(api.TypeTunnelsList), Tunnels: []api.Tunnel{{Port: 80}, {Port: 3000, URL: new(address), Running: true}}}},
		{[]string{"close", cliTestSandboxID, "3000"}, "DELETE " + path + "/3000", "closed 3000",
			api.TunnelClosedResponse{SuccessBase: ok(api.TypeTunnelClosed), Port: 3000}},
	} {
		env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
			if got := r.Method + " " + r.URL.Path; got != tt.request {
				t.Errorf("request = %s, want %s", got, tt.request)
			}
			if r.Method == http.MethodPost && cliTestRequestBody(t, r)["port"] != float64(3000) {
				t.Error("the body does not name the port")
			}
			cliTestWriteJSON(t, w, http.StatusOK, tt.answer)
		}, func(opts *Options) { opts.IsTTY = func(io.Writer) bool { return true } })
		if status := env.run(t, append([]string{"tunnel"}, tt.args...)...); status != 0 {
			t.Errorf("%v: exit status %d: %s", tt.args, status, env.stderr)
		}
		if got := strings.TrimSpace(env.stdout.String()); got != tt.want {
			t.Errorf("%v prints %q, want %q", tt.args, got, tt.want)
		}
	}
}
