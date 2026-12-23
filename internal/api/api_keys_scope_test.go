package api_test

// The subset rule, the TTL grammar and the preset table of API keys: pure
// functions, no database.

import (
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

func apiKeyScopeTime(d time.Duration) *time.Time {
	return new(time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC).Add(d))
}

// TestAPIKeyScopeWithin covers each dimension of the subset rule, the "*"
// action, a nil list (all) and an expiry of never.
func TestAPIKeyScopeWithin(t *testing.T) {
	day := 24 * time.Hour
	tests := []struct {
		name          string
		parent, child api.KeyScope
		want          api.ScopeDimension // "": a subset
	}{
		{
			name:   "star covers any actions",
			parent: api.KeyScope{Actions: []string{"*"}},
			child:  api.KeyScope{Actions: []string{"exec", "account.admin"}},
		},
		{
			name:   "star covers star",
			parent: api.KeyScope{Actions: []string{"*"}},
			child:  api.KeyScope{Actions: []string{"*"}},
		},
		{
			name:   "same actions",
			parent: api.KeyScope{Actions: []string{"exec", "file.read"}},
			child:  api.KeyScope{Actions: []string{"file.read", "exec"}},
		},
		{
			name:   "fewer actions",
			parent: api.KeyScope{Actions: []string{"exec", "file.read"}},
			child:  api.KeyScope{Actions: []string{"exec"}},
		},
		{
			name:   "an action the parent lacks",
			parent: api.KeyScope{Actions: []string{"exec"}},
			child:  api.KeyScope{Actions: []string{"exec", "file.read"}},
			want:   api.ScopeActions,
		},
		{
			name:   "only star can make star",
			parent: api.KeyScope{Actions: []string{"exec", "account.admin"}},
			child:  api.KeyScope{Actions: []string{"*"}},
			want:   api.ScopeActions,
		},
		{
			name:   "no actions in the parent",
			parent: api.KeyScope{},
			child:  api.KeyScope{Actions: []string{"exec"}},
			want:   api.ScopeActions,
		},
		{
			name:   "an unlimited parent covers any sandboxes",
			parent: api.KeyScope{Actions: []string{"*"}},
			child:  api.KeyScope{Actions: []string{"exec"}, SandboxIDs: []string{"bx_a"}},
		},
		{
			name:   "sandboxes inside the parent's",
			parent: api.KeyScope{Actions: []string{"*"}, SandboxIDs: []string{"bx_a", "bx_b"}},
			child:  api.KeyScope{Actions: []string{"exec"}, SandboxIDs: []string{"bx_b"}},
		},
		{
			name:   "a sandbox outside the parent's",
			parent: api.KeyScope{Actions: []string{"*"}, SandboxIDs: []string{"bx_a"}},
			child:  api.KeyScope{Actions: []string{"exec"}, SandboxIDs: []string{"bx_a", "bx_b"}},
			want:   api.ScopeSandboxes,
		},
		{
			name:   "a limited parent cannot make an unlimited key",
			parent: api.KeyScope{Actions: []string{"*"}, SandboxIDs: []string{"bx_a"}},
			child:  api.KeyScope{Actions: []string{"exec"}},
			want:   api.ScopeSandboxes,
		},
		{
			name:   "environments inside the parent's",
			parent: api.KeyScope{Actions: []string{"*"}, EnvironmentIDs: []string{"e1", "e2"}},
			child:  api.KeyScope{Actions: []string{"exec"}, EnvironmentIDs: []string{"e2"}},
		},
		{
			name:   "an environment outside the parent's",
			parent: api.KeyScope{Actions: []string{"*"}, EnvironmentIDs: []string{"e1"}},
			child:  api.KeyScope{Actions: []string{"exec"}, EnvironmentIDs: []string{"e3"}},
			want:   api.ScopeEnvironments,
		},
		{
			name:   "a parent limited to environments cannot make an unlimited key",
			parent: api.KeyScope{Actions: []string{"*"}, EnvironmentIDs: []string{"e1"}},
			child:  api.KeyScope{Actions: []string{"exec"}},
			want:   api.ScopeEnvironments,
		},
		{
			name:   "a parent that never expires covers any expiry",
			parent: api.KeyScope{Actions: []string{"*"}},
			child:  api.KeyScope{Actions: []string{"exec"}, ExpiresAt: apiKeyScopeTime(400 * day)},
		},
		{
			name:   "a child that expires sooner",
			parent: api.KeyScope{Actions: []string{"*"}, ExpiresAt: apiKeyScopeTime(30 * day)},
			child:  api.KeyScope{Actions: []string{"exec"}, ExpiresAt: apiKeyScopeTime(10 * day)},
		},
		{
			name:   "a child that expires at the same time",
			parent: api.KeyScope{Actions: []string{"*"}, ExpiresAt: apiKeyScopeTime(30 * day)},
			child:  api.KeyScope{Actions: []string{"exec"}, ExpiresAt: apiKeyScopeTime(30 * day)},
		},
		{
			name:   "a child that expires later",
			parent: api.KeyScope{Actions: []string{"*"}, ExpiresAt: apiKeyScopeTime(30 * day)},
			child:  api.KeyScope{Actions: []string{"exec"}, ExpiresAt: apiKeyScopeTime(30*day + time.Second)},
			want:   api.ScopeExpiry,
		},
		{
			name:   "a key that expires cannot make one that never does",
			parent: api.KeyScope{Actions: []string{"*"}, ExpiresAt: apiKeyScopeTime(30 * day)},
			child:  api.KeyScope{Actions: []string{"exec"}},
			want:   api.ScopeExpiry,
		},
		{
			name:   "actions are reported before sandboxes and expiry",
			parent: api.KeyScope{Actions: []string{"exec"}, SandboxIDs: []string{"bx_a"}, ExpiresAt: apiKeyScopeTime(day)},
			child:  api.KeyScope{Actions: []string{"file.read"}, SandboxIDs: []string{"bx_b"}},
			want:   api.ScopeActions,
		},
		{
			name:   "sandboxes are reported before expiry",
			parent: api.KeyScope{Actions: []string{"exec"}, SandboxIDs: []string{"bx_a"}, ExpiresAt: apiKeyScopeTime(day)},
			child:  api.KeyScope{Actions: []string{"exec"}, SandboxIDs: []string{"bx_b"}},
			want:   api.ScopeSandboxes,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, within := api.ScopeWithin(tt.parent, tt.child)
			if within != (tt.want == "") || got != tt.want {
				t.Fatalf("ScopeWithin = (%q, %v), want (%q, %v)", got, within, tt.want, tt.want == "")
			}
		})
	}
}

func TestParseAPIKeyTTL(t *testing.T) {
	day := 24 * time.Hour
	tests := []struct {
		text    string
		want    time.Duration
		never   bool
		wantErr bool
	}{
		{text: "30d", want: 30 * day},
		{text: "90d", want: 90 * day},
		{text: "365d", want: 365 * day},
		{text: "24h", want: 24 * time.Hour},
		{text: "90m", want: 90 * time.Minute},
		{text: "45s", want: 45 * time.Second},
		{text: "3600", want: time.Hour},
		{text: "1", want: time.Second},
		{text: "8760h", want: 365 * day},
		{text: "31536000", want: 365 * day},
		{text: "never", never: true},
		{text: "366d", wantErr: true},
		{text: "31536001", wantErr: true},
		{text: "8761h", wantErr: true},
		{text: "0", wantErr: true},
		{text: "0d", wantErr: true},
		{text: "", wantErr: true},
		{text: "d", wantErr: true},
		{text: "-1d", wantErr: true},
		{text: "+1d", wantErr: true},
		{text: "1.5d", wantErr: true},
		{text: "1w", wantErr: true},
		{text: "30 d", wantErr: true},
		{text: "Never", wantErr: true},
		{text: "99999999999999999999d", wantErr: true},
		{text: "9223372036854775807d", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.text, func(t *testing.T) {
			got, err := api.ParseAPIKeyTTL(tt.text)
			switch {
			case tt.wantErr:
				if err == nil {
					t.Fatalf("ParseAPIKeyTTL(%q) = %v, want an error", tt.text, got)
				}
			case err != nil:
				t.Fatalf("ParseAPIKeyTTL(%q): %v", tt.text, err)
			case tt.never:
				if got != nil {
					t.Fatalf("ParseAPIKeyTTL(%q) = %v, want never (nil)", tt.text, *got)
				}
			case got == nil || *got != tt.want:
				t.Fatalf("ParseAPIKeyTTL(%q) = %v, want %v", tt.text, got, tt.want)
			}
		})
	}
	if api.DefaultAPIKeyTTL != 30*day || api.MaxAPIKeyTTL != 365*day {
		t.Fatalf("default %v and max %v, want 30d and 365d", api.DefaultAPIKeyTTL, api.MaxAPIKeyTTL)
	}
}

// TestAPIKeyPresets: the preset table holds the documented sets, every action
// in it is in the catalog, and a caller cannot change the table by changing
// what it gets.
func TestAPIKeyPresets(t *testing.T) {
	catalog := authz.Actions()
	want := map[string][]string{
		"read-only":    {"sandbox.read", "file.read", "snapshot.read", "environment.read", "account.read"},
		"full-sandbox": {"sandbox.read", "file.read", "snapshot.read", "environment.read", "account.read", "sandbox.update", "sandbox.stop", "agent.prompt", "exec", "file.write", "desktop", "host", "snapshot.write"},
		"ci":           {"sandbox.read", "file.read", "snapshot.read", "environment.read", "account.read", "sandbox.update", "sandbox.stop", "agent.prompt", "exec", "file.write", "desktop", "host", "snapshot.write", "sandbox.create", "sandbox.resume", "sandbox.fork", "sandbox.delete-own", "ssh"},
		"evals":        {"sandbox.read", "file.read", "snapshot.read", "environment.read", "account.read", "sandbox.update", "sandbox.stop", "agent.prompt", "exec", "file.write", "desktop", "host", "snapshot.write", "sandbox.create", "sandbox.resume", "sandbox.fork", "sandbox.delete-own", "ssh", "network.write"},
		"admin":        {"*"},
	}
	names := api.APIKeyPresetNames()
	if len(names) != len(want) {
		t.Fatalf("preset names = %v, want %d of them", names, len(want))
	}
	for _, name := range names {
		actions, ok := api.APIKeyPreset(name)
		if !ok {
			t.Fatalf("preset %q is listed but unknown", name)
		}
		if !slices.Equal(actions, want[name]) {
			t.Errorf("preset %q = %v, want %v", name, actions, want[name])
		}
		for _, action := range actions {
			if !slices.Contains(catalog, authz.Action(action)) {
				t.Errorf("preset %q holds %q, which is not in the catalog", name, action)
			}
		}
		// The sets grow along the presets and never reach account.admin
		// except for admin.
		if name != "admin" && slices.Contains(actions, "account.admin") {
			t.Errorf("preset %q holds account.admin", name)
		}
		actions[0] = "changed"
		if again, _ := api.APIKeyPreset(name); again[0] == "changed" {
			t.Errorf("preset %q: a caller changed the table", name)
		}
	}
	if _, ok := api.APIKeyPreset("root"); ok {
		t.Error("an unknown preset was found")
	}
}
