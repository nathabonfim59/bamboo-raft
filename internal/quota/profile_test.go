package quota_test

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

func TestParseProfiles(t *testing.T) {
	full := quota.Profile{
		Name: "team", ActiveSandboxes: 5, StartsPerMinute: 3,
		StartsPerHour: new(20), StartsPerDay: new(100),
		MachineTypes: []string{"small", "default"}, MaxTTLSeconds: new(7200), MaxSnapshots: new(4),
	}
	for _, tc := range []struct {
		name string
		doc  string
		want map[string]quota.Profile
		err  string
	}{
		{
			name: "every member",
			doc: `{"team":{"activeSandboxes":5,"startsPerMinute":3,"startsPerHour":20,"startsPerDay":100,
				"machineTypes":["small","default"],"maxTTLSeconds":7200,"maxSnapshots":4}}`,
			want: map[string]quota.Profile{"team": full},
		},
		{
			name: "nulls and omissions are no limit",
			doc:  `{"a":{"activeSandboxes":0,"startsPerMinute":0,"startsPerHour":null,"maxSnapshots":null}}`,
			want: map[string]quota.Profile{"a": {Name: "a"}},
		},
		{name: "empty object", doc: `{}`, want: map[string]quota.Profile{}},
		{name: "null document", doc: `null`, err: "must be an object"},
		{name: "not JSON", doc: `{`, err: "profiles"},
		{name: "null profile", doc: `{"a":null}`, err: "must be an object"},
		{name: "empty name", doc: `{"":{"activeSandboxes":1,"startsPerMinute":1}}`, err: "name is empty"},
		{name: "unlimited redefined", doc: `{"unlimited":{"activeSandboxes":1,"startsPerMinute":1}}`, err: "built in"},
		{name: "unknown member", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1,"startsPerWeek":1}}`, err: "startsPerWeek"},
		{name: "member case matters", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1,"maxTtlSeconds":1}}`, err: "maxTtlSeconds"},
		{name: "duplicate profile", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1},"a":{"activeSandboxes":2,"startsPerMinute":1}}`, err: "duplicate"},
		{name: "missing active", doc: `{"a":{"startsPerMinute":1}}`, err: "activeSandboxes is required"},
		{name: "missing per minute", doc: `{"a":{"activeSandboxes":1}}`, err: "startsPerMinute is required"},
		{name: "negative active", doc: `{"a":{"activeSandboxes":-1,"startsPerMinute":1}}`, err: "activeSandboxes must be at least 0"},
		{name: "negative per minute", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":-1}}`, err: "startsPerMinute must be at least 0"},
		{name: "negative per hour", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1,"startsPerHour":-1}}`, err: "startsPerHour must be at least 0"},
		{name: "negative per day", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1,"startsPerDay":-1}}`, err: "startsPerDay must be at least 0"},
		{name: "zero TTL cap", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1,"maxTTLSeconds":0}}`, err: "maxTTLSeconds must be at least 1"},
		{name: "negative snapshots", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1,"maxSnapshots":-1}}`, err: "maxSnapshots must be at least 0"},
		{name: "unknown machine type", doc: `{"a":{"activeSandboxes":1,"startsPerMinute":1,"machineTypes":["huge"]}}`, err: `unknown machine type "huge"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := quota.Parse([]byte(tc.doc))
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("Parse error = %v, want it to mention %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Parse = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLoadProfiles(t *testing.T) {
	file := filepath.Join(t.TempDir(), "profiles.json")
	if err := os.WriteFile(file, []byte(`{"team":{"activeSandboxes":5,"startsPerMinute":3}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path, def string
		// account is the stored profile name; nil takes the default.
		account *string
		want    string
		err     string
	}{
		{name: "no file is unlimited", want: "unlimited"},
		{name: "file keeps the unlimited default", path: file, want: "unlimited"},
		{name: "default from the file", path: file, def: "team", want: "team"},
		{name: "account profile wins", path: file, account: new("team"), want: "team"},
		{name: "account may be unlimited", path: file, def: "team", account: new("unlimited"), want: "unlimited"},
		{name: "unknown default", path: file, def: "gold", err: `default profile "gold"`},
		{name: "unknown default without a file", def: "team", err: `default profile "team"`},
		{name: "unknown account profile", path: file, account: new("gold"), err: `profile "gold" is not defined`},
		{name: "missing file", path: file + ".missing", err: "profiles file"},
		{name: "a directory", path: filepath.Dir(file), err: "regular file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profiles, err := quota.Load(tc.path, tc.def)
			var profile quota.Profile
			if err == nil {
				profile, err = profiles.Resolve(tc.account)
			}
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("error = %v, want it to mention %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if profile.Name != tc.want || profile.Unlimited != (tc.want == quota.UnlimitedName) {
				t.Fatalf("profile = %+v, want %q", profile, tc.want)
			}
		})
	}
}

func TestNewProfilesRefusesRedefinedUnlimited(t *testing.T) {
	_, err := quota.NewProfiles(map[string]quota.Profile{quota.UnlimitedName: {}}, "")
	if err == nil {
		t.Fatal("NewProfiles accepted a redefined unlimited profile")
	}
}
