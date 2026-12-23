package environments_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

func TestCanonicalHost(t *testing.T) {
	ok := []struct{ in, want string }{
		{"github.com", "github.com"},
		{"GitHub.COM", "github.com"},
		{"github.com:443", "github.com"},
		{"GITHUB.com:443", "github.com"},
		{"git.example.test:8443", "git.example.test:8443"},
		{"Git.Example.TEST:8443", "git.example.test:8443"},
		{"git.example.test:80", "git.example.test:80"},
		{"localhost", "localhost"},
		{"my_host.example.test", "my_host.example.test"},
		{"203.0.113.5", "203.0.113.5"},
		{"203.0.113.5:22", "203.0.113.5:22"},
		{"[::1]", "[::1]"},
		{"[::1]:443", "[::1]"},
		{"[::1]:8443", "[::1]:8443"},
		{"[2001:DB8::1]:8443", "[2001:db8::1]:8443"},
		{"[2001:0db8:0000:0000:0000:0000:0000:0001]", "[2001:db8::1]"},
	}
	for _, tc := range ok {
		got, err := environments.CanonicalHost(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("CanonicalHost(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
		// It is idempotent.
		if again, err := environments.CanonicalHost(got); err != nil || again != got {
			t.Errorf("CanonicalHost(%q) = %q, %v; not idempotent", got, again, err)
		}
	}
	bad := []string{
		"", "user@github.com", "user:pw@github.com", "github.com/path", "github.com/", "github.com?x=1", "github.com#f",
		"github.com:", "github.com:0", "github.com:65536", "github.com:abc", "github.com:0443", "github.com:-1", "github.com:80:80",
		"git hub.com", "github.com ", " github.com", "github.com\n", ".github.com", "github.com.", "a..b", "-a.com", "a-.com",
		"git\x00hub.com", "gíthub.com", "[::1", "[::1]x", "[::1]:", "[fe80::1%eth0]", "[1.2.3.4]", "[github.com]", "::1", "http://github.com",
		"[::1]:abc", strings.Repeat("a", 256),
	}
	for _, in := range bad {
		if got, err := environments.CanonicalHost(in); !errors.Is(err, environments.ErrInvalidHost) {
			t.Errorf("CanonicalHost(%q) = %q, %v; want ErrInvalidHost", in, got, err)
		}
	}
}

// TestCanonicalHostRefusesNonASCII: a byte >= 0x80 is refused before anything
// is lower-cased, because Unicode case mapping turns U+212A (Kelvin sign) and
// U+0130 (capital dotted I) into the ASCII letters k and i, so "gıt" spellings
// would pass as other hosts. An IDN is refused in its Unicode form; its
// "xn--" form is plain ASCII and stays valid.
func TestCanonicalHostRefusesNonASCII(t *testing.T) {
	bad := []struct{ name, in string }{
		{"kelvin sign", "Kub.example.test"},
		{"kelvin sign with a port", "git.K.example.test:8443"},
		{"dotted capital I", "gİt.example.test"},
		{"dotted capital I only", "İ.example.test"},
		{"full-width dot", "git。example.test"},
		{"ideographic full stop in place of the dot", "git.example．test"},
		{"full-width letters", "ｇit.example.test"},
		{"idn", "bücher.example.test"},
		{"idn in a bracketed name", "[K::1]"},
		{"a lone high byte", "git\x80.example.test"},
		{"a high byte in the port", "git.example.test:44٣"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			got, err := environments.CanonicalHost(tc.in)
			if !errors.Is(err, environments.ErrInvalidHost) {
				t.Errorf("CanonicalHost(%q) = %q, %v; want ErrInvalidHost", tc.in, got, err)
			}
		})
	}
	for _, in := range []string{"xn--bcher-kva.example.test", "XN--BCHER-KVA.Example.TEST:8443"} {
		want := strings.ToLower(in)
		if got, err := environments.CanonicalHost(in); err != nil || got != want {
			t.Errorf("CanonicalHost(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

func TestParseRepositoryURL(t *testing.T) {
	ok := []struct {
		in, key, host, full, name string
	}{
		{"https://github.com/acme/web", "https://github.com/acme/web", "github.com", "acme/web", "web"},
		{"https://github.com/acme/web.git", "https://github.com/acme/web", "github.com", "acme/web", "web"},
		{"https://github.com/acme/web/", "https://github.com/acme/web", "github.com", "acme/web", "web"},
		{"https://github.com/acme/web.git/", "https://github.com/acme/web", "github.com", "acme/web", "web"},
		{"https://GitHub.COM/acme/web", "https://github.com/acme/web", "github.com", "acme/web", "web"},
		{"https://github.com:443/acme/web", "https://github.com/acme/web", "github.com", "acme/web", "web"},
		{"HTTPS://github.com/acme/web", "https://github.com/acme/web", "github.com", "acme/web", "web"},
		{"https://git.example.test:8443/acme/web.git", "https://git.example.test:8443/acme/web", "git.example.test:8443", "acme/web", "web"},
		{"https://gitlab.example.test/group/sub/project.git", "https://gitlab.example.test/group/sub/project", "gitlab.example.test", "group/sub/project", "project"},
		{"https://[::1]:8443/a/b", "https://[::1]:8443/a/b", "[::1]:8443", "a/b", "b"},
		{"https://github.com/Acme/Web.js", "https://github.com/Acme/Web.js", "github.com", "Acme/Web.js", "Web.js"},
	}
	for _, tc := range ok {
		got, err := environments.ParseRepositoryURL(tc.in)
		if err != nil {
			t.Errorf("ParseRepositoryURL(%q): %v", tc.in, err)
			continue
		}
		want := environments.RepositoryURL{URL: tc.in, Key: tc.key, Host: tc.host, FullName: tc.full, Name: tc.name}
		if got != want {
			t.Errorf("ParseRepositoryURL(%q) = %+v, want %+v", tc.in, got, want)
		}
	}
	// Two spellings of one repository share a key; the URL stays as given.
	a, _ := environments.ParseRepositoryURL("https://github.com/a/b")
	b, _ := environments.ParseRepositoryURL("https://GitHub.com:443/a/b.git/")
	if a.Key != b.Key || a.URL == b.URL {
		t.Errorf("keys %q and %q; urls %q and %q", a.Key, b.Key, a.URL, b.URL)
	}

	bad := []string{
		"", "http://github.com/a/b", "ssh://git@github.com/a/b", "git@github.com:a/b.git", "git://github.com/a/b", "file:///a/b", "github.com/a/b",
		"https://u:p@github.com/a/b", "https://token@github.com/a/b", "https://github.com/a/b?x=1", "https://github.com/a/b?", "https://github.com/a/b#f",
		"https://github.com/a", "https://github.com/", "https://github.com", "https:///a/b", "https://github.com/a//b", "https://github.com//b",
		"https://github.com/a/../b", "https://github.com/a/./b", "https://github.com/a/b/.git", "https://github.com/a/%2e%2e", "https://github.com/a/b c",
		"https://github.com/a/b\\c", "https://github.com/a/b\n", " https://github.com/a/b", "https://github.com/a/b@c", "https://github.com/a/ü",
		"https://github.com/a/b.git.git", "https://github.com/a/b.git.git/", "https://github.com/a/b.git/.git", "https://github.com/a/.git.git",
		"https://github.com:0/a/b", "https://github.com:x/a/b", "https://" + strings.Repeat("a", 2048) + "/a/b",
	}
	for _, in := range bad {
		if _, err := environments.ParseRepositoryURL(in); !errors.Is(err, environments.ErrInvalidRepositoryURL) {
			t.Errorf("ParseRepositoryURL(%q) = %v, want ErrInvalidRepositoryURL", in, err)
		} else if strings.Contains(err.Error(), in) && in != "" {
			t.Errorf("the error quotes the URL: %v", err)
		}
	}
}

func TestValidRepositoryDirectory(t *testing.T) {
	for _, name := range []string{"web", "Web.js", "a", "_x", "web-", "a..b", "1", ".github", strings.Repeat("a", 255)} {
		if !environments.ValidRepositoryDirectory(name) {
			t.Errorf("ValidRepositoryDirectory(%q) = false", name)
		}
	}
	for _, name := range []string{
		"", ".", "..", ".ssh", ".config", ".git", ".bbraft", ".GitHub", ".github2", "...", "-", "-rf", "--upload-pack=x",
		"a/b", "/a", "a/", ".github/x", "a\x00", strings.Repeat("a", 256),
	} {
		if environments.ValidRepositoryDirectory(name) {
			t.Errorf("ValidRepositoryDirectory(%q) = true", name)
		}
	}
}

func TestGitCredentialChecks(t *testing.T) {
	for _, u := range []string{"x-access-token", "oauth2", "me@example.test", "ünï", strings.Repeat("u", 255)} {
		if err := environments.ValidateGitUsername(u); err != nil {
			t.Errorf("ValidateGitUsername(%q) = %v", u, err)
		}
	}
	for _, u := range []string{"", strings.Repeat("u", 256), "a\nb", "a\x00b", "a\x7fb", "\xff"} {
		if err := environments.ValidateGitUsername(u); !errors.Is(err, environments.ErrInvalidGitUsername) {
			t.Errorf("ValidateGitUsername(%q) = %v", u, err)
		}
	}
	for _, tok := range []string{"ghp_abcDEF123", "x", strings.Repeat("t", 4096), "a!b#c$"} {
		if err := environments.ValidateGitToken(tok); err != nil {
			t.Errorf("ValidateGitToken(%d bytes) = %v", len(tok), err)
		}
	}
	for _, tok := range []string{"", strings.Repeat("t", 4097), "a b", "a\nb", "a\rb", "a\tb", "a\x00b", "a\x7fb", "é"} {
		err := environments.ValidateGitToken(tok)
		if !errors.Is(err, environments.ErrInvalidGitToken) {
			t.Errorf("ValidateGitToken(%d bytes) = %v", len(tok), err)
		} else if tok != "" && strings.Contains(err.Error(), tok) {
			t.Errorf("the error quotes the token")
		}
	}
}
