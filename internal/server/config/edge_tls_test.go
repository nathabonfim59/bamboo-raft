package config

import (
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestLoadEdgeTLS is the validation table of the certificate settings of each
// -edge.tls-mode.
func TestLoadEdgeTLS(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "missing")
	role := []string{"-roles", "edge", "-edge.domain", "on.example.com"}
	static := []string{"-edge.tls-mode", "static", "-edge.tls-cert-file", file, "-edge.tls-key-file", file}
	// acme is a complete acme configuration; a later flag overrides it.
	acme := func(more ...string) []string {
		return append([]string{
			"-edge.tls-mode", "acme", "-edge.acme.directory", "https://acme.example.test/directory",
			"-edge.acme.email", "admin@example.com",
			"-edge.dns-provider", "dnsimple", "-edge.dnsimple.token-file", file,
		}, more...)
	}
	challtestsrv := []string{"-edge.dns-provider", "challtestsrv", "-edge.challtestsrv.url", "http://127.0.0.1:8055"}
	// Built here so that the source holds no literal credential in a URL.
	withCredentials := (&url.URL{Scheme: "https", User: url.UserPassword("u", "hunter2"), Host: "acme.example.test", Path: "/"}).String()
	tests := []struct {
		name string
		args []string
		want string // in the error; empty means accepted
	}{
		{name: "static", args: static},
		{name: "static without files", args: []string{"-edge.tls-mode", "static"}, want: "edge.tls-cert-file"},
		{name: "certificate without key", args: []string{"-edge.tls-mode", "static", "-edge.tls-cert-file", file}, want: "set together"},
		{name: "key without certificate", args: []string{"-edge.tls-key-file", file}, want: "set together"},
		{name: "static, missing certificate", args: append(slices.Clone(static), "-edge.tls-cert-file", missing), want: missing},
		{name: "static, key is a directory", args: append(slices.Clone(static), "-edge.tls-key-file", dir), want: "not a regular file"},

		{name: "acme with dnsimple", args: acme()},
		{name: "acme with challtestsrv", args: acme(challtestsrv...)},
		{name: "acme with CA file and nameservers", args: acme("-edge.acme.ca-file", file, "-edge.dns.nameservers", "127.0.0.1:8053, ns.example.test,203.0.113.5")},
		{name: "no directory", args: acme("-edge.acme.directory", ""), want: "edge.acme.directory"},
		{name: "plain HTTP directory", args: acme("-edge.acme.directory", "http://acme.example.test/directory"), want: "edge.acme.directory"},
		{name: "directory with credentials", args: acme("-edge.acme.directory", withCredentials), want: "edge.acme.directory"},
		{name: "no email", args: acme("-edge.acme.email", ""), want: "edge.acme.email"},
		{name: "not an email", args: acme("-edge.acme.email", "admin"), want: "edge.acme.email"},
		{name: "two emails", args: acme("-edge.acme.email", "a@example.com,b@example.com"), want: "edge.acme.email"},
		{name: "no provider", args: acme("-edge.dns-provider", ""), want: "edge.dns-provider"},
		{name: "unknown provider", args: acme("-edge.dns-provider", "route53"), want: "edge.dns-provider"},
		{name: "dnsimple without token", args: acme("-edge.dnsimple.token-file", ""), want: "edge.dnsimple.token-file"},
		{name: "missing token file", args: acme("-edge.dnsimple.token-file", missing), want: missing},
		{name: "challtestsrv without URL", args: acme("-edge.dns-provider", "challtestsrv"), want: "edge.challtestsrv.url"},
		{name: "challtestsrv bad URL", args: acme(append(slices.Clone(challtestsrv), "-edge.challtestsrv.url", "127.0.0.1:8055")...), want: "edge.challtestsrv.url"},
		{name: "missing CA file", args: acme("-edge.acme.ca-file", missing), want: missing},
		{name: "nameserver port", args: acme("-edge.dns.nameservers", "127.0.0.1:0"), want: "edge.dns.nameservers"},
		{name: "nameserver URL", args: acme("-edge.dns.nameservers", "udp://127.0.0.1"), want: "edge.dns.nameservers"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(t.Context(), slices.Concat(f.baseArgs(), role, tt.args), noEnv)
			switch {
			case tt.want == "" && err != nil:
				t.Errorf("Load = %v", err)
			case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
				t.Errorf("Load = %v, want an error naming %s", err, tt.want)
			case err != nil && strings.Contains(err.Error(), "hunter2"):
				t.Error("the error repeats a credential")
			}
		})
	}
}

// TestLoadEdgeTLSWithoutEdgeRole checks that a process without the edge does
// not need the edge's files, so roles can share their settings.
func TestLoadEdgeTLSWithoutEdgeRole(t *testing.T) {
	f := newFixture(t)
	args := append(f.baseArgs(), "-roles", "api", "-edge.tls-mode", "acme", "-edge.dnsimple.token-file", "/does/not/exist")
	if _, err := Load(t.Context(), args, noEnv); err != nil {
		t.Fatal(err)
	}
}

func TestLoadEdgeTLSEnvironment(t *testing.T) {
	f := newFixture(t)
	c, err := Load(t.Context(), f.baseArgs(), testEnv(map[string]string{
		"BBRAFT_EDGE_TLS_CERT_FILE": "c", "BBRAFT_EDGE_TLS_KEY_FILE": "k",
		"BBRAFT_EDGE_ACME_DIRECTORY": "d", "BBRAFT_EDGE_ACME_EMAIL": "e", "BBRAFT_EDGE_ACME_CA_FILE": "ca",
		"BBRAFT_EDGE_DNS_PROVIDER": "p", "BBRAFT_EDGE_DNSIMPLE_TOKEN_FILE": "t",
		"BBRAFT_EDGE_CHALLTESTSRV_URL": "u", "BBRAFT_EDGE_DNS_NAMESERVERS": "a, b,,",
		"BBRAFT_ROLES": "api",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := EdgeTLS{
		TLSCertFile: "c", TLSKeyFile: "k", ACMEDirectory: "d", ACMEEmail: "e", ACMECAFile: "ca",
		DNSProvider: "p", DNSimpleTokenFile: "t", ChallTestSrvURL: "u", DNSNameservers: "a, b,,",
	}
	if c.Edge.EdgeTLS != want {
		t.Errorf("EdgeTLS = %+v, want %+v", c.Edge.EdgeTLS, want)
	}
	if got := c.Edge.Nameservers(); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("Nameservers = %q", got)
	}
}
