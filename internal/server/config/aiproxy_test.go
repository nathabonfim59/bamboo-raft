package config

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestLoadAIProxy: proxy mode needs a guest URL and a placeholder key file of
// 32 bytes, from flags or the BBRAFT_ environment; without them it is off and
// Off says which is missing; a bad URL or a bad key file refuses the start, and
// no error holds the key.
func TestLoadAIProxy(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	key := bytes.Repeat([]byte{'k'}, 32)
	keyFile := filepath.Join(dir, "placeholder.key")
	if err := os.WriteFile(keyFile, key, 0o600); err != nil {
		t.Fatal(err)
	}
	short := filepath.Join(dir, "short.key")
	if err := os.WriteFile(short, []byte("kkkk-short-placeholder-key"), 0o600); err != nil {
		t.Fatal(err)
	}

	c, err := Load(t.Context(), f.baseArgs(), testEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.AIProxy.Off() == "" || c.AIProxy.PlaceholderKey != nil {
		t.Fatalf("proxy on by default: %q", c.AIProxy.Off())
	}

	for name, load := range map[string]func() (*Config, error){
		"flags": func() (*Config, error) {
			return Load(t.Context(), append(f.baseArgs(), "-aiproxy.guest-url", "http://192.0.2.1:7710",
				"-aiproxy.placeholder-key-file", keyFile), testEnv(nil))
		},
		"environment": func() (*Config, error) {
			return Load(t.Context(), f.baseArgs(), testEnv(map[string]string{
				"BBRAFT_AIPROXY_GUEST_URL": "http://192.0.2.1:7710", "BBRAFT_AIPROXY_PLACEHOLDER_KEY_FILE": keyFile,
			}))
		},
	} {
		c, err := load()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if c.AIProxy.Off() != "" || !bytes.Equal(c.AIProxy.PlaceholderKey, key) || c.AIProxy.GuestURL != "http://192.0.2.1:7710" {
			t.Fatalf("%s: off %q", name, c.AIProxy.Off())
		}
	}

	c, err = Load(t.Context(), append(f.baseArgs(), "-aiproxy.guest-url", "http://192.0.2.1:7710"), testEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if off := c.AIProxy.Off(); !strings.Contains(off, AIProxyPlaceholderKeyFlag) {
		t.Fatalf("a guest URL without a key: off %q", off)
	}

	for _, tt := range []struct {
		name string
		args []string
		want string
	}{
		{"bad url", []string{"-aiproxy.guest-url", "ftp://192.0.2.1"}, AIProxyGuestURLFlag},
		{"short key", []string{"-aiproxy.placeholder-key-file", short}, "32 bytes"},
		{"missing key file", []string{"-aiproxy.placeholder-key-file", filepath.Join(dir, "none.key")}, AIProxyPlaceholderKeyFlag},
	} {
		_, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(nil))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want it to name %q", tt.name, err, tt.want)
		}
		if err != nil && (strings.Contains(err.Error(), string(key)) || strings.Contains(err.Error(), "kkkk")) {
			t.Errorf("%s: the error holds key material", tt.name)
		}
	}
}

// TestLoadAIProxyRole: -roles all includes aiproxy only with -aiproxy.listen;
// naming the role needs the address, and an address off loopback needs the
// TLS pair.
func TestLoadAIProxyRole(t *testing.T) {
	f := newFixture(t)
	c, err := Load(t.Context(), f.baseArgs(), testEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.Roles.Has(RoleAIProxy) {
		t.Fatal("-roles all without -aiproxy.listen runs the aiproxy role")
	}
	c, err = Load(t.Context(), append(f.baseArgs(), "-aiproxy.listen", "127.0.0.1:7703"), testEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Roles.Has(RoleAIProxy) || c.AIProxy.Listen != "127.0.0.1:7703" {
		t.Fatalf("-roles all with -aiproxy.listen: roles %s, listen %q", c.Roles, c.AIProxy.Listen)
	}
	c, err = Load(t.Context(), f.baseArgs(), testEnv(map[string]string{"BBRAFT_AIPROXY_LISTEN": "127.0.0.1:7703"}))
	if err != nil || !c.Roles.Has(RoleAIProxy) {
		t.Fatalf("BBRAFT_AIPROXY_LISTEN: %v", err)
	}
	c, err = Load(t.Context(), append(f.baseArgs(), "-aiproxy.listen", "192.0.2.10:7703",
		"-aiproxy.tls-cert-file", f.certFile, "-aiproxy.tls-key-file", f.keyFile), testEnv(nil))
	if err != nil || c.AIProxy.TLSCertFile != f.certFile {
		t.Fatalf("TLS pair: %v", err)
	}

	roles := []string{"-roles", "aiproxy"}
	for name, args := range map[string][]string{
		"named without listen":     roles,
		"off loopback without TLS": append(slices.Clone(roles), "-aiproxy.listen", "192.0.2.10:7703"),
		"wildcard without TLS":     append(slices.Clone(roles), "-aiproxy.listen", ":7703"),
		"cert without key":         append(slices.Clone(roles), "-aiproxy.listen", "127.0.0.1:7703", "-aiproxy.tls-cert-file", f.certFile),
		"listen is not an address": append(slices.Clone(roles), "-aiproxy.listen", "proxy.example:7703"),
	} {
		if _, err := Load(t.Context(), append(f.baseArgs(), args...), testEnv(nil)); err == nil {
			t.Errorf("%s: Load accepted it", name)
		}
	}
	c, err = Load(t.Context(), append(f.baseArgs(), "-roles", "aiproxy", "-aiproxy.listen", "127.0.0.1:7703"), testEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Roles.Has(RoleAIProxy) || len(c.Roles) != 1 {
		t.Fatalf("roles %s", c.Roles)
	}
	if r, err := ParseRoles("all"); err != nil || r.Has(RoleAIProxy) {
		t.Fatalf("ParseRoles(all) = %s, %v: want no aiproxy", r, err)
	}
}

// TestLoadAIProxyTestOrigins: -aiproxy.test-origins takes one explicit
// prefix=URL entry per route prefix, from the flag or the environment, and
// nothing else: no wildcard, no unknown prefix, no duplicate, no empty value,
// no path, query, fragment or user information. The error names the prefix and
// never the URL.
func TestLoadAIProxyTestOrigins(t *testing.T) {
	f := newFixture(t)
	c, err := Load(t.Context(), f.baseArgs(), testEnv(nil))
	if err != nil || c.AIProxy.TestOrigins != nil {
		t.Fatalf("default: %v, %v", c.AIProxy.TestOrigins, err)
	}
	const value = "openai=http://127.0.0.1:18090, deepseek=https://127.0.0.1:18090"
	want := map[string]string{"openai": "http://127.0.0.1:18090", "deepseek": "https://127.0.0.1:18090"}
	fromFlag, err := Load(t.Context(), append(f.baseArgs(), "-aiproxy.test-origins", value), testEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	fromEnv, err := Load(t.Context(), f.baseArgs(), testEnv(map[string]string{"BBRAFT_AIPROXY_TEST_ORIGINS": value}))
	if err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string]map[string]string{"flag": fromFlag.AIProxy.TestOrigins, "env": fromEnv.AIProxy.TestOrigins} {
		if len(got) != len(want) || got["openai"] != want["openai"] || got["deepseek"] != want["deepseek"] {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
	}

	bad := []struct{ name, value, mention string }{
		{"wildcard", "*=http://127.0.0.1:1", "*"},
		{"unknown prefix", "nosuch=http://127.0.0.1:1", "nosuch"},
		{"custom is not a provider", "custom=http://127.0.0.1:1", "custom"},
		{"duplicate", "openai=http://127.0.0.1:1,openai=http://127.0.0.1:2", "openai"},
		{"empty value", "openai=", "openai"},
		{"no equals", "openai", "prefix=URL"},
		{"empty entry", "openai=http://127.0.0.1:1,", "empty entry"},
		{"path", "openai=http://127.0.0.1:1/v1", "openai"},
		{"slash", "openai=http://127.0.0.1:1/", "openai"},
		{"query", "openai=http://127.0.0.1:1?a=b", "openai"},
		{"fragment", "openai=http://127.0.0.1:1#x", "openai"},
		{"user info", "openai=http://user:pw@127.0.0.1:1", "openai"},
		{"scheme", "openai=ftp://127.0.0.1:1", "openai"},
		{"no host", "openai=http://", "openai"},
	}
	for _, tt := range bad {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(t.Context(), append(f.baseArgs(), "-aiproxy.test-origins", tt.value), testEnv(nil))
			if err == nil || !strings.Contains(err.Error(), tt.mention) {
				t.Fatalf("error = %v, want one that mentions %q", err, tt.mention)
			}
			if strings.Contains(err.Error(), "127.0.0.1") || strings.Contains(err.Error(), "pw") {
				t.Fatalf("the error quotes the URL: %v", err)
			}
		})
	}
}

// TestLoadAIProxyAllowPrivateCustomAPIs: off by default; on from the flag or
// the environment; a value that is not a boolean refuses the start.
func TestLoadAIProxyAllowPrivateCustomAPIs(t *testing.T) {
	f := newFixture(t)
	c, err := Load(t.Context(), f.baseArgs(), testEnv(nil))
	if err != nil || c.AIProxy.AllowPrivateCustomAPIs {
		t.Fatalf("default: %v, %v", c.AIProxy.AllowPrivateCustomAPIs, err)
	}
	c, err = Load(t.Context(), append(f.baseArgs(), "-aiproxy.allow-private-custom-apis"), testEnv(nil))
	if err != nil || !c.AIProxy.AllowPrivateCustomAPIs {
		t.Fatalf("flag: %v, %v", c.AIProxy.AllowPrivateCustomAPIs, err)
	}
	c, err = Load(t.Context(), f.baseArgs(), testEnv(map[string]string{"BBRAFT_AIPROXY_ALLOW_PRIVATE_CUSTOM_APIS": "true"}))
	if err != nil || !c.AIProxy.AllowPrivateCustomAPIs {
		t.Fatalf("env: %v, %v", c.AIProxy.AllowPrivateCustomAPIs, err)
	}
	if _, err = Load(t.Context(), f.baseArgs(), testEnv(map[string]string{"BBRAFT_AIPROXY_ALLOW_PRIVATE_CUSTOM_APIS": "maybe"})); err == nil {
		t.Fatal("a value that is not a boolean was accepted")
	}
}
