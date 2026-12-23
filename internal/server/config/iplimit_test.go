package config

import (
	"testing"
)

// TestIPLimitFlags covers the -server.ip-rate-limit, -server.ip-rate-limit-tracked
// and -server.trusted-proxies wiring: defaults, explicit flags, env fallback
// and validation bounds.
func TestIPLimitFlags(t *testing.T) {
	f := newFixture(t)

	t.Run("defaults", func(t *testing.T) {
		c, err := Load(t.Context(), f.baseArgs(), noEnv)
		if err != nil {
			t.Fatal(err)
		}
		if c.Server.IPRateLimit != DefaultIPRateLimit || c.Server.IPRateLimitTracked != DefaultIPRateLimitTracked {
			t.Errorf("defaults = %d/%d", c.Server.IPRateLimit, c.Server.IPRateLimitTracked)
		}
		if c.Server.TrustedProxies != nil {
			t.Errorf("trusted proxies default = %v, want nil", c.Server.TrustedProxies)
		}
	})

	t.Run("flags", func(t *testing.T) {
		args := append(f.baseArgs(),
			"-server.ip-rate-limit", "250",
			"-server.ip-rate-limit-tracked", "50",
			"-server.trusted-proxies", "10.0.0.0/8, 203.0.113.0/24")
		c, err := Load(t.Context(), args, noEnv)
		if err != nil {
			t.Fatal(err)
		}
		if c.Server.IPRateLimit != 250 || c.Server.IPRateLimitTracked != 50 {
			t.Errorf("limits = %d/%d", c.Server.IPRateLimit, c.Server.IPRateLimitTracked)
		}
		if len(c.Server.TrustedProxies) != 2 ||
			c.Server.TrustedProxies[0].String() != "10.0.0.0/8" ||
			c.Server.TrustedProxies[1].String() != "203.0.113.0/24" {
			t.Errorf("trusted proxies = %v", c.Server.TrustedProxies)
		}
	})

	t.Run("env fallback", func(t *testing.T) {
		env := testEnv(map[string]string{
			"BBRAFT_SERVER_IP_RATE_LIMIT":   "123",
			"BBRAFT_SERVER_TRUSTED_PROXIES": "192.0.2.0/24",
		})
		c, err := Load(t.Context(), f.baseArgs(), env)
		if err != nil {
			t.Fatal(err)
		}
		if c.Server.IPRateLimit != 123 {
			t.Errorf("env limit = %d", c.Server.IPRateLimit)
		}
		if len(c.Server.TrustedProxies) != 1 || c.Server.TrustedProxies[0].String() != "192.0.2.0/24" {
			t.Errorf("env trusted proxies = %v", c.Server.TrustedProxies)
		}
	})

	for _, tc := range []struct {
		name string
		args []string
	}{
		{"negative limit", []string{"-server.ip-rate-limit", "-1"}},
		{"zero tracked", []string{"-server.ip-rate-limit-tracked", "0"}},
		{"bad cidr", []string{"-server.trusted-proxies", "not-a-cidr"}},
		{"bad cidr in list", []string{"-server.trusted-proxies", "10.0.0.0/8,bad"}},
	} {
		t.Run("reject "+tc.name, func(t *testing.T) {
			if _, err := Load(t.Context(), append(f.baseArgs(), tc.args...), noEnv); err == nil {
				t.Errorf("%v: expected error", tc.args)
			}
		})
	}
}
