package edge

import (
	"strings"
	"testing"
)

func TestParseHost(t *testing.T) {
	s := &Server{domain: testDomain, apiHost: "api.example.test"}
	port := func(sub string, n int) hostTarget { return hostTarget{kind: kindPort, subdomain: sub, port: n} }
	unknown := hostTarget{}
	long := strings.Repeat("a", 40)
	tests := []struct {
		host string
		want hostTarget
	}{
		{"my-app-3000.on.example.test", port("my-app", 3000)},
		{"abc-1.on.example.test", port("abc", 1)},
		{"abc-65535.on.example.test", port("abc", 65535)},
		{"red-blue-fox-80.on.example.test", port("red-blue-fox", 80)},
		{"My-App-3000.ON.Example.Test", port("my-app", 3000)},
		{"my-app-3000.on.example.test:8443", port("my-app", 3000)},
		{"my-app-3000.on.example.test:443", port("my-app", 3000)},
		{long + "-80.on.example.test", port(long, 80)},
		{"my-app-desktop.on.example.test", hostTarget{kind: kindDesktop, subdomain: "my-app"}},
		{"My-App-Desktop.on.example.test:8443", hostTarget{kind: kindDesktop, subdomain: "my-app"}},
		{"api.example.test", hostTarget{kind: kindAPI}},
		{"API.Example.Test:8443", hostTarget{kind: kindAPI}},

		{"", unknown},
		{"on.example.test", unknown},
		{".on.example.test", unknown},
		{"my-app.on.example.test", unknown},
		{"abc.on.example.test", unknown},
		{"-80.on.example.test", unknown},
		{"abc-.on.example.test", unknown},
		{"abc-0.on.example.test", unknown},
		{"abc-080.on.example.test", unknown},
		{"abc-65536.on.example.test", unknown},
		{"abc-99999999999999999999.on.example.test", unknown},
		{"abc-+80.on.example.test", unknown},
		{"abc-8a.on.example.test", unknown},
		{"abc--80.on.example.test", unknown},
		{"ab-80.on.example.test", unknown},
		{long + "a-80.on.example.test", unknown},
		{"a_c-80.on.example.test", unknown},
		{"abc-1-80.on.example.test", unknown},
		{"my-app-browser.on.example.test", hostTarget{kind: kindBrowser, subdomain: "my-app"}},
		{"My-App-Browser.on.example.test:8443", hostTarget{kind: kindBrowser, subdomain: "my-app"}},
		{"abc-browser-80.on.example.test", unknown},
		{"abc-80-browser.on.example.test", unknown},
		{"abc-desktop-80.on.example.test", unknown},
		{"abc-80-desktop.on.example.test", unknown},
		{"x.abc-80.on.example.test", unknown},
		{"abc-80.x.on.example.test", unknown},
		{"abc-80.on.example.test.", unknown},
		{"abc-80.on.example.test.example.com", unknown},
		{"abc-80xon.example.test", unknown},
		{"abc-80.on.example.com", unknown},
		{"abc-80.on.example.test:", unknown},
		{"abc-80.on.example.test:http", unknown},
		{"abc-80.on.example.test:1:2", unknown},
		{"x.api.example.test", unknown},
		{"203.0.113.10", unknown},
		{"[2001:db8::1]:443", unknown},
	}
	for _, tt := range tests {
		if got := s.parseHost(tt.host); got != tt.want {
			t.Errorf("parseHost(%q) = %+v, want %+v", tt.host, got, tt.want)
		}
	}
}
