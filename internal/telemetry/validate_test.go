package telemetry

import (
	"errors"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// TestNormalizeEndpoint: the suffixes go, 443 and 4318 are the only ports, nothing but
// https, and no query; the refusals name no part of the URL.
func TestNormalizeEndpoint(t *testing.T) {
	tests := []struct {
		raw          string
		allowPrivate bool
		want         string
		err          error
	}{
		{raw: "https://otlp.example.com", want: "https://otlp.example.com"},
		{raw: "https://otlp.example.com/", want: "https://otlp.example.com"},
		{raw: "https://OTLP.Example.com:443/", want: "https://otlp.example.com"},
		{raw: "https://otlp.example.com:4318", want: "https://otlp.example.com:4318"},
		{raw: "https://otlp.example.com/v1/metrics", want: "https://otlp.example.com"},
		{raw: "https://otlp.example.com/v1/logs/", want: "https://otlp.example.com"},
		{raw: "https://otlp.example.com/team/a/v1/metrics", want: "https://otlp.example.com/team/a"},
		{raw: "https://otlp.example.com/v1/metrics/v1/logs", want: "https://otlp.example.com/v1/metrics"},
		{raw: " https://otlp.example.com ", want: "https://otlp.example.com"},
		{raw: "https://otlp.example.com/x?key=1", err: ErrEndpointQuery},
		{raw: "https://otlp.example.com/x?", err: ErrEndpointQuery},
		{raw: "http://otlp.example.com", err: outbound.ErrURLScheme},
		{raw: "https://otlp.example.com:80", err: outbound.ErrURLPort},
		{raw: "https://otlp.example.com:22", err: outbound.ErrURLPort},
		{raw: "https://otlp.example.com:4317", err: outbound.ErrURLPort},
		{raw: "https://otlp.example.com:8443", err: outbound.ErrURLPort},
		{raw: "https://user:pw@otlp.example.com", err: outbound.ErrURLUserinfo},
		{raw: "https://otlp.example.com/#x", err: outbound.ErrURLFragment},
		{raw: "https://127.0.0.1", err: outbound.ErrURLPrivate},
		{raw: "https://localhost", err: outbound.ErrURLPrivate},
		{raw: "https://10.0.0.1:4318", err: outbound.ErrURLPrivate},
		{raw: "https://127.0.0.1:9999", allowPrivate: true, want: "https://127.0.0.1:9999"},
		{raw: "", err: outbound.ErrURLInvalid},
		{raw: "otlp.example.com", err: outbound.ErrURLInvalid},
	}
	for _, tt := range tests {
		got, err := NormalizeEndpoint(tt.raw, tt.allowPrivate)
		if tt.err != nil {
			if !errors.Is(err, tt.err) {
				t.Errorf("%q: error %v, want %v", tt.raw, err, tt.err)
			} else if strings.Contains(err.Error(), "otlp.example.com") || strings.Contains(err.Error(), "pw") {
				t.Errorf("%q: the error repeats the URL: %v", tt.raw, err)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("%q = %q, %v; want %q", tt.raw, got, err, tt.want)
		}
	}
}

// TestValidateHeaders: the bounds, the names the exporter owns, duplicates in other case,
// and values that could end a header line; no message shows a value.
func TestValidateHeaders(t *testing.T) {
	many := map[string]string{}
	for i := range 21 {
		many["h"+string(rune('a'+i))] = "v"
	}
	twenty := map[string]string{}
	for i := range 20 {
		twenty["h"+string(rune('a'+i))] = "v"
	}
	const secret = "PLANTED-HEADER-VALUE"
	tests := []struct {
		name    string
		headers map[string]string
		ok      bool
	}{
		{"none", nil, true},
		{"one", map[string]string{"X-Api-Key": secret}, true},
		{"authorization", map[string]string{"Authorization": "Bearer " + secret}, true},
		{"twenty", twenty, true},
		{"21", many, false},
		{"value at the limit", map[string]string{"x": strings.Repeat("a", MaxHeaderValue)}, true},
		{"value over the limit", map[string]string{"x": strings.Repeat("a", MaxHeaderValue+1)}, false},
		{"empty value", map[string]string{"x": ""}, false},
		{"empty name", map[string]string{"": secret}, false},
		{"name with a space", map[string]string{"x y": secret}, false},
		{"name with a colon", map[string]string{"x:y": secret}, false},
		{"name too long", map[string]string{strings.Repeat("a", 129): secret}, false},
		{"duplicate in other case", map[string]string{"X-Key": secret, "x-key": secret}, false},
		{"host", map[string]string{"Host": secret}, false},
		{"content-length", map[string]string{"content-length": "1"}, false},
		{"Content-Type", map[string]string{"Content-Type": "text/plain"}, false},
		{"connection", map[string]string{"Connection": "close"}, false},
		{"proxy header", map[string]string{"Proxy-Authorization": secret}, false},
		{"user-agent", map[string]string{"User-Agent": secret}, false},
		{"newline in value", map[string]string{"x": "a\r\nX-Injected: " + secret}, false},
		{"nul in value", map[string]string{"x": "a\x00" + secret}, false},
		{"tab in value", map[string]string{"x": "a\tb"}, true},
		{"non-ascii value", map[string]string{"x": "café" + secret}, false},
		{"del in value", map[string]string{"x": "a\x7f"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateHeaders(tt.headers)
			if (err == nil) != tt.ok {
				t.Fatalf("error %v, want ok=%v", err, tt.ok)
			}
			if err != nil && strings.Contains(err.Error(), secret) {
				t.Fatalf("the error shows a value: %v", err)
			}
			if err == nil {
				if len(got) != len(tt.headers) {
					t.Fatalf("%d headers back, %d given", len(got), len(tt.headers))
				}
				for i, h := range got {
					if h.Name != strings.ToLower(h.Name) || i > 0 && got[i-1].Name >= h.Name {
						t.Fatalf("not lower-case and sorted: %v", got)
					}
				}
			}
		})
	}
}
