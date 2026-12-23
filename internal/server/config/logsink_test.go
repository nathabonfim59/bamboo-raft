package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadLogSinkSettings(t *testing.T) {
	f := newFixture(t)
	const planted = "sinkuser:plantedSinkSecret42"
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want LogSink
		err  string
	}{
		{name: "off by default", want: LogSink{}},
		{name: "url only", args: []string{"-logs.loki-url=http://logs.example.test:3100"},
			want: LogSink{URL: "http://logs.example.test:3100"}},
		{name: "everything", args: []string{
			"-logs.loki-url=https://logs.example.test/base/", "-logs.loki-tenant=bbraft",
			"-logs.loki-output", "-logs.loki-retention=720h", "-logs.loki-queue-mib=16"},
			want: LogSink{URL: "https://logs.example.test/base/", Tenant: "bbraft", Output: true,
				Retention: 720 * time.Hour, QueueMiB: 16}},
		{name: "environment", env: map[string]string{
			"BBRAFT_LOGS_LOKI_URL":       "http://logs.example.test:3100",
			"BBRAFT_LOGS_LOKI_OUTPUT":    "true",
			"BBRAFT_LOGS_LOKI_RETENTION": "48h"},
			want: LogSink{URL: "http://logs.example.test:3100", Output: true, Retention: 48 * time.Hour}},
		{name: "retention without a url: a process that only accepts deletions",
			args: []string{"-logs.loki-retention=24h"}, want: LogSink{Retention: 24 * time.Hour}},
		{name: "user information refused", args: []string{"-logs.loki-url=http://" + planted + "@logs.example.test"},
			err: "user information"},
		{name: "user name alone refused", args: []string{"-logs.loki-url=http://plantedSinkSecret42@logs.example.test"},
			err: "user information"},
		{name: "output without retention", args: []string{"-logs.loki-url=http://logs.example.test", "-logs.loki-output"},
			err: "logs.loki-retention"},
		{name: "output with zero retention", args: []string{"-logs.loki-url=http://logs.example.test", "-logs.loki-output",
			"-logs.loki-retention=0s"}, err: "logs.loki-retention"},
		{name: "negative retention", args: []string{"-logs.loki-retention=-1h"}, err: "logs.loki-retention"},
		{name: "retention not a duration", args: []string{"-logs.loki-retention=30 days"}, err: "logs.loki-retention"},
		{name: "output without url", args: []string{"-logs.loki-output", "-logs.loki-retention=1h"}, err: "logs.loki-url"},
		{name: "tenant without url", args: []string{"-logs.loki-tenant=x"}, err: "logs.loki-url"},
		{name: "tenant with a space", args: []string{"-logs.loki-url=http://logs.example.test", "-logs.loki-tenant=a b"},
			err: "logs.loki-tenant"},
		{name: "scheme", args: []string{"-logs.loki-url=ftp://logs.example.test"}, err: "http or https"},
		{name: "no host", args: []string{"-logs.loki-url=http:///x"}, err: "no host"},
		{name: "query", args: []string{"-logs.loki-url=http://logs.example.test/?a=b"}, err: "query"},
		{name: "negative queue", args: []string{"-logs.loki-url=http://logs.example.test", "-logs.loki-queue-mib=-1"},
			err: "logs.loki-queue-mib"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Load error = %v, want it to name %q", err, tt.err)
				}
				if strings.Contains(err.Error(), "plantedSinkSecret42") {
					t.Fatal("the error repeats the URL's user information")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.LogSink != tt.want {
				t.Errorf("LogSink = %+v, want %+v", c.LogSink, tt.want)
			}
			if c.LogSink.Enabled() != (tt.want.URL != "") {
				t.Errorf("Enabled = %v", c.LogSink.Enabled())
			}
		})
	}
}

func TestLogSinkQueueBytes(t *testing.T) {
	if got := (LogSink{}).QueueBytes(); got != 0 {
		t.Errorf("default QueueBytes = %d, want 0", got)
	}
	if got := (LogSink{QueueMiB: 3}).QueueBytes(); got != 3<<20 {
		t.Errorf("QueueBytes = %d", got)
	}
}
