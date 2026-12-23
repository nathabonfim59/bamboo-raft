package main

import (
	"io"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node"
)

// TestParseFlagsLazy drives the lazy restore flags through their defaults,
// env fallbacks, precedence and range checks.
func TestParseFlagsLazy(t *testing.T) {
	type lazyFlags struct {
		parallel  int
		timeout   time.Duration
		window    time.Duration
		reconnect uint
	}
	def := lazyFlags{node.DefaultLazyFetchParallel, node.DefaultLazyFetchTimeout, node.DefaultReadOrderWindow, node.DefaultLazyReconnectSeconds}
	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		want    lazyFlags
		wantErr string
	}{
		{name: "defaults", want: def},
		{
			name: "env values",
			env: map[string]string{
				"BBRAFT_NODE_LAZY_FETCH_PARALLEL":    "64",
				"BBRAFT_NODE_LAZY_FETCH_TIMEOUT":     "10s",
				"BBRAFT_NODE_READ_ORDER_WINDOW":      "0",
				"BBRAFT_NODE_LAZY_RECONNECT_SECONDS": "3600",
			},
			want: lazyFlags{64, 10 * time.Second, 0, 3600},
		},
		{
			name: "flags win over env",
			args: []string{"-node.lazy-fetch-parallel=1", "-node.lazy-fetch-timeout=1h", "-node.read-order-window=10m", "-node.lazy-reconnect-seconds=1"},
			env:  map[string]string{"BBRAFT_NODE_LAZY_FETCH_PARALLEL": "9", "BBRAFT_NODE_READ_ORDER_WINDOW": "1s"},
			want: lazyFlags{1, time.Hour, 10 * time.Minute, 1},
		},
		{name: "parallel zero", args: []string{"-node.lazy-fetch-parallel=0"}, wantErr: "node.lazy-fetch-parallel"},
		{name: "parallel 65", args: []string{"-node.lazy-fetch-parallel=65"}, wantErr: "node.lazy-fetch-parallel"},
		{name: "timeout too short", args: []string{"-node.lazy-fetch-timeout=9s"}, wantErr: "node.lazy-fetch-timeout"},
		{name: "timeout too long", args: []string{"-node.lazy-fetch-timeout=61m"}, wantErr: "node.lazy-fetch-timeout"},
		{name: "window negative", args: []string{"-node.read-order-window=-1s"}, wantErr: "node.read-order-window"},
		{name: "window too long", args: []string{"-node.read-order-window=11m"}, wantErr: "node.read-order-window"},
		{name: "reconnect zero", args: []string{"-node.lazy-reconnect-seconds=0"}, wantErr: "node.lazy-reconnect-seconds"},
		{name: "reconnect too long", args: []string{"-node.lazy-reconnect-seconds=3601"}, wantErr: "node.lazy-reconnect-seconds"},
		{name: "malformed env names the variable", env: map[string]string{"BBRAFT_NODE_READ_ORDER_WINDOW": "soon"}, wantErr: "BBRAFT_NODE_READ_ORDER_WINDOW"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o, err := parseFlags(tt.args, io.Discard, testEnv(tt.env), okHostname)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseFlags error = %v, want one containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseFlags: %v", err)
			}
			if got := (lazyFlags{o.lazyFetchParallel, o.lazyFetchTimeout, o.readOrderWindow, o.lazyReconnectSeconds}); got != tt.want {
				t.Fatalf("lazy flags = %+v, want %+v", got, tt.want)
			}
		})
	}
}
