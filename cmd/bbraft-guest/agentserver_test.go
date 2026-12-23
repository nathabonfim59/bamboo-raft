package main

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

func TestParseAgentServerFlags(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want agentServerConfig
	}{
		{"defaults", nil, nil, agentServerConfig{
			addr:     "127.0.0.1:7999",
			stateDir: filepath.Join(home, ".bbraft", "agents"),
			home:     home,
			socket:   guestcall.DefaultSocket,
			envDir:   "/run/bbraft/env",
		}},
		{"environment", nil, map[string]string{"BBRAFT_AGENT_STATE_DIR": "/srv/agents", "BBRAFT_AGENT_ADDR": "127.0.0.1:8000"},
			agentServerConfig{addr: "127.0.0.1:8000", stateDir: "/srv/agents", home: home, socket: guestcall.DefaultSocket, envDir: "/run/bbraft/env"}},
		{"flags over environment", []string{"-agent.state-dir", "/flag/agents"}, map[string]string{"BBRAFT_AGENT_STATE_DIR": "/srv/agents"},
			agentServerConfig{addr: "127.0.0.1:7999", stateDir: "/flag/agents", home: home, socket: guestcall.DefaultSocket, envDir: "/run/bbraft/env"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{"BBRAFT_AGENT_ADDR", "BBRAFT_AGENT_STATE_DIR", "BBRAFT_AGENT_ENV_DIR", "BBRAFT_GUEST_SOCKET"} {
				t.Setenv(name, "") // restored after the test
				os.Unsetenv(name)
			}
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			got, err := parseAgentServerFlags(tt.args, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if *got != tt.want {
				t.Fatalf("config = %+v, want %+v", *got, tt.want)
			}
		})
	}
	if _, err := parseAgentServerFlags([]string{"extra"}, io.Discard); err == nil {
		t.Fatal("an argument was accepted")
	}
}
