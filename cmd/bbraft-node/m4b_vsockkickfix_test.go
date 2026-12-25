package main

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node"
)

// TestM4bParseFlagsVsockKickFix covers -node.vsock-kick-fix: auto by default,
// the environment fallback, the flag over it, and what is refused.
func TestM4bParseFlagsVsockKickFix(t *testing.T) {
	const env = "BBRAFT_NODE_VSOCK_KICK_FIX"
	for _, tt := range []struct {
		name    string
		args    []string
		env     map[string]string
		want    string
		wantErr string
	}{
		{name: "default", want: "auto"},
		{name: "flag present", args: []string{"-node.vsock-kick-fix=present"}, want: "present"},
		{name: "flag absent", args: []string{"-node.vsock-kick-fix=absent"}, want: "absent"},
		{name: "flag auto", args: []string{"-node.vsock-kick-fix=auto"}, want: "auto"},
		{name: "env", env: map[string]string{env: "absent"}, want: "absent"},
		{name: "flag wins over env", args: []string{"-node.vsock-kick-fix=present"}, env: map[string]string{env: "absent"}, want: "present"},
		{name: "bad flag", args: []string{"-node.vsock-kick-fix=maybe"}, wantErr: `node.vsock-kick-fix: vsock kick fix "maybe"`},
		{name: "bad case", args: []string{"-node.vsock-kick-fix=Present"}, wantErr: "node.vsock-kick-fix"},
		{name: "bad env", env: map[string]string{env: "yes"}, wantErr: "node.vsock-kick-fix"},
		{name: "empty flag", args: []string{"-node.vsock-kick-fix="}, wantErr: "node.vsock-kick-fix is empty"},
	} {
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
			if o.vsockKickFix != tt.want {
				t.Errorf("vsockKickFix = %q, want %q", o.vsockKickFix, tt.want)
			}
		})
	}
}

// TestM4bRunVsockKickFixWiring: a tap-mode node passes the flag to the manager.
func TestM4bRunVsockKickFixWiring(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
		want string
	}{{"default", nil, node.VsockKickFixAuto}, {"present", []string{"-node.vsock-kick-fix=present"}, "present"}, {"absent", []string{"-node.vsock-kick-fix=absent"}, "absent"}} {
		t.Run(tt.name, func(t *testing.T) {
			f := newJailFixture(t)
			f.args = append(f.args, tt.args...)
			reclaimer := &node.JailReclaimer{}
			f.d.newReclaimer = func(context.Context, string, string) (*node.JailReclaimer, error) { return reclaimer, nil }
			if err := f.run(t); err != nil {
				t.Fatal(err)
			}
			if got := f.s.nodeCfg.VsockKickFix; got != tt.want {
				t.Errorf("VsockKickFix = %q, want %q", got, tt.want)
			}
		})
	}
}
