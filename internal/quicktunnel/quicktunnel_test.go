package quicktunnel_test

// The scripts for real, in the fake node's sandboxes, with a stand-in for
// cloudflared that quicktunneltest serves. No test reaches Cloudflare.

import (
	"errors"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/quicktunnel"
	"github.com/nathabonfim59/bamboo-raft/internal/quicktunnel/quicktunneltest"
)

const sandbox = "bx_23456789"

func node(t *testing.T) nodev1.NodeClient {
	t.Helper()
	client := quicktunneltest.Client(t, nodefake.New("node-a", t.TempDir()))
	if _, err := client.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: sandbox, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatal(err)
	}
	return client
}

func running(t *testing.T, client nodev1.NodeClient) map[int]bool {
	t.Helper()
	got, err := quicktunnel.Running(t.Context(), client, sandbox, 300, 3000, 4000)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestTunnel: a tunnel starts once, goes on after the call, and ends alone.
func TestTunnel(t *testing.T) {
	client := node(t)
	release := quicktunneltest.Release(t, quicktunneltest.Works)
	quicktunneltest.StopAtEnd(t, client, sandbox, 300, 3000, 4000)
	first, err := release.Start(t.Context(), client, sandbox, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := release.Start(t.Context(), client, sandbox, 3000); err != nil || again != first {
		t.Errorf("a second start = %q, %v; want %q", again, err, first)
	}
	if other, err := release.Start(t.Context(), client, sandbox, 300); err != nil || other == first {
		t.Errorf("another port = %q, %v; want an address of its own", other, err)
	}
	if got := running(t, client); len(got) != 2 || !got[300] || !got[3000] {
		t.Fatalf("running = %v, want 300 and 3000", got)
	}
	// 300 is the start of 3000.
	if err := quicktunnel.Stop(t.Context(), client, sandbox, 300, 4000); err != nil {
		t.Fatal(err)
	}
	if got := running(t, client); len(got) != 1 || !got[3000] {
		t.Errorf("running = %v, want 3000 alone", got)
	}
}

// TestLogRotates: cloudflared writes only to the log that it rotates itself, and a
// tunnel keeps its address and its process when the log no longer has the address.
func TestLogRotates(t *testing.T) {
	client := node(t)
	release := quicktunneltest.Release(t, quicktunneltest.Works)
	quicktunneltest.StopAtEnd(t, client, sandbox, 3000)
	first, err := release.Start(t.Context(), client, sandbox, 3000)
	if err != nil {
		t.Fatal(err)
	}
	const pid = `pgrep -f -- "$HOME/.cache/bbraft/tunnels/cloudflared-test .*:3000$"`
	before := guest(t, client, pid)
	if before == "" {
		t.Fatal("no process")
	}
	files := guest(t, client, `cd ~/.cache/bbraft/tunnels && ls 3000 && grep -rl --exclude='cloudflared-*' Registered . && : >3000/cloudflared.log`)
	if want := "address\ncloudflared.log\n./3000/cloudflared.log\n"; files != want {
		t.Errorf("files = %q, want %q", files, want)
	}
	if again, err := release.Start(t.Context(), client, sandbox, 3000); err != nil || again != first {
		t.Errorf("a start after the rotation = %q, %v; want %q", again, err, first)
	}
	if after := guest(t, client, pid); after != before {
		t.Errorf("process = %q, want %q still", after, before)
	}
	if err := quicktunnel.Stop(t.Context(), client, sandbox, 3000); err != nil {
		t.Fatal(err)
	}
	if left := guest(t, client, `ls -d ~/.cache/bbraft/tunnels/3000 2>/dev/null || :`); left != "" {
		t.Errorf("left after the stop: %q", left)
	}
}

// guest returns what a command in the sandbox prints.
func guest(t *testing.T, client nodev1.NodeClient, command string) string {
	t.Helper()
	stream, err := client.Exec(t.Context(), &nodev1.ExecRequest{SandboxId: sandbox, Command: command, TimeoutSeconds: 10})
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	for {
		event, err := stream.Recv()
		if err != nil {
			t.Fatalf("%s: %v", command, err)
		}
		out.Write(event.GetStdout())
		if exit := event.GetExit(); exit != nil {
			if exit.ExitCode == nil || exit.GetExitCode() != 0 {
				t.Fatalf("%s: %v", command, exit)
			}
			return out.String()
		}
	}
}

// TestStartFails: no tunnel is left behind, and the error says whose fault it is.
func TestStartFails(t *testing.T) {
	wrong := quicktunneltest.Release(t, quicktunneltest.Works)
	wrong.SHA256 = strings.Repeat("0", 64)
	missing := quicktunneltest.Release(t, quicktunneltest.Works)
	missing.URL += "/missing"
	for _, tt := range []struct {
		name    string
		release quicktunnel.Release
		want    error
	}{
		{"another file", wrong, quicktunnel.ErrDownload},
		{"no file", missing, quicktunnel.ErrDownload},
		{"cloudflared ends", quicktunneltest.Release(t, quicktunneltest.Fails), quicktunnel.ErrNoTunnel},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := node(t)
			if url, err := tt.release.Start(t.Context(), client, sandbox, 3000); !errors.Is(err, tt.want) {
				t.Errorf("start = %q, %v; want %v", url, err, tt.want)
			}
			if got := running(t, client); len(got) != 0 {
				t.Errorf("running = %v, want none", got)
			}
		})
	}
}
