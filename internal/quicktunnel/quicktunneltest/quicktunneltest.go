// Package quicktunneltest stands in for cloudflared in tests of quick tunnels.
package quicktunneltest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/quicktunnel"
)

// What the stand-in does. It logs what cloudflared logs, the address of the
// service it asks among it, to its --log-directory and to stderr.
const (
	Works = `#!/bin/bash
while [ $# -gt 1 ]; do
	case $1 in
	--log-directory) log=$2/cloudflared.log ;;
	--url) port=${2##*:} ;;
	esac
	shift
done
{
	echo "INF Requesting https://api.trycloudflare.com/tunnel"
	echo "INF |  https://port-$port-test.trycloudflare.com  |"
	echo "INF Registered tunnel connection connIndex=0"
} | tee -a "$log" >&2
while :; do sleep 0.2; done
`
	Fails = `#!/bin/bash
echo "ERR Post https://api.trycloudflare.com/tunnel: no route" >&2
exit 1
`
)

// Release serves program as a release of cloudflared until the test ends.
func Release(t *testing.T, program string) quicktunnel.Release {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/cloudflared" {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte(program))
	}))
	t.Cleanup(server.Close)
	sum := sha256.Sum256([]byte(program))
	return quicktunnel.Release{Version: "test", URL: server.URL + "/cloudflared", SHA256: hex.EncodeToString(sum[:])}
}

// StopAtEnd ends the tunnels to ports when the test does: the fake node's
// processes are the machine's own.
func StopAtEnd(t *testing.T, node quicktunnel.Execer, sandboxID string, ports ...int) {
	t.Cleanup(func() {
		if err := quicktunnel.Stop(context.WithoutCancel(t.Context()), node, sandboxID, ports...); err != nil {
			t.Errorf("stop the tunnels: %v", err)
		}
	})
}

// Client serves a fake node until the test ends.
func Client(t *testing.T, node *nodefake.Node) nodev1.NodeClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	node.Register(server)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return nodev1.NewNodeClient(conn)
}
