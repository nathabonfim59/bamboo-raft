package node

// VM health on real VMs: the hook the TAP-mode conformance runs pass to
// nodetest to make a VM fail its probes.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// healthDegradeRules make the guest drop every new inbound TCP connection, so
// the node's connection to the health port times out while the guest agent,
// reached over vsock (which is not IP), still answers.
var healthDegradeRules = []string{
	"nft add table inet bbraft_test",
	"nft add chain inet bbraft_test in '{ type filter hook input priority -10; policy accept; }'",
	"nft add rule inet bbraft_test in iif lo accept",
	"nft add rule inet bbraft_test in ct state established,related accept",
	"nft add rule inet bbraft_test in 'tcp flags syn drop'",
}

const healthRestoreRules = "sudo nft delete table inet bbraft_test"

// healthDegrade is the TAP-mode runs' nodetest.DegradeFunc: the VM turns
// DEGRADED network_unreachable until restore removes the rules.
func healthDegrade(ctx context.Context, t *testing.T, c nodev1.NodeClient, sandboxID string) (func(), error) {
	commands := make([]string, len(healthDegradeRules))
	for i, rule := range healthDegradeRules {
		commands[i] = "sudo " + rule
	}
	res, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: sandboxID, Command: strings.Join(commands, " && ")})
	if err != nil {
		return nil, fmt.Errorf("add the drop rules: %w", err)
	}
	if code := res.Exit.GetExitCode(); code != 0 {
		return nil, fmt.Errorf("add the drop rules: exit %d: %s", code, res.Stderr)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		res, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: sandboxID, Command: healthRestoreRules})
		switch status.Code(err) {
		case codes.OK:
			if code := res.Exit.GetExitCode(); code != 0 {
				t.Errorf("remove the drop rules of %s: exit %d: %s", sandboxID, code, res.Stderr)
			}
		case codes.NotFound, codes.FailedPrecondition:
		default:
			t.Errorf("remove the drop rules of %s: %v", sandboxID, err)
		}
	}, nil
}
