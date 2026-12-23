package node

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// callsMaxExecBody bounds the bodies callsGuestCall passes: the body travels
// base64 inside the Exec command line, which one argv string caps.
const callsMaxExecBody = 64 << 10

// callsGuestCall is the KVM conformance runs' nodetest.GuestCallFunc: it
// makes the call as an in-VM tool does, by Exec'ing
// `bbraft-guest call METHOD PATH -body-file - -sandbox-id ID` in the VM,
// and maps its one-line JSON answer ({"status","contentType","body"} or
// {"code","message"}) to a result or a status error with that code.
func callsGuestCall(ctx context.Context, t *testing.T, c nodev1.NodeClient, sandboxID string, call *nodev1.GuestCall) (*nodev1.GuestCallResult, error) {
	t.Helper()
	if len(call.GetBody()) > callsMaxExecBody {
		return nil, fmt.Errorf("callsGuestCall: body of %d bytes, at most %d through Exec", len(call.GetBody()), callsMaxExecBody)
	}
	args := []string{"/usr/local/bin/bbraft-guest", "call", call.GetMethod(), call.GetPath(), "-body-file", "-"}
	if id := call.GetSandboxId(); id != "" {
		args = append(args, "-sandbox-id", id)
	}
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = callsShellQuote(a)
	}
	command := fmt.Sprintf("printf %%s %s | base64 -d | %s",
		callsShellQuote(base64.StdEncoding.EncodeToString(call.GetBody())), strings.Join(quoted, " "))
	res, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: sandboxID, Command: command})
	if err != nil {
		return nil, fmt.Errorf("callsGuestCall: exec: %w", err)
	}
	var out struct {
		Status      uint32 `json:"status"`
		ContentType string `json:"contentType"`
		Body        []byte `json:"body"`
		Code        string `json:"code"`
		Message     string `json:"message"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &out); err != nil {
		return nil, fmt.Errorf("callsGuestCall: bbraft-guest call printed %q (stderr %q, exit %v): %w", res.Stdout, res.Stderr, res.Exit, err)
	}
	if out.Code != "" {
		var code codes.Code
		if err := code.UnmarshalJSON([]byte(strconv.Quote(out.Code))); err != nil {
			return nil, fmt.Errorf("callsGuestCall: unknown code %q: %w", out.Code, err)
		}
		return nil, status.Error(code, out.Message)
	}
	return &nodev1.GuestCallResult{Status: out.Status, ContentType: out.ContentType, Body: out.Body}, nil
}

// callsShellQuote quotes s as one bash word.
func callsShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
