package main

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/mdlayher/vsock"
)

// TestListenAnyCID checks the CID the agent binds is VMADDR_CID_ANY whatever
// is configured, and that a configured CID only logs a warning. No real vsock
// is needed: the listen call is a recorder.
func TestListenAnyCID(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		cid      uint64
		wantWarn bool
	}{
		{"unset", 0, false},
		{"old image setting", 3, true},
		{"large guest cid", 1000000, true},
		{"any itself", 0xFFFFFFFF, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			log := slog.New(slog.NewTextHandler(&logs, nil))
			var gotCID, gotPort uint32
			calls := 0
			_, err := listenVsock(10789, tc.cid, log, func(cid, port uint32, _ *vsock.Config) (*vsock.Listener, error) {
				calls++
				gotCID, gotPort = cid, port
				return nil, errors.New("recorder: no real vsock")
			})
			if err == nil {
				t.Fatal("listenVsock returned no error from the failing recorder")
			}
			if calls != 1 || gotCID != 0xFFFFFFFF || gotPort != 10789 {
				t.Errorf("listen called %d times with cid %#x port %d, want once with VMADDR_CID_ANY port 10789", calls, gotCID, gotPort)
			}
			if got := strings.Contains(logs.String(), "level=WARN"); got != tc.wantWarn {
				t.Errorf("warning logged = %v, want %v (log %q)", got, tc.wantWarn, logs.String())
			}
			if n := strings.Count(logs.String(), "\n"); n > 1 {
				t.Errorf("%d log lines, want at most one", n)
			}
		})
	}
}
