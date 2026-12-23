package lifecycle

import (
	"regexp"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestVMIdentity(t *testing.T) {
	t.Parallel()
	const mid = "0123456789abcdef0123456789abcdef"
	hostRE := regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)
	tests := []struct {
		name         string
		sbx          db.Sandbox
		wantMachine  string
		wantHostname string
	}{
		{"phase 5 sandbox", db.Sandbox{ID: "bx_abcd2345", MachineID: mid}, mid, "bx-abcd2345"},
		{"long id", db.Sandbox{ID: "bx_abcdefghjkmnpqrstvwxyz2345", MachineID: mid}, mid, "bx-abcdefghjkmnpqrstvwxyz2345"},
		{"no machine id keeps the disk's name", db.Sandbox{ID: "bx_abcd2345"}, "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			machine, host := vmIdentity(tc.sbx)
			if machine != tc.wantMachine || host != tc.wantHostname {
				t.Fatalf("vmIdentity = %q, %q; want %q, %q", machine, host, tc.wantMachine, tc.wantHostname)
			}
			if host != "" && (len(host) > 63 || !hostRE.MatchString(host)) {
				t.Fatalf("hostname %q is not a valid host label", host)
			}
		})
	}
}
