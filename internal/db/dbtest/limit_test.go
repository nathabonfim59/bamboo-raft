package dbtest

import (
	"fmt"
	"strings"
	"testing"
)

// TestRequireAllRefusesLowLimit runs the gate that every helper passes, with a
// requirement one above what the server allows: the failure names the server's
// limit, the requirement and the script that raises the limit, and not the
// password. At the limit the gate lets the test through. It needs
// BBRAFT_TEST_DATABASE_URL.
func TestRequireAllRefusesLowLimit(t *testing.T) {
	server := PoolConfig(t).ConnConfig
	limit, err := maxConnections(server)
	if err != nil {
		t.Fatalf("read max_connections: %v", err)
	}
	t.Setenv("BBRAFT_TEST_REQUIRE_ALL", "1")
	before := requiredConnections
	t.Cleanup(func() { requiredConnections = before })

	requiredConnections = limit + 1
	r := &recorder{TB: t, name: t.Name()}
	got := r.fatalOf(func() { PoolConfig(r) })
	want := fmt.Sprintf("max_connections is %d, the tests need at least %d", limit, limit+1)
	for _, part := range []string{want, "sh scripts/test-db-connections.sh --test-machine"} {
		if !strings.Contains(got, part) {
			t.Fatalf("the gate said %q, want %q in it", got, part)
		}
	}
	if server.Password != "" && strings.Contains(got, server.Password) {
		t.Error("the gate's failure holds the password")
	}

	requiredConnections = limit
	PoolConfig(t)
}
