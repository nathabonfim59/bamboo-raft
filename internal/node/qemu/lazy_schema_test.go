package qemu

import (
	"slices"
	"testing"
)

// TestLazySchemaSupport needs no QEMU: it derives fixtures from the 8.2
// excerpt (which carries block-stream and the nbd blockdev driver) and checks
// that each lazy requirement removed is reported alone, and that Phase 2
// stays available.
func TestLazySchemaSupport(t *testing.T) {
	nbd := func(t *testing.T, f schemaFixture) map[string]any {
		return f.variant(t, f.args(t, "blockdev-add"), "nbd")
	}
	tests := []struct {
		name   string
		mutate func(t *testing.T, f schemaFixture) schemaFixture
		want   []string
	}{
		{"QEMU 8.2 excerpt", nil, nil},
		{"no block-stream", func(t *testing.T, f schemaFixture) schemaFixture {
			return f.dropCommand(t, "block-stream")
		}, []string{"command block-stream"}},
		{"no base-node", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropMember(t, f.args(t, "block-stream"), "base-node")
			return f
		}, []string{"block-stream argument base-node"}},
		{"no backing-file", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropMember(t, f.args(t, "block-stream"), "backing-file")
			return f
		}, []string{"block-stream argument backing-file"}},
		{"no on-error", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropMember(t, f.args(t, "block-stream"), "on-error")
			return f
		}, []string{"block-stream argument on-error"}},
		{"no nbd driver value", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropEnumValue(t, f.entry(t, f.memberType(t, f.args(t, "blockdev-add"), "driver")), "nbd")
			f.dropVariant(t, f.args(t, "blockdev-add"), "nbd")
			return f
		}, []string{"blockdev-add driver value nbd", "blockdev-add driver nbd options"}},
		{"blockdev-add without a driver member", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropMember(t, f.args(t, "blockdev-add"), "driver")
			return f
		}, []string{"blockdev-add driver value nbd"}},
		{"no nbd options variant", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropVariant(t, f.args(t, "blockdev-add"), "nbd")
			return f
		}, []string{"blockdev-add driver nbd options"}},
		{"no reconnect-delay", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropMember(t, nbd(t, f), "reconnect-delay")
			return f
		}, []string{"blockdev-add driver nbd option reconnect-delay"}},
		{"no nbd server member", func(t *testing.T, f schemaFixture) schemaFixture {
			f.dropMember(t, nbd(t, f), "server")
			return f
		}, []string{"blockdev-add driver nbd server type unix"}},
		{"server without unix", func(t *testing.T, f schemaFixture) schemaFixture {
			server := f.entry(t, f.memberType(t, nbd(t, f), "server"))
			f.dropVariant(t, server, "unix")
			return f
		}, []string{"blockdev-add driver nbd server type unix"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := schemaLoad(t)
			if tt.mutate != nil {
				f = tt.mutate(t, f)
			}
			got, err := Phase2SchemaSupport(f.marshal(t))
			if err != nil {
				t.Fatalf("Phase2SchemaSupport: %v", err)
			}
			if !slices.Equal(got.LazyMissing, tt.want) {
				t.Fatalf("LazyMissing = %q, want %q", got.LazyMissing, tt.want)
			}
			if got.LazyAvailable() != (len(tt.want) == 0) {
				t.Fatalf("LazyAvailable = %t with LazyMissing %q", got.LazyAvailable(), got.LazyMissing)
			}
			if !got.Available() {
				t.Fatalf("lazy gaps made Phase 2 unavailable: %q", got.Missing)
			}
		})
	}
}
