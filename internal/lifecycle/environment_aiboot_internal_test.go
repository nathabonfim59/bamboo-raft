package lifecycle

import (
	"slices"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestAIBootOnDiskBootOnly: a start that boots the disk begins a new boot of
// the AI proxy's placeholders (BeginAIBoot, once, with the start's
// generation); a memory resume is the boot it was suspended in and a repair of
// a running sandbox is no boot, so neither calls it.
func TestAIBootOnDiskBootOnly(t *testing.T) {
	cases := []struct {
		name       string
		fromMemory bool
		state      db.SandboxState
		want       []int64
	}{
		{"disk boot", false, db.StateProvisioning, []int64{7}},
		{"memory resume", true, db.StateProvisioning, nil},
		{"repair of a ready sandbox", false, db.StateReady, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.store.sbx.LifecycleGeneration = 7
			r.store.sbx.State = tc.state
			r.store.sbx.EnvDelivery = db.EnvDeliveryApplied
			r.boot.sbx = r.store.sbx
			r.boot.fromMemory = tc.fromMemory
			if _, err := r.start(t); err != nil {
				t.Fatalf("start: %v", err)
			}
			if !slices.Equal(r.store.aiBoots, tc.want) {
				t.Fatalf("BeginAIBoot calls %v, want %v", r.store.aiBoots, tc.want)
			}
		})
	}
}

// TestAIBootSuperseded: a start whose claim is gone ends superseded at the
// boot mark, before anything is applied.
func TestAIBootSuperseded(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.claimed = false
	if _, err := r.start(t); err == nil {
		t.Fatal("a start without its claim went on")
	}
	if len(r.store.records) != 0 {
		t.Fatalf("%d environments recorded", len(r.store.records))
	}
}

// TestAICredentialsWithheldEvent: a plan that left the AI credentials out
// records the reason for the user, as an event of the sandbox.
func TestAICredentialsWithheldEvent(t *testing.T) {
	for _, tc := range []struct {
		name string
		plan func(*db.EnvironmentPlan)
		want []string
	}{
		{"proxy off on the server", func(p *db.EnvironmentPlan) { p.AIProxyUnavailable = true }, []string{db.AIWithheldProxyOff}},
		{"too large", func(p *db.EnvironmentPlan) { p.CredentialsWithheld = true }, []string{db.AIWithheldTooLarge}},
		{"delivered", func(*db.EnvironmentPlan) {}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			tc.plan(&r.store.plan)
			if _, err := r.start(t); err != nil {
				t.Fatalf("start: %v", err)
			}
			if got := slices.Compact(r.store.withheld); !slices.Equal(got, tc.want) {
				t.Fatalf("events %v, want %v", got, tc.want)
			}
		})
	}
}
