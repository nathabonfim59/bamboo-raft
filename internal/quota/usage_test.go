package quota_test

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// limited is a profile with every dimension capped.
func limited() quota.Profile {
	return quota.Profile{
		Name: "limited", ActiveSandboxes: 10, StartsPerMinute: 3,
		StartsPerHour: new(5), StartsPerDay: new(8),
		MachineTypes: []string{"small", "default"}, MaxTTLSeconds: new(3600), MaxSnapshots: new(2),
	}
}

// ages repeats one start age n times.
func ages(n int, age time.Duration) []time.Duration {
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = age
	}
	return out
}

func TestAdmit(t *testing.T) {
	ok := quota.Start{MachineType: "default", TTLSeconds: new(3600)}
	for _, tc := range []struct {
		name   string
		active int
		ages   []time.Duration
		starts []quota.Start
		// kind is empty when the starts are admitted.
		kind   quota.Kind
		window string
		retry  time.Duration
	}{
		{name: "room", starts: []quota.Start{ok, ok, ok}},
		{name: "last start of the minute", ages: ages(2, time.Second), starts: []quota.Start{ok}},
		{
			name: "minute full frees when its oldest start leaves",
			ages: []time.Duration{10 * time.Second, 45 * time.Second, 20 * time.Second}, starts: []quota.Start{ok},
			kind: quota.KindStarts, window: "minute", retry: 15 * time.Second,
		},
		{
			name: "two more need the second oldest to leave",
			ages: []time.Duration{10 * time.Second, 45 * time.Second}, starts: []quota.Start{ok, ok, ok},
			kind: quota.KindStarts, window: "minute", retry: 50 * time.Second,
		},
		{
			name: "more than the window ever holds waits its length", starts: []quota.Start{ok, ok, ok, ok},
			kind: quota.KindStarts, window: "minute", retry: time.Minute,
		},
		{name: "starts older than a minute leave it", ages: ages(3, 61*time.Second), starts: []quota.Start{ok, ok}},
		{
			name: "hour full", ages: ages(5, 10*time.Minute), starts: []quota.Start{ok},
			kind: quota.KindStarts, window: "hour", retry: 50 * time.Minute,
		},
		{
			name: "day full", ages: ages(8, 2*time.Hour), starts: []quota.Start{ok},
			kind: quota.KindStarts, window: "day", retry: 22 * time.Hour,
		},
		{
			name: "the window that frees last is reported",
			ages: append(ages(3, 30*time.Second), ages(5, 2*time.Hour)...), starts: []quota.Start{ok},
			kind: quota.KindStarts, window: "day", retry: 22 * time.Hour,
		},
		{name: "below the active cap", active: 9, starts: []quota.Start{ok}},
		{
			name: "active cap", active: 10, starts: []quota.Start{ok},
			kind: quota.KindActive, retry: 30 * time.Second,
		},
		{
			name: "active cap counts the whole request", active: 9, starts: []quota.Start{ok, ok},
			kind: quota.KindActive, retry: 30 * time.Second,
		},
		{
			name:   "machine type not allowed",
			starts: []quota.Start{ok, {MachineType: "xlarge", TTLSeconds: new(60)}},
			kind:   quota.KindMachineType,
		},
		{
			name:   "TTL over the cap",
			starts: []quota.Start{{MachineType: "small", TTLSeconds: new(3601)}},
			kind:   quota.KindTTL,
		},
		{
			name:   "no auto-stop under a TTL cap",
			starts: []quota.Start{{MachineType: "small"}},
			kind:   quota.KindTTL,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usage := quota.Usage{Profile: limited(), Active: tc.active, StartAges: tc.ages}
			err := usage.Admit(tc.starts)
			if tc.kind == "" {
				if err != nil {
					t.Fatalf("Admit = %v, want admitted", err)
				}
				return
			}
			refusal, ok := errors.AsType[*quota.Refusal](err)
			if !ok {
				t.Fatalf("Admit = %v, want a refusal", err)
			}
			if refusal.Kind != tc.kind || refusal.Window != tc.window || refusal.RetryAfter != tc.retry {
				t.Fatalf("refusal = kind %q window %q retry %v, want %q %q %v",
					refusal.Kind, refusal.Window, refusal.RetryAfter, tc.kind, tc.window, tc.retry)
			}
			if refusal.Message == "" {
				t.Fatal("refusal has no message")
			}
		})
	}
}

func TestUnlimitedAdmitsEverything(t *testing.T) {
	profiles, err := quota.NewProfiles(nil, "")
	if err != nil {
		t.Fatal(err)
	}
	p, err := profiles.Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	usage := quota.Usage{Profile: p, Active: 1 << 20}
	if err := usage.Admit([]quota.Start{{MachineType: "xlarge"}}); err != nil {
		t.Fatalf("Admit = %v", err)
	}
	if err := p.AdmitSnapshot(1 << 20); err != nil {
		t.Fatalf("AdmitSnapshot = %v", err)
	}
	if got := p.Lookback(); got != 0 {
		t.Fatalf("Lookback = %v, want 0", got)
	}
}

func TestAdmitSnapshot(t *testing.T) {
	p := limited()
	if err := p.AdmitSnapshot(1); err != nil {
		t.Fatalf("below the cap: %v", err)
	}
	refusal, ok := errors.AsType[*quota.Refusal](p.AdmitSnapshot(2))
	if !ok || refusal.Kind != quota.KindSnapshots || refusal.RetryAfter != 30*time.Second || refusal.Limit != 2 {
		t.Fatalf("at the cap: %+v", refusal)
	}
}

func TestLookback(t *testing.T) {
	p := limited()
	for _, tc := range []struct {
		hour, day *int
		want      time.Duration
	}{
		{want: time.Minute},
		{hour: new(1), want: time.Hour},
		{day: new(1), want: 24 * time.Hour},
		{hour: new(1), day: new(1), want: 24 * time.Hour},
	} {
		p.StartsPerHour, p.StartsPerDay = tc.hour, tc.day
		if got := p.Lookback(); got != tc.want {
			t.Errorf("Lookback(hour %v, day %v) = %v, want %v", tc.hour != nil, tc.day != nil, got, tc.want)
		}
	}
}

func TestSetHeaders(t *testing.T) {
	policy := `"starts-minute";q=3;w=60, "starts-hour";q=5;w=3600, "starts-day";q=8;w=86400`
	for _, tc := range []struct {
		name          string
		profile       quota.Profile
		ages          []time.Duration
		before        string
		policy, limit string
	}{
		{name: "unused", profile: limited(), policy: policy, limit: `"starts-minute";r=3;t=60`},
		{
			name: "the window with the fewest left", profile: limited(), ages: ages(4, 10*time.Minute),
			policy: policy, limit: `"starts-hour";r=1;t=3600`,
		},
		{
			name: "an exhausted window says when it frees", profile: limited(), ages: ages(3, 20*time.Second),
			policy: policy, limit: `"starts-minute";r=0;t=40`,
		},
		{
			name: "of two exhausted windows, the one that frees last", profile: limited(),
			ages:   append(ages(3, 20*time.Second), ages(2, 30*time.Minute)...),
			policy: policy, limit: `"starts-hour";r=0;t=1800`,
		},
		{
			name: "only the minute limited", profile: quota.Profile{StartsPerMinute: 2},
			policy: `"starts-minute";q=2;w=60`, limit: `"starts-minute";r=2;t=60`,
		},
		{
			name: "appends to other policies", profile: quota.Profile{StartsPerMinute: 2}, before: `"ip";q=600;w=60`,
			policy: `"ip";q=600;w=60, "starts-minute";q=2;w=60`, limit: `"ip";q=600;w=60, "starts-minute";r=2;t=60`,
		},
		{name: "unlimited sends none", profile: quota.Profile{Unlimited: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			if tc.before != "" {
				h.Set(quota.HeaderPolicy, tc.before)
				h.Set(quota.HeaderLimit, tc.before)
			}
			quota.Usage{Profile: tc.profile, StartAges: tc.ages}.SetHeaders(h)
			if got := h.Get(quota.HeaderPolicy); got != tc.policy {
				t.Errorf("%s = %q, want %q", quota.HeaderPolicy, got, tc.policy)
			}
			if got := h.Get(quota.HeaderLimit); got != tc.limit {
				t.Errorf("%s = %q, want %q", quota.HeaderLimit, got, tc.limit)
			}
		})
	}
}

func TestSeconds(t *testing.T) {
	for _, tc := range []struct {
		in   time.Duration
		want int
	}{
		{0, 1},
		{time.Millisecond, 1},
		{time.Second, 1},
		{time.Second + 1, 2},
		{time.Minute, 60},
	} {
		if got := quota.Seconds(tc.in); got != tc.want {
			t.Errorf("Seconds(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
