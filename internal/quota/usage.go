package quota

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// ActiveRetryAfter is the wait suggested to a caller at the active sandbox or
// saved snapshot cap: either can free at any moment.
const ActiveRetryAfter = 30 * time.Second

// Kind says which limit a [Refusal] is about.
type Kind string

// The kinds of refusal.
const (
	// KindStarts is a start window with no room for the request.
	KindStarts Kind = "starts"
	// KindActive is the active sandbox cap.
	KindActive Kind = "active_sandboxes"
	// KindMember is the active sandbox cap of one member of an org.
	KindMember Kind = "member_active_sandboxes"
	// KindSnapshots is the saved snapshot cap.
	KindSnapshots Kind = "saved_snapshots"
	// KindMachineType is a size the profile does not allow.
	KindMachineType Kind = "machine_type"
	// KindTTL is an auto-stop longer than the profile allows, or none.
	KindTTL Kind = "ttl"
)

// Refusal is the error of work a profile does not allow. Its message is safe
// to show to the caller.
type Refusal struct {
	Kind    Kind
	Message string
	// Limit is the number that applied: starts per window, active sandboxes,
	// saved snapshots or TTL seconds.
	Limit int
	// Window names the start window of a [KindStarts] refusal: minute, hour
	// or day.
	Window string
	// RetryAfter is how long until the same request may pass; zero when
	// waiting does not help.
	RetryAfter time.Duration
}

// Error returns the caller-facing message.
func (r *Refusal) Error() string { return "quota: " + r.Message }

// window is one sliding start window of a profile.
type window struct {
	name   string
	length time.Duration
	limit  int
}

// windows lists the profile's limited start windows, shortest first.
func (p Profile) windows() []window {
	if p.Unlimited {
		return nil
	}
	out := []window{{"minute", time.Minute, p.StartsPerMinute}}
	if p.StartsPerHour != nil {
		out = append(out, window{"hour", time.Hour, *p.StartsPerHour})
	}
	if p.StartsPerDay != nil {
		out = append(out, window{"day", 24 * time.Hour, *p.StartsPerDay})
	}
	return out
}

// Lookback is how far back starts matter to the profile: its longest limited
// window, or zero when starts are not limited.
func (p Profile) Lookback() time.Duration {
	windows := p.windows()
	if len(windows) == 0 {
		return 0
	}
	return windows[len(windows)-1].length
}

// Usage is what an account has used of its profile at one instant.
type Usage struct {
	Profile Profile
	// Active is the number of active sandboxes.
	Active int
	// StartAges holds, for every start within the profile's Lookback, how long
	// ago it was accepted, in any order.
	StartAges []time.Duration
}

// WindowUsage is the state of one sliding start window.
type WindowUsage struct {
	// Name is minute, hour or day.
	Name string
	// Length is the width of the window.
	Length time.Duration
	// Limit is the most starts the window holds.
	Limit int
	// Used is the starts inside it now.
	Used int
	// ages of those starts, oldest first.
	ages []time.Duration
}

// Remaining is how many more starts the window takes now.
func (w WindowUsage) Remaining() int { return max(w.Limit-w.Used, 0) }

// wait is how long until n more starts fit the window: zero when they fit now,
// and the whole window when they never fit together.
func (w WindowUsage) wait(n int) time.Duration {
	// need is how many of the recorded starts must age out first.
	need := w.Used + n - w.Limit
	switch {
	case need <= 0:
		return 0
	case need > len(w.ages):
		return w.Length
	default:
		return max(w.Length-w.ages[need-1], time.Second)
	}
}

// Windows returns the state of every limited start window, shortest first;
// empty when starts are not limited.
func (u Usage) Windows() []WindowUsage {
	var out []WindowUsage
	for _, w := range u.Profile.windows() {
		var ages []time.Duration
		for _, age := range u.StartAges {
			if age < w.length {
				ages = append(ages, age)
			}
		}
		slices.Sort(ages)
		slices.Reverse(ages)
		out = append(out, WindowUsage{Name: w.name, Length: w.length, Limit: w.limit, Used: len(ages), ages: ages})
	}
	return out
}

// Start describes one sandbox a request wants to start.
type Start struct {
	// MachineType is the size it will run at.
	MachineType string
	// TTLSeconds is the auto-stop it will have; nil means none.
	TTLSeconds *int
}

// Admit decides whether the account may start all of starts at once. It
// returns nil or a *[Refusal]: first for a start the profile never allows
// (machine type, TTL), then for the active cap, then for the start window that
// frees last.
func (u Usage) Admit(starts []Start) error {
	p := u.Profile
	if p.Unlimited || len(starts) == 0 {
		return nil
	}
	for _, s := range starts {
		if !p.AllowsMachineType(s.MachineType) {
			return &Refusal{
				Kind: KindMachineType,
				Message: fmt.Sprintf("This account cannot start %s sandboxes. Allowed types: %s.",
					s.MachineType, strings.Join(p.MachineTypes, ", ")),
			}
		}
		if err := p.CheckTTL(s.TTLSeconds); err != nil {
			return err
		}
	}
	n := len(starts)
	if u.Active+n > p.ActiveSandboxes {
		return &Refusal{
			Kind:  KindActive,
			Limit: p.ActiveSandboxes,
			Message: fmt.Sprintf("Active sandbox limit reached: %d of %d are active and this request starts %d. Stop one and retry.",
				u.Active, p.ActiveSandboxes, n),
			RetryAfter: ActiveRetryAfter,
		}
	}
	var refusal *Refusal
	for _, w := range u.Windows() {
		wait := w.wait(n)
		if wait == 0 || (refusal != nil && wait <= refusal.RetryAfter) {
			continue
		}
		refusal = &Refusal{
			Kind:   KindStarts,
			Limit:  w.Limit,
			Window: w.Name,
			Message: fmt.Sprintf("Start limit reached: at most %d sandbox starts per %s, %d left and this request needs %d.",
				w.Limit, w.Name, w.Remaining(), n),
			RetryAfter: wait,
		}
	}
	if refusal != nil {
		return refusal
	}
	return nil
}

// CheckTTL decides whether a sandbox may have the given auto-stop; nil means
// no auto-stop, which a profile with a TTL cap refuses. It returns nil or a
// *[Refusal].
func (p Profile) CheckTTL(ttlSeconds *int) error {
	if p.Unlimited || p.MaxTTLSeconds == nil {
		return nil
	}
	if ttlSeconds != nil && *ttlSeconds <= *p.MaxTTLSeconds {
		return nil
	}
	return &Refusal{
		Kind:  KindTTL,
		Limit: *p.MaxTTLSeconds,
		Message: fmt.Sprintf("This account's sandboxes must stop automatically within %d seconds: set ttlSeconds to %d or less.",
			*p.MaxTTLSeconds, *p.MaxTTLSeconds),
	}
}

// AdmitSnapshot decides whether an account that keeps saved snapshot names may
// add another. It returns nil or a *[Refusal].
func (p Profile) AdmitSnapshot(saved int) error {
	if p.Unlimited || p.MaxSnapshots == nil || saved < *p.MaxSnapshots {
		return nil
	}
	return &Refusal{
		Kind:  KindSnapshots,
		Limit: *p.MaxSnapshots,
		Message: fmt.Sprintf("Saved snapshot limit reached: this account may keep %d. Delete one and retry.",
			*p.MaxSnapshots),
		RetryAfter: ActiveRetryAfter,
	}
}

// Seconds rounds a wait up to whole seconds, at least one: the form of a
// Retry-After header.
func Seconds(d time.Duration) int {
	return max(int((d+time.Second-1)/time.Second), 1)
}
