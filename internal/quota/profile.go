// Package quota holds the account quota profiles and the decisions made from
// them: whether an account may start another sandbox or save another snapshot,
// how long it has to wait when it may not, and the rate limit headers that say
// what is left. It does no I/O besides reading the profiles file; the store
// counts the usage inside the transaction that accepts the work.
package quota

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"

	"github.com/nathabonfim59/bamboo-raft/internal/machinetype"
)

// UnlimitedName is the built-in profile with no limits. It is the default
// profile of an installation that configures none, and a profiles file cannot
// redefine it.
const UnlimitedName = "unlimited"

// maxProfilesFileBytes bounds the profiles file read at start.
const maxProfilesFileBytes = 1 << 20

// Profile is one set of account limits. A nil pointer, or an empty
// MachineTypes, means that dimension is not limited.
type Profile struct {
	// Name is the key of the profile in the profiles file.
	Name string
	// Unlimited marks the built-in profile: nothing is checked or recorded
	// and every other field is ignored.
	Unlimited bool
	// ActiveSandboxes is the most sandboxes that may be active at once.
	ActiveSandboxes int
	// StartsPerMinute is the most sandbox starts (creates, resumes and forks)
	// in any sliding minute.
	StartsPerMinute int
	// StartsPerHour is the most starts in any sliding hour.
	StartsPerHour *int
	// StartsPerDay is the most starts in any sliding day.
	StartsPerDay *int
	// MachineTypes are the sizes the account may start; empty allows all.
	MachineTypes []string
	// MaxTTLSeconds is the longest auto-stop a sandbox may have. A profile
	// that sets it also refuses sandboxes without auto-stop.
	MaxTTLSeconds *int
	// MaxSnapshots is the most saved snapshot names the account may keep.
	MaxSnapshots *int
}

// AllowsMachineType reports whether the profile may start a sandbox of the
// named size.
func (p Profile) AllowsMachineType(name string) bool {
	return p.Unlimited || len(p.MachineTypes) == 0 || slices.Contains(p.MachineTypes, name)
}

// unlimitedProfile is the built-in profile.
func unlimitedProfile() Profile { return Profile{Name: UnlimitedName, Unlimited: true} }

// Profiles is the configured set of profiles and the one an account without
// its own gets. It is immutable after construction.
type Profiles struct {
	byName      map[string]Profile
	defaultName string
}

// NewProfiles builds the set from the profiles a file defines (nil for none),
// adding the built-in unlimited profile. defaultName must name one of them;
// empty means unlimited.
func NewProfiles(defined map[string]Profile, defaultName string) (*Profiles, error) {
	if _, ok := defined[UnlimitedName]; ok {
		return nil, fmt.Errorf("quota: the %q profile is built in and cannot be redefined", UnlimitedName)
	}
	byName := map[string]Profile{UnlimitedName: unlimitedProfile()}
	maps.Copy(byName, defined)
	if defaultName == "" {
		defaultName = UnlimitedName
	}
	if _, ok := byName[defaultName]; !ok {
		return nil, fmt.Errorf("quota: the default profile %q is not defined", defaultName)
	}
	return &Profiles{byName: byName, defaultName: defaultName}, nil
}

// Resolve returns the profile of an account whose stored profile name is name;
// nil means the default. A name that is no longer defined is an error rather
// than a silent fallback, which could lift the account's limits.
func (p *Profiles) Resolve(name *string) (Profile, error) {
	key := p.defaultName
	if name != nil {
		key = *name
	}
	profile, ok := p.byName[key]
	if !ok {
		return Profile{}, fmt.Errorf("quota: profile %q is not defined", key)
	}
	return profile, nil
}

// fileProfile is one profile as the file spells it.
type fileProfile struct {
	ActiveSandboxes *int     `json:"activeSandboxes"`
	StartsPerMinute *int     `json:"startsPerMinute"`
	StartsPerHour   *int     `json:"startsPerHour"`
	StartsPerDay    *int     `json:"startsPerDay"`
	MachineTypes    []string `json:"machineTypes"`
	MaxTTLSeconds   *int     `json:"maxTTLSeconds"`
	MaxSnapshots    *int     `json:"maxSnapshots"`
}

// Parse reads a profiles document: one JSON object mapping a profile name to
// its limits. activeSandboxes and startsPerMinute are required; the others may
// be null or left out. Unknown members, negative numbers, a TTL cap below one
// second and unknown machine types are errors.
func Parse(data []byte) (map[string]Profile, error) {
	var file map[string]*fileProfile
	if err := json.Unmarshal(data, &file, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("quota: profiles: %w", err)
	}
	if file == nil {
		return nil, errors.New("quota: profiles: the document must be an object")
	}
	out := make(map[string]Profile, len(file))
	for _, name := range slices.Sorted(maps.Keys(file)) {
		profile, err := file[name].profile(name)
		if err != nil {
			return nil, fmt.Errorf("quota: profile %q: %w", name, err)
		}
		out[name] = profile
	}
	return out, nil
}

// profile validates one file entry.
func (f *fileProfile) profile(name string) (Profile, error) {
	switch {
	case name == "":
		return Profile{}, errors.New("the name is empty")
	case name == UnlimitedName:
		return Profile{}, errors.New("it is built in and cannot be redefined")
	case f == nil:
		return Profile{}, errors.New("it must be an object")
	case f.ActiveSandboxes == nil:
		return Profile{}, errors.New("activeSandboxes is required")
	case f.StartsPerMinute == nil:
		return Profile{}, errors.New("startsPerMinute is required")
	}
	for _, limit := range []struct {
		member string
		value  *int
		least  int
	}{
		{"activeSandboxes", f.ActiveSandboxes, 0},
		{"startsPerMinute", f.StartsPerMinute, 0},
		{"startsPerHour", f.StartsPerHour, 0},
		{"startsPerDay", f.StartsPerDay, 0},
		{"maxTTLSeconds", f.MaxTTLSeconds, 1},
		{"maxSnapshots", f.MaxSnapshots, 0},
	} {
		if limit.value != nil && *limit.value < limit.least {
			return Profile{}, fmt.Errorf("%s must be at least %d", limit.member, limit.least)
		}
	}
	for _, t := range f.MachineTypes {
		if _, ok := machinetype.Lookup(t); !ok {
			return Profile{}, fmt.Errorf("unknown machine type %q", t)
		}
	}
	return Profile{
		Name:            name,
		ActiveSandboxes: *f.ActiveSandboxes,
		StartsPerMinute: *f.StartsPerMinute,
		StartsPerHour:   f.StartsPerHour,
		StartsPerDay:    f.StartsPerDay,
		MachineTypes:    f.MachineTypes,
		MaxTTLSeconds:   f.MaxTTLSeconds,
		MaxSnapshots:    f.MaxSnapshots,
	}, nil
}

// Load builds the profile set of an installation: the file at path (none when
// empty) plus the built-in profile, with defaultName as the default.
func Load(path, defaultName string) (*Profiles, error) {
	var defined map[string]Profile
	if path != "" {
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("quota: profiles file: %w", err)
		}
		if !info.Mode().IsRegular() || info.Size() > maxProfilesFileBytes {
			return nil, fmt.Errorf("quota: profiles file %s must be a regular file of at most %d bytes", path, maxProfilesFileBytes)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("quota: profiles file: %w", err)
		}
		if defined, err = Parse(data); err != nil {
			return nil, err
		}
	}
	return NewProfiles(defined, defaultName)
}
