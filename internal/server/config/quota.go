package config

import (
	"fmt"

	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// Quota holds the account quota settings (the -quota.* flags).
type Quota struct {
	// ProfilesFile is the JSON file defining the quota profiles
	// (-quota.profiles-file). Empty defines none beyond the built-in
	// unlimited profile.
	ProfilesFile string
	// DefaultProfile is the profile of every account without its own
	// (-quota.default-profile, default unlimited).
	DefaultProfile string
	// Profiles is the validated set, read from ProfilesFile at start.
	Profiles *quota.Profiles
}

// quotaFlags registers the quota flags through Load's helper and returns the
// reader of their parsed values, which loads the profiles file.
func quotaFlags(str func(name, def string) *string) func() (Quota, error) {
	file := str("quota.profiles-file", "")
	def := str("quota.default-profile", quota.UnlimitedName)
	return func() (Quota, error) {
		profiles, err := quota.Load(*file, *def)
		if err != nil {
			return Quota{}, fmt.Errorf("config: %w", err)
		}
		return Quota{ProfilesFile: *file, DefaultProfile: *def, Profiles: profiles}, nil
	}
}
