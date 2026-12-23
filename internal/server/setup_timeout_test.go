package server

import (
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestSetupTimeoutLimitsAgree: the flag's default and maximum are the
// lifecycle's. config does not import lifecycle, so the two are pinned here.
func TestSetupTimeoutLimitsAgree(t *testing.T) {
	if got := time.Duration(config.DefaultSetupTimeoutSeconds) * time.Second; got != lifecycle.DefaultSetupTimeout {
		t.Errorf("config default %v, lifecycle default %v", got, lifecycle.DefaultSetupTimeout)
	}
	if got := time.Duration(config.MaxSetupTimeoutSeconds) * time.Second; got != lifecycle.MaxSetupTimeout {
		t.Errorf("config maximum %v, lifecycle maximum %v", got, lifecycle.MaxSetupTimeout)
	}
}
