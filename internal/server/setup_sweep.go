package server

import (
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// sweepMaxTimeout is the longest a command may run as the logs role's sweeps see
// it: the streamed commands' cap, or the setup scripts' limit when that is
// larger. A setup script's command record (mode process) runs without anyone
// waiting for it, as long as -lifecycle.setup-timeout-seconds allows; judged by a
// shorter stream cap it would be called lost while it still runs.
func sweepMaxTimeout(cfg *config.Config) time.Duration {
	return max(seconds(cfg.Commands.StreamMaxSeconds), seconds(cfg.Lifecycle.SetupTimeoutSeconds))
}
