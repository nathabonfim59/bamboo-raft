package config

import (
	"errors"
	"fmt"
)

// Defaults and bounds of the logs role.
const (
	// DefaultLogsSpoolMaxMiB is the most output the install keeps in Postgres
	// while the object store can't take it (-logs.spool-max-mib).
	DefaultLogsSpoolMaxMiB = 256
	// MinLogsSpoolMaxMiB is the smallest spool accepted: it must hold one
	// whole encoded segment (4 MiB and a little more), or such a segment would
	// wait for room for ever.
	MinLogsSpoolMaxMiB = 8
	// DefaultLogsCommandRetentionDays is how long command records of the modes
	// sync, stream and detached are kept after they ended.
	DefaultLogsCommandRetentionDays = 90
	// DefaultLogsProcessRetentionHours is the same for mode process (the
	// sandbox's setup scripts).
	DefaultLogsProcessRetentionHours = 72

	// DefaultLogsAgentResultRetentionDays is how many days a sandbox goes
	// without a new agent event before its tool results over 1 KB are
	// deleted from the server's events.
	DefaultLogsAgentResultRetentionDays = 7

	// DefaultLogsUsageRetentionDays is how long a closed usage period (a stretch
	// of a sandbox's machine time) is kept.
	DefaultLogsUsageRetentionDays = 365
	// MinLogsUsageRetentionDays is the shortest accepted: a month's figures are
	// read from these periods.
	MinLogsUsageRetentionDays = 31

	// logsMaxMiB bounds the MiB flags so that their value in bytes fits an
	// int64 with room to spare (one PiB).
	logsMaxMiB = 1 << 30
	// logsMaxRetentionDays and logsMaxRetentionHours bound the retention
	// flags to about one hundred years.
	logsMaxRetentionDays  = 36500
	logsMaxRetentionHours = 24 * logsMaxRetentionDays
)

// LogsNoLimit is the -logs.hourly-budget-mib value that turns the hourly
// budget off.
const LogsNoLimit = -1

// Logs holds the settings of the logs role: the output collector, its spool
// and the retention of command records, agent results and usage periods.
type Logs struct {
	// HourlyBudgetMiB is the most encoded output one account may store per hour
	// (-logs.hourly-budget-mib, env BBRAFT_LOGS_HOURLY_BUDGET_MIB). 0 is the
	// collector's default (10 MiB, 2 MiB without an object store), -1
	// ([LogsNoLimit]) no limit.
	HourlyBudgetMiB int
	// SpoolMaxMiB is the most the install keeps in the spool (-logs.spool-max-mib).
	SpoolMaxMiB int
	// CommandRetentionDays is how long a finished command record, with its
	// output, is kept (-logs.command-retention-days). Modes sync, stream and
	// detached.
	CommandRetentionDays int
	// ProcessRetentionHours is the same for mode process
	// (-logs.process-retention-hours).
	ProcessRetentionHours int
	// AgentResultRetentionDays is how many days a sandbox has no new agent
	// event before its tool results over 1 KB are replaced
	// (-logs.agent-result-retention-days).
	AgentResultRetentionDays int
	// UsageRetentionDays is how long a closed usage period is kept
	// (-logs.usage-retention-days).
	UsageRetentionDays int
}

// logsFlags registers the -logs.* flags through Load's helpers and returns the
// reader of their parsed values.
func logsFlags(num func(name string, def int) *int) func() Logs {
	budget := num("logs.hourly-budget-mib", 0)
	spool := num("logs.spool-max-mib", DefaultLogsSpoolMaxMiB)
	days := num("logs.command-retention-days", DefaultLogsCommandRetentionDays)
	hours := num("logs.process-retention-hours", DefaultLogsProcessRetentionHours)
	agentDays := num("logs.agent-result-retention-days", DefaultLogsAgentResultRetentionDays)
	usageDays := num("logs.usage-retention-days", DefaultLogsUsageRetentionDays)
	return func() Logs {
		return Logs{
			HourlyBudgetMiB:       *budget,
			SpoolMaxMiB:           *spool,
			CommandRetentionDays:  *days,
			ProcessRetentionHours: *hours,

			AgentResultRetentionDays: *agentDays,
			UsageRetentionDays:       *usageDays,
		}
	}
}

// validate checks the logs settings. There is no "keep for ever": a
// retention of zero or less is refused.
func (l Logs) validate() error {
	if l.HourlyBudgetMiB < LogsNoLimit || l.HourlyBudgetMiB > logsMaxMiB {
		return fmt.Errorf("config: logs.hourly-budget-mib must be %d (no limit), 0 (the default) or a size up to %d", LogsNoLimit, logsMaxMiB)
	}
	if l.SpoolMaxMiB < MinLogsSpoolMaxMiB || l.SpoolMaxMiB > logsMaxMiB {
		return fmt.Errorf("config: logs.spool-max-mib must be between %d and %d", MinLogsSpoolMaxMiB, logsMaxMiB)
	}
	if l.CommandRetentionDays < 1 {
		return errors.New("config: logs.command-retention-days must be at least 1")
	}
	if l.CommandRetentionDays > logsMaxRetentionDays {
		return errors.New("config: logs.command-retention-days is too large")
	}
	if l.ProcessRetentionHours < 1 {
		return errors.New("config: logs.process-retention-hours must be at least 1")
	}
	if l.ProcessRetentionHours > logsMaxRetentionHours {
		return errors.New("config: logs.process-retention-hours is too large")
	}
	if l.AgentResultRetentionDays < 1 {
		return errors.New("config: logs.agent-result-retention-days must be at least 1")
	}
	if l.AgentResultRetentionDays > logsMaxRetentionDays {
		return errors.New("config: logs.agent-result-retention-days is too large")
	}
	if l.UsageRetentionDays < MinLogsUsageRetentionDays {
		return fmt.Errorf("config: logs.usage-retention-days must be at least %d", MinLogsUsageRetentionDays)
	}
	if l.UsageRetentionDays > logsMaxRetentionDays {
		return errors.New("config: logs.usage-retention-days is too large")
	}
	return nil
}

// HourlyBudgetBytes is the collector's HourlyBudget: 0 for its default, a
// negative value for no limit.
func (l Logs) HourlyBudgetBytes() int64 {
	if l.HourlyBudgetMiB < 0 {
		return -1
	}
	return int64(l.HourlyBudgetMiB) << 20
}

// SpoolMaxBytes is the spool's cap in bytes.
func (l Logs) SpoolMaxBytes() int64 { return int64(l.SpoolMaxMiB) << 20 }
