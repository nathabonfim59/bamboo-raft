package config

import (
	"strings"
	"testing"
)

func TestParseRolesLogs(t *testing.T) {
	for _, value := range []string{"all", "logs", "api, logs", "lifecycle,logs,nodehub"} {
		if roles, err := ParseRoles(value); err != nil || !roles.Has(RoleLogs) {
			t.Errorf("ParseRoles(%q) = %v, %v, want the logs role", value, roles, err)
		}
	}
	if roles, err := ParseRoles("api,lifecycle,nodehub,edge,webhooks"); err != nil || roles.Has(RoleLogs) {
		t.Errorf("a list without logs = %v, %v, want no logs role", roles, err)
	}
	if _, err := ParseRoles("logs,logs"); err == nil {
		t.Error("a duplicate logs role was accepted")
	}
	if _, err := ParseRoles("all,logs"); err == nil {
		t.Error("all mixed with logs was accepted")
	}
	if _, err := ParseRoles("logs-leases"); err == nil {
		t.Error("the private lease handle's name was accepted as a role")
	}
	if _, err := ParseRoles("bogus"); err == nil || !strings.Contains(err.Error(), "logs") {
		t.Errorf("unknown role error %v does not list logs", err)
	}
}

func TestLoadLogsSettings(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want Logs
		err  string
	}{
		{name: "defaults", want: Logs{0, DefaultLogsSpoolMaxMiB, 90, 72, DefaultLogsAgentResultRetentionDays, DefaultLogsUsageRetentionDays}},
		{name: "flags", args: []string{
			"-logs.hourly-budget-mib=20", "-logs.spool-max-mib=64",
			"-logs.command-retention-days=30", "-logs.process-retention-hours=12"},
			want: Logs{20, 64, 30, 12, DefaultLogsAgentResultRetentionDays, DefaultLogsUsageRetentionDays}},
		{name: "environment", env: map[string]string{
			"BBRAFT_LOGS_HOURLY_BUDGET_MIB":       "5",
			"BBRAFT_LOGS_SPOOL_MAX_MIB":           "16",
			"BBRAFT_LOGS_COMMAND_RETENTION_DAYS":  "7",
			"BBRAFT_LOGS_PROCESS_RETENTION_HOURS": "1"},
			want: Logs{5, 16, 7, 1, DefaultLogsAgentResultRetentionDays, DefaultLogsUsageRetentionDays}},
		{name: "flag wins over the environment",
			args: []string{"-logs.command-retention-days=2"},
			env:  map[string]string{"BBRAFT_LOGS_COMMAND_RETENTION_DAYS": "7"},
			want: Logs{0, DefaultLogsSpoolMaxMiB, 2, 72, DefaultLogsAgentResultRetentionDays, DefaultLogsUsageRetentionDays}},
		{name: "no budget limit", args: []string{"-logs.hourly-budget-mib=-1"}, want: Logs{-1, DefaultLogsSpoolMaxMiB, 90, 72, DefaultLogsAgentResultRetentionDays, DefaultLogsUsageRetentionDays}},
		{name: "budget below no limit", args: []string{"-logs.hourly-budget-mib=-2"}, err: "logs.hourly-budget-mib"},
		{name: "budget too large", args: []string{"-logs.hourly-budget-mib=2000000000"}, err: "logs.hourly-budget-mib"},
		{name: "spool below one segment", args: []string{"-logs.spool-max-mib=7"}, err: "logs.spool-max-mib"},
		{name: "spool at the minimum", args: []string{"-logs.spool-max-mib=8"}, want: Logs{0, 8, 90, 72, DefaultLogsAgentResultRetentionDays, DefaultLogsUsageRetentionDays}},
		{name: "spool zero", args: []string{"-logs.spool-max-mib=0"}, err: "logs.spool-max-mib"},
		{name: "command retention zero", args: []string{"-logs.command-retention-days=0"}, err: "logs.command-retention-days"},
		{name: "command retention negative", args: []string{"-logs.command-retention-days=-1"}, err: "logs.command-retention-days"},
		{name: "command retention too large", args: []string{"-logs.command-retention-days=40000"}, err: "logs.command-retention-days"},
		{name: "process retention zero", args: []string{"-logs.process-retention-hours=0"}, err: "logs.process-retention-hours"},
		{name: "process retention negative", args: []string{"-logs.process-retention-hours=-5"}, err: "logs.process-retention-hours"},
		{name: "process retention too large", args: []string{"-logs.process-retention-hours=900000"}, err: "logs.process-retention-hours"},
		{name: "agent result retention", args: []string{"-logs.agent-result-retention-days=30"},
			want: Logs{0, DefaultLogsSpoolMaxMiB, 90, 72, 30, DefaultLogsUsageRetentionDays}},
		{name: "agent result retention from the environment", env: map[string]string{"BBRAFT_LOGS_AGENT_RESULT_RETENTION_DAYS": "3"},
			want: Logs{0, DefaultLogsSpoolMaxMiB, 90, 72, 3, DefaultLogsUsageRetentionDays}},
		{name: "agent result retention zero", args: []string{"-logs.agent-result-retention-days=0"}, err: "logs.agent-result-retention-days"},
		{name: "agent result retention too large", args: []string{"-logs.agent-result-retention-days=40000"}, err: "logs.agent-result-retention-days"},
		{name: "usage retention at the minimum", args: []string{"-logs.usage-retention-days=31"},
			want: Logs{0, DefaultLogsSpoolMaxMiB, 90, 72, DefaultLogsAgentResultRetentionDays, 31}},
		{name: "usage retention from the environment", env: map[string]string{"BBRAFT_LOGS_USAGE_RETENTION_DAYS": "400"},
			want: Logs{0, DefaultLogsSpoolMaxMiB, 90, 72, DefaultLogsAgentResultRetentionDays, 400}},
		{name: "usage retention below a month", args: []string{"-logs.usage-retention-days=30"}, err: "logs.usage-retention-days must be at least 31"},
		{name: "usage retention too large", args: []string{"-logs.usage-retention-days=40000"}, err: "logs.usage-retention-days is too large"},
		{name: "not a number in the environment", env: map[string]string{"BBRAFT_LOGS_SPOOL_MAX_MIB": "lots"}, err: "BBRAFT_LOGS_SPOOL_MAX_MIB"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Load error = %v, want it to name %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Logs != tt.want {
				t.Errorf("Logs = %+v, want %+v", c.Logs, tt.want)
			}
		})
	}
}

func TestLogsBytes(t *testing.T) {
	tests := []struct {
		name   string
		logs   Logs
		budget int64
	}{
		{"default", Logs{HourlyBudgetMiB: 0}, 0},
		{"limit", Logs{HourlyBudgetMiB: 3}, 3 << 20},
		{"no limit", Logs{HourlyBudgetMiB: LogsNoLimit}, -1},
	}
	for _, tt := range tests {
		if got := tt.logs.HourlyBudgetBytes(); got != tt.budget {
			t.Errorf("%s: HourlyBudgetBytes = %d, want %d", tt.name, got, tt.budget)
		}
	}
	if got := (Logs{SpoolMaxMiB: 256}).SpoolMaxBytes(); got != 256<<20 {
		t.Errorf("SpoolMaxBytes = %d", got)
	}
}
