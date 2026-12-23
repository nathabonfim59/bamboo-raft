package config

import (
	"errors"
	"fmt"
	"net/url"
	"time"
)

// LogSink holds the settings of the optional log sink: a Loki-compatible
// store (parkana) that receives a copy of audit lines, lifecycle events and,
// when asked, command output (the -logs.loki-* flags). Everything is off
// while URL is empty.
type LogSink struct {
	// URL is the store's base URL (-logs.loki-url, env BBRAFT_LOGS_LOKI_URL);
	// "/loki/api/v1/push" is appended. Empty: no sink. A URL with user
	// information is refused: secrets never come from flags, and parkana has
	// no authentication.
	URL string
	// Tenant is sent as X-Scope-OrgID when not empty (-logs.loki-tenant).
	Tenant string
	// Output adds command output to what is shipped (-logs.loki-output). It
	// needs Retention.
	Output bool
	// Retention is the retention the operator set in the store
	// (-logs.loki-retention, a Go duration such as 720h). A deletion of a
	// sandbox whose output was shipped waits until the last shipped time plus
	// Retention plus two hours: the copy can only age out there. Every process
	// that accepts deletions reads it, with or without URL.
	Retention time.Duration
	// QueueMiB bounds the sink's memory (-logs.loki-queue-mib); 0 is the
	// sink's default (64 MiB).
	QueueMiB int
}

// Enabled reports whether a sink is configured.
func (l LogSink) Enabled() bool { return l.URL != "" }

// QueueBytes is the sink's queue bound in bytes; 0 for its default.
func (l LogSink) QueueBytes() int64 { return int64(l.QueueMiB) << 20 }

// logSinkFlags registers the -logs.loki-* flags through Load's helpers and
// returns the reader of their parsed values, which also checks them.
func logSinkFlags(boolean func(string, bool) *bool, str func(string, string) *string, num func(string, int) *int) func() (LogSink, error) {
	rawURL := str("logs.loki-url", "")
	tenant := str("logs.loki-tenant", "")
	output := boolean("logs.loki-output", false)
	retention := str("logs.loki-retention", "")
	queue := num("logs.loki-queue-mib", 0)
	return func() (LogSink, error) {
		l := LogSink{URL: *rawURL, Tenant: *tenant, Output: *output, QueueMiB: *queue}
		if *retention != "" {
			d, err := time.ParseDuration(*retention)
			if err != nil {
				return LogSink{}, fmt.Errorf("config: logs.loki-retention: %q is not a duration such as 720h", *retention)
			}
			l.Retention = d
		}
		if err := l.validate(); err != nil {
			return LogSink{}, err
		}
		return l, nil
	}
}

// maxLogSinkRetention bounds -logs.loki-retention to about one hundred years,
// so that the times computed from it stay valid timestamps.
const maxLogSinkRetention = 100 * 365 * 24 * time.Hour

// validate checks the sink settings. Its errors never repeat the URL: it may
// hold user information.
func (l LogSink) validate() error {
	if l.URL != "" {
		u, err := url.Parse(l.URL)
		if err != nil {
			return errors.New("config: logs.loki-url is not a valid URL")
		}
		if u.User != nil {
			return errors.New("config: logs.loki-url must not hold user information: secrets never come from flags, and the store has no authentication")
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return errors.New("config: logs.loki-url must be an http or https URL")
		}
		if u.Hostname() == "" {
			return errors.New("config: logs.loki-url has no host")
		}
		if u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
			return errors.New("config: logs.loki-url must not have a query or fragment")
		}
	}
	for i := range len(l.Tenant) {
		if c := l.Tenant[i]; c < 0x21 || c > 0x7e {
			return errors.New("config: logs.loki-tenant must be printable ASCII without spaces")
		}
	}
	if l.Tenant != "" && l.URL == "" {
		return errors.New("config: logs.loki-tenant needs logs.loki-url")
	}
	if l.Output && l.URL == "" {
		return errors.New("config: logs.loki-output needs logs.loki-url")
	}
	if l.Retention < 0 || l.Retention > maxLogSinkRetention {
		return errors.New("config: logs.loki-retention must be a positive duration of at most 100 years")
	}
	if l.Output && l.Retention == 0 {
		return errors.New("config: logs.loki-output needs logs.loki-retention, the retention set in the store (for example 720h): a deletion waits until shipped output has aged out there")
	}
	if l.QueueMiB < 0 || l.QueueMiB > logsMaxMiB {
		return fmt.Errorf("config: logs.loki-queue-mib must be 0 (the default) or a size up to %d", logsMaxMiB)
	}
	return nil
}
