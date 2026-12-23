package config

// Telemetry holds the OpenTelemetry export settings, read by the api role (the
// test export of PUT /api/v1/telemetry) and the webhooks role (the sender).
type Telemetry struct {
	// AllowPrivateTargets (-telemetry.allow-private-targets) lets a destination
	// be a private or loopback address, a local name or a port other than 443 and
	// 4318, both when it is set and when exports dial it. It is for tests and
	// private networks only.
	AllowPrivateTargets bool
	// CAFile (-telemetry.ca-file) is a PEM file of certificates that exports trust
	// besides the system roots, for receivers with a private CA. A role that
	// cannot read it, or finds no certificate in it, fails to start.
	CAFile string
}

// telemetryFlags registers the telemetry flags through Load's helpers and
// returns the reader of their parsed values.
func telemetryFlags(boolean func(name string, def bool) *bool, str func(name, def string) *string) func() Telemetry {
	allowPrivate := boolean("telemetry.allow-private-targets", false)
	caFile := str("telemetry.ca-file", "")
	return func() Telemetry {
		return Telemetry{AllowPrivateTargets: *allowPrivate, CAFile: *caFile}
	}
}
