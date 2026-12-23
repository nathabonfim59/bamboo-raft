package config

// Webhooks holds the webhook settings, read by the api role and the webhooks
// role.
type Webhooks struct {
	// AllowPrivateTargets (-webhooks.allow-private-targets) lets webhook URLs
	// point at private, loopback and other non-public addresses, at local
	// names and at ports other than 443, both when they are registered and
	// when deliveries dial them. It is for tests and private networks only;
	// the default refuses them, so that a webhook cannot be used to reach the
	// server's own network.
	AllowPrivateTargets bool
	// CAFile (-webhooks.ca-file) is a PEM file of certificates that
	// deliveries trust besides the system roots, for receivers with a
	// private CA. The webhooks role fails to start if it cannot read it or it
	// holds no certificate.
	CAFile string
}

// webhookFlags registers the webhook flags through Load's helpers and returns
// the reader of their parsed values.
func webhookFlags(boolean func(name string, def bool) *bool, str func(name, def string) *string) func() Webhooks {
	allowPrivate := boolean("webhooks.allow-private-targets", false)
	caFile := str("webhooks.ca-file", "")
	return func() Webhooks {
		return Webhooks{AllowPrivateTargets: *allowPrivate, CAFile: *caFile}
	}
}
