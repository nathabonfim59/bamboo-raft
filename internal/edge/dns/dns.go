// Package dns publishes and checks the TXT records of ACME DNS-01 challenges
// for the edge's certificates.
//
// A [Provider] creates the record in a zone; [WaitPropagation] then waits until
// the zone's authoritative nameservers serve it.
package dns

import (
	"context"
	"errors"
	"strings"
)

// Provider publishes one TXT record for an ACME DNS-01 challenge.
type Provider interface {
	// Present creates a TXT record fqdn (e.g.
	// "_acme-challenge.on.example.com.") with value and returns a cleanup that
	// deletes exactly that record. Present is safe to call concurrently for
	// different values of the same fqdn (a wildcard plus its apex both need
	// one).
	Present(ctx context.Context, fqdn, value string) (cleanup func(context.Context) error, err error)
}

// canonicalName returns fqdn in lower case without its trailing dot. It refuses
// names that cannot be put on the wire: empty, too long, or with an empty or
// oversized label.
func canonicalName(fqdn string) (string, error) {
	name := strings.ToLower(strings.TrimSuffix(fqdn, "."))
	// 253 characters of text are 255 octets in a DNS message.
	if name == "" || len(name) > 253 {
		return "", errors.New("dns: invalid record name")
	}
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > 63 {
			return "", errors.New("dns: invalid record name")
		}
	}
	return name, nil
}
