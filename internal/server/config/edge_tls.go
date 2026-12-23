package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// The -edge.tls-mode values that obtain the edge's certificate themselves,
// besides [EdgeTLSOff].
const (
	// EdgeTLSStatic serves the pair of -edge.tls-cert-file and
	// -edge.tls-key-file, reloading it when the files change.
	EdgeTLSStatic = "static"
	// EdgeTLSACME obtains and renews a certificate by ACME DNS-01.
	EdgeTLSACME = "acme"
)

// The -edge.dns-provider values.
const (
	// EdgeDNSDNSimple publishes challenge records in a DNSimple zone.
	EdgeDNSDNSimple = "dnsimple"
	// EdgeDNSChallTestSrv publishes them in pebble's test DNS server.
	EdgeDNSChallTestSrv = "challtestsrv"
)

// EdgeTLS says where the edge's certificate comes from.
type EdgeTLS struct {
	// TLSCertFile and TLSKeyFile are the pair of the static mode
	// (-edge.tls-cert-file, -edge.tls-key-file).
	TLSCertFile string
	TLSKeyFile  string
	// ACMEDirectory is the authority's directory URL (-edge.acme.directory).
	ACMEDirectory string
	// ACMEEmail is the contact address of the ACME account
	// (-edge.acme.email).
	ACMEEmail string
	// ACMECAFile adds roots trusted for the ACME server
	// (-edge.acme.ca-file).
	ACMECAFile string
	// DNSProvider publishes the DNS-01 records (-edge.dns-provider).
	DNSProvider string
	// DNSimpleTokenFile holds the DNSimple API token
	// (-edge.dnsimple.token-file).
	DNSimpleTokenFile string
	// ChallTestSrvURL is the management URL of pebble's test DNS server
	// (-edge.challtestsrv.url).
	ChallTestSrvURL string
	// DNSNameservers is a comma-separated list of host or host:port asked,
	// instead of the zone's own servers, whether a record is visible
	// (-edge.dns.nameservers).
	DNSNameservers string
}

// Nameservers returns the entries of DNSNameservers, nil when there is none.
func (t EdgeTLS) Nameservers() []string {
	var list []string
	for entry := range strings.SplitSeq(t.DNSNameservers, ",") {
		if entry = strings.TrimSpace(entry); entry != "" {
			list = append(list, entry)
		}
	}
	return list
}

// edgeTLSFlags registers the certificate flags and returns the reader of their
// parsed values.
func edgeTLSFlags(str func(name, def string) *string) func() EdgeTLS {
	certFile := str("edge.tls-cert-file", "")
	keyFile := str("edge.tls-key-file", "")
	directory := str("edge.acme.directory", "")
	email := str("edge.acme.email", "")
	caFile := str("edge.acme.ca-file", "")
	provider := str("edge.dns-provider", "")
	tokenFile := str("edge.dnsimple.token-file", "")
	challTestSrv := str("edge.challtestsrv.url", "")
	nameservers := str("edge.dns.nameservers", "")
	return func() EdgeTLS {
		return EdgeTLS{
			TLSCertFile:       *certFile,
			TLSKeyFile:        *keyFile,
			ACMEDirectory:     *directory,
			ACMEEmail:         *email,
			ACMECAFile:        *caFile,
			DNSProvider:       *provider,
			DNSimpleTokenFile: *tokenFile,
			ChallTestSrvURL:   *challTestSrv,
			DNSNameservers:    *nameservers,
		}
	}
}

// validateCertificateSource checks what the TLS mode of a process running the
// edge needs, including that the files it names exist.
func (e Edge) validateCertificateSource() error {
	if err := tlsPair("edge", e.TLSCertFile, e.TLSKeyFile); err != nil {
		return err
	}
	switch e.TLSMode {
	case EdgeTLSStatic:
		if e.TLSCertFile == "" {
			return errors.New("config: edge.tls-mode=static needs -edge.tls-cert-file and -edge.tls-key-file")
		}
		return checkFiles(e.TLSCertFile, e.TLSKeyFile)
	case EdgeTLSACME:
		return e.validateACME()
	}
	return nil
}

func (e Edge) validateACME() error {
	if e.ACMEDirectory == "" {
		return errors.New("config: edge.tls-mode=acme needs -edge.acme.directory")
	}
	// The URL is not echoed: it could carry credentials.
	if u, err := url.Parse(e.ACMEDirectory); err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("config: edge.acme.directory must be an https URL without credentials")
	}
	if e.ACMEEmail == "" {
		return errors.New("config: edge.tls-mode=acme needs -edge.acme.email")
	}
	if local, domain, ok := strings.Cut(e.ACMEEmail, "@"); !ok || local == "" || domain == "" || strings.ContainsAny(e.ACMEEmail, " \t,<>") {
		return errors.New("config: edge.acme.email must be one address such as admin@example.com")
	}
	switch e.DNSProvider {
	case EdgeDNSDNSimple:
		if e.DNSimpleTokenFile == "" {
			return errors.New("config: edge.dns-provider=dnsimple needs -edge.dnsimple.token-file")
		}
		if err := checkFiles(e.DNSimpleTokenFile); err != nil {
			return err
		}
	case EdgeDNSChallTestSrv:
		if e.ChallTestSrvURL == "" {
			return errors.New("config: edge.dns-provider=challtestsrv needs -edge.challtestsrv.url")
		}
		if err := publicURL("edge.challtestsrv.url", e.ChallTestSrvURL); err != nil {
			return err
		}
	case "":
		return errors.New("config: edge.tls-mode=acme needs -edge.dns-provider (dnsimple or challtestsrv)")
	default:
		return fmt.Errorf("config: edge.dns-provider %q is not supported; use dnsimple or challtestsrv", e.DNSProvider)
	}
	for _, server := range e.Nameservers() {
		if _, _, err := net.SplitHostPort(server); err == nil {
			if err := dialAddr("edge.dns.nameservers", server); err != nil {
				return err
			}
		} else if strings.ContainsAny(server, " \t/") {
			return fmt.Errorf("config: edge.dns.nameservers: %q is not a host or host:port", server)
		}
	}
	if e.ACMECAFile != "" {
		return checkFiles(e.ACMECAFile)
	}
	return nil
}

func checkFiles(paths ...string) error {
	for _, path := range paths {
		if err := checkFile(path); err != nil {
			return err
		}
	}
	return nil
}
