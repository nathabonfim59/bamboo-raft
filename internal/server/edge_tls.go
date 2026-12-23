package server

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"sync"

	"github.com/nathabonfim59/bamboo-raft/internal/edge"
	"github.com/nathabonfim59/bamboo-raft/internal/edge/acme"
	"github.com/nathabonfim59/bamboo-raft/internal/edge/dns"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// edgeCertificateSource is what a -edge.tls-mode that obtains a certificate
// builds.
type edgeCertificateSource interface {
	GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error)
	Run(ctx context.Context) error
}

// edgeOwnsCertificate reports whether the TLS mode builds its own certificate
// source, so the edge does not need Options.EdgeCertificate.
func edgeOwnsCertificate(mode string) bool {
	return mode == config.EdgeTLSStatic || mode == config.EdgeTLSACME
}

// startEdgeCertificates builds the certificate source of the TLS mode, sets it
// as options.EdgeCertificate and keeps it current until stop is called. Modes
// without a source of their own change nothing.
func startEdgeCertificates(ctx context.Context, cfg *config.Config, logger *slog.Logger, store acme.Store, options *Options) (stop func(), err error) {
	var source edgeCertificateSource
	switch cfg.Edge.TLSMode {
	case config.EdgeTLSStatic:
		source, err = edge.NewStaticCertificate(cfg.Edge.TLSCertFile, cfg.Edge.TLSKeyFile, logger)
	case config.EdgeTLSACME:
		source, err = newEdgeACME(cfg.Edge, logger, store)
	default:
		return func() {}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("server: edge: %w", err)
	}
	options.EdgeCertificate = source.GetCertificate
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	running.Go(func() { _ = source.Run(ctx) }) // Run only returns nil
	return func() {
		cancel()
		running.Wait()
	}, nil
}

// newEdgeACME returns the manager of the certificate for the hosted names and,
// when the edge serves it, the API's name.
func newEdgeACME(e config.Edge, logger *slog.Logger, store acme.Store) (*acme.Manager, error) {
	provider, propagated, err := newEdgeDNS(e, logger)
	if err != nil {
		return nil, err
	}
	return acme.New(acme.Options{
		Store:           store,
		Directory:       e.ACMEDirectory,
		Email:           e.ACMEEmail,
		CAFile:          e.ACMECAFile,
		Provider:        provider,
		WaitPropagation: propagated,
		Names:           edgeCertificateNames(e),
		Logger:          logger,
	})
}

// edgeCertificateNames lists the names the edge needs a certificate for.
func edgeCertificateNames(e config.Edge) []string {
	names := []string{"*." + e.Domain}
	if e.APIHost != "" {
		names = append(names, e.APIHost)
	}
	return names
}

// The DNS providers the certificate manager can be given.
var (
	_ acme.DNSProvider = (*dns.DNSimple)(nil)
	_ acme.DNSProvider = (*dns.ChallTestSrv)(nil)
)

// newEdgeDNS returns the DNS provider of -edge.dns-provider and the check that
// a record it published is visible, asking -edge.dns.nameservers when set.
func newEdgeDNS(e config.Edge, logger *slog.Logger) (acme.DNSProvider, func(ctx context.Context, fqdn, value string) error, error) {
	var provider acme.DNSProvider
	switch e.DNSProvider {
	case config.EdgeDNSDNSimple:
		token, err := dns.LoadToken(e.DNSimpleTokenFile)
		if err != nil {
			return nil, nil, err
		}
		dnsimple, err := dns.NewDNSimple(dns.DNSimpleOptions{Token: token, Logger: logger})
		if err != nil {
			return nil, nil, err
		}
		provider = dnsimple
	case config.EdgeDNSChallTestSrv:
		provider = dns.NewChallTestSrv(e.ChallTestSrvURL, nil)
	default:
		return nil, nil, fmt.Errorf("DNS provider %q is not supported", e.DNSProvider)
	}
	options := dns.PropagationOptions{Nameservers: e.Nameservers()}
	return provider, func(ctx context.Context, fqdn, value string) error {
		return dns.WaitPropagation(ctx, fqdn, value, options)
	}, nil
}
