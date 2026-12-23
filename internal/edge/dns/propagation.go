package dns

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"
)

const (
	defaultPropagationInterval = 2 * time.Second
	// dnsQueryTimeout bounds one query, so a lost datagram or a dead
	// nameserver costs one round and not the whole wait.
	dnsQueryTimeout = 3 * time.Second
	dnsPort         = "53"
)

// PropagationOptions configures [WaitPropagation]. The zero value is ready to
// use.
type PropagationOptions struct {
	// Interval is the pause between polls; zero or less means 2 s.
	Interval time.Duration
	// Nameservers, if not empty, are queried instead of the zone's
	// authoritative nameservers: "host:port", or "host" for port 53. For tests
	// and pebble-challtestsrv.
	Nameservers []string
	// Resolver finds the zone's nameservers and their addresses; nil means
	// net.DefaultResolver. It is not used when Nameservers is set.
	Resolver *net.Resolver
}

// nameserver is one authoritative server and the addresses it can be reached
// at; any one of them speaks for it.
type nameserver struct {
	name  string
	addrs []string // host:port
}

// WaitPropagation polls the zone's authoritative nameservers until every one
// answers the TXT record fqdn containing value, or ctx ends. The error then
// wraps ctx's error and says what was still missing.
func WaitPropagation(ctx context.Context, fqdn, value string, opts PropagationOptions) error {
	name, err := canonicalName(fqdn)
	if err != nil {
		return err
	}
	interval := opts.Interval
	if interval <= 0 {
		interval = defaultPropagationInterval
	}
	servers := overrideNameservers(opts.Nameservers)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var last error
	for {
		var err error
		// Discovery is retried too: a resolver can fail for a moment.
		if len(servers) == 0 {
			servers, err = findNameservers(ctx, cmp.Or(opts.Resolver, net.DefaultResolver), name)
		}
		if err == nil {
			err = checkNameservers(ctx, servers, name, value)
			if err == nil {
				return nil
			}
		}
		// A check cut short by the end of ctx only says so; keep the
		// earlier error, which explains what was missing.
		if last == nil || !ended(ctx) {
			last = err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("dns: TXT record %s has not propagated: %w (last check: %v)", name, ctx.Err(), last)
		case <-ticker.C:
		}
	}
}

// ended reports whether ctx is done or past its deadline. A dial can time out
// on the deadline a moment before ctx.Err reports it.
func ended(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ctx.Err() != nil || ok && !time.Now().Before(deadline)
}

// overrideNameservers turns the configured list into servers with one address
// each, adding port 53 where there is none.
func overrideNameservers(list []string) []nameserver {
	var servers []nameserver
	for _, s := range list {
		addr := s
		if _, _, err := net.SplitHostPort(s); err != nil {
			addr = net.JoinHostPort(strings.Trim(s, "[]"), dnsPort)
		}
		servers = append(servers, nameserver{name: s, addrs: []string{addr}})
	}
	return servers
}

// findNameservers walks up name's labels to the closest one with NS records,
// the zone, and resolves its nameservers.
func findNameservers(ctx context.Context, resolver *net.Resolver, name string) ([]nameserver, error) {
	for zone := name; strings.Contains(zone, "."); _, zone, _ = strings.Cut(zone, ".") {
		records, err := resolver.LookupNS(ctx, zone+".")
		if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && dnsErr.IsNotFound {
			continue
		}
		if err != nil {
			// Going on to the parent could pick servers that never
			// have the record.
			return nil, fmt.Errorf("look up nameservers of %s: %w", zone, err)
		}
		if len(records) == 0 {
			continue
		}
		servers := make([]nameserver, 0, len(records))
		for _, ns := range records {
			ips, err := resolver.LookupNetIP(ctx, "ip", ns.Host)
			if err != nil {
				return nil, fmt.Errorf("look up address of nameserver %s: %w", ns.Host, err)
			}
			// IPv4 first: hosts without IPv6 are common.
			slices.SortStableFunc(ips, func(a, b netip.Addr) int {
				return cmp.Compare(a.Unmap().BitLen(), b.Unmap().BitLen())
			})
			server := nameserver{name: ns.Host}
			for _, ip := range ips {
				server.addrs = append(server.addrs, net.JoinHostPort(ip.Unmap().String(), dnsPort))
			}
			servers = append(servers, server)
		}
		return servers, nil
	}
	return nil, fmt.Errorf("no nameservers found for %s", name)
}

// checkNameservers returns nil if every server answers value for name.
func checkNameservers(ctx context.Context, servers []nameserver, name, value string) error {
	for _, server := range servers {
		values, err := queryNameserver(ctx, server, name)
		if err != nil {
			return fmt.Errorf("nameserver %s: %w", server.name, err)
		}
		if !slices.Contains(values, value) {
			return fmt.Errorf("nameserver %s does not serve the value yet", server.name)
		}
	}
	return nil
}

// queryNameserver returns the TXT values of name from the first of the server's
// addresses that answers.
func queryNameserver(ctx context.Context, server nameserver, name string) ([]string, error) {
	err := errors.New("no address")
	for _, addr := range server.addrs {
		var values []string
		values, err = queryTXT(ctx, addr, name)
		if err == nil {
			return values, nil
		}
	}
	return nil, err
}

// queryTXT asks the server at addr over UDP for the TXT records of name. A
// name that does not exist has no values.
func queryTXT(ctx context.Context, addr, name string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, dnsQueryTimeout)
	defer cancel()
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "udp", addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	// Closing unblocks the read when ctx ends.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	id := uint16(rand.Uint32())
	if _, err := conn.Write(buildTXTQuery(id, name)); err != nil {
		return nil, cmp.Or(ctx.Err(), err)
	}
	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return nil, cmp.Or(ctx.Err(), err)
		}
		resp, err := parseTXTAnswer(buf[:n])
		// Ignore stray or forged datagrams and wait for ours.
		if err != nil || resp.id != id || !strings.EqualFold(resp.question, name) {
			continue
		}
		if resp.rcode != dnsRcodeSuccess && resp.rcode != dnsRcodeNXDomain {
			return nil, fmt.Errorf("query failed with response code %d", resp.rcode)
		}
		return resp.values, nil
	}
}
