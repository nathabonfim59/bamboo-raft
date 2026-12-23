# Phase 3 tests of the bbraft_server role: edge, webhooks, quota and rate limit
# settings. Sourced by run.sh, which provides $here (this directory),
# $inventory and play (ansible-playbook -i $inventory).

echo '== phase 3 =='

p3_log=$(mktemp)

# p3_run <what> <playbook args...>: the play must succeed.
p3_run() {
	p3_what=$1
	shift
	if ! play "$@" >"$p3_log" 2>&1; then
		cat "$p3_log"
		echo "FAIL: $p3_what" >&2
		rm -f "$p3_log"
		exit 1
	fi
	echo "ok: $p3_what"
}

# p3_no_secret <what>: the last log holds neither edge secret placeholder.
p3_no_secret() {
	if grep -qF -e placeholder-edge-tls-key-not-real -e placeholder-dnsimple-token-not-real "$p3_log"; then
		echo "FAIL: $1 printed an edge secret" >&2
		rm -f "$p3_log"
		exit 1
	fi
	echo "ok: $1 printed no edge secret"
}

# p3_reject <what> <message> <extra args...>: validation must fail, and for the
# reason the message names. JSON results keep each message on one line.
p3_reject() {
	p3_what=$1
	p3_message=$2
	shift 2
	if (
		export ANSIBLE_CALLBACK_RESULT_FORMAT=json
		play "$here/validate.yml" "$@"
	) >"$p3_log" 2>&1; then
		echo "FAIL: accepted $p3_what" >&2
		rm -f "$p3_log"
		exit 1
	fi
	if ! grep -qF -- "$p3_message" "$p3_log"; then
		cat "$p3_log"
		echo "FAIL: $p3_what was rejected without saying: $p3_message" >&2
		rm -f "$p3_log"
		exit 1
	fi
	p3_no_secret "rejecting $p3_what" >/dev/null
	echo "ok: rejected $p3_what"
}

if ! python3 "$here/test_filters_phase3.py" >"$p3_log" 2>&1; then
	cat "$p3_log"
	echo 'FAIL: phase 3 filter unit tests' >&2
	rm -f "$p3_log"
	exit 1
fi
echo 'ok: phase 3 filter unit tests'

# An inventory that sets none of the new variables renders the same bytes.
p3_run 'default and object-store output is byte-identical to the previous role' "$here/golden.yml"

for p3_fixture in edge-acme edge-challtestsrv edge-static edge-terminator webhooks quotas agents-catalog trusted-proxies rate-limit-off; do
	p3_run "render $p3_fixture" "$here/render-phase3.yml" -e "@$here/phase3/$p3_fixture.yml"
done

for p3_fixture in edge-acme edge-static; do
	p3_run "verbose render of $p3_fixture" -vvv "$here/render-phase3.yml" -e "@$here/phase3/$p3_fixture.yml"
	p3_no_secret "verbose render of $p3_fixture"
done

acme="@$here/phase3/edge-acme.yml"
static="@$here/phase3/edge-static.yml"
off="@$here/phase3/edge-terminator.yml"

# Accepted: what the server accepts and a stricter rule might not.
p3_run 'accept plaintext edge on [::1]' "$here/validate.yml" -e "$off" -e '{"bbraft_server_edge_listen": "[::1]:8443"}'
p3_run 'accept plaintext edge on localhost' "$here/validate.yml" -e "$off" -e '{"bbraft_server_edge_listen": "localhost:8443"}'
p3_run 'accept plaintext edge on the default listen address' "$here/validate.yml" -e "$off" -e '{"bbraft_server_edge_listen": ""}'
p3_run 'accept an api host with a domain and no edge settings' "$here/validate.yml" -e '{"bbraft_server_roles": "api", "bbraft_server_edge_domain": "on.example.test"}'
p3_run 'accept the unlimited default profile without a file' "$here/validate.yml" -e '{"bbraft_server_quota_default_profile": "unlimited"}'

# Roles.
p3_reject 'an unknown role' 'roles must be all or a comma-separated subset' -e '{"bbraft_server_roles": "api,proxy"}'
p3_reject 'a duplicate edge role' 'roles must be all or a comma-separated subset' -e "$off" -e '{"bbraft_server_roles": "edge,edge"}'
p3_reject 'the edge role without a domain' 'bbraft_server_edge_domain is required' -e "$off" -e '{"bbraft_server_roles": "edge", "bbraft_server_edge_domain": ""}'
p3_reject 'the edge role without a TLS mode' 'the edge needs bbraft_server_edge_tls_mode' -e "$off" -e '{"bbraft_server_edge_tls_mode": ""}'

# Names and addresses.
p3_reject 'a non-string edge setting' 'must be a string' -e '{"bbraft_server_edge_domain": 5}'
for p3_domain in 'https://on.example.test' 'On.example.test' '*.example.test' 'on.example.test.' 'on.example.test:443' 'localhost' '203.0.113.7' '-on.example.test'; do
	p3_reject "the domain $p3_domain" 'bbraft_server_edge_domain must be a lowercase DNS name' -e "$off" -e "{\"bbraft_server_edge_domain\": \"$p3_domain\"}"
done
for p3_port in 0 65536 '"443.5"' '"https"'; do
	p3_reject "the URL port $p3_port" 'bbraft_server_edge_url_port must be an integer' -e "$off" -e "{\"bbraft_server_edge_url_port\": $p3_port}"
done
for p3_listen in '443' '::1:8443' '127.0.0.1:0' 'edge.example.test:443'; do
	p3_reject "the edge listen address $p3_listen" 'bbraft_server_edge_listen must be host:port' -e "$acme" -e "{\"bbraft_server_edge_listen\": \"$p3_listen\"}"
done
p3_reject 'an api host that is a URL' 'bbraft_server_edge_api_host must be a lowercase DNS name' -e "$acme" -e '{"bbraft_server_edge_api_host": "https://api.example.test"}'
p3_reject 'an api host without an upstream' 'needs bbraft_server_edge_api_upstream' -e "$acme" -e '{"bbraft_server_edge_api_upstream": ""}'
for p3_upstream in '203.0.113.10:7700' '127.0.0.1' 'api.example.test:7700'; do
	p3_reject "the api upstream $p3_upstream" 'bbraft_server_edge_api_upstream must be a loopback' -e "$acme" -e "{\"bbraft_server_edge_api_upstream\": \"$p3_upstream\"}"
done

# TLS modes.
p3_reject 'an unknown TLS mode' 'bbraft_server_edge_tls_mode must be the string' -e "$off" -e '{"bbraft_server_edge_tls_mode": "on"}'
p3_reject 'a bare YAML off' 'bbraft_server_edge_tls_mode must be the string' -e "$off" -e '{"bbraft_server_edge_tls_mode": false}'
for p3_listen in ':8443' '0.0.0.0:8443' '203.0.113.5:8443' '[::]:443' '10.0.0.5:8443'; do
	p3_reject "plaintext edge on $p3_listen" 'is limited to a loopback' -e "$off" -e "{\"bbraft_server_edge_listen\": \"$p3_listen\"}"
done
p3_reject 'plaintext off loopback on a host without the edge role' 'is limited to a loopback' -e '{"bbraft_server_edge_tls_mode": "off", "bbraft_server_edge_listen": ":8443"}'
p3_reject 'a certificate without a key' 'set both bbraft_server_edge_tls_cert' -e "$static" -e '{"bbraft_server_edge_tls_key": ""}'
p3_reject 'a key without a certificate' 'set both bbraft_server_edge_tls_cert' -e "$static" -e '{"bbraft_server_edge_tls_cert": ""}'
p3_reject 'static TLS without a pair' 'needs bbraft_server_edge_tls_cert and' -e "$static" -e '{"bbraft_server_edge_tls_cert": "", "bbraft_server_edge_tls_key": ""}'

# ACME and DNS providers.
p3_reject 'an unknown DNS provider' 'bbraft_server_edge_dns_provider must be dnsimple or challtestsrv' -e "$acme" -e '{"bbraft_server_edge_dns_provider": "route53"}'
p3_reject 'a DNSimple token with a newline' 'must be a single token without whitespace' -e "$acme" -e '{"bbraft_server_edge_dnsimple_token": "placeholder-dnsimple-token-not-real\n"}'
for p3_ns in 'ns.example.com/dns' 'ns.example.com:70000' ':53' 'ns one'; do
	p3_reject "the nameserver $p3_ns" 'bbraft_server_edge_dns_nameservers must be a comma-separated list' -e "$acme" -e "{\"bbraft_server_edge_dns_nameservers\": \"$p3_ns\"}"
done
for p3_url in '' 'http://acme.example.test/directory' 'https://user:pw@acme.example.test/directory' 'https:///directory'; do
	p3_reject "the ACME directory '$p3_url'" 'needs bbraft_server_edge_acme_directory' -e "$acme" -e "{\"bbraft_server_edge_acme_directory\": \"$p3_url\"}"
done
for p3_email in '' 'admin' '@example.com' 'a@example.com, b@example.com'; do
	p3_reject "the ACME email '$p3_email'" 'needs bbraft_server_edge_acme_email' -e "$acme" -e "{\"bbraft_server_edge_acme_email\": \"$p3_email\"}"
done
p3_reject 'ACME without a DNS provider' 'needs bbraft_server_edge_dns_provider' -e "$acme" -e '{"bbraft_server_edge_dns_provider": ""}'
p3_reject 'dnsimple without a token' 'dnsimple needs bbraft_server_edge_dnsimple_token' -e "$acme" -e '{"bbraft_server_edge_dnsimple_token": ""}'
p3_reject 'challtestsrv without a URL' 'challtestsrv needs' -e "$acme" -e '{"bbraft_server_edge_dns_provider": "challtestsrv"}'

# Webhooks, quotas, trusted proxies and the rate limit.
p3_reject 'a non-boolean webhook switch' 'bbraft_server_webhooks_allow_private_targets must be true or false' -e '{"bbraft_server_webhooks_allow_private_targets": "sometimes"}'
p3_reject 'a non-string webhook CA path' 'bbraft_server_webhooks_ca_src a path' -e '{"bbraft_server_webhooks_ca_src": ["ca.pem"]}'
p3_reject 'a non-string quota profile' 'must be strings' -e '{"bbraft_server_quota_default_profile": 3}'
p3_reject 'a default profile without a file' 'bbraft_server_quota_profiles_src must point at the file' -e '{"bbraft_server_quota_default_profile": "starter"}'
for p3_proxies in '"203.0.113.0/24"' '["203.0.113.7"]' '["203.0.113.0/33"]' '["203.0.113.0/255.255.255.0"]' '["proxy.example.com/24"]' '[""]'; do
	p3_reject "the trusted proxies $p3_proxies" 'bbraft_server_trusted_proxies must be a list of CIDR prefixes' -e "{\"bbraft_server_trusted_proxies\": $p3_proxies}"
done
for p3_limit in -1 '"1.5"' '"many"' true; do
	p3_reject "the rate limit $p3_limit" 'bbraft_server_ip_rate_limit must be a positive integer' -e "{\"bbraft_server_ip_rate_limit\": $p3_limit}"
done
for p3_tracked in 0 -1 '"1e3"'; do
	p3_reject "the tracked address count $p3_tracked" 'bbraft_server_ip_rate_limit_tracked must be a positive integer' -e "{\"bbraft_server_ip_rate_limit_tracked\": $p3_tracked}"
done

rm -f "$p3_log"
