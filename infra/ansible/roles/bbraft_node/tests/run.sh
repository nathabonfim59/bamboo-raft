#!/bin/sh
# Role-local checks for bbraft_node. Local connection only: no system package,
# user, directory, systemd unit or service is changed on the host; temporary
# trees are used. Run from infra/ansible:
#
#   mise exec -- sh roles/bbraft_node/tests/run.sh
#
# Set BBRAFT_NODE_BIN to a real built bbraft-node to additionally pass the
# rendered ExecStart flags and values through the actual Go flag parser.
set -eu

# Keep the role tree free of __pycache__ from the filter unit test and Ansible.
export PYTHONDONTWRITEBYTECODE=1

here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
ansible_dir=$(CDPATH='' cd -- "$here/../../.." && pwd)
cd "$ansible_dir"

if ! command -v ansible-playbook >/dev/null 2>&1; then
    echo "ansible-playbook not found; run through: cd infra/ansible && mise exec -- sh roles/bbraft_node/tests/run.sh" >&2
    exit 2
fi

export ANSIBLE_CONFIG="$ansible_dir/ansible.cfg"
inventory="$here/inventory.yml"
fixtures="$here/fixtures"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

play() {
    ansible-playbook -i "$inventory" "$@"
}

images_json() {
    printf '{"bbraft_node_images":["%s"]}' "$1"
}

echo "== filter unit tests =="
python3 "$here/test_filters.py"
python3 "$here/test_forward_guard.py"

echo "== controller fake provisioning regression =="
sh "$here/controller-fake.sh"

echo "== syntax check =="
play "$here/syntax.yml" --syntax-check
play "$here/validate.yml" --syntax-check
play "$here/render.yml" --syntax-check
play "$here/immutable.yml" --syntax-check
play "$here/staged-corruption.yml" --syntax-check
play "$here/devices.yml" --syntax-check
play "$here/image-publish.yml" --syntax-check
play "$here/ip-forward.yml" --syntax-check

echo "== valid input =="
play "$here/validate.yml" >/dev/null
echo "ok: valid placeholders accepted"

echo "== render =="
if [ -n "${BBRAFT_NODE_BIN:-}" ]; then
    play "$here/render.yml" \
        -e "bbraft_node_render_output=$tmp/unit-full.service" \
        -e "bbraft_node_render_output_default=$tmp/unit.service" \
        -e "bbraft_node_render_output_tls=$tmp/unit-tls.service" \
        -e "bbraft_node_render_output_memory=$tmp/unit-memory.service"
    python3 "$here/check_unit_flags.py" "$BBRAFT_NODE_BIN" "$tmp/unit.service"
    python3 "$here/check_unit_flags.py" "$BBRAFT_NODE_BIN" "$tmp/unit-full.service"
    python3 "$here/check_unit_flags.py" "$BBRAFT_NODE_BIN" "$tmp/unit-tls.service"
    python3 "$here/check_unit_flags.py" "$BBRAFT_NODE_BIN" "$tmp/unit-memory.service"
else
    play "$here/render.yml"
fi

# An image with the inspector's initramfs, the fifth artifact. The placeholder
# artifact and its manifest entry are made here from the four-artifact fixture;
# the id stays image-fixture, which render.yml names as the default image.
echo "== render with a five-artifact image =="
mkdir -p "$tmp/five"
cp -a "$fixtures/image-fixture" "$tmp/five/image-fixture"
python3 -c 'import hashlib, json, pathlib, sys
image = pathlib.Path(sys.argv[1])
data = b"placeholder inspector\n"
(image / "inspector.cpio.zst").write_bytes(data)
manifest = json.loads((image / "manifest.json").read_text())
manifest["artifacts"]["inspector.cpio.zst"] = {"sha256": hashlib.sha256(data).hexdigest(), "size": len(data)}
(image / "manifest.json").write_text(json.dumps(manifest))' "$tmp/five/image-fixture"
five_entries='{"bbraft_node_expect_image_files":["initrd","inspector.cpio.zst","kernel","packages.json","root.qcow2"],"bbraft_node_expect_image_entries":["initrd","inspector.cpio.zst","kernel","manifest.json","packages.json","root.qcow2"]}'
play "$here/render.yml" -e "$(images_json "$tmp/five/image-fixture")" -e "$five_entries"
echo "ok: a five-artifact image is published and re-verified"

echo "== Phase 3 inventory: the unit differs from the Phase 3 render by the later always-rendered flags only =="
play "$here/journal-render.yml" --syntax-check
play "$here/journal-render.yml"
# The comparison must fail on any other difference: a copy of today's template
# with one other flag changed.
sed 's/-node.health-interval /-node.health-intervals /' "$here/../templates/bbraft-node.service.j2" >"$tmp/third-difference.j2"
if play "$here/journal-render.yml" -e "bbraft_node_journal_template=$tmp/third-difference.j2" >"$tmp/third-difference.log" 2>&1; then
    echo "FAIL: a third difference from the Phase 3 render was accepted" >&2
    exit 1
fi
grep -F -q -- "differs from" "$tmp/third-difference.log" || { echo "FAIL: the third difference failed at an unexpected stage" >&2; exit 1; }
echo "ok: a third difference is rejected"

echo "== immutable images and failed sources =="
play "$here/immutable.yml"

echo "== check mode names the binary replacement =="
play "$here/binary-preview.yml" --syntax-check
preview_binary() { # DESCRIPTION EXPECTED (empty: no preview); the tree is $tmp/preview
    if ! play "$here/binary-preview.yml" --check -e "bbraft_node_preview_root=$tmp/preview" >"$tmp/preview.log" 2>&1; then
        echo "FAIL: $1: the check-mode play failed" >&2
        sed -n '1,160p' "$tmp/preview.log" >&2
        exit 1
    fi
    if [ -n "$2" ] && ! tr -s '\n ' '  ' <"$tmp/preview.log" | grep -F -q -- "$2"; then
        echo "FAIL: $1: the output lacks: $2" >&2
        sed -n '1,160p' "$tmp/preview.log" >&2
        exit 1
    fi
    if [ -z "$2" ] && grep -E -q 'would be (replaced|installed)' "$tmp/preview.log"; then
        echo "FAIL: $1: a replacement was announced" >&2
        exit 1
    fi
    echo "ok: $1"
}
mkdir -p "$tmp/preview/bin" "$tmp/preview/etc" "$tmp/preview/var/images"
wanted_sha=$(sha256sum "$fixtures/bbraft-node" | cut -d' ' -f1)
preview_binary "a first install is announced" "bin/bbraft-node would be installed (wanted sha256 $wanted_sha)"
echo "an older node" >"$tmp/preview/bin/bbraft-node"
old_sha=$(sha256sum "$tmp/preview/bin/bbraft-node" | cut -d' ' -f1)
preview_binary "a replacement names both checksums" "bin/bbraft-node would be replaced (installed sha256 $old_sha, wanted sha256 $wanted_sha)"
if [ "$(cat "$tmp/preview/bin/bbraft-node")" != "an older node" ]; then
    echo "FAIL: check mode changed the installed binary" >&2
    exit 1
fi
cp "$fixtures/bbraft-node" "$tmp/preview/bin/bbraft-node"
preview_binary "an unchanged binary is not announced" ""

echo "== target staged-image corruption =="
play "$here/staged-corruption.yml"

echo "== device policy task =="
play "$here/devices.yml"

echo "== no-clobber image publication =="
play "$here/image-publish.yml"

echo "== guarded IPv4 forwarding (fake nft/sysctl, real nft in a private namespace) =="
sh "$here/ip-forward.sh"

echo "== rejected input =="
expect_fail() {
    desc=$1
    expected=$2
    playbook=$3
    shift 3
    log=$(mktemp)
    if play "$playbook" "$@" >"$log" 2>&1; then
        echo "FAIL: accepted $desc" >&2
        sed -n '1,160p' "$log" >&2
        rm -f "$log"
        exit 1
    fi
    if ! grep -F -q -- "$expected" "$log"; then
        echo "FAIL: $desc failed at an unexpected stage (missing: $expected)" >&2
        sed -n '1,160p' "$log" >&2
        rm -f "$log"
        exit 1
    fi
    rm -f "$log"
    echo "ok: rejected $desc ($expected)"
}

python3 -c 'print("bbraft_node_token: \"" + "a" * 8192 + "\"")' >"$tmp/token-8192.yml"
python3 -c 'print("bbraft_node_token: \"" + "\u00e9" * 4096 + "\"")' >"$tmp/token-8192-utf8.yml"
python3 -c 'print("bbraft_node_token: \"" + "a" * 8193 + "\"")' >"$tmp/long-token.yml"
python3 -c 'print("bbraft_node_token: \"" + "\u00e9" * 4097 + "\"")' >"$tmp/long-token-utf8.yml"

play "$here/validate.yml" -e @"$tmp/token-8192.yml" >/dev/null
play "$here/validate.yml" -e @"$tmp/token-8192-utf8.yml" >/dev/null
echo "ok: 8192-byte ASCII and multibyte tokens accepted"

play "$here/validate.yml" -e 'bbraft_node_cpu_overcommit=2.5' -e 'bbraft_node_memory_overcommit=4' -e 'bbraft_node_disk_overcommit=1.25' >/dev/null
echo "ok: non-default overcommit ratios accepted"

play "$here/validate.yml" -e '{"bbraft_node_network_management": ["100.64.0.0/10"]}' >/dev/null
play "$here/validate.yml" -e '{"bbraft_node_network_resolvers": ["1.1.1.1"]}' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_ssh_ingress_addr=100.100.1.1' >/dev/null
echo "ok: management networks, a single resolver and a CGNAT ingress address accepted"

expect_fail "no binary source" "Required caller inputs are present" "$here/validate.yml" -e 'bbraft_node_binary_src='
expect_fail "binary source with '..'" "| realpath }}" "$here/validate.yml" -e "bbraft_node_binary_src=$here/../tests/fixtures/bbraft-node"
expect_fail "image with '..'" "| realpath }}" "$here/validate.yml" -e "$(images_json "$here/../tests/fixtures/image-fixture")"
play "$here/validate.yml" -e "{\"bbraft_node_binary_src\":\"{{ ('$here/../tests/fixtures/bbraft-node') | realpath }}\"}" >/dev/null
echo "ok: the documented realpath form is accepted"
expect_fail "both binary sources" "set bbraft_node_binary_src or bbraft_node_binary_url, not both" "$here/validate.yml" -e 'bbraft_node_binary_url=https://example.invalid/bbraft-node'
expect_fail "short binary checksum" "bbraft_node_binary_sha256 must be 64 lowercase hex characters" "$here/validate.yml" -e 'bbraft_node_binary_sha256=deadbeef'
expect_fail "mismatched binary checksum" "does not match bbraft_node_binary_sha256" "$here/validate.yml" \
    -e 'bbraft_node_binary_sha256=0000000000000000000000000000000000000000000000000000000000000000'
expect_fail "no token source" "Required caller inputs are present" "$here/validate.yml" -e 'bbraft_node_token=' -e 'bbraft_node_token_src='
expect_fail "both token sources" "set bbraft_node_token or bbraft_node_token_src, not both" "$here/validate.yml" -e "bbraft_node_token_src=$fixtures/node.token"
expect_fail "token with a newline" "The token value is a single line within the node's byte bound" "$here/validate.yml" -e @"$here/invalid/token-newline.yml"
expect_fail "token over 8192 bytes" "The token value is a single line within the node's byte bound" "$here/validate.yml" -e @"$tmp/long-token.yml"
expect_fail "multibyte token over 8192 bytes" "The token value is a single line within the node's byte bound" "$here/validate.yml" -e @"$tmp/long-token-utf8.yml"
expect_fail "missing token file" "The token source is a small regular file" "$here/validate.yml" \
    -e 'bbraft_node_token=' -e 'bbraft_node_token_src=/nonexistent/node.token'
expect_fail "whitespace-only token file" "The token source contains one nonempty token line" "$here/validate.yml" \
    -e 'bbraft_node_token=' -e "bbraft_node_token_src=$fixtures/token-whitespace"
expect_fail "public server address" "host must be loopback or private" "$here/validate.yml" -e 'bbraft_node_server_addr=203.0.113.10:7701'
expect_fail "wildcard server address" "the wildcard address is not usable" "$here/validate.yml" -e 'bbraft_node_server_addr=0.0.0.0:7701'
expect_fail "portless server address" "is not host:port" "$here/validate.yml" -e 'bbraft_node_server_addr=127.0.0.1'
expect_fail "link-local server address" "host must be loopback or private" "$here/validate.yml" -e 'bbraft_node_server_addr=169.254.1.1:7701'
expect_fail "IPv6 link-local server address" "host must be loopback or private" "$here/validate.yml" -e 'bbraft_node_server_addr=[fe80::1]:7701'
expect_fail "hostname server address" "host must be localhost or an IP literal" "$here/validate.yml" -e 'bbraft_node_server_addr=example.com:7701'
expect_fail "unbracketed IPv6 server address" "IPv6 addresses must be bracketed" "$here/validate.yml" -e 'bbraft_node_server_addr=::1:7701'
expect_fail "root data dir" "clean canonical absolute POSIX text" "$here/validate.yml" \
    -e 'bbraft_node_data_dir=/' -e 'bbraft_node_image_dir=/images'
expect_fail "root image dir" "clean canonical absolute POSIX text" "$here/validate.yml" -e 'bbraft_node_image_dir=/'
expect_fail "root config dir" "clean canonical absolute POSIX text" "$here/validate.yml" \
    -e 'bbraft_node_config_dir=/' -e 'bbraft_node_token_file=/node.token' -e 'bbraft_node_server_tls_ca_path=/server-ca.pem'
expect_fail "root token file" "clean canonical absolute POSIX text" "$here/validate.yml" -e 'bbraft_node_token_file=/'
expect_fail "root binary path" "clean canonical absolute POSIX text" "$here/validate.yml" -e 'bbraft_node_binary_path=/'
expect_fail "relative data dir" "is not absolute" "$here/validate.yml" -e 'bbraft_node_data_dir=var/lib/bbraft'
expect_fail "traversing data dir" "contains a '..' component" "$here/validate.yml" -e 'bbraft_node_data_dir=/var/lib/../etc'
expect_fail "dot-aliased data dir" "is not a clean canonical path" "$here/validate.yml" -e 'bbraft_node_data_dir=/var/lib/./bbraft'
expect_fail "double-slash data dir" "contains repeated slashes" "$here/validate.yml" -e 'bbraft_node_data_dir=//var/lib/bbraft'
expect_fail "trailing-slash data dir" "is not a clean canonical path" "$here/validate.yml" -e 'bbraft_node_data_dir=/var/lib/bbraft/'
# Default-independent: both sides of each conflict are set explicitly.
expect_fail "conflicting data and image dirs" "clean canonical absolute POSIX text" "$here/validate.yml" \
    -e 'bbraft_node_data_dir=/var/lib/bbraft-fixture' -e 'bbraft_node_image_dir=/var/lib/bbraft-fixture'
expect_fail "conflicting aliased destinations" "is not a clean canonical path" "$here/validate.yml" \
    -e 'bbraft_node_data_dir=/var/lib/bbraft-fixture' -e 'bbraft_node_image_dir=/var/lib/./bbraft-fixture'
expect_fail "conflicting token and binary paths" "clean canonical absolute POSIX text" "$here/validate.yml" \
    -e 'bbraft_node_config_dir=/usr/local/bin' -e 'bbraft_node_binary_path=/usr/local/bin/bbraft-node' \
    -e 'bbraft_node_token_file=/usr/local/bin/bbraft-node'
expect_fail "token outside the config directory" "clean canonical absolute POSIX text" "$here/validate.yml" -e 'bbraft_node_token_file=/tmp/node.token'
expect_fail "node id with a space" "node.id/default-image" "$here/validate.yml" -e '{"bbraft_node_id":"bad node"}'
expect_fail "default image traversal" "node.id/default-image" "$here/validate.yml" -e 'bbraft_node_default_image=../image'
expect_fail "host CPU model" "node.id/default-image" "$here/validate.yml" -e 'bbraft_node_cpu_model=host'
expect_fail "max CPU model" "node.id/default-image" "$here/validate.yml" -e 'bbraft_node_cpu_model=max'
expect_fail "cpu-features owning vmx" "cpu-features must be at most 32" "$here/validate.yml" -e '{"bbraft_node_cpu_features": ["+vmx"]}'
expect_fail "unsigned cpu feature" "cpu-features must be at most 32" "$here/validate.yml" -e '{"bbraft_node_cpu_features": ["pcid"]}'
expect_fail "cpu feature twice" "cpu-features must be at most 32" "$here/validate.yml" -e '{"bbraft_node_cpu_features": ["-pcid", "+pcid"]}'
expect_fail "cpu-features as a string" "cpu-features must be at most 32" "$here/validate.yml" -e 'bbraft_node_cpu_features=-pcid'
expect_fail "invalid cpu-nested" "node.cpu-nested must be auto, on or off" "$here/validate.yml" -e 'bbraft_node_cpu_nested=maybe'
expect_fail "zero boot timeout" "must be a positive Go duration" "$here/validate.yml" -e 'bbraft_node_boot_timeout=0s'
expect_fail "sub-nanosecond boot timeout" "must be a positive Go duration" "$here/validate.yml" -e 'bbraft_node_boot_timeout=0.5ns'
expect_fail "oversized boot timeout" "overflows int64 nanoseconds" "$here/validate.yml" -e 'bbraft_node_boot_timeout=2562048h'
expect_fail "unparseable boot timeout" "must be a positive Go duration" "$here/validate.yml" -e 'bbraft_node_boot_timeout=soon'
expect_fail "negative capacity" "expected a non-negative decimal integer" "$here/validate.yml" -e 'bbraft_node_capacity_vcpus=-1'
expect_fail "fractional capacity" "expected a non-negative decimal integer" "$here/validate.yml" -e 'bbraft_node_capacity_vcpus=1.5'
expect_fail "overflowing vCPU capacity" "overflows the resource type" "$here/validate.yml" -e 'bbraft_node_capacity_vcpus=4294967296'
expect_fail "zero cpu overcommit" "expected a finite positive ratio" "$here/validate.yml" -e 'bbraft_node_cpu_overcommit=0'
expect_fail "negative memory overcommit" "expected a finite positive ratio" "$here/validate.yml" -e 'bbraft_node_memory_overcommit=-1.5'
expect_fail "text disk overcommit" "expected a finite positive ratio" "$here/validate.yml" -e 'bbraft_node_disk_overcommit=abc'
expect_fail "overflowing cpu overcommit" "expected a finite positive ratio" "$here/validate.yml" -e 'bbraft_node_cpu_overcommit=1e309'
expect_fail "underflowing memory overcommit" "expected a finite positive ratio" "$here/validate.yml" -e 'bbraft_node_memory_overcommit=1e-400'
expect_fail "whitespace-padded disk overcommit" "expected a finite positive ratio" "$here/validate.yml" -e '{"bbraft_node_disk_overcommit":" 1.5 "}'
expect_fail "boolean cpu overcommit" "expected a finite positive ratio" "$here/validate.yml" -e @"$here/invalid/overcommit-cpu-bool.yml"
expect_fail "NaN memory overcommit" "expected a finite positive ratio" "$here/validate.yml" -e @"$here/invalid/overcommit-memory-nan.yml"
expect_fail "infinite disk overcommit" "expected a finite positive ratio" "$here/validate.yml" -e @"$here/invalid/overcommit-disk-inf.yml"
expect_fail "world-readable token mode" "token must be owned by the service at 0600/0400" "$here/validate.yml" -e 'bbraft_node_secret_mode=0644'
expect_fail "owner-executable token mode" "token must be owned by the service at 0600/0400" "$here/validate.yml" -e 'bbraft_node_secret_mode=0500'
expect_fail "class-shadowed image file mode" "image files 0444" "$here/validate.yml" -e 'bbraft_node_image_file_mode=0004'
expect_fail "class-shadowed image directory mode" "image directories 0555" "$here/validate.yml" -e 'bbraft_node_image_mode=0005'
expect_fail "world-writable data mode" "data 0700" "$here/validate.yml" -e 'bbraft_node_data_mode=0755'
expect_fail "group-readable config mode" "config 0750" "$here/validate.yml" -e 'bbraft_node_config_mode=0700'
expect_fail "writable image mode" "image directories 0555" "$here/validate.yml" -e 'bbraft_node_image_mode=0755'
expect_fail "writable image file mode" "image files 0444" "$here/validate.yml" -e 'bbraft_node_image_file_mode=0666'
expect_fail "non-executable binary mode" "binary 0755" "$here/validate.yml" -e 'bbraft_node_binary_mode=0644'
expect_fail "read-only binary without world exec" "binary 0755" "$here/validate.yml" -e 'bbraft_node_binary_mode=0751'
expect_fail "dev user network mode in the production role" "always deploys production TAP networking" "$here/validate.yml" \
    -e 'bbraft_node_network_mode=user'
expect_fail "no network prefix" "always deploys production TAP networking" "$here/validate.yml" -e 'bbraft_node_network_prefix='
expect_fail "no network gateway" "always deploys production TAP networking" "$here/validate.yml" -e 'bbraft_node_network_gateway='
# The raw pool is disabled here too, so a missing SSH ingress input keeps
# reaching the same completeness check it always did.
expect_fail "no ssh ingress address" "always deploys production TAP networking" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_addr=' -e 'bbraft_node_raw_port_range='
expect_fail "no ssh ingress interface" "always deploys production TAP networking" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_iface=' -e 'bbraft_node_raw_port_range='
expect_fail "no ssh port range" "always deploys production TAP networking" "$here/validate.yml" \
    -e 'bbraft_node_ssh_port_range=' -e 'bbraft_node_raw_port_range='
expect_fail "public guest prefix" "is not a private range" "$here/validate.yml" -e 'bbraft_node_network_prefix=8.8.8.0/24'
expect_fail "narrow guest prefix" "must be between /8 and /30" "$here/validate.yml" -e 'bbraft_node_network_prefix=10.42.0.0/31'
expect_fail "gateway outside the guest prefix" "is outside" "$here/validate.yml" -e 'bbraft_node_network_gateway=10.43.0.1'
expect_fail "gateway on the network address" "is the network address of" "$here/validate.yml" \
    -e 'bbraft_node_network_gateway=10.42.0.0'
expect_fail "gateway on the broadcast address" "is the broadcast address of" "$here/validate.yml" \
    -e 'bbraft_node_network_gateway=10.42.255.255'
expect_fail "three resolvers" "VM networking must be a complete" "$here/validate.yml" \
    -e '{"bbraft_node_network_resolvers":["1.1.1.1","9.9.9.9","8.8.8.8"]}'
expect_fail "no resolvers" "VM networking must be a complete" "$here/validate.yml" \
    -e '{"bbraft_node_network_resolvers":[]}'
expect_fail "resolvers as a string" "VM networking must be a complete" "$here/validate.yml" \
    -e 'bbraft_node_network_resolvers=1.1.1.1,9.9.9.9'
expect_fail "management networks as a string" "VM networking must be a complete" "$here/validate.yml" \
    -e 'bbraft_node_network_management=100.64.0.0/10'
expect_fail "private resolver" "is not a public unicast address" "$here/validate.yml" \
    -e '{"bbraft_node_network_resolvers":["10.42.0.53"]}'
expect_fail "management network overlapping the guest prefix" "VM networking must be a complete" "$here/validate.yml" \
    -e '{"bbraft_node_network_management":["10.42.0.0/24"]}'
expect_fail "malformed management network" "is not an IPv4 prefix" "$here/validate.yml" \
    -e '{"bbraft_node_network_management":["tailnet"]}'
expect_fail "ssh ingress inside the guest prefix" "VM networking must be a complete" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_addr=10.42.0.9'
expect_fail "loopback ssh ingress address" "is not a unicast address" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_addr=127.0.0.1'
expect_fail "unspecified ssh ingress address" "is not a unicast address" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_addr=0.0.0.0'
expect_fail "multicast ssh ingress address" "is not a unicast address" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_addr=224.0.0.1'
expect_fail "link-local ssh ingress address" "is not a unicast address" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_addr=169.254.1.1'
expect_fail "broadcast ssh ingress address" "is not a unicast address" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_addr=255.255.255.255'
expect_fail "dotted-netmask guest prefix" "is not an IPv4 prefix" "$here/validate.yml" \
    -e 'bbraft_node_network_prefix=10.42.0.0/255.255.0.0'
expect_fail "dotted-netmask management prefix" "is not an IPv4 prefix" "$here/validate.yml" \
    -e '{"bbraft_node_network_management":["100.64.0.0/255.192.0.0"]}'
expect_fail "hostmask management prefix" "is not an IPv4 prefix" "$here/validate.yml" \
    -e '{"bbraft_node_network_management":["100.64.0.0/0.63.255.255"]}'
expect_fail "ssh ingress interface equals the bridge" "VM networking must be a complete" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_iface=bbraft0'
expect_fail "invalid ssh ingress interface" "contains a forbidden character" "$here/validate.yml" \
    -e 'bbraft_node_ssh_ingress_iface=bad/iface'
expect_fail "reserved bridge name" '"lo" is reserved' "$here/validate.yml" -e 'bbraft_node_network_bridge=lo'
expect_fail "overlong bridge name" "longer than 15 bytes" "$here/validate.yml" \
    -e 'bbraft_node_network_bridge=bbraft-bridge-0123'
expect_fail "privileged ssh ingress port" "must start at or above 1024" "$here/validate.yml" \
    -e 'bbraft_node_ssh_port_range=22-22999'
expect_fail "descending ssh port range" "is above maximum" "$here/validate.yml" \
    -e 'bbraft_node_ssh_port_range=22999-22000'
expect_fail "malformed ssh port range" "is not an inclusive min-max port range" "$here/validate.yml" \
    -e 'bbraft_node_ssh_port_range=22000'

# Phase 3: the raw PublishPort pool shares the SSH ingress and must be a
# disjoint 1024..65535 min-max; the stream limits, the port mark and the
# health interval mirror checkPhase3 in cmd/bbraft-node.
expect_fail "raw port range overlapping the SSH pool" "disjoint from" "$here/validate.yml" \
    -e @"$here/invalid/raw-overlaps-ssh.yml"
expect_fail "raw port range below 1024" "must start at or above 1024" "$here/validate.yml" \
    -e @"$here/invalid/raw-below-1024.yml"
expect_fail "raw port range without the SSH ingress" "publishes on the SSH ingress" "$here/validate.yml" \
    -e @"$here/invalid/raw-without-ingress.yml"
expect_fail "malformed raw port range" "is not an inclusive min-max port range" "$here/validate.yml" \
    -e 'bbraft_node_raw_port_range=23000'
# The AI proxy forward mirrors checkAIProxy in cmd/bbraft-node.
expect_fail "AI proxy forward at an IP without a server name" "the AI proxy flags are invalid" "$here/validate.yml" \
    -e @"$here/invalid/aiproxy-ip-without-name.yml"
expect_fail "AI proxy per-source cap above the node cap" "the AI proxy flags are invalid" "$here/validate.yml" \
    -e @"$here/invalid/aiproxy-source-above-node.yml"
expect_fail "AI proxy forward without a port" "the AI proxy flags are invalid" "$here/validate.yml" \
    -e 'bbraft_node_aiproxy_forward=ai.example.test'
expect_fail "port streams below the per-VM bound" "at least the per-VM bound" "$here/validate.yml" \
    -e @"$here/invalid/streams-below-per-vm.yml"
expect_fail "zero per-VM stream bound" "an integer in 1..65535" "$here/validate.yml" \
    -e @"$here/invalid/per-vm-zero.yml"
expect_fail "per-VM stream bound over 65535" "an integer in 1..65535" "$here/validate.yml" \
    -e 'bbraft_node_port_streams_per_vm=65536'
expect_fail "boolean per-VM stream bound" "an integer in 1..65535" "$here/validate.yml" \
    -e @"$here/invalid/per-vm-bool.yml"
expect_fail "node port streams over int32" "at most 2147483647" "$here/validate.yml" \
    -e 'bbraft_node_port_streams=2147483648'
expect_fail "zero port mark" "must not be zero" "$here/validate.yml" \
    -e @"$here/invalid/mark-zero.yml"
expect_fail "non-numeric port mark" "want a non-zero 32-bit number" "$here/validate.yml" \
    -e @"$here/invalid/mark-not-hex-dec.yml"
expect_fail "health interval below 1s" "outside 1s..5m" "$here/validate.yml" \
    -e @"$here/invalid/interval-500ms.yml"
expect_fail "health interval over 5m" "outside 1s..5m" "$here/validate.yml" \
    -e @"$here/invalid/interval-10m.yml"

# Phase 5 memory snapshots: the budget is an int64 byte count (the node refuses more); above 0 the
# host's swap must be encrypted or absent unless the operator overrides, and
# the swap state follows the swap role's swap_encrypt when it is defined.
for mem in "bbraft_node_memory_snapshots_max=0 bbraft_node_swap=plain" \
    "bbraft_node_memory_snapshots_max=0 bbraft_node_swap=encrypted" \
    "bbraft_node_memory_snapshots_max=0 bbraft_node_swap=none" \
    "bbraft_node_memory_snapshots_max=1073741824 bbraft_node_swap=encrypted" \
    "bbraft_node_memory_snapshots_max=1073741824 bbraft_node_swap=none" \
    '{"bbraft_node_memory_snapshots_max": 1073741824, "bbraft_node_swap": "plain", "bbraft_node_allow_plain_swap": true}' \
    "bbraft_node_memory_snapshots_max=1073741824 swap_encrypt=true" \
    "bbraft_node_memory_snapshots_max=1073741824 swap_encrypt=false bbraft_node_swap=none" \
    "bbraft_node_memory_snapshots_max=9223372036854775807 bbraft_node_swap=none"; do
    play "$here/validate.yml" -e "$mem" >/dev/null
done
echo "ok: memory snapshots accepted with no budget, encrypted or no swap, the override, a swap_encrypt-derived state and the int64 maximum"
expect_fail "memory snapshots with plain swap" "the host's swap is plain" "$here/validate.yml" \
    -e 'bbraft_node_memory_snapshots_max=1073741824' -e 'bbraft_node_swap=plain'
expect_fail "memory snapshots with the default swap state" "the host's swap is plain" "$here/validate.yml" \
    -e 'bbraft_node_memory_snapshots_max=1073741824'
expect_fail "memory snapshots with swap_encrypt false" "the host's swap is plain" "$here/validate.yml" \
    -e 'bbraft_node_memory_snapshots_max=1073741824' -e 'swap_encrypt=false'
expect_fail "memory snapshots with a non-true plain-swap override" "bbraft_node_allow_plain_swap a boolean" "$here/validate.yml" \
    -e 'bbraft_node_memory_snapshots_max=1073741824' -e 'bbraft_node_swap=plain' -e 'bbraft_node_allow_plain_swap=yes'
expect_fail "unknown swap state" "bbraft_node_swap one of encrypted, none or plain" "$here/validate.yml" \
    -e 'bbraft_node_swap=maybe'
expect_fail "negative memory snapshot budget" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_memory_snapshots_max=-1'
expect_fail "fractional memory snapshot budget" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_memory_snapshots_max=1.5'
expect_fail "memory snapshot budget over int64" "overflows the node's int64 byte count" "$here/validate.yml" \
    -e 'bbraft_node_memory_snapshots_max=9223372036854775808' -e 'bbraft_node_swap=none'

# Phase 4: the output journal bounds mirror cmd/bbraft-node's check and
# node.ValidateOutputJournal.
play "$here/validate.yml" -e 'bbraft_node_output_journal_max=524288' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_output_journal_max=1152921504606846976' -e 'bbraft_node_output_journal_max_per_sandbox=131072' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_output_journal_max=131072' -e 'bbraft_node_output_journal_max_per_sandbox=131072' >/dev/null
echo "ok: output journal bounds accepted at their limits"
expect_fail "zero output journal total" "The output journal bounds are within the node's rules" "$here/validate.yml" \
    -e 'bbraft_node_output_journal_max=0' -e 'bbraft_node_output_journal_max_per_sandbox=0'
expect_fail "output journal total over 2^60" "The output journal bounds are within the node's rules" "$here/validate.yml" \
    -e @"$here/invalid/journal-max-over-2-60.yml"
expect_fail "output journal total below 512 KiB without a per-sandbox bound" "The output journal bounds are within the node's rules" "$here/validate.yml" \
    -e 'bbraft_node_output_journal_max=524287'
expect_fail "output journal per-sandbox bound above the total" "The output journal bounds are within the node's rules" "$here/validate.yml" \
    -e 'bbraft_node_output_journal_max=1048576' -e 'bbraft_node_output_journal_max_per_sandbox=1048577'
expect_fail "output journal per-sandbox bound below 128 KiB" "The output journal bounds are within the node's rules" "$here/validate.yml" \
    -e 'bbraft_node_output_journal_max_per_sandbox=131071'
expect_fail "boolean output journal total" "got boolean" "$here/validate.yml" \
    -e @"$here/invalid/journal-max-bool.yml"
expect_fail "fractional output journal per-sandbox bound" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_output_journal_max_per_sandbox=1.5'
expect_fail "negative output journal total" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_output_journal_max=-1'

# The console log bound mirrors node.ValidateConsoleLogMax.
play "$here/validate.yml" -e 'bbraft_node_console_log_max=65536' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_console_log_max=1073741824' >/dev/null
echo "ok: console log bound accepted at its limits"
expect_fail "console log bound below 64 KiB" "The console log bound is within the node's rules" "$here/validate.yml" \
    -e 'bbraft_node_console_log_max=65535'
expect_fail "console log bound over 1 GiB" "The console log bound is within the node's rules" "$here/validate.yml" \
    -e 'bbraft_node_console_log_max=1073741825'
expect_fail "fractional console log bound" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_console_log_max=1.5'
expect_fail "boolean console log bound" "got boolean" "$here/validate.yml" \
    -e @"$here/invalid/console-log-max-bool.yml"

# Phase 7: the inspector limit mirrors node.MaxInspectors.
play "$here/validate.yml" -e 'bbraft_node_inspectors_max=0' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_inspectors_max=64' >/dev/null
echo "ok: inspector limit accepted at its bounds"
expect_fail "inspector limit above the maximum" "bbraft_node_inspectors_max must be 0 (off) to 64" "$here/validate.yml" \
    -e 'bbraft_node_inspectors_max=65'
expect_fail "negative inspector limit" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_inspectors_max=-1'

# Phase 7: the vsock kick fix setting mirrors node.ValidateVsockKickFix.
for value in auto present absent; do
    play "$here/validate.yml" -e "bbraft_node_vsock_kick_fix=$value" >/dev/null
done
echo "ok: vsock kick fix accepted as auto, present and absent"
for value in yes Auto 7.4 ""; do
    expect_fail "vsock kick fix '$value'" "bbraft_node_vsock_kick_fix must be auto, present or absent" "$here/validate.yml" \
        -e "bbraft_node_vsock_kick_fix=$value"
done

# Phase 2 object store: the five remote values and the colocated env file are
# each accepted alone; the secret is required in remote mode and refused in
# colocated mode.
play "$here/validate.yml" -e '{"bbraft_node_s3": {"endpoint": "http://203.0.113.20:3900", "region": "garage", "bucket": "bbraft-remote", "path_style": true, "access_key_id": "GKvalid"}, "bbraft_node_s3_secret_access_key": "placeholder-remote-secret-not-real"}' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_s3_env_file=/etc/bbraft/s3.env' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_chunk_cache_bytes=0' >/dev/null
echo "ok: off, colocated and remote object store modes accepted"

# Phase 2b: TLS, the self-fence and the lazy restore knobs. With TLS any
# server host is allowed; the CA source is a controller path checked here.
play "$here/validate.yml" -e '{"bbraft_node_server_tls": true}' -e 'bbraft_node_server_addr=203.0.113.30:7701' >/dev/null
play "$here/validate.yml" -e '{"bbraft_node_server_tls": true}' -e 'bbraft_node_server_addr=bbraft.example.com:7701' >/dev/null
play "$here/validate.yml" -e '{"bbraft_node_server_tls": true}' -e "bbraft_node_server_tls_ca_file=$fixtures/server-ca.pem" >/dev/null
play "$here/validate.yml" -e '{"bbraft_node_server_tls": true}' -e 'bbraft_node_server_tls_server_name=bbraft.example.com' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_self_fence_seconds=30' -e 'bbraft_node_lazy_fetch_parallel=64' \
    -e 'bbraft_node_lazy_fetch_timeout=1h' -e 'bbraft_node_read_order_window=10m' \
    -e 'bbraft_node_lazy_reconnect_seconds=1' >/dev/null
play "$here/validate.yml" -e 'bbraft_node_self_fence_seconds=0' -e 'bbraft_node_lazy_fetch_parallel=1' \
    -e 'bbraft_node_lazy_fetch_timeout=10s' -e 'bbraft_node_read_order_window=0' \
    -e 'bbraft_node_lazy_reconnect_seconds=3600' >/dev/null
echo "ok: TLS and the Phase 2b self-fence/lazy settings accepted at their bounds"

expect_fail "TLS CA without TLS" "must stay empty" "$here/validate.yml" \
    -e "bbraft_node_server_tls_ca_file=$fixtures/server-ca.pem"
expect_fail "TLS server name without TLS" "must stay empty" "$here/validate.yml" \
    -e 'bbraft_node_server_tls_server_name=bbraft.example.com'
expect_fail "non-boolean TLS setting" "must be a boolean" "$here/validate.yml" \
    -e '{"bbraft_node_server_tls": "yes"}'
expect_fail "TLS CA source without a certificate" "holds no PEM CERTIFICATE block" "$here/validate.yml" \
    -e '{"bbraft_node_server_tls": true}' -e "bbraft_node_server_tls_ca_file=$fixtures/ca-no-cert"
expect_fail "missing TLS CA source" "is missing, not a regular file" "$here/validate.yml" \
    -e '{"bbraft_node_server_tls": true}' -e 'bbraft_node_server_tls_ca_file=/nonexistent/server-ca.pem'
expect_fail "TLS server address wildcard" "the wildcard address is not usable" "$here/validate.yml" \
    -e '{"bbraft_node_server_tls": true}' -e 'bbraft_node_server_addr=0.0.0.0:7701'
expect_fail "self-fence below the minimum" "bbraft_node_self_fence_seconds must be 0 (off) or 30..3600" "$here/validate.yml" \
    -e 'bbraft_node_self_fence_seconds=5'
expect_fail "self-fence just below the minimum" "bbraft_node_self_fence_seconds must be 0 (off) or 30..3600" "$here/validate.yml" \
    -e 'bbraft_node_self_fence_seconds=29'
expect_fail "self-fence above the maximum" "bbraft_node_self_fence_seconds must be 0 (off) or 30..3600" "$here/validate.yml" \
    -e 'bbraft_node_self_fence_seconds=3601'
expect_fail "self-fence with a unit suffix" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_self_fence_seconds=60s'
expect_fail "boolean self-fence" "got boolean True" "$here/validate.yml" \
    -e '{"bbraft_node_self_fence_seconds": true}'
expect_fail "zero lazy fetch parallelism" "bbraft_node_lazy_fetch_parallel must be 1..64" "$here/validate.yml" \
    -e 'bbraft_node_lazy_fetch_parallel=0'
expect_fail "lazy fetch parallelism above the maximum" "bbraft_node_lazy_fetch_parallel must be 1..64" "$here/validate.yml" \
    -e 'bbraft_node_lazy_fetch_parallel=65'
expect_fail "read-order window above the maximum" "is outside '0s'..'10m'" "$here/validate.yml" \
    -e 'bbraft_node_read_order_window=11m'
expect_fail "negative read-order window" "must be positive" "$here/validate.yml" \
    -e 'bbraft_node_read_order_window=-1s'
expect_fail "lazy fetch timeout below the minimum" "is outside '10s'..'1h'" "$here/validate.yml" \
    -e 'bbraft_node_lazy_fetch_timeout=5s'
expect_fail "unparseable lazy fetch timeout" "must be a positive Go duration" "$here/validate.yml" \
    -e 'bbraft_node_lazy_fetch_timeout=soon'
expect_fail "zero lazy reconnect seconds" "bbraft_node_lazy_reconnect_seconds 1..3600" "$here/validate.yml" \
    -e 'bbraft_node_lazy_reconnect_seconds=0'
expect_fail "lazy reconnect seconds above the maximum" "bbraft_node_lazy_reconnect_seconds 1..3600" "$here/validate.yml" \
    -e 'bbraft_node_lazy_reconnect_seconds=3601'

expect_fail "remote endpoint with credentials" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-endpoint-credentials.yml"
expect_fail "remote endpoint with a query" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-endpoint-query.yml"
expect_fail "remote endpoint without http(s)" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-endpoint-scheme.yml"
expect_fail "invalid remote bucket name" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-bucket.yml"
expect_fail "empty remote region" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-region.yml"
expect_fail "string path_style" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-path-style.yml"
expect_fail "remote dict with a misspelled key" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-keys.yml"
expect_fail "remote secret with a newline" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-secret-newline.yml"
expect_fail "empty remote secret" "The remote object store values are valid" "$here/validate.yml" \
    -e @"$here/invalid/s3-secret-empty.yml"
expect_fail "both object store modes" "The object store inputs are complete and unambiguous" "$here/validate.yml" \
    -e @"$here/invalid/s3-both-modes.yml"
expect_fail "secret value in colocated mode" "The object store inputs are complete and unambiguous" "$here/validate.yml" \
    -e @"$here/invalid/s3-colocated-secret.yml"
expect_fail "relative object store env file" "is not absolute" "$here/validate.yml" \
    -e @"$here/invalid/s3-env-relative.yml"
expect_fail "relative object store secret file" "is not absolute" "$here/validate.yml" \
    -e @"$here/invalid/s3-secret-path.yml"
expect_fail "negative chunk cache" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_chunk_cache_bytes=-1'
expect_fail "fractional chunk cache" "expected a non-negative decimal integer" "$here/validate.yml" \
    -e 'bbraft_node_chunk_cache_bytes=1.5'
expect_fail "overflowing chunk cache" "The chunk cache cap fits the binary's byte count" "$here/validate.yml" \
    -e 'bbraft_node_chunk_cache_bytes=9223372036854775808'
expect_fail "no image" "nonempty list of unique absolute controller" "$here/validate.yml" -e '{"bbraft_node_images":[]}'
expect_fail "missing image manifest" "manifest.json" "$here/validate.yml" -e "$(images_json "/nonexistent/image-fixture")"
expect_fail "relative image path" "is not absolute" "$here/validate.yml" -e "$(images_json "relative/image-fixture")"
expect_fail "trailing-slash image path" "is not a clean canonical path" "$here/validate.yml" -e "$(images_json "$fixtures/image-fixture/")"
expect_fail "image id mismatch" "directory basename" "$here/validate.yml" -e "$(images_json "$fixtures/image-bad-id")"
expect_fail "unsupported image schema" "directory basename" "$here/validate.yml" -e "$(images_json "$fixtures/image-bad-schema")"
expect_fail "extra image artifact" "directory basename" "$here/validate.yml" -e "$(images_json "$fixtures/image-extra")"
expect_fail "non-qcow2 image root" "root must be qcow2/ext4" "$here/validate.yml" -e "$(images_json "$fixtures/image-bad-root")"
expect_fail "inconsistent image virtual size" "root must be qcow2/ext4" "$here/validate.yml" -e "$(images_json "$fixtures/image-bad-virtual-size")"
expect_fail "numeric-string schemaVersion" "genuine positive integer" "$here/validate.yml" -e "$(images_json "$fixtures/image-string-schema")"
expect_fail "numeric-string diskGiB" "genuine positive integer" "$here/validate.yml" -e "$(images_json "$fixtures/image-string-root")"
expect_fail "numeric-string artifact size" "genuine positive integer" "$here/validate.yml" -e "$(images_json "$fixtures/image-string-artifact")"
expect_fail "boolean virtualSizeBytes" "genuine positive integer" "$here/validate.yml" -e "$(images_json "$fixtures/image-bool-root")"
expect_fail "image artifacts that do not match the manifest" "does not match its manifest; nothing was published" "$here/render.yml" \
    -e "$(images_json "$fixtures/image-bad-hash")"
# The fifth artifact is held to the same: a same-size change of its bytes, and
# a manifest that has it in place of one of the four.
mkdir -p "$tmp/five-corrupt" "$tmp/five-short"
cp -a "$tmp/five/image-fixture" "$tmp/five-corrupt/image-fixture"
printf 'placeholder inspectoR\n' >"$tmp/five-corrupt/image-fixture/inspector.cpio.zst"
expect_fail "an inspector initramfs that does not match the manifest" "inspector.cpio.zst does not match its manifest; nothing was published" "$here/render.yml" \
    -e "$(images_json "$tmp/five-corrupt/image-fixture")" -e "$five_entries"
cp -a "$tmp/five/image-fixture" "$tmp/five-short/image-fixture"
python3 -c 'import json, pathlib, sys
path = pathlib.Path(sys.argv[1])
manifest = json.loads(path.read_text())
del manifest["artifacts"]["kernel"]
path.write_text(json.dumps(manifest))' "$tmp/five-short/image-fixture/manifest.json"
expect_fail "the inspector initramfs in place of the kernel" "in newer images also inspector.cpio.zst" "$here/validate.yml" \
    -e "$(images_json "$tmp/five-short/image-fixture")"

mkdir -p "$tmp/dup"
cp -a "$fixtures/image-fixture" "$tmp/dup/image-fixture"
expect_fail "duplicate image id" "contains two directories with the same manifest id" "$here/validate.yml" \
    -e "{\"bbraft_node_images\":[\"$fixtures/image-fixture\",\"$tmp/dup/image-fixture\"]}"

# Disposable release-guard images: images/publish.sh refuses an id ending in
# -unpinned-test or distribution.snapshot unpinned; the role publishes
# directly, so it must refuse each marker independently before any target
# mutation. A pinned distribution block stays valid and legacy manifests need
# no distribution at all.
make_image() {
    src=$1
    dst=$2
    snapshot=$3
    cp -a "$src" "$dst"
    python3 -c 'import json, pathlib, sys
path = pathlib.Path(sys.argv[1])
manifest = json.loads(path.read_text())
manifest["id"] = path.parent.name
if sys.argv[2] != "-":
    manifest["distribution"] = {"snapshot": sys.argv[2], "mirror": "https://example.invalid/image-mirror"}
path.write_text(json.dumps(manifest))' "$dst/manifest.json" "$snapshot"
}

make_image "$fixtures/image-fixture" "$tmp/image-unpinned-test" -
make_image "$fixtures/image-fixture" "$tmp/image-unpinned-snapshot" unpinned
make_image "$fixtures/image-fixture" "$tmp/image-pinned-distribution" pinned

play "$here/validate.yml" -e "$(images_json "$tmp/image-pinned-distribution")" >/dev/null
echo "ok: pinned distribution metadata accepted"
expect_fail "disposable unpinned-test image id" "is a disposable unpinned test image" "$here/validate.yml" \
    -e "$(images_json "$tmp/image-unpinned-test")"
expect_fail "unpinned image snapshot marker" "is a disposable unpinned test image" "$here/validate.yml" \
    -e "$(images_json "$tmp/image-unpinned-snapshot")"

echo "== A10 jail supervisor, jail flags and fresh v1 data root =="
sh "$here/run-a10.sh"

echo "== verbose output secret check =="
log=$(mktemp)
if play "$here/validate.yml" -vvv -e @"$here/invalid/token-sentinel.yml" >"$log" 2>&1; then
    echo "FAIL: accepted a multiline sentinel token" >&2
    rm -f "$log"
    exit 1
fi
if grep -F -q -- 'SENTINEL-secret-9f3e' "$log"; then
    echo "FAIL: verbose invalid-secret output leaked the sentinel" >&2
    rm -f "$log"
    exit 1
fi
rm -f "$log"
log=$(mktemp)
if ! play "$here/render.yml" -vvv >"$log" 2>&1; then
    echo "FAIL: verbose render run failed" >&2
    sed -n '1,160p' "$log" >&2
    rm -f "$log"
    exit 1
fi
if grep -F -q -- 'placeholder-node-token-not-real' "$log"; then
    echo "FAIL: verbose output leaked the token placeholder" >&2
    rm -f "$log"
    exit 1
fi
if grep -F -q -- 'SENTINEL-bbraft-node-s3-secret-5c9d' "$log"; then
    echo "FAIL: verbose output leaked the colocated S3 secret sentinel" >&2
    rm -f "$log"
    exit 1
fi
if grep -F -q -- 'SENTINEL-bbraft-node-remote-secret-8e2a' "$log"; then
    echo "FAIL: verbose output leaked the remote S3 secret sentinel" >&2
    rm -f "$log"
    exit 1
fi
rm -f "$log"
echo "ok: verbose render prints no token or S3 secret"

echo "bbraft_node role tests passed"
